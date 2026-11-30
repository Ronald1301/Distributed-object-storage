"""Exercise the Ray operation driver with failures, concurrency and CRUD."""

from __future__ import annotations

import argparse
import hashlib
import shutil
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import ray

from gateway.app.placement import Candidate, preference_list
from ray_proto.driver import (
    NodePlacementError,
    RayObjectDriver,
    WriteQuorumError,
)
from ray_proto.experiments.common import (
    emit,
    init_ray,
    prepare_blob_store_for_windows,
    shutdown_ray,
)
from ray_proto.metadata_actor import _MetadataService, get_or_create_metadata_service
from ray_proto.storage_actor import _StorageNode


@ray.remote
class ExperimentStorageNode:
    """Storage actor with optional delay, failure, or post-effect pause."""

    def __init__(
        self,
        root: str,
        *,
        mode: str = "normal",
        delay_s: float = 0,
        marker: str | None = None,
    ):
        prepare_blob_store_for_windows()
        self.node = _StorageNode(root)
        self.mode = mode
        self.delay_s = delay_s
        self.marker = marker
        self.used = False

    def put(
        self, blob_id: str, data: bytes, checksum: str, object_id: str | None = None
    ) -> dict:
        if self.mode == "fail":
            raise RuntimeError("injected replica failure before storage effect")
        if self.delay_s:
            time.sleep(self.delay_s)
        result = self.node.put(blob_id, data, checksum, object_id)
        if self.mode == "pause-after-effect" and not self.used:
            self.used = True
            assert self.marker is not None
            Path(self.marker).write_text("stored", encoding="utf-8")
            while True:
                time.sleep(0.05)
        return result

    def get(self, blob_id: str) -> bytes | None:
        return self.node.get(blob_id)

    def delete(self, blob_id: str) -> bool:
        return self.node.delete(blob_id)

    def inventory(self) -> list[dict]:
        return self.node.inventory()

    def corrupt(self, blob_id: str) -> None:
        self.node.store.path(blob_id).write_bytes(b"injected corrupt bytes")

    def ray_node_id(self) -> str:
        return ray.get_runtime_context().get_node_id()


@ray.remote(max_restarts=1, max_task_retries=0)
class CommitThenPauseMetadata(_MetadataService):
    """Commit durably, then block once so the experiment can lose the reply."""

    def __init__(self, root: str, marker: str, attempts_path: str):
        super().__init__(root, snapshot_every=0)
        self.marker = Path(marker)
        self.attempts_path = Path(attempts_path)

    def commit_version(self, **kwargs):
        result = super().commit_version(**kwargs)
        with self.attempts_path.open("a", encoding="utf-8") as attempts_file:
            attempts_file.write("commit called\n")
        if not self.marker.exists():
            self.marker.write_text("commit durable; reply pending", encoding="utf-8")
            while True:
                time.sleep(0.05)
        return result


def _wait_for(path: Path, timeout_s: float = 30) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if path.exists():
            return
        time.sleep(0.02)
    raise TimeoutError(f"actor did not create {path} in {timeout_s}s")


@contextmanager
def _scenario_directory(name: str):
    """Create a Ray-worker-accessible scratch directory under the repo's .tmp."""
    repo_root = Path(__file__).resolve().parents[2]
    parent = repo_root / ".tmp" / "ray-experiments"
    parent.mkdir(parents=True, exist_ok=True)
    root = parent / f"{name}-{uuid.uuid4().hex}"
    root.mkdir()
    try:
        yield root
    finally:
        shutil.rmtree(root, ignore_errors=True)


def _make_driver(
    root: Path,
    metadata: Any | None = None,
) -> tuple[RayObjectDriver, Any, dict[str, Any]]:
    if metadata is None:
        namespace = f"r6-experiment-{uuid.uuid4().hex}"
        metadata = get_or_create_metadata_service(
            root / "metadata",
            name=f"metadata-{uuid.uuid4().hex}",
            namespace=namespace,
            detached=False,
            max_restarts=1,
            snapshot_every=0,
        )
    nodes = {
        node_id: ExperimentStorageNode.remote(str(root / node_id))
        for node_id in ("node-a", "node-b", "node-c")
    }
    # A single local Ray process cannot prove physical host separation. EX6's
    # strict check is exercised separately and rejects this local topology.
    driver = RayObjectDriver(
        metadata,
        nodes,
        max_write_attempts=3,
        require_distinct_nodes=False,
    )
    for node_id, actor in nodes.items():
        driver.register_storage_node(node_id, actor)
    return driver, metadata, nodes


def _cleanup(metadata: Any, nodes: dict[str, Any]) -> None:
    try:
        ray.get(metadata.close.remote(), timeout=10)
    except ray.exceptions.RayError:
        pass
    ray.kill(metadata, no_restart=True)
    for actor in nodes.values():
        ray.kill(actor, no_restart=True)


def run_lifecycle(root: Path) -> dict:
    driver, metadata, nodes = _make_driver(root)
    try:
        data = b"R6 real driver lifecycle payload"
        put = driver.put("experiments/lifecycle.bin", data, request_id="exp-lifecycle")
        downloaded = driver.get("experiments/lifecycle.bin")
        listed = driver.list(prefix="experiments/")
        deleted = driver.delete("experiments/lifecycle.bin")
        after_delete = driver.list(prefix="experiments/")
        return {
            "scenario": "put-get-list-delete",
            "put_request_id": put["request_id"],
            "replicas_acknowledged": put["stored_on"],
            "put_get_checksum_match": hashlib.sha256(downloaded).hexdigest()
            == put["object"]["checksum"],
            "list_count_before_delete": len(listed),
            "delete_status": deleted["status"],
            "list_count_after_delete": len(after_delete),
        }
    finally:
        _cleanup(metadata, nodes)


def run_concurrent(root: Path) -> dict:
    driver, metadata, nodes = _make_driver(root)
    try:
        barrier = threading.Barrier(2)

        def put(label: str, payload: bytes) -> dict:
            barrier.wait(timeout=20)
            return driver.put(
                "experiments/concurrent.bin",
                payload,
                user_metadata={"writer": label},
                request_id=f"exp-concurrent-{label}",
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [
                pool.submit(put, "A", b"concurrent payload A"),
                pool.submit(put, "B", b"concurrent payload B"),
            ]
            writes = [future.result(timeout=60) for future in futures]
        active = ray.get(
            metadata.find_active_with_replicas.remote(
                "default", "experiments/concurrent.bin"
            )
        )
        current_data = driver.get("experiments/concurrent.bin")
        return {
            "scenario": "concurrent-put-same-key",
            "writes": [
                {
                    "request_id": item["request_id"],
                    "version": item["object"]["version"],
                    "checksum": item["object"]["checksum"],
                }
                for item in sorted(writes, key=lambda row: row["object"]["version"])
            ],
            "active_version": active["version"],
            "active_checksum_matches_get": hashlib.sha256(current_data).hexdigest()
            == active["checksum"],
            "visible_objects": len(driver.list(prefix="experiments/concurrent")),
        }
    finally:
        _cleanup(metadata, nodes)


def run_partial(root: Path) -> dict:
    driver, metadata, nodes = _make_driver(root)
    try:
        key = "experiments/partial.bin"
        reserved = ray.get(metadata.reserve.remote("default", key))
        ordered = preference_list(
            reserved["id"], [Candidate(node_id) for node_id in nodes]
        )
        failing_id = ordered[0]
        failing = ExperimentStorageNode.remote(
            str(root / "always-failing"), mode="fail"
        )
        ray.kill(nodes[failing_id], no_restart=True)
        nodes[failing_id] = failing
        driver.storage_nodes[failing_id] = failing
        driver.max_write_attempts = 1
        try:
            driver.put(key, b"must not publish", request_id="exp-partial")
            raise AssertionError("PUT unexpectedly reached W")
        except WriteQuorumError as exc:
            active = ray.get(metadata.find_active.remote("default", key))
            return {
                "scenario": "partial-put-does-not-publish",
                "request_id": exc.request_id,
                "error": str(exc),
                "active_object": active,
                "listed_objects": driver.list(prefix=key),
                "inventories_after_cleanup": {
                    node_id: len(ray.get(actor.inventory.remote()))
                    for node_id, actor in nodes.items()
                },
            }
    finally:
        _cleanup(metadata, nodes)


def run_ambiguous(root: Path) -> dict:
    driver, metadata, nodes = _make_driver(root)
    try:
        key = "experiments/ambiguous.bin"
        reserved = ray.get(metadata.reserve.remote("default", key))
        ordered = preference_list(
            reserved["id"], [Candidate(node_id) for node_id in nodes]
        )
        failed_id = ordered[0]
        marker = root / "effect-reached"
        failed_root = root / "pause-after-effect"
        paused = ExperimentStorageNode.remote(
            str(failed_root), mode="pause-after-effect", marker=str(marker)
        )
        ray.kill(nodes[failed_id], no_restart=True)
        nodes[failed_id] = paused
        driver.storage_nodes[failed_id] = paused

        result_box: dict[str, Any] = {}
        error_box: list[str] = []

        def put() -> None:
            try:
                result_box["result"] = driver.put(
                    key,
                    b"effect before lost actor reply",
                    request_id="exp-ambiguous-stable-id",
                )
            except Exception as exc:  # noqa: BLE001 - send worker-thread failure to caller.
                error_box.append(f"{type(exc).__name__}: {exc}")

        thread = threading.Thread(target=put, daemon=True)
        thread.start()
        _wait_for(marker)
        ray.kill(paused, no_restart=True)
        thread.join(timeout=60)
        if thread.is_alive():
            raise TimeoutError("driver did not finish after retrying the ambiguous PUT")
        if error_box:
            raise RuntimeError(error_box[0])
        result = result_box["result"]
        replacement = ExperimentStorageNode.remote(str(failed_root))
        nodes[failed_id] = replacement
        driver.storage_nodes[failed_id] = replacement
        cleanup = driver.collect_orphans()
        active = ray.get(metadata.find_active.remote("default", key))
        return {
            "scenario": "actor-error-after-put-effect",
            "effect_marker_observed_before_kill": marker.exists(),
            "request_id": result["request_id"],
            "attempts": result["attempts"],
            "active_version": active["version"],
            "visible_objects": len(driver.list(prefix=key)),
            "get_checksum_matches": hashlib.sha256(driver.get(key)).hexdigest()
            == active["checksum"],
            "orphan_cleanup": cleanup,
            "failed_node_inventory_after_recovery": len(
                ray.get(replacement.inventory.remote())
            ),
        }
    finally:
        _cleanup(metadata, nodes)


def run_metadata_ambiguous(root: Path) -> dict:
    marker = root / "commit-effect-reached"
    attempts_path = root / "commit-attempts.log"
    metadata = CommitThenPauseMetadata.remote(
        str(root / "metadata"), str(marker), str(attempts_path)
    )
    driver, metadata, nodes = _make_driver(root, metadata=metadata)
    try:
        result_box: dict[str, Any] = {}
        errors: list[str] = []

        def put() -> None:
            try:
                result_box["result"] = driver.put(
                    "experiments/metadata-ambiguous.bin",
                    b"metadata commit happened before reply loss",
                    request_id="exp-metadata-stable-id",
                )
            except Exception as exc:  # noqa: BLE001 - surface worker-thread failure.
                errors.append(f"{type(exc).__name__}: {exc}")

        thread = threading.Thread(target=put, daemon=True)
        thread.start()
        _wait_for(marker)
        ray.kill(metadata, no_restart=False)
        thread.join(timeout=60)
        if thread.is_alive():
            raise TimeoutError("driver did not replay the ambiguous metadata commit")
        if errors:
            raise RuntimeError(errors[0])
        result = result_box["result"]
        active = ray.get(
            metadata.find_active.remote("default", "experiments/metadata-ambiguous.bin")
        )
        return {
            "scenario": "metadata-commit-reply-lost",
            "commit_effect_observed_before_kill": marker.exists(),
            "metadata_commit_invocations": len(
                attempts_path.read_text(encoding="utf-8").splitlines()
            ),
            "request_id": result["request_id"],
            "active_version": active["version"],
            "visible_objects": len(
                driver.list(prefix="experiments/metadata-ambiguous")
            ),
            "get_checksum_matches": hashlib.sha256(
                driver.get("experiments/metadata-ambiguous.bin")
            ).hexdigest()
            == active["checksum"],
        }
    finally:
        _cleanup(metadata, nodes)


def run_latency(root: Path, delay_s: float) -> dict:
    driver, metadata, nodes = _make_driver(root)
    try:
        key = "experiments/slow-replica.bin"
        reserved = ray.get(metadata.reserve.remote("default", key))
        ordered = preference_list(
            reserved["id"], [Candidate(node_id) for node_id in nodes]
        )
        slow_id = ordered[0]
        slow = ExperimentStorageNode.remote(str(root / "slow-node"), delay_s=delay_s)
        ray.kill(nodes[slow_id], no_restart=True)
        nodes[slow_id] = slow
        driver.storage_nodes[slow_id] = slow
        started = time.monotonic()
        result = driver.put(key, b"latency payload", request_id="exp-slow-put")
        elapsed = time.monotonic() - started
        return {
            "scenario": "slow-replica-put",
            "configured_delay_s": delay_s,
            "observed_put_s": round(elapsed, 3),
            "acknowledged_replicas": result["stored_on"],
            "request_id": result["request_id"],
        }
    finally:
        _cleanup(metadata, nodes)


def run_read_failover(root: Path) -> dict:
    driver, metadata, nodes = _make_driver(root)
    try:
        key = "scenarios/node-failure.bin"
        expected = b"read remains available from the other replica"
        put = driver.put(key, expected, request_id="exp-read-failover")
        selected = put["stored_on"][0]
        ray.kill(nodes[selected], no_restart=True)
        actual = driver.get(key)
        return {
            "scenario": "read-after-storage-actor-failure",
            "failed_storage_actor": selected,
            "other_replica_read_succeeded": actual == expected,
            "checksum_matches": hashlib.sha256(actual).hexdigest()
            == put["object"]["checksum"],
            "initial_replicas": put["stored_on"],
        }
    finally:
        _cleanup(metadata, nodes)


def run_node_down_writes(root: Path) -> dict:
    driver, metadata, nodes = _make_driver(root)
    try:
        first_key = "scenarios/before-failure.bin"
        first = driver.put(
            first_key, b"survives one actor failure", request_id="exp-before-failure"
        )
        failed_id = first["stored_on"][0]
        ray.kill(nodes[failed_id], no_restart=True)
        read_after_failure = driver.get(first_key)
        second = driver.put(
            "scenarios/during-failure.bin",
            b"new write while one actor is unavailable",
            request_id="exp-during-failure",
        )
        return {
            "scenario": "read-and-write-with-one-storage-actor-down",
            "failed_storage_actor": failed_id,
            "read_after_failure_succeeded": read_after_failure
            == b"survives one actor failure",
            "put_during_failure_reached_quorum": len(second["stored_on"]) >= 2,
            "put_retry_history": second["attempts"],
            "active_second_object": ray.get(
                metadata.find_active.remote("default", "scenarios/during-failure.bin")
            )
            is not None,
        }
    finally:
        _cleanup(metadata, nodes)


def run_corrupt_fallback(root: Path) -> dict:
    driver, metadata, nodes = _make_driver(root)
    try:
        key = "scenarios/corrupt-replica.bin"
        expected = b"valid copy survives corrupt replica"
        put = driver.put(key, expected, request_id="exp-corrupt-fallback")
        replica = put["stored_on"][0]
        actor = nodes[replica]
        obj = ray.get(metadata.find_active_with_replicas.remote("default", key))
        blob_id = next(
            row["blob_id"] for row in obj["replicas"] if row["node_id"] == replica
        )
        ray.get(actor.corrupt.remote(blob_id))
        actual = driver.get(key)
        replicas = ray.get(metadata.replicas_of.remote(obj["id"]))
        statuses = {row["node_id"]: row["status"] for row in replicas}
        return {
            "scenario": "read-fallback-after-checksum-failure",
            "corrupted_replica": replica,
            "fallback_returned_original_bytes": actual == expected,
            "replica_statuses": statuses,
        }
    finally:
        _cleanup(metadata, nodes)


def run_placement(root: Path) -> dict:
    _driver, metadata, nodes = _make_driver(root)
    try:
        node_ids = {
            node_id: ray.get(actor.ray_node_id.remote())
            for node_id, actor in nodes.items()
        }
        strict = RayObjectDriver(
            metadata,
            nodes,
            max_write_attempts=1,
            require_distinct_nodes=True,
        )
        try:
            strict.put("experiments/placement.bin", b"x", request_id="exp-placement")
        except NodePlacementError as exc:
            return {
                "scenario": "physical-node-placement-guard",
                "ray_nodes_by_storage_actor": node_ids,
                "put_rejected": True,
                "reason": str(exc),
                "physical_separation_demonstrated": False,
            }
        raise AssertionError("strict placement accepted co-located actors")
    finally:
        _cleanup(metadata, nodes)


SCENARIOS = {
    "lifecycle": run_lifecycle,
    "concurrent": run_concurrent,
    "partial": run_partial,
    "ambiguous": run_ambiguous,
    "metadata-ambiguous": run_metadata_ambiguous,
    "placement": run_placement,
    "read-failover": run_read_failover,
    "node-down": run_node_down_writes,
    "corrupt-fallback": run_corrupt_fallback,
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "scenario",
        choices=[*SCENARIOS, "latency", "all"],
        help="scenario to execute against the actual RayObjectDriver",
    )
    parser.add_argument("--delay", type=float, default=1.5)
    parser.add_argument(
        "--output",
        help="JSON path for one scenario, or evidence directory when scenario=all",
    )
    args = parser.parse_args()
    started = not ray.is_initialized()
    if started:
        init_ray()
    try:
        prepare_blob_store_for_windows()
        if args.scenario == "all":
            output_dir = Path(args.output or "docs/fase1/evidencia/r6")
            output_dir.mkdir(parents=True, exist_ok=True)
            outcomes = {}
            for name, run in SCENARIOS.items():
                with _scenario_directory(f"p16-r6-{name}") as tmp:
                    result = run(Path(tmp))
                result.update(
                    experiment_group="R6/EX6",
                    ray_version=ray.__version__,
                    alive_ray_nodes=sum(1 for node in ray.nodes() if node.get("Alive")),
                )
                emit(result, str(output_dir / f"{name}.json"))
                outcomes[name] = result
            with _scenario_directory("p16-r6-latency") as tmp:
                latency = run_latency(Path(tmp), args.delay)
            latency.update(
                experiment_group="R6/EX6",
                ray_version=ray.__version__,
                alive_ray_nodes=sum(1 for node in ray.nodes() if node.get("Alive")),
            )
            emit(latency, str(output_dir / "latency.json"))
            outcomes["latency"] = latency
            emit(
                {
                    "scenario": "all-driver-operations",
                    "experiment_group": "R6/EX6",
                    "ray_version": ray.__version__,
                    "alive_ray_nodes": sum(
                        1 for node in ray.nodes() if node.get("Alive")
                    ),
                    "completed_scenarios": list(outcomes),
                },
                str(output_dir / "summary.json"),
            )
        else:
            with _scenario_directory(f"p16-r6-{args.scenario}") as tmp:
                result = (
                    run_latency(Path(tmp), args.delay)
                    if args.scenario == "latency"
                    else SCENARIOS[args.scenario](Path(tmp))
                )
                result["experiment_group"] = "R6/EX6"
                result["ray_version"] = ray.__version__
                result["alive_ray_nodes"] = sum(
                    1 for node in ray.nodes() if node.get("Alive")
                )
                emit(result, args.output)
    finally:
        shutdown_ray(started)


if __name__ == "__main__":
    main()
