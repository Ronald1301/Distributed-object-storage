"""Run focused P16/course-gap experiments against the real RayObjectDriver.

Faults named ``message-loss`` and ``partition-heal`` are injected at a storage
actor's application-call boundary. They are not packet loss or a physical
network partition. All scenarios run on a local Ray cluster unless an external
cluster was already initialized by the caller.
"""

from __future__ import annotations

import argparse
import hashlib
import shutil
import statistics
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import ray

from gateway.app.placement import Candidate, preference_list
from ray_proto.driver import DataUnavailable, RayObjectDriver, WriteQuorumError
from ray_proto.experiments.common import (
    emit,
    init_ray,
    prepare_blob_store_for_windows,
    shutdown_ray,
)
from ray_proto.metadata_actor import get_or_create_metadata_service
from ray_proto.storage_actor import _StorageNode


@ray.remote
class GapStorageNode:
    """Storage actor with deterministic application-level fault injection."""

    def __init__(self, root: str, *, delay_s: float = 0.0):
        prepare_blob_store_for_windows()
        self.node = _StorageNode(root)
        self.delay_s = delay_s
        self.partitioned = False
        self.drops_remaining = 0
        self.dropped_puts = 0

    def inject(self, *, partitioned: bool | None = None, drop_puts: int = 0) -> None:
        if partitioned is not None:
            self.partitioned = partitioned
        self.drops_remaining += drop_puts

    def put(
        self, blob_id: str, data: bytes, checksum: str, object_id: str | None = None
    ) -> dict:
        if self.partitioned:
            raise ConnectionError("injected actor-call partition before PUT effect")
        if self.drops_remaining:
            self.drops_remaining -= 1
            self.dropped_puts += 1
            raise ConnectionError("injected lost actor call before PUT effect")
        if self.delay_s:
            time.sleep(self.delay_s)
        return self.node.put(blob_id, data, checksum, object_id)

    def get(self, blob_id: str) -> bytes | None:
        if self.partitioned:
            raise ConnectionError("injected actor-call partition before GET effect")
        if self.delay_s:
            time.sleep(self.delay_s)
        return self.node.get(blob_id)

    def delete(self, blob_id: str) -> bool:
        if self.partitioned:
            raise ConnectionError("injected actor-call partition before DELETE effect")
        return self.node.delete(blob_id)

    def inventory(self) -> list[dict]:
        return self.node.inventory()

    def stats(self) -> dict:
        return {
            "partitioned": self.partitioned,
            "dropped_puts": self.dropped_puts,
            "inventory_count": len(self.node.inventory()),
        }


def _make_driver(
    root: Path, *, delay_s: float = 0.0
) -> tuple[RayObjectDriver, Any, dict[str, Any], dict[str, Path]]:
    namespace = f"course-gap-{uuid.uuid4().hex}"
    metadata = get_or_create_metadata_service(
        root / "metadata",
        name=f"metadata-{uuid.uuid4().hex}",
        namespace=namespace,
        detached=False,
        max_restarts=1,
        snapshot_every=0,
    )
    roots = {node_id: root / node_id for node_id in ("node-a", "node-b", "node-c")}
    nodes = {
        node_id: GapStorageNode.remote(str(node_root), delay_s=delay_s)
        for node_id, node_root in roots.items()
    }
    driver = RayObjectDriver(
        metadata,
        nodes,
        max_write_attempts=3,
        require_distinct_nodes=False,
    )
    for node_id, actor in nodes.items():
        driver.register_storage_node(node_id, actor)
    return driver, metadata, nodes, roots


def _cleanup(metadata: Any, nodes: dict[str, Any]) -> None:
    try:
        ray.get(metadata.close.remote(), timeout=10)
    except ray.exceptions.RayError:
        pass
    ray.kill(metadata, no_restart=True)
    for actor in nodes.values():
        try:
            ray.kill(actor, no_restart=True)
        except ray.exceptions.RayError:
            pass


def _preference(metadata: Any, key: str, nodes: dict[str, Any]) -> list[str]:
    reserved = ray.get(metadata.reserve.remote("default", key))
    return preference_list(reserved["id"], [Candidate(node_id) for node_id in nodes])


def run_message_loss(root: Path) -> dict:
    driver, metadata, nodes, _roots = _make_driver(root)
    key = "course/message-loss.bin"
    request_id = "course-f4-message-loss-stable-id"
    try:
        preferred = _preference(metadata, key, nodes)
        lossy_node = preferred[0]
        ray.get(nodes[lossy_node].inject.remote(drop_puts=1))
        payload = b"the first actor call is rejected before storage effect"
        result = driver.put(key, payload, request_id=request_id)
        actual = driver.get(key)
        actor_stats = ray.get(nodes[lossy_node].stats.remote())
        active = ray.get(metadata.find_active_with_replicas.remote("default", key))
        return {
            "scenario": "f4-bounded-application-call-loss",
            "injection_layer": "storage actor method boundary; not packet loss",
            "injected_node": lossy_node,
            "injected_drops": actor_stats["dropped_puts"],
            "request_id": result["request_id"],
            "attempt_history": result["attempts"],
            "active_version": active["version"],
            "visible_versions": active["version"],
            "get_checksum_matches": hashlib.sha256(actual).hexdigest()
            == result["object"]["checksum"],
        }
    finally:
        _cleanup(metadata, nodes)


def run_partition_heal(root: Path) -> dict:
    driver, metadata, nodes, _roots = _make_driver(root)
    key = "course/partition-heal.bin"
    request_id = "course-f5-heal-stable-id"
    try:
        preferred = _preference(metadata, key, nodes)
        isolated = preferred[:2]
        for node_id in isolated:
            ray.get(nodes[node_id].inject.remote(partitioned=True))

        first_error: dict[str, str] = {}
        try:
            driver.put(
                key,
                b"write while two replica endpoints are isolated",
                request_id=request_id,
            )
        except WriteQuorumError as exc:
            first_error = exc.failures
        before_heal = ray.get(metadata.find_active.remote("default", key))

        for node_id in isolated:
            ray.get(nodes[node_id].inject.remote(partitioned=False))
        recovered = driver.put(
            key,
            b"write after actor-call path healed",
            request_id=request_id,
        )
        after_heal = ray.get(metadata.find_active_with_replicas.remote("default", key))
        actual = driver.get(key)
        return {
            "scenario": "f5-f7-actor-call-isolation-and-heal",
            "injection_layer": "storage actor method boundary; not a network partition",
            "isolated_nodes": isolated,
            "partition_write_failed_to_reach_quorum": bool(first_error),
            "partition_failures": first_error,
            "active_object_before_heal": before_heal,
            "request_id_reused_after_heal": recovered["request_id"] == request_id,
            "version_after_heal": after_heal["version"],
            "replica_ids_after_heal": [
                row["node_id"] for row in after_heal["replicas"]
            ],
            "get_after_heal_checksum_matches": hashlib.sha256(actual).hexdigest()
            == recovered["object"]["checksum"],
        }
    finally:
        _cleanup(metadata, nodes)


def run_acknowledged_replica_loss(root: Path) -> dict:
    driver, metadata, nodes, _roots = _make_driver(root)
    key = "course/acknowledged-replica-loss.bin"
    payload = b"durably acknowledged before one replica disk is lost"
    try:
        put = driver.put(key, payload, request_id="course-p16-ack-loss")
        object_id = put["object"]["id"]
        lost_node = put["stored_on"][0]
        other_node = next(
            node_id for node_id in put["stored_on"] if node_id != lost_node
        )
        before = ray.get(metadata.replicas_of.remote(object_id))

        ray.kill(nodes[lost_node], no_restart=True)
        # A replacement on a fresh directory models permanent loss of that node's disk.
        replacement_root = root / f"replacement-{lost_node}"
        replacement = GapStorageNode.remote(str(replacement_root))
        nodes[lost_node] = replacement
        driver.storage_nodes[lost_node] = replacement
        driver.register_storage_node(lost_node, replacement)

        actual = driver.get(key)
        after = ray.get(metadata.replicas_of.remote(object_id))
        inventory_by_node = {
            node_id: ray.get(actor.inventory.remote())
            for node_id, actor in nodes.items()
        }
        blob_id = put["object"]["blob_id"]
        reachable_nodes_with_copy = [
            node_id
            for node_id, inventory in inventory_by_node.items()
            if any(row.get("blob_id") == blob_id for row in inventory)
        ]
        return {
            "scenario": "p16-acknowledged-write-followed-by-permanent-replica-disk-loss",
            "initial_acknowledged_nodes": put["stored_on"],
            "lost_replica_node": lost_node,
            "surviving_replica_node": other_node,
            "replicas_before_loss": before,
            "get_from_surviving_replica_succeeded": actual == payload,
            "checksum_matches": hashlib.sha256(actual).hexdigest()
            == put["object"]["checksum"],
            "replica_metadata_after_read": after,
            "reachable_nodes_with_copy": reachable_nodes_with_copy,
            "replacement_disk_inventory_count": len(inventory_by_node[lost_node]),
            "desired_replication_factor": driver.replication_factor,
            "automatic_repair_available_in_ray_driver": False,
            "interpretation": "data remains readable but RF is degraded; this driver has no repair/reconciliation loop",
        }
    finally:
        _cleanup(metadata, nodes)


def run_two_storage_failures(root: Path) -> dict:
    driver, metadata, nodes, _roots = _make_driver(root)
    key = "course/two-storage-failures.bin"
    payload = b"both acknowledged copies are on the failed actors"
    try:
        put = driver.put(key, payload, request_id="course-two-failures")
        failed_nodes = put["stored_on"]
        for node_id in failed_nodes:
            ray.kill(nodes[node_id], no_restart=True)
        try:
            driver.get(key)
            get_succeeded = True
            observed = "GET returned bytes"
        except DataUnavailable as exc:
            get_succeeded = False
            observed = str(exc)
        return {
            "scenario": "two-simultaneous-storage-actor-crashes",
            "injection_layer": "two Ray actors on one local Ray host; not two physical nodes",
            "failed_nodes": failed_nodes,
            "initial_acknowledged_nodes": put["stored_on"],
            "get_succeeded": get_succeeded,
            "observed": observed,
            "interpretation": "RF=2 loses availability when both copies fail; this is a counterexample to level-two continuity",
        }
    finally:
        _cleanup(metadata, nodes)


def run_bounded_load_profile(root: Path, payload_size: int = 64 * 1024) -> dict:
    driver, metadata, nodes, _roots = _make_driver(root, delay_s=0.025)
    payload = b"L" * payload_size
    levels = []
    try:
        for clients in (1, 4, 12):
            barrier = threading.Barrier(clients)

            def put(
                index: int, barrier: threading.Barrier = barrier, clients: int = clients
            ) -> tuple[float, dict]:
                barrier.wait(timeout=20)
                started = time.monotonic()
                result = driver.put(
                    f"course/load-{clients}/{index}",
                    payload,
                    request_id=f"course-load-{clients}-{index}",
                )
                return time.monotonic() - started, result

            started_level = time.monotonic()
            samples = []
            with ThreadPoolExecutor(max_workers=clients) as pool:
                futures = [pool.submit(put, index) for index in range(clients)]
                for future in as_completed(futures, timeout=120):
                    samples.append(future.result())
            elapsed = time.monotonic() - started_level
            latencies = sorted(duration for duration, _ in samples)
            levels.append(
                {
                    "simultaneous_clients": clients,
                    "logical_puts": len(samples),
                    "payload_bytes_each": payload_size,
                    "elapsed_s": round(elapsed, 3),
                    "throughput_puts_per_s": round(len(samples) / elapsed, 3),
                    "latency_p50_s": round(statistics.median(latencies), 3),
                    "latency_p95_s": round(
                        latencies[min(len(latencies) - 1, int(0.95 * len(latencies)))],
                        3,
                    ),
                    "completed_with_quorum": len(samples),
                    "storage_attempts": sum(
                        len(result["attempts"]) for _, result in samples
                    ),
                }
            )
        return {
            "scenario": "bounded-concurrent-load-profile",
            "workload": "closed-loop simultaneous PUT bursts; actor processing delay 25 ms",
            "levels": levels,
            "scope_limit": "This is a bounded local load profile, not sustained open-loop overload; no queue-depth or admission-control metric is exposed.",
        }
    finally:
        _cleanup(metadata, nodes)


def run_large_objects(root: Path) -> dict:
    driver, metadata, nodes, _roots = _make_driver(root)
    sizes = (256 * 1024, 4 * 1024 * 1024, 16 * 1024 * 1024)
    rows = []
    try:
        for index, size in enumerate(sizes):
            payload = bytes((index + offset) % 251 for offset in range(size))
            checksum = hashlib.sha256(payload).hexdigest()
            key = f"course/large-object-{size}.bin"
            started = time.monotonic()
            put = driver.put(
                key,
                payload,
                request_id=f"course-large-object-{size}",
            )
            put_s = time.monotonic() - started
            get_started = time.monotonic()
            actual = driver.get(key)
            get_s = time.monotonic() - get_started
            rows.append(
                {
                    "bytes": size,
                    "put_s": round(put_s, 3),
                    "get_s": round(get_s, 3),
                    "expected_sha256": checksum,
                    "actual_sha256": hashlib.sha256(actual).hexdigest(),
                    "checksum_matches": actual == payload
                    and put["object"]["checksum"] == checksum,
                    "acknowledged_replicas": put["stored_on"],
                }
            )
        return {
            "scenario": "w8-large-object-roundtrip",
            "sizes_tested_bytes": list(sizes),
            "results": rows,
            "scope_limit": "Ray driver buffers the full bytes value; this does not prove streaming or the native 64 MiB API limit.",
        }
    finally:
        _cleanup(metadata, nodes)


SCENARIOS = {
    "message-loss": run_message_loss,
    "partition-heal": run_partition_heal,
    "ack-loss": run_acknowledged_replica_loss,
    "two-failures": run_two_storage_failures,
    "load-profile": run_bounded_load_profile,
    "large-objects": run_large_objects,
}


def _scenario_root(name: str) -> Path:
    repo_root = Path(__file__).resolve().parents[2]
    parent = repo_root / ".tmp" / "p16-course-experiments"
    parent.mkdir(parents=True, exist_ok=True)
    path = parent / f"{name}-{uuid.uuid4().hex}"
    path.mkdir()
    return path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=[*SCENARIOS, "all"])
    parser.add_argument(
        "--output",
        help="JSON path for one scenario, or evidence directory for all",
    )
    args = parser.parse_args()
    started_ray = not ray.is_initialized()
    if started_ray:
        init_ray()
    output = Path(args.output) if args.output else None
    try:
        prepare_blob_store_for_windows()
        if args.scenario == "all":
            output_dir = output or Path("docs/fase1/evidencia/curso-p16")
            output_dir.mkdir(parents=True, exist_ok=True)
            summary = {
                "scenario": "p16-course-gap-experiments",
                "experiment_group": "P16/F0-F21/W1-W8",
                "ray_version": ray.__version__,
                "alive_ray_nodes": sum(1 for node in ray.nodes() if node.get("Alive")),
                "completed_scenarios": [],
            }
            for name, run in SCENARIOS.items():
                root = _scenario_root(name)
                try:
                    result = run(root)
                finally:
                    shutil.rmtree(root, ignore_errors=True)
                result.update(
                    experiment_group="P16/F0-F21/W1-W8",
                    ray_version=ray.__version__,
                    alive_ray_nodes=sum(1 for node in ray.nodes() if node.get("Alive")),
                )
                emit(result, str(output_dir / f"{name}.json"))
                summary["completed_scenarios"].append(name)
            emit(summary, str(output_dir / "summary.json"))
        else:
            root = _scenario_root(args.scenario)
            try:
                result = SCENARIOS[args.scenario](root)
            finally:
                shutil.rmtree(root, ignore_errors=True)
            result.update(
                experiment_group="P16/F0-F21/W1-W8",
                ray_version=ray.__version__,
                alive_ray_nodes=sum(1 for node in ray.nodes() if node.get("Alive")),
            )
            emit(result, str(output) if output else None)
    finally:
        shutdown_ray(started_ray)


if __name__ == "__main__":
    main()
