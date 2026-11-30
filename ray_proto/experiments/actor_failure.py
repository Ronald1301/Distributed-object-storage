"""Mata StorageNode durante PUT/GET y mide resultado ambiguo (issue #33)."""

from __future__ import annotations

import argparse
import hashlib
import json
import time
from pathlib import Path

import ray

from ray_proto.experiments.common import (
    emit,
    init_ray,
    prepare_blob_store_for_windows,
    shutdown_ray,
    temporary_directory,
    wait_for_file,
)
from ray_proto.storage_actor import _StorageNode


@ray.remote
class PausingStorageNode:
    def __init__(self, root: str):
        prepare_blob_store_for_windows()
        self.node = _StorageNode(root)

    def put_then_pause(
        self, blob_id: str, data: bytes, checksum: str, reached: str
    ) -> dict:
        self.node.put(blob_id, data, checksum)
        Path(reached).write_text(
            "PUT persistido; respuesta todavía no enviada", encoding="utf-8"
        )
        while True:
            time.sleep(0.05)

    def get_then_pause(self, blob_id: str, reached: str) -> bytes | None:
        result = self.node.get(blob_id)
        evidence = {
            "found": result is not None,
            "sha256": hashlib.sha256(result).hexdigest()
            if result is not None
            else None,
            "size": len(result) if result is not None else None,
        }
        Path(reached).write_text(json.dumps(evidence), encoding="utf-8")
        while True:
            time.sleep(0.05)


def observe_error(ref: ray.ObjectRef) -> dict[str, str | bool]:
    try:
        ray.get(ref, timeout=15)
    except ray.exceptions.RayError as exc:
        return {
            "type": type(exc).__name__,
            "is_ray_actor_error": isinstance(exc, ray.exceptions.RayActorError),
        }
    return {"type": "sin error", "is_ray_actor_error": False}


def run_case(operation: str, root: Path, case_dir: Path) -> dict:
    case_dir.mkdir(parents=True, exist_ok=True)
    data = b"payload para experimento de fallo"
    blob_id = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
    checksum = hashlib.sha256(data).hexdigest()
    if operation == "get":
        prepare_blob_store_for_windows()
        _StorageNode(root).put(blob_id, data, checksum)
    actor = PausingStorageNode.options(max_restarts=0, max_task_retries=0).remote(
        str(root)
    )

    reached = case_dir / f"{operation}-efecto-observado"
    started_at = time.monotonic()
    if operation == "put":
        ref = actor.put_then_pause.remote(blob_id, data, checksum, str(reached))
    else:
        ref = actor.get_then_pause.remote(blob_id, str(reached))
    wait_for_file(reached)
    ray.kill(actor, no_restart=True)
    client_error = observe_error(ref)

    persisted = None
    get_evidence = None
    if operation == "put":
        prepare_blob_store_for_windows()
        persisted_data = _StorageNode(root).get(blob_id)
        persisted = persisted_data == data
    else:
        get_evidence = json.loads(reached.read_text(encoding="utf-8"))
    return {
        "operation": operation.upper(),
        "injection_point": "después del efecto local y antes de devolver la respuesta",
        "client_error": client_error,
        "effect_observed_before_kill": True,
        "put_blob_persisted_after_kill": persisted,
        "get_read_observation": get_evidence,
        "seconds_until_kill": round(time.monotonic() - started_at, 3),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", help="guarda el resultado JSON aquí")
    args = parser.parse_args()
    started = init_ray()
    try:
        with temporary_directory("p16-r4-failure-") as tmp:
            base = Path(tmp)
            results = {
                "ray_version": ray.__version__,
                "put": run_case("put", base / "put-store", base / "put"),
                "get": run_case("get", base / "get-store", base / "get"),
            }
            emit(results, args.output)
    finally:
        shutdown_ray(started)


if __name__ == "__main__":
    main()
