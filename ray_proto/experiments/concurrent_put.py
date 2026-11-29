"""Dos PUT concurrentes sobre la misma clave vía StorageNode y MetadataService."""

from __future__ import annotations

import argparse
import hashlib
import time
import uuid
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
from ray_proto.metadata_actor import get_or_create_metadata_service
from ray_proto.storage_actor import _StorageNode


@ray.remote
class ExperimentStorageNode:
    def __init__(self, root: str):
        prepare_blob_store_for_windows()
        self.node = _StorageNode(root)

    def put(self, blob_id: str, data: bytes, checksum: str, object_id: str) -> dict:
        return self.node.put(blob_id, data, checksum, object_id)

    def get(self, blob_id: str) -> bytes | None:
        return self.node.get(blob_id)


@ray.remote
def concurrent_put(
    label: str,
    blob_id: str,
    payload: bytes,
    metadata,
    storage,
    ready_dir: str,
    start_path: str,
) -> dict:
    Path(ready_dir, label).write_text("ready", encoding="utf-8")
    while not Path(start_path).exists():
        time.sleep(0.01)
    reserved = ray.get(metadata.reserve.remote("r4", "same-key"))
    checksum = hashlib.sha256(payload).hexdigest()
    stored = ray.get(storage.put.remote(blob_id, payload, checksum, reserved["id"]))
    obj, created = ray.get(
        metadata.commit_version.remote(
            object_id=reserved["id"],
            blob_id=blob_id,
            size=len(payload),
            checksum=checksum,
            content_type="application/octet-stream",
            user_metadata={"writer": label},
            node_ids=["storage-r4"],
            request_id=f"r4-{label}",
        )
    )
    return {
        "writer": label,
        "object_id": reserved["id"],
        "version": obj["version"],
        "blob_id": stored["blob_id"],
        "checksum": checksum,
        "created": created,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", help="guarda el resultado JSON aquí")
    args = parser.parse_args()
    started = init_ray()
    try:
        with temporary_directory("p16-r4-concurrent-") as tmp:
            root = Path(tmp)
            prepare_blob_store_for_windows()
            metadata = get_or_create_metadata_service(
                root / "metadata",
                name=f"p16-r4-{uuid.uuid4().hex}",
                detached=False,
                max_restarts=1,
                snapshot_every=0,
            )
            storage = ExperimentStorageNode.options(max_restarts=0).remote(
                str(root / "storage")
            )
            ready_dir = root / "ready"
            ready_dir.mkdir()
            start_path = root / "start"
            calls = [
                concurrent_put.remote(
                    "A",
                    "01ARZ3NDEKTSV4RRFFQ69G5FAV",
                    b"contenido-A",
                    metadata,
                    storage,
                    str(ready_dir),
                    str(start_path),
                ),
                concurrent_put.remote(
                    "B",
                    "01ARZ3NDEKTSV4RRFFQ69G5FAW",
                    b"contenido-B",
                    metadata,
                    storage,
                    str(ready_dir),
                    str(start_path),
                ),
            ]
            try:
                try:
                    wait_for_file(ready_dir / "A", timeout_s=20)
                    wait_for_file(ready_dir / "B", timeout_s=20)
                except TimeoutError as exc:
                    failures = []
                    for call in calls:
                        try:
                            ray.get(call, timeout=2)
                        except ray.exceptions.RayError as task_exc:
                            failures.append(f"{type(task_exc).__name__}: {task_exc}")
                    message = f"clientes no llegaron a la barrera; tareas={failures}"
                    raise RuntimeError(message) from exc
                start_path.write_text("go", encoding="utf-8")
                results = ray.get(calls, timeout=60)
                final_obj = ray.get(metadata.find_active.remote("r4", "same-key"))
                final_replica = ray.get(storage.get.remote(final_obj["blob_id"]))
                expected_checksum = hashlib.sha256(final_replica).hexdigest()
                emit(
                    {
                        "ray_version": ray.__version__,
                        "writes": sorted(results, key=lambda item: item["writer"]),
                        "final_version": final_obj["version"],
                        "final_writer": final_obj["user_metadata"]["writer"],
                        "final_checksum_matches_stored_blob": (
                            final_obj["checksum"] == expected_checksum
                        ),
                        "final_payload": final_replica.decode("utf-8"),
                    },
                    args.output,
                )
            finally:
                try:
                    ray.get(metadata.close.remote(), timeout=5)
                except ray.exceptions.RayError:
                    pass
                ray.kill(metadata, no_restart=True)
                ray.kill(storage, no_restart=True)
    finally:
        shutdown_ray(started)


if __name__ == "__main__":
    main()
