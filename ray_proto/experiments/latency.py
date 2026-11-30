"""Inyecta latencia de aplicación en un StorageNode y compara PUT (issue #33)."""

from __future__ import annotations

import argparse
import hashlib
import time
from pathlib import Path

import ray

from ray_proto.experiments.common import (
    emit,
    init_ray,
    prepare_blob_store_for_windows,
    shutdown_ray,
    temporary_directory,
)
from ray_proto.storage_actor import _StorageNode


@ray.remote
class LatencyStorageNode:
    def __init__(self, root: str, delay_s: float):
        prepare_blob_store_for_windows()
        self.node = _StorageNode(root)
        self.delay_s = delay_s

    def put(self, blob_id: str, data: bytes, checksum: str) -> dict:
        time.sleep(self.delay_s)
        return self.node.put(blob_id, data, checksum)


def measure(actor, blob_id: str, data: bytes, checksum: str) -> dict:
    before = time.monotonic()
    response = ray.get(actor.put.remote(blob_id, data, checksum), timeout=60)
    return {"elapsed_s": round(time.monotonic() - before, 3), "response": response}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", help="guarda el resultado JSON aquí")
    parser.add_argument(
        "--delay", type=float, default=1.5, help="retardo artificial en segundos"
    )
    args = parser.parse_args()
    started = init_ray()
    try:
        data = b"latencia controlada"
        checksum = hashlib.sha256(data).hexdigest()
        with temporary_directory("p16-r4-latency-") as tmp:
            root = Path(tmp)
            fast = LatencyStorageNode.remote(str(root / "fast"), 0)
            slow = LatencyStorageNode.remote(str(root / "slow"), args.delay)
            fast_result = measure(fast, "01ARZ3NDEKTSV4RRFFQ69G5FAV", data, checksum)
            slow_result = measure(slow, "01ARZ3NDEKTSV4RRFFQ69G5FAW", data, checksum)
            ray.kill(fast, no_restart=True)
            ray.kill(slow, no_restart=True)
            emit(
                {
                    "ray_version": ray.__version__,
                    "injected_delay_s": args.delay,
                    "fast_node_put": fast_result,
                    "slow_node_put": slow_result,
                },
                args.output,
            )
    finally:
        shutdown_ray(started)


if __name__ == "__main__":
    main()
