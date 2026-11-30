"""Comprueba si una tarea no lista en ray.wait continúa ejecutándose (issue #33)."""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import ray

from ray_proto.experiments.common import (
    emit,
    init_ray,
    shutdown_ray,
    temporary_directory,
    wait_for_file,
)


@ray.remote
def slow_task(started: str, finished: str, delay_s: float) -> str:
    Path(started).write_text("started", encoding="utf-8")
    time.sleep(delay_s)
    Path(finished).write_text("finished", encoding="utf-8")
    return "slow-result"


@ray.remote
def fast_task() -> str:
    return "fast-result"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", help="guarda el resultado JSON aquí")
    args = parser.parse_args()
    started_ray = init_ray()
    try:
        with temporary_directory("p16-r4-wait-") as tmp:
            root = Path(tmp)
            slow_started = root / "slow-started"
            slow_finished = root / "slow-finished"
            slow = slow_task.remote(str(slow_started), str(slow_finished), 2.0)
            wait_for_file(slow_started)
            fast = fast_task.remote()
            ready, remaining = ray.wait([slow, fast], num_returns=1, timeout=10)
            immediate = slow_finished.exists()
            ready_results = [ray.get(ref) for ref in ready]
            slow_result = ray.get(slow, timeout=10)
            emit(
                {
                    "ray_version": ray.__version__,
                    "ready_result": ready_results,
                    "unready_count_after_wait": len(remaining),
                    "slow_finished_immediately_after_wait": immediate,
                    "slow_finished_later": slow_finished.exists(),
                    "slow_task_result": slow_result,
                },
                args.output,
            )
    finally:
        shutdown_ray(started_ray)


if __name__ == "__main__":
    main()
