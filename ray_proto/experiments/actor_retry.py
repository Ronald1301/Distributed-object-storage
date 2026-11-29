"""Observa el resultado y task ID al reintentar una tarea de actor (issue #33)."""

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
class EffectActor:
    def record_then_pause(self, trace: str, first_attempt: str) -> str:
        task_id = str(ray.get_runtime_context().get_task_id())
        trace_path = Path(trace)
        previous_executions = (
            len(trace_path.read_text(encoding="utf-8").splitlines())
            if trace_path.exists()
            else 0
        )
        with trace_path.open("a", encoding="utf-8") as stream:
            stream.write(task_id + "\n")
            stream.flush()
        if previous_executions == 0:
            Path(first_attempt).write_text(task_id, encoding="utf-8")
            time.sleep(60)
        return task_id


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", help="guarda el resultado JSON aquí")
    args = parser.parse_args()
    started = init_ray()
    try:
        with temporary_directory("p16-r4-retry-") as tmp:
            root = Path(tmp)
            trace = root / "executed-task-ids.txt"
            reached = root / "first-attempt"
            actor = EffectActor.options(max_restarts=1).remote()
            ref = actor.record_then_pause.options(max_task_retries=1).remote(
                str(trace), str(reached)
            )
            wait_for_file(reached)
            task_id_first = reached.read_text(encoding="utf-8")
            ray.kill(actor, no_restart=False)
            client_result = None
            client_error = None
            try:
                client_result = ray.get(ref, timeout=45)
            except ray.exceptions.RayError as exc:
                client_error = type(exc).__name__
            task_ids = trace.read_text(encoding="utf-8").splitlines()
            emit(
                {
                    "ray_version": ray.__version__,
                    "max_restarts": 1,
                    "max_task_retries": 1,
                    "task_id_first_execution": task_id_first,
                    "task_ids_seen_in_effect_log": task_ids,
                    "retry_reused_task_id": len(task_ids) > 1
                    and len(set(task_ids)) == 1,
                    "client_result": client_result,
                    "client_error": client_error,
                },
                args.output,
            )
    finally:
        shutdown_ray(started)


if __name__ == "__main__":
    main()
