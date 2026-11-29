"""Ayudas compartidas por los experimentos R4."""
from __future__ import annotations

import json
import os
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import ray


def init_ray() -> bool:
    """Inicia Ray local si este proceso todavía no está conectado."""
    started = not ray.is_initialized()
    if started:
        repo_root = str(Path(__file__).resolve().parents[2])
        paths = [item for item in os.environ.get("PYTHONPATH", "").split(os.pathsep) if item]
        if repo_root not in paths:
            os.environ["PYTHONPATH"] = os.pathsep.join([repo_root, *paths])
        if repo_root not in sys.path:
            sys.path.insert(0, repo_root)
        ray.init(num_cpus=4, include_dashboard=False, log_to_driver=False)
    return started


def shutdown_ray(started: bool) -> None:
    if started:
        ray.shutdown()


def temporary_directory(prefix: str) -> tempfile.TemporaryDirectory:
    """Usa el workspace: los workers de Ray en Windows no acceden a %TEMP%."""
    repo_root = Path(__file__).resolve().parents[2]
    return tempfile.TemporaryDirectory(prefix=prefix, dir=repo_root)


def wait_for_file(path: Path, timeout_s: float = 30) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if path.exists():
            return
        time.sleep(0.02)
    raise TimeoutError(f"no apareció {path} en {timeout_s} s")


def emit(result: dict[str, Any], output: str | None = None) -> None:
    rendered = json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True)
    print(rendered, flush=True)
    if output:
        target = Path(output)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(rendered + "\n", encoding="utf-8")


def prepare_blob_store_for_windows() -> None:
    """Omite solo fsync de directorio, que Windows no permite abrir como archivo."""
    if os.name == "nt":
        from ray_proto import storage_actor

        storage_actor._blob_store._fsync_dir = lambda _path: None
