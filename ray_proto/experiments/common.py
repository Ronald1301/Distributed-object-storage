"""Ayudas compartidas por los experimentos R4."""

from __future__ import annotations

import html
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
        paths = [
            item for item in os.environ.get("PYTHONPATH", "").split(os.pathsep) if item
        ]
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
        write_html_report(result, target.with_suffix(".html"))


def write_html_report(result: dict[str, Any], target: Path) -> None:
    """Write a self-contained, offline HTML view next to an experiment's JSON."""
    target.parent.mkdir(parents=True, exist_ok=True)
    title = target.stem.replace("_", " ").replace("-", " ").title()
    experiment_group = str(result.get("experiment_group", "R4"))
    metrics = _report_metrics(result)
    sections = _report_sections(result)
    raw_json = html.escape(
        json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True)
    )
    metric_markup = "\n".join(
        f'<article class="metric"><span>{html.escape(label)}</span>'
        f"<strong>{html.escape(value)}</strong></article>"
        for label, value in metrics
    )
    section_markup = "\n".join(sections)
    document = f"""<!doctype html>
<html lang="es">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{html.escape(title)} · Experimento {html.escape(experiment_group)}</title>
  <style>
    :root {{ color-scheme: light; font-family: Inter, ui-sans-serif, system-ui, sans-serif;
      background: #f3f6fb; color: #172033; }}
    body {{ margin: 0; }}
    header {{ padding: 2.5rem max(1.25rem, calc((100% - 1040px) / 2));
      color: white; background: linear-gradient(120deg, #172554, #2563eb); }}
    header p {{ margin: .4rem 0 0; color: #dbeafe; }}
    main {{ max-width: 1040px; margin: 1.5rem auto; padding: 0 1.25rem 3rem; }}
    .metrics {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
      gap: .8rem; margin-bottom: 1rem; }}
    .metric, .panel {{ background: white; border: 1px solid #dce4f0; border-radius: 14px;
      box-shadow: 0 5px 20px #1725540a; }}
    .metric {{ padding: 1rem; }} .metric span {{ display: block; color: #526078; font-size: .86rem; }}
    .metric strong {{ display: block; margin-top: .35rem; overflow-wrap: anywhere; }}
    .panel {{ padding: 1.1rem 1.25rem; margin-top: 1rem; }}
    h1 {{ margin: 0; font-size: clamp(1.7rem, 4vw, 2.5rem); }} h2 {{ margin-top: 0; }}
    .result-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(250px, 1fr)); gap: .8rem; }}
    .result {{ padding: 1rem; border-radius: 10px; background: #f4f7fc; overflow-wrap: anywhere; }}
    .result h3 {{ margin: 0 0 .6rem; color: #1d4ed8; }}
    dl {{ display: grid; grid-template-columns: minmax(120px, 1fr) 2fr; gap: .4rem .8rem; margin: 0; }}
    dt {{ color: #526078; }} dd {{ margin: 0; font-weight: 600; }}
    pre {{ max-height: 32rem; overflow: auto; padding: 1rem; border-radius: 10px;
      color: #e2e8f0; background: #111827; font-size: .86rem; }}
    a {{ color: #1d4ed8; }} footer {{ margin-top: 1.5rem; color: #526078; font-size: .9rem; }}
  </style>
</head>
<body>
  <header><h1>{html.escape(title)}</h1><p>Informe visual autocontenido · Fase 1, experimento {html.escape(experiment_group)}</p></header>
  <main>
    <section class="metrics" aria-label="Indicadores">{metric_markup}</section>
    <section class="panel"><h2>Resultados</h2><div class="result-grid">{section_markup}</div></section>
    <section class="panel"><h2>Salida JSON completa</h2><details><summary>Mostrar evidencia sin resumir</summary>
      <pre><code>{raw_json}</code></pre></details></section>
    <footer>Generado a partir de la salida JSON guardada. Los datos no se recalculan ni se alteran.</footer>
  </main>
</body>
</html>
"""
    target.write_text(document, encoding="utf-8")


def _report_metrics(result: dict[str, Any]) -> list[tuple[str, str]]:
    """Pick concise observed values for the visual header without inferring outcomes."""
    metrics: list[tuple[str, str]] = []
    keys = (
        "ray_version",
        "operation",
        "injected_delay_s",
        "final_version",
        "retry_reused_task_id",
        "unready_count_after_wait",
    )
    for key in keys:
        if key in result:
            metrics.append((key.replace("_", " ").title(), str(result[key])))
    for key, value in result.items():
        if isinstance(value, dict) and "elapsed_s" in value:
            metrics.append((key.replace("_", " ").title(), f"{value['elapsed_s']} s"))
    return metrics or [("Campos", str(len(result)))]


def _report_sections(result: dict[str, Any]) -> list[str]:
    sections = []
    for key, value in result.items():
        if isinstance(value, dict):
            entries = value.items()
        else:
            entries = [("valor", value)]
        rows = []
        for field, item in entries:
            if isinstance(item, (dict, list)):
                display = json.dumps(item, ensure_ascii=False, sort_keys=True)
            else:
                display = str(item)
            rows.append(
                f"<dt>{html.escape(str(field).replace('_', ' '))}</dt>"
                f"<dd>{html.escape(display)}</dd>"
            )
        sections.append(
            f'<article class="result"><h3>{html.escape(str(key).replace("_", " ").title())}</h3>'
            f"<dl>{''.join(rows)}</dl></article>"
        )
    return sections


def prepare_blob_store_for_windows() -> None:
    """Omite solo fsync de directorio, que Windows no permite abrir como archivo."""
    if os.name == "nt":
        from ray_proto import storage_actor

        storage_actor._blob_store._fsync_dir = lambda _path: None
