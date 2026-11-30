"""Renderiza informes HTML a partir de las evidencias JSON ya guardadas."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from ray_proto.experiments.common import write_html_report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--directory",
        type=Path,
        default=Path("docs/fase1/evidencia/r4"),
        help="directorio que contiene las salidas JSON de R4",
    )
    args = parser.parse_args()
    json_files = sorted(args.directory.glob("*.json"))
    if not json_files:
        parser.error(f"no hay archivos JSON en {args.directory}")
    for source in json_files:
        result = json.loads(source.read_text(encoding="utf-8"))
        target = source.with_suffix(".html")
        write_html_report(result, target)
        print(f"Informe creado: {target}")


if __name__ == "__main__":
    main()
