"""Punto de entrada: `uvicorn app.main:app` (lo usa el Dockerfile)."""
from __future__ import annotations

import logging
import os

from .config import load_settings
from .node import BovedaNode
from .server import create_app

logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")

app = create_app(BovedaNode(load_settings()), manage_lifecycle=True)
