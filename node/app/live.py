"""Actividad reciente de ESTE nodo (peticiones y eventos), en memoria.

Cada nodo lleva su propio feed con número de secuencia. La interfaz (/ui) y la
CLI piden a cualquier nodo `/cluster/feed`, que junta los feeds de todos los
nodos alcanzables: no hay un registro central de eventos (sería un punto
único de fallo). No se persiste: es sólo para observar el sistema en vivo.
"""
from __future__ import annotations

import logging
import uuid
from collections import deque
from datetime import datetime, timezone
from typing import Any

log = logging.getLogger("boveda.events")


class LiveFeed:
    def __init__(self, node_id: str, size: int = 2000):
        self.node_id = node_id
        self.boot_id = uuid.uuid4().hex[:8]  # cambia si el nodo se reinicia
        self._items: deque[dict] = deque(maxlen=size)
        self._seq = 0

    @property
    def seq(self) -> int:
        return self._seq

    def push(self, kind: str, **data: Any) -> dict:
        self._seq += 1
        item = {"seq": self._seq, "node": self.node_id,
                "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                "kind": kind, **data}
        self._items.append(item)
        return item

    def since(self, after: int, limit: int = 300) -> list[dict]:
        if after < 0:  # el cliente sólo quiere sincronizarse
            return []
        if after > self._seq:  # el nodo se reinició: se reenvía lo que haya
            after = 0
        return [item for item in self._items if item["seq"] > after][:limit]

    def events(self, limit: int = 50) -> list[dict]:
        return [i for i in self._items if i["kind"] == "event"][-limit:]


class Events:
    """Eventos del clúster vistos por este nodo (caídas, reparaciones, corrupción...)."""

    def __init__(self, feed: LiveFeed):
        self.feed = feed

    def record(self, type_: str, message: str, **data: Any) -> None:
        log.info("[%s] %s", type_, message)
        self.feed.push("event", type=type_, message=message, **data)
