"""Inyección de fallos de red A NIVEL DE APLICACIÓN (sólo para pruebas y demo).

Permite reproducir escenarios que Docker no da directamente:
  * partición: este nodo deja de poder hablar con ciertos nodos
    (se configura en los dos lados para que sea simétrica);
  * pérdida de mensajes: cada petición saliente se descarta con probabilidad p;
  * nodo lento: cada petición que RECIBE este nodo se retrasa N ms.

No cambia ninguna regla del sistema: el código de replicación ve exactamente
los mismos errores que vería con una red real (conexión rechazada/timeout).
"""
from __future__ import annotations

import random
from dataclasses import dataclass, field


@dataclass
class Faults:
    blocked: set[str] = field(default_factory=set)
    loss: float = 0.0
    delay_ms: int = 0
    rng: random.Random = field(default_factory=random.Random)

    def blocks(self, node_id: str | None) -> bool:
        return node_id is not None and node_id in self.blocked

    def drop(self) -> bool:
        return self.loss > 0 and self.rng.random() < self.loss

    def heal(self) -> None:
        self.blocked.clear()
        self.loss = 0.0
        self.delay_ms = 0

    def as_dict(self) -> dict:
        return {"blocked": sorted(self.blocked), "loss": self.loss, "delay_ms": self.delay_ms}

    def apply(self, config: dict) -> None:
        if "blocked" in config:
            self.blocked = set(config["blocked"] or [])
        if "loss" in config:
            self.loss = max(0.0, min(1.0, float(config["loss"] or 0)))
        if "delay_ms" in config:
            self.delay_ms = max(0, int(config["delay_ms"] or 0))
