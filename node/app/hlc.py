"""Reloj lógico híbrido (HLC) para ordenar versiones sin coordinador.

Cada versión de un objeto (y cada cambio de membresía) lleva un sello

    "<ms físicos 13 dígitos>.<contador 5 dígitos>.<node_id>"

que se compara como texto: primero el tiempo físico, luego el contador
lógico y, si todo empata, el id del nodo. Es un ORDEN TOTAL: dos nodos que
comparan las mismas dos versiones eligen siempre la misma ganadora
(last-writer-wins determinista), sin hablar entre ellos.

Propiedades (Kulkarni et al., 2014):
  * Monótono en cada nodo aunque el reloj del sistema retroceda.
  * Si un nodo ha visto el sello s (observe), todo sello que genere después
    es mayor que s: una sobrescritura que conoce la versión anterior siempre
    gana, aunque los relojes de los nodos no estén sincronizados.
  * Se mantiene cerca del tiempo real (sirve para caducar lápidas).
"""
from __future__ import annotations

import threading
import time
from collections.abc import Callable

ZERO = ""  # menor que cualquier sello


def _wall_ms() -> int:
    return int(time.time() * 1000)


def make_stamp(physical_ms: int, logical: int, node_id: str) -> str:
    return f"{physical_ms:013d}.{logical:05d}.{node_id}"


def parse_stamp(stamp: str) -> tuple[int, int, str]:
    physical, logical, node_id = stamp.split(".", 2)
    return int(physical), int(logical), node_id


def stamp_ms(stamp: str) -> int:
    """Componente física del sello (ms desde epoch)."""
    return int(stamp.split(".", 1)[0]) if stamp else 0


class HLC:
    def __init__(self, node_id: str, wall_ms: Callable[[], int] = _wall_ms):
        if "." in node_id:
            raise ValueError("el id del nodo no puede contener '.'")
        self.node_id = node_id
        self._wall = wall_ms
        self._l = 0
        self._c = 0
        self._lock = threading.Lock()

    def now(self) -> str:
        """Sello para un evento local (una escritura que coordina este nodo)."""
        with self._lock:
            pt = self._wall()
            if pt > self._l:
                self._l, self._c = pt, 0
            else:
                self._c += 1
            return make_stamp(self._l, self._c, self.node_id)

    def observe(self, stamp: str | None) -> None:
        """Incorpora un sello recibido de otro nodo."""
        if not stamp:
            return
        remote_l, remote_c, _ = parse_stamp(stamp)
        with self._lock:
            pt = self._wall()
            new_l = max(self._l, remote_l, pt)
            if new_l == self._l and new_l == remote_l:
                self._c = max(self._c, remote_c) + 1
            elif new_l == self._l:
                self._c += 1
            elif new_l == remote_l:
                self._c = remote_c + 1
            else:
                self._c = 0
            self._l = new_l
