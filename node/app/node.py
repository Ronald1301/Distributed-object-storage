"""Un nodo de Bóveda: junta las piezas y ejecuta los bucles de fondo.

Todos los nodos son iguales. Cada uno:
  * atiende la API pública (cualquier nodo coordina cualquier petición);
  * guarda bloques y la réplica de metadatos de las claves que le tocan;
  * sondea a los demás (heartbeats) y decide localmente quién está caído;
  * difunde la tabla de miembros por gossip;
  * repara SUS copias (anti-entropía, re-replicación, handoff, GC, scrub).

Ninguna de estas tareas depende de un nodo concreto: si cae cualquiera, el
resto sigue funcionando (no hay punto único de fallo).
"""
from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Coroutine
from pathlib import Path
from typing import Any

import httpx

from .blob_store import BlobStore
from .config import Settings
from .coordinator import Coordinator
from .docker_admin import DockerAdmin
from .faults import Faults
from .hlc import HLC
from .live import Events, LiveFeed
from .local_admin import LocalAdmin
from .local_ops import LocalOps
from .membership import DOWN, Membership
from .meta_store import MetaStore
from .repair import Repairer
from .rpc import PeerError, Rpc

log = logging.getLogger("boveda.node")


class BovedaNode:
    def __init__(self, settings: Settings, transport: httpx.AsyncBaseTransport | None = None,
                 docker_transport: httpx.AsyncBaseTransport | None = None):
        self.s = settings
        self.id = settings.node_id
        self.hlc = HLC(self.id)
        self.feed = LiveFeed(self.id)
        self.events = Events(self.feed)
        data = Path(settings.data_dir)
        self.blobs = BlobStore(data)
        self.meta = MetaStore(data / "meta.sqlite3")
        self.faults = Faults()
        self.membership = Membership(settings, self.hlc, self.meta, self.events)
        self.local = LocalOps(self)
        self.rpc = Rpc(self, transport)
        self.coordinator = Coordinator(self)
        self.repairer = Repairer(self)
        self.docker: DockerAdmin | None = (
            DockerAdmin(self, docker_transport) if settings.docker_admin or docker_transport else None)
        # sin Docker, los nodos son procesos de esta máquina (./boveda local)
        self.processes: LocalAdmin | None = (
            LocalAdmin(self, settings.local_state_dir) if settings.local_state_dir and not self.docker else None)
        self.started_at = time.time()
        self._tasks: set[asyncio.Task] = set()
        self._loops: list[asyncio.Task] = []
        self._wake: asyncio.Event | None = None
        self.running = False

    # ============================================================= arranque
    async def start(self, background: bool = True) -> None:
        leftovers = self.blobs.init()
        await self.meta.init()
        await self.membership.load()
        self._wake = asyncio.Event()
        self.running = True
        counts = await self.meta.counts()
        self.events.record(
            "node.start", f"{self.id} arranca en {self.s.node_url} con {counts['records']} objeto(s) en su réplica"
            + (f" ({leftovers} escritura(s) interrumpida(s) limpiadas de tmp/)" if leftovers else ""),
            node_id=self.id)
        await self.join()
        if background:
            self._loops = [
                asyncio.create_task(self._every(self.s.heartbeat_interval_s, self.heartbeat_round), name="heartbeat"),
                asyncio.create_task(self._every(self.s.gossip_interval_s, self.gossip_round), name="gossip"),
                asyncio.create_task(self._repair_loop(), name="repair"),
                asyncio.create_task(self._scrub_loop(), name="scrub"),
            ]

    async def stop(self) -> None:
        self.running = False
        for task in [*self._loops, *self._tasks]:
            task.cancel()
        await asyncio.gather(*self._loops, *self._tasks, return_exceptions=True)
        self._loops.clear()
        self._tasks.clear()
        await self.rpc.close()
        if self.docker is not None:
            await self.docker.close()
        await self.meta.close()

    def spawn(self, coro: Coroutine[Any, Any, Any]) -> asyncio.Task:
        """Tarea en segundo plano con referencia guardada (y error registrado)."""
        task = asyncio.create_task(coro)
        self._tasks.add(task)

        def _done(t: asyncio.Task) -> None:
            self._tasks.discard(t)
            if not t.cancelled() and t.exception() is not None:
                log.warning("tarea de fondo falló: %r", t.exception())
        task.add_done_callback(_done)
        return task

    def repair_soon(self) -> None:
        if self._wake is not None:
            self._wake.set()

    # ============================================================ membresía
    async def join(self, urls: list[str] | None = None) -> list[str]:
        """Contacta con las semillas: les envía mi tabla y fusiona la suya."""
        reached = []
        for url in urls if urls is not None else list(self.s.seeds):
            if url.rstrip("/") == self.s.node_url:
                continue
            try:
                members = await self.rpc.gossip_url(url, self.membership.all())
            except PeerError as exc:
                log.info("semilla %s no responde: %s", url, exc)
                continue
            await self.membership.merge(members)
            reached.append(url)
        if reached:
            self.repair_soon()
        return reached

    async def heartbeat_round(self) -> None:
        peers = self.membership.peers()
        if not peers:
            return
        results = await self.rpc.gather(peers, self.rpc.ping)
        changed = False
        for peer, result in results.items():
            before = self.membership.state(peer)
            if isinstance(result, Exception):
                self.membership.heartbeat_failed(peer, str(result)[:200])
            else:
                self.membership.heartbeat_ok(peer, {k: result.get(k) for k in
                                                    ("records", "blob_count", "used_bytes", "boot")})
                if result.get("stamp") and result.get("stamp") != (self.membership.get(peer) or {}).get("stamp"):
                    self.spawn(self._gossip_with(peer))
            after = self.membership.state(peer)
            changed |= (before == DOWN) != (after == DOWN)
        if changed:
            self.repair_soon()

    async def _gossip_with(self, peer: str) -> None:
        try:
            members = await self.rpc.gossip(peer, self.membership.all())
            if await self.membership.merge(members):
                self.repair_soon()
        except PeerError:
            pass

    async def gossip_round(self) -> None:
        alive = [p for p in self.membership.peers() if self.membership.alive(p)]
        if not alive:  # solo: se reintenta con las semillas (por si acabamos de arrancar todos)
            if self.s.seeds:
                await self.join()
            return
        targets = random.sample(alive, min(self.s.gossip_fanout, len(alive)))
        await asyncio.gather(*(self._gossip_with(t) for t in targets))

    # ========================================================= bucles fondo
    async def _every(self, interval: float, fn: Any) -> None:
        while self.running:
            try:
                await fn()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("bucle %s", getattr(fn, "__name__", fn))
            await asyncio.sleep(interval)

    async def _repair_loop(self) -> None:
        assert self._wake is not None
        await asyncio.sleep(min(2.0, self.s.repair_interval_s))
        while self.running:
            try:
                await self.repairer.run_once("loop")
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("ciclo de reparación")
            self._wake.clear()
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=self.s.repair_interval_s)
                await asyncio.sleep(0.3)  # agrupa varios avisos seguidos en un solo ciclo
            except TimeoutError:
                pass

    async def _scrub_loop(self) -> None:
        while self.running:
            await asyncio.sleep(self.s.scrub_interval_s)
            try:
                await self.repairer.scrub_once("loop")
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("scrub")
