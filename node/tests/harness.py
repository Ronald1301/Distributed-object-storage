"""Clúster virtual para los tests: N nodos Bóveda reales en un solo proceso.

Cada nodo es un BovedaNode completo con su app HTTP (FastAPI), su disco
(directorio temporal) y su SQLite. Las peticiones entre nodos pasan por HTTP
de verdad, pero en memoria: un transporte httpx enruta por nombre de host
(http://n3:9000 -> app de n3). Así se pueden simular sin Docker:

  * caída de un nodo (crash): deja de existir para la red; su disco se queda;
  * reinicio: un proceso nuevo sobre el mismo disco;
  * nodo congelado: las peticiones a él agotan el tiempo de espera;
  * particiones, pérdida de mensajes y lentitud (faults.py, igual que en Docker).

Los bucles de fondo NO se arrancan: los tests ejecutan heartbeats, gossip y
reparación paso a paso para que sean deterministas.
"""
from __future__ import annotations

import asyncio
import tempfile
from pathlib import Path
from typing import Any, Self

import httpx
from app.config import Settings
from app.node import BovedaNode
from app.server import create_app

FAST = {
    "replication_factor": 3, "write_quorum": 2, "read_quorum": 2, "chunk_size": 64 * 1024,
    # El clúster virtual comparte un event loop entre cinco o más nodos. En
    # Docker/Windows el event loop puede atrasarse bajo carga, por lo que los
    # pings necesitan margen. Los tests de nodo congelado usan un override corto.
    "peer_timeout_s": 5.0, "heartbeat_interval_s": 3.0, "suspect_after": 1, "down_after": 2, "recover_after": 1,
    "gossip_fanout": 10, "repair_delay_s": 0.0, "orphan_grace_s": 3600.0, "delete_grace_s": 0.0,
    "tombstone_ttl_s": 86_400.0, "max_copies_per_cycle": 10_000,
}


class Router(httpx.AsyncBaseTransport):
    """Red en memoria: host -> app ASGI de ese nodo."""

    def __init__(self) -> None:
        self.apps: dict[str, httpx.ASGITransport] = {}
        self.frozen: set[str] = set()

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host
        # httpx sólo aplica los timeouts en su transporte de red: aquí se emulan
        timeout = (request.extensions.get("timeout") or {}).get("read") or 30.0
        if host in self.frozen:  # proceso congelado (docker pause): no contesta nunca
            await asyncio.sleep(timeout)
            raise httpx.ReadTimeout(f"{host}: sin respuesta (congelado)", request=request)
        app = self.apps.get(host)
        if app is None:
            raise httpx.ConnectError(f"{host}: conexión rechazada (nodo caído)", request=request)
        try:
            return await asyncio.wait_for(app.handle_async_request(request), timeout)
        except TimeoutError:
            raise httpx.ReadTimeout(f"{host}: sin respuesta en {timeout} s", request=request) from None


class VirtualCluster:
    def __init__(self, size: int = 5, **overrides: Any):
        self._tmp = tempfile.TemporaryDirectory(prefix="boveda-test-")
        self.root = Path(self._tmp.name)
        self.size = size
        self.overrides = {**FAST, **overrides}
        self.router = Router()
        self.nodes: dict[str, BovedaNode] = {}
        self.settings: dict[str, Settings] = {}
        self._clients: list[httpx.AsyncClient] = []

    # ------------------------------------------------------------- ciclo vida
    async def __aenter__(self) -> Self:
        for i in range(1, self.size + 1):
            await self.add_node(f"n{i}", seeds=("http://n1:9000",) if i > 1 else ())
        await self.gossip(3)
        return self

    async def __aexit__(self, *exc: object) -> None:
        for client in self._clients:
            await client.aclose()
        for node in list(self.nodes.values()):
            await node.stop()
        self._tmp.cleanup()

    def _settings(self, node_id: str, weight: float, seeds: tuple[str, ...]) -> Settings:
        url = f"http://{node_id}:9000"
        return Settings(node_id=node_id, node_url=url, public_url=url, seeds=seeds, weight=weight,
                        data_dir=str(self.root / node_id), **self.overrides)

    async def add_node(self, node_id: str, weight: float = 1.0, seeds: tuple[str, ...] | None = None) -> BovedaNode:
        seeds = ("http://n1:9000",) if seeds is None else seeds
        self.settings[node_id] = self._settings(node_id, weight, seeds)
        return await self._boot(node_id)

    async def _boot(self, node_id: str) -> BovedaNode:
        node = BovedaNode(self.settings[node_id], transport=self.router)
        self.router.apps[node_id] = httpx.ASGITransport(app=create_app(node))
        self.nodes[node_id] = node
        await node.start(background=False)
        return node

    async def crash(self, node_id: str) -> None:
        """Muerte súbita del proceso: desaparece de la red; el disco se conserva."""
        self.router.apps.pop(node_id, None)
        node = self.nodes.pop(node_id)
        await node.stop()

    async def restart(self, node_id: str) -> BovedaNode:
        if node_id in self.nodes:
            await self.crash(node_id)
        return await self._boot(node_id)

    def freeze(self, node_id: str) -> None:
        self.router.frozen.add(node_id)

    def unfreeze(self, node_id: str) -> None:
        self.router.frozen.discard(node_id)

    # --------------------------------------------------------------- clientes
    def client(self, node_id: str) -> httpx.AsyncClient:
        client = httpx.AsyncClient(transport=self.router, base_url=f"http://{node_id}:9000", timeout=30)
        self._clients.append(client)
        return client

    @property
    def live(self) -> list[str]:
        return [n for n in sorted(self.nodes) if n not in self.router.frozen]

    # ------------------------------------------------------- pasos del sistema
    async def gossip(self, rounds: int = 1) -> None:
        for _ in range(rounds):
            await asyncio.gather(*(self.nodes[n].gossip_round() for n in self.live))

    async def heartbeats(self, rounds: int = 1) -> None:
        for _ in range(rounds):
            await asyncio.gather(*(self.nodes[n].heartbeat_round() for n in self.live))

    async def detect(self) -> None:
        """Rondas de heartbeat suficientes para que todos vean caídas y vueltas."""
        s = next(iter(self.settings.values()))
        await self.heartbeats(max(s.down_after, s.recover_after) + 1)

    async def repair(self, rounds: int = 1) -> list[dict]:
        reports = []
        for _ in range(rounds):
            for n in self.live:
                reports.append(await self.nodes[n].repairer.run_once("test"))
        return reports

    async def settle(self, max_rounds: int = 8) -> dict:
        """Heartbeats + gossip + reparación hasta que /cluster/check dice convergido."""
        report: dict = {}
        for _ in range(max_rounds):
            await self.detect()
            await self.gossip(2)
            await self.repair()
            report = (await self.client(self.live[0]).get("/cluster/check")).json()
            if report["converged"]:
                return report
        return report

    # ------------------------------------------------------------ inspección
    async def holders(self, bucket: str, key: str) -> list[str]:
        """Nodos (vivos) con la última versión completa del objeto."""
        located = (await self.client(self.live[0]).get("/cluster/locate",
                                                       params={"bucket": bucket, "key": key})).json()
        return sorted(r["node_id"] for r in located["replicas"] if r.get("complete") and not r.get("deleted"))
