"""Comunicación nodo a nodo (HTTP con httpx; sólo transporte).

Cada operación tiene dos caminos: si el destino es este mismo nodo se llama a
LocalOps sin pasar por la red; si no, se hace la petición HTTP a /internal/...
Así el coordinador trata igual a todos los nodos, incluido él mismo.

Todos los errores de transporte se convierten en PeerError(kind="network"),
que el resto del código trata como "ese nodo no respondió" (y cuenta como
fallo para el detector pasivo). Los fallos inyectados (faults.py) producen
exactamente el mismo error.
"""
from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import httpx

if TYPE_CHECKING:
    from .node import BovedaNode


class PeerError(Exception):
    def __init__(self, message: str, *, kind: str = "http", status: int | None = None, body: Any = None):
        super().__init__(message)
        self.kind = kind
        self.status = status
        self.body = body


class Rpc:
    def __init__(self, node: BovedaNode, transport: httpx.AsyncBaseTransport | None = None):
        self.n = node
        self._http = httpx.AsyncClient(transport=transport, timeout=node.s.peer_timeout_s)

    async def close(self) -> None:
        await self._http.aclose()

    # ------------------------------------------------------------ transporte
    def _base(self, target: str) -> str:
        url = self.n.membership.url(target)
        if not url:
            raise PeerError(f"{target}: nodo desconocido", kind="network")
        return url

    async def _request(self, target: str | None, method: str, url: str, *, report: bool = True,
                       timeout: float | None = None, **kwargs: Any) -> httpx.Response:
        faults = self.n.faults
        if faults.blocks(target):
            raise PeerError(f"{target}: inalcanzable (partición simulada)", kind="network")
        if faults.drop():
            raise PeerError(f"{target}: mensaje perdido (pérdida simulada)", kind="network")
        headers = {"X-Boveda-From": self.n.id, **kwargs.pop("headers", {})}
        try:
            return await self._http.request(method, url, headers=headers,
                                            timeout=timeout or self.n.s.peer_timeout_s, **kwargs)
        except httpx.HTTPError as exc:
            if report and target:
                self.n.membership.report_failure(target, type(exc).__name__)
            raise PeerError(f"{target or url}: {type(exc).__name__} {exc}".strip(), kind="network") from exc

    async def _call(self, target: str, method: str, path: str, *, ok: tuple[int, ...] = (200,),
                    **kwargs: Any) -> httpx.Response:
        resp = await self._request(target, method, self._base(target) + path, **kwargs)
        if resp.status_code not in ok:
            try:
                body = resp.json()
            except ValueError:
                body = resp.text[:300]
            raise PeerError(f"{target}: {method} {path} -> HTTP {resp.status_code} {body}", status=resp.status_code,
                            body=body)
        return resp

    # ----------------------------------------------------------- membresía
    async def ping(self, target: str) -> dict:
        if target == self.n.id:
            return await self.n.local.ping()
        resp = await self._call(target, "GET", "/internal/ping", report=False,
                                timeout=min(self.n.s.peer_timeout_s, max(0.5, self.n.s.heartbeat_interval_s * 2)))
        return resp.json()

    async def gossip(self, target: str, members: list[dict]) -> list[dict]:
        resp = await self._call(target, "POST", "/internal/gossip", json={"members": members}, report=False)
        return resp.json()["members"]

    async def gossip_url(self, url: str, members: list[dict]) -> list[dict]:
        resp = await self._request(None, "POST", url.rstrip("/") + "/internal/gossip", json={"members": members})
        if resp.status_code != 200:
            raise PeerError(f"{url}: HTTP {resp.status_code}", status=resp.status_code)
        return resp.json()["members"]

    # ------------------------------------------------------------ registros
    async def put_records(self, target: str, records: list[dict]) -> list[dict]:
        if target == self.n.id:
            return await self.n.local.put_records(records)
        resp = await self._call(target, "POST", "/internal/records", json={"records": records})
        return resp.json()["results"]

    async def get_record(self, target: str, object_id: str) -> dict | None:
        if target == self.n.id:
            return await self.n.local.get_record(object_id)
        resp = await self._call(target, "GET", f"/internal/records/{object_id}", ok=(200, 404))
        return resp.json()["record"] if resp.status_code == 200 else None

    async def digest(self, target: str, items: list[dict]) -> dict:
        if target == self.n.id:
            return await self.n.local.digest(items)
        return (await self._call(target, "POST", "/internal/records/digest", json={"items": items})).json()

    async def holdings(self, target: str, items: list[dict]) -> list[dict]:
        if target == self.n.id:
            return await self.n.local.holdings(items)
        return (await self._call(target, "POST", "/internal/records/holdings", json={"items": items})).json()["items"]

    async def holdings_many(self, target: str, asks: dict[str, list[dict]]) -> list[dict]:
        """Variante para gather(): cada nodo recibe su propia lista de preguntas."""
        return await self.holdings(target, asks[target])

    async def list_records(self, target: str, bucket: str, prefix: str, after: str | None,
                           limit: int) -> list[dict]:
        if target == self.n.id:
            return await self.n.local.list_records(bucket, prefix, after, limit)
        params: dict[str, Any] = {"bucket": bucket, "prefix": prefix, "limit": limit}
        if after is not None:
            params["after"] = after
        return (await self._call(target, "GET", "/internal/records", params=params)).json()["records"]

    async def bucket_summary(self, target: str) -> list[dict]:
        if target == self.n.id:
            return await self.n.local.bucket_summary()
        return (await self._call(target, "GET", "/internal/buckets")).json()["items"]

    # ---------------------------------------------------------------- bloques
    async def put_blob(self, target: str, blob_id: str, data: bytes, sha256: str, object_id: str | None) -> dict:
        if target == self.n.id:
            return await self.n.local.put_blob(blob_id, data, sha256, object_id)
        resp = await self._call(
            target, "PUT", f"/internal/blobs/{blob_id}", ok=(200, 201), content=data,
            headers={"Content-Type": "application/octet-stream", "X-Checksum-SHA256": sha256,
                     "X-Object-Id": object_id or ""},
            timeout=self.n.s.peer_timeout_s * 4,
        )
        return resp.json()

    async def get_blob(self, target: str, blob_id: str) -> bytes | None:
        if target == self.n.id:
            return await self.n.local.get_blob(blob_id)
        resp = await self._call(target, "GET", f"/internal/blobs/{blob_id}", ok=(200, 404),
                                timeout=self.n.s.peer_timeout_s * 4)
        return resp.content if resp.status_code == 200 else None

    async def delete_blob(self, target: str, blob_id: str) -> None:
        if target == self.n.id:
            await self.n.local.delete_blob(blob_id)
            return
        await self._call(target, "DELETE", f"/internal/blobs/{blob_id}", ok=(200, 204, 404))

    async def verify_blob(self, target: str, blob_id: str, expected: str | None) -> dict:
        if target == self.n.id:
            return await self.n.local.verify_blob(blob_id, expected)
        return (await self._call(target, "POST", f"/internal/blobs/{blob_id}/verify",
                                 json={"expected": expected})).json()

    async def corrupt_blob(self, target: str, blob_id: str) -> dict:
        if target == self.n.id:
            return await self.n.local.corrupt_blob(blob_id)
        return (await self._call(target, "POST", f"/internal/blobs/{blob_id}/corrupt")).json()

    async def create_orphan(self, target: str) -> dict:
        if target == self.n.id:
            return await self.n.local.create_orphan()
        return (await self._call(target, "POST", "/internal/orphan")).json()

    # --------------------------------------------------- observación / admin
    async def status(self, target: str, limit: int = 2000) -> dict:
        if target == self.n.id:
            return await self.n.local.status(limit)
        return (await self._call(target, "GET", "/internal/status", params={"limit": limit}, report=False,
                                 timeout=self.quick_timeout)).json()

    async def feed(self, target: str, after: int) -> dict:
        if target == self.n.id:
            return {"node": self.n.id, "boot": self.n.feed.boot_id, "seq": self.n.feed.seq,
                    "items": self.n.feed.since(after)}
        return (await self._call(target, "GET", "/internal/feed", params={"after": after}, report=False,
                                 timeout=self.quick_timeout)).json()

    async def trigger(self, target: str, what: str) -> dict:
        if target == self.n.id:
            if what == "repair":
                return await self.n.repairer.run_once("manual")
            return await self.n.repairer.scrub_once("manual")
        return (await self._call(target, "POST", f"/internal/{what}", timeout=self.n.s.peer_timeout_s * 12)).json()

    async def set_faults(self, target: str, config: dict) -> dict:
        if target == self.n.id:
            return await self.n.local.set_faults(config)
        # la orden de "curar" debe llegar aunque haya una partición configurada: no pasa por _request
        try:
            resp = await self._http.post(self._base(target) + "/internal/faults", json=config,
                                         headers={"X-Boveda-From": self.n.id}, timeout=self.n.s.peer_timeout_s)
        except httpx.HTTPError as exc:
            raise PeerError(f"{target}: {type(exc).__name__} {exc}".strip(), kind="network") from exc
        if resp.status_code != 200:
            raise PeerError(f"{target}: HTTP {resp.status_code}", status=resp.status_code)
        return resp.json()

    async def events(self, target: str, limit: int = 100) -> list[dict]:
        if target == self.n.id:
            return self.n.feed.events(limit)
        return (await self._call(target, "GET", "/internal/events", params={"limit": limit}, report=False,
                                 timeout=self.quick_timeout)).json()["items"]

    @property
    def quick_timeout(self) -> float:
        """Plazo corto para lecturas de observación (la UI no debe esperar a un nodo congelado)."""
        return min(self.n.s.peer_timeout_s, 2.0)

    # ------------------------------------------------------------- utilidad
    async def gather(self, targets: list[str], fn: Any, *args: Any) -> dict[str, Any]:
        """Llama a fn(target, *args) en paralelo; devuelve {target: resultado o PeerError}."""
        results = await asyncio.gather(*(fn(t, *args) for t in targets), return_exceptions=True)
        out: dict[str, Any] = {}
        for t, r in zip(targets, results, strict=True):
            if isinstance(r, BaseException) and not isinstance(r, (PeerError, Exception)):
                raise r
            out[t] = r
        return out


def obj_path(bucket: str, key: str) -> str:
    return f"/buckets/{quote(bucket)}/objects/{quote(key)}"
