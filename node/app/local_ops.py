"""Operaciones que un nodo ofrece a los demás nodos (API interna).

Las mismas funciones sirven para las peticiones que llegan por HTTP
(`/internal/...`) y para las que un nodo se hace a sí mismo (rpc.py las llama
directamente sin pasar por la red).
"""
from __future__ import annotations

import time
from typing import TYPE_CHECKING

from .blob_store import ChecksumMismatch
from .hlc import stamp_ms
from .ids import new_ulid, sha256_hex
from .meta_store import blob_ids

if TYPE_CHECKING:
    from .node import BovedaNode

RECORD_KEYS = ("object_id", "bucket", "key", "version")


class LocalOps:
    def __init__(self, node: BovedaNode):
        self.n = node

    # ----------------------------------------------------------- membresía
    async def ping(self) -> dict:
        blob_count, used = self.n.blobs.usage()
        counts = await self.n.meta.counts()
        me = self.n.membership.me()
        return {"node_id": self.n.id, "membership": me["membership"], "stamp": me["stamp"],
                "boot": self.n.feed.boot_id, "blob_count": blob_count, "used_bytes": used, **counts}

    async def gossip(self, members: list[dict]) -> list[dict]:
        await self.n.membership.merge(members)
        return self.n.membership.all()

    # ------------------------------------------------------------ registros
    def expired(self, record: dict) -> bool:
        """¿Es una lápida más vieja que TOMBSTONE_TTL? Ya no se propaga ni se acepta
        (si no, dos nodos se la devolverían el uno al otro indefinidamente)."""
        return bool(record.get("deleted")) and \
            stamp_ms(record["version"]) < (time.time() - self.n.s.tombstone_ttl_s) * 1000

    async def put_records(self, records: list[dict]) -> list[dict]:
        results = []
        for record in records:
            if not all(record.get(k) for k in RECORD_KEYS):
                results.append({"object_id": record.get("object_id"), "applied": False, "error": "registro inválido"})
                continue
            if self.expired(record):
                results.append({"object_id": record["object_id"], "applied": False, "error": "lápida caducada"})
                continue
            self.n.hlc.observe(record["version"])
            applied, version = await self.n.meta.upsert(record)
            results.append({"object_id": record["object_id"], "applied": applied, "version": version})
        return results

    async def get_record(self, object_id: str) -> dict | None:
        return await self.n.meta.get(object_id)

    async def digest(self, items: list[dict]) -> dict:
        """Anti-entropía: el que llama envía (object_id, versión) de lo que tiene.
        Respondo con los registros que yo tengo MÁS nuevos y con los ids que me
        faltan (o tengo más viejos) para que me los envíe."""
        local = await self.n.meta.get_many([i["object_id"] for i in items])
        newer, want = [], []
        for item in items:
            self.n.hlc.observe(item.get("version"))
            mine = local.get(item["object_id"])
            if mine is None or mine["version"] < item["version"]:
                want.append(item["object_id"])
            elif mine["version"] > item["version"]:
                newer.append(mine)
        return {"newer": newer, "want": want}

    async def holdings(self, items: list[dict]) -> list[dict]:
        """¿Tengo cada objeto (versión >= la indicada y todos sus bloques) y me
        considero responsable de él? Lo pregunta un nodo antes de borrar una
        copia que ya no le toca: sólo borra si N nodos responden que sí."""
        local = await self.n.meta.get_many([i["object_id"] for i in items])
        out = []
        for item in items:
            mine = local.get(item["object_id"])
            has = False
            if mine is not None:
                if mine["version"] > item["version"]:
                    has = True  # la versión del que pregunta ya está superada
                elif mine["version"] == item["version"]:
                    has = all(self.n.blobs.has(b) for b in blob_ids(mine))
            responsible = self.n.id in self.n.membership.responsible(item["object_id"])
            out.append({"object_id": item["object_id"], "has": has, "responsible": responsible,
                        "version": mine["version"] if mine else None})
        return out

    async def list_records(self, bucket: str, prefix: str, after: str | None, limit: int) -> list[dict]:
        return await self.n.meta.list_records(bucket, prefix, after, limit)

    async def bucket_summary(self) -> list[dict]:
        return await self.n.meta.bucket_summary()

    # ---------------------------------------------------------------- bloques
    async def put_blob(self, blob_id: str, data: bytes, sha256: str, object_id: str | None) -> dict:
        sha, size = await self.n.blobs.write_bytes(blob_id, data, sha256, object_id)
        return {"node": self.n.id, "blob_id": blob_id, "sha256": sha, "size": size}

    async def get_blob(self, blob_id: str) -> bytes | None:
        return self.n.blobs.read(blob_id)

    async def delete_blob(self, blob_id: str) -> bool:
        return self.n.blobs.delete(blob_id)

    async def verify_blob(self, blob_id: str, expected: str | None) -> dict:
        """Recalcula el SHA-256 de un bloque. Si no coincide, lo retira del disco
        (nunca se vuelve a servir) y programa la reparación desde otra copia."""
        info = self.n.blobs.info(blob_id)
        if info is None:
            return {"node": self.n.id, "blob_id": blob_id, "present": False, "ok": False}
        actual = self.n.blobs.digest(blob_id)
        expected = expected or info["recorded_sha256"]
        ok = actual is not None and actual["sha256"] == expected
        if not ok:
            self.n.blobs.delete(blob_id)
            self.n.events.record(
                "integrity.corrupt",
                f"{self.n.id}: bloque {blob_id[:10]}… corrupto (SHA-256 no coincide); retirado, se repondrá"
                " desde otra copia", node_id=self.n.id, blob_id=blob_id)
            self.n.repair_soon()
        return {"node": self.n.id, "blob_id": blob_id, "present": True, "ok": ok, "removed": not ok}

    async def corrupt_blob(self, blob_id: str) -> dict:
        done = self.n.blobs.corrupt(blob_id)
        if done:
            self.n.events.record("fault.corrupt", f"{self.n.id}: bloque {blob_id[:10]}… corrompido a propósito (demo)",
                                 node_id=self.n.id, blob_id=blob_id)
        return {"node": self.n.id, "blob_id": blob_id, "corrupted": done}

    async def create_orphan(self) -> dict:
        """Bloque sin metadatos (como un PUT que murió antes de confirmar)."""
        data = f"bloque huérfano creado a las {time.strftime('%H:%M:%S')}".encode()
        blob_id = new_ulid()
        await self.n.blobs.write_bytes(blob_id, data, sha256_hex(data), None)
        self.n.events.record("fault.orphan", f"{self.n.id}: bloque huérfano {blob_id[:10]}… creado (demo GC)",
                             node_id=self.n.id, blob_id=blob_id)
        return {"node": self.n.id, "blob_id": blob_id, "orphan_grace_s": self.n.s.orphan_grace_s}

    async def set_faults(self, config: dict) -> dict:
        before = self.n.faults.as_dict()
        self.n.faults.apply(config)
        after = self.n.faults.as_dict()
        if before != after:
            parts = []
            if after["blocked"]:
                parts.append("no puede hablar con " + ", ".join(after["blocked"]))
            if after["loss"]:
                parts.append(f"pierde el {after['loss']:.0%} de sus mensajes")
            if after["delay_ms"]:
                parts.append(f"responde con {after['delay_ms']} ms de retraso")
            self.n.events.record("fault.config", f"{self.n.id}: " + ("; ".join(parts) or "red normal otra vez"),
                                 node_id=self.n.id, **after)
        return after

    # --------------------------------------------------------- observación
    async def status(self, limit: int = 2000) -> dict:
        records = await self.n.meta.recent(limit)
        inventory = self.n.blobs.inventory()
        counts = await self.n.meta.counts()
        return {
            "node_id": self.n.id,
            "boot": self.n.feed.boot_id,
            "membership": self.n.membership.view(),
            "faults": self.n.faults.as_dict(),
            "counts": {**counts, "blobs": len(inventory), "used_bytes": sum(b["size"] for b in inventory)},
            "records": [
                {"object_id": r["object_id"], "bucket": r["bucket"], "key": r["key"], "version": r["version"],
                 "deleted": bool(r.get("deleted")), "size": r.get("size") or 0, "blobs": blob_ids(r),
                 "updated_at": r.get("updated_at")}
                for r in records
            ],
            "blobs": [b["blob_id"] for b in inventory],
            "last_repair": self.n.repairer.last_report,
            "last_scrub": self.n.repairer.last_scrub,
        }


def check_blob_write(exc: Exception) -> dict | None:
    if isinstance(exc, ChecksumMismatch):
        return {"error": "checksum-mismatch", "expected": exc.expected, "actual": exc.actual}
    return None
