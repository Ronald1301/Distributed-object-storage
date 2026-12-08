"""Réplica LOCAL de metadatos de un nodo (SQLite de la librería estándar).

Cada nodo guarda los registros de los objetos que le tocan por HRW y su vista
de la membresía. SQLite es sólo el formato de fichero local (como lo serían
unos JSON): no replica nada ni decide nada distribuido. La replicación, el
orden de versiones y la reconciliación entre nodos son código de Bóveda
(coordinator.py, repair.py).

Regla de fusión: last-writer-wins por sello HLC. `upsert` sólo sustituye un
registro por otro con sello MAYOR, así que aplicar los mismos registros en
cualquier orden, repetidos o no, deja el mismo estado (idempotente y
conmutativo): por eso la anti-entropía puede reenviarlos sin miedo.

Un registro es un dict:
    object_id, bucket, key, version (sello HLC), version_id (ULID),
    deleted (lápida), size, checksum (SHA-256 del objeto), content_type,
    user_metadata, chunks [{blob_id, size, sha256}], created_at, updated_at,
    coordinator
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, TypeVar

T = TypeVar("T")

SCHEMA = """
CREATE TABLE IF NOT EXISTS objects (
    object_id  TEXT PRIMARY KEY,
    bucket     TEXT NOT NULL,
    key        TEXT NOT NULL,
    version    TEXT NOT NULL,
    deleted    INTEGER NOT NULL,
    size       INTEGER NOT NULL,
    stored_at  REAL NOT NULL,
    record     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS objects_name ON objects (bucket, key);
CREATE TABLE IF NOT EXISTS superseded (
    blob_id TEXT PRIMARY KEY,
    since   REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS members (
    node_id TEXT PRIMARY KEY,
    record  TEXT NOT NULL
);
"""


def blob_ids(record: dict | None) -> list[str]:
    if not record or record.get("deleted"):
        return []
    return [c["blob_id"] for c in record.get("chunks") or []]


class MetaStore:
    def __init__(self, path: str | Path, now: Callable[[], float] = time.time):
        self.path = str(path)
        self._now = now
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="meta")
        self._db: sqlite3.Connection | None = None

    # -------------------------------------------------------------- interno
    async def _run(self, fn: Callable[..., T], *args: Any) -> T:
        return await asyncio.get_running_loop().run_in_executor(self._pool, fn, *args)

    def _open(self) -> None:
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self.path, isolation_level=None)  # autocommit; transacciones explícitas
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")  # commit = fsync: el ACK de metadatos es durable
        db.executescript(SCHEMA)
        self._db = db

    @property
    def db(self) -> sqlite3.Connection:
        assert self._db is not None, "MetaStore no inicializado"
        return self._db

    async def init(self) -> None:
        await self._run(self._open)

    async def close(self) -> None:
        def _close() -> None:
            if self._db is not None:
                self._db.close()
                self._db = None
        await self._run(_close)
        self._pool.shutdown(wait=False)

    # ------------------------------------------------------------ registros
    def _upsert(self, record: dict) -> tuple[bool, str]:
        db = self.db
        db.execute("BEGIN IMMEDIATE")
        try:
            row = db.execute("SELECT version, record FROM objects WHERE object_id = ?",
                             (record["object_id"],)).fetchone()
            if row is not None and row[0] >= record["version"]:
                db.execute("COMMIT")
                return False, row[0]
            db.execute(
                "INSERT OR REPLACE INTO objects (object_id, bucket, key, version, deleted, size, stored_at, record)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (record["object_id"], record["bucket"], record["key"], record["version"],
                 1 if record.get("deleted") else 0, int(record.get("size") or 0), self._now(),
                 json.dumps(record, separators=(",", ":"))),
            )
            if row is not None:  # los bloques de la versión anterior pasan a ser basura (tras la gracia)
                old = set(blob_ids(json.loads(row[1]))) - set(blob_ids(record))
                db.executemany("INSERT OR IGNORE INTO superseded (blob_id, since) VALUES (?, ?)",
                               [(b, self._now()) for b in old])
            # si un bloque vuelve a estar referenciado, deja de ser basura
            db.executemany("DELETE FROM superseded WHERE blob_id = ?", [(b,) for b in blob_ids(record)])
            db.execute("COMMIT")
            return True, record["version"]
        except BaseException:
            db.execute("ROLLBACK")
            raise

    async def upsert(self, record: dict) -> tuple[bool, str]:
        """Guarda el registro si su versión es mayor que la local.
        Devuelve (aplicado, versión que queda guardada)."""
        return await self._run(self._upsert, record)

    def _get(self, object_id: str) -> dict | None:
        row = self.db.execute("SELECT record FROM objects WHERE object_id = ?", (object_id,)).fetchone()
        return json.loads(row[0]) if row else None

    async def get(self, object_id: str) -> dict | None:
        return await self._run(self._get, object_id)

    async def get_many(self, object_ids: list[str]) -> dict[str, dict]:
        def _many() -> dict[str, dict]:
            out: dict[str, dict] = {}
            for i in range(0, len(object_ids), 500):
                part = object_ids[i:i + 500]
                marks = ",".join("?" * len(part))
                for (raw,) in self.db.execute(f"SELECT record FROM objects WHERE object_id IN ({marks})", part):
                    rec = json.loads(raw)
                    out[rec["object_id"]] = rec
            return out
        return await self._run(_many)

    async def delete_record(self, object_id: str) -> dict | None:
        """Olvida un registro (lápida caducada o copia entregada a su sitio)."""
        def _delete() -> dict | None:
            rec = self._get(object_id)
            self.db.execute("DELETE FROM objects WHERE object_id = ?", (object_id,))
            return rec
        return await self._run(_delete)

    async def delete_record_if(self, object_id: str, version: str) -> bool:
        """Borra el registro sólo si sigue en esa versión exacta (si mientras
        tanto llegó una versión más nueva, no se toca)."""
        def _delete() -> bool:
            cur = self.db.execute("DELETE FROM objects WHERE object_id = ? AND version = ?", (object_id, version))
            return cur.rowcount > 0
        return await self._run(_delete)

    async def expired_tombstones(self, cutoff_stamp: str) -> list[tuple[str, str]]:
        """Lápidas con sello anterior al dado: (object_id, versión)."""
        def _expired() -> list[tuple[str, str]]:
            rows = self.db.execute("SELECT object_id, version FROM objects WHERE deleted = 1 AND version < ?",
                                   (cutoff_stamp,))
            return [(o, v) for o, v in rows]
        return await self._run(_expired)

    async def chunk_checksums(self) -> dict[str, str]:
        """blob_id -> SHA-256 esperado, según los registros vivos (scrub)."""
        def _sums() -> dict[str, str]:
            out: dict[str, str] = {}
            for (raw,) in self.db.execute("SELECT record FROM objects WHERE deleted = 0"):
                for c in json.loads(raw).get("chunks") or []:
                    out[c["blob_id"]] = c["sha256"]
            return out
        return await self._run(_sums)

    async def page(self, after_id: str, limit: int) -> list[dict]:
        """Todos los registros (también lápidas), ordenados por object_id."""
        def _page() -> list[dict]:
            rows = self.db.execute(
                "SELECT record FROM objects WHERE object_id > ? ORDER BY object_id LIMIT ?", (after_id, limit))
            return [json.loads(r[0]) for r in rows]
        return await self._run(_page)

    async def all_records(self) -> list[dict]:
        out: list[dict] = []
        after = ""
        while True:
            batch = await self.page(after, 1000)
            if not batch:
                return out
            out.extend(batch)
            after = batch[-1]["object_id"]

    async def list_records(self, bucket: str, prefix: str, after: str | None, limit: int) -> list[dict]:
        """Registros de un bucket por orden de clave (incluye lápidas: quien
        fusiona respuestas de varios nodos necesita saber que algo se borró)."""
        def _list() -> list[dict]:
            rows = self.db.execute(
                "SELECT record FROM objects WHERE bucket = ? AND substr(key, 1, ?) = ?"
                " AND (? IS NULL OR key > ?) ORDER BY key LIMIT ?",
                (bucket, len(prefix), prefix, after, after, limit),
            )
            return [json.loads(r[0]) for r in rows]
        return await self._run(_list)

    async def recent(self, limit: int) -> list[dict]:
        def _recent() -> list[dict]:
            rows = self.db.execute("SELECT record FROM objects ORDER BY version DESC LIMIT ?", (limit,))
            return [json.loads(r[0]) for r in rows]
        return await self._run(_recent)

    async def counts(self) -> dict:
        def _counts() -> dict:
            live, tomb, size = self.db.execute(
                "SELECT COALESCE(SUM(deleted = 0), 0), COALESCE(SUM(deleted = 1), 0),"
                " COALESCE(SUM(CASE WHEN deleted = 0 THEN size ELSE 0 END), 0) FROM objects").fetchone()
            return {"records": int(live), "tombstones": int(tomb), "logical_bytes": int(size)}
        return await self._run(_counts)

    async def bucket_summary(self) -> list[dict]:
        def _summary() -> list[dict]:
            rows = self.db.execute("SELECT bucket, object_id, version, deleted, size FROM objects")
            return [{"bucket": b, "object_id": o, "version": v, "deleted": bool(d), "size": s}
                    for b, o, v, d, s in rows]
        return await self._run(_summary)

    async def referenced_blobs(self) -> set[str]:
        def _refs() -> set[str]:
            refs: set[str] = set()
            for (raw,) in self.db.execute("SELECT record FROM objects WHERE deleted = 0"):
                refs.update(blob_ids(json.loads(raw)))
            return refs
        return await self._run(_refs)

    # ------------------------------------------- bloques de versiones viejas
    async def superseded(self) -> dict[str, float]:
        def _sup() -> dict[str, float]:
            return {b: s for b, s in self.db.execute("SELECT blob_id, since FROM superseded")}
        return await self._run(_sup)

    async def mark_superseded(self, ids: list[str]) -> None:
        def _mark() -> None:
            self.db.executemany("INSERT OR IGNORE INTO superseded (blob_id, since) VALUES (?, ?)",
                                [(b, self._now()) for b in ids])
        await self._run(_mark)

    async def forget_superseded(self, ids: list[str]) -> None:
        def _forget() -> None:
            self.db.executemany("DELETE FROM superseded WHERE blob_id = ?", [(b,) for b in ids])
        await self._run(_forget)

    # ------------------------------------------------------------ membresía
    async def save_member(self, member: dict) -> None:
        def _save() -> None:
            self.db.execute("INSERT OR REPLACE INTO members (node_id, record) VALUES (?, ?)",
                            (member["node_id"], json.dumps(member)))
        await self._run(_save)

    async def load_members(self) -> list[dict]:
        def _load() -> list[dict]:
            return [json.loads(r[0]) for r in self.db.execute("SELECT record FROM members")]
        return await self._run(_load)
