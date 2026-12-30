"""Coordinador de las operaciones del cliente: PUT / GET / HEAD / DELETE / LIST.

CUALQUIER nodo coordina la petición que le llega (no hay gateway único):

  PUT  1. id estable = hash(bucket, clave); ranking HRW de los nodos ACTIVE.
       2. destinos = los N primeros del ranking que no están caídos
          (si un deseado está caído entra el siguiente: sloppy quorum).
       3. el cuerpo se trocea en bloques de CHUNK_SIZE; cada bloque es un blob
          inmutable con su SHA-256, enviado a los destinos en paralelo (cada
          nodo verifica el checksum, hace fsync y rename atómico). Un destino
          que falla un bloque queda fuera. Memoria acotada: un bloque cada vez.
       4. en paralelo se leen los metadatos actuales con quórum R para que el
          sello HLC de la nueva versión sea MAYOR que el de la versión que
          sustituye (sobrescribir siempre gana aunque los relojes difieran).
       5. el registro de metadatos (versión, bloques, checksums) se guarda en
          los mismos destinos; con W confirmaciones (SQLite con fsync) se
          responde. Ése es el reconocimiento durable.
  GET  metadatos con quórum R (gana el sello mayor; read-repair de los
       atrasados) y luego cada bloque desde la primera copia válida: el
       SHA-256 se comprueba ANTES de enviar nada al cliente.
  DELETE  lápida (registro deleted=true) con un sello nuevo, quórum W.
  LIST    se pregunta a todos los nodos vivos y se fusiona por versión.
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import re
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from .errors import ApiError
from .ids import etag_matches, new_ulid, object_id_for, sha256_hex
from .rpc import PeerError

if TYPE_CHECKING:
    from .node import BovedaNode

log = logging.getLogger("boveda.coordinator")

BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def validate_bucket(bucket: str) -> None:
    if not BUCKET_RE.match(bucket):
        raise ApiError(400, "Nombre de bucket inválido (3-63 caracteres: a-z, 0-9, '.', '-')", bucket=bucket)


def validate_name(bucket: str, key: str) -> None:
    validate_bucket(bucket)
    if not key or len(key.encode()) > 1024 or any(ord(c) < 32 for c in key):
        raise ApiError(400, "Clave inválida (1-1024 bytes, sin caracteres de control)", key=key)


class _Abort(Exception):
    pass


@dataclass
class ReadPlan:
    record: dict
    first: bytes | None  # primer bloque ya verificado (None si el objeto está vacío o 304)
    served_by: list[str] = field(default_factory=list)
    attempts: list[str] = field(default_factory=list)
    not_modified: bool = False
    stream: AsyncIterator[bytes] | None = None


class Coordinator:
    def __init__(self, node: BovedaNode):
        self.n = node

    @property
    def N(self) -> int:
        return self.n.s.replication_factor

    # ============================================================ metadatos
    async def read_record(self, object_id: str) -> tuple[dict | None, dict]:
        """Lectura de metadatos con quórum R. Devuelve el registro con el sello
        mayor (puede ser una lápida) y repara en segundo plano a los atrasados."""
        R = self.n.s.read_quorum
        candidates = self.n.membership.write_candidates(object_id)
        pending, rest = candidates[: self.N], candidates[self.N:]
        answers: dict[str, dict | None] = {}
        errors: dict[str, str] = {}
        while pending:
            results = await self.n.rpc.gather(pending, self.n.rpc.get_record, object_id)
            for node_id, result in results.items():
                if isinstance(result, Exception):
                    errors[node_id] = str(result)
                else:
                    answers[node_id] = result
            if len(answers) >= R:
                break
            need = R - len(answers)
            pending, rest = rest[:need], rest[need:]
        if len(answers) < R:
            raise ApiError(503, f"Sin quórum de lectura: respondieron {len(answers)} de los {R} nodos necesarios",
                           read_quorum=R, answered=sorted(answers), errors=errors)
        best: dict | None = None
        for record in answers.values():
            if record is not None and (best is None or record["version"] > best["version"]):
                best = record
        if best is None:
            # "no existe" sólo es fiable si contestaron R de los nodos que lo guardarían
            owners = set(self.n.membership.desired(object_id)) | set(self.n.membership.responsible(object_id))
            if len(owners & set(answers)) < min(R, len(owners)):
                raise ApiError(503, "No se puede confirmar si el objeto existe: no responden los nodos que lo"
                                    " guardarían", read_quorum=R, owners=sorted(owners), answered=sorted(answers))
        stale: list[str] = []
        if best is not None:
            self.n.hlc.observe(best["version"])
            responsible = set(self.n.membership.responsible(object_id))
            stale = [t for t, r in answers.items()
                     if t in responsible and (r is None or r["version"] < best["version"])]
            if stale:
                self.n.spawn(self._read_repair(best, stale))
        return best, {"answered": sorted(answers), "errors": errors, "stale": stale}

    async def _read_repair(self, record: dict, targets: list[str]) -> None:
        results = await self.n.rpc.gather(targets, self.n.rpc.put_records, [record])
        fixed = [t for t, r in results.items() if not isinstance(r, Exception)]
        if fixed:
            self.n.events.record(
                "meta.read-repair",
                f"{record['bucket']}/{record['key']}: metadatos atrasados en {', '.join(fixed)} actualizados"
                " al leer", object_id=record["object_id"], nodes=fixed)

    async def _safe_previous(self, object_id: str) -> dict | None:
        try:
            record, _ = await self.read_record(object_id)
            return record
        except ApiError:
            return None

    # ================================================================== PUT
    async def put(self, bucket: str, key: str, body: AsyncIterator[bytes], content_type: str,
                  user_metadata: dict[str, str], content_length: int | None = None) -> dict:
        validate_name(bucket, key)
        s = self.n.s
        if content_length is not None and content_length > s.max_object_bytes:
            raise ApiError(413, f"Objeto demasiado grande (máximo {s.max_object_bytes // (1024 * 1024)} MB)")
        object_id = object_id_for(bucket, key)
        desired = self.n.membership.desired(object_id)
        candidates = self.n.membership.write_candidates(object_id)
        targets = candidates[: self.N]
        if len(targets) < s.write_quorum:
            raise ApiError(503, f"Sólo hay {len(targets)} nodos accesibles y hacen falta {s.write_quorum}"
                                " para confirmar una escritura", write_quorum=s.write_quorum, alive=targets)
        previous_task = asyncio.create_task(self._safe_previous(object_id))

        holders = list(targets)
        failures: dict[str, str] = {
            n: "omitido: caído" for n in desired if n not in targets and not self.n.membership.alive(n)}
        chunks: list[dict] = []
        written: list[str] = []
        total = hashlib.sha256()
        size = 0
        buffer = bytearray()

        async def flush(data: bytes) -> None:
            blob_id = new_ulid()
            sha = sha256_hex(data)
            written.append(blob_id)
            results = await self.n.rpc.gather(list(holders), self.n.rpc.put_blob, blob_id, data, sha, object_id)
            for node_id, result in results.items():
                if isinstance(result, Exception):
                    failures[node_id] = str(result)
                    holders.remove(node_id)
            if len(holders) < s.write_quorum:
                raise _Abort
            chunks.append({"blob_id": blob_id, "size": len(data), "sha256": sha})

        try:
            async for piece in body:
                size += len(piece)
                if size > s.max_object_bytes:
                    raise ApiError(413, f"Objeto demasiado grande (máximo {s.max_object_bytes // (1024 * 1024)} MB)")
                total.update(piece)
                buffer.extend(piece)
                while len(buffer) >= s.chunk_size:
                    await flush(bytes(buffer[: s.chunk_size]))
                    del buffer[: s.chunk_size]
            if buffer:
                await flush(bytes(buffer))
        except (_Abort, ApiError) as exc:
            previous_task.cancel()
            self._discard(written, targets)
            if isinstance(exc, ApiError):
                raise
            raise ApiError(503, f"Escritura rechazada: sólo {len(holders)} de los {s.write_quorum} nodos necesarios"
                                " guardaron los datos. No se ha publicado ninguna versión nueva.",
                           write_quorum=s.write_quorum, stored_on=holders, failures=failures) from None

        previous = await previous_task
        stamp = self.n.hlc.now()
        timestamp = now_iso()
        created = previous is None or bool(previous.get("deleted"))
        record = {
            "object_id": object_id, "bucket": bucket, "key": key, "version": stamp, "version_id": new_ulid(),
            "deleted": False, "size": size, "checksum": total.hexdigest(), "content_type": content_type,
            "user_metadata": user_metadata, "chunks": chunks,
            "created_at": timestamp if created else previous.get("created_at", timestamp),  # type: ignore[union-attr]
            "updated_at": timestamp, "coordinator": self.n.id,
        }
        results = await self.n.rpc.gather(list(holders), self.n.rpc.put_records, [record])
        acked = []
        for node_id, result in results.items():
            if isinstance(result, Exception):
                failures[node_id] = str(result)
            else:
                acked.append(node_id)
        if len(acked) < s.write_quorum:
            raise ApiError(503, f"Resultado incierto: los metadatos sólo se confirmaron en {len(acked)} de los"
                                f" {s.write_quorum} nodos necesarios. Repita el PUT.",
                           write_quorum=s.write_quorum, acked=acked, failures=failures)
        label = f"{bucket}/{key}"
        self.n.events.record(
            "object.put",
            f"{label} ({size} B, {len(chunks)} bloque{'s' if len(chunks) != 1 else ''}) confirmado en"
            f" {', '.join(acked)}" + ("" if set(acked) == set(desired) else f" (deseado: {', '.join(desired)})"),
            object_id=object_id, holders=acked, desired=desired)
        if len(acked) < self.N or set(acked) != set(desired):
            self.n.repair_soon()
        return {"record": record, "created": created, "holders": acked, "desired": desired, "failures": failures,
                "replaced": previous["version"] if previous and not created else None}

    def _discard(self, blob_ids: list[str], nodes: list[str]) -> None:
        """Borrado best-effort de bloques que nunca se publicaron (si falla, el
        GC de huérfanos de cada nodo los elimina igualmente)."""
        async def run() -> None:
            for node_id in nodes:
                for blob_id in blob_ids:
                    try:
                        await self.n.rpc.delete_blob(node_id, blob_id)
                    except PeerError:
                        break
        if blob_ids:
            self.n.spawn(run())

    # ================================================================== GET
    def _read_order(self, object_id: str) -> list[str]:
        pref = self.n.membership.preference(object_id)
        alive = [n for n in pref if self.n.membership.alive(n)]
        # nodos vivos fuera del ranking (DRAINING) pueden tener la copia todavía
        alive += [m for m in self.n.membership.peers() if m not in pref and self.n.membership.alive(m)]
        rank = {n: i for i, n in enumerate(alive)}
        return sorted(alive, key=lambda n: (self.n.membership.read_order(n), rank[n]))

    async def fetch_chunk(self, record: dict, index: int, order: list[str], plan: ReadPlan) -> bytes:
        chunk = record["chunks"][index]
        label = f"{record['bucket']}/{record['key']}"
        for node_id in order:
            try:
                data = await self.n.rpc.get_blob(node_id, chunk["blob_id"])
            except PeerError:
                plan.attempts.append(f"{node_id}=sin-respuesta")
                continue
            if data is None:
                plan.attempts.append(f"{node_id}=no-lo-tiene")
                continue
            if sha256_hex(data) != chunk["sha256"]:
                plan.attempts.append(f"{node_id}=corrupto")
                self.n.events.record(
                    "integrity.corrupt",
                    f"GET {label}: el bloque {index} de {node_id} no pasa el SHA-256; copia descartada y"
                    " se avisa al nodo", object_id=record["object_id"], node_id=node_id)
                self.n.spawn(self._report_corrupt(node_id, chunk))
                continue
            plan.attempts.append(f"{node_id}=ok")
            if not plan.served_by or plan.served_by[-1] != node_id:
                plan.served_by.append(node_id)
            return data
        raise ApiError(503, "El objeto existe pero ninguna copia válida de sus datos está accesible ahora",
                       object_id=record["object_id"], chunk=index, attempts=plan.attempts)

    async def _report_corrupt(self, node_id: str, chunk: dict) -> None:
        try:
            await self.n.rpc.verify_blob(node_id, chunk["blob_id"], chunk["sha256"])
        except PeerError:
            pass

    async def get(self, bucket: str, key: str, if_none_match: str | None = None) -> ReadPlan:
        validate_name(bucket, key)
        object_id = object_id_for(bucket, key)
        for attempt in range(2):
            record, _ = await self.read_record(object_id)
            if record is None or record.get("deleted"):
                raise ApiError(404, "Objeto no encontrado", bucket=bucket, key=key)
            plan = ReadPlan(record=record, first=None)
            if if_none_match is not None and etag_matches(if_none_match, record["checksum"]):
                plan.not_modified = True
                return plan
            order = self._read_order(object_id)
            if not record["chunks"]:
                return plan
            try:
                plan.first = await self.fetch_chunk(record, 0, order, plan)
            except ApiError:
                if attempt == 0:  # ¿la versión cambió mientras tanto? se reintenta con la actual
                    continue
                raise
            plan.stream = self._stream(plan, order)
            return plan
        raise AssertionError("inalcanzable")

    async def _stream(self, plan: ReadPlan, order: list[str]) -> AsyncIterator[bytes]:
        if plan.first is not None:
            yield plan.first
        for index in range(1, len(plan.record["chunks"])):
            yield await self.fetch_chunk(plan.record, index, order, plan)

    async def head(self, bucket: str, key: str) -> dict:
        validate_name(bucket, key)
        record, _ = await self.read_record(object_id_for(bucket, key))
        if record is None or record.get("deleted"):
            raise ApiError(404, "Objeto no encontrado", bucket=bucket, key=key)
        return record

    # =============================================================== DELETE
    async def delete(self, bucket: str, key: str) -> dict:
        validate_name(bucket, key)
        object_id = object_id_for(bucket, key)
        current, _ = await self.read_record(object_id)
        if current is None or current.get("deleted"):
            return {"deleted": False}
        stamp = self.n.hlc.now()
        tombstone = {
            "object_id": object_id, "bucket": bucket, "key": key, "version": stamp, "version_id": new_ulid(),
            "deleted": True, "size": 0, "checksum": None, "content_type": None, "user_metadata": {},
            "chunks": [], "created_at": current.get("created_at"), "updated_at": now_iso(),
            "coordinator": self.n.id,
        }
        targets = self.n.membership.write_candidates(object_id)[: self.N]
        results = await self.n.rpc.gather(targets, self.n.rpc.put_records, [tombstone])
        acked = [t for t, r in results.items() if not isinstance(r, Exception)]
        if len(acked) < self.n.s.write_quorum:
            raise ApiError(503, f"Borrado no confirmado: sólo {len(acked)} de los {self.n.s.write_quorum} nodos"
                                " necesarios guardaron la lápida", acked=acked)
        self.n.events.record("object.deleted",
                             f"{bucket}/{key} borrado (lápida en {', '.join(acked)}; los bloques se borran tras"
                             f" {self.n.s.delete_grace_s:g} s)", object_id=object_id, holders=acked)
        self.n.repair_soon()
        return {"deleted": True, "version": stamp, "holders": acked}

    # ================================================================= LIST
    def _list_nodes(self) -> list[str]:
        return [self.n.id] + [p for p in self.n.membership.peers() if self.n.membership.alive(p)]

    async def list(self, bucket: str, prefix: str, after: str | None, limit: int) -> dict:
        validate_bucket(bucket)
        limit = max(1, min(limit, 1000))
        nodes = self._list_nodes()
        results = await self.n.rpc.gather(nodes, self.n.rpc.list_records, bucket, prefix, after, limit + 1)
        best: dict[str, dict] = {}
        boundary: str | None = None
        unreachable = []
        for node_id, records in results.items():
            if isinstance(records, Exception):
                unreachable.append(node_id)
                continue
            for r in records:
                cur = best.get(r["key"])
                if cur is None or r["version"] > cur["version"]:
                    best[r["key"]] = r
            if len(records) > limit:  # ese nodo tiene más: sólo es seguro hasta su última clave
                last = records[-1]["key"]
                boundary = last if boundary is None else min(boundary, last)
        keys = sorted(k for k in best if boundary is None or k <= boundary)
        live = [best[k] for k in keys if not best[k].get("deleted")]
        if len(live) > limit:
            items, next_after = live[:limit], live[limit - 1]["key"]
        else:
            items, next_after = live, boundary
        return {
            "bucket": bucket, "prefix": prefix, "count": len(items), "truncated": next_after is not None,
            "next_after": next_after, "asked": nodes, "unreachable": unreachable,
            "objects": [
                {"key": r["key"], "object_id": r["object_id"], "size": r["size"], "checksum": r["checksum"],
                 "content_type": r["content_type"], "version": r["version"], "version_id": r["version_id"],
                 "updated_at": r["updated_at"], "desired": self.n.membership.desired(r["object_id"])}
                for r in items
            ],
        }

    async def buckets(self) -> dict:
        nodes = self._list_nodes()
        results = await self.n.rpc.gather(nodes, self.n.rpc.bucket_summary)
        best: dict[str, dict] = {}
        for items in results.values():
            if isinstance(items, Exception):
                continue
            for item in items:
                cur = best.get(item["object_id"])
                if cur is None or item["version"] > cur["version"]:
                    best[item["object_id"]] = item
        summary: dict[str, dict] = {}
        for item in best.values():
            if item["deleted"]:
                continue
            b = summary.setdefault(item["bucket"], {"bucket": item["bucket"], "objects": 0, "bytes": 0})
            b["objects"] += 1
            b["bytes"] += item["size"]
        return {"buckets": [summary[k] for k in sorted(summary)],
                "unreachable": [n for n, r in results.items() if isinstance(r, Exception)]}
