"""Reparación DESCENTRALIZADA: cada nodo cuida de las copias que guarda.

No hay un reconciliador central (sería un punto único de fallo). Cada nodo
ejecuta este ciclo cada REPAIR_INTERVAL segundos (y enseguida tras un evento:
caída detectada, nodo nuevo, bloque corrupto...). Todas las reglas usan la
vista LOCAL de membresía y salud; están pensadas para ser seguras aunque dos
nodos vean el clúster de forma distinta durante un momento.

  1. Anti-entropía de metadatos (push-pull). Para cada registro que tengo, se
     envía (id, versión) a los demás nodos responsables. Cada uno contesta con
     lo que tiene más nuevo (lo guardo) y lo que le falta (se lo envío). La
     fusión es LWW por sello HLC, así que repetir mensajes no hace daño.
  2. Convergencia de datos (pull). Si soy responsable de un objeto y me falta
     algún bloque, lo pido a otro nodo, compruebo su SHA-256 y lo guardo.
     Así se re-replica lo que estaba en un nodo caído y se completa un nodo
     nuevo o recuperado.
  3. Entrega (handoff). Si guardo una copia que YA NO me toca (escritura con
     sloppy quorum, nodo nuevo, drenado...), pregunto a los N responsables.
     Sólo si TODOS confirman que la tienen completa y que se consideran
     responsables, borro la mía. Nunca baja el número de copias.
  4. Recolección de basura: bloques de versiones sustituidas o borradas (tras
     DELETE_GRACE), bloques huérfanos sin metadatos (tras ORPHAN_GRACE) y
     lápidas caducadas (tras TOMBSTONE_TTL).
  5. Drenado: un nodo DRAINING que ya entregó todo pasa a DECOMMISSIONED.

El scrub (comprobación de checksums de todo el disco) es otro ciclo, más lento.
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections import defaultdict
from typing import TYPE_CHECKING

from .hlc import make_stamp
from .ids import sha256_hex
from .membership import DECOMMISSIONED, DRAINING
from .meta_store import blob_ids
from .rpc import PeerError

if TYPE_CHECKING:
    from .node import BovedaNode

log = logging.getLogger("boveda.repair")
PAGE = 500


def _label(record: dict) -> str:
    return f"{record['bucket']}/{record['key']}"


def _names(labels: list[str], limit: int = 4) -> str:
    shown = ", ".join(labels[:limit])
    return shown + (f" y {len(labels) - limit} más" if len(labels) > limit else "")


class Repairer:
    def __init__(self, node: BovedaNode):
        self.n = node
        self._lock = asyncio.Lock()
        self._scrub_lock = asyncio.Lock()
        self.last_report: dict | None = None
        self.last_scrub: dict | None = None
        self.cycles = 0

    # ================================================================ ciclo
    async def run_once(self, reason: str = "loop") -> dict:
        async with self._lock:
            started = time.monotonic()
            rep: dict = {
                "node": self.n.id, "reason": reason, "at": time.strftime("%H:%M:%S"),
                "records": 0, "meta_pushed": 0, "meta_pulled": 0, "unsynced": 0,
                "blobs_copied": 0, "blobs_missing": 0, "pending": 0,
                "handed_off": 0, "handoff_waiting": 0,
                "gc_superseded": 0, "gc_orphans": 0, "tombstones_expired": 0,
                "unreachable": [], "lost": [], "errors": [],
            }
            unreachable: set[str] = set()
            for phase in (self._anti_entropy, self._converge_data, self._handoff, self._gc, self._drain):
                try:
                    await phase(rep, unreachable)
                except Exception as exc:  # un fallo en una fase no debe parar las demás
                    log.exception("fase de reparación %s", phase.__name__)
                    rep["errors"].append(f"{phase.__name__}: {type(exc).__name__}: {exc}")
            rep["unreachable"] = sorted(unreachable)
            rep["duration_ms"] = round((time.monotonic() - started) * 1000, 1)
            rep["converged"] = not (rep["unsynced"] or rep["blobs_missing"] or rep["pending"]
                                    or rep["handoff_waiting"] or rep["errors"] or unreachable)
            self.last_report = rep
            self.cycles += 1
            if rep["pending"]:
                self.n.repair_soon()
            return rep

    # ----------------------------------------------------- 1. anti-entropía
    async def _anti_entropy(self, rep: dict, unreachable: set[str]) -> None:
        m = self.n.membership
        after = ""
        while page := await self.n.meta.page(after, PAGE):
            after = page[-1]["object_id"]
            by_id = {r["object_id"]: r for r in page}
            batches: dict[str, list[dict]] = defaultdict(list)
            for r in page:
                rep["records"] += 1
                if self.n.local.expired(r):  # la GC la borrará: no se reparte
                    continue
                for peer in m.responsible(r["object_id"]):
                    if peer == self.n.id:
                        continue
                    if not m.alive(peer):
                        rep["unsynced"] += 1
                        continue
                    batches[peer].append({"object_id": r["object_id"], "version": r["version"]})
            peers = list(batches)
            results = await asyncio.gather(*(self._sync_peer(p, batches[p], by_id, rep) for p in peers),
                                           return_exceptions=True)
            for peer, result in zip(peers, results, strict=True):
                if isinstance(result, Exception):
                    unreachable.add(peer)

    async def _sync_peer(self, peer: str, items: list[dict], by_id: dict[str, dict], rep: dict) -> None:
        answer = await self.n.rpc.digest(peer, items)
        if answer["newer"]:
            applied = await self.n.local.put_records(answer["newer"])
            rep["meta_pulled"] += sum(1 for a in applied if a.get("applied"))
        wanted = [by_id[i] for i in answer["want"] if i in by_id]
        if wanted:
            await self.n.rpc.put_records(peer, wanted)
            rep["meta_pushed"] += len(wanted)
            self.n.events.record(
                "meta.sync", f"{self.n.id} envió a {peer} {len(wanted)} registro(s) de metadatos que le faltaban:"
                f" {_names([_label(r) for r in wanted])}", node_id=peer, count=len(wanted))

    # ---------------------------------------------- 2. convergencia de datos
    def _sources(self, object_id: str) -> list[str]:
        m = self.n.membership
        pref = [n for n in m.preference(object_id) if n != self.n.id and m.alive(n)]
        extra = [n for n in m.peers() if n not in pref and m.alive(n)]
        order = pref + extra
        rank = {n: i for i, n in enumerate(order)}
        return sorted(order, key=lambda n: (m.read_order(n), rank[n]))

    async def _fetch(self, record: dict, chunk: dict) -> str | None:
        for source in self._sources(record["object_id"]):
            try:
                data = await self.n.rpc.get_blob(source, chunk["blob_id"])
            except PeerError:
                continue
            if data is None or sha256_hex(data) != chunk["sha256"]:
                continue
            await self.n.blobs.write_bytes(chunk["blob_id"], data, chunk["sha256"], record["object_id"])
            return source
        return None

    async def _converge_data(self, rep: dict, unreachable: set[str]) -> None:
        m = self.n.membership
        budget = self.n.s.max_copies_per_cycle
        copied: list[str] = []
        sources: set[str] = set()
        after = ""
        while page := await self.n.meta.page(after, PAGE):
            after = page[-1]["object_id"]
            for r in page:
                if r.get("deleted") or self.n.id not in m.responsible(r["object_id"]):
                    continue
                missing = [c for c in r["chunks"] if not self.n.blobs.has(c["blob_id"])]
                got = 0
                for chunk in missing:
                    if rep["blobs_copied"] >= budget:
                        rep["pending"] += 1
                        continue
                    source = await self._fetch(r, chunk)
                    if source is None:
                        rep["blobs_missing"] += 1
                        if _label(r) not in rep["lost"]:
                            rep["lost"].append(_label(r))
                    else:
                        rep["blobs_copied"] += 1
                        sources.add(source)
                        got += 1
                if got:
                    copied.append(_label(r))
        if copied:
            self.n.events.record(
                "repair.copied",
                f"{self.n.id} copió {rep['blobs_copied']} bloque(s) desde {', '.join(sorted(sources))}: ahora guarda"
                f" la copia que le toca de {_names(copied)}", node_id=self.n.id, objects=copied[:20])
        if rep["lost"]:
            self.n.events.record(
                "repair.unavailable",
                f"{self.n.id}: ninguna copia accesible de {_names(rep['lost'])}; se reintentará",
                node_id=self.n.id, objects=rep["lost"][:20])

    # ------------------------------------------------------------ 3. handoff
    async def _handoff(self, rep: dict, unreachable: set[str]) -> None:
        m = self.n.membership
        N = self.n.s.replication_factor
        handed: list[str] = []
        after = ""
        while page := await self.n.meta.page(after, PAGE):
            after = page[-1]["object_id"]
            owners: dict[str, list[str]] = {}
            asks: dict[str, list[dict]] = defaultdict(list)
            for r in page:
                responsible = m.responsible(r["object_id"])
                if self.n.id in responsible:
                    continue
                if len(responsible) < N:  # no hay N nodos donde dejarlo: se conserva
                    rep["handoff_waiting"] += 1
                    continue
                owners[r["object_id"]] = responsible
                for peer in responsible:
                    asks[peer].append({"object_id": r["object_id"], "version": r["version"]})
            if not owners:
                continue
            peers = list(asks)
            results = await self.n.rpc.gather(peers, self.n.rpc.holdings_many, asks)
            answers: dict[str, dict[str, dict]] = {}
            for peer, result in results.items():
                if isinstance(result, Exception):
                    unreachable.add(peer)
                    continue
                answers[peer] = {item["object_id"]: item for item in result}
            for r in page:
                responsible = owners.get(r["object_id"])
                if responsible is None:
                    continue
                confirmed = all(
                    (a := answers.get(p, {}).get(r["object_id"])) is not None and a["has"] and a["responsible"]
                    for p in responsible)
                if not confirmed:
                    rep["handoff_waiting"] += 1
                    continue
                if await self.n.meta.delete_record_if(r["object_id"], r["version"]):
                    for blob_id in blob_ids(r):
                        self.n.blobs.delete(blob_id)
                    rep["handed_off"] += 1
                    handed.append(_label(r))
        if handed:
            self.n.events.record(
                "repair.handoff",
                f"{self.n.id} ya no es responsable de {_names(handed)}: los {N} nodos que les tocan confirmaron"
                " su copia y borró la suya", node_id=self.n.id, objects=handed[:20])

    # ------------------------------------------------- 4. recolección basura
    async def _gc(self, rep: dict, unreachable: set[str]) -> None:
        s = self.n.s
        now = time.time()
        superseded = await self.n.meta.superseded()
        referenced = await self.n.meta.referenced_blobs()
        ready = [b for b, since in superseded.items() if now - since >= s.delete_grace_s]
        for blob_id in ready:
            if blob_id not in referenced and self.n.blobs.delete(blob_id):
                rep["gc_superseded"] += 1
        if ready:
            await self.n.meta.forget_superseded(ready)
        for item in self.n.blobs.inventory():
            blob_id = item["blob_id"]
            if blob_id in referenced or blob_id in superseded or item["age_s"] < s.orphan_grace_s:
                continue
            if self.n.blobs.delete(blob_id):
                rep["gc_orphans"] += 1
        cutoff = make_stamp(max(0, int((now - s.tombstone_ttl_s) * 1000)), 0, "")
        for object_id, version in await self.n.meta.expired_tombstones(cutoff):
            if await self.n.meta.delete_record_if(object_id, version):
                rep["tombstones_expired"] += 1
        if rep["gc_superseded"]:
            self.n.events.record("gc.superseded", f"{self.n.id} borró {rep['gc_superseded']} bloque(s) de versiones"
                                 " sustituidas o borradas", node_id=self.n.id, count=rep["gc_superseded"])
        if rep["gc_orphans"]:
            self.n.events.record("gc.orphans", f"{self.n.id} borró {rep['gc_orphans']} bloque(s) huérfano(s) (sin"
                                 f" metadatos tras {s.orphan_grace_s:g} s)", node_id=self.n.id, count=rep["gc_orphans"])
        if rep["tombstones_expired"]:
            self.n.events.record("gc.tombstones", f"{self.n.id} olvidó {rep['tombstones_expired']} lápida(s)"
                                 f" caducada(s)", node_id=self.n.id, count=rep["tombstones_expired"])

    # ------------------------------------------------------------ 5. drenado
    async def _drain(self, rep: dict, unreachable: set[str]) -> None:
        me = self.n.membership.me()
        if me["membership"] != DRAINING:
            return
        counts = await self.n.meta.counts()
        left = counts["records"] + counts["tombstones"]
        rep["drain_left"] = left
        if left == 0:
            await self.n.membership.update(self.n.id, membership=DECOMMISSIONED)
            self.n.events.record("drain.done", f"{self.n.id} entregó todas sus copias: DECOMMISSIONED (ya se puede"
                                 " apagar sin perder nada)", node_id=self.n.id)

    # ================================================================ scrub
    async def scrub_once(self, reason: str = "loop") -> dict:
        async with self._scrub_lock:
            started = time.monotonic()
            expected_by_blob = await self.n.meta.chunk_checksums()
            checked, corrupt = 0, []
            for item in self.n.blobs.inventory():
                blob_id = item["blob_id"]
                info = self.n.blobs.info(blob_id)
                if info is None:
                    continue
                expected = expected_by_blob.get(blob_id) or info["recorded_sha256"]
                actual = await asyncio.to_thread(self.n.blobs.digest, blob_id)
                if actual is None or not expected:
                    continue
                checked += 1
                if actual["sha256"] != expected:
                    await self.n.local.verify_blob(blob_id, expected)
                    corrupt.append(blob_id)
            report = {"node": self.n.id, "reason": reason, "at": time.strftime("%H:%M:%S"), "checked": checked,
                      "corrupt": corrupt, "duration_ms": round((time.monotonic() - started) * 1000, 1)}
            self.last_scrub = report
            if reason == "manual" or corrupt:
                self.n.events.record("scrub.done", f"{self.n.id}: scrub de {checked} bloque(s), {len(corrupt)}"
                                     " corrupto(s)", node_id=self.n.id, checked=checked, corrupt=len(corrupt))
            return report
