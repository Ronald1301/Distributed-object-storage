"""Membresía del clúster (gossip) y detector de fallos local (heartbeats).

Dos dimensiones por nodo, como en la versión anterior, pero SIN coordinador:

  membresía (decisión administrativa, REPLICADA)  salud (observada, LOCAL)
  ─────────────────────────────────────────────    ─────────────────────────
  ACTIVE          participa en la ubicación         HEALTHY     responde
  DRAINING        sus datos se mueven a otros       SUSPECT     falló algún heartbeat
  DECOMMISSIONED  retirado                          DOWN        falló DOWN_AFTER seguidos
                                                    RECOVERING  volvió tras estar DOWN

* La tabla de miembros se replica con gossip push-pull: cada nodo envía su
  tabla a unos pocos nodos al azar y fusiona la que recibe. Cada entrada lleva
  un sello HLC; gana el sello mayor (LWW). Cualquier nodo puede aceptar un
  cambio administrativo (drain, peso...) y la epidemia lo lleva a todos.
* La salud NO se replica: cada nodo sondea a los demás y decide por su cuenta.
  Dos nodos pueden discrepar un momento sobre si un tercero está caído; las
  reglas de reparación son seguras con vistas distintas (ver repair.py).
* La ubicación deseada sólo depende de la membresía (no de la salud): un
  fallo pasajero no cambia dónde "deberían" estar los datos.
"""
from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, field

from .config import Settings
from .hlc import HLC
from .live import Events
from .meta_store import MetaStore
from .placement import Candidate, preference_list, rank_nodes

HEALTHY, SUSPECT, DOWN, RECOVERING = "HEALTHY", "SUSPECT", "DOWN", "RECOVERING"
ACTIVE, DRAINING, DECOMMISSIONED = "ACTIVE", "DRAINING", "DECOMMISSIONED"
MEMBERSHIPS = (ACTIVE, DRAINING, DECOMMISSIONED)
_READ_ORDER = {HEALTHY: 0, RECOVERING: 1, SUSPECT: 2, DOWN: 3}


@dataclass
class Health:
    state: str = HEALTHY
    failures: int = 0
    successes: int = 0
    last_seen: float | None = None
    down_since: float | None = None
    last_error: str | None = None
    info: dict = field(default_factory=dict)


class Membership:
    def __init__(self, settings: Settings, hlc: HLC, store: MetaStore, events: Events,
                 now: Callable[[], float] = time.monotonic):
        self.s = settings
        self.id = settings.node_id
        self._hlc = hlc
        self._store = store
        self._events = events
        self._now = now
        self.members: dict[str, dict] = {}
        self.health: dict[str, Health] = {}

    # ------------------------------------------------------------- arranque
    async def load(self) -> None:
        for m in await self._store.load_members():
            self.members[m["node_id"]] = m
        me = self.members.get(self.id)
        if me is None:
            me = {"node_id": self.id, "url": self.s.node_url, "public_url": self.s.public_url,
                  "weight": self.s.weight, "membership": ACTIVE, "stamp": self._hlc.now(),
                  "joined_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
        elif me["url"] != self.s.node_url or me["public_url"] != self.s.public_url:
            me = {**me, "url": self.s.node_url, "public_url": self.s.public_url, "stamp": self._hlc.now()}
        self.members[self.id] = me
        await self._store.save_member(me)

    # ------------------------------------------------------------- lectura
    def get(self, node_id: str) -> dict | None:
        return self.members.get(node_id)

    def me(self) -> dict:
        return self.members[self.id]

    def all(self) -> list[dict]:
        return [self.members[k] for k in sorted(self.members)]

    def url(self, node_id: str) -> str | None:
        m = self.members.get(node_id)
        return m["url"] if m else None

    def state(self, node_id: str) -> str:
        if node_id == self.id:
            return HEALTHY
        return self._h(node_id).state

    def view(self) -> list[dict]:
        """Tabla de miembros con la salud vista desde ESTE nodo (para la API)."""
        out = []
        for m in self.all():
            h = self._h(m["node_id"]) if m["node_id"] != self.id else Health(last_seen=self._now())
            out.append({**m, "health": self.state(m["node_id"]), "failures": h.failures,
                        "last_error": h.last_error, "info": h.info,
                        "seen_ago_s": None if h.last_seen is None else round(self._now() - h.last_seen, 1),
                        "down_for_s": None if h.down_since is None else round(self._now() - h.down_since, 1)})
        return out

    def peers(self) -> list[str]:
        """Nodos con los que hablar (heartbeats, gossip): todos menos yo y los retirados."""
        return [k for k, m in sorted(self.members.items()) if k != self.id and m["membership"] != DECOMMISSIONED]

    # --------------------------------------------------- ubicación y salud
    def candidates(self) -> list[Candidate]:
        return [Candidate(m["node_id"], float(m["weight"])) for m in self.all() if m["membership"] == ACTIVE]

    def preference(self, object_id: str) -> list[str]:
        return preference_list(object_id, self.candidates())

    def ranking(self, object_id: str) -> list:
        return rank_nodes(object_id, self.candidates())

    def desired(self, object_id: str) -> list[str]:
        return self.preference(object_id)[: self.s.replication_factor]

    def alive(self, node_id: str) -> bool:
        m = self.members.get(node_id)
        return m is not None and m["membership"] != DECOMMISSIONED and self.state(node_id) != DOWN

    def counts_for_durability(self, node_id: str) -> bool:
        """¿Cuenta una copia en este nodo para el factor de replicación?
        Un nodo DOWN sigue contando durante REPAIR_DELAY (puede ser un reinicio);
        pasado ese tiempo sus datos se re-replican en el siguiente del ranking."""
        m = self.members.get(node_id)
        if m is None or m["membership"] == DECOMMISSIONED:
            return False
        if self.state(node_id) != DOWN:
            return True
        h = self._h(node_id)
        since = h.down_since if h.down_since is not None else self._now()
        return self._now() - since < self.s.repair_delay_s

    def responsible(self, object_id: str) -> list[str]:
        """Los N nodos que deben guardar el objeto AHORA según este nodo:
        los primeros del ranking HRW saltando los que llevan demasiado caídos."""
        return [n for n in self.preference(object_id) if self.counts_for_durability(n)][: self.s.replication_factor]

    def write_candidates(self, object_id: str) -> list[str]:
        """Ranking HRW sin los nodos caídos: los N primeros reciben la escritura
        (si uno deseado está caído, entra el siguiente: sloppy quorum)."""
        return [n for n in self.preference(object_id) if self.alive(n)]

    def read_order(self, node_id: str) -> int:
        return _READ_ORDER.get(self.state(node_id), 9)

    # ---------------------------------------------------- cambios (gossip)
    async def merge(self, records: list[dict]) -> list[str]:
        """Fusiona la tabla recibida por gossip. Gana el sello mayor."""
        changed: list[str] = []
        for r in records:
            node_id = r.get("node_id")
            if not node_id or r.get("membership") not in MEMBERSHIPS or not r.get("stamp"):
                continue
            self._hlc.observe(r["stamp"])
            cur = self.members.get(node_id)
            if cur is not None and r["stamp"] <= cur["stamp"]:
                continue
            self.members[node_id] = dict(r)
            await self._store.save_member(self.members[node_id])
            changed.append(node_id)
            self._announce(cur, self.members[node_id])
        return changed

    async def update(self, node_id: str, **changes: object) -> dict:
        """Cambio administrativo aceptado por ESTE nodo; el gossip lo propaga."""
        cur = self.members.get(node_id)
        if cur is None:
            raise KeyError(node_id)
        new = {**cur, **changes, "stamp": self._hlc.now()}
        self.members[node_id] = new
        await self._store.save_member(new)
        self._announce(cur, new)
        return new

    def _announce(self, old: dict | None, new: dict) -> None:
        node_id = new["node_id"]
        if old is None:
            if node_id != self.id:
                self._events.record("node.joined",
                                    f"{node_id} se une al clúster ({new['url']}, peso {new['weight']:g})",
                                    node_id=node_id)
        elif old["membership"] != new["membership"]:
            self._events.record(f"node.{new['membership'].lower()}",
                                f"{node_id}: membresía {old['membership']} -> {new['membership']}", node_id=node_id)
        elif float(old["weight"]) != float(new["weight"]):
            self._events.record("node.weight", f"{node_id}: peso {old['weight']:g} -> {new['weight']:g}",
                                node_id=node_id)

    # ------------------------------------------------- detector de fallos
    def _h(self, node_id: str) -> Health:
        return self.health.setdefault(node_id, Health())

    def heartbeat_ok(self, node_id: str, info: dict | None = None) -> None:
        h = self._h(node_id)
        h.failures = 0
        h.last_seen = self._now()
        h.last_error = None
        if info:
            h.info = info
        if h.state == DOWN:
            h.state, h.successes, h.down_since = RECOVERING, 1, None
            self._events.record("node.recovering", f"{node_id} vuelve a responder (RECOVERING)", node_id=node_id)
            if self.s.recover_after <= 1:
                h.state = HEALTHY
        elif h.state == RECOVERING:
            h.successes += 1
            if h.successes >= self.s.recover_after:
                h.state = HEALTHY
                self._events.record("node.healthy", f"{node_id}: RECOVERING -> HEALTHY", node_id=node_id)
        elif h.state == SUSPECT:
            h.state = HEALTHY
            self._events.record("node.healthy", f"{node_id}: SUSPECT -> HEALTHY", node_id=node_id)

    def heartbeat_failed(self, node_id: str, reason: str) -> None:
        h = self._h(node_id)
        h.failures += 1
        h.successes = 0
        h.last_error = reason
        if h.state != DOWN and h.failures >= self.s.down_after:
            h.state, h.down_since = DOWN, self._now()
            self._events.record("node.down", f"{node_id}: DOWN tras {h.failures} heartbeats fallidos ({reason})",
                                node_id=node_id)
        elif h.state in (HEALTHY, RECOVERING) and h.failures >= self.s.suspect_after:
            h.state = SUSPECT
            self._events.record("node.suspect", f"{node_id}: SUSPECT ({reason})", node_id=node_id)

    def report_failure(self, node_id: str, reason: str) -> None:
        """Detección pasiva: un error de red en una operación real marca el
        nodo como SUSPECT al momento, sin esperar al siguiente heartbeat."""
        if node_id == self.id:
            return
        h = self._h(node_id)
        if h.state == HEALTHY:
            h.state = SUSPECT
            h.failures = max(h.failures, self.s.suspect_after)
            h.last_error = reason
            self._events.record("node.suspect", f"{node_id}: SUSPECT (fallo en una operación: {reason})",
                                node_id=node_id)

    def force_down(self, node_id: str, down_for_s: float = 0.0) -> None:
        """Sólo para tests: fija que este nodo ve a otro caído desde hace X s."""
        h = self._h(node_id)
        h.state, h.failures, h.down_since = DOWN, self.s.down_after, self._now() - down_for_s

    def health_dict(self, node_id: str) -> dict:
        return asdict(self._h(node_id))
