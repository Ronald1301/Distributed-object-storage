"""API de administración y observación del clúster (/cluster/...).

Cualquier nodo la atiende. Las vistas globales (estado, eventos, comprobación
de réplicas) se construyen preguntando en ese momento a todos los nodos
alcanzables: no hay ningún registro central.
"""
from __future__ import annotations

import asyncio
import json
from typing import Annotated

from fastapi import APIRouter, Depends, Request

from .docker_admin import DockerAdmin
from .errors import ApiError
from .ids import object_id_for
from .local_admin import LocalAdmin
from .membership import ACTIVE, DECOMMISSIONED, DOWN, DRAINING
from .node import BovedaNode
from .placement import rank_nodes
from .rpc import PeerError

router = APIRouter(prefix="/cluster", tags=["cluster"])


def get_node(request: Request) -> BovedaNode:
    return request.app.state.node


Node = Annotated[BovedaNode, Depends(get_node)]


def _known(n: BovedaNode, include_retired: bool = False) -> list[str]:
    return [m["node_id"] for m in n.membership.all()
            if include_retired or m["membership"] != DECOMMISSIONED]


def _reachable(n: BovedaNode) -> list[str]:
    """Nodos a los que tiene sentido preguntar ahora (no retirados ni DOWN)."""
    return [x for x in _known(n) if x == n.id or n.membership.state(x) != DOWN]


def _require_member(n: BovedaNode, node_id: str) -> None:
    if n.membership.get(node_id) is None:
        raise ApiError(404, f"Nodo desconocido: {node_id}", known=_known(n, True))


def _admin(n: BovedaNode) -> DockerAdmin | LocalAdmin:
    """Quién crea y para nodos aquí: Docker o, en el modo local, procesos de esta máquina."""
    admin = n.docker or n.processes
    if admin is None:
        raise ApiError(501, "Este nodo no puede crear ni parar nodos (DOCKER_ADMIN=0 y fuera del modo local)."
                            " Arranca el clúster con `boveda up` o `boveda local up`, o crea el nodo a mano"
                            " (ver docs/fase2/GUIA_CLI.md)")
    return admin


# ============================================================ configuración
@router.get("/config")
async def config(n: Node) -> dict:
    return {"node_id": n.id, "settings": n.s.public(), "docker_admin": n.docker is not None,
            "node_admin": "docker" if n.docker else "local" if n.processes else None}


@router.get("/nodes")
async def nodes(n: Node) -> dict:
    return {"seen_from": n.id, "nodes": n.membership.view()}


# =================================================================== estado
async def _collect(n: BovedaNode, limit: int) -> tuple[dict[str, dict], dict[str, str]]:
    targets = _reachable(n)
    results = await n.rpc.gather(targets, n.rpc.status, limit)
    ok, errors = {}, {}
    for node_id, result in results.items():
        if isinstance(result, Exception):
            errors[node_id] = str(result)[:200]
        else:
            ok[node_id] = result
    for node_id in _known(n):
        if node_id not in results:
            errors[node_id] = "DOWN según " + n.id
    return ok, errors


def _objects(n: BovedaNode, statuses: dict[str, dict]) -> dict:
    """Une lo que dice cada nodo: por objeto, versión más nueva y quién la tiene completa."""
    N = n.s.replication_factor
    by_id: dict[str, dict] = {}
    blobs = {node_id: set(st["blobs"]) for node_id, st in statuses.items()}
    for node_id, st in statuses.items():
        for r in st["records"]:
            entry = by_id.setdefault(r["object_id"], {"versions": {}, "record": r})
            complete = all(b in blobs[node_id] for b in r["blobs"])
            entry["versions"][node_id] = (r["version"], complete)
            if r["version"] > entry["record"]["version"]:
                entry["record"] = r
    objects = []
    summary = {"objects": 0, "tombstones": 0, "bytes": 0, "healthy": 0, "under_replicated": 0,
               "over_replicated": 0, "misplaced": 0, "unavailable": 0, "stale_replicas": 0}
    target = min(N, len(n.membership.candidates()))
    for object_id, entry in by_id.items():
        latest = entry["record"]
        holders = sorted(x for x, (v, c) in entry["versions"].items() if v == latest["version"] and c)
        stale = sorted(x for x, (v, _c) in entry["versions"].items() if v < latest["version"])
        incomplete = sorted(x for x, (v, c) in entry["versions"].items() if v == latest["version"] and not c)
        desired = n.membership.desired(object_id)
        responsible = n.membership.responsible(object_id)
        summary["stale_replicas"] += len(stale)
        if latest["deleted"]:
            summary["tombstones"] += 1
            continue
        summary["objects"] += 1
        summary["bytes"] += latest["size"]
        copies = len(holders)
        if copies == 0:
            state = "unavailable"
        elif copies < target:
            state = "under"
        elif copies > N:
            state = "over"
        elif set(holders) != set(responsible) or stale or incomplete:
            state = "misplaced"
        else:
            state = "ok"
        summary[{"ok": "healthy", "unavailable": "unavailable", "under": "under_replicated",
                 "over": "over_replicated", "misplaced": "misplaced"}[state]] += 1
        objects.append({"object_id": object_id, "bucket": latest["bucket"], "key": latest["key"],
                        "version": latest["version"], "size": latest["size"], "updated_at": latest["updated_at"],
                        "copies": copies, "holders": holders, "desired": desired, "responsible": responsible,
                        "stale": stale, "incomplete": incomplete, "state": state})
    objects.sort(key=lambda o: o["updated_at"] or "", reverse=True)
    return {"summary": summary, "objects": objects}


@router.get("/status")
async def status(n: Node, limit: int = 2000) -> dict:
    statuses, errors = await _collect(n, limit)
    view = {m["node_id"]: m for m in n.membership.view()}
    nodes_out = []
    for node_id in _known(n, include_retired=True):
        m = view[node_id]
        st = statuses.get(node_id)
        nodes_out.append({
            "node_id": node_id, "url": m["url"], "public_url": m.get("public_url"), "weight": m["weight"],
            "membership": m["membership"], "health": m["health"], "seen_ago_s": m["seen_ago_s"],
            "down_for_s": m["down_for_s"], "reachable": st is not None, "error": errors.get(node_id),
            "counts": st["counts"] if st else None, "faults": st["faults"] if st else None,
            "last_repair": st["last_repair"] if st else None, "last_scrub": st["last_scrub"] if st else None,
            "boot": st["boot"] if st else None,
            "views": {x["node_id"]: x["health"] for x in st["membership"]} if st else None,
        })
    docker = None
    if n.docker or n.processes:
        try:
            docker = await _admin(n).containers()
        except ApiError as exc:
            docker = {"error": exc.message}
    agg = _objects(n, statuses)
    return {"seen_from": n.id, "settings": n.s.public(), "nodes": nodes_out, **agg, "docker": docker}


@router.get("/check")
async def check(n: Node) -> dict:
    """¿Está el clúster convergido? Cada objeto vivo con exactamente N copias
    completas de la última versión, sin réplicas atrasadas y todos los nodos
    sin reparaciones pendientes."""
    statuses, errors = await _collect(n, 10_000_000)
    agg = _objects(n, statuses)
    problems = [o for o in agg["objects"] if o["state"] != "ok"]
    pending = {node_id: st["last_repair"] for node_id, st in statuses.items()
               if st["last_repair"] is not None and not st["last_repair"].get("converged")}
    s = agg["summary"]
    converged = not problems and not pending
    return {"seen_from": n.id, "converged": converged, "summary": s, "unreachable": errors,
            "problems": problems[:100], "nodes_with_pending_repair": sorted(pending),
            "explanation": (f"{s['objects']} objeto(s) vivos, todos con {n.s.replication_factor} copias completas"
                            if converged else f"{len(problems)} objeto(s) fuera de su sitio o con copias de menos/más;"
                            f" {len(pending)} nodo(s) con reparación pendiente")}


@router.get("/locate")
async def locate(n: Node, bucket: str, key: str) -> dict:
    """Dónde DEBERÍA estar un objeto (HRW) y dónde ESTÁ realmente."""
    object_id = object_id_for(bucket, key)
    ranking = rank_nodes(object_id, n.membership.candidates())
    targets = _reachable(n)
    records = await n.rpc.gather(targets, n.rpc.get_record, object_id)
    latest = max((r for r in records.values() if isinstance(r, dict)), key=lambda r: r["version"], default=None)
    probe = [{"object_id": object_id, "version": latest["version"] if latest else ""}]
    holds = await n.rpc.gather(targets, n.rpc.holdings, probe)
    replicas = []
    for node_id in _known(n, include_retired=True):
        r = records.get(node_id)
        h = holds.get(node_id)
        if node_id not in records or isinstance(r, Exception):
            replicas.append({"node_id": node_id, "reachable": False})
            continue
        replicas.append({"node_id": node_id, "reachable": True, "version": r["version"] if r else None,
                         "deleted": bool(r and r.get("deleted")),
                         "complete": bool(r and not isinstance(h, Exception) and h[0]["has"]
                                          and r["version"] == latest["version"]),
                         "responsible": bool(not isinstance(h, Exception) and h[0]["responsible"])})
    return {
        "bucket": bucket, "key": key, "object_id": object_id,
        "ranking": [{"node_id": r.node_id, "weight": r.weight, "score": round(r.score, 6)} for r in ranking],
        "desired": n.membership.desired(object_id), "responsible": n.membership.responsible(object_id),
        "latest_version": latest["version"] if latest else None,
        "deleted": bool(latest and latest.get("deleted")),
        "chunks": [{"blob_id": c["blob_id"], "size": c["size"]} for c in (latest or {}).get("chunks") or []],
        "replicas": replicas,
    }


# ================================================================== eventos
@router.get("/events")
async def events(n: Node, limit: int = 100) -> dict:
    results = await n.rpc.gather(_reachable(n), n.rpc.events, limit)
    items = [i for r in results.values() if not isinstance(r, Exception) for i in r]
    items.sort(key=lambda i: i["ts"])
    return {"seen_from": n.id, "items": items[-limit:],
            "unreachable": sorted(k for k, r in results.items() if isinstance(r, Exception))}


@router.get("/feed")
async def feed(n: Node, cursors: str = "{}") -> dict:
    """Actividad nueva de todos los nodos desde los cursores dados
    ({nodo: {boot, seq}}). Sin cursor para un nodo, sólo se sincroniza."""
    try:
        known = json.loads(cursors) or {}
    except ValueError as exc:
        raise ApiError(400, "cursors debe ser JSON") from exc
    targets = _reachable(n)

    async def one(target: str) -> dict:
        cur = known.get(target)
        after = -1 if not cur else int(cur.get("seq", 0))
        data = await n.rpc.feed(target, after)
        if cur and cur.get("boot") != data["boot"]:  # el nodo se reinició: se pide desde el principio
            data = await n.rpc.feed(target, 0)
        return data

    results = await asyncio.gather(*(one(t) for t in targets), return_exceptions=True)
    out_cursors = dict(known)
    items: list[dict] = []
    for target, result in zip(targets, results, strict=True):
        if isinstance(result, BaseException):
            continue
        out_cursors[target] = {"boot": result["boot"], "seq": result["seq"]}
        items.extend(result["items"])
    items.sort(key=lambda i: i["ts"])
    return {"seen_from": n.id, "cursors": out_cursors, "items": items}


# ================================================= nodos (Docker o procesos)
@router.get("/docker")
async def docker_list(n: Node) -> dict:
    d = _admin(n)
    return {"available": await d.available(), "containers": await d.containers()}


@router.post("/nodes", status_code=201)
async def add_nodes(n: Node, body: dict | None = None) -> dict:
    body = body or {}
    d = _admin(n)
    count = int(body.get("count") or 1)
    if not 1 <= count <= 20:
        raise ApiError(400, "count debe estar entre 1 y 20")
    if count > 1 and body.get("node_id"):
        raise ApiError(400, "No se puede dar un nombre fijo al crear varios nodos")
    created = []
    for _ in range(count):
        created.append(await d.create_node(body.get("node_id") or None, float(body.get("weight") or 1.0)))
    return {"created": created,
            "note": "Cada nodo nuevo se une por gossip en unos segundos; la reparación le irá pasando su parte"}


@router.post("/nodes/{node_id}/{action}")
async def node_action(n: Node, node_id: str, action: str, body: dict | None = None) -> dict:
    body = body or {}
    if action in ("drain", "activate", "forget", "weight"):
        _require_member(n, node_id)
        if action == "weight":
            weight = float(body.get("weight") or 0)
            if weight <= 0:
                raise ApiError(400, "El peso debe ser positivo")
            member = await n.membership.update(node_id, weight=weight)
        else:
            target = {"drain": DRAINING, "activate": ACTIVE, "forget": DECOMMISSIONED}[action]
            member = await n.membership.update(node_id, membership=target)
        await n.gossip_round()  # difunde el cambio ya (el gossip periódico lo completará)
        n.repair_soon()
        return {"node_id": node_id, "action": action, "member": member, "accepted_by": n.id}
    if action in ("join",):
        raise ApiError(400, "Usa POST /cluster/join")
    return await _admin(n).action(node_id, action)


@router.delete("/nodes/{node_id}")
async def remove_node(n: Node, node_id: str, wipe: bool = False, forget: bool = False) -> dict:
    result = await _admin(n).remove(node_id, wipe=wipe)
    if forget and n.membership.get(node_id):
        await n.membership.update(node_id, membership=DECOMMISSIONED)
        await n.gossip_round()
        n.repair_soon()
        result["forgotten"] = True
    return result


@router.post("/join")
async def join(n: Node, body: dict) -> dict:
    url = (body.get("url") or "").strip()
    if not url.startswith("http"):
        raise ApiError(400, "Indica la url interna del nodo (http://host:puerto)")
    reached = await n.join([url])
    if not reached:
        raise ApiError(502, f"{url} no responde")
    return {"joined": reached, "members": [m["node_id"] for m in n.membership.all()]}


# ============================================================== reparación
def _targets(n: BovedaNode, node: str | None) -> list[str]:
    if not node or node == "all":
        return _reachable(n)
    _require_member(n, node)
    return [node]


@router.post("/repair")
async def repair(n: Node, node: str | None = None) -> dict:
    targets = _targets(n, node)
    results = await n.rpc.gather(targets, n.rpc.trigger, "repair")
    return {"reports": {k: (str(v) if isinstance(v, Exception) else v) for k, v in results.items()}}


@router.post("/scrub")
async def scrub(n: Node, node: str | None = None) -> dict:
    targets = _targets(n, node)
    results = await n.rpc.gather(targets, n.rpc.trigger, "scrub")
    return {"reports": {k: (str(v) if isinstance(v, Exception) else v) for k, v in results.items()}}


# ==================================================== fallos simulados (demo)
@router.post("/faults")
async def faults(n: Node, body: dict) -> dict:
    node = body.pop("node", None)
    if not node:
        raise ApiError(400, "Indica el nodo: {\"node\": \"node2\", \"delay_ms\": 2000}")
    _require_member(n, node)
    try:
        return {"node": node, "faults": await n.rpc.set_faults(node, body)}
    except PeerError as exc:
        raise ApiError(502, f"{node} no responde: {exc}") from exc


@router.post("/partition")
async def partition(n: Node, body: dict) -> dict:
    """Parte la red en grupos: cada nodo deja de poder hablar con los de
    otros grupos (en los dos sentidos). Los nodos no nombrados forman otro grupo."""
    groups = [list(dict.fromkeys(g)) for g in body.get("groups") or [] if g]
    every = _known(n)
    named = [x for g in groups for x in g]
    for x in named:
        _require_member(n, x)
    if len(named) != len(set(named)):
        raise ApiError(400, "Un nodo aparece en dos grupos")
    rest = [x for x in every if x not in named]
    if rest:
        groups.append(rest)
    if len(groups) < 2:
        raise ApiError(400, "Hacen falta al menos dos grupos")
    plan = {x: sorted(set(every) - set(g)) for g in groups for x in g}
    results = await n.rpc.gather(list(plan), _apply_block, n, plan)
    return {"groups": groups, "applied": {k: (str(v) if isinstance(v, Exception) else v)
                                          for k, v in results.items()}}


async def _apply_block(target: str, n: BovedaNode, plan: dict[str, list[str]]) -> dict:
    return await n.rpc.set_faults(target, {"blocked": plan[target]})


@router.post("/heal")
async def heal(n: Node) -> dict:
    results = await n.rpc.gather(_known(n), n.rpc.set_faults, {"blocked": [], "loss": 0, "delay_ms": 0})
    return {"healed": sorted(k for k, v in results.items() if not isinstance(v, Exception)),
            "unreachable": sorted(k for k, v in results.items() if isinstance(v, Exception))}


@router.post("/chaos/corrupt")
async def corrupt(n: Node, body: dict) -> dict:
    """Corrompe (en el disco) un bloque de una copia de un objeto."""
    bucket, key = body.get("bucket") or "default", body.get("key") or ""
    record = await n.coordinator.head(bucket, key)
    if not record["chunks"]:
        raise ApiError(400, "El objeto está vacío: no hay bloques que corromper")
    chunk = record["chunks"][int(body.get("chunk") or 0) % len(record["chunks"])]
    node = body.get("node")
    if not node:
        located = await locate(n=n, bucket=bucket, key=key)
        holders = [r["node_id"] for r in located["replicas"] if r.get("complete")]
        if not holders:
            raise ApiError(409, "No hay ninguna copia completa accesible")
        node = holders[0]
    result = await n.rpc.corrupt_blob(node, chunk["blob_id"])
    return {**result, "bucket": bucket, "key": key,
            "next": "Un GET seguirá devolviendo los datos correctos (se descarta la copia mala y se repara)"}


@router.post("/chaos/orphan")
async def orphan(n: Node, body: dict) -> dict:
    node = body.get("node") or n.id
    _require_member(n, node)
    return await n.rpc.create_orphan(node)
