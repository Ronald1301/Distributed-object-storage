"""API interna nodo a nodo (/internal/...). La usa rpc.py; no es para clientes."""
from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Request, Response

from .blob_store import ChecksumMismatch, InvalidBlobId
from .errors import ApiError
from .node import BovedaNode
from .responses import PrettyJSONResponse

router = APIRouter(prefix="/internal", tags=["internal"], include_in_schema=False)


def get_node(request: Request) -> BovedaNode:
    return request.app.state.node


Node = Annotated[BovedaNode, Depends(get_node)]


def _blob_id(node: BovedaNode, blob_id: str) -> str:
    try:
        node.blobs.path(blob_id)
    except InvalidBlobId as exc:
        raise ApiError(400, "blob_id inválido", blob_id=blob_id) from exc
    return blob_id


# --------------------------------------------------------------- membresía
@router.get("/ping")
async def ping(n: Node) -> dict:
    return await n.local.ping()


@router.post("/gossip")
async def gossip(n: Node, body: dict) -> dict:
    return {"members": await n.local.gossip(body.get("members") or [])}


# --------------------------------------------------------------- registros
@router.post("/records")
async def put_records(n: Node, body: dict) -> dict:
    return {"results": await n.local.put_records(body.get("records") or [])}


@router.post("/records/digest")
async def digest(n: Node, body: dict) -> dict:
    return await n.local.digest(body.get("items") or [])


@router.post("/records/holdings")
async def holdings(n: Node, body: dict) -> dict:
    return {"items": await n.local.holdings(body.get("items") or [])}


@router.get("/records")
async def list_records(n: Node, bucket: str, prefix: str = "", after: str | None = None, limit: int = 1000) -> dict:
    return {"records": await n.local.list_records(bucket, prefix, after, min(max(limit, 1), 5000))}


@router.get("/records/{object_id}")
async def get_record(n: Node, object_id: str) -> Response:
    record = await n.local.get_record(object_id)
    if record is None:
        raise ApiError(404, "sin registro", object_id=object_id)
    return PrettyJSONResponse({"record": record})


@router.get("/buckets")
async def bucket_summary(n: Node) -> dict:
    return {"items": await n.local.bucket_summary()}


# ----------------------------------------------------------------- bloques
@router.put("/blobs/{blob_id}", status_code=201)
async def put_blob(n: Node, blob_id: str, request: Request) -> dict:
    _blob_id(n, blob_id)
    expected = request.headers.get("x-checksum-sha256", "")
    if len(expected) != 64:
        raise ApiError(400, "Falta la cabecera X-Checksum-SHA256")
    try:
        sha, size = await n.blobs.write(blob_id, request.stream(), expected,
                                        request.headers.get("x-object-id") or None)
    except ChecksumMismatch as exc:
        n.events.record("integrity.rejected", f"{n.id} rechazó el bloque {blob_id[:10]}…: el SHA-256 recibido no"
                        " coincide (datos dañados en tránsito); no se guarda nada", blob_id=blob_id)
        raise ApiError(422, "checksum-mismatch", expected=exc.expected, actual=exc.actual) from exc
    return {"node": n.id, "blob_id": blob_id, "sha256": sha, "size": size}


@router.get("/blobs/{blob_id}")
async def get_blob(n: Node, blob_id: str) -> Response:
    data = await n.local.get_blob(_blob_id(n, blob_id))
    if data is None:
        raise ApiError(404, "bloque no encontrado", blob_id=blob_id)
    return Response(content=data, media_type="application/octet-stream")


@router.delete("/blobs/{blob_id}")
async def delete_blob(n: Node, blob_id: str) -> dict:
    return {"deleted": await n.local.delete_blob(_blob_id(n, blob_id))}


@router.post("/blobs/{blob_id}/verify")
async def verify_blob(n: Node, blob_id: str, body: dict) -> dict:
    return await n.local.verify_blob(_blob_id(n, blob_id), body.get("expected"))


@router.post("/blobs/{blob_id}/corrupt")
async def corrupt_blob(n: Node, blob_id: str) -> dict:
    return await n.local.corrupt_blob(_blob_id(n, blob_id))


@router.post("/orphan")
async def create_orphan(n: Node) -> dict:
    return await n.local.create_orphan()


# ------------------------------------------------------ observación/admin
@router.get("/status")
async def status(n: Node, limit: int = 2000) -> dict:
    return await n.local.status(limit)


@router.get("/feed")
async def feed(n: Node, after: int = 0) -> dict:
    return {"node": n.id, "boot": n.feed.boot_id, "seq": n.feed.seq, "items": n.feed.since(after)}


@router.get("/events")
async def events(n: Node, limit: int = 100) -> dict:
    return {"node": n.id, "items": n.feed.events(limit)}


@router.post("/repair")
async def repair(n: Node) -> dict:
    return await n.repairer.run_once("manual")


@router.post("/scrub")
async def scrub(n: Node) -> dict:
    return await n.repairer.scrub_once("manual")


@router.post("/faults")
async def faults(n: Node, body: dict) -> dict:
    return await n.local.set_faults(body)
