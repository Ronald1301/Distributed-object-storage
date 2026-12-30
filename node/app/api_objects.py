"""API pública de objetos. CUALQUIER nodo la atiende y coordina la operación.

    PUT    /buckets/{bucket}/objects/{key}      PUT    /objects/{key}     (bucket "default")
    GET    /buckets/{bucket}/objects/{key}      GET    /objects/{key}
    HEAD   /buckets/{bucket}/objects/{key}      HEAD   /objects/{key}
    DELETE /buckets/{bucket}/objects/{key}      DELETE /objects/{key}
    GET    /buckets/{bucket}/objects?prefix=&after=&limit=
    GET    /buckets
"""
from __future__ import annotations

import mimetypes
import time
from collections.abc import AsyncIterator
from datetime import datetime
from email.utils import format_datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Request, Response
from fastapi.responses import StreamingResponse

from .errors import ApiError
from .ids import etag_for
from .node import BovedaNode
from .responses import PrettyJSONResponse

router = APIRouter(tags=["objects"])

DEFAULT_BUCKET = "default"
META_PREFIX = "x-meta-"


def get_node(request: Request) -> BovedaNode:
    return request.app.state.node


Node = Annotated[BovedaNode, Depends(get_node)]


def _headers(n: BovedaNode, record: dict) -> dict[str, str]:
    headers = {
        "ETag": etag_for(record["checksum"]),
        "X-Object-Id": record["object_id"],
        "X-Object-Version": record["version"],
        "X-Version-Id": record["version_id"],
        "X-Checksum-SHA256": record["checksum"],
        "X-Chunks": str(len(record["chunks"])),
        "X-Coordinator": n.id,
    }
    try:
        headers["Last-Modified"] = format_datetime(datetime.fromisoformat(record["updated_at"]), usegmt=True)
    except (KeyError, TypeError, ValueError):
        pass
    for name, value in (record.get("user_metadata") or {}).items():
        headers[f"X-Meta-{name}"] = value
    return headers


def _content_type(request: Request, key: str) -> str:
    declared = request.headers.get("content-type", "").strip()
    # curl --data-binary envía form-urlencoded por defecto: entonces se deduce por la extensión
    if not declared or declared.startswith("application/x-www-form-urlencoded"):
        return mimetypes.guess_type(key)[0] or "application/octet-stream"
    return declared


def _track(n: BovedaNode, op: str, bucket: str, key: str | None, status: int, started: float, **info: object) -> None:
    """Deja constancia de la petición en el feed del nodo (lo anima la interfaz)."""
    n.feed.push("request", op=op, bucket=bucket, key=key, status=status,
                ms=round((time.perf_counter() - started) * 1000, 1), coordinator=n.id, **info)


# ---------------------------------------------------------------- LIST
@router.get("/buckets")
async def list_buckets(n: Node) -> dict:
    return await n.coordinator.buckets()


@router.get("/objects")
@router.get("/buckets/{bucket}/objects")
async def list_objects(n: Node, bucket: str = DEFAULT_BUCKET, prefix: str = "", after: str | None = None,
                       limit: int = 100) -> dict:
    started = time.perf_counter()
    result = await n.coordinator.list(bucket, prefix, after, limit)
    _track(n, "LIST", bucket, prefix or None, 200, started, count=result["count"], asked=result["asked"])
    return result


# ---------------------------------------------------------------- HEAD
# (antes que GET para que HEAD no lo resuelva el handler de GET)
@router.head("/objects/{key:path}")
@router.head("/buckets/{bucket}/objects/{key:path}")
async def head_object(n: Node, key: str, bucket: str = DEFAULT_BUCKET) -> Response:
    started = time.perf_counter()
    try:
        record = await n.coordinator.head(bucket, key)
    except ApiError as exc:
        _track(n, "HEAD", bucket, key, exc.status, started)
        raise
    _track(n, "HEAD", bucket, key, 200, started, object_id=record["object_id"], version=record["version"])
    headers = _headers(n, record)
    headers["Content-Length"] = str(record["size"])
    return Response(status_code=200, headers=headers, media_type=record["content_type"])


# ----------------------------------------------------------------- GET
@router.get("/objects/{key:path}")
@router.get("/buckets/{bucket}/objects/{key:path}")
async def get_object(n: Node, request: Request, key: str, bucket: str = DEFAULT_BUCKET) -> Response:
    if not key:  # "/objects/" se comporta como LIST
        return PrettyJSONResponse(await list_objects(bucket=bucket, n=n))
    started = time.perf_counter()
    try:
        plan = await n.coordinator.get(bucket, key, if_none_match=request.headers.get("if-none-match"))
    except ApiError as exc:
        _track(n, "GET", bucket, key, exc.status, started, error=exc.message)
        raise
    record = plan.record
    headers = _headers(n, record)
    if plan.not_modified:
        _track(n, "GET", bucket, key, 304, started, object_id=record["object_id"], version=record["version"])
        return Response(status_code=304, headers=headers)
    headers["Content-Length"] = str(record["size"])
    headers["X-Served-By"] = ",".join(plan.served_by)
    headers["X-Read-Attempts"] = ",".join(plan.attempts)
    _track(n, "GET", bucket, key, 200, started, object_id=record["object_id"], version=record["version"],
           size=record["size"], served_by=list(plan.served_by), attempts=list(plan.attempts),
           chunks=len(record["chunks"]))
    if plan.stream is None:
        return Response(content=b"", media_type=record["content_type"], headers=headers)
    return StreamingResponse(plan.stream, media_type=record["content_type"], headers=headers)


# ----------------------------------------------------------------- PUT
async def _body(request: Request) -> AsyncIterator[bytes]:
    async for piece in request.stream():
        if piece:
            yield piece


@router.put("/objects/{key:path}")
@router.put("/buckets/{bucket}/objects/{key:path}")
async def put_object(n: Node, request: Request, key: str, bucket: str = DEFAULT_BUCKET) -> Response:
    started = time.perf_counter()
    length = request.headers.get("content-length")
    user_metadata = {name[len(META_PREFIX):]: value for name, value in request.headers.items()
                     if name.lower().startswith(META_PREFIX)}
    try:
        result = await n.coordinator.put(bucket, key, _body(request), _content_type(request, key), user_metadata,
                                         content_length=int(length) if length and length.isdigit() else None)
    except ApiError as exc:
        _track(n, "PUT", bucket, key, exc.status, started, error=exc.message)
        raise
    record = result["record"]
    body = {
        "bucket": bucket, "key": key, "object_id": record["object_id"], "version": record["version"],
        "version_id": record["version_id"], "size": record["size"], "chunks": len(record["chunks"]),
        "content_type": record["content_type"], "checksum_sha256": record["checksum"],
        "etag": etag_for(record["checksum"]), "coordinator": n.id, "replicas": result["holders"],
        "desired_placement": result["desired"], "replaced_version": result["replaced"],
        "durability": (f"{len(result['holders'])} copias confirmadas (W={n.s.write_quorum}) en nodos distintos:"
                       " cada bloque con SHA-256 verificado y fsync, metadatos en SQLite con fsync"),
    }
    if result["failures"]:
        body["write_failures"] = result["failures"]
    status = 201 if result["created"] else 200
    _track(n, "PUT", bucket, key, status, started, object_id=record["object_id"], version=record["version"],
           size=record["size"], replicas=result["holders"], desired=result["desired"], failures=result["failures"],
           chunks=len(record["chunks"]))
    return PrettyJSONResponse(body, status_code=status,
                              headers={"ETag": etag_for(record["checksum"]), "X-Object-Id": record["object_id"],
                                       "X-Coordinator": n.id})


# -------------------------------------------------------------- DELETE
@router.delete("/objects/{key:path}")
@router.delete("/buckets/{bucket}/objects/{key:path}")
async def delete_object(n: Node, key: str, bucket: str = DEFAULT_BUCKET) -> Response:
    started = time.perf_counter()
    try:
        result = await n.coordinator.delete(bucket, key)
    except ApiError as exc:
        _track(n, "DELETE", bucket, key, exc.status, started, error=exc.message)
        raise
    _track(n, "DELETE", bucket, key, 204, started, deleted=result["deleted"], replicas=result.get("holders", []))
    # DELETE es idempotente (como en S3): 204 exista o no el objeto
    return Response(status_code=204, headers={"X-Deleted": "true" if result["deleted"] else "false",
                                              "X-Coordinator": n.id})
