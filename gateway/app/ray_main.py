"""FastAPI entrypoint that serves the shared UI on the Ray prototype backend.

Run from the repository root with ``uvicorn gateway.app.ray_main:app``. The
backend attaches to an already-running shared Ray cluster and named P16 actors.
"""
from __future__ import annotations

import hashlib
import mimetypes
import time
from collections.abc import Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from email.utils import format_datetime
from pathlib import Path

from fastapi import FastAPI, Request, Response
from fastapi.responses import FileResponse
from starlette.concurrency import run_in_threadpool

from ray_proto.driver import (
    DataUnavailable,
    InsufficientNodes,
    NodePlacementError,
    ObjectNotFound,
    WriteQuorumError,
)
from ray_proto.metadata_actor import CommitConflict, PreconditionFailed

from .errors import ApiError
from .ids import etag_for, etag_matches
from .ray_backend import RayBackend, connect_ray_backend
from .responses import PrettyJSONResponse

UI_FILE = Path(__file__).parent / "static" / "ui.html"
META_PREFIX = "x-meta-"
DEFAULT_BUCKET = "default"


def _response_headers(obj: dict, replicas: list[dict] | None = None) -> dict[str, str]:
    updated = obj.get("updated_at")
    if isinstance(updated, (int, float)):
        modified = datetime.fromtimestamp(updated, tz=UTC)
    elif isinstance(updated, datetime):
        modified = updated.astimezone(UTC)
    else:
        modified = datetime.now(UTC)
    headers = {
        "ETag": etag_for(obj["checksum"]),
        "Last-Modified": format_datetime(modified, usegmt=True),
        "X-Object-Id": obj["id"],
        "X-Object-Version": str(obj["version"]),
        "X-Checksum-SHA256": obj["checksum"],
    }
    for name, value in (obj.get("user_metadata") or {}).items():
        headers[f"X-Meta-{name}"] = value
    if replicas is not None:
        headers["X-Replicas"] = ",".join(f"{r['node_id']}:{r['status']}" for r in replicas)
    return headers


def _api_error(exc: Exception) -> ApiError:
    if isinstance(exc, ApiError):
        return exc
    if isinstance(exc, ObjectNotFound):
        return ApiError(404, "Objeto no encontrado")
    if isinstance(exc, WriteQuorumError):
        return ApiError(503, "No se alcanzó el quórum de escritura", request_id=exc.request_id,
                        required_acks=exc.required, failures=exc.failures, attempts=exc.attempts)
    if isinstance(exc, (InsufficientNodes, NodePlacementError)):
        return ApiError(503, str(exc))
    if isinstance(exc, DataUnavailable):
        return ApiError(503, "El objeto existe, pero no hay una réplica legible", attempts=exc.attempts)
    cause = getattr(exc, "as_instanceof_cause", None)
    if callable(cause):
        try:
            unwrapped = cause()
        except (AttributeError, TypeError):
            unwrapped = exc
        if isinstance(unwrapped, PreconditionFailed):
            return ApiError(412, str(unwrapped))
        if isinstance(unwrapped, CommitConflict):
            return ApiError(409, str(unwrapped))
    if isinstance(exc, PreconditionFailed):
        return ApiError(412, str(exc))
    if isinstance(exc, CommitConflict):
        return ApiError(409, str(exc))
    if isinstance(exc, ValueError):
        return ApiError(400, str(exc))
    if type(exc).__module__.startswith("ray."):
        return ApiError(503, "El clúster o un actor Ray no está disponible", detail=str(exc))
    return ApiError(500, "Error interno del backend Ray", detail=str(exc))


def create_app(backend_factory: Callable[[], RayBackend] = connect_ray_backend) -> FastAPI:
    """Factory para permitir pruebas HTTP con un backend sustituto."""

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.backend = await run_in_threadpool(backend_factory)
        try:
            yield
        finally:
            app.state.backend.ray.shutdown()

    app = FastAPI(
        title="P16 · Almacén de objetos distribuido (Ray)",
        version="1.0.0-ray",
        lifespan=lifespan,
        default_response_class=PrettyJSONResponse,
    )

    @app.exception_handler(ApiError)
    async def api_error_handler(request: Request, exc: ApiError) -> PrettyJSONResponse:
        return PrettyJSONResponse(exc.body(), status_code=exc.status)

    def backend(request: Request) -> RayBackend:
        result = getattr(request.app.state, "backend", None)
        if result is None:
            raise ApiError(503, "El adaptador Ray aún no está conectado")
        return result

    async def invoke(request: Request, op: str, bucket_name: str, key: str | None, fn: Callable, *args, **kwargs):
        started = time.perf_counter()
        service = backend(request)
        try:
            result = await run_in_threadpool(fn, *args, **kwargs)
        except Exception as exc:
            error = _api_error(exc)
            service.push("request", op=op, bucket=bucket_name, key=key, status=error.status,
                         error=error.message, ms=round((time.perf_counter() - started) * 1000, 1))
            raise error from exc
        return result, service, started

    @app.get("/", include_in_schema=False)
    async def root() -> dict:
        return {"service": "P16 Ray HTTP adapter", "backend": "ray",
                "ui": "/ui", "objects": "PUT|GET|HEAD|DELETE /objects/{key}",
                "list": "GET /objects?prefix=&limit=&after=", "cluster": "/cluster/map"}

    @app.get("/ui", include_in_schema=False)
    async def ui() -> FileResponse:
        return FileResponse(UI_FILE, media_type="text/html", headers={"Cache-Control": "no-store"})

    @app.get("/health")
    async def health(request: Request) -> dict:
        service = backend(request)
        try:
            stats = await run_in_threadpool(service.call, "stats")
        except Exception as exc:
            raise _api_error(exc) from exc
        return {"status": "ok", "role": "ray-http-adapter", "backend": "ray",
                "metadata_actor": "ok", "registered_storage_nodes": stats["nodes"]}

    @app.get("/buckets")
    async def list_buckets(request: Request) -> dict:
        result, _, _ = await invoke(request, "LIST", DEFAULT_BUCKET, None,
                                    backend(request).call, "list_buckets")
        return {"buckets": result}

    @app.get("/objects")
    @app.get("/buckets/{bucket}/objects")
    async def list_objects(request: Request, bucket: str = DEFAULT_BUCKET, prefix: str = "",
                           after: str | None = None, limit: int = 100) -> dict:
        service = backend(request)
        rows, service, started = await invoke(request, "LIST", bucket, prefix or None,
                                              service.driver.list, bucket=bucket, prefix=prefix,
                                              after=after, limit=limit)
        service.push("request", op="LIST", bucket=bucket, key=prefix or None, status=200,
                     count=len(rows), ms=round((time.perf_counter() - started) * 1000, 1))
        return {"bucket": bucket, "prefix": prefix, "objects": rows, "count": len(rows),
                "next": rows[-1]["key"] if len(rows) == limit else None}

    @app.head("/objects/{key:path}")
    @app.head("/buckets/{bucket}/objects/{key:path}")
    async def head_object(request: Request, key: str, bucket: str = DEFAULT_BUCKET) -> Response:
        service = backend(request)
        try:
            service.driver._validate_name(bucket, key)
            obj = await run_in_threadpool(service.call, "find_active_with_replicas", bucket, key)
            if obj is None:
                raise ApiError(404, "Objeto no encontrado", bucket=bucket, key=key)
        except Exception as exc:
            raise _api_error(exc) from exc
        service.push("request", op="HEAD", bucket=bucket, key=key, status=200,
                     object_id=obj["id"], version=obj["version"],
                     replicas=[r["node_id"] for r in obj["replicas"]])
        headers = _response_headers(obj, obj["replicas"])
        headers["Content-Length"] = str(obj["size"])
        return Response(status_code=200, headers=headers, media_type=obj["content_type"])

    @app.get("/objects/{key:path}")
    @app.get("/buckets/{bucket}/objects/{key:path}")
    async def get_object(request: Request, key: str, bucket: str = DEFAULT_BUCKET) -> Response:
        service = backend(request)
        try:
            service.driver._validate_name(bucket, key)
            for _attempt in range(2):
                obj = await run_in_threadpool(service.call, "find_active", bucket, key)
                if obj is None:
                    raise ApiError(404, "Objeto no encontrado", bucket=bucket, key=key)
                headers = _response_headers(obj)
                if etag_matches(request.headers.get("if-none-match", ""), obj["checksum"]):
                    service.push("request", op="GET", bucket=bucket, key=key, status=304,
                                 object_id=obj["id"], version=obj["version"])
                    return Response(status_code=304, headers=headers)
                data = await run_in_threadpool(service.driver.get, key, bucket=bucket)
                if hashlib.sha256(data).hexdigest() == obj["checksum"]:
                    break
            else:
                raise ApiError(503, "La versión cambió durante la lectura; vuelve a intentarlo")
        except Exception as exc:
            error = _api_error(exc)
            service.push("request", op="GET", bucket=bucket, key=key, status=error.status,
                         error=error.message)
            raise error from exc
        service.push("request", op="GET", bucket=bucket, key=key, status=200,
                     object_id=obj["id"], version=obj["version"], size=len(data),
                     served_by="RayObjectDriver", attempts=[])
        headers["X-Served-By"] = "RayObjectDriver"
        headers["X-Read-Attempts"] = ""
        return Response(content=data, media_type=obj["content_type"], headers=headers)

    async def write_object(request: Request, bucket: str, key: str) -> Response:
        service = backend(request)
        length = request.headers.get("content-length")
        if length:
            try:
                declared_size = int(length)
            except ValueError as exc:
                raise ApiError(400, "Content-Length inválido") from exc
            if declared_size > service.max_object_bytes:
                raise ApiError(413, "Objeto demasiado grande", maximum_bytes=service.max_object_bytes)
        chunks: list[bytes] = []
        size = 0
        async for chunk in request.stream():
            size += len(chunk)
            if size > service.max_object_bytes:
                raise ApiError(413, "Objeto demasiado grande", maximum_bytes=service.max_object_bytes)
            chunks.append(chunk)
        data = b"".join(chunks)
        content_type = request.headers.get("content-type", "").strip()
        if not content_type or content_type.startswith("application/x-www-form-urlencoded"):
            content_type = mimetypes.guess_type(key)[0] or "application/octet-stream"
        metadata = {name[len(META_PREFIX):]: value for name, value in request.headers.items()
                    if name.lower().startswith(META_PREFIX)}
        result, service, started = await invoke(
            request, "PUT", bucket, key, service.driver.put, key, data, bucket=bucket,
            content_type=content_type, user_metadata=metadata,
            if_match=request.headers.get("if-match"),
            if_none_match=request.headers.get("if-none-match"),
        )
        obj = result["object"]
        stored = result["stored_on"]
        status = 201 if result["created"] else 200
        service.push("request", op="PUT", bucket=bucket, key=key, status=status,
                     object_id=obj["id"], version=obj["version"], size=obj["size"],
                     replicas=stored, stored_on=stored, desired=result["desired"],
                     failures=result["failures"], ms=round((time.perf_counter() - started) * 1000, 1))
        body = {
            "id": obj["id"], "bucket": obj["bucket"], "key": obj["key"],
            "version": obj["version"], "size": obj["size"],
            "content_type": obj["content_type"], "checksum_sha256": obj["checksum"],
            "etag": etag_for(obj["checksum"]), "replicas": stored,
            "desired_placement": result["desired"],
            "durability": f"{len(stored)} copias confirmadas por el driver Ray; revisión de salud no disponible",
            "write_failures": result["failures"],
        }
        return PrettyJSONResponse(body, status_code=status,
                                  headers={"ETag": etag_for(obj["checksum"]), "X-Object-Id": obj["id"]})

    @app.put("/objects/{key:path}")
    @app.put("/buckets/{bucket}/objects/{key:path}")
    async def put_object(request: Request, key: str, bucket: str = DEFAULT_BUCKET) -> Response:
        return await write_object(request, bucket, key)

    @app.delete("/objects/{key:path}")
    @app.delete("/buckets/{bucket}/objects/{key:path}")
    async def delete_object(request: Request, key: str, bucket: str = DEFAULT_BUCKET) -> Response:
        service = backend(request)
        deleted, service, _ = await invoke(request, "DELETE", bucket, key,
                                           service.driver.delete, key, bucket=bucket)
        service.push("request", op="DELETE", bucket=bucket, key=key, status=204,
                     deleted=deleted is not None,
                     object_id=deleted["id"] if deleted else None)
        return Response(status_code=204, headers={"X-Deleted": "true" if deleted else "false"})

    @app.get("/cluster/config")
    async def cluster_config() -> dict:
        return backend_from_app(app).config()

    @app.get("/cluster/map")
    async def cluster_map(limit: int = 400) -> dict:
        try:
            return await run_in_threadpool(backend_from_app(app).map, limit)
        except Exception as exc:
            raise _api_error(exc) from exc

    @app.get("/cluster/locate")
    async def locate(key: str, bucket: str = DEFAULT_BUCKET) -> dict:
        try:
            return await run_in_threadpool(backend_from_app(app).locate, bucket, key)
        except Exception as exc:
            raise _api_error(exc) from exc

    @app.get("/cluster/feed")
    async def feed(request: Request, after: int = 0) -> dict:
        return backend(request).feed(after)

    @app.get("/cluster/events")
    async def events(request: Request, limit: int = 40) -> dict:
        return {"events": backend(request).events(limit)}

    def backend_from_app(target: FastAPI) -> RayBackend:
        result = getattr(target.state, "backend", None)
        if result is None:
            raise ApiError(503, "El adaptador Ray aún no está conectado")
        return result

    return app


app = create_app()
