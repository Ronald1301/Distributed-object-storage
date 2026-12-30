"""Aplicación HTTP de un nodo (FastAPI sólo como capa HTTP)."""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse

from . import api_cluster, api_internal, api_objects
from .errors import ApiError
from .node import BovedaNode
from .responses import PrettyJSONResponse

STATIC = Path(__file__).parent / "static"
# rutas que nunca se retrasan ni se bloquean con los fallos simulados (para poder "curar")
_FAULT_EXEMPT = ("/internal/faults", "/cluster/heal", "/cluster/faults", "/ui", "/health", "/favicon")


def create_app(node: BovedaNode, manage_lifecycle: bool = False) -> FastAPI:
    lifespan = None
    if manage_lifecycle:
        @asynccontextmanager
        async def lifespan(app: FastAPI) -> AsyncIterator[None]:
            await node.start(background=True)
            try:
                yield
            finally:
                await node.stop()

    app = FastAPI(title=f"Bóveda · {node.id}", version="2.0", default_response_class=PrettyJSONResponse,
                  lifespan=lifespan)
    app.state.node = node
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"],
                       expose_headers=["*"])

    @app.middleware("http")
    async def simulated_network(request: Request, call_next):
        path = request.url.path
        if not path.startswith(_FAULT_EXEMPT):
            sender = request.headers.get("x-boveda-from")
            if sender and node.faults.blocks(sender):  # partición: tampoco se aceptan sus mensajes
                return JSONResponse({"error": f"{node.id} no acepta mensajes de {sender} (partición simulada)"},
                                    status_code=503)
            if node.faults.delay_ms:
                await asyncio.sleep(node.faults.delay_ms / 1000)
        return await call_next(request)

    @app.exception_handler(ApiError)
    async def api_error(_: Request, exc: ApiError) -> PrettyJSONResponse:
        return PrettyJSONResponse(exc.body(), status_code=exc.status)

    @app.get("/", include_in_schema=False)
    async def root() -> RedirectResponse:
        return RedirectResponse("/ui")

    @app.get("/health")
    async def health() -> dict:
        me = node.membership.me()
        return {"status": "ok", "node_id": node.id, "membership": me["membership"], "boot": node.feed.boot_id,
                "members": len(node.membership.all())}

    @app.get("/ui", include_in_schema=False)
    async def ui() -> FileResponse:
        return FileResponse(STATIC / "ui.html", media_type="text/html; charset=utf-8",
                            headers={"Cache-Control": "no-store"})

    @app.get("/ui/ejemplos.js", include_in_schema=False)
    async def ui_examples() -> FileResponse:
        return FileResponse(STATIC / "ejemplos.js", media_type="text/javascript; charset=utf-8",
                            headers={"Cache-Control": "no-store"})

    app.include_router(api_objects.router)
    app.include_router(api_cluster.router)
    app.include_router(api_internal.router)
    return app
