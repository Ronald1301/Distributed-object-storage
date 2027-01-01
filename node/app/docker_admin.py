"""Crear, parar y borrar nodos con Docker desde la CLI o la interfaz.

Habla con el Docker Engine por su socket unix (API HTTP documentada, sin SDK).
Esto es sólo GESTIÓN DE INFRAESTRUCTURA, como lo sería `docker run`: no
interviene en la replicación, la membresía ni ninguna decisión distribuida.
Un nodo creado así arranca, contacta con las semillas y se une por gossip
igual que cualquier otro.

Todos los nodos montan el socket (si DOCKER_ADMIN=1), de modo que CUALQUIER
nodo puede crear o parar nodos: la administración tampoco depende de un nodo
concreto.

Convenciones (las usa también docker-compose.yml):
  contenedor  boveda-<id>      etiqueta boveda.node=1, boveda.node_id=<id>
  volumen     boveda-<id>      montado en /data
  red         DOCKER_NETWORK   alias <id> (dirección interna http://<id>:9000)
  puerto      HOST_PORT_BASE + número del nodo (node4 -> 9004)
"""
from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import httpx

from .config import inherited_env
from .errors import ApiError

if TYPE_CHECKING:
    from .node import BovedaNode

NODE_ID_RE = re.compile(r"^[a-z][a-z0-9-]{0,30}$")
LABEL = "boveda.node"
ACTIONS = {"stop": "stop", "start": "start", "kill": "kill", "pause": "pause", "unpause": "unpause",
           "restart": "restart"}


class DockerAdmin:
    def __init__(self, node: BovedaNode, transport: httpx.AsyncBaseTransport | None = None):
        self.n = node
        self.s = node.s
        transport = transport or httpx.AsyncHTTPTransport(uds=self.s.docker_socket)
        self._http = httpx.AsyncClient(transport=transport, base_url="http://docker", timeout=60)

    async def close(self) -> None:
        await self._http.aclose()

    # -------------------------------------------------------------- interno
    async def _req(self, method: str, path: str, *, ok: tuple[int, ...] = (200, 201, 204, 304),
                   **kwargs: Any) -> httpx.Response:
        try:
            resp = await self._http.request(method, path, **kwargs)
        except httpx.HTTPError as exc:
            raise ApiError(503, f"No se puede hablar con Docker ({self.s.docker_socket}): {exc}. ¿Está montado el"
                                " socket y DOCKER_ADMIN=1?") from exc
        if resp.status_code not in ok:
            try:
                message = resp.json().get("message", resp.text)
            except ValueError:
                message = resp.text
            if "No such image" in message:
                message += f" (construye la imagen con `docker compose build`; se espera '{self.s.docker_image}')"
            raise ApiError(502 if resp.status_code >= 500 else 400, f"Docker: {message}",
                           docker_status=resp.status_code)
        return resp

    async def available(self) -> bool:
        try:
            return (await self._http.get("/_ping")).status_code == 200
        except httpx.HTTPError:
            return False

    # ---------------------------------------------------------------- listar
    async def containers(self) -> list[dict]:
        filters = quote(json.dumps({"label": [f"{LABEL}=1"]}))
        resp = await self._req("GET", f"/containers/json?all=true&filters={filters}")
        out = []
        for c in resp.json():
            labels = c.get("Labels") or {}
            ports = [p.get("PublicPort") for p in c.get("Ports") or [] if p.get("PublicPort")]
            out.append({"node_id": labels.get("boveda.node_id"), "container": (c.get("Names") or ["?"])[0].lstrip("/"),
                        "id": c.get("Id", "")[:12], "state": c.get("State"), "status": c.get("Status"),
                        "host_port": ports[0] if ports else _int(labels.get("boveda.port")),
                        "image": c.get("Image")})
        out.sort(key=lambda c: _natural(c["node_id"] or ""))
        return out

    async def _container_of(self, node_id: str) -> dict:
        for c in await self.containers():
            if c["node_id"] == node_id:
                return c
        raise ApiError(404, f"No hay ningún contenedor de Docker para el nodo {node_id}", node_id=node_id)

    # ----------------------------------------------------------------- crear
    async def _next_id(self, used_ports: set[int]) -> tuple[str, int]:
        known = {m["node_id"] for m in self.n.membership.all()} | {c["node_id"] for c in await self.containers()}
        k = 1
        while f"node{k}" in known or self.s.host_port_base + k in used_ports:
            k += 1
        return f"node{k}", self.s.host_port_base + k

    async def create_node(self, node_id: str | None = None, weight: float = 1.0) -> dict:
        existing = await self.containers()
        used_ports = {c["host_port"] for c in existing if c["host_port"]}
        if node_id:
            if not NODE_ID_RE.match(node_id):
                raise ApiError(400, "Id de nodo inválido (minúsculas, dígitos y '-', empieza por letra)")
            if any(c["node_id"] == node_id for c in existing) or self.n.membership.get(node_id):
                raise ApiError(409, f"Ya existe un nodo llamado {node_id}")
            match = re.search(r"(\d+)$", node_id)
            port = self.s.host_port_base + int(match.group(1)) if match else 0
            if not port or port in used_ports:
                port = max([self.s.host_port_base + 50, *used_ports]) + 1
        else:
            node_id, port = await self._next_id(used_ports)
        if weight <= 0:
            raise ApiError(400, "El peso debe ser positivo")
        seeds = [m["url"] for m in self.n.membership.all()
                 if m["membership"] != "DECOMMISSIONED" and self.n.membership.alive(m["node_id"])]
        env = {**inherited_env(), "NODE_ID": node_id, "NODE_URL": f"http://{node_id}:9000",
               "PUBLIC_URL": f"http://{self.s.public_host}:{port}", "SEEDS": ",".join(seeds[:5]),
               "NODE_WEIGHT": f"{weight:g}", "DATA_DIR": "/data", "DOCKER_ADMIN": "1" if self.s.docker_admin else "0",
               "DOCKER_IMAGE": self.s.docker_image, "DOCKER_NETWORK": self.s.docker_network}
        volume = f"boveda-{node_id}"
        await self._req("POST", "/volumes/create",
                        json={"Name": volume, "Labels": {LABEL: "1", "boveda.node_id": node_id}})
        binds = [f"{volume}:/data"]
        if self.s.docker_admin:
            binds.append(f"{self.s.docker_socket}:{self.s.docker_socket}")
        spec = {
            "Image": self.s.docker_image,
            "Hostname": node_id,
            "Env": [f"{k}={v}" for k, v in sorted(env.items())],
            "Labels": {LABEL: "1", "boveda.node_id": node_id, "boveda.port": str(port), "boveda.created_by": self.n.id},
            "ExposedPorts": {"9000/tcp": {}},
            "HostConfig": {"PortBindings": {"9000/tcp": [{"HostPort": str(port)}]}, "Binds": binds,
                           "RestartPolicy": {"Name": "no"}},
            "NetworkingConfig": {"EndpointsConfig": {self.s.docker_network: {"Aliases": [node_id]}}},
        }
        container = f"boveda-{node_id}"
        created = (await self._req("POST", f"/containers/create?name={container}", json=spec)).json()
        await self._req("POST", f"/containers/{created['Id']}/start")
        self.n.events.record("admin.node-created",
                             f"{self.n.id} creó el contenedor {container} (puerto {port}); se unirá por gossip",
                             node_id=node_id, port=port)
        return {"node_id": node_id, "container": container, "url": f"http://{self.s.public_host}:{port}",
                "internal_url": f"http://{node_id}:9000", "host_port": port, "weight": weight, "seeds": seeds[:5]}

    # ------------------------------------------------------ acciones simples
    async def action(self, node_id: str, action: str) -> dict:
        if action not in ACTIONS:
            raise ApiError(400, f"Acción desconocida: {action}", allowed=sorted(ACTIONS))
        container = await self._container_of(node_id)
        await self._req("POST", f"/containers/{container['id']}/{ACTIONS[action]}")
        verb = {"stop": "parado (SIGTERM)", "start": "arrancado", "kill": "matado (SIGKILL, como un corte de luz)",
                "pause": "congelado (pause)", "unpause": "descongelado", "restart": "reiniciado"}[action]
        self.n.events.record(f"admin.{action}", f"{self.n.id}: contenedor de {node_id} {verb}", node_id=node_id)
        return {"node_id": node_id, "container": container["container"], "action": action, "ok": True}

    async def remove(self, node_id: str, wipe: bool = False) -> dict:
        container = await self._container_of(node_id)
        await self._req("DELETE", f"/containers/{container['id']}?force=true", ok=(200, 204, 404))
        wiped = False
        if wipe:
            await self._req("DELETE", f"/volumes/boveda-{node_id}", ok=(200, 204, 404))
            wiped = True
        self.n.events.record("admin.removed",
                             f"{self.n.id}: contenedor de {node_id} eliminado"
                             + (" y su disco borrado" if wipe else ""),
                             node_id=node_id)
        return {"node_id": node_id, "removed": True, "wiped": wiped}


def _int(value: str | None) -> int | None:
    try:
        return int(value) if value else None
    except ValueError:
        return None


def _natural(text: str) -> tuple:
    return tuple(int(t) if t.isdigit() else t for t in re.split(r"(\d+)", text))
