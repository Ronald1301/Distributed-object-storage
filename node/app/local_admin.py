"""Crear, parar y borrar nodos como PROCESOS de esta máquina (modo `./boveda local`).

Es el equivalente de docker_admin.py cuando no hay Docker, con los mismos
métodos, para que la interfaz funcione igual en los dos modos. También es sólo
GESTIÓN DE INFRAESTRUCTURA: no interviene en la replicación ni en la membresía.
Un nodo creado así contacta con las semillas y se une por gossip.

Comparte con la consola la carpeta LOCAL_STATE_DIR (.boveda-local/):
  <id>.json  puerto, pid, semillas y peso     <id>/  disco del nodo     <id>.log
Así `./boveda local ps|kill|down` ve los nodos creados desde la interfaz y al revés.
Cualquier nodo puede administrar a los demás: no depende de uno concreto.
"""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import httpx

from .docker_admin import ACTIONS, NODE_ID_RE, _natural
from .errors import ApiError

if TYPE_CHECKING:
    from .node import BovedaNode

NODE_DIR = Path(__file__).resolve().parents[1]  # carpeta desde la que se lanza `app.main:app`
START_TIMEOUT_S = 20.0
STOP_TIMEOUT_S = 10.0


class LocalAdmin:
    def __init__(self, node: BovedaNode, state_dir: str):
        self.n = node
        self.s = node.s
        self.dir = Path(state_dir)
        self._children: list[subprocess.Popen] = []  # para recoger a los hijos que terminan

    async def close(self) -> None:
        """Los nodos creados siguen vivos aunque este se pare (son independientes)."""

    async def available(self) -> bool:
        return True

    # ---------------------------------------------------------------- listar
    def _infos(self) -> dict[str, dict]:
        out = {}
        for path in self.dir.glob("*.json"):
            try:
                info = json.loads(path.read_text())
                out[info["node_id"]] = info
            except (OSError, ValueError, KeyError):  # borrado o a medio escribir por otro nodo
                continue
        return out

    def _states(self, infos: dict[str, dict]) -> dict[str, str]:
        """running | paused | exited de cada nodo, comprobando que el pid sigue siendo SUYO."""
        self._children = [c for c in self._children if c.poll() is None]
        if os.name == "nt":
            return {k: "running" if _port_open(i["port"]) else "exited" for k, i in infos.items()}
        pids = [str(i["pid"]) for i in infos.values() if i.get("pid")]
        seen: dict[int, tuple[str, str]] = {}
        if pids:
            out = subprocess.run(["ps", "-ww", "-o", "pid=,stat=,command=", "-p", ",".join(pids)],
                                 capture_output=True, text=True, check=False).stdout
            for line in out.splitlines():
                pid, stat, command = (line.split(None, 2) + ["", ""])[:3]
                seen[int(pid)] = (stat, command)
        states = {}
        for node_id, info in infos.items():
            stat, command = seen.get(info.get("pid") or 0, ("", ""))
            mine = "app.main:app" in command and f"--port {info['port']}" in command
            states[node_id] = "exited" if not mine else "paused" if stat.startswith("T") else "running"
        return states

    async def containers(self) -> list[dict]:
        infos = await asyncio.to_thread(self._infos)
        states = await asyncio.to_thread(self._states, infos)
        return [{"node_id": k, "container": None, "id": str(infos[k].get("pid")), "state": states[k],
                 "status": f"proceso {infos[k].get('pid')}", "host_port": infos[k]["port"], "image": None}
                for k in sorted(infos, key=_natural)]

    async def _find(self, node_id: str) -> tuple[dict, str]:
        infos = await asyncio.to_thread(self._infos)
        if node_id not in infos:
            raise ApiError(404, f"{node_id} no es un proceso local de este clúster", node_id=node_id)
        info = infos[node_id]
        return info, (await asyncio.to_thread(self._states, {node_id: info}))[node_id]

    # ----------------------------------------------------------------- crear
    async def create_node(self, node_id: str | None = None, weight: float = 1.0) -> dict:
        if weight <= 0:
            raise ApiError(400, "El peso debe ser positivo")
        infos = await asyncio.to_thread(self._infos)
        known = {m["node_id"] for m in self.n.membership.all()} | set(infos)
        used = {i["port"] for i in infos.values()}
        base = self.s.host_port_base
        if node_id:
            if not NODE_ID_RE.match(node_id):
                raise ApiError(400, "Id de nodo inválido (minúsculas, dígitos y '-', empieza por letra)")
            if node_id in known:
                raise ApiError(409, f"Ya existe un nodo llamado {node_id}")
            port = base + 51
            while port in used or _port_open(port):
                port += 1
        else:
            k = 1
            while f"node{k}" in known or base + k in used or _port_open(base + k):
                k += 1
            node_id, port = f"node{k}", base + k
        info = {"node_id": node_id, "port": port, "url": f"http://127.0.0.1:{port}", "pid": None,
                "seeds": self._seeds(node_id), "weight": weight}
        try:  # reserva atómica del nombre: dos nodos podrían estar creando a la vez
            await asyncio.to_thread(self._reserve, info)
        except FileExistsError:
            raise ApiError(409, f"Otro nodo acaba de crear {node_id}; repite la petición") from None
        try:
            await self._launch(info)
        except ApiError:
            (self.dir / f"{node_id}.json").unlink(missing_ok=True)
            raise
        self.n.events.record("admin.node-created",
                             f"{self.n.id} creó el proceso local {node_id} (puerto {port}); se unirá por gossip",
                             node_id=node_id, port=port)
        return {"node_id": node_id, "container": None, "url": info["url"], "internal_url": info["url"],
                "host_port": port, "weight": weight, "seeds": info["seeds"]}

    def _reserve(self, info: dict) -> None:
        with open(self.dir / f"{info['node_id']}.json", "x") as f:
            json.dump(info, f)

    def _seeds(self, node_id: str) -> list[str]:
        return [m["url"] for m in self.n.membership.all() if m["node_id"] != node_id
                and m["membership"] != "DECOMMISSIONED" and self.n.membership.alive(m["node_id"])][:5]

    def _spawn(self, info: dict) -> subprocess.Popen:
        env = {**os.environ, "NODE_ID": info["node_id"], "NODE_URL": info["url"], "PUBLIC_URL": info["url"],
               "SEEDS": ",".join(info["seeds"]), "NODE_WEIGHT": f"{info.get('weight', 1.0):g}",
               "DATA_DIR": str(self.dir / info["node_id"]), "DOCKER_ADMIN": "0", "LOCAL_STATE_DIR": str(self.dir)}
        kwargs: dict = {"start_new_session": True} if os.name != "nt" else {
            "creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}  # type: ignore[attr-defined]
        with open(self.dir / f"{info['node_id']}.log", "ab") as log:
            child = subprocess.Popen(
                [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", str(info["port"]),
                 "--no-access-log"], cwd=NODE_DIR, env=env, stdout=log, stderr=log, **kwargs)
        self._children.append(child)
        info["pid"] = child.pid
        path = self.dir / f"{info['node_id']}.json"
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(info))
        tmp.replace(path)
        return child

    async def _launch(self, info: dict) -> None:
        child = await asyncio.to_thread(self._spawn, info)
        async with httpx.AsyncClient(timeout=1) as http:
            deadline = asyncio.get_running_loop().time() + START_TIMEOUT_S
            while child.poll() is None and asyncio.get_running_loop().time() < deadline:
                try:
                    if (await http.get(info["url"] + "/health")).status_code == 200:
                        return
                except httpx.HTTPError:
                    pass
                await asyncio.sleep(0.2)
        if child.poll() is None:
            child.kill()
        raise ApiError(502, f"{info['node_id']} no arrancó: mira {self.dir / info['node_id']}.log")

    # ------------------------------------------------------ acciones simples
    async def action(self, node_id: str, action: str) -> dict:
        if action not in ACTIONS:
            raise ApiError(400, f"Acción desconocida: {action}", allowed=sorted(ACTIONS))
        info, state = await self._find(node_id)
        if action == "restart":
            self._not_myself(node_id, "reiniciarse")
            if state != "exited":
                await self._signal(info, "stop")
                await self._wait_exit(node_id)
            state = "exited"
        if action in ("start", "restart"):
            if state != "exited":
                raise ApiError(409, f"{node_id} ya está en marcha")
            info["seeds"] = self._seeds(node_id) or info["seeds"]
            await self._launch(info)
        elif state == "exited":
            raise ApiError(409, f"{node_id} no está en marcha")
        else:
            await self._signal(info, action)
        verb = {"stop": "parado (SIGTERM)", "start": "arrancado", "kill": "matado (SIGKILL, como un corte de luz)",
                "pause": "congelado (pause)", "unpause": "descongelado", "restart": "reiniciado"}[action]
        self.n.events.record(f"admin.{action}", f"{self.n.id}: proceso de {node_id} {verb}", node_id=node_id)
        return {"node_id": node_id, "container": None, "action": action, "ok": True}

    def _not_myself(self, node_id: str, what: str) -> None:
        if node_id == self.n.id:
            raise ApiError(409, f"{node_id} no puede {what} a sí mismo: pídeselo a otro nodo")

    async def _signal(self, info: dict, action: str) -> None:
        names = {"stop": ["SIGTERM", "SIGCONT"], "kill": ["SIGKILL" if hasattr(signal, "SIGKILL") else "SIGTERM"],
                 "pause": ["SIGSTOP"], "unpause": ["SIGCONT"]}[action]  # stop despierta a un proceso congelado
        signals = [getattr(signal, name) for name in names if hasattr(signal, name)]
        if not signals:
            raise ApiError(501, f"'{action}' no está disponible en este sistema operativo")

        def send() -> None:
            for sig in signals:
                try:
                    os.kill(info["pid"], sig)
                except ProcessLookupError:
                    return
        if info["node_id"] == self.n.id:  # a mí mismo: primero sale la respuesta HTTP
            asyncio.get_running_loop().call_later(0.5, send)
        else:
            send()

    async def _wait_exit(self, node_id: str) -> None:
        for _ in range(int(STOP_TIMEOUT_S / 0.1)):
            info, state = await self._find(node_id)
            if state == "exited":
                return
            await asyncio.sleep(0.1)
        await self._signal(info, "kill")
        await asyncio.sleep(0.3)

    async def remove(self, node_id: str, wipe: bool = False) -> dict:
        info, state = await self._find(node_id)
        self._not_myself(node_id, "eliminarse")
        if state != "exited":
            await self._signal(info, "kill")
            await self._wait_exit(node_id)
        (self.dir / f"{node_id}.json").unlink(missing_ok=True)
        if wipe:  # node_id viene de un fichero de estado propio, no de la petición
            await asyncio.to_thread(shutil.rmtree, self.dir / info["node_id"], True)
        self.n.events.record("admin.removed", f"{self.n.id}: proceso de {node_id} eliminado"
                             + (" y su disco borrado" if wipe else ""), node_id=node_id)
        return {"node_id": node_id, "removed": True, "wiped": wipe}


def _port_open(port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.3)
        return s.connect_ex(("127.0.0.1", port)) == 0
