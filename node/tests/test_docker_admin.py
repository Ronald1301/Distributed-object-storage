"""Crear y gestionar nodos con Docker, contra un Docker Engine falso (en memoria)."""
from __future__ import annotations

import json
import unittest

import httpx
from app.node import BovedaNode

from tests.harness import VirtualCluster


class FakeDocker:
    """Imita las rutas de la API de Docker Engine que usa docker_admin.py."""

    def __init__(self) -> None:
        self.containers: dict[str, dict] = {}
        self.volumes: set[str] = set()
        self.calls: list[tuple[str, str]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path, method = request.url.path, request.method
        self.calls.append((method, path))
        if path == "/_ping":
            return httpx.Response(200, text="OK")
        if path == "/volumes/create":
            self.volumes.add(json.loads(request.content)["Name"])
            return httpx.Response(201, json={})
        if path == "/containers/json":
            return httpx.Response(200, json=[
                {"Id": cid, "Names": [f"/{c['name']}"], "State": c["state"], "Status": c["state"],
                 "Labels": c["spec"]["Labels"], "Ports": [], "Image": c["spec"]["Image"]}
                for cid, c in self.containers.items()])
        if path == "/containers/create":
            spec = json.loads(request.content)
            if spec["Image"] != "boveda-node":
                return httpx.Response(404, json={"message": f"No such image: {spec['Image']}"})
            cid = f"{len(self.containers) + 1:064d}"
            self.containers[cid] = {"name": request.url.params["name"], "spec": spec, "state": "created"}
            return httpx.Response(201, json={"Id": cid})
        parts = path.strip("/").split("/")
        if parts[0] == "containers" and len(parts) == 3:
            cid = next(k for k in self.containers if k.startswith(parts[1]))
            self.containers[cid]["state"] = {"start": "running", "stop": "exited", "kill": "exited",
                                             "pause": "paused", "unpause": "running",
                                             "restart": "running"}[parts[2]]
            return httpx.Response(204)
        if parts[0] == "containers" and method == "DELETE":
            cid = next(k for k in self.containers if k.startswith(parts[1]))
            del self.containers[cid]
            return httpx.Response(204)
        if parts[0] == "volumes" and method == "DELETE":
            self.volumes.discard(parts[1])
            return httpx.Response(204)
        return httpx.Response(404, json={"message": f"ruta no simulada {method} {path}"})


class DockerAdminTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.cluster = await VirtualCluster(3, docker_admin=True, docker_image="boveda-node").__aenter__()
        self.fake = FakeDocker()
        node: BovedaNode = self.cluster.nodes["n2"]
        from app.docker_admin import DockerAdmin
        node.docker = DockerAdmin(node, httpx.MockTransport(self.fake))
        self.client = self.cluster.client("n2")

    async def asyncTearDown(self) -> None:
        await self.cluster.__aexit__(None, None, None)

    async def test_add_nodes_from_any_node(self) -> None:
        r = await self.client.post("/cluster/nodes", json={"count": 2})
        self.assertEqual(r.status_code, 201, r.text)
        created = r.json()["created"]
        self.assertEqual([c["node_id"] for c in created], ["node1", "node2"])  # n1..n3 no chocan con nodeK
        spec = next(iter(self.fake.containers.values()))["spec"]
        env = dict(e.split("=", 1) for e in spec["Env"])
        self.assertEqual(env["NODE_ID"], "node1")
        self.assertEqual(env["NODE_URL"], "http://node1:9000")
        self.assertEqual(env["PUBLIC_URL"], "http://localhost:9001")
        self.assertIn("http://n1:9000", env["SEEDS"])  # semillas: los miembros vivos
        self.assertEqual(spec["HostConfig"]["PortBindings"]["9000/tcp"][0]["HostPort"], "9001")
        self.assertIn("boveda-node1:/data", spec["HostConfig"]["Binds"])
        self.assertIn("boveda-node1", self.fake.volumes)
        self.assertEqual(spec["NetworkingConfig"]["EndpointsConfig"]["boveda-net"]["Aliases"], ["node1"])
        listing = (await self.client.get("/cluster/docker")).json()
        self.assertEqual([c["state"] for c in listing["containers"]], ["running", "running"])

    async def test_named_node_and_duplicates(self) -> None:
        r = await self.client.post("/cluster/nodes", json={"node_id": "node7", "weight": 2})
        self.assertEqual(r.json()["created"][0]["host_port"], 9007)
        r = await self.client.post("/cluster/nodes", json={"node_id": "node7"})
        self.assertEqual(r.status_code, 409)
        r = await self.client.post("/cluster/nodes", json={"node_id": "Mal Nombre"})
        self.assertEqual(r.status_code, 400)

    async def test_lifecycle_actions_and_removal(self) -> None:
        await self.client.post("/cluster/nodes", json={"node_id": "node4"})
        for action, state in [("pause", "paused"), ("unpause", "running"), ("stop", "exited"),
                              ("start", "running"), ("kill", "exited")]:
            r = await self.client.post(f"/cluster/nodes/node4/{action}")
            self.assertEqual(r.status_code, 200, r.text)
            self.assertEqual(next(iter(self.fake.containers.values()))["state"], state)
        r = await self.client.delete("/cluster/nodes/node4", params={"wipe": "true"})
        self.assertTrue(r.json()["wiped"])
        self.assertEqual(self.fake.containers, {})
        self.assertNotIn("boveda-node4", self.fake.volumes)
        r = await self.client.post("/cluster/nodes/node4/stop")
        self.assertEqual(r.status_code, 404)

    async def test_missing_image_gives_a_hint(self) -> None:
        self.cluster.nodes["n2"].docker.s = self.cluster.nodes["n2"].s.with_(docker_image="otra")
        r = await self.client.post("/cluster/nodes", json={})
        self.assertEqual(r.status_code, 400)
        self.assertIn("docker compose build", r.json()["error"])

    async def test_node_without_docker_explains_why(self) -> None:
        n1 = self.cluster.nodes["n1"]
        await n1.docker.close()
        n1.docker = None  # como un nodo arrancado con DOCKER_ADMIN=0
        r = await self.cluster.client("n1").post("/cluster/nodes", json={})
        self.assertEqual(r.status_code, 501)
        self.assertIn("DOCKER_ADMIN", r.json()["error"])


if __name__ == "__main__":
    unittest.main()
