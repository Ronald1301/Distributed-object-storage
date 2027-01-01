"""Crear y gestionar nodos como procesos locales (sin Docker), con procesos de verdad."""
from __future__ import annotations

import os
import shutil
import tempfile
import unittest
from pathlib import Path

import httpx
from app.local_admin import LocalAdmin

from tests.harness import VirtualCluster

BASE_PORT = 19400  # lejos de los puertos de un clúster real


class LocalAdminTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.dir = Path(tempfile.mkdtemp(prefix="boveda-local-"))
        self.cluster = await VirtualCluster(1, host_port_base=BASE_PORT).__aenter__()
        node = self.cluster.nodes["n1"]
        self.admin = node.processes = LocalAdmin(node, str(self.dir))
        self.admin._seeds = lambda _node_id: []  # n1 sólo existe en la red en memoria
        self.client = self.cluster.client("n1")

    async def asyncTearDown(self) -> None:
        for c in await self.admin.containers():
            await self.admin.remove(c["node_id"], wipe=True)
        await self.cluster.__aexit__(None, None, None)
        shutil.rmtree(self.dir, ignore_errors=True)

    async def state(self, node_id: str) -> str:
        listing = (await self.client.get("/cluster/docker")).json()["containers"]
        return {c["node_id"]: c["state"] for c in listing}[node_id]

    async def test_full_lifecycle_of_a_real_process(self) -> None:
        self.assertEqual((await self.client.get("/cluster/config")).json()["node_admin"], "local")
        r = await self.client.post("/cluster/nodes", json={"count": 1, "weight": 2})
        self.assertEqual(r.status_code, 201, r.text)
        created = r.json()["created"][0]
        node_id = created["node_id"]
        async with httpx.AsyncClient() as http:
            self.assertEqual((await http.get(created["url"] + "/health")).json()["node_id"], node_id)
        self.assertTrue((self.dir / node_id).is_dir())
        steps = [("kill", "exited"), ("start", "running"), ("restart", "running"), ("stop", "exited")]
        if os.name != "nt":
            steps[2:2] = [("pause", "paused"), ("unpause", "running")]
        for action, expected in steps:
            r = await self.client.post(f"/cluster/nodes/{node_id}/{action}")
            self.assertEqual(r.status_code, 200, r.text)
            if expected == "exited":
                await self.admin._wait_exit(node_id)
            self.assertEqual(await self.state(node_id), expected, action)
        r = await self.client.post(f"/cluster/nodes/{node_id}/kill")
        self.assertEqual(r.status_code, 409)  # ya estaba parado
        r = await self.client.delete(f"/cluster/nodes/{node_id}", params={"wipe": "true"})
        self.assertTrue(r.json()["wiped"])
        self.assertFalse((self.dir / node_id).exists())
        self.assertEqual(await self.admin.containers(), [])

    async def test_never_touches_a_process_that_is_not_the_node(self) -> None:
        # tras reiniciar el equipo, el pid guardado puede ser de otro programa (aquí, este test)
        (self.dir / "node9.json").write_text(
            f'{{"node_id": "node9", "port": {BASE_PORT + 9}, "url": "x", "pid": {os.getpid()}, "seeds": []}}')
        self.assertEqual(await self.state("node9"), "exited")
        self.assertEqual((await self.client.post("/cluster/nodes/node9/kill")).status_code, 409)

    async def test_rejects_bad_names_unknown_nodes_and_self_removal(self) -> None:
        r = await self.client.post("/cluster/nodes", json={"node_id": "../fuera"})
        self.assertEqual(r.status_code, 400)
        self.assertEqual((await self.client.post("/cluster/nodes/nadie/kill")).status_code, 404)
        (self.dir / "n1.json").write_text(f'{{"node_id": "n1", "port": {BASE_PORT}, "url": "x", "pid": null}}')
        self.assertEqual((await self.client.delete("/cluster/nodes/n1")).status_code, 409)
        (self.dir / "n1.json").unlink()


class ExamplesPageTest(unittest.IsolatedAsyncioTestCase):
    async def test_ui_serves_the_examples_script(self) -> None:
        async with VirtualCluster(1) as c:
            self.assertIn("/ui/ejemplos.js", (await c.client("n1").get("/ui")).text)
            r = await c.client("n1").get("/ui/ejemplos.js")
            self.assertEqual(r.status_code, 200)
            self.assertIn("javascript", r.headers["content-type"])


if __name__ == "__main__":
    unittest.main()
