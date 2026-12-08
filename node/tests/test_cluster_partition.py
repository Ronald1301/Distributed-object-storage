"""Particiones de red, pérdida de mensajes y escrituras concurrentes en conflicto."""
from __future__ import annotations

import asyncio
import random
import unittest

from app.ids import object_id_for

from tests.harness import VirtualCluster


class PartitionTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.cluster = await VirtualCluster(5).__aenter__()

    async def asyncTearDown(self) -> None:
        await self.cluster.__aexit__(None, None, None)

    async def versions(self, bucket: str, key: str) -> set[str]:
        oid = object_id_for(bucket, key)
        out = set()
        for node in self.cluster.nodes.values():
            record = await node.meta.get(oid)
            if record is not None:
                out.add(record["version"])
        return out

    async def test_both_sides_accept_writes_and_converge_with_last_writer_wins(self) -> None:
        c = self.cluster
        await c.client("n1").put("/buckets/part/objects/k", content=b"antes")
        r = await c.client("n5").post("/cluster/partition", json={"groups": [["n1", "n2"]]})
        self.assertEqual(r.json()["groups"], [["n1", "n2"], ["n3", "n4", "n5"]])
        await c.detect()
        self.assertEqual(c.nodes["n1"].membership.state("n4"), "DOWN")
        self.assertEqual(c.nodes["n4"].membership.state("n1"), "DOWN")
        left = await c.client("n1").put("/buckets/part/objects/k", content=b"izquierda")
        self.assertIn(left.status_code, (200, 201), left.text)
        await asyncio.sleep(0.01)
        right = await c.client("n4").put("/buckets/part/objects/k", content=b"derecha")
        self.assertIn(right.status_code, (200, 201), right.text)
        # durante la partición cada lado lee su propia versión (disponibilidad > consistencia)
        self.assertEqual((await c.client("n2").get("/buckets/part/objects/k")).content, b"izquierda")
        self.assertEqual((await c.client("n3").get("/buckets/part/objects/k")).content, b"derecha")
        await c.client("n3").post("/cluster/heal")
        report = await c.settle()
        self.assertTrue(report["converged"], report)
        winner = max(left.json()["version"], right.json()["version"])
        self.assertEqual(winner, right.json()["version"])  # la última escritura (HLC) gana
        for node in c.live:
            self.assertEqual((await c.client(node).get("/buckets/part/objects/k")).content, b"derecha")
        self.assertEqual(await self.versions("part", "k"), {winner})

    async def test_isolated_node_cannot_reach_write_quorum(self) -> None:
        c = self.cluster
        await c.client("n2").put("/buckets/part/objects/k", content=b"v1")
        await c.client("n2").post("/cluster/partition", json={"groups": [["n1"]]})
        await c.detect()
        r = await c.client("n1").put("/buckets/part/objects/k", content=b"aislado")
        self.assertEqual(r.status_code, 503)
        ok = await c.client("n3").put("/buckets/part/objects/k", content=b"v2")  # el resto sigue
        self.assertIn(ok.status_code, (200, 201))
        await c.client("n1").post("/cluster/heal")  # se puede curar desde el nodo aislado
        await c.settle()
        for node in c.live:
            self.assertEqual((await c.client(node).get("/buckets/part/objects/k")).content, b"v2")

    async def test_delete_during_partition_wins_over_older_write(self) -> None:
        c = self.cluster
        await c.client("n1").put("/buckets/part/objects/k", content=b"x")
        await c.client("n1").post("/cluster/partition", json={"groups": [["n1", "n2"], ["n3", "n4", "n5"]]})
        await c.detect()
        await c.client("n1").put("/buckets/part/objects/k", content=b"escrito antes")
        await asyncio.sleep(0.01)
        d = await c.client("n5").delete("/buckets/part/objects/k")
        self.assertEqual(d.status_code, 204)
        await c.client("n1").post("/cluster/heal")
        await c.settle()
        for node in c.live:
            self.assertEqual((await c.client(node).get("/buckets/part/objects/k")).status_code, 404)

    async def test_partition_api_validation(self) -> None:
        c = self.cluster
        r = await c.client("n1").post("/cluster/partition", json={"groups": [["n1", "n2", "n3", "n4", "n5"]]})
        self.assertEqual(r.status_code, 400)
        r = await c.client("n1").post("/cluster/partition", json={"groups": [["n1"], ["n1", "n2"]]})
        self.assertEqual(r.status_code, 400)
        r = await c.client("n1").post("/cluster/partition", json={"groups": [["nX"]]})
        self.assertEqual(r.status_code, 404)

    async def test_message_loss_is_tolerated(self) -> None:
        c = self.cluster
        for name in ("n2", "n4"):
            c.nodes[name].faults.rng = random.Random(7)
            await c.client("n1").post("/cluster/faults", json={"node": name, "loss": 0.3})
        written = {}
        for i in range(20):
            for _attempt in range(6):  # el cliente reintenta si no hubo quórum
                r = await c.client(c.live[i % 5]).put(f"/buckets/part/objects/k{i}", content=f"v{i}".encode())
                if r.status_code in (200, 201):
                    written[f"k{i}"] = f"v{i}".encode()
                    break
        self.assertEqual(len(written), 20)
        await c.client("n1").post("/cluster/heal")
        report = await c.settle()
        self.assertTrue(report["converged"], report)
        for key, value in written.items():
            self.assertEqual((await c.client("n3").get(f"/buckets/part/objects/{key}")).content, value)

    async def test_concurrent_writers_on_same_key_agree_on_one_winner(self) -> None:
        c = self.cluster
        results = await asyncio.gather(*(
            c.client(node).put("/buckets/part/objects/carrera", content=node.encode()) for node in c.live))
        versions = {r.json()["version"]: r.json()["coordinator"] for r in results}
        await c.settle()
        winner = versions[max(versions)]
        for node in c.live:
            self.assertEqual((await c.client(node).get("/buckets/part/objects/carrera")).content, winner.encode())
        self.assertEqual(await self.versions("part", "carrera"), {max(versions)})


if __name__ == "__main__":
    unittest.main()
