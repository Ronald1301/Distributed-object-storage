"""Membresía dinámica: añadir nodos, drenar, retirar, pesos, gossip y 10 nodos."""
from __future__ import annotations

import os
import random
import unittest

from app.membership import ACTIVE, DECOMMISSIONED

from tests.harness import VirtualCluster


async def fill(c: VirtualCluster, count: int, size: int = 2000) -> dict[str, bytes]:
    data = {}
    for i in range(count):
        key = f"obj-{i:03d}"
        data[key] = os.urandom(size + i)
        r = await c.client(c.live[i % len(c.live)]).put(f"/buckets/memb/objects/{key}", content=data[key])
        assert r.status_code in (200, 201), r.text
    return data


class MembershipTest(unittest.IsolatedAsyncioTestCase):
    size = 5

    async def asyncSetUp(self) -> None:
        self.cluster = await VirtualCluster(self.size).__aenter__()

    async def asyncTearDown(self) -> None:
        await self.cluster.__aexit__(None, None, None)

    async def copies_per_node(self) -> dict[str, int]:
        return {n: (await node.meta.counts())["records"] for n, node in self.cluster.nodes.items()}

    async def test_scale_out_rebalances_to_new_nodes(self) -> None:
        c = self.cluster
        data = await fill(c, 60)
        await c.add_node("n6")
        await c.add_node("n7", seeds=("http://n3:9000",))  # cualquier nodo sirve de semilla
        await c.gossip(3)
        report = await c.settle()
        self.assertTrue(report["converged"], report)
        self.assertEqual(report["summary"]["healthy"], 60)
        copies = await self.copies_per_node()
        self.assertEqual(sum(copies.values()), 180)  # exactamente N=3 copias de cada objeto
        self.assertGreater(copies["n6"], 0)
        self.assertGreater(copies["n7"], 0)
        for key, value in data.items():
            self.assertEqual((await c.client("n7").get(f"/buckets/memb/objects/{key}")).content, value)

    async def test_drain_moves_data_and_decommissions(self) -> None:
        c = self.cluster
        data = await fill(c, 30)
        r = await c.client("n4").post("/cluster/nodes/n2/drain")
        self.assertEqual(r.json()["member"]["membership"], "DRAINING")
        await c.gossip(3)
        for node in c.nodes.values():
            self.assertEqual(node.membership.get("n2")["membership"], "DRAINING")
        await c.settle()
        await c.gossip(3)
        self.assertEqual(c.nodes["n1"].membership.get("n2")["membership"], DECOMMISSIONED)
        self.assertEqual((await c.nodes["n2"].meta.counts())["records"], 0)
        self.assertEqual(c.nodes["n2"].blobs.inventory(), [])
        await c.crash("n2")  # ya se puede apagar sin perder nada
        await c.detect()
        for key, value in data.items():
            self.assertEqual((await c.client("n5").get(f"/buckets/memb/objects/{key}")).content, value)
        report = await c.settle()
        self.assertTrue(report["converged"], report)

    async def test_drain_is_blocked_when_too_few_nodes_remain(self) -> None:
        async with VirtualCluster(3) as c:
            await fill(c, 5)
            await c.client("n1").post("/cluster/nodes/n3/drain")
            await c.gossip(2)
            await c.repair(3)
            self.assertEqual(c.nodes["n3"].membership.me()["membership"], "DRAINING")  # se queda esperando
            self.assertEqual((await c.nodes["n3"].meta.counts())["records"], 5)  # y no suelta nada

    async def test_forget_dead_node_rereplicates_even_with_long_repair_delay(self) -> None:
        async with VirtualCluster(5, repair_delay_s=3600.0) as c:
            await fill(c, 20)
            await c.crash("n3")
            await c.detect()
            report = await c.settle(3)
            self.assertFalse(report["converged"])  # espera a REPAIR_DELAY: puede ser un reinicio
            await c.client("n1").post("/cluster/nodes/n3/forget")
            await c.gossip(2)
            report = await c.settle()
            self.assertTrue(report["converged"], report)
            self.assertEqual(report["summary"]["healthy"], 20)

    async def test_reactivate_after_drain(self) -> None:
        c = self.cluster
        await fill(c, 10)
        await c.client("n1").post("/cluster/nodes/n5/drain")
        await c.client("n1").post("/cluster/nodes/n5/activate")
        await c.gossip(3)
        self.assertEqual(c.nodes["n3"].membership.get("n5")["membership"], ACTIVE)
        report = await c.settle()
        self.assertTrue(report["converged"], report)

    async def test_weight_shifts_load(self) -> None:
        c = self.cluster
        await fill(c, 80, size=100)
        before = (await self.copies_per_node())["n1"]
        r = await c.client("n2").post("/cluster/nodes/n1/weight", json={"weight": 4})
        self.assertEqual(r.json()["member"]["weight"], 4)
        await c.gossip(3)
        report = await c.settle()
        self.assertTrue(report["converged"], report)
        copies = await self.copies_per_node()
        self.assertGreater(copies["n1"], before)
        self.assertEqual(copies["n1"], max(copies.values()))

    async def test_gossip_spreads_a_new_member_from_a_single_seed(self) -> None:
        c = self.cluster
        await c.add_node("n6", seeds=("http://n5:9000",))
        await c.gossip(4)
        for node in c.nodes.values():
            self.assertEqual(sorted(m["node_id"] for m in node.membership.all()),
                             ["n1", "n2", "n3", "n4", "n5", "n6"], node.id)

    async def test_admin_change_accepted_by_any_node_wins_by_stamp(self) -> None:
        c = self.cluster
        await c.client("n2").post("/cluster/nodes/n4/weight", json={"weight": 2})
        await c.client("n5").post("/cluster/nodes/n4/weight", json={"weight": 3})  # cambio posterior
        await c.gossip(4)
        self.assertEqual({node.membership.get("n4")["weight"] for node in c.nodes.values()}, {3})

    async def test_restart_keeps_membership_from_disk(self) -> None:
        c = self.cluster
        await c.restart("n1")
        self.assertEqual(sorted(m["node_id"] for m in c.nodes["n1"].membership.all()),
                         ["n1", "n2", "n3", "n4", "n5"])


class TenNodesTest(unittest.IsolatedAsyncioTestCase):
    async def test_ten_nodes_many_objects_two_crashes_and_recovery(self) -> None:
        async with VirtualCluster(10) as c:
            data = await fill(c, 100, size=3000)
            rng = random.Random(42)
            victims = rng.sample(c.live, 2)
            for victim in victims:
                await c.crash(victim)
            await c.detect()
            for key, value in data.items():
                reader = rng.choice(c.live)
                self.assertEqual((await c.client(reader).get(f"/buckets/memb/objects/{key}")).content, value)
            report = await c.settle()
            self.assertTrue(report["converged"], report)
            self.assertEqual(report["summary"]["healthy"], 100)
            for victim in victims:
                await c.restart(victim)
            report = await c.settle()
            self.assertTrue(report["converged"], report)
            copies = sum([(await n.meta.counts())["records"] for n in c.nodes.values()])
            self.assertEqual(copies, 300)

    async def test_seven_nodes_with_n5_w3_r3(self) -> None:
        async with VirtualCluster(7, replication_factor=5, write_quorum=3, read_quorum=3) as c:
            data = await fill(c, 20)
            for victim in ("n2", "n5"):
                await c.crash(victim)
            await c.detect()
            for key, value in data.items():
                self.assertEqual((await c.client("n7").get(f"/buckets/memb/objects/{key}")).content, value)
            r = await c.client("n1").put("/buckets/memb/objects/nuevo", content=b"con dos caidos")
            self.assertEqual(len(r.json()["replicas"]), 5)
            report = await c.settle()
            self.assertTrue(report["converged"], report)
            copies = sum([(await n.meta.counts())["records"] for n in c.nodes.values()])
            self.assertEqual(copies, 21 * 5)


if __name__ == "__main__":
    unittest.main()
