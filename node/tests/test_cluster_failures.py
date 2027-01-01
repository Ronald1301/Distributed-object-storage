"""Caídas, reinicios, nodos congelados o lentos y corrupción, con 5+ nodos."""
from __future__ import annotations

import asyncio
import os
import time
import unittest
from typing import ClassVar

from app.membership import DOWN

from tests.harness import VirtualCluster


async def put(c: VirtualCluster, node: str, key: str, data: bytes, bucket: str = "demo") -> dict:
    r = await c.client(node).put(f"/buckets/{bucket}/objects/{key}", content=data)
    assert r.status_code in (200, 201), r.text
    return r.json()


class FailureTest(unittest.IsolatedAsyncioTestCase):
    size = 5
    overrides: ClassVar[dict] = {}

    async def asyncSetUp(self) -> None:
        self.cluster = await VirtualCluster(self.size, **self.overrides).__aenter__()

    async def asyncTearDown(self) -> None:
        await self.cluster.__aexit__(None, None, None)


class CrashTest(FailureTest):
    async def test_no_single_point_of_failure(self) -> None:
        """Se cae CADA nodo por turnos: el servicio sigue entero a través de los demás."""
        c = self.cluster
        for i in range(10):
            await put(c, c.live[i % 5], f"base{i}", f"dato {i}".encode())
        for victim in ["n1", "n2", "n3", "n4", "n5"]:
            await c.crash(victim)
            await c.detect()
            for node in c.live:
                cl = c.client(node)
                for i in range(10):
                    self.assertEqual((await cl.get(f"/buckets/demo/objects/base{i}")).content, f"dato {i}".encode())
                r = await cl.put(f"/buckets/demo/objects/sin-{victim}-{node}", content=b"ok")
                self.assertIn(r.status_code, (200, 201), r.text)
                self.assertEqual((await cl.get("/buckets/demo/objects", params={"limit": 1000})).status_code, 200)
            await c.restart(victim)
            report = await c.settle()
            self.assertTrue(report["converged"], report)

    async def test_two_simultaneous_crashes_out_of_five(self) -> None:
        c = self.cluster
        objects = {f"obj{i}": os.urandom(1000 + i * 9000) for i in range(30)}
        for i, (key, data) in enumerate(objects.items()):
            await put(c, c.live[i % 5], key, data)
        await c.crash("n2")
        await c.crash("n4")
        await c.detect()
        for key, data in objects.items():
            self.assertEqual((await c.client("n3").get(f"/buckets/demo/objects/{key}")).content, data)
        report = await c.settle()
        self.assertTrue(report["converged"], report)  # 3 copias otra vez, con sólo 3 nodos vivos
        self.assertEqual(report["summary"]["healthy"], 30)

    async def test_lost_write_quorum_publishes_nothing(self) -> None:
        c = self.cluster
        await put(c, "n1", "doc", b"version 1")
        for victim in ["n2", "n3", "n4", "n5"]:
            await c.crash(victim)
        await c.detect()
        r = await c.client("n1").put("/buckets/demo/objects/doc", content=b"version 2")
        self.assertEqual(r.status_code, 503, r.text)
        for victim in ["n2", "n3", "n4", "n5"]:
            await c.restart(victim)
        await c.settle()
        self.assertEqual((await c.client("n3").get("/buckets/demo/objects/doc")).content, b"version 1")
        await c.repair()  # los bloques de la escritura fallida no quedan referenciados en ningún sitio
        self.assertEqual((await c.client("n2").get("/cluster/check")).json()["summary"]["objects"], 1)

    async def test_restarted_node_catches_up_on_missed_overwrites_and_deletes(self) -> None:
        c = self.cluster
        await put(c, "n1", "a", b"a-viejo")
        await put(c, "n1", "b", b"b-viejo")
        holder = (await c.holders("demo", "a"))[0]
        await c.crash(holder)
        await c.detect()
        survivor = c.live[0]
        await put(c, survivor, "a", b"a-nuevo")
        await c.client(survivor).delete("/buckets/demo/objects/b")
        await c.restart(holder)  # vuelve con las versiones viejas en su disco
        report = await c.settle()
        self.assertTrue(report["converged"], report)
        node = c.nodes[holder]
        from app.ids import object_id_for
        rec_a = await node.meta.get(object_id_for("demo", "a"))
        if rec_a is not None:  # si le sigue tocando, tiene la versión nueva
            self.assertEqual((await c.client(holder).get("/buckets/demo/objects/a")).content, b"a-nuevo")
        self.assertEqual((await c.client(holder).get("/buckets/demo/objects/b")).status_code, 404)
        self.assertEqual((await c.client(holder).get("/buckets/demo/objects/a")).content, b"a-nuevo")


class SloppyQuorumTest(FailureTest):
    overrides: ClassVar[dict] = {"repair_delay_s": 3600.0}  # una caída "corta": no se re-replica todavía

    async def test_hinted_handoff_returns_data_to_its_owner(self) -> None:
        c = self.cluster
        info = (await c.client("n1").get("/cluster/locate", params={"bucket": "demo", "key": "k"})).json()
        owner = info["desired"][0]
        await c.crash(owner)
        await c.detect()
        coordinator = next(n for n in c.live)
        body = await put(c, coordinator, "k", b"escrito con un nodo caido")
        self.assertNotIn(owner, body["replicas"])
        substitute = sorted(set(body["replicas"]) - set(info["desired"]))
        self.assertEqual(len(substitute), 1)  # el siguiente del ranking guarda la copia "prestada"
        await c.repair()
        self.assertIn(substitute[0], await c.holders("demo", "k"))  # no la suelta: el dueño sigue caído
        await c.restart(owner)
        report = await c.settle()
        self.assertTrue(report["converged"], report)
        self.assertEqual(await c.holders("demo", "k"), sorted(info["desired"]))  # vuelve a su sitio

    async def test_unknown_key_with_all_owners_briefly_down_is_503_not_404(self) -> None:
        c = self.cluster
        info = (await c.client("n1").get("/cluster/locate", params={"bucket": "demo", "key": "nadie"})).json()
        alive = [n for n in c.live if n not in info["desired"]]
        for victim in info["desired"]:
            await c.crash(victim)
        await c.detect()
        r = await c.client(alive[0]).get("/buckets/demo/objects/nadie")
        self.assertEqual(r.status_code, 503)

    async def test_rereplication_waits_for_repair_delay(self) -> None:
        c = self.cluster
        body = await put(c, "n1", "k", b"x" * 1000)
        victim = body["replicas"][0]
        await c.crash(victim)
        for node in c.nodes.values():
            node.membership.force_down(victim, down_for_s=10)  # caído hace 10 s (< 3600)
        await c.repair()
        self.assertEqual(len(await c.holders("demo", "k")), 2)  # todavía espera (puede ser un reinicio)
        for node in c.nodes.values():
            node.membership.force_down(victim, down_for_s=4000)  # ya pasó REPAIR_DELAY
        await c.repair(2)  # 1.ª ronda: el nuevo responsable recibe los metadatos; 2.ª: copia los bloques
        self.assertEqual(len(await c.holders("demo", "k")), 3)

    async def test_read_repair_updates_stale_replica(self) -> None:
        c = self.cluster
        await put(c, "n1", "k", b"v1")
        stale = (await c.holders("demo", "k"))[0]
        await c.crash(stale)
        await c.detect()
        await put(c, c.live[0], "k", b"v2")
        await c.restart(stale)
        await c.detect()
        from app.ids import object_id_for
        oid = object_id_for("demo", "k")
        before = (await c.nodes[stale].meta.get(oid))["version"]
        r = await c.client(stale).get("/buckets/demo/objects/k")
        self.assertEqual(r.content, b"v2")
        await asyncio.sleep(0.2)  # el read-repair va en segundo plano
        self.assertGreater((await c.nodes[stale].meta.get(oid))["version"], before)


class SlowAndFrozenTest(FailureTest):
    # El nodo congelado debe dejar vencer el GET en menos de 10 s; otras
    # pruebas del clúster usan un timeout mayor para tolerar carga del event loop.
    overrides: ClassVar[dict] = {"peer_timeout_s": 2.0}

    async def test_frozen_node_times_out_but_writes_and_reads_succeed(self) -> None:
        c = self.cluster
        info = (await c.client("n1").get("/cluster/locate", params={"bucket": "demo", "key": "k"})).json()
        frozen = info["desired"][0]
        coordinator = next(n for n in c.live if n != frozen)
        c.freeze(frozen)  # como `docker pause`: no responde, pero nadie lo sabe aún
        started = time.monotonic()
        body = await put(c, coordinator, "k", b"dato")
        self.assertLess(time.monotonic() - started, 10)
        self.assertNotIn(frozen, body["replicas"])
        self.assertEqual((await c.client(coordinator).get("/buckets/demo/objects/k")).content, b"dato")
        self.assertNotEqual(c.nodes[coordinator].membership.state(frozen), "HEALTHY")  # detección pasiva
        c.unfreeze(frozen)
        report = await c.settle()
        self.assertTrue(report["converged"], report)

    async def test_slow_node_does_not_block_the_cluster(self) -> None:
        c = self.cluster
        r = await c.client("n1").post("/cluster/faults", json={"node": "n3", "delay_ms": 1500})
        self.assertEqual(r.json()["faults"]["delay_ms"], 1500)
        for i in range(5):
            await put(c, "n1", f"k{i}", b"x")
        for i in range(5):
            self.assertEqual((await c.client("n2").get(f"/buckets/demo/objects/k{i}")).content, b"x")
        await c.client("n1").post("/cluster/heal")
        report = await c.settle()
        self.assertTrue(report["converged"], report)


class IntegrityTest(FailureTest):
    async def test_corrupted_replica_is_never_served_and_is_repaired(self) -> None:
        c = self.cluster
        data = os.urandom(200_000)  # 4 bloques
        body = await put(c, "n1", "img", data)
        first = (await c.client("n1").get("/cluster/locate", params={"bucket": "demo", "key": "img"})).json()
        target = first["desired"][0]  # la copia que se leería primero
        r = await c.client("n2").post("/cluster/chaos/corrupt", json={"bucket": "demo", "key": "img",
                                                                      "node": target})
        self.assertTrue(r.json()["corrupted"])
        for node in c.live:
            g = await c.client(node).get("/buckets/demo/objects/img")
            self.assertEqual(g.status_code, 200)
            self.assertEqual(g.content, data)
        events = (await c.client("n1").get("/cluster/events")).json()["items"]
        self.assertTrue(any(e["type"] == "integrity.corrupt" for e in events))
        report = await c.settle()
        self.assertTrue(report["converged"], report)
        scrubs = (await c.client("n1").post("/cluster/scrub")).json()["reports"]
        self.assertEqual(sum(len(s["corrupt"]) for s in scrubs.values()), 0)
        self.assertEqual(await c.holders("demo", "img"), sorted(body["desired_placement"]))

    async def test_scrub_finds_silent_corruption(self) -> None:
        c = self.cluster
        body = await put(c, "n1", "doc", b"importante" * 1000)
        node = c.nodes[body["replicas"][0]]
        blob = node.blobs.inventory()[0]["blob_id"]
        node.blobs.corrupt(blob)
        report = await node.repairer.scrub_once("manual")
        self.assertEqual(report["corrupt"], [blob])
        self.assertFalse(node.blobs.has(blob))  # retirado: nunca se servirá
        await node.repairer.run_once("test")
        self.assertTrue(node.blobs.has(blob))  # repuesto desde otra copia
        self.assertEqual((await node.repairer.scrub_once("manual"))["corrupt"], [])

    async def test_orphan_blobs_are_collected_after_grace(self) -> None:
        c = self.cluster
        r = await c.client("n1").post("/cluster/chaos/orphan", json={"node": "n2"})
        blob = r.json()["blob_id"]
        await c.repair()
        self.assertTrue(c.nodes["n2"].blobs.has(blob))  # aún dentro de ORPHAN_GRACE
        c.nodes["n2"].s = c.nodes["n2"].s.with_(orphan_grace_s=0)
        await c.nodes["n2"].repairer.run_once("test")
        self.assertFalse(c.nodes["n2"].blobs.has(blob))

    async def test_tombstones_expire(self) -> None:
        c = self.cluster
        await put(c, "n1", "k", b"x")
        await c.client("n1").delete("/buckets/demo/objects/k")
        await c.repair()
        self.assertEqual(await self.tombstones(), 3)
        for node in c.nodes.values():
            node.s = node.s.with_(tombstone_ttl_s=0)
        await asyncio.sleep(0.01)
        await c.repair()
        self.assertEqual(await self.tombstones(), 0)

    async def tombstones(self) -> int:
        return sum([(await n.meta.counts())["tombstones"] for n in self.cluster.nodes.values()])


class DetectorTest(FailureTest):
    overrides: ClassVar[dict] = {"recover_after": 2}

    async def test_failure_detector_states(self) -> None:
        c = self.cluster
        await c.crash("n4")
        await c.heartbeats(1)
        self.assertEqual(c.nodes["n1"].membership.state("n4"), "SUSPECT")
        await c.heartbeats(1)
        self.assertEqual(c.nodes["n1"].membership.state("n4"), DOWN)
        await c.restart("n4")
        await c.heartbeats(1)
        self.assertEqual(c.nodes["n1"].membership.state("n4"), "RECOVERING")
        await c.heartbeats(1)
        self.assertEqual(c.nodes["n1"].membership.state("n4"), "HEALTHY")
        types = [e["type"] for e in c.nodes["n1"].feed.events(50)]
        for expected in ("node.suspect", "node.down", "node.recovering", "node.healthy"):
            self.assertIn(expected, types)


if __name__ == "__main__":
    unittest.main()
