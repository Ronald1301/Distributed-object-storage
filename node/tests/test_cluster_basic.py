"""Operaciones del cliente en un clúster de 5 nodos (sin fallos).

Cualquier nodo coordina cualquier operación y todos ven lo mismo.
"""
from __future__ import annotations

import hashlib
import os
import unittest

from tests.harness import VirtualCluster


class BasicOperationsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.cluster = await VirtualCluster(5).__aenter__()

    async def asyncTearDown(self) -> None:
        await self.cluster.__aexit__(None, None, None)

    async def test_any_node_coordinates_and_every_node_reads(self) -> None:
        c = self.cluster
        for i, writer in enumerate(c.live):
            r = await c.client(writer).put(f"/buckets/demo/objects/k{i}", content=f"valor {i}".encode())
            self.assertEqual(r.status_code, 201, r.text)
            self.assertEqual(r.json()["coordinator"], writer)
            self.assertEqual(len(r.json()["replicas"]), 3)
        for i in range(len(c.live)):
            for reader in c.live:
                r = await c.client(reader).get(f"/buckets/demo/objects/k{i}")
                self.assertEqual(r.content, f"valor {i}".encode())

    async def test_replicas_follow_hrw_placement_on_distinct_nodes(self) -> None:
        c = self.cluster
        r = await c.client("n2").put("/buckets/demo/objects/foto.jpg", content=b"x" * 100)
        body = r.json()
        self.assertEqual(sorted(body["replicas"]), sorted(body["desired_placement"]))
        self.assertEqual(len(set(body["replicas"])), 3)
        self.assertEqual(await c.holders("demo", "foto.jpg"), sorted(body["desired_placement"]))

    async def test_large_object_is_chunked_and_streamed_back(self) -> None:
        c = self.cluster
        data = os.urandom(64 * 1024 * 7 + 123)  # 8 bloques de 64 KiB (el último parcial)
        r = await c.client("n1").put("/buckets/demo/objects/grande.bin", content=data)
        self.assertEqual(r.json()["chunks"], 8)
        self.assertEqual(r.json()["checksum_sha256"], hashlib.sha256(data).hexdigest())
        g = await c.client("n5").get("/buckets/demo/objects/grande.bin")
        self.assertEqual(g.content, data)
        self.assertEqual(g.headers["x-chunks"], "8")
        self.assertEqual(int(g.headers["content-length"]), len(data))
        h = await c.client("n3").head("/buckets/demo/objects/grande.bin")
        self.assertEqual(h.headers["etag"], f'"{hashlib.sha256(data).hexdigest()}"')

    async def test_empty_object(self) -> None:
        c = self.cluster
        r = await c.client("n1").put("/buckets/demo/objects/vacio", content=b"")
        self.assertEqual(r.status_code, 201)
        self.assertEqual((await c.client("n4").get("/buckets/demo/objects/vacio")).content, b"")

    async def test_overwrite_returns_latest_from_any_node_and_gc_old_blobs(self) -> None:
        c = self.cluster
        await c.client("n1").put("/buckets/demo/objects/doc", content=b"v1" * 50_000)
        r2 = await c.client("n4").put("/buckets/demo/objects/doc", content=b"version 2")
        self.assertEqual(r2.status_code, 200)  # sustituye: 200, no 201
        self.assertIsNotNone(r2.json()["replaced_version"])
        for node in c.live:
            self.assertEqual((await c.client(node).get("/buckets/demo/objects/doc")).content, b"version 2")
        await c.repair()  # DELETE_GRACE=0: los bloques de v1 se borran
        total_blobs = sum(len(n.blobs.inventory()) for n in c.nodes.values())
        self.assertEqual(total_blobs, 3)  # sólo queda el bloque de v2, en 3 nodos

    async def test_metadata_and_content_type_are_preserved(self) -> None:
        c = self.cluster
        await c.client("n1").put("/buckets/demo/objects/nota.txt", content=b"hola",
                                 headers={"Content-Type": "text/plain", "X-Meta-Autor": "ana"})
        r = await c.client("n2").get("/buckets/demo/objects/nota.txt")
        self.assertEqual(r.headers["content-type"].split(";")[0], "text/plain")
        self.assertEqual(r.headers["x-meta-autor"], "ana")

    async def test_conditional_get(self) -> None:
        c = self.cluster
        r = await c.client("n1").put("/objects/cache", content=b"abc")
        etag = r.json()["etag"]
        g = await c.client("n3").get("/objects/cache", headers={"If-None-Match": etag})
        self.assertEqual(g.status_code, 304)
        g = await c.client("n3").get("/objects/cache", headers={"If-None-Match": '"otro"'})
        self.assertEqual(g.status_code, 200)

    async def test_delete_is_idempotent_and_hides_object_everywhere(self) -> None:
        c = self.cluster
        await c.client("n1").put("/buckets/demo/objects/tmp", content=b"x")
        d = await c.client("n5").delete("/buckets/demo/objects/tmp")
        self.assertEqual((d.status_code, d.headers["x-deleted"]), (204, "true"))
        d = await c.client("n2").delete("/buckets/demo/objects/tmp")
        self.assertEqual((d.status_code, d.headers["x-deleted"]), (204, "false"))
        for node in c.live:
            self.assertEqual((await c.client(node).get("/buckets/demo/objects/tmp")).status_code, 404)
        listing = (await c.client("n3").get("/buckets/demo/objects")).json()
        self.assertEqual(listing["count"], 0)
        await c.repair()
        self.assertEqual(sum(len(n.blobs.inventory()) for n in c.nodes.values()), 0)

    async def test_recreate_after_delete(self) -> None:
        c = self.cluster
        await c.client("n1").put("/objects/x", content=b"1")
        await c.client("n2").delete("/objects/x")
        r = await c.client("n3").put("/objects/x", content=b"2")
        self.assertEqual(r.status_code, 201)
        self.assertEqual((await c.client("n4").get("/objects/x")).content, b"2")

    async def test_list_merges_all_nodes_with_pagination(self) -> None:
        c = self.cluster
        keys = [f"fotos/{i:03d}.jpg" for i in range(40)] + ["docs/a.pdf", "docs/b.pdf"]
        for i, key in enumerate(keys):
            await c.client(c.live[i % 5]).put(f"/buckets/arch/objects/{key}", content=key.encode())
        seen, after = [], None
        while True:
            params = {"prefix": "fotos/", "limit": 7}
            if after:
                params["after"] = after
            page = (await c.client("n2").get("/buckets/arch/objects", params=params)).json()
            seen += [o["key"] for o in page["objects"]]
            if not page["truncated"]:
                break
            after = page["next_after"]
        self.assertEqual(seen, sorted(k for k in keys if k.startswith("fotos/")))
        buckets = (await c.client("n4").get("/buckets")).json()["buckets"]
        self.assertEqual(buckets, [{"bucket": "arch", "objects": 42, "bytes": sum(len(k) for k in keys)}])

    async def test_invalid_names_are_rejected(self) -> None:
        c = self.cluster
        self.assertEqual((await c.client("n1").put("/buckets/A_B/objects/x", content=b"1")).status_code, 400)
        self.assertEqual((await c.client("n1").put("/buckets/ok-bucket/objects/%01", content=b"1")).status_code,
                         400)

    async def test_too_large_object_is_rejected_and_nothing_is_published(self) -> None:
        c = self.cluster
        for node in c.nodes.values():
            node.s = node.s.with_(max_object_bytes=100_000)
        r = await c.client("n1").put("/objects/enorme", content=b"x" * 200_000)
        self.assertEqual(r.status_code, 413)
        self.assertEqual((await c.client("n2").get("/objects/enorme")).status_code, 404)

    async def test_cluster_views(self) -> None:
        c = self.cluster
        await c.client("n1").put("/objects/a", content=b"a")
        status = (await c.client("n3").get("/cluster/status")).json()
        self.assertEqual([n["node_id"] for n in status["nodes"]], ["n1", "n2", "n3", "n4", "n5"])
        self.assertTrue(all(n["reachable"] for n in status["nodes"]))
        self.assertEqual(status["summary"]["healthy"], 1)
        check = (await c.client("n5").get("/cluster/check")).json()
        self.assertTrue(check["converged"])
        events = (await c.client("n2").get("/cluster/events")).json()["items"]
        self.assertTrue(any(e["type"] == "object.put" for e in events))
        feed = (await c.client("n2").get("/cluster/feed")).json()
        self.assertEqual(set(feed["cursors"]), {"n1", "n2", "n3", "n4", "n5"})
        await c.client("n1").get("/objects/a")
        import json
        feed2 = (await c.client("n2").get("/cluster/feed", params={"cursors": json.dumps(feed["cursors"])})).json()
        self.assertTrue(any(i["kind"] == "request" and i["op"] == "GET" for i in feed2["items"]))


if __name__ == "__main__":
    unittest.main()
