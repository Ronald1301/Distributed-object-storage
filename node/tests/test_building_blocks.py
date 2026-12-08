"""Piezas locales de un nodo: reloj HLC, ids, almacén de bloques, SQLite,
configuración y fallos simulados. Sin red."""
from __future__ import annotations

import asyncio
import os
import tempfile
import unittest
from pathlib import Path

from app.blob_store import BlobStore, ChecksumMismatch, InvalidBlobId
from app.config import Settings
from app.faults import Faults
from app.hlc import HLC, make_stamp, parse_stamp, stamp_ms
from app.ids import ULID_RE, etag_matches, new_ulid, object_id_for, sha256_hex
from app.meta_store import MetaStore, blob_ids


class HLCTest(unittest.TestCase):
    def test_monotonic_even_if_wall_clock_goes_back(self) -> None:
        wall = [1_000_000]
        clock = HLC("a", wall_ms=lambda: wall[0])
        s1 = clock.now()
        wall[0] = 500_000  # el reloj del sistema retrocede
        s2 = clock.now()
        s3 = clock.now()
        self.assertLess(s1, s2)
        self.assertLess(s2, s3)

    def test_observe_makes_next_stamp_greater_than_remote(self) -> None:
        slow = HLC("slow", wall_ms=lambda: 1_000)  # reloj atrasado
        remote = make_stamp(9_999_999, 7, "fast")
        slow.observe(remote)
        self.assertGreater(slow.now(), remote)  # sobrescribir lo visto siempre gana

    def test_total_order_and_parsing(self) -> None:
        a = make_stamp(5, 0, "n1")
        b = make_stamp(5, 0, "n2")
        self.assertLess(a, b)  # desempate determinista por id de nodo
        self.assertEqual(parse_stamp(make_stamp(42, 3, "n9")), (42, 3, "n9"))
        self.assertEqual(stamp_ms(make_stamp(42, 3, "n9")), 42)
        self.assertLess(make_stamp(9, 99999, "z"), make_stamp(10, 0, "a"))  # comparación como texto

    def test_node_id_cannot_contain_dot(self) -> None:
        with self.assertRaises(ValueError):
            HLC("a.b")


class IdsTest(unittest.TestCase):
    def test_object_id_is_stable_and_distinct(self) -> None:
        self.assertEqual(object_id_for("b", "k"), object_id_for("b", "k"))
        self.assertNotEqual(object_id_for("b", "k"), object_id_for("b", "k2"))
        self.assertNotEqual(object_id_for("ab", "c"), object_id_for("a", "bc"))
        self.assertRegex(object_id_for("b", "k"), ULID_RE)

    def test_ulids_unique_and_sortable(self) -> None:
        ids = [new_ulid() for _ in range(1000)]
        self.assertEqual(len(set(ids)), 1000)
        self.assertLess(new_ulid(1000), new_ulid(2000))

    def test_etag_matching(self) -> None:
        self.assertTrue(etag_matches('"abc"', "abc"))
        self.assertTrue(etag_matches('W/"abc", "x"', "abc"))
        self.assertTrue(etag_matches("*", "abc"))
        self.assertFalse(etag_matches('"x"', "abc"))


class BlobStoreTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = BlobStore(self.tmp.name)
        self.store.init()

    async def asyncTearDown(self) -> None:
        self.tmp.cleanup()

    async def test_write_read_and_sidecar(self) -> None:
        data = os.urandom(1000)
        blob = new_ulid()
        sha, size = await self.store.write_bytes(blob, data, sha256_hex(data), "OBJ")
        self.assertEqual((sha, size), (sha256_hex(data), 1000))
        self.assertEqual(self.store.read(blob), data)
        info = self.store.info(blob)
        self.assertEqual(info["recorded_sha256"], sha)
        self.assertEqual(info["object_id"], "OBJ")

    async def test_checksum_mismatch_leaves_no_file(self) -> None:
        blob = new_ulid()
        with self.assertRaises(ChecksumMismatch):
            await self.store.write_bytes(blob, b"datos", "0" * 64)
        self.assertFalse(self.store.has(blob))
        self.assertEqual(list(Path(self.tmp.name, "tmp").iterdir()), [])
        self.assertEqual(list(Path(self.tmp.name, "blobs").iterdir()), [])

    async def test_rejects_path_traversal(self) -> None:
        for bad in ("../etc/passwd", "a/b", "", "x" * 26):
            with self.assertRaises(InvalidBlobId):
                self.store.path(bad)

    async def test_init_cleans_tmp_leftovers(self) -> None:
        Path(self.tmp.name, "tmp", "resto").write_bytes(b"x")
        self.assertEqual(self.store.init(), 1)
        self.assertEqual(list(Path(self.tmp.name, "tmp").iterdir()), [])

    async def test_corrupt_changes_digest_not_sidecar(self) -> None:
        data = b"contenido importante"
        blob = new_ulid()
        await self.store.write_bytes(blob, data, sha256_hex(data))
        self.assertTrue(self.store.corrupt(blob))
        self.assertNotEqual(self.store.digest(blob)["sha256"], sha256_hex(data))
        self.assertEqual(self.store.info(blob)["recorded_sha256"], sha256_hex(data))


def record(object_id: str, version: str, blobs: list[str], deleted: bool = False, bucket: str = "b",
           key: str | None = None) -> dict:
    return {"object_id": object_id, "bucket": bucket, "key": key or object_id, "version": version,
            "version_id": new_ulid(), "deleted": deleted, "size": 1, "checksum": "x",
            "chunks": [] if deleted else [{"blob_id": b, "size": 1, "sha256": "x"} for b in blobs],
            "created_at": None, "updated_at": None}


class MetaStoreTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.meta = MetaStore(Path(self.tmp.name) / "m.sqlite3")
        await self.meta.init()

    async def asyncTearDown(self) -> None:
        await self.meta.close()
        self.tmp.cleanup()

    async def test_last_writer_wins_in_any_order(self) -> None:
        v1, v2 = make_stamp(1, 0, "a"), make_stamp(2, 0, "b")
        self.assertEqual(await self.meta.upsert(record("o", v2, ["B2"])), (True, v2))
        self.assertEqual(await self.meta.upsert(record("o", v1, ["B1"])), (False, v2))  # llega tarde: se ignora
        self.assertEqual(await self.meta.upsert(record("o", v2, ["B2"])), (False, v2))  # repetido: idempotente
        self.assertEqual((await self.meta.get("o"))["version"], v2)

    async def test_superseded_blobs_are_tracked(self) -> None:
        await self.meta.upsert(record("o", make_stamp(1, 0, "a"), ["B1", "B2"]))
        await self.meta.upsert(record("o", make_stamp(2, 0, "a"), ["B3"]))
        self.assertEqual(set(await self.meta.superseded()), {"B1", "B2"})
        await self.meta.upsert(record("o", make_stamp(3, 0, "a"), [], deleted=True))
        self.assertEqual(set(await self.meta.superseded()), {"B1", "B2", "B3"})
        self.assertEqual(await self.meta.referenced_blobs(), set())
        self.assertEqual(blob_ids(await self.meta.get("o")), [])

    async def test_list_records_by_prefix_and_after(self) -> None:
        for i, key in enumerate(["fotos/a", "fotos/b", "docs/c", "fotos/d"]):
            await self.meta.upsert(record(f"o{i}", make_stamp(1, i, "a"), [], key=key))
        keys = [r["key"] for r in await self.meta.list_records("b", "fotos/", None, 10)]
        self.assertEqual(keys, ["fotos/a", "fotos/b", "fotos/d"])
        keys = [r["key"] for r in await self.meta.list_records("b", "fotos/", "fotos/a", 1)]
        self.assertEqual(keys, ["fotos/b"])

    async def test_conditional_delete_and_tombstone_expiry(self) -> None:
        old, new = make_stamp(1, 0, "a"), make_stamp(2, 0, "a")
        await self.meta.upsert(record("o", new, ["B"]))
        self.assertFalse(await self.meta.delete_record_if("o", old))  # versión distinta: no se toca
        self.assertTrue(await self.meta.delete_record_if("o", new))
        await self.meta.upsert(record("t", make_stamp(100, 0, "a"), [], deleted=True))
        self.assertEqual(await self.meta.expired_tombstones(make_stamp(50, 0, "")), [])
        self.assertEqual([o for o, _ in await self.meta.expired_tombstones(make_stamp(200, 0, ""))], ["t"])

    async def test_members_persist(self) -> None:
        await self.meta.save_member({"node_id": "n1", "membership": "ACTIVE"})
        await self.meta.close()
        self.meta = MetaStore(Path(self.tmp.name) / "m.sqlite3")
        await self.meta.init()
        self.assertEqual([m["node_id"] for m in await self.meta.load_members()], ["n1"])

    async def test_concurrent_upserts_are_serialized(self) -> None:
        stamps = [make_stamp(10, i, "a") for i in range(50)]
        await asyncio.gather(*(self.meta.upsert(record("o", s, [f"B{i}"])) for i, s in enumerate(stamps)))
        self.assertEqual((await self.meta.get("o"))["version"], max(stamps))


class ConfigAndFaultsTest(unittest.TestCase):
    def test_quorum_validation(self) -> None:
        base = {"node_id": "n", "node_url": "http://n", "public_url": "http://n"}
        self.assertTrue(Settings(**base).strict_quorum)  # 2 + 2 > 3
        self.assertFalse(Settings(**base, read_quorum=1, write_quorum=1).strict_quorum)
        with self.assertRaises(ValueError):
            Settings(**base, write_quorum=4)
        with self.assertRaises(ValueError):
            Settings(**base, replication_factor=0)

    def test_faults(self) -> None:
        f = Faults()
        f.apply({"blocked": ["n2"], "loss": 2, "delay_ms": -5})
        self.assertTrue(f.blocks("n2"))
        self.assertFalse(f.blocks("n3"))
        self.assertEqual((f.loss, f.delay_ms), (1.0, 0))  # valores recortados a rangos válidos
        self.assertTrue(f.drop())
        f.heal()
        self.assertEqual(f.as_dict(), {"blocked": [], "loss": 0.0, "delay_ms": 0})


if __name__ == "__main__":
    unittest.main()
