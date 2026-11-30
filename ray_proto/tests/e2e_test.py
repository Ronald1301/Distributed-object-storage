"""End-to-end tests for the Ray operation driver (issue #32).

These tests use multiple StorageNode actors on one local Ray cluster. They verify
logical replica behavior, not physical host separation; issue #46 covers placement.
"""

from __future__ import annotations

import hashlib
import os
import tempfile
import unittest
import uuid
from pathlib import Path

import ray

from gateway.app.placement import Candidate, preference_list
from ray_proto import storage_actor
from ray_proto.driver import ObjectNotFound, RayObjectDriver, WriteQuorumError
from ray_proto.metadata_actor import get_or_create_metadata_service
from ray_proto.storage_actor import _StorageNode


@ray.remote
class StorageHarness:
    """Exercise the R2 storage implementation with optional injected PUT failures."""

    def __init__(self, root: str, fail_put: bool = False, fail_put_once: bool = False):
        if os.name == "nt":
            storage_actor._blob_store._fsync_dir = lambda _path: None
        self.node = _StorageNode(root)
        self.fail_put = fail_put
        self.fail_put_once = fail_put_once
        self.put_ids: list[str] = []

    def put(
        self, blob_id: str, data: bytes, checksum: str, object_id: str | None = None
    ):
        self.put_ids.append(blob_id)
        if self.fail_put or self.fail_put_once:
            if self.fail_put_once:
                self.fail_put_once = False
            raise RuntimeError("injected PUT failure")
        return self.node.put(blob_id, data, checksum, object_id)

    def get(self, blob_id: str):
        return self.node.get(blob_id)

    def delete(self, blob_id: str):
        return self.node.delete(blob_id)

    def inventory(self):
        return self.node.inventory()

    def observed_put_ids(self):
        return list(self.put_ids)

    def corrupt(self, blob_id: str):
        self.node.store.path(blob_id).write_bytes(b"deliberately corrupt")


@unittest.skipIf(storage_actor.ray is None, "Ray is not installed")
class RayDriverEndToEndTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        if not ray.is_initialized():
            ray.init(num_cpus=4, include_dashboard=False, log_to_driver=False)
            cls.started_ray = True
        else:
            cls.started_ray = False

    @classmethod
    def tearDownClass(cls) -> None:
        if cls.started_ray:
            ray.shutdown()

    def setUp(self) -> None:
        self.root = Path(__file__).resolve().parents[2]
        self.temp_dir = tempfile.TemporaryDirectory(dir=self.root)
        self.namespace = f"driver-e2e-{uuid.uuid4().hex}"
        self.metadata = get_or_create_metadata_service(
            Path(self.temp_dir.name) / "metadata",
            name=f"metadata-{uuid.uuid4().hex}",
            namespace=self.namespace,
            detached=False,
            max_restarts=1,
            snapshot_every=0,
        )
        self.nodes = {
            "node-a": StorageHarness.remote(str(Path(self.temp_dir.name) / "node-a")),
            "node-b": StorageHarness.remote(str(Path(self.temp_dir.name) / "node-b")),
        }
        self.driver = RayObjectDriver(self.metadata, self.nodes, max_write_attempts=2)
        for node_id, actor in self.nodes.items():
            self.driver.register_storage_node(node_id, actor)

    def tearDown(self) -> None:
        try:
            ray.get(self.metadata.close.remote(), timeout=10)
        finally:
            ray.kill(self.metadata, no_restart=True)
            for actor in self.nodes.values():
                ray.kill(actor, no_restart=True)
            self.temp_dir.cleanup()

    def _preferred_node_for_key(self, key: str) -> str:
        reserved = ray.get(self.metadata.reserve.remote("default", key))
        candidates = [Candidate(node_id) for node_id in self.nodes]
        return preference_list(reserved["id"], candidates)[0]

    def test_put_retry_get_list_delete_and_physical_deletion(self) -> None:
        data = b"R6 bytes persisted on both actors"
        first = self.driver.put("folder/item.bin", data, request_id="same-put-id")
        retry = self.driver.put("folder/item.bin", data, request_id="same-put-id")

        self.assertEqual(first["object"]["version"], 1)
        self.assertEqual(retry["object"]["version"], 1)
        self.assertEqual(len(first["stored_on"]), 2)
        self.assertEqual(self.driver.get("folder/item.bin"), data)
        self.assertEqual(len(self.driver.list(prefix="folder/")), 1)

        updated_data = b"second version replaces the first"
        updated = self.driver.put(
            "folder/item.bin", updated_data, request_id="second-put-id"
        )
        self.assertEqual(updated["object"]["version"], 2)
        self.assertEqual(self.driver.get("folder/item.bin"), updated_data)
        for actor in self.nodes.values():
            self.assertEqual(len(ray.get(actor.inventory.remote())), 1)

        deleted = self.driver.delete("folder/item.bin")
        self.assertEqual(deleted["status"], "DELETED")
        self.assertEqual(self.driver.list(prefix="folder/"), [])
        with self.assertRaises(ObjectNotFound):
            self.driver.get("folder/item.bin")
        for actor in self.nodes.values():
            self.assertEqual(ray.get(actor.inventory.remote()), [])

    def test_get_marks_corrupt_replica_and_falls_back(self) -> None:
        data = b"one valid replica survives"
        written = self.driver.put("fallback", data, request_id="fallback-put")
        obj = ray.get(
            self.metadata.find_active_with_replicas.remote("default", "fallback")
        )
        preference = preference_list(
            obj["id"], [Candidate(node_id) for node_id in self.nodes]
        )
        preferred = next(
            row
            for node_id in preference
            for row in obj["replicas"]
            if row["node_id"] == node_id
        )
        # Corrupt the file contents but leave its sidecar unchanged. The driver
        # verifies against the committed checksum and reads the other copy.
        actor = self.nodes[preferred["node_id"]]
        ray.get(actor.corrupt.remote(preferred["blob_id"]))

        self.assertEqual(self.driver.get("fallback"), data)
        replicas = ray.get(self.metadata.replicas_of.remote(written["object"]["id"]))
        statuses = {row["node_id"]: row["status"] for row in replicas}
        self.assertEqual(statuses[preferred["node_id"]], "CORRUPT")

    def test_failed_replica_writes_do_not_publish_a_partial_object(self) -> None:
        failed_actor = StorageHarness.remote(
            str(Path(self.temp_dir.name) / "failing-node"), fail_put=True
        )
        self.addCleanup(lambda: ray.kill(failed_actor, no_restart=True))
        failed_node = self._preferred_node_for_key("not-visible")
        self.driver.storage_nodes[failed_node] = failed_actor
        self.driver.max_write_attempts = 1

        with self.assertRaises(WriteQuorumError):
            self.driver.put("not-visible", b"partial", request_id="failed-put")

        self.assertIsNone(
            ray.get(self.metadata.find_active.remote("default", "not-visible"))
        )
        self.assertEqual(self.driver.list(prefix="not-visible"), [])
        for actor in [*self.nodes.values(), failed_actor]:
            self.assertEqual(ray.get(actor.inventory.remote()), [])

    def test_storage_retry_uses_new_blob_but_keeps_one_visible_version(self) -> None:
        flaky = StorageHarness.remote(
            str(Path(self.temp_dir.name) / "flaky-node"), fail_put_once=True
        )
        self.addCleanup(lambda: ray.kill(flaky, no_restart=True))
        flaky_node = self._preferred_node_for_key("retry")
        self.driver.storage_nodes[flaky_node] = flaky
        result = self.driver.put(
            "retry", b"retry payload", request_id="stable-retry-id"
        )

        observed_ids = ray.get(flaky.observed_put_ids.remote())
        self.assertEqual(len(observed_ids), 2)
        self.assertNotEqual(observed_ids[0], observed_ids[1])
        self.assertEqual(result["object"]["version"], 1)
        self.assertEqual(len(self.driver.list(prefix="retry")), 1)
        self.assertEqual(self.driver.get("retry"), b"retry payload")
        self.assertEqual(
            hashlib.sha256(self.driver.get("retry")).hexdigest(),
            result["object"]["checksum"],
        )


if __name__ == "__main__":
    unittest.main()
