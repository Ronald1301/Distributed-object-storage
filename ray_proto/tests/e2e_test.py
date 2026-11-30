"""End-to-end tests for the Ray operation driver (issue #32).

These tests use multiple StorageNode actors on one local Ray cluster. They verify
logical replica behavior, not physical host separation; issue #46 covers placement.
"""

from __future__ import annotations

import hashlib
import os
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path

import ray

from gateway.app.placement import Candidate, preference_list
from ray_proto import storage_actor
from ray_proto.driver import (
    NodePlacementError,
    ObjectNotFound,
    RayObjectDriver,
    WriteQuorumError,
)
from ray_proto.metadata_actor import _MetadataService, get_or_create_metadata_service
from ray_proto.storage_actor import _StorageNode


@ray.remote
class StorageHarness:
    """Exercise the R2 storage implementation with optional injected PUT failures."""

    def __init__(
        self,
        root: str,
        fail_put: bool = False,
        fail_put_once: bool = False,
        pause_after_put: str | None = None,
    ):
        if os.name == "nt":
            storage_actor._blob_store._fsync_dir = lambda _path: None
        self.node = _StorageNode(root)
        self.fail_put = fail_put
        self.fail_put_once = fail_put_once
        self.pause_after_put = pause_after_put
        self.pause_used = False
        self.put_ids: list[str] = []

    def put(
        self, blob_id: str, data: bytes, checksum: str, object_id: str | None = None
    ):
        self.put_ids.append(blob_id)
        if self.fail_put or self.fail_put_once:
            if self.fail_put_once:
                self.fail_put_once = False
            raise RuntimeError("injected PUT failure")
        result = self.node.put(blob_id, data, checksum, object_id)
        if self.pause_after_put and not self.pause_used:
            self.pause_used = True
            Path(self.pause_after_put).write_text("stored", encoding="utf-8")
            while True:
                time.sleep(0.05)
        return result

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

    def ray_node_id(self) -> str:
        return ray.get_runtime_context().get_node_id()


@ray.remote(max_restarts=1, max_task_retries=0)
class CommitThenPauseMetadata(_MetadataService):
    """Commit once, then lose its reply when the test kills this actor process."""

    def __init__(self, root: str, marker: str):
        super().__init__(root, snapshot_every=0)
        self.marker = Path(marker)

    def commit_version(self, **kwargs):
        result = super().commit_version(**kwargs)
        if not self.marker.exists():
            self.marker.write_text("commit durable; reply pending", encoding="utf-8")
            while True:
                time.sleep(0.05)
        return result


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
            "node-c": StorageHarness.remote(str(Path(self.temp_dir.name) / "node-c")),
        }
        # These tests run on one local Ray host. Production uses strict distinct-host
        # placement; a separate test verifies that strict mode rejects this topology.
        self.driver = RayObjectDriver(
            self.metadata,
            self.nodes,
            max_write_attempts=2,
            require_distinct_nodes=False,
        )
        for node_id, actor in self.nodes.items():
            self.driver.register_storage_node(node_id, actor)
        self.extra_metadata = []

    def tearDown(self) -> None:
        for metadata in self.extra_metadata:
            try:
                ray.get(metadata.close.remote(), timeout=10)
            except ray.exceptions.RayError:
                pass
            ray.kill(metadata, no_restart=True)
        try:
            ray.get(self.metadata.close.remote(), timeout=10)
        finally:
            ray.kill(self.metadata, no_restart=True)
            for actor in self.nodes.values():
                ray.kill(actor, no_restart=True)
            self.temp_dir.cleanup()

    def _preferred_node_for_key(self, key: str) -> str:
        reserved = ray.get(self.metadata.reserve.remote("default", key))
        candidates = [Candidate(node_id) for node_id in self.driver.storage_nodes]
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
        inventories = [
            len(ray.get(actor.inventory.remote())) for actor in self.nodes.values()
        ]
        self.assertEqual(sorted(inventories), [0, 1, 1])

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

    def test_strict_placement_rejects_two_actors_on_one_ray_node(self) -> None:
        strict = RayObjectDriver(self.metadata, self.nodes, require_distinct_nodes=True)
        with self.assertRaises(NodePlacementError):
            strict.put("same-host", b"must not publish", request_id="same-host")
        self.assertIsNone(
            ray.get(self.metadata.find_active.remote("default", "same-host"))
        )

    def test_actor_error_after_put_effect_retries_same_request_id(self) -> None:
        key = "ambiguous-retry"
        node_id = self._preferred_node_for_key(key)
        store_root = Path(self.temp_dir.name) / "crash-after-put"
        reached = Path(self.temp_dir.name) / "put-effect-reached"
        crashing_actor = StorageHarness.remote(
            str(store_root), pause_after_put=str(reached)
        )
        self.driver.storage_nodes[node_id] = crashing_actor
        result_box: dict[str, object] = {}
        error_box: list[BaseException] = []

        def run_put() -> None:
            try:
                result_box["result"] = self.driver.put(
                    key,
                    b"committed after ambiguous write",
                    request_id="stable-ambiguous-id",
                )
            except Exception as exc:  # noqa: BLE001 - surface worker-thread test failure.
                error_box.append(exc)

        thread = threading.Thread(target=run_put, daemon=True)
        thread.start()
        deadline = time.monotonic() + 30
        while not reached.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertTrue(
            reached.exists(), "PUT actor never reached its persisted effect"
        )
        ray.kill(crashing_actor, no_restart=True)
        thread.join(timeout=60)
        self.assertFalse(thread.is_alive(), "driver did not finish its retry")
        self.assertEqual(error_box, [])

        result = result_box["result"]
        self.assertEqual(result["request_id"], "stable-ambiguous-id")
        self.assertEqual(len(result["attempts"]), 2)
        self.assertEqual(
            {attempt["request_id"] for attempt in result["attempts"]},
            {"stable-ambiguous-id"},
        )
        self.assertIn("ambiguous", result["attempts"][0]["failures"][node_id])
        self.assertEqual(result["object"]["version"], 1)
        self.assertEqual(len(self.driver.list(prefix=key)), 1)
        self.assertEqual(self.driver.get(key), b"committed after ambiguous write")

        # The failed process left a durable but unreferenced blob. Reattach a
        # replacement process to the same disk and run the driver's orphan cleanup.
        replacement = StorageHarness.remote(str(store_root))
        self.driver.storage_nodes[node_id] = replacement
        self.addCleanup(lambda: ray.kill(replacement, no_restart=True))
        cleanup = self.driver.collect_orphans()
        self.assertEqual(cleanup["pending"], 0)
        self.assertEqual(ray.get(replacement.inventory.remote()), [])

    def test_metadata_actor_error_after_commit_replays_same_request_id(self) -> None:
        marker = Path(self.temp_dir.name) / "metadata-commit-reached"
        metadata = CommitThenPauseMetadata.remote(
            str(Path(self.temp_dir.name) / "metadata-ambiguous"), str(marker)
        )
        self.extra_metadata.append(metadata)
        driver = RayObjectDriver(
            metadata,
            self.nodes,
            max_write_attempts=2,
            require_distinct_nodes=False,
        )
        for node_id, actor in self.nodes.items():
            driver.register_storage_node(node_id, actor)
        result_box: dict[str, object] = {}
        error_box: list[Exception] = []

        def run_put() -> None:
            try:
                result_box["result"] = driver.put(
                    "metadata-ambiguous",
                    b"metadata committed before the reply was lost",
                    request_id="stable-metadata-request",
                )
            except Exception as exc:  # noqa: BLE001 - surface worker-thread test failure.
                error_box.append(exc)

        thread = threading.Thread(target=run_put, daemon=True)
        thread.start()
        deadline = time.monotonic() + 30
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertTrue(marker.exists(), "MetadataService did not commit the version")
        ray.kill(metadata, no_restart=False)
        thread.join(timeout=60)
        self.assertFalse(thread.is_alive(), "driver did not replay the metadata commit")
        self.assertEqual(error_box, [])

        result = result_box["result"]
        self.assertEqual(result["request_id"], "stable-metadata-request")
        active = ray.get(metadata.find_active.remote("default", "metadata-ambiguous"))
        self.assertEqual(active["version"], 1)
        self.assertEqual(len(driver.list(prefix="metadata-ambiguous")), 1)
        self.assertEqual(
            driver.get("metadata-ambiguous"),
            b"metadata committed before the reply was lost",
        )

    def test_storage_retry_uses_new_blob_but_keeps_one_visible_version(self) -> None:
        # Keep two registered candidates so the same flaky actor is retried.
        self.driver.storage_nodes.pop("node-c")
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
