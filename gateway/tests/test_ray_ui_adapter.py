from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

# ray_proto is a repository-root package, while the documented gateway test
# command runs with gateway/ as unittest's top-level directory.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from gateway.app.ray_backend import RayBackend, connect_ray_backend
from gateway.app.ray_main import create_app
from ray_proto.metadata_actor import PreconditionFailed


class _Remote:
    def __init__(self, fn):
        self.fn = fn

    def remote(self, *args, **kwargs):
        return self.fn(*args, **kwargs)


class _Ray:
    @staticmethod
    def get(ref):
        return ref

    @staticmethod
    def shutdown():
        pass


class _Metadata:
    def __init__(self):
        self.rows = {
            "storage1": {"node_id": "storage1", "address": "storage1", "weight": 1.0, "membership": "ACTIVE"},
            "storage2": {"node_id": "storage2", "address": "storage2", "weight": 1.0, "membership": "ACTIVE"},
        }
        self.object = {
            "id": "01ARZ3NDEKTSV4RRFFQ69G5FAV", "bucket": "default", "key": "hello.txt",
            "status": "ACTIVE", "blob_id": "01ARZ3NDEKTSV4RRFFQ69G5FAW", "version": 1,
            "size": 5, "checksum": "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824",
            "content_type": "text/plain", "user_metadata": {}, "updated_at": 1_700_000_000.0,
        }
        self.active = [{"id": self.object["id"], "blob_id": self.object["blob_id"], "size": 5,
                        "replicas": [
                            {"node_id": "storage1", "blob_id": self.object["blob_id"], "status": "OK"},
                            {"node_id": "storage2", "blob_id": self.object["blob_id"], "status": "OK"},
                        ]}]
        self.list_nodes = _Remote(lambda: list(self.rows.values()))
        self.all_active_with_replicas = _Remote(lambda: self.active)
        self.list_buckets = _Remote(lambda: [{"bucket": "default", "objects": 1, "bytes": 5}])
        self.list_objects = _Remote(lambda bucket, prefix, after, limit: [
            {k: self.object[k] for k in ("id", "key", "size", "content_type", "checksum", "version", "updated_at")}
        ] if after is None else [])
        self.stats = _Remote(lambda: {"nodes": 2, "active_objects": 1})
        self.pending_deletions_detail = _Remote(lambda limit: [])
        self.find_active = _Remote(lambda bucket, key: self.object if (bucket, key) == ("default", "hello.txt") else None)
        self.find_active_with_replicas = _Remote(lambda bucket, key: (
            {**self.object, "replicas": self.active[0]["replicas"]}
            if (bucket, key) == ("default", "hello.txt") else None
        ))
        self.replicas_of = _Remote(lambda object_id: [
            {**row, "last_verified_at": 1_700_000_000.0} for row in self.active[0]["replicas"]
        ])


class _Driver:
    replication_factor = 2
    write_acks = 2

    def __init__(self):
        self.storage_nodes = {"storage1": object(), "storage2": object()}

    @staticmethod
    def _validate_name(bucket, key):
        if not bucket or not key:
            raise ValueError("invalid object name")

    def get(self, key, *, bucket="default"):
        if key != "hello.txt":
            from ray_proto.driver import ObjectNotFound
            raise ObjectNotFound(key)
        return b"hello"

    def put(self, key, data, **kwargs):
        if kwargs.get("if_match") == '"wrong"':
            raise PreconditionFailed("If-Match no coincide")
        obj = {
            "id": "01ARZ3NDEKTSV4RRFFQ69G5FAV", "bucket": kwargs["bucket"], "key": key,
            "version": 1, "size": len(data), "content_type": kwargs["content_type"],
            "checksum": "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824",
        }
        return {"object": obj, "created": True, "stored_on": ["storage1", "storage2"],
                "desired": ["storage1", "storage2"], "failures": {}}

    def delete(self, key, *, bucket="default"):
        return None

    def list(self, **kwargs):
        return []


class _Backend:
    def __init__(self):
        self.ray = _Ray()
        self.driver = _Driver()
        self.metadata = _Metadata()
        self.max_object_bytes = 1024
        self._events = []

    def call(self, method, *args, **kwargs):
        return getattr(self.metadata, method).remote(*args, **kwargs)

    def push(self, kind, **data):
        self._events.append({"kind": kind, **data})

    def feed(self, after=0):
        return {"boot": "test", "seq": len(self._events), "items": []}

    def events(self, limit=40):
        return []

    def map(self, limit=400):
        return {"backend": "ray", "nodes": [], "objects": [], "states": {"unknown": 0},
                "total_objects": 0, "pending_deletions": [], "replication_factor": 2, "write_acks": 2}

    def config(self):
        return {"settings": {"backend": "ray", "replication_factor": 2, "write_acks": 2,
                             "repair_delay_s": None, "reconcile_interval_s": None}}

    def locate(self, bucket, key):
        return {"backend": "ray", "object": {"id": "object"}, "placement": {"ranking": []}, "replicas": []}


class RayBackendProjectionTests(unittest.TestCase):
    def test_connection_requires_a_shared_ray_address(self):
        with (
            patch.dict("os.environ", {"RAY_ADDRESS": ""}),
            self.assertRaisesRegex(RuntimeError, "RAY_ADDRESS"),
        ):
            connect_ray_backend()

    def test_map_does_not_claim_live_health_or_repair(self):
        metadata = _Metadata()
        backend = RayBackend(_Ray(), metadata, _Driver())

        state = backend.map()

        self.assertEqual(state["backend"], "ray")
        self.assertTrue(all(node["health"] == "UNKNOWN" for node in state["nodes"]))
        self.assertEqual(state["states"]["unknown"], 1)
        self.assertIsNone(state["last_reconcile"])
        self.assertEqual(state["nodes"][0]["replicas"], 1)

    def test_locate_uses_application_hrw_and_unknown_health(self):
        backend = RayBackend(_Ray(), _Metadata(), _Driver())

        result = backend.locate("default", "hello.txt")

        self.assertEqual(result["backend"], "ray")
        self.assertEqual(len(result["placement"]["ranking"]), 2)
        self.assertTrue(all(row["health"] == "UNKNOWN" for row in result["placement"]["ranking"]))
        self.assertEqual(len(result["replicas"]), 2)


class RayUIHttpTests(unittest.TestCase):
    def setUp(self):
        self.backend = _Backend()
        self.client_context = TestClient(create_app(lambda: self.backend))
        self.client = self.client_context.__enter__()
        self.addCleanup(self.client_context.__exit__, None, None, None)

    def test_ui_and_ray_config_are_served(self):
        self.assertEqual(self.client.get("/ui").status_code, 200)
        self.assertEqual(self.client.get("/cluster/config").json()["settings"]["backend"], "ray")

    def test_put_get_head_delete_and_list_routes(self):
        put = self.client.put("/buckets/default/objects/hello.txt", content=b"hello")
        self.assertEqual(put.status_code, 201)
        self.assertEqual(put.json()["replicas"], ["storage1", "storage2"])
        self.assertEqual(self.client.get("/objects/hello.txt").content, b"hello")
        self.assertEqual(self.client.head("/objects/hello.txt").status_code, 200)
        self.assertEqual(self.client.get("/objects?prefix=hello").json()["count"], 0)
        self.assertEqual(self.client.delete("/objects/hello.txt").status_code, 204)

    def test_http_error_translation_and_conditional_get(self):
        missing = self.client.get("/objects/missing.txt")
        self.assertEqual(missing.status_code, 404)
        not_modified = self.client.get("/objects/hello.txt", headers={
            "If-None-Match": '"2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"'
        })
        self.assertEqual(not_modified.status_code, 304)
        precondition = self.client.put("/objects/hello.txt", content=b"hello", headers={"If-Match": '"wrong"'})
        self.assertEqual(precondition.status_code, 412)

    def test_map_and_feed_use_ray_response_shapes(self):
        self.assertEqual(self.client.get("/cluster/map").json()["backend"], "ray")
        self.assertEqual(self.client.get("/cluster/feed?after=-1").json()["boot"], "test")


if __name__ == "__main__":
    unittest.main()
