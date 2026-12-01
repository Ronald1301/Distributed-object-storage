"""Adaptador HTTP entre la UI/API P16 y los actores persistentes de Ray.

Este módulo se conecta a un clúster Ray existente. No crea un clúster local ni
inicia actores: el MetadataService y StorageNodes deben estar preparados antes.
"""
from __future__ import annotations

import os
from collections import deque
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from ray_proto import metadata_actor
from ray_proto.driver import RayObjectDriver

from .errors import ApiError
from .placement import Candidate, preference_list, rank_nodes


def connect_ray_backend() -> RayBackend:
    """Conecta FastAPI al clúster y a los actores P16 ya nombrados."""
    try:
        import ray
    except ImportError as exc:
        raise RuntimeError(
            "Falta Ray. Instala requirements-ray-ui.txt en el entorno del gateway."
        ) from exc

    address = os.environ.get("RAY_ADDRESS", "").strip()
    if not address:
        raise RuntimeError(
            "Define RAY_ADDRESS para conectar con el clúster Ray compartido; "
            "el adaptador no inicia un clúster local."
        )
    namespace = os.environ.get("P16_RAY_NAMESPACE", metadata_actor.DEFAULT_NAMESPACE)
    ray.init(address=address, namespace=namespace, log_to_driver=False)
    try:
        try:
            metadata = metadata_actor.get_metadata_service(namespace=namespace)
        except ValueError as exc:
            raise RuntimeError(
                "No se encontró el actor MetadataService en el namespace "
                f"{namespace!r}; prepara primero los actores con ray_proto.init_ui_actors."
            ) from exc
        driver = RayObjectDriver.discover_named_nodes(
            metadata,
            replication_factor=int(os.environ.get("REPLICATION_FACTOR", "2")),
            write_acks=int(os.environ.get("WRITE_ACKS", os.environ.get("REPLICATION_FACTOR", "2"))),
        )
        rows = ray.get(metadata.list_nodes.remote())
        attached = [row for row in rows if row["membership"] == "ACTIVE"
                    and row["node_id"] in driver.storage_nodes]
        if len(attached) < driver.replication_factor:
            raise RuntimeError(
                f"Se requieren RF={driver.replication_factor} StorageNodes activos con actor "
                f"nombrado; sólo hay {len(attached)} adjuntos. Ejecuta ray_proto.init_ui_actors."
            )
        hosts = {
            ray.get(driver.storage_nodes[row["node_id"]].ray_node_id.remote())
            for row in attached
        }
        if len(hosts) < driver.replication_factor:
            raise RuntimeError(
                f"RF={driver.replication_factor} requiere actores en nodos Ray distintos; "
                f"sólo hay {len(hosts)} host(s) con actores activos."
            )
        return RayBackend(ray, metadata, driver)
    except Exception:
        ray.shutdown()
        raise


class RayBackend:
    """Operaciones y proyecciones HTTP respaldadas por los actores Ray."""

    def __init__(self, ray: Any, metadata: Any, driver: RayObjectDriver, *, max_object_bytes: int | None = None):
        self.ray = ray
        self.metadata = metadata
        self.driver = driver
        self.max_object_bytes = max_object_bytes or int(os.environ.get("MAX_OBJECT_SIZE_MB", "64")) * 1024 * 1024
        self.boot = uuid4().hex[:8]
        self._seq = 0
        self._feed: deque[dict] = deque(maxlen=2000)

    def call(self, method: str, *args: Any, **kwargs: Any) -> Any:
        return self.ray.get(getattr(self.metadata, method).remote(*args, **kwargs))

    def push(self, kind: str, **data: Any) -> dict:
        self._seq += 1
        item = {
            "seq": self._seq,
            "ts": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "kind": kind,
            **data,
        }
        self._feed.append(item)
        return item

    def feed(self, after: int = 0) -> dict:
        if after > self._seq:
            after = 0
        return {"boot": self.boot, "seq": self._seq,
                "items": [item for item in self._feed if item["seq"] > after][:300]}

    def events(self, limit: int = 40) -> list[dict]:
        events = []
        for item in reversed(self._feed):
            if item["kind"] != "request":
                continue
            events.append({
                "id": item["seq"], "ts": item["ts"], "type": "request",
                "node_id": None, "object_id": item.get("object_id"),
                "message": self._event_message(item), "data": item,
            })
            if len(events) >= max(1, min(limit, 500)):
                break
        return events

    @staticmethod
    def _event_message(item: dict) -> str:
        op = item.get("op", "request")
        target = f"{item.get('bucket', 'default')}/{item.get('key') or ''}".rstrip("/")
        status = item.get("status", "?")
        return f"{op} {target} → {status}" + (f": {item['error']}" if item.get("error") else "")

    def list_nodes(self) -> list[dict]:
        return self.call("list_nodes")

    def map(self, limit: int = 400) -> dict:
        limit = max(1, min(limit, 2000))
        nodes_raw = self.list_nodes()
        candidates = [Candidate(row["node_id"], float(row["weight"]))
                      for row in nodes_raw if row["membership"] == "ACTIVE"
                      and row["node_id"] in self.driver.storage_nodes]
        rf = self.driver.replication_factor
        node_views = {
            row["node_id"]: {
                **row, "health": "UNKNOWN", "down_since": None, "readable": None,
                "writable": None, "counts_for_durability": None,
                "replicas": 0, "desired_replicas": 0, "bytes": 0,
            }
            for row in nodes_raw
        }
        active = self.call("all_active_with_replicas")
        active_by_id = {row["id"]: row for row in active}
        objects: list[dict] = []
        total = 0
        for bucket_row in self.call("list_buckets"):
            after = None
            while len(objects) < limit:
                page = self.call("list_objects", bucket_row["bucket"], "", after,
                                 min(200, limit - len(objects)))
                if not page:
                    break
                total += len(page)
                for item in page:
                    active_row = active_by_id.get(item["id"], {})
                    current_blob = active_row.get("blob_id")
                    replica_data = active_row.get("replicas", [])
                    replicas = [
                        {"node_id": r["node_id"], "blob_id": r["blob_id"], "status": r["status"]}
                        for r in replica_data
                    ]
                    desired = preference_list(item["id"], candidates)[:rf]
                    for replica in replicas:
                        node = node_views.get(replica["node_id"])
                        if node and replica["status"] == "OK" and replica["blob_id"] == current_blob:
                            node["replicas"] += 1
                            node["bytes"] += item["size"] or 0
                    for node_id in desired:
                        if node_id in node_views:
                            node_views[node_id]["desired_replicas"] += 1
                    objects.append({
                        **item, "bucket": bucket_row["bucket"],
                        "blob_id": current_blob,
                        "user_metadata": {}, "replicas": replicas, "desired": desired,
                        # MetadataService no sondea ni verifica continuamente las réplicas.
                        "state": "unknown",
                    })
                after = page[-1]["key"]
                if len(page) < min(200, limit - len(objects) + len(page)):
                    break
            if len(objects) >= limit:
                break
        stats = self.call("stats")
        total = max(total, int(stats["active_objects"]))
        pending = self.call("pending_deletions_detail", 300)
        return {
            "backend": "ray", "state_freshness": "metadata-only; no health probes",
            "replication_factor": rf, "write_acks": self.driver.write_acks,
            "nodes": list(node_views.values()), "objects": objects,
            "states": {"ok": 0, "misplaced": 0, "degraded": 0,
                       "under_replicated": 0, "unavailable": 0, "unknown": len(objects)},
            "total_objects": total, "truncated": total > len(objects),
            "pending_deletions": pending, "last_reconcile": None,
        }

    def locate(self, bucket: str, key: str) -> dict:
        self.driver._validate_name(bucket, key)
        obj = self.call("find_active", bucket, key)
        if obj is None:
            raise ApiError(404, "Objeto no encontrado", bucket=bucket, key=key)
        nodes = [row for row in self.list_nodes() if row["membership"] == "ACTIVE"
                 and row["node_id"] in self.driver.storage_nodes]
        ranking = rank_nodes(obj["id"], [Candidate(row["node_id"], float(row["weight"])) for row in nodes])
        desired = [row.node_id for row in ranking[:self.driver.replication_factor]]
        replicas = self.call("replicas_of", obj["id"])
        replica_views = [{
            "node_id": r["node_id"], "blob_id": r["blob_id"], "status": r["status"],
            "current_version": r["blob_id"] == obj["blob_id"],
            "desired": r["node_id"] in desired, "node_health": "UNKNOWN",
            "last_verified_at": r["last_verified_at"],
        } for r in replicas]
        return {
            "backend": "ray", "object": {k: obj[k] for k in
                ("id", "bucket", "key", "status", "version", "blob_id", "size", "checksum", "content_type")},
            "placement": {
                "algorithm": "weighted rendezvous hashing (HRW) sobre el id del objeto",
                "replication_factor": self.driver.replication_factor, "desired": desired,
                "ranking": [{"node_id": row.node_id, "weight": row.weight,
                             "score": round(row.score, 6), "desired": i < self.driver.replication_factor,
                             "health": "UNKNOWN"} for i, row in enumerate(ranking)],
            },
            "replicas": replica_views,
            "state_freshness": "MetadataService no sondea disponibilidad actual de StorageNodes",
        }

    def config(self) -> dict:
        return {"settings": {
            "backend": "ray", "replication_factor": self.driver.replication_factor,
            "write_acks": self.driver.write_acks, "repair_delay_s": None,
            "reconcile_interval_s": None,
        }, "contract": {
            "placement": "HRW implementado por la aplicación",
            "integrity": "SHA-256 al escribir y leer; fallback entre réplicas",
            "repair": "no hay reconciliador automático en el adaptador HTTP Ray",
            "observability": "estado de membresía duradero; sin detector de salud ni feed persistente",
        }}
