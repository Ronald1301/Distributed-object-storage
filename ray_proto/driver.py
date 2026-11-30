"""Application driver for Ray-backed object operations (issue #32).

The driver keeps the existing StorageNode and MetadataService actor contracts.
Storage actor placement is logical in this first pass; pinning actors to distinct
physical Ray nodes is tracked separately in issue #46.
"""

from __future__ import annotations

import hashlib
import re
import uuid
from collections import Counter
from collections.abc import Mapping
from typing import Any

import ray

from gateway.app.placement import Candidate, preference_list
from ray_proto import metadata_actor, storage_actor
from ray_proto.storage_actor import ChecksumMismatch, InvalidBlobId, SidecarMissingError

DEFAULT_BUCKET = "default"
DEFAULT_RF = 2
DEFAULT_WRITE_ACKS = 2
DEFAULT_MAX_WRITE_ATTEMPTS = 3
_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")


class DriverError(RuntimeError):
    """Base class for errors returned by the Ray operations driver."""


class InsufficientNodes(DriverError):
    """Fewer than the configured number of writable storage members are active."""


class WriteQuorumError(DriverError):
    """The driver could not store the requested number of replicas."""

    def __init__(self, request_id: str, required: int, failures: dict[str, str]):
        self.request_id = request_id
        self.required = required
        self.failures = failures
        super().__init__(
            f"PUT {request_id} did not reach W={required}; failures={failures}"
        )


class ObjectNotFound(DriverError):
    """No active metadata record exists for the bucket and key."""


class DataUnavailable(DriverError):
    """An active object exists but no readable replica passed checksum validation."""

    def __init__(self, bucket: str, key: str, attempts: dict[str, str]):
        self.bucket = bucket
        self.key = key
        self.attempts = attempts
        super().__init__(f"no valid replica for {bucket}/{key}; attempts={attempts}")


class RayObjectDriver:
    """Coordinates PUT/GET/DELETE/LIST using R2 and R3 actors.

    ``storage_nodes`` maps stable application node IDs to already-created Ray
    ``StorageNode`` handles. Call :meth:`register_storage_node` for each actor
    before using it. The metadata actor remains the authority for membership.

    PUT starts all replicas for an attempt before awaiting any result, validates
    each returned ObjectRef with ``ray.get``, and commits only after W successful
    writes. A new blob ID is used for every storage attempt; request IDs stay
    stable across caller retries. Unreferenced blobs from failed/replayed attempts
    are deleted best-effort.
    """

    def __init__(
        self,
        metadata: Any,
        storage_nodes: Mapping[str, Any] | None = None,
        *,
        replication_factor: int = DEFAULT_RF,
        write_acks: int = DEFAULT_WRITE_ACKS,
        max_write_attempts: int = DEFAULT_MAX_WRITE_ATTEMPTS,
    ) -> None:
        if ray is None:
            raise RuntimeError("Ray is required to use RayObjectDriver")
        if replication_factor < 1:
            raise ValueError("replication_factor must be at least 1")
        if write_acks < 1 or write_acks > replication_factor:
            raise ValueError("write_acks must be in the range 1..replication_factor")
        if max_write_attempts < 1:
            raise ValueError("max_write_attempts must be at least 1")
        self.metadata = metadata
        self.storage_nodes = dict(storage_nodes or {})
        self.replication_factor = replication_factor
        self.write_acks = write_acks
        self.max_write_attempts = max_write_attempts
        self._orphan_candidates: set[tuple[str, str]] = set()

    @classmethod
    def discover_named_nodes(
        cls,
        metadata: Any | None = None,
        *,
        replication_factor: int = DEFAULT_RF,
        write_acks: int = DEFAULT_WRITE_ACKS,
        max_write_attempts: int = DEFAULT_MAX_WRITE_ATTEMPTS,
    ) -> RayObjectDriver:
        """Attach to active named StorageNodes registered in MetadataService.

        ``address`` in the metadata row is treated as the StorageNode actor name;
        all discovered actors use R2's ``p16-storage-v1`` namespace.
        """
        if metadata is None:
            metadata = metadata_actor.get_metadata_service()
        rows = ray.get(metadata.list_nodes.remote())
        handles = {}
        for row in rows:
            if row["membership"] != "ACTIVE" or not row.get("address"):
                continue
            try:
                handles[row["node_id"]] = storage_actor.get_named_storage_node(
                    row["address"]
                )
            except ValueError:
                continue
        return cls(
            metadata,
            handles,
            replication_factor=replication_factor,
            write_acks=write_acks,
            max_write_attempts=max_write_attempts,
        )

    def register_storage_node(
        self,
        node_id: str,
        actor: Any,
        *,
        weight: float = 1.0,
        address: str | None = None,
    ) -> dict:
        """Register a storage actor under a stable node ID and weight."""
        if not node_id.strip():
            raise ValueError("node_id cannot be empty")
        self.storage_nodes[node_id] = actor
        return self._metadata_call(
            "upsert_node",
            node_id,
            address if address is not None else node_id,
            weight,
            "ACTIVE",
        )

    def put(
        self,
        key: str,
        data: bytes,
        *,
        bucket: str = DEFAULT_BUCKET,
        content_type: str = "application/octet-stream",
        user_metadata: dict[str, str] | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        request_id: str | None = None,
    ) -> dict:
        """Persist and publish a new version after W replica writes succeed."""
        self._validate_name(bucket, key)
        if not isinstance(data, bytes):
            raise TypeError("data must be bytes")
        if not content_type:
            raise ValueError("content_type cannot be empty")

        stable_request_id = request_id or uuid.uuid4().hex
        checksum = hashlib.sha256(data).hexdigest()
        reserved = self._metadata_call("reserve", bucket, key)
        object_id = reserved["id"]
        candidates = self._placement_candidates()
        preference = preference_list(object_id, candidates)
        if len(preference) < self.write_acks:
            raise InsufficientNodes(
                f"PUT requires W={self.write_acks}; only {len(preference)} active nodes"
            )
        if len(preference) < self.replication_factor:
            raise InsufficientNodes(
                f"PUT requires RF={self.replication_factor}; only {len(preference)} active nodes"
            )

        rank = {node_id: index for index, node_id in enumerate(preference)}
        failure_counts: Counter[str] = Counter()
        failures: dict[str, str] = {}
        for _attempt in range(1, self.max_write_attempts + 1):
            targets = sorted(
                preference, key=lambda node_id: (failure_counts[node_id], rank[node_id])
            )[: self.replication_factor]
            blob_id = metadata_actor.new_ulid()
            refs = {
                node_id: self.storage_nodes[node_id].put.remote(
                    blob_id, data, checksum, object_id
                )
                for node_id in targets
            }
            successes = []
            for node_id, ref in refs.items():
                try:
                    ray.get(ref)
                    successes.append(node_id)
                    failures.pop(node_id, None)
                except ray.exceptions.RayError as exc:
                    failure_counts[node_id] += 1
                    failures[node_id] = f"{type(exc).__name__}: {exc}"
            if len(successes) < self.write_acks:
                self._discard_unreferenced(blob_id, targets)
                continue

            committed = False
            try:
                obj, created = self._metadata_call(
                    "commit_version",
                    object_id=object_id,
                    blob_id=blob_id,
                    size=len(data),
                    checksum=checksum,
                    content_type=content_type,
                    user_metadata=dict(user_metadata or {}),
                    node_ids=successes,
                    if_match=if_match,
                    if_none_match=if_none_match,
                    request_id=stable_request_id,
                )
                committed = True
            finally:
                if not committed:
                    # The commit may have taken effect before its reply was lost.
                    # Check MetadataService before deleting any attempted blob.
                    self._discard_unreferenced(blob_id, targets)

            current_replicas = self._metadata_call("replicas_of", object_id)
            stored_on = sorted(
                row["node_id"]
                for row in current_replicas
                if row["blob_id"] == obj["blob_id"] and row["status"] == "OK"
            )
            if obj["blob_id"] == blob_id and not created and obj["version"] > 1:
                self.collect_deletions(
                    min_age_s=0,
                    label=f"{bucket}/{key} v{obj['version'] - 1}",
                )
            if obj["blob_id"] != blob_id:
                self._discard_unreferenced(blob_id, targets)
            return {
                "object": obj,
                "created": created,
                "stored_on": stored_on,
                "desired": preference[: self.replication_factor],
                "failures": dict(failures),
                "request_id": stable_request_id,
            }

        raise WriteQuorumError(stable_request_id, self.write_acks, failures)

    def get(self, key: str, *, bucket: str = DEFAULT_BUCKET) -> bytes:
        """Read a valid replica, marking missing/corrupt copies and falling back."""
        self._validate_name(bucket, key)
        for _version_attempt in range(2):
            obj = self._metadata_call("find_active_with_replicas", bucket, key)
            if obj is None:
                raise ObjectNotFound(f"{bucket}/{key}")

            replica_rows = [
                row
                for row in obj["replicas"]
                if row["status"] == "OK" and row["blob_id"] == obj["blob_id"]
            ]
            candidates = self._placement_candidates(require_all=False)
            preference = preference_list(obj["id"], candidates)
            rank = {node_id: index for index, node_id in enumerate(preference)}
            replica_rows.sort(key=lambda row: rank.get(row["node_id"], len(rank)))
            attempts: dict[str, str] = {}

            for replica in replica_rows:
                node_id = replica["node_id"]
                actor = self.storage_nodes.get(node_id)
                if actor is None:
                    attempts[node_id] = "actor-unavailable"
                    continue
                try:
                    data = ray.get(actor.get.remote(replica["blob_id"]))
                except (ChecksumMismatch, SidecarMissingError, InvalidBlobId) as exc:
                    attempts[node_id] = f"corrupt:{type(exc).__name__}"
                    self._set_replica_status(obj, replica, node_id, "CORRUPT")
                    continue
                except ray.exceptions.RayError as exc:
                    attempts[node_id] = f"error:{type(exc).__name__}"
                    if self._is_integrity_failure(exc):
                        attempts[node_id] = f"corrupt:{type(exc).__name__}"
                        self._set_replica_status(obj, replica, node_id, "CORRUPT")
                    continue

                if data is None:
                    attempts[node_id] = "missing"
                    self._set_replica_status(obj, replica, node_id, "MISSING")
                    continue
                if (
                    not isinstance(data, bytes)
                    or hashlib.sha256(data).hexdigest() != obj["checksum"]
                ):
                    attempts[node_id] = "corrupt"
                    self._set_replica_status(obj, replica, node_id, "CORRUPT")
                    continue
                return data

            current = self._metadata_call("find_active", bucket, key)
            if current is not None and current["blob_id"] != obj["blob_id"]:
                continue
            if current is None:
                raise ObjectNotFound(f"{bucket}/{key}")
            raise DataUnavailable(bucket, key, attempts)
        raise DataUnavailable(bucket, key, {"version": "changed-during-read"})

    def delete(self, key: str, *, bucket: str = DEFAULT_BUCKET) -> dict | None:
        """Delete an object and immediately process its physical deletion queue.

        MetadataService removes the name from reads atomically and queues the old
        blobs. A failed StorageNode delete remains in the durable queue for a later
        call to :meth:`collect_deletions`.
        """
        self._validate_name(bucket, key)
        deleted = self._metadata_call("mark_deleted", bucket, key)
        if deleted is not None:
            self.collect_deletions(min_age_s=0, label=f"{bucket}/{key}")
        return deleted

    def list(
        self,
        *,
        bucket: str = DEFAULT_BUCKET,
        prefix: str = "",
        after: str | None = None,
        limit: int = 1000,
    ) -> list[dict]:
        """List active objects in key order, optionally by prefix and cursor."""
        self._validate_name(bucket, "list-key")
        if len(prefix.encode("utf-8")) > 1024 or any(ord(char) < 32 for char in prefix):
            raise ValueError(
                "prefix must be at most 1024 UTF-8 bytes and contain no control characters"
            )
        if limit < 1:
            raise ValueError("limit must be at least 1")
        return self._metadata_call("list_objects", bucket, prefix, after, limit)

    def collect_deletions(
        self,
        *,
        min_age_s: float = 0,
        label: str | None = None,
        limit: int = 1000,
    ) -> dict[str, int]:
        """Process aged deletion-queue entries; callers choose the grace period."""
        if min_age_s < 0 or limit < 1:
            raise ValueError("min_age_s must be nonnegative and limit must be positive")
        details = self._metadata_call("pending_deletions_detail", limit)
        selected_keys = {
            (row["blob_id"], row["node_id"])
            for row in details
            if label is None or row["label"] == label
        }
        aged = self._metadata_call("pending_deletions", min_age_s, limit)
        completed = 0
        failed = 0
        for deletion in aged:
            key = (deletion["blob_id"], deletion["node_id"])
            if key not in selected_keys:
                continue
            node_id = deletion["node_id"]
            actor = self.storage_nodes.get(node_id)
            if actor is None:
                self._metadata_call(
                    "fail_deletion", *key, "StorageNode actor is not attached to driver"
                )
                failed += 1
                continue
            try:
                referenced = self._metadata_call("is_referenced", *key)
                if not referenced:
                    ray.get(actor.delete.remote(deletion["blob_id"]))
                self._metadata_call("complete_deletion", *key)
                completed += 1
            except ray.exceptions.RayError as exc:
                self._metadata_call("fail_deletion", *key, str(exc))
                failed += 1
        return {"completed": completed, "failed": failed}

    def collect_orphans(self) -> dict[str, int]:
        """Retry best-effort cleanup of orphan blobs remembered by this driver."""
        candidates = sorted(self._orphan_candidates)
        before = len(candidates)
        for blob_id, node_id in candidates:
            self._discard_unreferenced(blob_id, [node_id])
        remaining = len(self._orphan_candidates)
        return {"cleaned": before - remaining, "pending": remaining}

    def _placement_candidates(self, *, require_all: bool = True) -> list[Candidate]:
        rows = self._metadata_call("list_nodes")
        candidates = [
            Candidate(row["node_id"], float(row["weight"]))
            for row in rows
            if row["membership"] == "ACTIVE" and row["node_id"] in self.storage_nodes
        ]
        if require_all and len(candidates) < self.replication_factor:
            raise InsufficientNodes(
                f"RF={self.replication_factor} requires active actors; found {len(candidates)}"
            )
        return candidates

    def _metadata_call(self, method: str, *args: Any, **kwargs: Any) -> Any:
        remote_method = getattr(self.metadata, method)
        return ray.get(remote_method.remote(*args, **kwargs))

    def _set_replica_status(
        self, obj: dict, replica: dict, node_id: str, status: str
    ) -> None:
        self._metadata_call(
            "set_replica_status",
            obj["id"],
            node_id,
            replica["blob_id"],
            status,
        )

    @staticmethod
    def _is_integrity_failure(error: BaseException) -> bool:
        known_types = (ChecksumMismatch, SidecarMissingError, InvalidBlobId)
        if isinstance(error, known_types):
            return True
        as_cause = getattr(error, "as_instanceof_cause", None)
        if callable(as_cause):
            try:
                if isinstance(as_cause(), known_types):
                    return True
            except (AttributeError, TypeError):
                pass
        # BlobStore is loaded by path in R2, so Ray on Windows can wrap its
        # custom exception as UnserializableException. Preserve fallback behavior
        # by recognizing the explicit integrity-error names in Ray's message.
        message = str(error).lower()
        return any(
            marker in message
            for marker in (
                "checksummismatch",
                "sidecarmissingerror",
                "invalidblobid",
                "checksum esperado",
                "falta un checksum válido",
            )
        )

    def _discard_unreferenced(self, blob_id: str, node_ids: list[str]) -> None:
        """Best-effort deletion guarded by the metadata reference check."""
        for node_id in node_ids:
            actor = self.storage_nodes.get(node_id)
            if actor is None:
                self._orphan_candidates.add((blob_id, node_id))
                continue
            try:
                if self._metadata_call("is_referenced", blob_id, node_id):
                    self._orphan_candidates.discard((blob_id, node_id))
                    continue
                ray.get(actor.delete.remote(blob_id))
                self._orphan_candidates.discard((blob_id, node_id))
            except ray.exceptions.RayError:
                # Metadata unavailable means reference state is unknown: keep the blob.
                self._orphan_candidates.add((blob_id, node_id))
                continue

    @staticmethod
    def _validate_name(bucket: str, key: str) -> None:
        if not isinstance(bucket, str) or not _BUCKET_RE.fullmatch(bucket):
            raise ValueError(
                "bucket must have 3-63 lowercase letters, digits, dots or hyphens"
            )
        if (
            not isinstance(key, str)
            or not key
            or len(key.encode("utf-8")) > 1024
            or any(ord(char) < 32 for char in key)
        ):
            raise ValueError(
                "key must be 1-1024 UTF-8 bytes and contain no control characters"
            )
