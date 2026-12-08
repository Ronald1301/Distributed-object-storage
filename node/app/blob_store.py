"""Almacenamiento local de bloques (blobs) inmutables en el disco del nodo.

Estructura en el volumen del nodo:

    <data>/blobs/<blob_id>            bytes del bloque
    <data>/blobs/<blob_id>.meta.json  sidecar: checksum, tamaño, object_id, fecha
    <data>/tmp/                       escrituras en curso

Escritura crash-safe: se escribe en tmp/, se verifica el SHA-256, se hace
fsync y se publica con rename atómico (+ fsync del directorio donde el
sistema lo permite). Un fallo a mitad nunca deja un bloque parcial visible:
sólo restos en tmp/, que se limpian al arrancar.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import time
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import datetime, timezone
from pathlib import Path

BLOB_ID_RE = re.compile(r"^[0-9A-HJKMNP-TV-Z]{26}$")  # ULID (evita path traversal)
READ_PIECE = 1024 * 1024


class InvalidBlobId(ValueError):
    pass


class ChecksumMismatch(Exception):
    def __init__(self, expected: str, actual: str):
        super().__init__(f"checksum esperado {expected}, recibido {actual}")
        self.expected = expected
        self.actual = actual


def _fsync_dir(path: Path) -> None:
    if os.name == "nt":  # Windows no permite abrir directorios con os.open
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


async def _single(data: bytes) -> AsyncIterator[bytes]:
    yield data


class BlobStore:
    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.blobs = self.root / "blobs"
        self.tmp = self.root / "tmp"

    def init(self) -> int:
        self.blobs.mkdir(parents=True, exist_ok=True)
        self.tmp.mkdir(parents=True, exist_ok=True)
        leftovers = 0
        for entry in self.tmp.iterdir():  # restos de escrituras interrumpidas por un crash
            entry.unlink(missing_ok=True)
            leftovers += 1
        return leftovers

    def path(self, blob_id: str) -> Path:
        if not BLOB_ID_RE.match(blob_id):
            raise InvalidBlobId(blob_id)
        return self.blobs / blob_id

    def _meta_path(self, blob_id: str) -> Path:
        return self.blobs / f"{blob_id}.meta.json"

    # ------------------------------------------------------------- escritura
    async def write(
        self, blob_id: str, chunks: AsyncIterator[bytes], expected_sha256: str, object_id: str | None = None
    ) -> tuple[str, int]:
        final = self.path(blob_id)
        tmp = self.tmp / f"{blob_id}.{uuid.uuid4().hex}"
        meta_tmp = tmp.parent / f"{tmp.name}.meta"
        digest = hashlib.sha256()
        size = 0
        try:
            with open(tmp, "wb") as fh:  # noqa: ASYNC230 - escritura local por trozos
                async for chunk in chunks:
                    digest.update(chunk)
                    fh.write(chunk)
                    size += len(chunk)
                fh.flush()
                os.fsync(fh.fileno())
            actual = digest.hexdigest()
            if actual != expected_sha256:
                raise ChecksumMismatch(expected_sha256, actual)
            with open(meta_tmp, "w") as fh:  # noqa: ASYNC230
                json.dump(
                    {
                        "blob_id": blob_id,
                        "object_id": object_id,
                        "sha256": actual,
                        "size": size,
                        "stored_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    },
                    fh,
                )
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, final)  # publicación atómica (sobrescribe una copia corrupta)
            os.replace(meta_tmp, self._meta_path(blob_id))
            _fsync_dir(self.blobs)
            return actual, size
        finally:
            tmp.unlink(missing_ok=True)
            meta_tmp.unlink(missing_ok=True)

    async def write_bytes(self, blob_id: str, data: bytes, expected_sha256: str,
                          object_id: str | None = None) -> tuple[str, int]:
        return await self.write(blob_id, _single(data), expected_sha256, object_id)

    # --------------------------------------------------------------- lectura
    def has(self, blob_id: str) -> bool:
        return self.path(blob_id).is_file()

    def info(self, blob_id: str) -> dict | None:
        path = self.path(blob_id)
        try:
            st = path.stat()
        except FileNotFoundError:
            return None
        meta: dict = {}
        try:
            meta = json.loads(self._meta_path(blob_id).read_text())
        except (OSError, ValueError):
            pass
        return {"path": path, "size": st.st_size, "recorded_sha256": meta.get("sha256"),
                "object_id": meta.get("object_id"), "age_s": time.time() - st.st_mtime}

    def read(self, blob_id: str) -> bytes | None:
        try:
            return self.path(blob_id).read_bytes()
        except FileNotFoundError:
            return None

    def iter_file(self, blob_id: str) -> Iterator[bytes]:
        with open(self.path(blob_id), "rb") as fh:
            while piece := fh.read(READ_PIECE):
                yield piece

    def digest(self, blob_id: str) -> dict | None:
        """Recalcula el SHA-256 leyendo el disco (scrub)."""
        digest = hashlib.sha256()
        size = 0
        try:
            with open(self.path(blob_id), "rb") as fh:
                while piece := fh.read(READ_PIECE):
                    digest.update(piece)
                    size += len(piece)
        except FileNotFoundError:
            return None
        return {"sha256": digest.hexdigest(), "size": size}

    # ---------------------------------------------------------------- borrado
    def delete(self, blob_id: str) -> bool:
        path = self.path(blob_id)
        existed = path.exists()
        path.unlink(missing_ok=True)
        self._meta_path(blob_id).unlink(missing_ok=True)
        return existed

    def inventory(self) -> list[dict]:
        now = time.time()
        items = []
        for entry in self.blobs.iterdir():
            if not BLOB_ID_RE.match(entry.name):
                continue  # sidecars .meta.json
            try:
                st = entry.stat()
            except FileNotFoundError:
                continue
            items.append({"blob_id": entry.name, "size": st.st_size, "age_s": round(now - st.st_mtime, 1)})
        items.sort(key=lambda b: b["blob_id"])
        return items

    def usage(self) -> tuple[int, int]:
        items = self.inventory()
        return len(items), sum(i["size"] for i in items)

    # ------------------------------------------------- inyección de fallos
    def corrupt(self, blob_id: str) -> bool:
        """Cambia los primeros bytes en el disco SIN tocar el sidecar (corrupción
        silenciosa: el tamaño no cambia). Sólo para demostrar la detección."""
        path = self.path(blob_id)
        if not path.is_file():
            return False
        with open(path, "r+b") as fh:
            head = fh.read(10)
            fh.seek(0)
            fh.write(bytes(b ^ 0xFF for b in head) if head else b"")
            fh.flush()
            os.fsync(fh.fileno())
        if not head:  # bloque vacío: se le añade basura para que el checksum cambie
            path.write_bytes(b"CORRUPTED!")
        return True
