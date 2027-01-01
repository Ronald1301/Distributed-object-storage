"""Identificadores e integridad.

- Identificador estable del objeto: se DERIVA del nombre (bucket + clave) con
  SHA-256. Cualquier nodo lo calcula sin preguntar a nadie, así que no hace
  falta un servicio central que reparta identificadores, y la ubicación (HRW
  sobre ese id) es la misma en todas las versiones del objeto.
- ULID: identificador único de cada versión y de cada bloque (blob). 48 bits
  de tiempo + 80 aleatorios; se genera sin coordinación.
- SHA-256: checksum de integridad de cada bloque y del objeto completo (ETag).
"""
from __future__ import annotations

import hashlib
import os
import re
import time

_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
ULID_RE = re.compile(r"^[0-9A-HJKMNP-TV-Z]{26}$")


def _encode(value: int, length: int) -> str:
    out = ""
    for _ in range(length):
        out = _CROCKFORD[value % 32] + out
        value //= 32
    return out


def new_ulid(now_ms: int | None = None) -> str:
    ts = int(time.time() * 1000) if now_ms is None else now_ms
    # 256 es múltiplo de 32, por lo que b % 32 es uniforme
    return _encode(ts, 10) + "".join(_CROCKFORD[b % 32] for b in os.urandom(16))


def object_id_for(bucket: str, key: str) -> str:
    """Id estable del objeto (26 caracteres Crockford, 128 bits de SHA-256)."""
    digest = hashlib.sha256(f"{bucket}\x00{key}".encode()).digest()
    return _encode(int.from_bytes(digest[:16], "big"), 26)


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def etag_for(checksum: str) -> str:
    return f'"{checksum}"'


def etag_matches(header_value: str, checksum: str | None) -> bool:
    """Evalúa If-None-Match (lista de ETags o '*')."""
    if checksum is None:
        return False
    for candidate in header_value.split(","):
        candidate = candidate.strip()
        candidate = candidate.removeprefix("W/")
        if candidate == "*" or candidate.strip('"') == checksum:
            return True
    return False
