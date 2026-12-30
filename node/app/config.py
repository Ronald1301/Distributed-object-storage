"""Configuración de un nodo de Bóveda, leída de variables de entorno.

Todos los nodos son iguales: cada uno atiende al cliente, guarda blobs y
guarda una réplica de los metadatos de las claves que le tocan. Los
parámetros que forman parte del contrato (N, W, R...) deben ser los mismos en
todo el clúster; docker-compose.yml y los nodos creados en caliente los
heredan del mismo sitio.
"""
from __future__ import annotations

import os
import socket
from dataclasses import asdict, dataclass, field, replace
from typing import Any

# Variables que un nodo copia a los nodos que crea en caliente (mismo contrato).
INHERITED_ENV = (
    "REPLICATION_FACTOR", "WRITE_QUORUM", "READ_QUORUM", "CHUNK_SIZE_KB", "MAX_OBJECT_SIZE_MB",
    "PEER_TIMEOUT_SECONDS", "HEARTBEAT_INTERVAL_SECONDS", "SUSPECT_AFTER", "DOWN_AFTER", "RECOVER_AFTER",
    "GOSSIP_INTERVAL_SECONDS", "GOSSIP_FANOUT", "REPAIR_DELAY_SECONDS", "REPAIR_INTERVAL_SECONDS",
    "SCRUB_INTERVAL_SECONDS", "ORPHAN_GRACE_SECONDS", "DELETE_GRACE_SECONDS", "TOMBSTONE_TTL_SECONDS",
    "MAX_COPIES_PER_CYCLE", "DOCKER_ADMIN", "DOCKER_SOCKET", "DOCKER_IMAGE", "DOCKER_NETWORK",
    "PUBLIC_HOST", "HOST_PORT_BASE",
)


def _int(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    return int(raw) if raw else default


def _float(name: str, default: float) -> float:
    raw = os.environ.get(name, "").strip()
    return float(raw) if raw else default


def _bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name, "").strip().lower()
    return default if not raw else raw in ("1", "true", "yes", "si", "sí", "on")


@dataclass(frozen=True)
class Settings:
    # --- identidad y descubrimiento ---
    node_id: str
    node_url: str  # dirección interna, la que usan los demás nodos
    public_url: str  # dirección que usan el cliente, la CLI y la interfaz
    seeds: tuple[str, ...] = ()  # nodos conocidos al arrancar (cualquiera vale)
    weight: float = 1.0
    data_dir: str = "/data"
    # --- contrato de redundancia ---
    replication_factor: int = 3  # N: copias de datos y de metadatos de cada objeto
    write_quorum: int = 2  # W: copias confirmadas (fsync) para responder a un PUT/DELETE
    read_quorum: int = 2  # R: réplicas de metadatos consultadas en cada lectura
    chunk_size: int = 4 * 1024 * 1024  # los objetos se trocean en bloques de este tamaño
    max_object_bytes: int = 1024 * 1024 * 1024
    # --- red entre nodos ---
    peer_timeout_s: float = 5.0
    # --- detector de fallos (heartbeats) ---
    heartbeat_interval_s: float = 1.0
    suspect_after: int = 2  # fallos seguidos para SUSPECT
    down_after: int = 4  # fallos seguidos para DOWN
    recover_after: int = 3  # éxitos seguidos para volver de RECOVERING a HEALTHY
    # --- membresía (gossip) ---
    gossip_interval_s: float = 1.0
    gossip_fanout: int = 3
    # --- reparación ---
    repair_delay_s: float = 30.0  # tiempo en DOWN antes de re-replicar lo de ese nodo
    repair_interval_s: float = 5.0
    scrub_interval_s: float = 300.0
    orphan_grace_s: float = 60.0  # edad mínima de un blob sin metadatos antes de borrarlo
    delete_grace_s: float = 5.0  # retardo del borrado físico de versiones viejas
    tombstone_ttl_s: float = 86_400.0  # cuánto se conserva la lápida de un DELETE
    max_copies_per_cycle: int = 200
    # --- administración con Docker (crear/parar nodos desde la CLI o la UI) ---
    docker_admin: bool = False
    docker_socket: str = "/var/run/docker.sock"
    docker_image: str = "boveda-node"
    docker_network: str = "boveda-net"
    local_state_dir: str = ""  # modo local: carpeta de `./boveda local` (nodos como procesos, sin Docker)
    public_host: str = "localhost"
    host_port_base: int = 9000
    extra: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.replication_factor < 1:
            raise ValueError("REPLICATION_FACTOR debe ser >= 1")
        if not 1 <= self.write_quorum <= self.replication_factor:
            raise ValueError("WRITE_QUORUM debe estar entre 1 y REPLICATION_FACTOR")
        if not 1 <= self.read_quorum <= self.replication_factor:
            raise ValueError("READ_QUORUM debe estar entre 1 y REPLICATION_FACTOR")
        if self.chunk_size < 1:
            raise ValueError("CHUNK_SIZE debe ser positivo")

    @property
    def strict_quorum(self) -> bool:
        """R + W > N: toda lectura se solapa con la última escritura confirmada."""
        return self.read_quorum + self.write_quorum > self.replication_factor

    def with_(self, **changes: Any) -> Settings:
        return replace(self, **changes)

    def public(self) -> dict:
        data = asdict(self)
        data.pop("extra", None)
        data["strict_quorum"] = self.strict_quorum
        return data


def load_settings() -> Settings:
    node_id = os.environ.get("NODE_ID", "").strip() or socket.gethostname()
    node_url = os.environ.get("NODE_URL", "").strip() or f"http://{node_id}:9000"
    rf = _int("REPLICATION_FACTOR", 3)
    chunk_kb = _int("CHUNK_SIZE_KB", 4096)
    return Settings(
        node_id=node_id,
        node_url=node_url.rstrip("/"),
        public_url=(os.environ.get("PUBLIC_URL", "").strip() or node_url).rstrip("/"),
        seeds=tuple(s.strip().rstrip("/") for s in os.environ.get("SEEDS", "").split(",") if s.strip()),
        weight=_float("NODE_WEIGHT", 1.0),
        data_dir=os.environ.get("DATA_DIR", "/data"),
        replication_factor=rf,
        write_quorum=_int("WRITE_QUORUM", min(2, rf)),
        read_quorum=_int("READ_QUORUM", min(2, rf)),
        chunk_size=chunk_kb * 1024,
        max_object_bytes=_int("MAX_OBJECT_SIZE_MB", 1024) * 1024 * 1024,
        peer_timeout_s=_float("PEER_TIMEOUT_SECONDS", 5),
        heartbeat_interval_s=_float("HEARTBEAT_INTERVAL_SECONDS", 1),
        suspect_after=_int("SUSPECT_AFTER", 2),
        down_after=_int("DOWN_AFTER", 4),
        recover_after=_int("RECOVER_AFTER", 3),
        gossip_interval_s=_float("GOSSIP_INTERVAL_SECONDS", 1),
        gossip_fanout=_int("GOSSIP_FANOUT", 3),
        repair_delay_s=_float("REPAIR_DELAY_SECONDS", 30),
        repair_interval_s=_float("REPAIR_INTERVAL_SECONDS", 5),
        scrub_interval_s=_float("SCRUB_INTERVAL_SECONDS", 300),
        orphan_grace_s=_float("ORPHAN_GRACE_SECONDS", 60),
        delete_grace_s=_float("DELETE_GRACE_SECONDS", 5),
        tombstone_ttl_s=_float("TOMBSTONE_TTL_SECONDS", 86_400),
        max_copies_per_cycle=_int("MAX_COPIES_PER_CYCLE", 200),
        docker_admin=_bool("DOCKER_ADMIN", False),
        docker_socket=os.environ.get("DOCKER_SOCKET", "/var/run/docker.sock"),
        docker_image=os.environ.get("DOCKER_IMAGE", "boveda-node"),
        docker_network=os.environ.get("DOCKER_NETWORK", "boveda-net"),
        local_state_dir=os.environ.get("LOCAL_STATE_DIR", "").strip(),
        public_host=os.environ.get("PUBLIC_HOST", "localhost"),
        host_port_base=_int("HOST_PORT_BASE", 9000),
    )


def inherited_env() -> dict[str, str]:
    return {name: os.environ[name] for name in INHERITED_ENV if name in os.environ}
