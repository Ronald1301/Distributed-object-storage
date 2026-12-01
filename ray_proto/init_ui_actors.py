"""Create or attach the named persistent actors used by the Ray UI adapter.

Run once for an existing Ray cluster. Each StorageNode path is local to the Ray
node named in its ``--storage`` argument; the metadata path is local to the first
storage Ray node. The code/package must be importable on every Ray node.
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path

import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from ray_proto import metadata_actor, storage_actor


def parse_storage(value: str) -> tuple[str, str, str]:
    """Parse NODE_ID=RAY_NODE_ID=LOCAL_DATA_DIR (path may contain drive colons)."""
    parts = value.split("=", 2)
    if len(parts) != 3 or not all(part.strip() for part in parts):
        raise argparse.ArgumentTypeError(
            "usa NODE_ID=RAY_NODE_ID=LOCAL_DATA_DIR para cada StorageNode"
        )
    return parts[0].strip(), parts[1].strip(), parts[2].strip()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--address", default=os.environ.get("RAY_ADDRESS"),
                        help="dirección del clúster Ray compartido (o RAY_ADDRESS)")
    parser.add_argument("--namespace", default=metadata_actor.DEFAULT_NAMESPACE)
    parser.add_argument("--metadata-dir", required=True,
                        help="directorio local persistente del actor metadata en el nodo driver")
    parser.add_argument("--storage", action="append", type=parse_storage, required=True,
                        metavar="NODE=RAY_NODE=DATA_DIR",
                        help="repetir por nodo; DATA_DIR es local al Ray node indicado")
    parser.add_argument("--max-restarts", type=int, default=-1)
    args = parser.parse_args()
    if not args.address:
        parser.error("define --address o RAY_ADDRESS; no se crea un clúster local")
    node_ids = [row[0] for row in args.storage]
    ray_node_ids = [row[1] for row in args.storage]
    if len(set(node_ids)) != len(node_ids):
        parser.error("NODE_ID debe ser único")
    if len(set(ray_node_ids)) != len(ray_node_ids):
        parser.error("cada réplica debe tener un Ray node distinto (ubicación física distinta)")
    if args.max_restarts == 0 or args.max_restarts < -1:
        parser.error("--max-restarts debe ser -1 o un entero positivo")

    ray.init(address=args.address, namespace=args.namespace, log_to_driver=False)
    try:
        alive = {row["NodeID"] for row in ray.nodes() if row.get("Alive")}
        absent = sorted(set(ray_node_ids) - alive)
        if absent:
            parser.error(f"Ray nodes no activos: {', '.join(absent)}")

        metadata_node = ray_node_ids[0]
        metadata = metadata_actor.MetadataService.options(
            name=metadata_actor.DEFAULT_ACTOR_NAME,
            namespace=args.namespace,
            get_if_exists=True,
            lifetime="detached",
            max_restarts=args.max_restarts,
            max_task_retries=0,
            max_concurrency=1,
            scheduling_strategy=NodeAffinitySchedulingStrategy(node_id=metadata_node, soft=False),
        ).remote(str(Path(args.metadata_dir)))

        for node_id, ray_node_id, root in args.storage:
            storage_actor.create_named_storage_node(
                root,
                name=node_id,
                namespace=storage_actor.STORAGE_NODE_NAMESPACE,
                max_restarts=max(1, args.max_restarts),
                ray_node_id=ray_node_id,
            )
            ray.get(metadata.upsert_node.remote(node_id, node_id, 1.0, "ACTIVE"))
            print(f"StorageNode {node_id}: actor adjunto en Ray node {ray_node_id}, disco {root}")
        print(f"MetadataService: actor adjunto en Ray node {metadata_node}")
        print(f"Actores listos: {len(args.storage)}; RF/W se configura en la API Ray")
    finally:
        ray.shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
