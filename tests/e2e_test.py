#!/usr/bin/env python3
"""Prueba de extremo a extremo de Bóveda contra un clúster REAL (sólo librería estándar).

Necesita un clúster levantado con al menos 4 nodos y tiempos de reparación cortos:

    REPAIR_DELAY_SECONDS=10 REPAIR_INTERVAL_SECONDS=3 ./boveda up --nodes 4      # con Docker
    REPAIR_DELAY_SECONDS=10 REPAIR_INTERVAL_SECONDS=3 ./boveda local up -n 4     # sin Docker
    python3 tests/e2e_test.py

Las caídas se provocan con la propia CLI (./boveda kill/start), que sabe si el nodo es
un contenedor o un proceso local. Escenarios: lectura/escritura desde todos los nodos,
objeto grande troceado, caída de un nodo y re-replicación, vuelta del nodo, partición
con escrituras en los dos lados, corrupción + scrub y (con Docker) crear y drenar un nodo.
"""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CLI = [os.environ.get("BOVEDA_PYTHON", sys.executable), str(ROOT / "scripts" / "boveda.py")]
BUCKET = "e2e-" + hex(int(time.time()))[2:]


def find_base() -> str:
    candidates = [u for u in os.environ.get("BOVEDA_NODES", "").split(",") if u] + \
        [f"http://{h}:{p}" for p in range(9001, 9011) for h in ("localhost", "127.0.0.1")]
    for url in candidates:
        try:
            with urllib.request.urlopen(url + "/health", timeout=1.5):
                return url
        except OSError:
            continue
    raise SystemExit("No responde ningún nodo de Bóveda. Levanta el clúster (ver la cabecera de este fichero).")


BASE = find_base()


def call(method: str, path: str, body: bytes | None = None, base: str | None = None,
         headers: dict | None = None, timeout: float = 60) -> tuple[int, dict, bytes]:
    global BASE
    for attempt in range(2):
        req = urllib.request.Request((base or BASE) + path, data=body, method=method, headers=headers or {})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
        except urllib.error.HTTPError as exc:
            return exc.code, {k.lower(): v for k, v in exc.headers.items()}, exc.read()
        except OSError:
            if base is not None or attempt == 1:  # nodo pedido expresamente: no se cambia
                raise
            BASE = find_base()  # como la CLI: si el nodo no responde, se usa otro
    raise AssertionError("inalcanzable")


def jcall(method: str, path: str, body: dict | None = None, base: str | None = None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    status, _, raw = call(method, path, data, base, {"Content-Type": "application/json"} if data else None)
    assert status in (200, 201), f"{method} {path} -> {status} {raw[:300]!r}"
    return json.loads(raw)


def cli(*args: str) -> None:
    proc = subprocess.run([*CLI, *args], cwd=ROOT, capture_output=True, text=True, check=False,
                          env={**os.environ, "NO_COLOR": "1", "BOVEDA_URL": BASE})
    assert proc.returncode == 0, f"boveda {' '.join(args)} falló:\n{proc.stdout}\n{proc.stderr}"


def opath(key: str) -> str:
    return f"/buckets/{BUCKET}/objects/{urllib.parse.quote(key)}"


def wait(fn, timeout: float, what: str) -> None:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            if fn():
                return
        except (AssertionError, OSError, KeyError) as exc:
            last = exc
        time.sleep(1)
    raise AssertionError(f"tiempo agotado esperando a que {what} ({last})")


def nodes() -> list[dict]:
    return [n for n in jcall("GET", "/cluster/nodes")["nodes"] if n["membership"] != "DECOMMISSIONED"]


def public(node_id: str) -> str:
    n = next(x for x in nodes() if x["node_id"] == node_id)
    return n.get("public_url") or n["url"]


def converged() -> bool:
    return jcall("GET", "/cluster/check")["converged"]


def health_of(node_id: str) -> str:
    return next(n["health"] for n in jcall("GET", "/cluster/nodes")["nodes"] if n["node_id"] == node_id)


class E2ETest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        alive = [n for n in nodes() if n["health"] == "HEALTHY"]
        if len(alive) < 4:
            raise unittest.SkipTest(f"hacen falta 4 nodos HEALTHY y hay {len(alive)}")
        cls.config = jcall("GET", "/cluster/config")
        cls.settings = cls.config["settings"]
        if cls.settings["repair_delay_s"] > 30:
            raise unittest.SkipTest("arranca con REPAIR_DELAY_SECONDS<=30 para que la prueba no tarde demasiado")

    def setUp(self) -> None:
        global BASE
        BASE = find_base()

    def put(self, key: str, data: bytes, base: str | None = None) -> dict:
        status, _, raw = call("PUT", opath(key), data, base)
        self.assertIn(status, (200, 201), raw[:300])
        return json.loads(raw)

    def get(self, key: str, base: str | None = None) -> bytes:
        status, _, raw = call("GET", opath(key), base=base)
        self.assertEqual(status, 200, raw[:300])
        return raw

    def holders(self, key: str) -> list[str]:
        q = urllib.parse.urlencode({"bucket": BUCKET, "key": key})
        located = jcall("GET", f"/cluster/locate?{q}")
        return sorted(r["node_id"] for r in located["replicas"] if r.get("complete"))

    # ------------------------------------------------------------------ casos
    def test_1_every_node_reads_what_any_node_writes(self) -> None:
        all_nodes = nodes()
        for i, n in enumerate(all_nodes):
            self.put(f"todos/{i}.txt", f"escrito por {n['node_id']}".encode(), base=public(n["node_id"]))
        for n in all_nodes:
            for i, w in enumerate(all_nodes):
                self.assertEqual(self.get(f"todos/{i}.txt", base=public(n["node_id"])),
                                 f"escrito por {w['node_id']}".encode())

    def test_2_large_object_is_chunked(self) -> None:
        data = os.urandom(self.settings["chunk_size"] * 2 + 12345)
        body = self.put("grande.bin", data)
        self.assertEqual(body["chunks"], 3)
        self.assertEqual(hashlib.sha256(self.get("grande.bin")).hexdigest(), hashlib.sha256(data).hexdigest())

    def test_3_node_crash_rereplication_and_return(self) -> None:
        data = os.urandom(50_000)
        body = self.put("caida.bin", data)
        victim = body["replicas"][0]
        cli("kill", victim)
        try:
            wait(lambda: health_of(victim) == "DOWN", 30, f"{victim} esté DOWN")
            self.assertEqual(self.get("caida.bin"), data)  # se sigue leyendo
            self.put("durante-caida.txt", b"escrito con un nodo caido")  # y escribiendo
            wait(converged, self.settings["repair_delay_s"] + 60, "se re-replique lo que tenía")
            self.assertEqual(len(self.holders("caida.bin")), 3)
            self.assertNotIn(victim, self.holders("caida.bin"))
        finally:
            cli("start", victim)
        wait(lambda: health_of(victim) == "HEALTHY", 60, f"{victim} vuelva")
        wait(converged, 90, "el clúster converja tras la vuelta")
        self.assertEqual(self.get("caida.bin", base=public(victim)), data)

    def test_4_partition_both_sides_write_then_last_writer_wins(self) -> None:
        all_ids = sorted(n["node_id"] for n in nodes())
        left = all_ids[:2]
        self.put("particion.txt", b"antes")
        jcall("POST", "/cluster/partition", {"groups": [left]})
        try:
            right = [x for x in all_ids if x not in left]
            left_url = public(left[0])

            def split() -> bool:
                view = jcall("GET", "/cluster/nodes", base=left_url)["nodes"]
                return all(n["health"] == "DOWN" for n in view if n["node_id"] in right)
            wait(split, 30, "cada lado vea al otro caído")
            self.put("particion.txt", b"izquierda", base=public(left[0]))
            time.sleep(0.05)
            winner = self.put("particion.txt", b"derecha", base=public(right[0]))
        finally:
            jcall("POST", "/cluster/heal")
        wait(converged, 90, "el clúster converja tras curar la red")
        for node_id in all_ids:
            self.assertEqual(self.get("particion.txt", base=public(node_id)), b"derecha")
        _status, headers, _ = call("HEAD", opath("particion.txt"))
        self.assertEqual(headers["x-object-version"], winner["version"])

    def test_5_corruption_is_never_served_and_is_repaired(self) -> None:
        data = os.urandom(30_000)
        self.put("corrupto.bin", data)
        jcall("POST", "/cluster/chaos/corrupt", {"bucket": BUCKET, "key": "corrupto.bin"})
        for n in nodes():
            self.assertEqual(self.get("corrupto.bin", base=public(n["node_id"])), data)
        jcall("POST", "/cluster/scrub")
        wait(converged, 60, "se reponga la copia corrupta")
        reports = jcall("POST", "/cluster/scrub")["reports"]
        self.assertEqual(sum(len(r["corrupt"]) for r in reports.values() if isinstance(r, dict)), 0)

    def test_6_add_and_drain_a_node_with_docker(self) -> None:
        if not self.config["docker_admin"]:
            self.skipTest("sin Docker: crear nodos desde la API necesita DOCKER_ADMIN=1")
        before = len(nodes())
        created = jcall("POST", "/cluster/nodes", {"count": 1})["created"][0]["node_id"]
        wait(lambda: len([n for n in nodes() if n["health"] == "HEALTHY"]) == before + 1, 90, "se una el nodo")
        wait(converged, 120, "se reequilibren los datos")
        jcall("POST", f"/cluster/nodes/{created}/drain")
        wait(lambda: created not in {n["node_id"] for n in nodes()}, 120, "termine el drenado")
        jcall("DELETE", f"/cluster/nodes/{created}?wipe=true")
        wait(converged, 60, "el clúster converja")

    def test_7_cleanup(self) -> None:
        listing = jcall("GET", f"/buckets/{BUCKET}/objects?limit=1000")
        for o in listing["objects"]:
            status, _, _ = call("DELETE", opath(o["key"]))
            self.assertEqual(status, 204)
        self.assertEqual(jcall("GET", f"/buckets/{BUCKET}/objects")["count"], 0)


if __name__ == "__main__":
    print(f"Bóveda e2e contra {BASE} (bucket {BUCKET})")
    unittest.main(verbosity=2)
