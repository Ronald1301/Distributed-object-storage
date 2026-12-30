#!/usr/bin/env python3
"""boveda: consola para manejar el almacén distribuido Bóveda.

Sólo librería estándar. Habla con CUALQUIER nodo por HTTP; si el nodo que usa
deja de responder, pasa solo al siguiente (no depende de ningún nodo).

    ./boveda up --nodes 5            levantar el clúster con 5 nodos
    ./boveda add --count 2           crear 2 nodos más
    ./boveda put foto.jpg fotos/1.jpg
    ./boveda kill node2              matar un nodo (como un corte de luz)
    ./boveda status                  ver nodos, salud y réplicas
    ./boveda help                    todos los comandos

Guía completa: docs/fase2/GUIA_CLI.md
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import webbrowser
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_PORTS = range(9001, 9031)

_color = sys.stdout.isatty() and not os.environ.get("NO_COLOR")
BOLD, DIM, RED, GREEN, YELLOW, BLUE, CYAN, RESET = (
    ("\033[1m", "\033[2m", "\033[31m", "\033[32m", "\033[33m", "\033[34m", "\033[36m", "\033[0m") if _color
    else ("",) * 8)

HEALTH = {"HEALTHY": (GREEN, "● HEALTHY"), "SUSPECT": (YELLOW, "◐ SUSPECT"), "DOWN": (RED, "✖ DOWN"),
          "RECOVERING": (BLUE, "↻ RECOVERING")}
MEMBERSHIP = {"ACTIVE": (GREEN, "ACTIVE"), "DRAINING": (YELLOW, "⇢ DRAINING"),
              "DECOMMISSIONED": (DIM, "⊘ RETIRADO")}
STATE = {"ok": (GREEN, "✔ ok"), "under": (YELLOW, "▼ copias de menos"), "over": (BLUE, "▲ copias de más"),
         "misplaced": (YELLOW, "⇄ fuera de sitio"), "unavailable": (RED, "✖ sin copia accesible")}


class CliError(SystemExit):
    def __init__(self, message: str):
        super().__init__(f"{RED}✘ {message}{RESET}")


# ================================================================ conexión
class Conn:
    """Elige un nodo que responda y cambia a otro si deja de responder."""

    def __init__(self, explicit: str | None, via: str | None = None, quiet: bool = False):
        env = [u.strip() for u in os.environ.get("BOVEDA_NODES", "").split(",") if u.strip()]
        first = [explicit] if explicit else []
        self.candidates = list(dict.fromkeys(u.rstrip("/") for u in first + env +
                                             [f"http://localhost:{p}" for p in DEFAULT_PORTS]))
        self.current: str | None = None
        self.via = via
        self.quiet = quiet
        self.fixed = False

    def _alive(self, base: str) -> bool:
        try:
            with urllib.request.urlopen(base + "/health", timeout=1.5) as resp:
                return resp.status == 200
        except (OSError, ValueError):
            return False

    def pick(self, exclude: str | None = None) -> str:
        for i, base in enumerate(self.candidates):
            if base != exclude and self._alive(base):
                if exclude and not self.quiet:
                    print(f"{DIM}· {exclude} no responde → sigo con {base}{RESET}", file=sys.stderr)
                elif i > 0 and self.candidates[0] != exclude and not self.quiet and os.environ.get("BOVEDA_VERBOSE"):
                    print(f"{DIM}· {self.candidates[0]} no responde → uso {base}{RESET}", file=sys.stderr)
                self.current = base
                if self.via and not self.fixed:
                    self._resolve_via()
                return self.current
        raise CliError("Ningún nodo de Bóveda responde. ¿Está levantado? → ./boveda up"
                       " (o indica uno con --node http://host:puerto)")

    def _resolve_via(self) -> None:
        nodes = self.json("GET", "/cluster/nodes")["nodes"]
        match = next((n for n in nodes if n["node_id"] == self.via), None)
        if match is None:
            raise CliError(f"--via {self.via}: nodo desconocido ({', '.join(n['node_id'] for n in nodes)})")
        self.current = (match.get("public_url") or match["url"]).rstrip("/")
        self.fixed = True  # el usuario pidió ESE coordinador: no se cambia por otro

    def request(self, method: str, path: str, body: bytes | None = None, headers: dict | None = None,
                timeout: float = 120) -> tuple[int, dict, bytes]:
        base = self.current or self.pick()
        for attempt in range(2):
            req = urllib.request.Request(base + path, data=body, method=method, headers=headers or {})
            try:
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
            except urllib.error.HTTPError as exc:
                return exc.code, {k.lower(): v for k, v in exc.headers.items()}, exc.read()
            except (urllib.error.URLError, ConnectionError, TimeoutError) as exc:
                if self.fixed or attempt == 1:
                    raise CliError(f"{base} no responde ({getattr(exc, 'reason', exc)})") from None
                base = self.pick(exclude=base)
        raise AssertionError

    def json(self, method: str, path: str, body: dict | None = None, ok: tuple[int, ...] = (200, 201),
             timeout: float = 120) -> dict:
        data = json.dumps(body).encode() if body is not None else None
        status, _, raw = self.request(method, path, data, {"Content-Type": "application/json"} if data else None,
                                      timeout=timeout)
        try:
            parsed = json.loads(raw) if raw else {}
        except ValueError:
            parsed = {"error": raw.decode(errors="replace")[:500]}
        if status not in ok:
            raise CliError(f"HTTP {status}: {parsed.get('error', parsed)}" + _extra(parsed))
        return parsed


def _extra(body: dict) -> str:
    keys = [k for k in body if k != "error"]
    return ("\n" + json.dumps({k: body[k] for k in keys}, ensure_ascii=False, indent=2)) if keys else ""


CONN: Conn
ARGS: argparse.Namespace


def out_json(data: object) -> None:
    print(json.dumps(data, ensure_ascii=False, indent=2))


def obj_path(bucket: str, key: str) -> str:
    return f"/buckets/{urllib.parse.quote(bucket, safe='')}/objects/{urllib.parse.quote(key)}"


def fmt_bytes(n: float | None) -> str:
    if n is None:
        return "-"
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return str(n)


def parse_size(text: str) -> int:
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([kmg]?)b?", text.strip().lower())
    if not m:
        raise CliError(f"Tamaño no válido: {text} (ejemplos: 500, 10KB, 4MB)")
    return int(float(m.group(1)) * {"": 1, "k": 1024, "m": 1024**2, "g": 1024**3}[m.group(2)])


def paint(pair: tuple[str, str]) -> str:
    return f"{pair[0]}{pair[1]}{RESET}"


def table(rows: list[list[str]], headers: list[str]) -> str:
    strip = re.compile(r"\033\[[0-9;]*m")
    widths = [max(len(strip.sub("", str(r[i]))) for r in [headers, *rows]) for i in range(len(headers))]
    lines = ["  ".join(f"{BOLD}{h:<{widths[i]}}{RESET}" for i, h in enumerate(headers))]
    for r in rows:
        lines.append("  ".join(str(c) + " " * (widths[i] - len(strip.sub("", str(c)))) for i, c in enumerate(r)))
    return "\n".join(lines)


def compose(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    if not shutil.which("docker"):
        raise CliError("No se encuentra el comando docker. Instala Docker Desktop / Docker Engine.")
    proc = subprocess.run(["docker", "compose", *args], cwd=ROOT, check=False)
    if check and proc.returncode != 0:
        raise CliError(f"docker compose {' '.join(args)} terminó con código {proc.returncode}")
    return proc


def docker(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", *args], cwd=ROOT, capture_output=True, text=True, check=False)


# ============================================================== clúster
def cmd_up(a: argparse.Namespace) -> None:
    """Levanta el clúster (3 nodos de docker-compose.yml + los que pidas)."""
    args = ["up", "-d", "--wait"] + (["--build"] if not a.no_build else [])
    print(f"{BOLD}▶ docker compose {' '.join(args)}{RESET}")
    compose(*args)
    CONN.current = None
    CONN.pick()
    wait_members(3, 60)
    current = len([n for n in CONN.json("GET", "/cluster/nodes")["nodes"] if n["membership"] != "DECOMMISSIONED"])
    if a.nodes > current:
        print(f"{BOLD}▶ creando {a.nodes - current} nodo(s) más{RESET}")
        created = CONN.json("POST", "/cluster/nodes", {"count": a.nodes - current})["created"]
        for c in created:
            print(f"  {GREEN}+{RESET} {c['node_id']}  {c['url']}")
        wait_members(a.nodes, 90)
    print(f"\n{GREEN}{BOLD}✔ Bóveda en marcha.{RESET} Interfaz: {CONN.current}/ui")
    print_status(CONN.json("GET", "/cluster/status?limit=200"), events=False)


def cmd_down(a: argparse.Namespace) -> None:
    """Apaga TODO: también los nodos creados en caliente; por defecto borra los datos."""
    ids = docker("ps", "-aq", "--filter", "label=boveda.node=1").stdout.split()
    if ids:
        print(f"▶ eliminando {len(ids)} contenedor(es) de nodos")
        docker("rm", "-f", *ids)
    compose("down", *([] if a.keep_data else ["-v"]), "--remove-orphans", check=False)
    if not a.keep_data:
        vols = docker("volume", "ls", "-q", "--filter", "label=boveda.node=1").stdout.split()
        vols += [v for v in docker("volume", "ls", "-q").stdout.split() if v.startswith("boveda-") and v not in vols]
        if vols:
            docker("volume", "rm", "-f", *vols)
        print(f"{GREEN}✔ clúster apagado y datos borrados ({len(vols)} volumen(es)){RESET}")
    else:
        print(f"{GREEN}✔ clúster apagado (los datos se conservan){RESET}")


def cmd_ui(_: argparse.Namespace) -> None:
    url = (CONN.current or CONN.pick()) + "/ui"
    print(url)
    webbrowser.open(url)


def cmd_logs(a: argparse.Namespace) -> None:
    follow = ["-f"] if a.follow else []
    subprocess.run(["docker", "logs", *follow, "--tail", str(a.tail), f"boveda-{a.node}"], check=False)


def cmd_config(_: argparse.Namespace) -> None:
    data = CONN.json("GET", "/cluster/config")
    if ARGS.json:
        return out_json(data)
    s = data["settings"]
    print(f"{BOLD}Configuración vista desde {data['node_id']}{RESET} (admin Docker: "
          f"{'sí' if data['docker_admin'] else 'no'})")
    for k in ("replication_factor", "write_quorum", "read_quorum", "strict_quorum", "chunk_size",
              "repair_delay_s", "repair_interval_s", "heartbeat_interval_s", "suspect_after", "down_after",
              "gossip_interval_s", "orphan_grace_s", "delete_grace_s", "tombstone_ttl_s", "scrub_interval_s"):
        print(f"  {k:<22} {s[k]}")


# ================================================================== nodos
def print_nodes(status: dict) -> None:
    docker_state = {}
    if isinstance(status.get("docker"), list):
        docker_state = {c["node_id"]: c["state"] for c in status["docker"]}
    rows = []
    for n in status["nodes"]:
        counts = n["counts"] or {}
        faults = n["faults"] or {}
        fl = []
        if faults.get("blocked"):
            fl.append("✂ " + ",".join(faults["blocked"]))
        if faults.get("loss"):
            fl.append(f"pierde {faults['loss']:.0%}")
        if faults.get("delay_ms"):
            fl.append(f"lento {faults['delay_ms']}ms")
        rep = n.get("last_repair") or {}
        repair = ("-" if not rep else f"{GREEN}✔ al día{RESET}" if rep.get("converged")
                  else f"{YELLOW}… trabajando{RESET}")
        rows.append([
            f"{BOLD}{n['node_id']}{RESET}", n.get("public_url") or n["url"], paint(MEMBERSHIP[n["membership"]]),
            paint(HEALTH.get(n["health"], (RESET, n["health"]))),
            str(counts.get("records", "-")), str(counts.get("blobs", "-")), fmt_bytes(counts.get("used_bytes")),
            f"{n['weight']:g}", f"{RED}{'; '.join(fl)}{RESET}" if fl else "-",
            docker_state.get(n["node_id"], "-"), repair,
        ])
    print(table(rows, ["NODO", "URL", "MEMBRESÍA", f"SALUD (vista de {status['seen_from']})", "OBJ", "BLOQUES",
                       "USADO", "PESO", "FALLOS SIMULADOS", "PROCESO", "REPARACIÓN"]))


def print_status(status: dict, events: bool = True) -> None:
    s = status["settings"]
    alive = sum(1 for n in status["nodes"] if n["reachable"])
    print(f"{BOLD}Bóveda{RESET} · visto desde {status['seen_from']} · N={s['replication_factor']}"
          f" W={s['write_quorum']} R={s['read_quorum']} · {alive}/{len(status['nodes'])} nodos responden\n")
    print_nodes(status)
    m = status["summary"]
    print(f"\n{BOLD}Objetos:{RESET} {m['objects']} vivos · {fmt_bytes(m['bytes'])} · "
          f"{GREEN}✔ {m['healthy']} con sus {s['replication_factor']} copias{RESET} · "
          f"{YELLOW}▼ {m['under_replicated']} de menos{RESET} · {BLUE}▲ {m['over_replicated']} de más{RESET} · "
          f"{YELLOW}⇄ {m['misplaced']} fuera de sitio{RESET} · {RED}✖ {m['unavailable']} sin copia{RESET} · "
          f"lápidas {m['tombstones']}")
    bad = [o for o in status["objects"] if o["state"] != "ok"][:8]
    if bad:
        print(table([[f"{o['bucket']}/{o['key']}", paint(STATE[o["state"]]), str(o["copies"]),
                      ",".join(o["holders"]) or "-", ",".join(o["responsible"])] for o in bad],
                    ["OBJETO", "ESTADO", "COPIAS", "TIENEN", "DEBERÍAN TENER"]))
    if events:
        evs = CONN.json("GET", "/cluster/events?limit=8")["items"]
        if evs:
            print(f"\n{BOLD}Últimos eventos{RESET}")
            for e in evs:
                print("  " + format_event(e))


def cmd_status(_: argparse.Namespace) -> None:
    data = CONN.json("GET", "/cluster/status?limit=2000")
    out_json(data) if ARGS.json else print_status(data)


def cmd_nodes(_: argparse.Namespace) -> None:
    data = CONN.json("GET", "/cluster/status?limit=1")
    out_json(data["nodes"]) if ARGS.json else print_nodes(data)


def cmd_watch(a: argparse.Namespace) -> None:
    try:
        while True:
            data = CONN.json("GET", "/cluster/status?limit=2000")
            print("\033[2J\033[H", end="")
            print_status(data)
            print(f"\n{DIM}actualizado {time.strftime('%H:%M:%S')} · Ctrl-C para salir{RESET}")
            time.sleep(a.interval)
    except KeyboardInterrupt:
        print()


def cmd_add(a: argparse.Namespace) -> None:
    if _local_mode() and not CONN.json("GET", "/cluster/config")["docker_admin"]:
        created = _local_add(a.count, a.weight)
        if a.wait:
            wait_members(len([n for n in CONN.json("GET", "/cluster/nodes")["nodes"]
                              if n["membership"] != "DECOMMISSIONED"]), 60)
        return out_json(created) if ARGS.json else None
    body = {"count": a.count, "weight": a.weight}
    if a.id:
        body["node_id"] = a.id
    data = CONN.json("POST", "/cluster/nodes", body)
    if ARGS.json:
        return out_json(data)
    for c in data["created"]:
        print(f"{GREEN}+ {c['node_id']}{RESET} creado · {c['url']} (interna {c['internal_url']}, peso {c['weight']:g})")
    print(f"{DIM}{data['note']}{RESET}")
    if a.wait:
        names = {c["node_id"] for c in data["created"]}

        def joined() -> bool:
            nodes = {n["node_id"]: n for n in CONN.json("GET", "/cluster/nodes")["nodes"]}
            return all(x in nodes and nodes[x]["health"] == "HEALTHY" for x in names)
        wait_until(joined, 90, "los nodos nuevos se unan")


PROCESS_ACTIONS = ("stop", "start", "kill", "pause", "unpause", "restart")


def node_action(action: str):
    def run(a: argparse.Namespace) -> None:
        if action in PROCESS_ACTIONS and a.node in _local_nodes():  # nodo del modo local: señales al proceso
            return _local_proc(a.node, action)
        if action in ("stop", "kill", "restart"):
            current = (CONN.current or CONN.pick()).rstrip("/")
            cluster = CONN.json("GET", "/cluster/nodes")
            members = cluster["nodes"]
            target = next((n for n in members if n["node_id"] == a.node), None)
            target_url = (target or {}).get("public_url") or (target or {}).get("url", "")
            if target_url.rstrip("/") == current:
                if CONN.fixed:
                    raise CliError(f"{action} {a.node}: el coordinador --via es el nodo que se va a detener; "
                                   "elige otro coordinador")
                alternatives = [
                    (n.get("public_url") or n["url"]).rstrip("/")
                    for n in members
                    if n["node_id"] != a.node and n["health"] == "HEALTHY"
                    and n["membership"] != "DECOMMISSIONED"
                ]
                coordinator = next((url for url in alternatives if CONN._alive(url)), None)
                if coordinator is None:
                    raise CliError(f"{action} {a.node}: no hay otro nodo HEALTHY que pueda coordinar la acción")
                CONN.current = coordinator
        data = CONN.json("POST", f"/cluster/nodes/{a.node}/{action}")
        if ARGS.json:
            return out_json(data)
        explain = {
            "stop": "parado con SIGTERM; los demás lo verán DOWN en unos segundos",
            "start": "arrancado; volverá a unirse y se pondrá al día",
            "kill": "matado con SIGKILL (como un corte de luz)",
            "pause": "congelado: no responde pero tampoco se cae (timeouts)",
            "unpause": "descongelado",
            "restart": "reiniciado",
            "drain": "pasa a DRAINING: sus copias se moverán a otros nodos y luego quedará retirado",
            "activate": "vuelve a ACTIVE: participa otra vez en la ubicación",
            "forget": "retirado (DECOMMISSIONED): sus datos se re-replican YA en otros nodos",
        }[action]
        print(f"{GREEN}✔ {a.node}{RESET}: {explain}")
    return run


def cmd_weight(a: argparse.Namespace) -> None:
    data = CONN.json("POST", f"/cluster/nodes/{a.node}/weight", {"weight": a.weight})
    out_json(data) if ARGS.json else print(f"{GREEN}✔ {a.node}{RESET}: peso {a.weight:g} (los datos se"
                                           " reequilibran solos)")


def cmd_remove(a: argparse.Namespace) -> None:
    local = _local_nodes()
    if a.node in local:  # modo local: parar el proceso y (con --wipe) borrar su carpeta
        if local[a.node]["running"]:
            _local_proc(a.node, "kill")
        (LOCAL / f"{a.node}.json").unlink(missing_ok=True)
        if a.wipe:
            shutil.rmtree(LOCAL / a.node, ignore_errors=True)
        if a.forget:
            CONN.json("POST", f"/cluster/nodes/{a.node}/forget")
        print(f"{GREEN}✔ {a.node}{RESET}: proceso eliminado" + (" y disco borrado" if a.wipe else "")
              + (" y retirado de la membresía" if a.forget else ""))
        return
    q = urllib.parse.urlencode({"wipe": str(a.wipe).lower(), "forget": str(a.forget).lower()})
    data = CONN.json("DELETE", f"/cluster/nodes/{a.node}?{q}")
    out_json(data) if ARGS.json else print(
        f"{GREEN}✔ {a.node}{RESET}: contenedor eliminado" + (" y disco borrado" if data.get("wiped") else "")
        + (" y retirado de la membresía" if data.get("forgotten") else ""))


def cmd_join(a: argparse.Namespace) -> None:
    out_json(CONN.json("POST", "/cluster/join", {"url": a.url}))


# ================================================================ objetos
def missing_file_message(path: str) -> str:
    return (f"{RED}✘ No existe el fichero local: {path}{RESET}\n"
            f"  (la ruta es relativa a la carpeta donde ejecutas la CLI: {os.getcwd()})")


def read_local(path: str) -> bytes:
    try:
        return Path(path).read_bytes()
    except FileNotFoundError:
        raise SystemExit(missing_file_message(path)) from None
    except IsADirectoryError:
        raise CliError(f"{path} es una carpeta, no un fichero") from None


def cmd_put(a: argparse.Namespace) -> None:
    if a.text is not None:
        data, key = a.text.encode(), a.file
        if not key:
            raise CliError("Con --text indica la clave: boveda put --text 'hola' saludos/1.txt")
    else:
        if not a.file:
            raise CliError("Indica el fichero: boveda put FICHERO [CLAVE]")
        data, key = read_local(a.file), a.key or os.path.basename(a.file)
    headers = {"Content-Type": a.content_type or "application/octet-stream"} if a.content_type else {}
    for item in a.meta or []:
        name, _, value = item.partition("=")
        headers[f"X-Meta-{name}"] = value
    started = time.time()
    status, _, raw = CONN.request("PUT", obj_path(a.bucket, key), data, headers)
    body = json.loads(raw or b"{}")
    if status not in (200, 201):
        raise CliError(f"PUT {a.bucket}/{key} → HTTP {status}: {body.get('error')}" + _extra(body))
    if ARGS.json:
        return out_json(body)
    print(f"{GREEN}✔ {'creado' if status == 201 else 'sustituido'}{RESET} {a.bucket}/{key} · {fmt_bytes(body['size'])}"
          f" en {body['chunks']} bloque(s) · {time.time() - started:.2f} s")
    print(f"  coordinó {BOLD}{body['coordinator']}{RESET} · copias en {', '.join(body['replicas'])}"
          f" (ubicación HRW: {', '.join(body['desired_placement'])})")
    print(f"  versión {body['version']} · sha256 {body['checksum_sha256'][:16]}…")
    if body.get("write_failures"):
        print(f"  {YELLOW}nodos que fallaron: {body['write_failures']}{RESET}")


def _is_text(data: bytes) -> bool:
    try:
        data.decode("utf-8")
    except UnicodeDecodeError:
        return False
    return b"\x00" not in data


def cmd_get(a: argparse.Namespace) -> None:
    status, headers, data = CONN.request("GET", obj_path(a.bucket, a.key))
    if status != 200:
        body = json.loads(data or b"{}")
        raise CliError(f"GET {a.bucket}/{a.key} → HTTP {status}: {body.get('error')}")
    info = (f"{DIM}· {fmt_bytes(len(data))} · coordinó {headers.get('x-coordinator')} · datos de"
            f" {headers.get('x-served-by')} · intentos {headers.get('x-read-attempts')}{RESET}")
    if a.out:
        Path(a.out).write_bytes(data)
        print(f"{GREEN}✔ guardado en {a.out}{RESET} {info}")
    elif _is_text(data) and len(data) < 100_000:
        sys.stdout.write(data.decode())
        if not data.endswith(b"\n"):
            print()
        print(info, file=sys.stderr)
    else:
        raise CliError(f"El objeto es binario ({fmt_bytes(len(data))}): indica dónde guardarlo,"
                       f" p. ej. boveda get {a.key} copia.bin")


def cmd_head(a: argparse.Namespace) -> None:
    status, headers, _ = CONN.request("HEAD", obj_path(a.bucket, a.key))
    if status != 200:
        raise CliError(f"HEAD {a.bucket}/{a.key} → HTTP {status}")
    for k in sorted(headers):
        if k.startswith(("x-", "etag", "content-", "last-")):
            print(f"  {k}: {headers[k]}")


def cmd_rm(a: argparse.Namespace) -> None:
    status, headers, raw = CONN.request("DELETE", obj_path(a.bucket, a.key))
    if status != 204:
        raise CliError(f"DELETE {a.bucket}/{a.key} → HTTP {status}: {raw.decode(errors='replace')[:300]}")
    print(f"{GREEN}✔ borrado{RESET} {a.bucket}/{a.key}" if headers.get("x-deleted") == "true"
          else f"{DIM}{a.bucket}/{a.key} no existía (DELETE es idempotente){RESET}")


def cmd_ls(a: argparse.Namespace) -> None:
    objects, after = [], None
    while True:
        q = {"prefix": a.prefix, "limit": min(a.limit - len(objects), 1000)}
        if after:
            q["after"] = after
        page = CONN.json("GET", f"/buckets/{urllib.parse.quote(a.bucket)}/objects?{urllib.parse.urlencode(q)}")
        objects += page["objects"]
        if not page["truncated"] or len(objects) >= a.limit:
            break
        after = page["next_after"]
    if ARGS.json:
        return out_json(objects)
    print(table([[o["key"], fmt_bytes(o["size"]), o["content_type"] or "-", (o["updated_at"] or "")[:19],
                  ",".join(o["desired"])] for o in objects],
                ["CLAVE", "TAMAÑO", "TIPO", "MODIFICADO", "UBICACIÓN HRW"]))
    print(f"{DIM}{len(objects)} objeto(s) en {a.bucket}{RESET}")


def cmd_buckets(_: argparse.Namespace) -> None:
    data = CONN.json("GET", "/buckets")
    if ARGS.json:
        return out_json(data)
    print(table([[b["bucket"], str(b["objects"]), fmt_bytes(b["bytes"])] for b in data["buckets"]],
                ["BUCKET", "OBJETOS", "TAMAÑO"]))


def cmd_verify(a: argparse.Namespace) -> None:
    local = read_local(a.file)
    key = a.key or os.path.basename(a.file)
    status, headers, data = CONN.request("GET", obj_path(a.bucket, key))
    if status != 200:
        raise CliError(f"GET {a.bucket}/{key} → HTTP {status}")
    same = hashlib.sha256(local).hexdigest() == hashlib.sha256(data).hexdigest() == headers.get("x-checksum-sha256")
    if not same:
        raise CliError(f"{a.bucket}/{key} NO coincide con {a.file}")
    print(f"{GREEN}✔ {a.bucket}/{key} es idéntico a {a.file}{RESET} (sha256 {hashlib.sha256(local).hexdigest()[:16]}…,"
          f" datos de {headers.get('x-served-by')})")


def cmd_where(a: argparse.Namespace) -> None:
    q = urllib.parse.urlencode({"bucket": a.bucket, "key": a.key})
    data = CONN.json("GET", f"/cluster/locate?{q}")
    if ARGS.json:
        return out_json(data)
    print(f"{BOLD}{a.bucket}/{a.key}{RESET} · id {data['object_id']} · versión {data['latest_version'] or '-'}"
          + (f" {RED}(borrado){RESET}" if data["deleted"] else "") + f" · {len(data['chunks'])} bloque(s)")
    print("  ranking HRW: " + " > ".join(f"{r['node_id']}" for r in data["ranking"]))
    print(f"  deseados: {', '.join(data['desired'])} · responsables ahora: {', '.join(data['responsible'])}")
    rows = []
    for r in data["replicas"]:
        if not r["reachable"]:
            rows.append([r["node_id"], f"{RED}✖ no responde{RESET}", "-", "-"])
            continue
        has = (f"{GREEN}✔ copia completa{RESET}" if r["complete"] else
               f"{YELLOW}… versión vieja{RESET}" if r["version"] else f"{DIM}no la tiene{RESET}")
        rows.append([r["node_id"], has, r["version"] or "-", "sí" if r["responsible"] else "no"])
    print(table(rows, ["NODO", "COPIA", "VERSIÓN", "SE CONSIDERA RESPONSABLE"]))


def cmd_fill(a: argparse.Namespace) -> None:
    size = parse_size(a.size)
    started = time.time()
    for i in range(a.count):
        key = f"{a.prefix}{i:04d}.bin"
        data = os.urandom(size)
        status, _, raw = CONN.request("PUT", obj_path(a.bucket, key), data)
        if status not in (200, 201):
            raise CliError(f"PUT {key} → HTTP {status}: {raw[:200]!r}")
        print(f"\r{a.bucket}/{key} ({i + 1}/{a.count})", end="", flush=True)
    print(f"\n{GREEN}✔ {a.count} objeto(s) de {fmt_bytes(size)} en {time.time() - started:.1f} s{RESET}")


# ============================================================ reparación
def _reports(path: str, node: str | None) -> dict:
    q = f"?node={urllib.parse.quote(node)}" if node else ""
    return CONN.json("POST", f"{path}{q}", timeout=600)["reports"]


def cmd_repair(a: argparse.Namespace) -> None:
    reports = _reports("/cluster/repair", a.node)
    if ARGS.json:
        return out_json(reports)
    for node, r in sorted(reports.items()):
        if isinstance(r, str):
            print(f"  {node}: {RED}{r}{RESET}")
            continue
        flag = f"{GREEN}✔ al día{RESET}" if r["converged"] else f"{YELLOW}… pendiente{RESET}"
        print(f"  {BOLD}{node}{RESET} {flag} · registros {r['records']} · metadatos enviados {r['meta_pushed']}"
              f" recibidos {r['meta_pulled']} · bloques copiados {r['blobs_copied']} · entregados"
              f" {r['handed_off']} · basura {r['gc_superseded'] + r['gc_orphans']} · {r['duration_ms']} ms")


def cmd_scrub(a: argparse.Namespace) -> None:
    reports = _reports("/cluster/scrub", a.node)
    if ARGS.json:
        return out_json(reports)
    for node, r in sorted(reports.items()):
        if isinstance(r, str):
            print(f"  {node}: {RED}{r}{RESET}")
        else:
            bad = f"{RED}{len(r['corrupt'])} corrupto(s){RESET}" if r["corrupt"] else f"{GREEN}0 corruptos{RESET}"
            print(f"  {BOLD}{node}{RESET} {r['checked']} bloque(s) comprobados · {bad}")


def cmd_check(_: argparse.Namespace) -> None:
    data = CONN.json("GET", "/cluster/check")
    if ARGS.json:
        return out_json(data)
    mark = f"{GREEN}✔ CONVERGIDO{RESET}" if data["converged"] else f"{YELLOW}… NO CONVERGIDO{RESET}"
    print(f"{mark} · {data['explanation']}")
    for o in data["problems"][:15]:
        print(f"  {o['bucket']}/{o['key']}: {paint(STATE[o['state']])} · tienen {','.join(o['holders']) or '-'}"
              f" · deberían {','.join(o['responsible'])}")
    if data["unreachable"]:
        print(f"  {DIM}sin respuesta: {', '.join(sorted(data['unreachable']))}{RESET}")
    if not data["converged"]:
        sys.exit(2)


def wait_until(fn, timeout: float, what: str) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if fn():
                print(f"{GREEN}✔ {what}{RESET}")
                return
        except CliError:
            pass
        time.sleep(1)
        if sys.stdout.isatty():
            print(f"{DIM}… esperando a que {what} ({deadline - time.time():.0f} s){RESET}   ", end="\r", flush=True)
    raise CliError(f"Tiempo agotado ({timeout:.0f} s) esperando a que {what}")


def wait_members(count: int, timeout: float) -> None:
    def ok() -> bool:
        nodes = [n for n in CONN.json("GET", "/cluster/nodes")["nodes"] if n["membership"] != "DECOMMISSIONED"]
        return len(nodes) >= count and all(n["health"] == "HEALTHY" for n in nodes)
    wait_until(ok, timeout, f"haya {count} nodos HEALTHY")


def cmd_wait(a: argparse.Namespace) -> None:
    if a.what == "converged":
        wait_until(lambda: CONN.json("GET", "/cluster/check")["converged"], a.timeout, "el clúster converja")
    elif a.what == "members":
        wait_members(int(a.arg or 3), a.timeout)
    else:  # wait NODE ESTADO  (salud o membresía, vista desde el nodo que responde)
        state = (a.arg or "HEALTHY").upper()

        def ok() -> bool:
            n = next((x for x in CONN.json("GET", "/cluster/nodes")["nodes"] if x["node_id"] == a.what), None)
            return n is not None and state in (n["health"], n["membership"])
        wait_until(ok, a.timeout, f"{a.what} esté {state}")


# ================================================================ eventos
def format_event(e: dict) -> str:
    ts = (e.get("ts") or "")[11:19]
    color = RED if any(w in e["type"] for w in ("down", "corrupt", "unavailable", "rejected")) else \
        YELLOW if any(w in e["type"] for w in ("suspect", "fault", "drain")) else \
        GREEN if any(w in e["type"] for w in ("healthy", "copied", "handoff", "put", "joined")) else CYAN
    return f"{DIM}{ts}{RESET} {BOLD}{e['node']:<7}{RESET} {color}{e['type']:<18}{RESET} {e['message']}"


def cmd_events(a: argparse.Namespace) -> None:
    data = CONN.json("GET", f"/cluster/events?limit={a.n}")
    if ARGS.json and not a.follow:
        return out_json(data["items"])
    for e in data["items"]:
        print(format_event(e))
    if not a.follow:
        return
    cursors = CONN.json("GET", "/cluster/feed")["cursors"]
    try:
        while True:
            time.sleep(1)
            data = CONN.json("GET", "/cluster/feed?" + urllib.parse.urlencode({"cursors": json.dumps(cursors)}))
            cursors = data["cursors"]
            for item in data["items"]:
                if item["kind"] == "event":
                    print(format_event(item), flush=True)
                elif a.requests:
                    print(f"{DIM}{item['ts'][11:19]} {item['node']:<7} {item['op']:<6} {item.get('bucket')}/"
                          f"{item.get('key') or ''} → {item['status']} ({item['ms']} ms){RESET}", flush=True)
    except KeyboardInterrupt:
        print()


# ======================================================= fallos simulados
def cmd_partition(a: argparse.Namespace) -> None:
    groups = [[x for x in g.split(",") if x] for g in a.groups]
    data = CONN.json("POST", "/cluster/partition", {"groups": groups})
    if ARGS.json:
        return out_json(data)
    print(f"{YELLOW}✂ red partida:{RESET} " + "  |  ".join(", ".join(g) for g in data["groups"]))
    print(f"{DIM}cada grupo sólo puede hablar consigo mismo; deshazlo con: boveda heal{RESET}")


def cmd_isolate(a: argparse.Namespace) -> None:
    a.groups = [a.node]
    cmd_partition(a)


def cmd_heal(_: argparse.Namespace) -> None:
    data = CONN.json("POST", "/cluster/heal")
    print(f"{GREEN}✔ red normal otra vez en {', '.join(data['healed'])}{RESET}"
          + (f" {DIM}(sin respuesta: {', '.join(data['unreachable'])}){RESET}" if data["unreachable"] else ""))


def cmd_slow(a: argparse.Namespace) -> None:
    CONN.json("POST", "/cluster/faults", {"node": a.node, "delay_ms": a.ms})
    print(f"{YELLOW}🐢 {a.node}{RESET} responde con {a.ms} ms de retraso (0 = normal)")


def cmd_loss(a: argparse.Namespace) -> None:
    CONN.json("POST", "/cluster/faults", {"node": a.node, "loss": a.p})
    print(f"{YELLOW}{a.node}{RESET} pierde el {a.p:.0%} de los mensajes que envía (0 = normal)")


def cmd_corrupt(a: argparse.Namespace) -> None:
    body = {"bucket": a.bucket, "key": a.key}
    if a.node:
        body["node"] = a.node
    data = CONN.json("POST", "/cluster/chaos/corrupt", body)
    print(f"{RED}☠ corrompido{RESET} un bloque de {a.bucket}/{a.key} en {data['node']} · {data['next']}")


def cmd_orphan(a: argparse.Namespace) -> None:
    data = CONN.json("POST", "/cluster/chaos/orphan", {"node": a.node})
    print(f"bloque huérfano {data['blob_id']} creado en {data['node']}; la GC lo borra tras"
          f" {data['orphan_grace_s']:g} s")


# ============================================= modo local (sin Docker)
LOCAL = ROOT / ".boveda-local"


def _local_nodes() -> dict[str, dict]:
    out = {}
    if LOCAL.is_dir():
        for f in sorted(LOCAL.glob("*.json")):
            info = json.loads(f.read_text())
            info["running"] = _pid_alive(info.get("pid"))
            out[info["node_id"]] = info
    return out


def _pid_alive(pid: int | None) -> bool:
    if not pid:
        return False
    try:
        os.kill(pid, 0)
    except (OSError, SystemError):
        return False
    try:  # un proceso zombi ya terminó
        ps = ["ps", "-o", "stat=", "-p", str(pid)]
        state = subprocess.run(ps, capture_output=True, text=True, check=False).stdout
        return bool(state.strip()) and not state.strip().startswith("Z")
    except OSError:
        return True


_DEPS_OK: set[str] = set()


def _node_python() -> str:
    """Python con el que se lanzan los nodos locales; comprueba que tiene las dependencias."""
    python = os.environ.get("BOVEDA_PYTHON", sys.executable)
    if python not in _DEPS_OK:
        probe = subprocess.run([python, "-c", "import fastapi, httpx, uvicorn"], capture_output=True, check=False)
        if probe.returncode != 0:
            raise CliError(f"El Python que lanza los nodos ({python}) no tiene FastAPI/uvicorn/httpx. Instálalos"
                           f" con:\n    {shlex.quote(python)} -m pip install -r node/requirements.txt\n  o usa"
                           " otro Python: BOVEDA_PYTHON=/ruta/a/python ./boveda local up")
        _DEPS_OK.add(python)
    return python


def _local_spawn(node_id: str, port: int, seeds: list[str], weight: float = 1.0) -> dict:
    python = _node_python()
    LOCAL.mkdir(exist_ok=True)
    url = f"http://127.0.0.1:{port}"
    env = {**os.environ, "NODE_ID": node_id, "NODE_URL": url, "PUBLIC_URL": url, "SEEDS": ",".join(seeds),
           "NODE_WEIGHT": f"{weight:g}", "DATA_DIR": str(LOCAL / node_id), "DOCKER_ADMIN": "0",
           "LOCAL_STATE_DIR": str(LOCAL)}  # la interfaz también puede crear y parar nodos
    env.setdefault("REPAIR_DELAY_SECONDS", "10")
    env.setdefault("REPAIR_INTERVAL_SECONDS", "3")
    log = open(LOCAL / f"{node_id}.log", "ab")  # noqa: SIM115 - lo hereda el proceso hijo
    kwargs: dict = {"start_new_session": True} if os.name != "nt" else {
        "creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}  # type: ignore[attr-defined]
    proc = subprocess.Popen([python, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", str(port),
                             "--no-access-log"], cwd=ROOT / "node", env=env, stdout=log, stderr=log, **kwargs)
    info = {"node_id": node_id, "port": port, "url": url, "pid": proc.pid, "seeds": seeds, "weight": weight}
    (LOCAL / f"{node_id}.json").write_text(json.dumps(info))
    return info


def _local_wait_up(url: str, timeout: float = 20) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url + "/health", timeout=1):
                return
        except OSError:
            time.sleep(0.3)
    raise CliError(f"{url} no arrancó en {timeout:.0f} s: mira {LOCAL}/<nodo>.log (¿faltan dependencias?"
                   " pip install -r node/requirements.txt)")


def cmd_local(a: argparse.Namespace) -> None:
    nodes = _local_nodes()
    running = [n for n in nodes.values() if n["running"]]
    if a.action == "up":
        if running:
            raise CliError(f"Ya hay nodos locales en marcha ({', '.join(n['node_id'] for n in running)});"
                           " usa 'local add' o 'local down'")
        for i in range(1, a.count + 1):
            seeds = [] if i == 1 else ["http://127.0.0.1:9001"]
            info = _local_spawn(f"node{i}", 9000 + i, seeds)
            print(f"{GREEN}+ {info['node_id']}{RESET} {info['url']} (pid {info['pid']})")
            if i == 1:
                _local_wait_up(info["url"])
        for info in _local_nodes().values():
            _local_wait_up(info["url"])
        CONN.current = None
        wait_members(a.count, 60)
        print(f"{GREEN}{BOLD}✔ {a.count} nodos locales en marcha.{RESET} Interfaz: http://127.0.0.1:9001/ui")
    elif a.action == "add":
        _local_add(a.count, a.weight)
    elif a.action == "ps":
        print(table([[n["node_id"], n["url"], str(n["pid"]),
                      f"{GREEN}en marcha{RESET}" if n["running"] else f"{RED}parado{RESET}"]
                     for n in nodes.values()], ["NODO", "URL", "PID", "PROCESO"]))
    elif a.action == "down":
        import signal
        for n in running:
            os.kill(n["pid"], signal.SIGTERM)
            if hasattr(signal, "SIGCONT"):  # un proceso congelado no atiende el SIGTERM hasta despertar
                os.kill(n["pid"], signal.SIGCONT)
        time.sleep(0.5)
        if not a.keep_data and LOCAL.is_dir():
            shutil.rmtree(LOCAL)
        print(f"{GREEN}✔ {len(running)} nodo(s) local(es) parados{RESET}"
              + ("" if a.keep_data else " y datos borrados"))
    else:
        _local_proc(a.node, a.action)


def _local_add(count: int, weight: float) -> list[dict]:
    nodes = _local_nodes()
    used = {n["port"] for n in nodes.values()}
    seeds = [n["url"] for n in nodes.values() if n["running"]][:3]
    if not seeds:
        raise CliError("No hay nodos locales vivos que sirvan de semilla: ./boveda local up")
    created = []
    for _ in range(count):
        k = 1
        while 9000 + k in used or f"node{k}" in nodes:
            k += 1
        info = _local_spawn(f"node{k}", 9000 + k, seeds, weight)
        used.add(info["port"])
        nodes[info["node_id"]] = info
        _local_wait_up(info["url"])
        print(f"{GREEN}+ {info['node_id']}{RESET} {info['url']} (proceso local {info['pid']}); se une por gossip")
        created.append(info)
    return created


def _local_mode() -> bool:
    """¿El clúster con el que hablamos es el del modo local (procesos de esta máquina)?"""
    return any(n["running"] for n in _local_nodes().values())


def _local_proc(node: str | None, action: str) -> None:
    import signal
    nodes = _local_nodes()
    if not node or node not in nodes:
        raise CliError(f"Nodo local desconocido: {node} ({', '.join(nodes) or 'ninguno'})")
    n = nodes[node]
    if action == "restart":
        if n["running"]:
            _local_proc(node, "stop")
            for _ in range(50):
                if not _pid_alive(n["pid"]):
                    break
                time.sleep(0.1)
        action = "start"
    if action == "start":
        if n["running"]:
            raise CliError(f"{node} ya está en marcha")
        info = _local_spawn(n["node_id"], n["port"], n["seeds"], n.get("weight", 1.0))
        _local_wait_up(info["url"])
        print(f"{GREEN}✔ {node}{RESET} arrancado otra vez sobre su disco (pid {info['pid']})")
        return
    if not n["running"]:
        raise CliError(f"{node} no está en marcha")
    sig = {"stop": signal.SIGTERM, "kill": getattr(signal, "SIGKILL", signal.SIGTERM),
           "pause": getattr(signal, "SIGSTOP", None), "unpause": getattr(signal, "SIGCONT", None)}[action]
    if sig is None:
        raise CliError(f"'{action}' no está disponible en este sistema operativo")
    os.kill(n["pid"], sig)
    print(f"{GREEN}✔ {node}{RESET}: {action} (proceso local {n['pid']})")


# ================================================================ guiones
VAR_RE = re.compile(r"\$(NAME|BUCKET|\d)")
GLOBAL_OPTS = {"--node": 1, "--via": 1, "--bucket": 1, "-b": 1, "--json": 0}


def _skip_globals(tokens: list[str]) -> list[str]:
    """Quita las opciones globales del principio: ['-b', 'x', 'put', ...] -> ['put', ...]."""
    i = 0
    while i < len(tokens) and tokens[i] in GLOBAL_OPTS:
        i += 1 + GLOBAL_OPTS[tokens[i]]
    return tokens[i:]


def cmd_run(a: argparse.Namespace) -> None:
    """Ejecuta en orden las acciones de un guion (ver escenarios/*.txt).

        # comentario            línea ignorada
        echo TEXTO              título en pantalla
        put $1 fotos/$NAME      cualquier comando de esta CLI (sin "./boveda")
        !docker ps              comando de terminal (en la carpeta del proyecto)
        sleep 5                 esperar 5 segundos
        pause                   esperar ENTER (se omite con --yes)
        -COMANDO                si falla, el guion sigue
        ?COMANDO                se espera que FALLE (p. ej. escribir sin quórum)
    Variables: $1..$9 (argumentos tras el guion), $NAME (nombre del fichero $1), $BUCKET.
    """
    try:
        lines = Path(a.script).read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        raise CliError(f"No existe el guion {a.script} (mira la carpeta escenarios/)") from None
    steps = [(n, line.strip()) for n, line in enumerate(lines, 1) if line.strip() and not line.strip().startswith("#")]
    real = [os.path.abspath(p) if os.path.exists(p) else p for p in a.params]

    def expand(text: str, lineno: int, display: bool = False, quote: bool = False) -> str:
        params = a.params if display else real

        def repl(m: re.Match) -> str:
            name = m.group(1)
            if name == "BUCKET":
                value = a.bucket
            elif name == "NAME":
                value = os.path.basename(params[0]) if params else ""
            elif name == "0":
                value = a.script
            elif int(name) <= len(params):
                value = params[int(name) - 1]
            else:
                raise CliError(f"{a.script}:{lineno}: el guion usa ${name} pero no se pasó ese argumento")
            return shlex.quote(value) if quote else value
        return VAR_RE.sub(repl, text)

    parser = build_parser()
    commands = set(next(x for x in parser._actions if isinstance(x, argparse._SubParsersAction)).choices)

    def split_mode(raw: str) -> tuple[str, str]:
        """'?LINEA' = se espera que falle; '-COMANDO' (pegado) = si falla se sigue."""
        if raw.startswith("?"):
            return "?", raw[1:].strip()
        if raw.startswith("-") and not raw.startswith("--") and (
                raw[1:].lstrip().startswith("!") or raw[1:].split(" ", 1)[0] in commands):
            return "-", raw[1:].strip()
        return "", raw

    for lineno, raw in steps:  # comprobar ficheros locales ANTES de tocar nada
        line = split_mode(raw)[1]
        if line.startswith("!") or line.split(" ", 1)[0] in ("echo", "sleep", "pause"):
            continue
        tokens = _skip_globals(shlex.split(line))
        if len(tokens) >= 2 and tokens[0] in ("put", "verify") and not tokens[1].startswith("-"):
            path = expand(tokens[1], lineno, display=True)
            if not os.path.isfile(path):
                raise SystemExit(f"{missing_file_message(path)}\n  ({a.script}:{lineno}) · no se ha ejecutado nada")

    global CONN
    total = sum(1 for _, raw in steps if not raw.startswith("echo"))
    idx, failures, started = 0, 0, time.time()
    print(f"{BOLD}▶ {a.script}{RESET} ({total} acciones)", flush=True)
    for lineno, raw in steps:
        mode, line = split_mode(raw)
        word, _, rest = line.partition(" ")
        if word == "echo":
            print(f"\n{BOLD}{BLUE}{expand(rest, lineno, display=True)}{RESET}", flush=True)
            continue
        idx += 1
        print(f"{DIM}[{idx}/{total}]{RESET} {YELLOW}$ {expand(line, lineno, display=True)}{RESET}", flush=True)
        ok = True
        if word == "sleep":
            time.sleep(float(rest or 1))
        elif word == "pause" and not rest:
            if not a.yes:
                input(f"{DIM}[ENTER para continuar]{RESET} ")
        elif line.startswith("!"):
            shell_cmd = expand(line[1:].strip(), lineno, quote=True)
            ok = subprocess.run(shell_cmd, shell=True, cwd=ROOT, check=False).returncode == 0
        else:
            tokens = [expand(t, lineno) for t in shlex.split(line)]
            try:
                sub = parser.parse_args(["--bucket", a.bucket, *tokens] if a.bucket != "default" else tokens)
                if sub.cmd == "run":
                    raise CliError("no se puede usar 'run' dentro de un guion")
                saved = CONN
                if sub.via or (sub.node and sub.node != ARGS.node):
                    CONN = Conn(sub.node or ARGS.node, sub.via)
                try:
                    sub.fn(sub)
                finally:
                    CONN = saved
            except SystemExit as exc:
                ok = exc.code in (None, 0)
                if isinstance(exc.code, str):
                    print(exc.code, file=sys.stderr)
        sys.stdout.flush()
        if mode == "?":
            print(f"{GREEN}✔ falló, como se esperaba{RESET}" if not ok else f"{RED}✘ debía fallar y no falló{RESET}")
            ok = not ok
        if not ok:
            if mode == "-":
                print(f"{DIM}(falló, pero la línea empieza por '-': se continúa){RESET}")
                continue
            failures += 1
            print(f"{RED}✘ falló la acción {idx} ({a.script}:{lineno}){RESET}")
            if not a.keep_going:
                raise SystemExit(1)
    color = GREEN if failures == 0 else RED
    print(f"\n{color}{BOLD}■ {a.script}: {total - failures}/{total} acciones correctas en"
          f" {time.time() - started:.0f} s{RESET}")
    if failures:
        raise SystemExit(1)


# ================================================================ parser
HELP = """
comandos (./boveda COMANDO -h para ver sus opciones):

  clúster      up [--nodes N] · down [--keep-data] · status · nodes · watch · ui · config · logs NODO
  nodos        add [--count K] [--id ID] [--weight W] · stop|start|kill|pause|unpause|restart NODO
               remove NODO [--wipe] [--forget] · drain|activate|forget NODO · weight NODO W · join URL
  objetos      put FICHERO [CLAVE] · put --text TEXTO CLAVE · get CLAVE [SALIDA] · head CLAVE · rm CLAVE
               ls [PREFIJO] · buckets · verify FICHERO [CLAVE] · where CLAVE · fill N [--size 10KB]
  reparación   repair [NODO] · scrub [NODO] · check · wait converged|members N|NODO ESTADO
  observar     events [N] [-f] [--requests] · status · watch
  fallos       partition G1 G2 … (ej. node1,node2 node3,node4) · isolate NODO · heal
               slow NODO MS · loss NODO P · corrupt CLAVE [NODO] · orphan NODO
  sin Docker   local up [-n N] · local add [-c K] · local ps · local stop|start|kill|pause|unpause NODO
               local down [--keep-data]
  guiones      run escenarios/FICHERO.txt [ARGS…] [--yes] [--keep-going]

opciones globales: --node URL (o BOVEDA_NODES=url1,url2) · --via NODO (coordinador concreto)
                   --bucket B (o BOVEDA_BUCKET) · --json
"""


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="boveda", description="Consola de Bóveda (almacén de objetos distribuido)",
                                formatter_class=argparse.RawDescriptionHelpFormatter, epilog=HELP)
    p.add_argument("--node", default=os.environ.get("BOVEDA_URL"), help="URL de un nodo (si no, busca uno vivo)")
    p.add_argument("--via", help="usar ESE nodo como coordinador (p. ej. node3)")
    p.add_argument("--bucket", "-b", default=os.environ.get("BOVEDA_BUCKET", "default"))
    p.add_argument("--json", action="store_true", help="salida JSON sin formato")
    sub = p.add_subparsers(dest="cmd", required=True, metavar="COMANDO")

    def add(name: str, fn, help_: str, *aliases: str) -> argparse.ArgumentParser:
        sp = sub.add_parser(name, help=help_, aliases=list(aliases))
        sp.set_defaults(fn=fn)
        return sp

    sp = add("up", cmd_up, "levantar el clúster con docker compose")
    sp.add_argument("--nodes", "-n", type=int, default=3, help="número total de nodos (mínimo 3)")
    sp.add_argument("--no-build", action="store_true")
    sp = add("down", cmd_down, "apagar todos los nodos (y borrar sus datos)")
    sp.add_argument("--keep-data", action="store_true")
    add("status", cmd_status, "estado completo: nodos, salud, réplicas, eventos")
    add("nodes", cmd_nodes, "tabla de nodos")
    sp = add("watch", cmd_watch, "status que se refresca solo")
    sp.add_argument("--interval", type=float, default=2)
    add("ui", cmd_ui, "abrir la interfaz web")
    add("config", cmd_config, "parámetros del clúster (N, W, R, tiempos)")
    sp = add("logs", cmd_logs, "logs de un nodo (docker logs)")
    sp.add_argument("node")
    sp.add_argument("--follow", "-f", action="store_true")
    sp.add_argument("--tail", type=int, default=100)

    sp = add("add", cmd_add, "crear nodos nuevos (Docker)", "add-node")
    sp.add_argument("--count", "-c", type=int, default=1)
    sp.add_argument("--id", help="nombre del nodo (por defecto nodeK)")
    sp.add_argument("--weight", "-w", type=float, default=1.0)
    sp.add_argument("--wait", action="store_true", help="esperar a que se unan")
    for action, text in [("stop", "parar un nodo (SIGTERM)"), ("start", "arrancar un nodo parado"),
                         ("kill", "matar un nodo (SIGKILL)"), ("pause", "congelar un nodo"),
                         ("unpause", "descongelar"), ("restart", "reiniciar"),
                         ("drain", "vaciar un nodo antes de retirarlo"), ("activate", "volver a ACTIVE"),
                         ("forget", "dar por perdido un nodo y re-replicar ya")]:
        add(action, node_action(action), text).add_argument("node")
    sp = add("weight", cmd_weight, "cambiar el peso (capacidad) de un nodo")
    sp.add_argument("node")
    sp.add_argument("weight", type=float)
    sp = add("remove", cmd_remove, "eliminar el contenedor de un nodo", "rm-node")
    sp.add_argument("node")
    sp.add_argument("--wipe", action="store_true", help="borrar también su disco")
    sp.add_argument("--forget", action="store_true", help="y retirarlo de la membresía")
    sp = add("join", cmd_join, "unir a mano un nodo arrancado fuera de Docker")
    sp.add_argument("url")

    sp = add("put", cmd_put, "subir un fichero (o --text)")
    sp.add_argument("file", nargs="?")
    sp.add_argument("key", nargs="?")
    sp.add_argument("--text", "-t")
    sp.add_argument("--content-type")
    sp.add_argument("--meta", action="append", help="metadato k=v (repetible)")
    sp = add("get", cmd_get, "descargar un objeto")
    sp.add_argument("key")
    sp.add_argument("out", nargs="?")
    sp = add("head", cmd_head, "metadatos de un objeto")
    sp.add_argument("key")
    sp = add("rm", cmd_rm, "borrar un objeto", "delete")
    sp.add_argument("key")
    sp = add("ls", cmd_ls, "listar objetos de un bucket")
    sp.add_argument("prefix", nargs="?", default="")
    sp.add_argument("--limit", type=int, default=1000)
    add("buckets", cmd_buckets, "listar buckets")
    sp = add("verify", cmd_verify, "comprobar que el objeto es idéntico a un fichero local")
    sp.add_argument("file")
    sp.add_argument("key", nargs="?")
    sp = add("where", cmd_where, "dónde está (y dónde debería estar) un objeto", "locate")
    sp.add_argument("key")
    sp = add("fill", cmd_fill, "crear N objetos de prueba")
    sp.add_argument("count", type=int)
    sp.add_argument("--size", default="4KB")
    sp.add_argument("--prefix", default="relleno/")

    sp = add("repair", cmd_repair, "lanzar un ciclo de reparación ya")
    sp.add_argument("node", nargs="?")
    sp = add("scrub", cmd_scrub, "comprobar los checksums de todo el disco")
    sp.add_argument("node", nargs="?")
    add("check", cmd_check, "¿todas las réplicas en su sitio? (código 2 si no)")
    sp = add("wait", cmd_wait, "esperar: converged | members N | NODO ESTADO")
    sp.add_argument("what")
    sp.add_argument("arg", nargs="?")
    sp.add_argument("--timeout", type=float, default=120)
    sp = add("events", cmd_events, "eventos del clúster")
    sp.add_argument("n", nargs="?", type=int, default=30)
    sp.add_argument("--follow", "-f", action="store_true")
    sp.add_argument("--requests", action="store_true", help="con -f, mostrar también las peticiones")

    sp = add("partition", cmd_partition, "partir la red en grupos")
    sp.add_argument("groups", nargs="+", help="grupos separados por espacios; nodos por comas")
    sp = add("isolate", cmd_isolate, "aislar un nodo del resto")
    sp.add_argument("node")
    add("heal", cmd_heal, "quitar todos los fallos simulados")
    sp = add("slow", cmd_slow, "hacer lento un nodo")
    sp.add_argument("node")
    sp.add_argument("ms", type=int)
    sp = add("loss", cmd_loss, "pérdida de mensajes en un nodo")
    sp.add_argument("node")
    sp.add_argument("p", type=float)
    sp = add("corrupt", cmd_corrupt, "corromper una copia de un objeto")
    sp.add_argument("key")
    sp.add_argument("node", nargs="?")
    sp = add("orphan", cmd_orphan, "crear un bloque huérfano (demo de GC)")
    sp.add_argument("node")

    sp = add("local", cmd_local, "nodos como procesos locales, sin Docker")
    sp.add_argument("action", choices=["up", "add", "ps", "down", "stop", "start", "kill", "pause", "unpause",
                                       "restart"])
    sp.add_argument("node", nargs="?")
    sp.add_argument("--count", "-n", "-c", type=int, default=3)
    sp.add_argument("--weight", "-w", type=float, default=1.0)
    sp.add_argument("--keep-data", action="store_true")

    sp = add("run", cmd_run, "ejecutar un guion de escenarios/")
    sp.add_argument("script")
    sp.add_argument("params", nargs="*")
    sp.add_argument("--yes", "-y", action="store_true", help="no parar en las líneas 'pause'")
    sp.add_argument("--keep-going", "-k", action="store_true", help="seguir aunque falle una acción")
    sp = add("help", lambda _: build_parser().print_help(), "esta ayuda")
    return p


def main(argv: list[str] | None = None) -> None:
    global CONN, ARGS
    argv = sys.argv[1:] if argv is None else argv
    if not argv:
        argv = ["help"]
    ARGS = build_parser().parse_args(argv)
    CONN = Conn(ARGS.node, ARGS.via, quiet=ARGS.json)
    try:
        ARGS.fn(ARGS)
    except KeyboardInterrupt:
        raise SystemExit(130) from None


if __name__ == "__main__":
    main()
