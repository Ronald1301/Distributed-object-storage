# P16 — Bóveda: almacén distribuido de objetos

Bóveda es un almacén distribuido de objetos (`bucket + clave → bytes + metadatos`) formado por
**nodos iguales**. Cada nodo:

- atiende peticiones;
- guarda bloques en su disco;
- guarda una réplica de los metadatos que le tocan;
- vigila a los demás y repara sus propias copias.

No hay gateway, ni base de datos central, ni líder, ni Ray: **ningún componente es un punto
único de fallo**.

Funciones principales:

- **Replicación** N=3 con quórums W=2/R=2 (configurables). El PUT se confirma cuando el objeto
  está con `fsync` en W nodos.
- **Ubicación** con rendezvous hashing ponderado (HRW): los nodos se añaden y se quitan en
  caliente y sólo se mueve lo necesario.
- **Integridad:** SHA-256 por bloque al escribir, al leer y en el *scrub* periódico. Una copia
  corrupta nunca se sirve y se repone sola.
- **Fallos:** detector por heartbeats, membresía por gossip, sloppy quorum, hinted handoff,
  read-repair, anti-entropía y re-replicación tras una caída.
- **Versiones** con reloj lógico híbrido (HLC). Gana la última escritura, de forma
  determinista en todos los nodos.
- **Manejo completo desde la consola** (`./boveda`) y una interfaz web en vivo (`/ui`) para
  **crear y parar nodos**, operar con objetos y lanzar **ejemplos explicados**.

| Documento | Para qué |
|---|---|
| [`docs/fase2/GUIA_CLI.md`](docs/fase2/GUIA_CLI.md) | **Cómo usarlo todo desde la consola:** crear nodos, peticiones, provocar fallos, observar, guiones, recetas |
| [`docs/fase2/diseno.md`](docs/fase2/diseno.md) | Diseño y justificación, respuesta a los puntos del enunciado |
| [`docs/fase2/INFORME_ARQUITECTURA.md`](docs/fase2/INFORME_ARQUITECTURA.md) | Informe de arquitectura y evidencia de escenarios con dos fallos |
| [`docs/ORIENTACION.md`](docs/ORIENTACION.md) | Enunciado oficial |
| [`docs/fase1/`](docs/fase1/) | Fase 1 (prototipo con Ray), como referencia histórica |

## Arranque rápido

Con Docker Desktop abierto:

```bash
REPAIR_DELAY_SECONDS=10 REPAIR_INTERVAL_SECONDS=3 ./boveda up --nodes 5
```

Para la prueba de tolerancia a dos fallos, usa al menos siete nodos y quórums N=5, W=3, R=3:

```bash
REPLICATION_FACTOR=5 WRITE_QUORUM=3 READ_QUORUM=3 \
REPAIR_DELAY_SECONDS=10 REPAIR_INTERVAL_SECONDS=3 ./boveda up --nodes 7
```

```bash
./boveda status
```

```bash
./boveda put README.md docs/readme.md && ./boveda get docs/readme.md
```

```bash
./boveda kill node2 && ./boveda status        # todo sigue funcionando
```

```bash
./boveda add --count 3 --wait                 # 3 nodos más en caliente
```

```bash
./boveda ui                                   # interfaz web en http://localhost:9001/ui
```

```bash
./boveda down
```

Sin Docker, con procesos locales:

```bash
python3 -m venv .venv && .venv/bin/python -m pip install -r node/requirements.txt
```

```bash
./boveda local up -n 5
```

En Windows se usa `.\boveda.cmd` en lugar de `./boveda`. La referencia completa está en la
[guía de la consola](docs/fase2/GUIA_CLI.md).

## Ramas y versiones

| Rama | Qué contiene |
|---|---|
| `main` | **Bóveda**: versión final; PR #68 integrado |
| `native-v2` | Rama de integración conservada; no es destino de nuevos cambios de Bóveda |
| `feat/native-v2-boveda` | Rama fuente de Agustín; su trabajo se integró mediante el PR #68 |
| `merge/boveda-to-main` | Rama remota del PR #68, ya integrado; su copia local se eliminó |
| `native-v1` | Línea base anterior: gateway FastAPI + PostgreSQL + HRW. Congelada (tag `baseline-postgres-2026-11`) |
| `ray-prototype` | Prototipo de la Fase 1 con Ray (`ray_proto/`), para la comparación |

## Contrato que ofrece el sistema

| Pregunta | Respuesta |
|---|---|
| ¿Cuándo es durable un PUT? | Con 2xx: bloques con SHA-256 verificado y registro de metadatos con `fsync` en ≥ W nodos distintos. Si no se llega a W: 503 y no se publica nada |
| ¿Qué devuelve un GET? | La versión de sello mayor entre R réplicas de metadatos; cada bloque se verifica antes de enviarlo |
| ¿Qué pasa si se cae un nodo? | Cualquier otro atiende; se escribe en el siguiente de la lista HRW; pasado `REPAIR_DELAY` se re-crean sus copias |
| ¿Y con dos escrituras a la vez? | Gana la de sello HLC mayor en todas las réplicas (last-writer-wins) |
| ¿Y con una partición? | Cada lado con ≥ W nodos sigue aceptando escrituras; al curar, todas las réplicas convergen |

## Estructura

```text
node/app/                  código del nodo (todos los nodos ejecutan lo mismo)
  coordinator.py           PUT/GET/HEAD/DELETE/LIST: ubicación, troceado, quórums, read-repair
  placement.py             rendezvous hashing ponderado (HRW)
  membership.py            membresía por gossip + detector de fallos por heartbeats
  hlc.py                   reloj lógico híbrido (orden de versiones)
  repair.py                anti-entropía, re-replicación, entrega, GC, drenado, scrub
  blob_store.py            bloques en disco: SHA-256, tmp + fsync + rename atómico
  meta_store.py            réplica local de metadatos (SQLite)
  rpc.py, local_ops.py     protocolo entre nodos
  api_objects.py           API HTTP de objetos
  api_cluster.py           administración: nodos, fallos, reparación, estado
  api_internal.py          API entre nodos (/internal)
  faults.py                inyección de fallos de red para pruebas
  docker_admin.py          crear y parar nodos con la API de Docker (sólo infraestructura)
  local_admin.py           lo mismo con procesos de esta máquina, sin Docker
  static/ui.html           interfaz web en vivo (/ui)
  static/ejemplos.js       ejemplos ejecutables de la interfaz
node/tests/                tests unitarios y de escenarios (clúster virtual de 3 a 10 nodos)
node/tools/                simulación comparativa de estrategias de ubicación
scripts/boveda.py          consola (sólo biblioteca estándar); atajos ./boveda y boveda.cmd
escenarios/                guiones de situaciones para ./boveda run
tests/e2e_test.py          prueba de extremo a extremo contra un clúster real
docker-compose.yml         3 nodos iniciales; el resto se crea con ./boveda add
docs/fase2/                guía de consola, diseño e informe de arquitectura de la versión final
```

## Tests

```bash
cd node && python3 -m unittest discover -s tests -t .
```

```bash
python3 tests/e2e_test.py        # con un clúster de ≥ 4 nodos levantado
```

```bash
./boveda run escenarios/demo-completa.txt
```

---

<!-- ai_use:start -->
## ai_use — Declaración de uso de inteligencia artificial

- **Herramientas registradas:** OpenAI Codex y Claude Code (Anthropic).
- **Uso de Codex:** explorar el repositorio, preparar y revisar cambios de código, diagnosticar
  fallos de pruebas, ejecutar y registrar validaciones, redactar y mantener documentación, y
  preparar guiones de experimentación (versiones anteriores y Fase 1).
- **Uso de Claude Code:** en la versión final (Bóveda), redactar y probar código del nodo, la
  consola, la interfaz web, los tests y los guiones de escenarios, y la documentación de
  `docs/fase2/`.
- **Decisiones y responsabilidad:** las decisiones de diseño distribuido y la aceptación de
  cambios corresponden a Ronald y Agustín. El equipo revisa las propuestas y responde por el
  código y los documentos integrados.
- **Resultados:** los informes experimentales deben reflejar sólo ejecuciones observadas; la
  asistencia de IA no sustituye la ejecución ni la revisión de la evidencia.
- **Alcance de esta declaración:** registra el uso de Codex y Claude Code visible en el trabajo
  del repo. Cada integrante debe añadir otras herramientas que haya usado antes de la entrega.

<!-- ai_use:end -->

## Enunciado inicial del proyecto

# 🥈 P16 — Almacenamiento distribuido de objetos

Una arquitectura posible:

```text
             ┌──────────┐
             │ Cliente  │
             └────┬─────┘
                  │
             ┌────▼─────┐
             │  Server  │
             └────┬─────┘
                  │
        ┌─────────┼─────────┐
        │         │         │
   ┌────▼───┐ ┌───▼────┐ ┌──▼─────┐
   │ Nodo 1 │ │ Nodo 2 │ │ Nodo 3 │
   └────────┘ └────────┘ └────────┘
```

Metodos a implementar primero:

```text
PUT
GET
DELETE
LIST
```

Propiedades a cumplir:

- Replicación.
- Hashing/ubicación.
- Checksums.
- Fallo de nodos.
- Recuperación.
- Reconciliación.

Esto permite empezar con algo sencillo y añadir progresivamente los conceptos de distribución.

---
