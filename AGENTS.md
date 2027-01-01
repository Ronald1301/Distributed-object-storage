# AGENTS.md

Guía para agentes de código (Codex, Claude Code, etc.) que trabajen en este repositorio.

## Qué es este proyecto

Almacén de objetos distribuido (proyecto de Sistemas Distribuidos).
Bóveda está integrada en `main` desde el PR #68: nodos iguales, sin gateway central,
sin PostgreSQL y sin dependencias de ejecución ajenas para las decisiones distribuidas.

- `node/app/`: el código de cada nodo (todos ejecutan lo mismo). API pública, coordinador de
  peticiones, HRW, membresía por gossip, detector de fallos, HLC, reparación, bloques
  (`blob_store`), metadatos locales en SQLite, inyección de fallos e interfaz web en `/ui`.
- `node/tests/`: tests unitarios y de escenarios con un clúster virtual en memoria
  (`harness.py`).
- `scripts/boveda.py`: la consola (sólo biblioteca estándar); atajos `./boveda` y `boveda.cmd`.
- `tests/e2e_test.py`: prueba de extremo a extremo contra un clúster real.
- `escenarios/`: guiones para `./boveda run`.
- `docs/fase2/`: `GUIA_CLI.md` (manejo por consola) y `diseno.md` (diseño y justificación).
  `docs/ORIENTACION.md` es el enunciado oficial. `docs/DISENO.md`, `COMANDOS.md`, `DEMO.md`,
  `INFORME_TECNICO.md` y `MANUAL_USUARIO.md` describen la versión anterior (`native-v1`).
- `docker-compose.yml`: 3 nodos iniciales; el resto se crea en caliente con `./boveda add`.

En las ramas `native-v1` y `ray-prototype` la estructura es la anterior (`gateway/`,
`storage-node/`, `ray_proto/`).

## Ramas y versiones (importante)

El repositorio conserva ramas de referencia y ramas de trabajo. Comprueba en qué rama estás
antes de editar. El PR #68 ya integró Bóveda en `main`.

| Rama | Qué es | Reglas |
|---|---|---|
| `main` | Versión final Bóveda; PR #68 integrado. Destino público de la entrega. | Recibe cambios por PR con revisión. |
| `native-v1` | Línea base histórica (gateway FastAPI + PostgreSQL + HRW), tag `baseline-postgres-2026-11`. | Congelada; referencia de comparación, sin funcionalidades nuevas. |
| `ray-prototype` | Versión histórica Ray de la Fase 1; su estado entregado está integrado en `main`. | Rama de referencia. Código en `ray_proto/`, documentos en `docs/fase1/`. |
| `native-v2` | Rama de integración conservada; Bóveda ya se integró a `main` mediante el PR #68. | No es destino de nuevos cambios de Bóveda. |
| `feat/native-v2-boveda` | Rama fuente de Bóveda, desarrollada por Agustín; su PR #68 está integrado. | Referencia del trabajo fuente ya integrado. |
| `merge/boveda-to-main` | Rama de integración del PR #68; existe en `origin`, pero fue borrada del checkout local tras el merge. | No continuar trabajo aquí. |

Los cambios nuevos de Bóveda se proponen desde ramas de tarea hacia `main` mediante PR.
Las ramas `native-v1` y `ray-prototype` se mantienen separadas como referencias históricas.

## Restricciones del curso (no negociables)

- La versión Bóveda de `main` no usa componentes externos para tomar decisiones distribuidas. `ray-prototype` es una rama histórica independiente de Fase 1.
- **No introduzcas tecnologías que automaticen o simplifiquen decisiones de diseño distribuido** (coordinación, elección de líder, consenso, descubrimiento, orden de versiones, exclusión mutua) sin que el profesor lo haya confirmado por escrito. Ante la duda: no lo añadas, descríbelo en el PR y pregunta a Ronald, que consulta al profesor. Sin respuesta, se asume que no está permitido.
- **PostgreSQL:** Bóveda no lo usa. No lo añadas como estado central ni como mecanismo de replicación.
- **Sin puntos únicos de fallo en la entrega final:** no introduzcas un gateway, líder o coordinador único en Bóveda.
- La rama histórica `ray-prototype` conserva sus propios procedimientos y dependencias; no los traslades al código de Bóveda.
- No abras issues ni PRs en `matcom/distributed-systems-2026`, ni envíes mensajes al profesor: lo hace Ronald.
- Documenta qué hace cada componente y qué responsabilidades implementa la aplicación.
- Si usas IA para generar código o documentos, mantén al día el bloque `ai_use` del repo.

Antes de cambiar nada, lee `README.md` y `docs/fase2/diseno.md` (en `native-v1`,
`docs/DISENO.md`). Visión general del plan y fechas: `PIPELINE.md`. Si algo de esta guía no
coincide con el repo, manda el repo y corrige este archivo.

## Comandos (Bóveda en `main`)

```bash
# Tests unitarios y de escenarios (≈1 min; requieren pip install -r node/requirements.txt)
cd node && python3 -m unittest discover -s tests -t .

# Lint
ruff check node scripts tests

# Levantar con Docker (3 nodos de compose + los que falten) o con procesos locales
REPAIR_DELAY_SECONDS=10 REPAIR_INTERVAL_SECONDS=3 ./boveda up --nodes 5
REPAIR_DELAY_SECONDS=10 REPAIR_INTERVAL_SECONDS=3 ./boveda local up -n 5

# E2E (requiere un clúster de ≥ 4 nodos levantado)
python3 tests/e2e_test.py

# Apagar y limpiar (también los nodos creados en caliente)
./boveda down            # o ./boveda local down
```

Todos los comandos de la consola están en `docs/fase2/GUIA_CLI.md`. Si añades una operación al
nodo, añádela también a la consola, a la interfaz y a la guía.

### Comandos de `native-v1`

```bash
cd gateway && python -m unittest discover -s tests -t .
REPAIR_DELAY_SECONDS=10 RECONCILE_INTERVAL_SECONDS=3 docker compose up -d --build --wait
python3 tests/e2e_test.py
docker compose --profile scale down -v
```

### Entorno y comprobaciones de `ray-prototype`

El prototipo vive en la rama `ray-prototype`, usa el paquete `ray_proto/` y no expone la
API HTTP ni la UI nativa. Crea un entorno virtual e instala Ray antes de ejecutar sus
pruebas o experimentos. Las instrucciones completas y específicas para PowerShell/Linux
están en el README.

```bash
python -m pip install "ray==2.60.0"
python -m unittest discover -s ray_proto/tests -p 'test_*.py'
python -m unittest ray_proto.tests.e2e_test
python -m ray_proto.experiments.driver_operations all --output docs/fase1/evidencia/r6
```

Los experimentos locales usan un único nodo Ray. No describas esa ejecución como prueba de
fallo de máquina o de separación física entre réplicas.

## Reglas de trabajo

1. **Una tarea = una rama = un PR.** Ramas de trabajo: `feat/<n>-<slug>`, `fix/<n>-<slug>`, `docs/<n>-<slug>`, `test/<n>-<slug>`, `ci/<n>-<slug>` (`<n>` = número de issue).
2. **Nunca hagas push directo a `main` ni a las ramas de versión.** Todo entra por PR con 1 aprobación del compañero (hay CODEOWNERS).
3. El PR debe rellenar la plantilla: qué cambia, cómo se probó, issue relacionado (`Closes #N`).
4. Commits pequeños, en imperativo y con el número de issue: `Añade tests de blob_store (#5)`.
5. Antes de abrir el PR: lint y tests unitarios en verde. Si tocas gateway, storage node o compose, corre también el e2e.
6. No mezcles tareas: no refactorices código ajeno a la tarea. Si ves un problema fuera de alcance, descríbelo en el PR.
7. No modifiques `docs/ORIENTACION.md` (enunciado oficial).

## Convenciones de código

- Python, **sólo librería estándar en los tests** (`unittest`, sin pytest) y en `tests/stress_test.py`.
- Lint con `ruff`; no desactives reglas globalmente, usa `# noqa` puntual y justificado.
- Tests unitarios con directorios temporales (`tempfile`); nada de escribir fuera de ellos.
- Documentación y mensajes de commit en español.

## Invariantes del sistema (no los rompas)

- **Integridad:** toda escritura verifica checksum; si no coincide, se lanza `ChecksumMismatch` y **no queda ningún fichero** (ni parcial ni sidecar).
- **Escritura atómica:** se escribe en `tmp/` y se mueve; `init()` limpia restos de `tmp/`.
- **blob_id seguro:** se rechaza cualquier id con rutas (`../etc/passwd`) lanzando `InvalidBlobId`.
- **Lecturas:** un GET debe devolver siempre una versión confirmada y nunca 5xx por una réplica corrupta (read-repair).
- **Reparación:** tras la caída de un nodo, el sistema re-replica según `REPAIR_DELAY_SECONDS` y `REPAIR_INTERVAL_SECONDS` (`RECONCILE_INTERVAL_SECONDS` en `native-v1`).
- Los endpoints de caos (`/chaos`) son sólo para pruebas; por defecto el modo es `none`.

### Invariantes de Bóveda

- **Sin puntos únicos de fallo:** todo nodo puede coordinar cualquier operación. No añadas
  componentes centrales (catálogo, líder, reconciliador único) ni dependencias que decidan por
  la aplicación (consenso, descubrimiento, colas, bases de datos replicadas).
- **Durabilidad:** un PUT/DELETE sólo responde 2xx con W confirmaciones con `fsync`. Si no
  llega a W, responde 503 y no publica ninguna versión nueva.
- **Versiones:** se ordenan por sello HLC (texto comparable). Una sobrescritura observa antes
  el sello de la versión que sustituye.
- **Entrega segura:** un nodo sólo borra una copia que ya no le toca si los N responsables
  confirman que la tienen completa. El número de copias nunca baja por una entrega.
- **Lápidas caducadas:** nunca se vuelven a propagar ni a aceptar.
- **Fallos simulados:** sólo en la capa de red de cada nodo (`faults.py`). Las rutas de
  administración (`/cluster/heal`, `/cluster/faults`, `/internal/faults`) quedan exentas para
  poder curar siempre.
- **Tests:** el clúster virtual de `node/tests/harness.py` no arranca bucles de fondo; los
  tests avanzan heartbeats, gossip y reparación a mano para ser deterministas.

## Rama histórica de Fase 1

El código y las instrucciones del prototipo se consultan en `ray-prototype` y `docs/fase1/`.
No importes ni copies sus módulos al código de Bóveda.

## Seguridad

- Nunca subas claves reales. `API_KEYS` y `P16_API_KEY` se leen de variables de entorno; los ejemplos usan valores falsos.
- Si se activa autenticación, la lectura de estado para la UI puede ser pública; las operaciones de escritura no.

## Interfaz (`/ui`)

- Debe funcionar a 1366×768 y 1920×1080, en modo claro y oscuro.
- Cada estado se indica con **icono o texto además del color** (accesibilidad para daltonismo).
- Respeta `?big=1` (letra grande / alto contraste).

## Cosas que un agente NO puede hacer

Ajustes de GitHub (rama por defecto, protección de ramas), crear/proteger las ramas de versión y el tag de línea base, enviar mensajes al profesor y publicar la entrega en matcom/distributed-systems-2026, grabar el vídeo de la demo, instalar en el equipo de cada persona y revisar el trabajo del compañero requieren a una persona. Si la tarea lo necesita, deja los pasos escritos y dilo en el PR.
