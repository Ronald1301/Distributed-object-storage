# AGENTS.md

Guía para agentes de código (Codex, Claude Code, etc.) que trabajen en este repositorio.

## Qué es este proyecto

Almacén de objetos distribuido (proyecto de Sistemas Distribuidos, estilo S3 simplificado).
En la rama `native-v2` es **Bóveda**: nodos iguales, sin gateway, sin PostgreSQL y sin Ray.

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

El repo contiene tres versiones del sistema, cada una en su rama. Comprueba en qué rama estás antes de editar:

| Rama | Qué es | Reglas |
|---|---|---|
| `main` | Rama estable. Recibe merges graduales por PR. | Sólo docs y cambios ya aceptados. |
| `native-v1` | Versión actual (gateway FastAPI + PostgreSQL + HRW). **Línea base de la Fase 2 y comparativa frente a Ray.** Tag `baseline-postgres-2026-11`. | Congelada: sólo correcciones de bugs, tests y docs. No añadas funcionalidades que acoplen más el sistema a PostgreSQL o FastAPI. |
| `ray-prototype` | Rama de trabajo y referencia de la versión Ray para la entrega del 1 de diciembre (Fase 1); su estado entregado también está integrado en `main`. | Todo cambio específico de Ray se desarrolla aquí y entra por PR. Código en `ray_proto/`, documentos en `docs/fase1/`. |
| `native-v2` | Fase 2: rediseño nativo sin Ray (se crea después del 1 dic). | Sin Ray. Decisiones de diseño documentadas en `docs/fase2/`. |

Cada PR va contra la rama de la versión que modifica (no todo contra `main`). Las ramas de trabajo salen de la rama de su versión.

## Restricciones del curso (no negociables)

- **Ray se desarrolla sólo en `ray-prototype`.** Su entrega quedó integrada en `main` para la Fase 1. Después de la Fase 1 Ray no puede ser dependencia de ejecución de la versión final; en `native-v2` no se usa y en la memoria puede aparecer como comparación.
- **No introduzcas tecnologías que automaticen o simplifiquen decisiones de diseño distribuido** (coordinación, elección de líder, consenso, descubrimiento, orden de versiones, exclusión mutua) sin que el profesor lo haya confirmado por escrito. Ante la duda: no lo añadas, descríbelo en el PR y pregunta a Ronald, que consulta al profesor. Sin respuesta, se asume que no está permitido.
- **PostgreSQL:** sólo instancia única, nunca su variante distribuida o replicada (réplicas, Patroni…). FastAPI sólo como capa HTTP. El profesor (25-nov) confirmó que la versión Ray **puede** usar ambos, pero espera que saque partido de Ray; por defecto `ray-prototype` guarda metadatos en un actor propio y no usa PostgreSQL salvo indicación expresa de Ronald. En `native-v2` no se usan.
- **Sin puntos únicos de fallo en la entrega final (regla del profesor, 25-nov):** si por diseño hay un componente cuya caída detiene el servicio (una instancia de PostgreSQL, un único gateway, un coordinador único), el intento no se supera. En `native-v2` no diseñes ni introduzcas ninguno; en `ray-prototype` y `native-v1` se permiten pero deben quedar declarados en la documentación.
- **Saca partido de Ray en `ray-prototype`:** usa sus mecanismos (actores con reinicio, actores con nombre, tareas con reintentos, `ray.wait` para quórum, estrategias de scheduling, object store) donde aporten y documenta qué hizo Ray y qué la aplicación. Verifica la API contra la documentación de la versión instalada.
- No abras issues ni PRs en `matcom/distributed-systems-2026`, ni envíes mensajes al profesor: lo hace Ronald.
- Documenta qué hace cada cosa en la app y qué hace Ray (insumo del mapa de dependencias del middleware).
- Si usas IA para generar código o documentos, mantén al día el bloque `ai_use` del repo.

Antes de cambiar nada, lee `README.md` y `docs/fase2/diseno.md` (en `native-v1`,
`docs/DISENO.md`). Visión general del plan y fechas: `PIPELINE.md`. Si algo de esta guía no
coincide con el repo, manda el repo y corrige este archivo.

## Comandos (`native-v2`, Bóveda)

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

### Invariantes propios de `native-v2` (Bóveda)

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

## Notas para `ray-prototype`

- Código Ray actual: `ray_proto/storage_actor.py`, `ray_proto/metadata_actor.py`, `ray_proto/driver.py`, `ray_proto/experiments/` y `ray_proto/tests/`. No existe `ray_proto/README.md`; el paso a paso está en la sección Ray del README raíz.
- Reutiliza de la versión nativa: ids ULID, checksum SHA-256, escritura atómica (temp + fsync + rename), `placement.py` (HRW) y la semántica del contrato de objetos. El core Ray sigue siendo un driver; el adaptador HTTP opcional del issue #65 reutiliza la UI, sin cambiar el backend nativo predeterminado.
- Un `ObjectRef` es transporte, nunca almacenamiento duradero. Los reintentos de Ray no son exactly-once: cada intento usa un `blob_id` nuevo y el commit de metadatos es atómico; los huérfanos se recolectan.
- Un actor reiniciado pierde su memoria: el reinicio vuelve a ejecutar el constructor. `max_restarts` vale 0 por defecto (el actor no se reinicia): fíjalo de forma explícita. Todo lo que deba sobrevivir se persiste en disco y se recupera en el constructor.
- Las tareas de actor son "a lo sumo una vez" por defecto (`max_task_retries=0`): un `RayActorError` puede ocurrir aunque la tarea se ejecutó. Los reintentos usan el mismo `request_id`. Las tareas normales reintentan 3 veces por defecto (`max_retries`) y no reintentan excepciones de la aplicación (`retry_exceptions=False`).
- `ray.wait` devuelve listas (listas y no listas); la documentación no dice que cancele las no listas. "Lista" no equivale a éxito: haz `ray.get` de cada referencia y cuenta solo los éxitos.
- `SPREAD` solo "intenta" repartir; no garantiza réplicas en nodos distintos. Un actor con nombre vive mientras viva el driver que lo creó, salvo `lifetime="detached"` (y entonces hay que matarlo con `ray.kill`). Los nombres se acotan por namespace.
- Si muere el dueño de un `ObjectRef`, el objeto se pierde (`OwnerDiedError`); lo creado con `ray.put` no es recuperable.
- Los experimentos (caída, nodo lento, concurrencia) se registran en `docs/fase1/experimentos.md` con hipótesis, resultado y evidencia.

El adaptador opcional del issue #65 se ejecuta con `uvicorn gateway.app.ray_main:app` y conecta
la UI compartida a un clúster Ray existente. `gateway.app.main:app` y Docker siguen usando el
backend nativo. El adaptador mantiene las rutas de estado de la UI, pero salud, reparación y
scrub se marcan como no disponibles cuando el modelo Ray no ofrece esos datos. El comando
`ray_proto.init_ui_actors` prepara los actores nombrados con directorios persistentes; sus
detalles de ubicación y ejecución están en la sección Ray del README.

## Seguridad

- Nunca subas claves reales. `API_KEYS` y `P16_API_KEY` se leen de variables de entorno; los ejemplos usan valores falsos.
- Si se activa autenticación, la lectura de estado para la UI puede ser pública; las operaciones de escritura no.

## Interfaz (`/ui`)

- Debe funcionar a 1366×768 y 1920×1080, en modo claro y oscuro.
- Cada estado se indica con **icono o texto además del color** (accesibilidad para daltonismo).
- Respeta `?big=1` (letra grande / alto contraste).

## Cosas que un agente NO puede hacer

Ajustes de GitHub (rama por defecto, protección de ramas), crear/proteger las ramas de versión y el tag de línea base, enviar mensajes al profesor y publicar la entrega en matcom/distributed-systems-2026, grabar el vídeo de la demo, instalar en el equipo de cada persona y revisar el trabajo del compañero requieren a una persona. Si la tarea lo necesita, deja los pasos escritos y dilo en el PR.
