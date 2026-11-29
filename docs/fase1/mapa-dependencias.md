# Mapa de dependencias del middleware (Ray → versión nativa)

Qué necesita el servicio, qué le da Ray, qué suponemos al usarlo y qué tendrá que resolver
la versión nativa sin Ray. Cada fila cita la documentación de Ray y la evidencia propia;
donde todavía no hay evidencia, se marca `TODO` con el issue que la aportará.

- Versión de Ray: **2.60.1**, la instalada en `.venv` (Python 3.13.2, macOS arm64, un solo
  nodo local).
- Documentación: copia de la versión 2.60.1 en `docs.ray.io/en/releases-2.60.1/`,
  consultada el 29-nov-2026.
- Contraste con el código instalado: los valores por defecto se comprobaron en el código
  fuente de Ray 2.60.1, no solo en la documentación (ver [§4](#4-valores-por-defecto-comprobados-en-ray-2601)).
- Evidencia propia: tests de `ray_proto/tests/` y
  [`dependencias-notas.md`](dependencias-notas.md). Los experimentos de caída, nodo lento y
  concurrencia (#33) y el driver (#32) **todavía no existen**; lo que depende de ellos queda
  en `TODO`.

## 1. Resumen

| # | Requisito | Qué da Ray | Supuesto | Pregunta para la versión nativa | Evidencia |
|---|---|---|---|---|---|
| 1 | Nodos con estado que sobrevivan a una caída | Reinicio del proceso del actor (`max_restarts`), sin conservar la memoria | El disco del nodo sobrevive y el actor vuelve al mismo nodo | ¿Quién reinicia el proceso y cómo reconstruye su estado? | Sí |
| 2 | Encontrar los servicios | Actores con nombre por namespace; `detached` los desacopla del driver | El nodo cabeza (registro de nombres) está disponible | ¿Cómo se encuentran los nodos sin un registro de nombres? | Sí |
| 3 | Serializar las mutaciones de metadatos | Un actor síncrono ejecuta sus llamadas de una en una | Un único actor basta (y es un SPOF declarado) | ¿Quién serializa los commits sin un actor único? | Sí |
| 4 | Reintentar tareas que fallan | `max_retries` (3) solo ante muerte del worker o del nodo; no es exactly-once | Reejecutar una escritura de réplica es seguro (`blob_id` nuevo por intento) | ¿Qué política de reintentos y qué clave de idempotencia? | `TODO` (#32) |
| 5 | Saber si una llamada a un actor se ejecutó | A lo sumo una vez por defecto; el error no dice si se ejecutó | El cliente reintenta con el mismo `request_id` | ¿Cómo se trata el resultado ambiguo y dónde se guardan las claves? | Parcial; `TODO` (#33) |
| 6 | Escritura con quórum W | `ray.wait(num_returns=W)` separa listas y no listas | "Lista" no es "con éxito"; las no listas siguen o no (sin confirmar) | ¿Cómo se espera a W confirmaciones y qué se hace con las tardías? | `TODO` (#33, #46) |
| 7 | Réplicas en máquinas distintas | `SPREAD` solo "intenta"; afinidad de nodo y placement groups; recursos lógicos | En local, todas las "réplicas" comparten la misma máquina | ¿Cómo se asigna cada nodo de almacenamiento a una máquina distinta? | Parcial; `TODO` |
| 8 | Mover los bytes al nodo | Object store y `ObjectRef`; sin recuperación si muere el dueño | Un `ObjectRef` es solo transporte; lo duradero está en disco | ¿Cómo viajan los bytes (streaming, troceado) y qué pasa si se corta? | Parcial; `TODO` (#32, #33) |
| 9 | Observabilidad | Dashboard, API de estado, logs y métricas; foto no garantizada | Es para depurar, no un detector de fallos | ¿Qué salud, métricas y eventos expone cada componente? | Sí |
| 10 | Que el clúster no caiga entero | Sin tolerancia a fallos del GCS, si cae el nodo cabeza cae todo el clúster | El nodo cabeza no cae | ¿Cómo se evita un componente central de membresía? | `TODO` |

Las filas 1–2 y 4–9 parten de la tabla de `PIPELINE.md`. La 3 (serialización) y la 10
(nodo cabeza) se añadieron porque el prototipo depende de ellas aunque esa tabla no las
recogía.

## 2. Detalle por fila

### 1. Nodos con estado: reinicio de actores

- **Qué dice Ray**
  ([fallos de actores](https://docs.ray.io/en/releases-2.60.1/ray-core/fault_tolerance/actors.html)):
  `max_restarts` vale 0 por defecto (no reinicia); -1 reinicia sin límite. Al reiniciar se
  vuelve a ejecutar el constructor y el estado en memoria no se conserva. La página
  recomienda guardar checkpoints propios. Mientras se reinicia, las llamadas pueden fallar
  con `ActorUnavailableError`, sin garantía de si la tarea se ejecutó.
- **Qué hace la aplicación:** fija `max_restarts` de forma explícita (MetadataService: -1,
  validado para rechazar 0; StorageNode: 1). Cada constructor reconstruye su estado desde
  disco: WAL y snapshot en los metadatos; blobs y sidecars en el almacenamiento.
- **Supuesto:** el disco del nodo sobrevive a la caída del proceso, y el actor vuelve a un
  nodo que ve ese disco. En un solo nodo se cumple; en varios hay que fijarlo (fila 7).
- **Evidencia propia:**
  - `test_killed_actor_is_restarted_by_ray_and_rebuilds_state_from_disk`
    ([test_metadata_ray.py](../../ray_proto/tests/test_metadata_ray.py)): tras
    `ray.kill(no_restart=False)` responde otro proceso en unos 1,5 s. Durante el reinicio
    se ve `ActorUnavailableError`, se reaplican 2 registros y el estado es idéntico.
  - `test_named_detached_actor_recovers_blob_after_process_restart`
    ([test_storage_actor.py](../../ray_proto/tests/test_storage_actor.py)): el StorageNode
    reiniciado devuelve el blob confirmado.
  - `test_restart_reopens_confirmed_blob_from_disk` y
    `test_max_restarts_must_be_explicit_and_allow_restarts` (sin Ray).
- **Pregunta nativa:** ¿quién reinicia el proceso caído (política de reinicio del
  contenedor, supervisor) y cómo se detecta que volvió? La reconstrucción desde disco ya es
  de la aplicación y se puede conservar.

### 2. Descubrimiento: actores con nombre

- **Qué dice Ray**
  ([actores con nombre](https://docs.ray.io/en/releases-2.60.1/ray-core/actors/named-actors.html),
  [fallos de actores](https://docs.ray.io/en/releases-2.60.1/ray-core/fault_tolerance/actors.html)):
  - El nombre se acota por namespace.
  - `get_if_exists=True` devuelve el actor existente e ignora los argumentos nuevos.
  - Un actor con nombre que no es detached solo se puede recuperar mientras viva su
    driver. Comparte destino con su dueño, y Ray no lo recupera aunque tenga
    `max_restarts` distinto de 0.
  - `lifetime="detached"` lo desacopla del driver. Hay que destruirlo con `ray.kill`, o
    se va al destruirse el clúster.
- **Qué hace la aplicación:**
  - Nombres fijos: `p16-metadata` en el namespace `p16`, y los StorageNode en
    `p16-storage-v1`.
  - Ambos son detached.
  - Funciones `get_or_create_*` / `get_*` para crearlos y encontrarlos.
- **Supuesto:** el registro de nombres está disponible. Vive en el nodo cabeza (fila 10).
- **Evidencia propia:**
  - `test_actor_is_discoverable_by_name`.
  - `test_only_the_detached_actor_survives_the_driver_that_created_it`: otro proceso
    driver crea un actor de cada tipo y termina. El no detached deja de existir
    (`ray.get_actor` lanza `ValueError`); el detached sigue con el mismo pid y el mismo
    estado.
  - En el test del StorageNode, `get_if_exists` devuelve el mismo proceso.
- **Pregunta nativa:** sin registro de nombres, ¿los nodos se conocen por configuración
  estática, por un protocolo de membresía o por un directorio replicado? ¿Qué pasa si dos
  procesos creen ser el mismo nodo?
- **Pendiente de acordar:** los dos namespaces distintos (ver
  [dependencias-notas.md](dependencias-notas.md#por-acordar-con-ronald-driver-32)).

### 3. Serialización de las mutaciones de metadatos

- **Qué dice Ray:** un actor síncrono atiende una llamada cada vez. En el código instalado,
  `max_concurrency` vale 1 para actores sin métodos `async`, y 1000 para los asíncronos
  ([§4](#4-valores-por-defecto-comprobados-en-ray-2601)).
- **Qué hace la aplicación:** crea el MetadataService con `max_concurrency=1` explícito.
  Comprueba las precondiciones (`If-Match`, borrado concurrente, mínimo de réplicas)
  dentro de la misma llamada que muta. Esto sustituye al `SELECT … FOR UPDATE` de
  `native-v1`.
- **Supuesto:** un único actor basta. Es un punto único de fallo y un cuello de botella,
  ambos declarados.
- **Evidencia propia:** `test_conditional_writes`,
  `test_commit_after_concurrent_delete_conflicts` y
  `test_replica_guards_match_the_native_repository`
  ([test_metadata_actor.py](../../ray_proto/tests/test_metadata_actor.py)).
- **Pregunta nativa:** ¿quién ordena los commits cuando hay varias réplicas de metadatos:
  un líder elegido, un lock replicado o metadatos particionados por clave?

### 4. Reintentos de tareas

- **Qué dice Ray**
  ([fallos de tareas](https://docs.ray.io/en/releases-2.60.1/ray-core/fault_tolerance/tasks.html)):
  - `max_retries` vale 3 por defecto; -1 es infinito y 0 los desactiva.
  - Solo reintenta si muere el worker o la máquina. `retry_exceptions` vale `False`: los
    errores de la aplicación no se reintentan.
  - La página no habla de idempotencia.
- **Qué hace la aplicación:** el prototipo todavía no lanza tareas normales: el driver
  (#32) no existe. El plan es que cada intento de escritura use un `blob_id` nuevo, de modo
  que reejecutarlo solo deja un blob huérfano y nunca pisa otro.
- **Supuesto:** reejecutar una escritura de réplica es seguro porque el blob es inmutable
  y nuevo en cada intento.
- **Evidencia propia:** `TODO` (#32): no hay código que use `max_retries`. Los valores por
  defecto sí están comprobados en el código instalado (§4).
- **Pregunta nativa:** ¿cuántos reintentos, con qué espera, y qué errores se reintentan?
  La clave de idempotencia la pone la aplicación, igual que ahora.

### 5. Reintentos de llamadas a actores: resultado ambiguo

- **Qué dice Ray**
  ([fallos de actores](https://docs.ray.io/en/releases-2.60.1/ray-core/fault_tolerance/actors.html)):
  - `max_task_retries` vale 0 por defecto: a lo sumo una vez.
  - Se puede recibir `RayActorError` aunque la tarea se haya ejecutado, por ejemplo si el
    actor muere justo después.
  - Con `max_task_retries` distinto de 0 la ejecución pasa a ser al menos una vez.
- **Qué hace la aplicación:**
  - El MetadataService fija `max_task_retries=0`, para que Ray no reejecute a ciegas una
    mutación.
  - `commit_version(request_id=…)` es idempotente: un reintento del mismo PUT devuelve la
    versión ya confirmada.
  - El StorageNode deja el valor por defecto (0) sin fijarlo.
- **Supuesto:** el driver reintenta con el mismo `request_id`, dentro de la ventana de las
  últimas 10 000 peticiones.
- **Evidencia propia:**
  - `test_retry_with_same_request_id_does_not_create_a_second_version` y
    `test_request_ids_survive_a_restart`.
  - `ActorUnavailableError` observado durante el reinicio (fila 1).
  - `TODO` (#33): qué ve el cliente cuando el actor cae justo después de ejecutar la tarea,
    y si los reintentos conservan el id de tarea.
- **Pregunta nativa:** el timeout ambiguo de los laboratorios: ¿dónde se guardan las claves
  de idempotencia para que sobrevivan a una caída y cuánto tiempo?

### 6. Escritura con quórum: `ray.wait`

- **Qué dice Ray**
  ([`ray.wait`](https://docs.ray.io/en/releases-2.60.1/ray-core/api/doc/ray.wait.html)):
  - Firma: `ray.wait(refs, *, num_returns=1, timeout=None, fetch_local=True)`. Devuelve
    dos listas (listas y no listas) y conserva el orden.
  - Sin `timeout`, espera hasta tener `num_returns`.
  - "Lista" significa que el objeto está en el object store.
  - La página **no** dice si cancela las tareas no listas ni si una referencia lista puede
    contener una excepción.
- **Qué hace la aplicación:** todavía nada; el driver (#32) no existe. El plan es hacer
  `ray.get` de cada referencia lista y contar solo los éxitos.
- **Supuesto:** "lista" no es "con éxito". No se sabe si las tareas no listas siguen
  ejecutándose y pueden escribir tarde.
- **Evidencia propia:** `TODO` (#33, #46): comprobar si las no listas siguen ejecutándose y
  si una referencia lista puede traer un error.
- **Pregunta nativa:** ¿cómo se espera a W confirmaciones con un plazo, y qué se hace con
  una escritura que llega después de responder al cliente?

### 7. Reparto de réplicas y recursos

- **Qué dice Ray**
  ([scheduling](https://docs.ray.io/en/releases-2.60.1/ray-core/scheduling/index.html)):
  - `SPREAD` "intenta" repartir entre nodos; no lo garantiza.
  - `NodeAffinitySchedulingStrategy(node_id, soft)`: con `soft=False` falla si el nodo no
    está; con `soft=True` puede ir a otro. La página la describe como de bajo nivel.
  - Los placement groups sirven para agrupar actores.
  - Los recursos son lógicos, detectados a partir del hardware. La página no dice que Ray
    aísle físicamente nada.
- **Qué hace la aplicación:**
  - Los StorageNode se crean sin afinidad ni recursos.
  - El MetadataService acepta `resources` (p. ej. `{"p16_metadata": 1}`) para volver
    siempre al nodo que tiene su directorio.
- **Supuesto:** en el clúster local de un solo nodo, todos los StorageNode corren en la
  misma máquina. Dos réplicas en "nodos distintos" son dos actores distintos, **no** dos
  máquinas, así que no hay aislamiento de fallos entre ellas.
- **Evidencia propia:**
  - Todos los tests corren en un solo nodo (`ray.init(num_cpus=…)`).
  - `TODO`: fijar cada StorageNode a su nodo y probarlo en varios nodos (#32). La fila
    "Dónde corre el actor" de [dependencias-notas.md](dependencias-notas.md) también marca
    `TODO`: no se ha probado con varios nodos.
- **Pregunta nativa:** ¿cómo se garantiza que cada nodo de almacenamiento es una máquina o
  un contenedor distinto con su propio disco? (`native-v1` lo hace con un contenedor y un
  volumen por nodo.)

### 8. Transferencia de datos: object store y `ObjectRef`

- **Qué dice Ray**
  ([fallos de objetos](https://docs.ray.io/en/releases-2.60.1/ray-core/fault_tolerance/objects.html)):
  - El dueño de un objeto es el worker que creó la referencia. Si muere, no hay
    recuperación y se lanza `OwnerDiedError`.
  - Lo creado con `ray.put` no se recupera.
  - Los resultados de tareas de actor solo se reconstruyen si `max_task_retries` no es 0.
- **Qué hace la aplicación:**
  - Los bytes viajan como argumento de `StorageNode.put`, que los escribe en disco
    (temporal + `fsync` + renombrado) antes de confirmar.
  - Los metadatos guardan `blob_id` y `node_id`, nunca un `ObjectRef`.
- **Supuesto:** un `ObjectRef` es solo transporte. Si el driver (el dueño) muere a mitad de
  un PUT, los bytes en tránsito se pierden y el cliente tiene que reintentar.
- **Evidencia propia:**
  - Código: `commit_version` registra `blob_id` y `node_ids`
    ([metadata_actor.py](../../ray_proto/metadata_actor.py)).
  - `test_put_writes_blob_and_checksum_sidecar` y
    `test_checksum_mismatch_does_not_publish_partial_blob`.
  - `TODO` (#33): matar el driver a mitad de un PUT y observar el error.
- **Pregunta nativa:** ¿cómo se envían los bytes (HTTP en streaming, troceado con checksum
  por bloque) y cómo se reanuda o se descarta una transferencia cortada?

### 9. Observabilidad

- **Qué dice Ray**
  ([observabilidad](https://docs.ray.io/en/releases-2.60.1/ray-observability/index.html),
  [CLI y SDK de estado](https://docs.ray.io/en/releases-2.60.1/ray-observability/user-guides/cli-sdk.html)):
  - Herramientas: dashboard, la API de estado (`ray list actors`, `ray.util.state`),
    `ray logs` y métricas.
  - La API de estado necesita el componente del dashboard (instalación `ray[default]`).
  - **No garantiza** una foto consistente ni completa: los resultados pueden ser
    parciales, se truncan por encima de 100 000 filas y los datos de actores muertos se
    recolectan periódicamente.
  - La página no dice si algo persiste al parar el clúster.
- **Qué hace la aplicación:** no depende de la API de estado. El MetadataService expone su
  propio `stats()` (pid, `last_seq`, registros desde el último snapshot, datos de la
  recuperación) y los tests imprimen la evidencia.
- **Supuesto:** la API de estado sirve para depurar y documentar, no como detector de
  fallos.
- **Evidencia propia (29-nov-2026):** prueba manual con un MetadataService detached en un
  clúster local con dashboard.
  - `ray.util.state.list_actors` muestra `state=ALIVE`, `pid`, `is_detached=True`,
    `ray_namespace=p16` y `num_restarts=0`.
  - Tras `ray.kill(no_restart=False)` pasa a `num_restarts=1` con otro pid. Tras
    `ray.kill(no_restart=True)` aparece `state=DEAD`.
  - Sondeando la API cada ~50 ms durante el reinicio **no se llegó a ver** el estado
    `RESTARTING`: solo se vio el pid viejo y luego el nuevo. Esto confirma que es una foto
    no garantizada.
  - Con `include_dashboard=False`, como en los tests, `list_actors` falla con
    `ServerUnavailable`.
  - El campo `num_restarts` existe en 2.60.1, aunque los ejemplos de la documentación no
    lo muestran.
  - Para reproducirlo (desde la raíz del repo, con `PYTHONPATH` apuntando a ella):

    ```python
    import ray, tempfile
    from ray.util.state import list_actors
    from ray_proto import metadata_actor
    ray.init(address="local", include_dashboard=True, dashboard_port=8299, num_cpus=2)
    a = metadata_actor.get_or_create_metadata_service(tempfile.mkdtemp(), name="p16-metadata-obs")
    ray.get(a.stats.remote())
    print(list_actors(filters=[("name", "=", "p16-metadata-obs")], detail=True))
    ray.kill(a, no_restart=False)  # esperar a que responda otro pid y volver a listar
    ```
- **Pregunta nativa:** ¿qué expone cada componente por sí mismo (salud, métricas,
  eventos)? `native-v1` ya tiene `/health`, `/cluster/events` y `/cluster/nodes`; falta
  decidir qué se agrega sin un punto central.

### 10. Disponibilidad del clúster: nodo cabeza (GCS)

- **Qué dice Ray**
  ([tolerancia a fallos del GCS](https://docs.ray.io/en/releases-2.60.1/ray-core/fault_tolerance/gcs.html)):
  - Sin tolerancia a fallos, el GCS guarda sus datos en memoria y, si cae, cae el clúster
    entero.
  - La tolerancia a fallos necesita un almacenamiento externo: Redis, o RocksDB en alfa.
  - Durante la recuperación no se pueden crear ni borrar actores; los que ya corren
    siguen vivos.
- **Qué hace la aplicación:** nada. Los actores detached y sus nombres viven en ese
  clúster: si cae el nodo cabeza, se pierden el registro de nombres y los actores, aunque
  los datos sigan en disco.
- **Supuesto:** el nodo cabeza no cae. Es un punto único de fallo de la propia plataforma,
  y se suma al del MetadataService.
- **Evidencia propia:** `TODO`. No hay un experimento que mate el nodo cabeza; habría que
  añadirlo a #33 o declararlo sin probar.
- **Pregunta nativa:** ¿cómo se evita un componente central para la membresía y el
  descubrimiento? Este es justo el requisito de la entrega final: ningún punto único de
  fallo.

## 3. Otras dependencias ya documentadas

En [dependencias-notas.md](dependencias-notas.md), con su evidencia:

- **Transporte de errores:** Ray vuelve a lanzar las excepciones de la aplicación con su
  tipo (`except CommitConflict` funciona en el driver).
- **Arranque de los workers:** con `runtime_env`, Ray 2.60.1 no arranca los workers si la
  ruta del repositorio tiene espacios. Se usa `PYTHONPATH`.
- **Llamadas durante el reinicio:** fallan con `ActorUnavailableError`, no se encolan.

## 4. Valores por defecto comprobados en Ray 2.60.1

Leídos en el código instalado (`.venv/lib/python3.13/site-packages/ray/`):

| Opción | Valor por defecto | Dónde |
|---|---|---|
| `max_restarts` (actor) | 0 | `_common/ray_option_utils.py:254` |
| `max_task_retries` (actor) | 0 | `_common/ray_option_utils.py:255` |
| `max_concurrency` (actor síncrono / asíncrono) | 1 / 1000 | `actor.py:1941-1946`, `_private/ray_constants.py:636`, `_common/ray_constants.py:2` |
| `max_retries` (tarea) | 3 | `_common/ray_option_utils.py:182-184`, `_private/ray_constants.py:633` |
| `retry_exceptions` (tarea) | `False` | `_common/ray_option_utils.py:207-219` |
| `ray.wait` | `num_returns=1`, `timeout=None`, `fetch_local=True` | `_private/worker.py:3103` |

Coinciden con la documentación y con la tabla de `PIPELINE.md`.

## 5. Pendiente

| `TODO` | Fila | Lo aporta |
|---|---|---|
| Uso real de `max_retries` en las escrituras de réplicas | 4 | #32 |
| `RayActorError` cuando la tarea sí se ejecutó; si los reintentos conservan el id de tarea | 5 | #33 |
| Si `ray.wait` deja ejecutando las no listas; si una referencia lista puede traer un error | 6 | #33, #46 |
| StorageNode fijados a nodos distintos y prueba con varios nodos | 7 | #32 |
| Caída del driver (dueño de los `ObjectRef`) a mitad de un PUT | 8 | #33 |
| Caída del nodo cabeza | 10 | #33 o declarar sin probar |
