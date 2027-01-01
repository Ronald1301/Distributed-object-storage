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
- Evidencia propia: tests de `ray_proto/tests/`, experimentos del driver y
  [`dependencias-notas.md`](dependencias-notas.md). Los resultados ejecutados están en
  `evidencia/r4/` y `evidencia/r6/`, obtenidos por Ronald en Windows con Ray 2.60.0 y
  Python 3.14 en una sola máquina (ver `experimentos.md`). Los `TODO` restantes son
  escenarios que la Fase 1 deja sin probar (§5), no partes del driver sin implementar.

## 1. Resumen

| # | Requisito | Qué da Ray | Supuesto | Pregunta para la versión nativa | Evidencia |
|---|---|---|---|---|---|
| 1 | Nodos con estado que sobrevivan a una caída | Reinicio del proceso del actor (`max_restarts`), sin conservar la memoria | El disco del nodo sobrevive y el actor vuelve al mismo nodo | ¿Quién reinicia el proceso y cómo reconstruye su estado? | Sí |
| 2 | Encontrar los servicios | Actores con nombre por namespace; `detached` los desacopla del driver | El nodo cabeza (registro de nombres) está disponible | ¿Cómo se encuentran los nodos sin un registro de nombres? | Sí |
| 3 | Serializar las mutaciones de metadatos | Un actor síncrono ejecuta sus llamadas de una en una | Un único actor basta (y es un SPOF declarado) | ¿Quién serializa los commits sin un actor único? | Sí |
| 4 | Reintentar tareas que fallan | `max_retries` (3) solo ante muerte del worker o del nodo; no es exactly-once | Cada intento de PUT tiene un blob ID nuevo y conserva el `request_id` de la operación | ¿Qué política de reintentos y qué clave de idempotencia? | Código `driver.py`; `test_storage_retry_uses_new_blob_but_keeps_one_visible_version` |
| 5 | Saber si una llamada a un actor se ejecutó | A lo sumo una vez por defecto; el error no dice si se ejecutó | RayActorError es ambiguo; el driver reintenta y la metadata hace idempotente el commit por `request_id` | ¿Cómo se trata el resultado ambiguo y dónde se guardan las claves? | `test_actor_error_after_put_effect_retries_same_request_id`; `evidencia/r6/ambiguous.json` |
| 6 | Escritura con quórum W | `ray.wait(num_returns=W)` devuelve refs listas; `ray.get` observa el resultado | Sólo se cuentan los `ray.get` exitosos; con RF=W=2 el driver espera ambas respuestas | ¿Cómo se espera a W confirmaciones y qué se hace con las tardías? | `driver.py`; e2e de PUT parcial; `evidencia/r6/partial.json` y `latency.json` |
| 7 | Réplicas en máquinas distintas | `SPREAD` solo "intenta"; `NodeAffinitySchedulingStrategy(..., soft=False)` fija el actor | El modo estricto descarta actores co-ubicados; el entorno local no prueba separación física | ¿Cómo se asigna cada nodo de almacenamiento a una máquina distinta? | Factory `create_named_storage_node(ray_node_id=...)`; e2e local rechaza el clúster de un nodo; prueba multi-host sigue `TODO` |
| 8 | Mover los bytes al nodo | Object store y `ObjectRef`; sin recuperación si muere el dueño | El `ObjectRef` transporta; el blob y sidecar en disco son duraderos | ¿Cómo viajan los bytes (streaming, troceado) y qué pasa si se corta? | E2E driver de GET/PUT y test de efecto ambiguo; la caída del driver sigue `TODO` |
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
    ([test_metadata_ray.py](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/ray_proto/tests/test_metadata_ray.py)): tras
    `ray.kill(no_restart=False)` responde otro proceso en unos 1,5 s. Durante el reinicio
    se ve `ActorUnavailableError`, se reaplican 2 registros y el estado es idéntico.
  - `test_named_detached_actor_recovers_blob_after_process_restart`
    ([test_storage_actor.py](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/ray_proto/tests/test_storage_actor.py)): el StorageNode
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
- **Acordado:** los dos namespaces se mantienen distintos (`p16` y `p16-storage-v1`); ver
  [dependencias-notas.md](dependencias-notas.md#contratos-del-driver-implementados-y-límites-pendientes).
  El driver encuentra los StorageNode por la membresía del MetadataService
  (`discover_named_nodes`), que guarda el nombre de cada actor.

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
  ([test_metadata_actor.py](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/ray_proto/tests/test_metadata_actor.py)).
- **Pregunta nativa:** ¿quién ordena los commits cuando hay varias réplicas de metadatos:
  un líder elegido, un lock replicado o metadatos particionados por clave?

### 4. Reintentos de tareas

- **Qué dice Ray**
  ([fallos de tareas](https://docs.ray.io/en/releases-2.60.1/ray-core/fault_tolerance/tasks.html)):
  - `max_retries` vale 3 por defecto; -1 es infinito y 0 los desactiva.
  - Solo reintenta si muere el worker o la máquina. `retry_exceptions` vale `False`: los
    errores de la aplicación no se reintentan.
  - La página no habla de idempotencia.
- **Qué hace la aplicación:** el driver no delega reintentos ciegamente en `max_retries`:
  clasifica las respuestas, crea un `blob_id` nuevo por intento y conserva el `request_id`
  de la operación. El commit del MetadataService es idempotente por ese ID.
- **Supuesto:** un blob inmutable con ID nuevo no pisa una copia confirmada; los blobs sin
  referencia se limpian al volver a estar disponible su StorageNode.
- **Evidencia propia:** `RayObjectDriver.put`, `test_storage_retry_uses_new_blob_but_keeps_one_visible_version`
  y `evidencia/r6/ambiguous.json`. Los valores por defecto de Ray siguen comprobados
  en el código instalado (§4).
- **Pregunta nativa:** ¿cuántos reintentos, con qué espera, y qué errores se reintentan?
  La clave de idempotencia la pone la aplicación, igual que ahora.

### 5. Reintentos de llamadas a actores: resultado ambiguo

- **Qué dice Ray**
  ([fallos de actores](https://docs.ray.io/en/releases-2.60.1/ray-core/fault_tolerance/actors.html)):
  - `max_task_retries` vale 0 por defecto: a lo sumo una vez.
  - Se puede recibir `RayActorError` aunque la tarea se haya ejecutado, por ejemplo si el
    actor muere justo después.
  - Con `max_task_retries` distinto de 0 la ejecución pasa a ser al menos una vez.
- **Qué hace la aplicación:** el driver trata `RayActorError` como ambiguo. Reintenta las
  escrituras con blob ID nuevo y `request_id` estable; si la respuesta del commit se pierde,
  repite el commit con el mismo ID, que devuelve la versión confirmada si ya se aplicó.
- **Supuesto:** el registro de request IDs del MetadataService se limita a las últimas
  10 000 peticiones y sobrevive mientras sobrevivan WAL y disco.
- **Evidencia propia:**
  - `test_retry_with_same_request_id_does_not_create_a_second_version` y
    `test_request_ids_survive_a_restart`.
  - `ActorUnavailableError` observado durante el reinicio (fila 1).
  - `test_actor_error_after_put_effect_retries_same_request_id` mata el actor después de
    persistir y antes de responder; `evidencia/r6/ambiguous.json` registra el error,
    los blobs por intento, el ID estable y la versión visible.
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
- **Qué hace la aplicación:** el driver espera con
  `ray.wait(num_returns=restantes_hasta_W)` y hace `ray.get` de cada ref lista. Cuenta sólo
  retornos normales como ACK; los errores no publican una versión.
- **Supuesto:** para RF=2/W=2, el PUT espera las dos respuestas; `ray.wait` no cancela las
  refs que siguen ejecutándose y no se responde antes de W ACK.
- **Evidencia propia:**
  - `evidencia/r4/ray_wait.json`: la tarea no lista **siguió ejecutándose** después de
    volver `ray.wait`. Responde a la primera pregunta que la documentación dejaba abierta.
  - `evidencia/r6/partial.json`: una referencia lista **trae la excepción** del nodo
    (`RayTaskError`), y el driver la descuenta y termina en `WriteQuorumError` sin publicar
    nada. Responde a la segunda: "lista" no es "con éxito".
  - `evidencia/r6/latency.json`: con un nodo que tarda 1,5 s, el PUT espera a esa copia.
  - El driver no pasa `timeout` a `ray.wait` ni a `ray.get`: un nodo colgado sin caerse
    bloquea el PUT. No probado.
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
- **Qué hace la aplicación:** `create_named_storage_node(..., ray_node_id=...)` fija el
  actor con `NodeAffinitySchedulingStrategy(soft=False)`. Antes de PUT, el driver consulta
  `ray_node_id()` y conserva un actor por host físico. `require_distinct_nodes=False` se usa
  explícitamente sólo en pruebas/experimentos locales.
- **Supuesto:**
  - Todos los StorageNode registrados responden cuando el driver les pregunta su máquina.
    Si uno está caído, `ray_node_id()` falla y el PUT termina en `NodePlacementError`,
    aunque queden nodos sanos en máquinas distintas (`_distinct_ray_candidates` en
    [driver.py](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/ray_proto/driver.py)). En modo estricto, un StorageNode caído bloquea
    todos los PUT hasta que vuelve o sale de la membresía.
  - En el clúster local de un solo nodo, con el modo estricto desactivado, dos réplicas en
    "nodos distintos" son dos actores en la **misma máquina**, sin aislamiento de fallos
    entre ellas.
- **Evidencia propia:** `test_strict_placement_rejects_two_actors_on_one_ray_node` y el
  escenario `placement` muestran que el modo estricto rechaza un clúster local de un nodo.
  La afinidad dura está implementada y la factory valida el ID real. `TODO`: probar réplicas
  en un clúster de al menos dos máquinas.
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
- **Qué hace la aplicación:** los bytes viajan como argumento de `StorageNode.put`, que los
  escribe en disco (temporal + `fsync` + renombrado) antes de confirmar. Los metadatos
  guardan `blob_id` y `node_id`, nunca un `ObjectRef`.
- **Supuesto:** un `ObjectRef` es solo transporte. Si el driver (el dueño) muere a mitad de
  un PUT, los bytes en tránsito se pierden y el cliente tiene que reintentar.
- **Evidencia propia:**
  - Código: `commit_version` registra `blob_id` y `node_ids`
    ([metadata_actor.py](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/ray_proto/metadata_actor.py)).
  - `test_put_writes_blob_and_checksum_sidecar` y
    `test_checksum_mismatch_does_not_publish_partial_blob`.
  - `ray_proto/tests/e2e_test.py` cubre PUT/GET/DELETE/LIST, fallback por checksum, PUT
    parcial y resultado ambiguo tras muerte de actor.
  - `TODO`, declarado sin probar en la Fase 1: la caída del driver (el dueño de los
    `ObjectRef`) a mitad de un PUT. Ningún experimento la cubre.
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
- **Evidencia propia:** `TODO`, declarado sin probar en la Fase 1. Ningún experimento
  mata el nodo cabeza; lo que se afirma sale solo de la documentación de Ray.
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

Resuelto con el driver y los experimentos, que antes figuraba aquí:

- Reintentos con blob nuevo y `request_id` estable (fila 4).
- `RayActorError` con la tarea ya ejecutada, y el mismo id de tarea en el reintento
  (fila 5, `evidencia/r4/actor_failure.json` y `actor_retry.json`).
- Las tareas no listas siguen ejecutándose, y una referencia lista puede traer un error
  (fila 6).
- Afinidad dura y rechazo del clúster de una sola máquina (fila 7).

Queda sin probar en la Fase 1, declarado:

| `TODO` | Fila | Por qué sigue abierto |
|---|---|---|
| Réplicas en un clúster de al menos dos máquinas | 7 | Solo había una máquina; el modo estricto rechaza ese caso, pero no se ha visto funcionar el caso bueno |
| PUT en modo estricto con un StorageNode caído | 7 | Según el código falla con `NodePlacementError`; el experimento `node-down` usó el modo no estricto |
| Caída del driver a mitad de un PUT | 8 | Ningún experimento la cubre |
| Caída del nodo cabeza | 10 | Ningún experimento la cubre; solo hay documentación |

## 6. Qué cubre el mapa

| Punto | Fila |
|---|---|
| Descubrimiento de actores | 2 |
| Reintentos (no exactly-once) | 4 y 5 |
| Reinicio de actores (pierde estado) | 1 |
| Scheduling por recursos lógicos | 7 |
| Movimiento de datos / `ObjectRef` no duradero | 8 |
| Observabilidad | 9 |
| Evidencia citada en cada fila, o `TODO` | Todas; los `TODO` están en §5 |

El criterio de hecho pide un mínimo de 6 filas con evidencia o referencia al código: hay 10
filas, y 9 tienen evidencia propia o código. La 10 se apoya solo en la documentación.
