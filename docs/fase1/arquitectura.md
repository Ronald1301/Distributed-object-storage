# Arquitectura de la versión Ray (`ray-prototype`)

Componentes del prototipo, flujos PUT y GET, qué aporta Ray a cada uno y dónde están los
puntos únicos de fallo (SPOF). Está dibujado a partir del código de `ray_proto/` en
`ray-prototype`,
implementa PUT/GET/DELETE/LIST y añade la espera del quórum con `ray.wait`, la
exigencia de nodos físicos distintos y los reintentos ante respuestas ambiguas.

## 1. Componentes

```mermaid
flowchart TB
    subgraph MAQ["Una sola máquina: clúster Ray local de un nodo ⚠ SPOF"]
        direction TB
        D["Cliente + driver<br/>(mismo proceso Python)<br/>PUT · GET · DELETE · LIST<br/>ray.wait(W) + ray.get<br/>HRW + request_id"]
        GCS["Nodo cabeza de Ray (GCS)<br/>registro de nombres<br/>reinicio de actores<br/>⚠ SPOF"]
        M["MetadataService<br/>actor p16-metadata<br/>namespace p16 · detached<br/>max_restarts=-1<br/>max_task_retries=0<br/>max_concurrency=1<br/>⚠ SPOF declarado"]
        subgraph SN["StorageNode × N (RF = 2)"]
            direction LR
            S1["StorageNode<br/>actor detached<br/>ns p16-storage-v1<br/>max_restarts=1"]
            S2["StorageNode"]
            S3["StorageNode"]
        end
        MD[("Disco del MetadataService<br/>wal.log · snapshot.json · tmp/")]
        B1[("Disco del nodo<br/>blobs/ + .meta.json · tmp/")]
        B2[("Disco del nodo")]
        B3[("Disco del nodo")]
    end

    D -- "reserve · commit_version(request_id)<br/>find_active_with_replicas<br/>mark_deleted · list_objects" --> M
    D -- "PUT: put(blob_id, bytes, sha256)<br/>GET: get + SHA-256<br/>fallback en otra réplica" --> S1 & S2 & S3
    M -- "WAL con fsync antes de responder;<br/>snapshot atómico" --> MD
    S1 -- "tmp + fsync + rename" --> B1
    S2 --> B2
    S3 --> B3
    GCS -. "ray.get_actor por nombre<br/>reinicia si el proceso muere" .-> M
    GCS -.-> SN

    classDef spof fill:#fde2e2,stroke:#c0392b,stroke-width:2px,color:#000
    class GCS,M spof
    style MAQ stroke:#c0392b,stroke-width:2px
```

| Componente | Código | Qué guarda | Cómo se encuentra |
|---|---|---|---|
| Cliente + driver | [`driver.py`](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/ray_proto/driver.py) | Nada duradero; es el dueño de los `ObjectRef` en tránsito. Recuerda en memoria los blobs huérfanos que no pudo borrar | `register_storage_node` registra cada StorageNode en la membresía del MetadataService; `discover_named_nodes` los encuentra después por esa membresía |
| MetadataService | [`metadata_actor.py`](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/ray_proto/metadata_actor.py), [`metadata_log.py`](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/ray_proto/metadata_log.py) | Objetos, versiones, réplicas, cola de borrados, membresía y `request_id` recientes, en memoria; duradero en el WAL y el snapshot | `get_or_create_metadata_service` / `get_metadata_service` (`p16-metadata` en `p16`) |
| StorageNode | [`storage_actor.py`](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/ray_proto/storage_actor.py) sobre el `BlobStore` de `storage-node/app/blob_store.py` | Nada en memoria; blobs inmutables y sidecars con el SHA-256 en su directorio | `create_named_storage_node` / `get_named_storage_node` (namespace `p16-storage-v1`) |
| Nodo cabeza (GCS) | Ray | Nombres de actores, estado de los actores, membresía del clúster (en memoria) | Dirección del clúster (`ray.init`) |

Qué todavía no está completo en el código:

- **Quién crea los StorageNode, cuántos y con qué nombres.** Se crean a mano con
  `create_named_storage_node` (con `ray_node_id` para fijarlos a una máquina) y se registran
  en el driver; no hay un despliegue que lo haga solo.
- **Bootstrap automático del clúster.** Los actores se crean por separado; no hay un
  servicio que descubra máquinas y despliegue StorageNode por sí solo.
- **Reparación periódica y reequilibrado.** El driver recoge huérfanos que detecta durante
  operaciones, pero no sustituye el reconciliador periódico de `native-v1`.

## 2. Qué aporta Ray y qué hace la aplicación

| Componente | Qué hace Ray | Qué hace la aplicación |
|---|---|---|
| MetadataService | Ejecuta sus llamadas de una en una (sustituye al `SELECT … FOR UPDATE`); lo reinicia si muere y vuelve a llamar al constructor; lo mantiene vivo aunque termine el driver (`detached`); lo encuentra por nombre; transporta argumentos y excepciones | Comprueba las precondiciones; escribe cada mutación en el WAL con `fsync` antes de responder; hace snapshots; reconstruye el estado en el constructor; hace idempotente el commit con `request_id` |
| StorageNode | Lo reinicia (`max_restarts=1`), lo mantiene vivo sin driver y lo encuentra por nombre; transporta los bytes como argumento | Verifica el SHA-256 al escribir y al leer; escribe con temporal + `fsync` + renombrado atómico; reabre sus blobs al reiniciarse |
| Driver | Ejecuta las llamadas remotas, transporta datos y devuelve refs; `ray.wait` espera refs listas | Cuenta solo escrituras exitosas tras `ray.get`, elige con HRW, exige nodos físicos distintos, reintenta con el mismo `request_id`, verifica GET y limpia blobs sin referencia |
| Nodo cabeza | Registro de nombres, planificación y reinicio de actores | Nada |

El detalle, con las fuentes de Ray y la evidencia de cada punto, está en
[mapa-dependencias.md](mapa-dependencias.md) y
[dependencias-notas.md](dependencias-notas.md).

## 3. Puntos únicos de fallo

| SPOF | Por qué | Si cae | Qué se conserva |
|---|---|---|---|
| **MetadataService** | Un solo actor; su WAL está en el disco de un solo nodo | Toda operación falla mientras se reinicia (unos 1,5 s medidos, con `ActorUnavailableError`); las llamadas en vuelo quedan con resultado desconocido | Todo lo confirmado, si sobrevive su disco. Si se pierde el disco, se pierden los metadatos aunque los blobs sigan en los StorageNode |
| **Nodo cabeza (GCS)** | Sin tolerancia a fallos del GCS (necesitaría Redis externo), guarda su estado en memoria | Cae el clúster entero: actores y registro de nombres | Los datos en disco (WAL, snapshot, blobs), pero hay que volver a crear los actores |
| **La máquina** | En local, el clúster tiene un solo nodo: todos los actores comparten máquina y disco. El driver rechaza ese caso por defecto (`require_distinct_nodes=True`); los tests y experimentos locales lo desactivan a propósito | Cae todo. Con el modo estricto desactivado, las dos réplicas de un objeto están en la misma máquina y no aíslan fallos | Lo que haya en el disco local |
| **El driver que arranca el clúster** | Con `ray.init()` sin dirección (como en los tests), el clúster lo arranca ese driver y se apaga con él | Se apaga el clúster, aunque los actores sean `detached` | Los datos en disco |

No son SPOF:

- **Un StorageNode, para las lecturas**, mientras haya RF = 2 copias en nodos distintos: el
  GET lee la otra copia. En modo estricto "distintos" son dos máquinas Ray; con el modo
  estricto desactivado (en local) son solo dos actores.
  - **Ojo con las escrituras en modo estricto:** el PUT pregunta su máquina
    (`ray_node_id`) a cada StorageNode registrado y falla con `NodePlacementError` si alguno
    no responde, aunque queden nodos sanos (`_distinct_ray_candidates` en `driver.py`).
    Mientras ese nodo no vuelva o no se saque de la membresía, un solo StorageNode caído
    bloquea todos los PUT. El experimento `node-down`, en el que el PUT sí funciona con un
    nodo caído, usa el modo no estricto.
- **Un cliente cualquiera** en un clúster levantado aparte (`ray start --head`): cada
  cliente es su propio driver, y su caída solo afecta a sus operaciones en vuelo y a los
  `ObjectRef` de los que es dueño.

## 4. Reinicio de un actor

El mismo patrón sirve para el MetadataService y para el StorageNode.

```mermaid
sequenceDiagram
    autonumber
    participant C as Driver
    participant R as Ray (nodo cabeza)
    participant A as MetadataService
    participant Disk as Disco del actor

    C->>A: commit_version(...)
    A->>Disk: añade el registro al WAL + fsync
    A-->>C: versión confirmada
    Note over A: el proceso muere
    C->>A: siguiente llamada
    A--xC: ActorUnavailableError (se reintenta)
    R->>A: crea otro proceso (max_restarts=-1)
    A->>Disk: __init__: lee snapshot.json + reaplica wal.log
    Disk-->>A: estado confirmado
    C->>A: reintento
    A-->>C: responde con el estado idéntico
```

Evidencia: `test_killed_actor_is_restarted_by_ray_and_rebuilds_state_from_disk` y
`test_named_detached_actor_recovers_blob_after_process_restart`
([mapa-dependencias.md](mapa-dependencias.md#1-nodos-con-estado-reinicio-de-actores)).

## 5. Flujos del driver

### PUT con quórum

1. El driver valida bucket/key y llama `MetadataService.reserve`.
2. Calcula HRW sobre los StorageNode activos, conservando como máximo un actor por Ray
   `node_id` cuando `require_distinct_nodes=True` (modo predeterminado).
3. Lanza `StorageNode.put` en paralelo con un blob ID nuevo para el intento.
4. Espera referencias con `ray.wait(num_returns=restantes_hasta_W)`. Una referencia lista
   no implica éxito: hace `ray.get` de cada ref lista y cuenta únicamente respuestas OK.
5. Si no llega a W, deja la versión sin publicar y recoge blobs sin referencia; registra
   fallos ambiguos de actor y reintenta con el mismo `request_id` y blob ID nuevo.
6. Con W éxitos, confirma `commit_version(request_id=...)`. Si se pierde la respuesta del
   MetadataService, repite la misma llamada; el actor devuelve el commit anterior si ya se
   había aplicado.
7. Si el commit falla por precondición (`PreconditionFailed`) o por borrado concurrente
   (`CommitConflict`), borra el blob del intento si nada lo referencia y devuelve el error.
8. Tras publicar: si es una sobrescritura, procesa en el momento la cola de borrados de la
   versión anterior; si el `request_id` ya estaba publicado (reintento), borra el blob nuevo,
   que ha quedado sin referencia.

Hasta 3 intentos (`max_write_attempts`), cada uno con un blob nuevo y empezando por los nodos
con menos fallos. Si ninguno llega a W, el resultado es `WriteQuorumError`.

```mermaid
sequenceDiagram
    autonumber
    participant C as Cliente + driver
    participant M as MetadataService
    participant A as StorageNode A
    participant B as StorageNode B

    C->>M: reserve(bucket, key)
    M-->>C: object_id (nuevo PENDING o el ACTIVE)
    C->>M: list_nodes()
    Note over C: HRW(object_id) sobre los nodos ACTIVE<br/>modo estricto: ray_node_id de cada uno,<br/>un nodo por máquina Ray
    par blob_id nuevo en cada intento
        C->>A: put(blob_id, bytes, sha256)
        A->>A: verifica SHA-256 · tmp + fsync + rename
    and
        C->>B: put(blob_id, bytes, sha256)
        B->>B: verifica SHA-256 · tmp + fsync + rename
    end
    Note over C: ray.wait hasta W = 2 refs listas<br/>y ray.get de cada una: solo cuentan los éxitos
    alt menos de W éxitos
        C->>A: delete(blob_id) si is_referenced es falso
        Note over C: siguiente intento (máx. 3) con blob_id nuevo<br/>si no queda ninguno: WriteQuorumError
    else W éxitos
        C->>M: commit_version(..., request_id)
        Note over M: WAL + fsync antes de responder<br/>punto de linealización del PUT
        M-->>C: versión publicada (o la ya publicada con ese request_id)
        Note over C,M: si se pierde la respuesta, repite<br/>commit_version con el mismo request_id
        opt sobrescritura
            C->>A: delete(blob de la versión anterior) desde la cola de borrados
        end
        C-->>C: objeto, created, stored_on, request_id, intentos
    end
```

### GET con verificación y fallback

El driver obtiene el objeto y sus réplicas en una llamada del MetadataService, ordena las
réplicas por HRW y lee una a una. Verifica el checksum del objeto confirmado; marca como
CORRUPT/MISSING las copias que lo requieren y devuelve la primera copia válida. Si una
réplica está caída, intenta la siguiente. Si ninguna es válida, vuelve a consultar el
objeto: si la versión cambió mientras leía, repite la lectura una vez con la nueva; si no,
devuelve `DataUnavailable`. Si el objeto ya no existe, `ObjectNotFound`. No hay `timeout`:
una réplica colgada (sin llegar a caerse) bloquea la lectura.

```mermaid
sequenceDiagram
    autonumber
    participant C as Cliente + driver
    participant M as MetadataService
    participant A as StorageNode (1.ª en HRW)
    participant B as StorageNode (2.ª en HRW)

    C->>M: find_active_with_replicas(bucket, key)
    alt no existe
        M-->>C: None, y el driver lanza ObjectNotFound
    else existe
        M-->>C: objeto + réplicas OK de la versión actual
        C->>A: get(blob_id)
        alt copia válida
            A-->>C: bytes (SHA-256 del sidecar comprobado)
            Note over C: vuelve a comprobar el SHA-256<br/>contra el checksum confirmado
        else corrupta, ausente o nodo caído
            A--xC: error, None o checksum distinto
            C->>M: set_replica_status(CORRUPT o MISSING)<br/>(no si solo está caído)
            C->>B: get(blob_id)
            B-->>C: bytes verificados
        end
    end
    Note over C,M: sin copia válida: find_active<br/>si la versión cambió, repite una vez<br/>si no, DataUnavailable
```

### DELETE y LIST

DELETE llama `mark_deleted` para quitar el objeto de lecturas y procesa la cola de borrado
físico en los StorageNode disponibles. Los fallos quedan en la cola para reintento. LIST
consulta objetos activos al MetadataService con prefijo, cursor y límite.

Los flujos experimentales adaptados de `escenarios/` y sus límites están en
[`escenarios/ray/README.md`](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/escenarios/ray/README.md); los resultados observados se
enlazan en [`experimentos.md`](experimentos.md).

## 6. Imágenes exportadas

Para la memoria y las diapositivas, generadas con `mermaid-cli` 11.4.0 a partir de los
bloques de este archivo (GitHub ya renderiza los bloques Mermaid):

| Diagrama | SVG | PNG |
|---|---|---|
| Componentes y SPOF (§1) | [arquitectura-componentes.svg](img/arquitectura-componentes.svg) | [arquitectura-componentes.png](img/arquitectura-componentes.png) |
| Reinicio de un actor (§4) | [arquitectura-reinicio-actor.svg](img/arquitectura-reinicio-actor.svg) | [arquitectura-reinicio-actor.png](img/arquitectura-reinicio-actor.png) |
| PUT con quórum (§5) | [arquitectura-put.svg](img/arquitectura-put.svg) | [arquitectura-put.png](img/arquitectura-put.png) |
| GET con fallback (§5) | [arquitectura-get.svg](img/arquitectura-get.svg) | [arquitectura-get.png](img/arquitectura-get.png) |

Las cuatro imágenes se regeneraron el 30-nov-2026 a partir de los bloques actuales. Si se
cambia un diagrama, hay que volver a exportarlo. Con el bloque copiado en un archivo
`.mmd`:

    npx -y @mermaid-js/mermaid-cli@11.4.0 -i diagrama.mmd -o docs/fase1/img/diagrama.svg -b white
    npx -y @mermaid-js/mermaid-cli@11.4.0 -i diagrama.mmd -o docs/fase1/img/diagrama.png -b white -s 2
