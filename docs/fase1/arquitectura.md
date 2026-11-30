# Arquitectura de la versión Ray (`ray-prototype`)

Componentes del prototipo, qué aporta Ray a cada uno y dónde están los puntos únicos de
fallo (SPOF). Está dibujado a partir del código de `ray_proto/` en `ray-prototype`
(29-nov-2026). Lo que todavía no existe aparece con borde discontinuo y marcado
**pendiente**.

> Estado de esta rama de trabajo: el driver R6 (#32) implementa PUT/GET/DELETE/LIST. EX6
> (#46) añade espera de quórum con `ray.wait`, validación de nodos físicos distintos y
> reintentos ante respuestas ambiguas. Los PRs todavía requieren integración en
> `ray-prototype`.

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
    classDef pendiente stroke-dasharray:6 4,stroke-width:2px
    class GCS,M spof
    style MAQ stroke:#c0392b,stroke-width:2px
```

| Componente | Código | Qué guarda | Cómo se encuentra |
|---|---|---|---|
| Cliente + driver | [`driver.py`](../../ray_proto/driver.py) (#32/#46) | Nada duradero; es el dueño de los `ObjectRef` en tránsito | Conecta los handles registrados con metadata y actores de almacenamiento |
| MetadataService | [`metadata_actor.py`](../../ray_proto/metadata_actor.py), [`metadata_log.py`](../../ray_proto/metadata_log.py) | Objetos, versiones, réplicas, cola de borrados, membresía y `request_id` recientes, en memoria; duradero en el WAL y el snapshot | `get_or_create_metadata_service` / `get_metadata_service` (`p16-metadata` en `p16`) |
| StorageNode | [`storage_actor.py`](../../ray_proto/storage_actor.py) sobre el `BlobStore` de `storage-node/app/blob_store.py` | Nada en memoria; blobs inmutables y sidecars con el SHA-256 en su directorio | `create_named_storage_node` / `get_named_storage_node` (namespace `p16-storage-v1`) |
| Nodo cabeza (GCS) | Ray | Nombres de actores, estado de los actores, membresía del clúster (en memoria) | Dirección del clúster (`ray.init`) |

Qué todavía no está completo en el código:

- **Quién crea los StorageNode, cuántos y con qué nombres.** Hoy solo existe la función que
  los crea; los tests usan nombres aleatorios.
- **Bootstrap automático del clúster.** Los actores se crean por separado; no hay un
  servicio que descubra máquinas y despliegue StorageNode por sí solo.
- **Reparación periódica y reequilibrado.** El driver recoge huérfanos que detecta durante
  operaciones, pero no sustituye el reconciliador periódico de `native-v1`.

## 2. Qué aporta Ray y qué hace la aplicación

| Componente | Qué hace Ray | Qué hace la aplicación |
|---|---|---|
| MetadataService | Ejecuta sus llamadas de una en una (sustituye al `SELECT … FOR UPDATE`); lo reinicia si muere y vuelve a llamar al constructor; lo mantiene vivo aunque termine el driver (`detached`); lo encuentra por nombre; transporta argumentos y excepciones | Comprueba las precondiciones; escribe cada mutación en el WAL con `fsync` antes de responder; hace snapshots; reconstruye el estado en el constructor; hace idempotente el commit con `request_id` |
| StorageNode | Lo reinicia (`max_restarts=1`), lo mantiene vivo sin driver y lo encuentra por nombre; transporta los bytes como argumento | Verifica el SHA-256 al escribir y al leer; escribe con temporal + `fsync` + renombrado atómico; reabre sus blobs al reiniciarse |
| Driver (#32/#46) | Ejecuta las llamadas remotas, transporta datos y devuelve refs; `ray.wait` espera refs listas | Cuenta solo escrituras exitosas tras `ray.get`, elige con HRW, exige nodos físicos distintos, reintenta con el mismo `request_id`, verifica GET y limpia blobs sin referencia |
| Nodo cabeza | Registro de nombres, planificación y reinicio de actores | Nada |

El detalle, con las fuentes de Ray y la evidencia de cada punto, está en
[mapa-dependencias.md](mapa-dependencias.md) y
[dependencias-notas.md](dependencias-notas.md).

## 3. Puntos únicos de fallo

| SPOF | Por qué | Si cae | Qué se conserva |
|---|---|---|---|
| **MetadataService** | Un solo actor; su WAL está en el disco de un solo nodo | Toda operación falla mientras se reinicia (unos 1,5 s medidos, con `ActorUnavailableError`); las llamadas en vuelo quedan con resultado desconocido | Todo lo confirmado, si sobrevive su disco. Si se pierde el disco, se pierden los metadatos aunque los blobs sigan en los StorageNode |
| **Nodo cabeza (GCS)** | Sin tolerancia a fallos del GCS (necesitaría Redis externo), guarda su estado en memoria | Cae el clúster entero: actores y registro de nombres | Los datos en disco (WAL, snapshot, blobs), pero hay que volver a crear los actores |
| **La máquina** | En local, el clúster tiene un solo nodo: todos los actores comparten máquina y disco | Cae todo. Las dos réplicas de un objeto están en la misma máquina, así que no aíslan fallos | Lo que haya en el disco local |
| **El driver que arranca el clúster** | Con `ray.init()` sin dirección (como en los tests), el clúster lo arranca ese driver y se apaga con él | Se apaga el clúster, aunque los actores sean `detached` | Los datos en disco |

No son SPOF:

- **Un StorageNode**, mientras haya RF = 2 copias en nodos distintos. En local "distintos"
  significa dos actores distintos, no dos máquinas.
- **Un cliente cualquiera** en un clúster levantado aparte (`ray start --head`): cada
  cliente es su propio driver, y su caída solo afecta a sus operaciones en vuelo y a los
  `ObjectRef` de los que es dueño.

## 4. Reinicio de un actor (implementado)

Es el único flujo que ya está completo en el código: el mismo patrón para el
MetadataService y para el StorageNode.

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

## 5. Flujos del driver (#32/#46)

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

### GET con verificación y fallback

El driver obtiene el objeto y sus réplicas en una llamada del MetadataService, ordena las
réplicas por HRW y lee una a una. Verifica el checksum del objeto confirmado; marca como
CORRUPT/MISSING las copias que lo requieren y devuelve la primera copia válida. Si una
réplica está caída, intenta la siguiente. Si ninguna es válida, devuelve `DataUnavailable`.

### DELETE y LIST

DELETE llama `mark_deleted` para quitar el objeto de lecturas y procesa la cola de borrado
físico en los StorageNode disponibles. Los fallos quedan en la cola para reintento. LIST
consulta objetos activos al MetadataService con prefijo, cursor y límite.

Los flujos experimentales adaptados de `escenarios/` y sus límites están en
[`escenarios/ray/README.md`](../../escenarios/ray/README.md); los resultados observados se
enlazan en [`experimentos.md`](experimentos.md).

## 6. Imágenes exportadas

Para la memoria y las diapositivas, generadas con `mermaid-cli` 11.4.0 a partir de los
bloques de este archivo (GitHub ya renderiza los bloques Mermaid):

| Diagrama | SVG | PNG |
|---|---|---|
| Componentes y SPOF (§1) | [arquitectura-componentes.svg](img/arquitectura-componentes.svg) | [arquitectura-componentes.png](img/arquitectura-componentes.png) |
| Reinicio de un actor (§4) | [arquitectura-reinicio-actor.svg](img/arquitectura-reinicio-actor.svg) | [arquitectura-reinicio-actor.png](img/arquitectura-reinicio-actor.png) |

Los bloques Mermaid son la fuente actualizada en esta rama. **Los SVG/PNG enlazados todavía
corresponden a la versión anterior**: no fue posible regenerarlos aquí porque npm perdió la
conexión al descargar `@mermaid-js/mermaid-cli` (`ECONNRESET`). Antes de usar esas imágenes
exportadas, hay que regenerarlas. Con el bloque copiado en un archivo
`.mmd`:

    npx -y @mermaid-js/mermaid-cli@11.4.0 -i diagrama.mmd -o docs/fase1/img/diagrama.svg -b white
    npx -y @mermaid-js/mermaid-cli@11.4.0 -i diagrama.mmd -o docs/fase1/img/diagrama.png -b white -s 2
