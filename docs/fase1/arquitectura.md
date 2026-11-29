# Arquitectura de la versión Ray (`ray-prototype`)

Componentes del prototipo, qué aporta Ray a cada uno y dónde están los puntos únicos de
fallo (SPOF). Está dibujado a partir del código de `ray_proto/` en `ray-prototype`
(29-nov-2026). Lo que todavía no existe aparece con borde discontinuo y marcado
**pendiente**.

> Estado: el driver con las operaciones put/get/delete/list (#32) **no existe todavía**.
> Los componentes están completos; los flujos PUT y GET quedan en `TODO` (§5) hasta que el
> driver esté en la rama.

## 1. Componentes

```mermaid
flowchart TB
    subgraph MAQ["Una sola máquina: clúster Ray local de un nodo ⚠ SPOF"]
        direction TB
        D["Cliente + driver<br/>(mismo proceso Python)<br/>put · get · delete · list<br/>dueño de los ObjectRef<br/>PENDIENTE #32"]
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
    D -- "put(blob_id, bytes, sha256)<br/>get · delete" --> S1 & S2 & S3
    M -- "WAL con fsync antes de responder;<br/>snapshot atómico" --> MD
    S1 -- "tmp + fsync + rename" --> B1
    S2 --> B2
    S3 --> B3
    GCS -. "ray.get_actor por nombre<br/>reinicia si el proceso muere" .-> M
    GCS -.-> SN

    classDef spof fill:#fde2e2,stroke:#c0392b,stroke-width:2px,color:#000
    classDef pendiente stroke-dasharray:6 4,stroke-width:2px
    class GCS,M spof
    class D pendiente
    style MAQ stroke:#c0392b,stroke-width:2px
```

| Componente | Código | Qué guarda | Cómo se encuentra |
|---|---|---|---|
| Cliente + driver | `ray_proto/driver.py` (**pendiente**, #32) | Nada duradero; es el dueño de los `ObjectRef` en tránsito | — |
| MetadataService | [`metadata_actor.py`](../../ray_proto/metadata_actor.py), [`metadata_log.py`](../../ray_proto/metadata_log.py) | Objetos, versiones, réplicas, cola de borrados, membresía y `request_id` recientes, en memoria; duradero en el WAL y el snapshot | `get_or_create_metadata_service` / `get_metadata_service` (`p16-metadata` en `p16`) |
| StorageNode | [`storage_actor.py`](../../ray_proto/storage_actor.py) sobre el `BlobStore` de `storage-node/app/blob_store.py` | Nada en memoria; blobs inmutables y sidecars con el SHA-256 en su directorio | `create_named_storage_node` / `get_named_storage_node` (namespace `p16-storage-v1`) |
| Nodo cabeza (GCS) | Ray | Nombres de actores, estado de los actores, membresía del clúster (en memoria) | Dirección del clúster (`ray.init`) |

Qué todavía no está en el código:

- **Quién crea los StorageNode, cuántos y con qué nombres.** Hoy solo existe la función que
  los crea; los tests usan nombres aleatorios.
- **El reparto de réplicas.** El plan es reutilizar el HRW de `gateway/app/placement.py`;
  no hay código Ray que lo use.
- **La recolección de blobs huérfanos y la reparación.** No hay un equivalente al
  reconciliador de `native-v1`.

## 2. Qué aporta Ray y qué hace la aplicación

| Componente | Qué hace Ray | Qué hace la aplicación |
|---|---|---|
| MetadataService | Ejecuta sus llamadas de una en una (sustituye al `SELECT … FOR UPDATE`); lo reinicia si muere y vuelve a llamar al constructor; lo mantiene vivo aunque termine el driver (`detached`); lo encuentra por nombre; transporta argumentos y excepciones | Comprueba las precondiciones; escribe cada mutación en el WAL con `fsync` antes de responder; hace snapshots; reconstruye el estado en el constructor; hace idempotente el commit con `request_id` |
| StorageNode | Lo reinicia (`max_restarts=1`), lo mantiene vivo sin driver y lo encuentra por nombre; transporta los bytes como argumento | Verifica el SHA-256 al escribir y al leer; escribe con temporal + `fsync` + renombrado atómico; reabre sus blobs al reiniciarse |
| Driver (pendiente) | Lanzará las escrituras en paralelo y esperará con `ray.wait`; transporta los datos por el object store | Contar solo los éxitos (`ray.get` de cada referencia lista), reintentar con el mismo `request_id`, elegir los nodos con HRW, recolectar huérfanos |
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

## 5. Flujos PUT y GET (`TODO` #32)

Se dibujarán a partir del código del driver cuando esté en `ray-prototype`. Tienen que
mostrar lo que pide el [contrato](contrato.md) (todavía en la rama `docs/36-contrato`,
issue #36) y lo que el MetadataService ya ofrece:

- **PUT:** `reserve` → escritura del blob en RF StorageNode en paralelo → espera de W = 2
  éxitos (`ray.wait` + `ray.get` de cada referencia) → `commit_version(request_id=…)` →
  respuesta. Debe verse qué pasa si un nodo falla, si no se llega a W y si el driver cae
  antes del commit.
- **GET:** `find_active_with_replicas` → lectura de una réplica en un StorageNode → el
  nodo verifica el SHA-256 → si falla, la siguiente réplica → `NO_DISPONIBLE` si no queda
  ninguna.
- **DELETE y LIST:** solo metadatos (`mark_deleted`, `list_objects`), más el borrado físico
  diferido.

## 6. Imágenes exportadas

Para la memoria y las diapositivas, generadas con `mermaid-cli` 11.4.0 a partir de los
bloques de este archivo (GitHub ya renderiza los bloques Mermaid):

| Diagrama | SVG | PNG |
|---|---|---|
| Componentes y SPOF (§1) | [arquitectura-componentes.svg](img/arquitectura-componentes.svg) | [arquitectura-componentes.png](img/arquitectura-componentes.png) |
| Reinicio de un actor (§4) | [arquitectura-reinicio-actor.svg](img/arquitectura-reinicio-actor.svg) | [arquitectura-reinicio-actor.png](img/arquitectura-reinicio-actor.png) |

Si se cambia un diagrama, hay que volver a exportarlo. Con el bloque copiado en un archivo
`.mmd`:

    npx -y @mermaid-js/mermaid-cli@11.4.0 -i diagrama.mmd -o docs/fase1/img/diagrama.svg -b white
    npx -y @mermaid-js/mermaid-cli@11.4.0 -i diagrama.mmd -o docs/fase1/img/diagrama.png -b white -s 2
