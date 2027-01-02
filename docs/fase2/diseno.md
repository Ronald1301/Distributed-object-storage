# Diseño de Bóveda (versión final, sin Ray)

Este documento explica cómo está construido Bóveda y por qué, y cómo responde a cada pregunta
del enunciado (`docs/ORIENTACION.md`). El manejo desde la consola está en
[GUIA_CLI.md](GUIA_CLI.md).

## 1. Idea general

Bóveda es un almacén distribuido de objetos (bucket + clave → bytes + metadatos) formado por
**nodos iguales**:

```text
        cliente (consola, interfaz web, curl)          ← puede hablar con CUALQUIER nodo
           │            │             │
      ┌────▼───┐   ┌────▼───┐    ┌────▼───┐
      │ node1  │◄─►│ node2  │◄──►│ node3  │ ◄─► … nodeK (se añaden en caliente)
      │ API    │   │ API    │    │ API    │
      │ bloques│   │ bloques│    │ bloques│      cada nodo: API + coordinador + bloques en disco
      │ SQLite │   │ SQLite │    │ SQLite │      + réplica local de metadatos + membresía (gossip)
      └────────┘   └────────┘    └────────┘      + detector de fallos + reparación propia
```

No hay gateway, ni base de datos central, ni líder, ni reconciliador central. Cada decisión
distribuida la toma cada nodo con su vista local y reglas deterministas:

- dónde va cada objeto (HRW);
- qué versión gana (sello HLC);
- quién está caído (heartbeats);
- qué hay que copiar o borrar (anti-entropía y entrega).

Todo con algoritmos programados en la aplicación.

| Módulo (`node/app/`) | Responsabilidad |
|---|---|
| `coordinator.py` | Atiende PUT/GET/HEAD/DELETE/LIST que llegan a este nodo: ubicación, troceado, quórums, read-repair |
| `placement.py` | Weighted Rendezvous Hashing (HRW) |
| `membership.py` | Tabla de miembros replicada por gossip (LWW) y detector de fallos local |
| `hlc.py` | Reloj lógico híbrido: sellos de versión con orden total |
| `repair.py` | Ciclo de reparación de cada nodo: anti-entropía, re-replicación, entrega, GC, drenado, scrub |
| `blob_store.py` | Bloques inmutables en disco con SHA-256, escritura atómica (tmp + fsync + rename) |
| `meta_store.py` | Réplica local de metadatos en SQLite (WAL, `synchronous=FULL`) |
| `rpc.py` / `local_ops.py` / `api_internal.py` | Protocolo entre nodos sobre HTTP |
| `faults.py` | Inyección de fallos de red (particiones, retraso, pérdida) para las pruebas |
| `docker_admin.py`, `local_admin.py` | Crear y parar nodos con la API de Docker o, sin Docker, como procesos de esta máquina (sólo infraestructura) |
| `api_objects.py`, `api_cluster.py`, `static/` | API pública, administración e interfaz web |

## 2. Identidad y metadatos

- **Id estable del objeto:** `object_id = SHA-256(bucket \0 clave)` en base32 de Crockford.
  Cualquier nodo lo calcula sin preguntar a nadie, y no cambia aunque el objeto se sobrescriba
  o se mueva de nodo.
- **Versiones:** cada escritura crea un `version_id` (ULID) y un sello HLC
  `"<ms>.<contador>.<nodo>"`. Los sellos se comparan como texto y forman un orden total. Dos
  nodos que comparan las mismas versiones eligen siempre la misma ganadora.
- **Bloques:** el cuerpo se trocea en bloques de `CHUNK_SIZE_KB`, 4 MB por defecto. Cada bloque
  es un blob inmutable con id ULID y su SHA-256. Un objeto nuevo nunca reescribe bloques
  existentes: escribe bloques nuevos y luego publica el registro que los referencia.
- **Registro de metadatos** (una fila por objeto en la SQLite de cada réplica): bucket, clave,
  versión, `version_id`, `deleted`, tamaño, ETag (SHA-256 completo), tipo, metadatos de
  usuario, lista de bloques `{blob_id, size, sha256}`, fechas y coordinador. Los registros
  sustituidos se apuntan en `superseded` para borrar sus bloques más tarde.

**Dueño de los metadatos:** los mismos N nodos que guardan los datos del objeto son los dueños
de su registro. No hay un catálogo global. La lista de un bucket se obtiene preguntando a los
nodos vivos y fusionando por versión.

## 3. Ubicación: HRW con pesos

Para cada objeto, cada nodo ACTIVE recibe la puntuación `-peso / ln(u)`, donde
`u = hash(object_id, node_id) ∈ (0,1)`. Ordenar por esa puntuación da la **lista de
preferencia** del objeto. Las propiedades que interesan son éstas:

- determinista;
- réplicas siempre en nodos distintos;
- al añadir o quitar un nodo sólo se mueve ~1/N de las réplicas;
- la carga es proporcional al peso, igual que el *straw2* de CRUSH.

`node/tools/simulate_placement.py` lo compara con módulo y con anillo consistente.

A partir de esa lista se definen tres conjuntos:

| Conjunto | Definición | Uso |
|---|---|---|
| **deseados** | Los N primeros de la lista, sólo por membresía (no por salud) | Dónde *deberían* estar los datos; un fallo pasajero no lo cambia |
| **responsables** | Los N primeros que «cuentan para durabilidad»: ACTIVE y no DOWN, o DOWN desde hace menos de `REPAIR_DELAY` | A quién se re-replica. Un reinicio corto no mueve datos |
| **candidatos de escritura** | Nodos vivos en orden de preferencia | Si un deseado está caído, el PUT usa el siguiente (*sloppy quorum*) y esa copia se entrega después (*hinted handoff*) |

## 4. Escritura: cuándo es durable

Lo que hace el nodo que recibe el PUT (cualquiera):

1. Calcula `object_id` y los destinos: los N primeros candidatos de escritura.
2. Lee en paralelo los metadatos actuales con quórum R, para que el sello nuevo sea mayor que
   el de la versión que sustituye (el HLC observa el sello leído).
3. Trocea el cuerpo y envía cada bloque a todos los destinos en paralelo, con memoria acotada
   a un bloque cada vez. Cada destino:
   - recalcula el SHA-256;
   - si no coincide responde 422 y **no deja ningún fichero**;
   - si coincide escribe en `tmp/`, hace `fsync` y renombra de forma atómica.

   Un destino que falla un bloque queda fuera.
4. Si quedan menos de W destinos con todos los bloques, aborta: **503 y no se publica nada**.
   La versión anterior sigue intacta y los bloques sueltos los recoge la GC como huérfanos.
5. Envía el registro a los destinos. Cada uno lo fusiona por sello (LWW) en SQLite con `fsync`.
6. Con **W** confirmaciones responde 201 (o 200 si sustituía a otra versión). Con menos de W
   responde 503 con **resultado incierto**: algunos nodos pueden haber aplicado ya el registro
   nuevo, y esa versión puede acabar ganando por LWW.

> **Reconocimiento durable:** un 2xx significa que el objeto completo (bloques verificados) y
> su registro están en almacenamiento estable en al menos W nodos distintos. Con W=2, perder
> cualquier nodo después del 2xx no pierde la escritura.

## 5. Lectura

1. Pide el registro en paralelo a los N primeros candidatos vivos, en orden de preferencia, y
   exige al menos R respuestas. Si no llega a R, pregunta a los siguientes.
2. Gana el sello mayor. Las réplicas atrasadas se corrigen en segundo plano (**read-repair**).
3. Lee cada bloque de la primera copia disponible y comprueba su SHA-256 **antes** de enviar
   ese bloque al cliente. Una copia corrupta se descarta: se prueba la siguiente, se avisa al nodo
   que la tenía, que la retira y la repone, y se registra el evento. El cliente nunca recibe
   bytes corruptos ni un 5xx por una sola réplica mala. El primer bloque se verifica antes de
   empezar la respuesta y los demás conforme se envían: si de un bloque posterior no queda
   ninguna copia válida accesible, la respuesta se corta a medias.
4. Responde 404 si el registro ganador es una lápida o no existe. Responde 503 en tres casos:
   - contestan menos de R nodos;
   - nadie tiene el registro y, entre los que contestaron, hay menos de R dueños (deseados ∪
     responsables), porque no puede asegurar que el objeto no exista;
   - el registro existe, pero no hay ninguna copia válida accesible de su primer bloque.

Las cabeceras de respuesta muestran qué pasó: `X-Coordinator`, `X-Served-By`,
`X-Read-Attempts`, `X-Object-Version`…

## 6. Borrado

DELETE escribe una **lápida**: un registro `deleted=true` con sello nuevo y quórum W, que se
replica como cualquier versión. Así un nodo que vuelve con la versión vieja no la «resucita»,
porque la lápida tiene un sello mayor y gana. Los bloques se borran pasado `DELETE_GRACE`. La
lápida se conserva `TOMBSTONE_TTL` (24 h por defecto) y después se elimina en todas las réplicas.

## 7. Modelo de consistencia

- **Sin fallos ni particiones:** con R + W > N (2 + 2 > 3), toda lectura consulta al menos una
  réplica que tiene la última escritura confirmada. Se lee lo último escrito.
- **Con fallos:** el sistema prefiere **disponibilidad** (AP). Si los deseados no responden,
  se escribe en los siguientes de la lista (sloppy quorum). Mientras haya W nodos alcanzables
  se puede escribir, y mientras quede una copia accesible se puede leer.
- **Con partición:** cada lado que tenga al menos W nodos acepta escrituras. Al curar la red,
  la anti-entropía converge todas las réplicas a la versión de sello mayor (**last-writer-wins**).
  Un lado con menos de W nodos rechaza las escrituras con 503.
- **Escrituras concurrentes a la misma clave:** una gana y la otra se pierde (LWW), pero todas
  las réplicas acaban con la misma. No hay
  versiones hermanas ni relojes vectoriales.
- **Lecturas de tu propia escritura:** sí cuando no hay partición. Si el cliente cambia de lado
  durante una partición, puede ver la versión del otro lado hasta que se cure.

## 8. Membresía y detección de fallos

Hay dos dimensiones por nodo:

| Membresía (decisión administrativa, **replicada**) | Salud (observada, **local**) |
|---|---|
| ACTIVE · DRAINING · DECOMMISSIONED, más el peso | HEALTHY · SUSPECT · DOWN · RECOVERING |
| Tabla con un sello HLC por entrada; **gossip push-pull** cada segundo con `GOSSIP_FANOUT` nodos al azar; gana el sello mayor | Cada nodo sondea a todos los demás (`/internal/ping`) cada `HEARTBEAT_INTERVAL` |
| Cualquier nodo acepta `drain`, `weight`, `forget`… y la epidemia lo lleva a todos en O(log n) rondas | `SUSPECT_AFTER` fallos → SUSPECT, `DOWN_AFTER` → DOWN, y vuelta por RECOVERING tras `RECOVER_AFTER` respuestas |

Detalles del funcionamiento:

- **Alta:** un nodo nuevo arranca con `SEEDS`, que pueden ser cualquier nodo vivo. Se anuncia
  por gossip y los demás empiezan a sondearlo.
- **Detección pasiva:** un error en una petición real también cuenta como fallo. Así la caída
  se ve antes que con sólo los heartbeats.
- **Vistas distintas:** dos nodos pueden discrepar un momento sobre la salud de un tercero.
  Las reglas de reparación están hechas para ser seguras con vistas distintas (sección 9).
- **Rejoin:** si un nodo deja de ver a todos sus pares, vuelve a contactar con las semillas.

## 9. Reparación descentralizada

Cada nodo ejecuta su propio ciclo cada `REPAIR_INTERVAL`, y enseguida tras un evento: caída
detectada, nodo nuevo, bloque corrupto…

1. **Anti-entropía de metadatos:** envía `(id, versión)` de cada registro a los otros
   responsables. Cada uno contesta qué tiene más nuevo y qué le falta. La fusión LWW es
   idempotente, así que repetir mensajes no hace daño.
2. **Convergencia de datos:** si soy responsable de un objeto y me falta un bloque, lo pido a
   otra copia, verifico su SHA-256 y lo guardo. Así se re-replica lo de un nodo caído
   (pasado `REPAIR_DELAY`) y se rellena un nodo nuevo o recuperado.
3. **Entrega:** si tengo una copia que ya no me toca (sloppy quorum, nodo nuevo, drenado…),
   pregunto a los N responsables. **Sólo si los N confirman** que la tienen completa y que se
   consideran responsables, borro la mía. Por eso el número de copias nunca baja de N por una
   entrega, aunque las vistas difieran.
4. **Recolección de basura:**
   - bloques de versiones sustituidas o borradas, pasado `DELETE_GRACE`;
   - bloques huérfanos sin registro (PUT abortado), pasado `ORPHAN_GRACE`;
   - lápidas caducadas.
5. **Drenado:** un nodo DRAINING que ya entregó todo pasa solo a DECOMMISSIONED.
6. **Scrub** (otro ciclo, cada `SCRUB_INTERVAL`): recalcula el SHA-256 de todos los bloques del
   disco. Un bloque corrupto se retira y el paso 2 lo repone desde una copia sana.

`GET /cluster/check` (o `./boveda check`) comprueba la convergencia. Para cada objeto mira si
las N copias completas están en los N responsables, y clasifica los demás casos en copias de
menos, de más, fuera de sitio o sin copia.

## 10. Integridad (corrupción silenciosa)

| Dónde | Qué se comprueba |
|---|---|
| Escritura de cada bloque | SHA-256 enviado = SHA-256 recibido. Si no coinciden: 422 y nada en disco |
| Lectura | SHA-256 de cada bloque antes de enviarlo; una copia mala se salta y se repara |
| Re-replicación | El bloque copiado se verifica antes de guardarse |
| Scrub periódico | Todo el disco, también lo que nadie lee |
| ETag | SHA-256 del objeto completo (`./boveda verify` lo compara con un fichero local) |

## 11. Cambios de capacidad

| Cambio | Efecto |
|---|---|
| **Añadir nodo** (`add`, botón ＋ de la interfaz, o un proceso con `SEEDS`) | Entra ACTIVE; HRW le asigna ~1/N de las réplicas; la convergencia se las copia y la entrega las borra de los nodos que dejan de ser responsables |
| **Peso** | Cambia su parte de forma proporcional; se reequilibra solo |
| **Drenar** | Deja de ser candidato; sus copias pasan a otros; termina en DECOMMISSIONED y puede apagarse sin pérdida. Si quedaran menos de N nodos activos, conserva sus copias hasta que haya sitio |
| **Olvidar** (`forget`) | Se da por perdido ya: re-replicación inmediata sin esperar `REPAIR_DELAY` |

## 12. Sin puntos únicos de fallo

| Componente | ¿Su caída para el servicio? | Por qué |
|---|---|---|
| Cualquier nodo | No | Cualquier otro nodo coordina; los datos y metadatos tienen N copias; con N=3 y W=2 se sigue escribiendo y leyendo con un nodo caído (y leyendo con dos) |
| El nodo al que se conecta el cliente | No | La consola y la interfaz web cambian solas a otro nodo vivo |
| Metadatos | No | Replicados N veces junto a los datos; no hay catálogo central |
| Membresía | No | Replicada en todos por gossip; cualquier nodo acepta cambios |
| Detector de fallos | No | Cada nodo tiene el suyo |
| Reparación | No | Cada nodo repara lo suyo; no hay reconciliador |
| Semillas (`SEEDS`) | No | Sólo se usan para entrar; cualquier nodo vivo sirve de semilla |
| Docker | No para el servicio | Sólo se usa para *crear o parar* contenedores en la demo. Los nodos se comunican por HTTP propio; también funciona sin Docker (modo `local`) |

## 13. Qué hacen las librerías y qué hace la aplicación

No se usa ninguna librería ni servicio que tome decisiones distribuidas: ni consenso, ni
elección de líder, ni descubrimiento, ni colas, ni bases de datos replicadas, ni Ray.

| Pieza | Qué hace | Qué **no** hace (lo hace la aplicación) |
|---|---|---|
| FastAPI | Enrutar peticiones HTTP y validar parámetros | Nada de replicación, quórums ni membresía |
| uvicorn | Servidor HTTP de cada nodo | — |
| httpx | Cliente HTTP entre nodos (y con el socket de Docker) | Reintentos y cambio de nodo: los decide la aplicación |
| SQLite (biblioteca estándar) | Guardar en disco la réplica **local** de metadatos de un nodo | No es distribuida ni se replica sola; la replicación es nuestra (quórums, anti-entropía, LWW) |
| Docker Engine API | Crear, parar y borrar contenedores para la demo | No interviene en datos, membresía ni detección de fallos |
| Biblioteca estándar de Python (`hashlib`, `asyncio`, `urllib`…) | SHA-256, concurrencia, cliente HTTP de la consola | — |

**Implementado en la aplicación:**

- HRW con pesos;
- reloj HLC y LWW;
- quórums N/W/R, sloppy quorum y hinted handoff;
- read-repair y anti-entropía;
- gossip de membresía y detector de fallos por heartbeats;
- re-replicación, entrega segura, GC, drenado y scrub;
- troceado y verificación por bloque;
- inyección de fallos.

## 14. Fallos que tolera (N=3, W=2, R=2)

| Situación | Lecturas | Escrituras | Después |
|---|---|---|---|
| 1 nodo caído | Sí | Sí | Pasado `REPAIR_DELAY`, vuelve a haber 3 copias |
| 2 nodos caídos a la vez | Sí (queda ≥ 1 copia) | Sí, si quedan ≥ 2 nodos vivos | Re-replicación a 3 copias con los que quedan |
| Nodo congelado o lento | Sí (tiempo de espera y otra copia) | Sí | — |
| Pérdida de mensajes | Sí (reintento y otra copia) | Sí | La anti-entropía completa lo que faltó |
| Partición | Sí en cada lado | Sí en cada lado con ≥ W nodos | LWW al curar |
| Copia corrupta | Sí (se salta) | — | Scrub o lectura la reponen |
| Sin W al guardar los bloques de un PUT | Versión anterior | 503, nada publicado | GC de huérfanos |
| Sin W al publicar los metadatos de un PUT | Versión anterior o nueva | 503, resultado incierto | LWW: si algún nodo aplicó el registro, puede ganar la versión nueva |

Con `REPLICATION_FACTOR=5 WRITE_QUORUM=3 READ_QUORUM=3` se toleran 2 caídas manteniendo el
quórum estricto. Hay un test con 7 nodos que lo comprueba.

## 15. Limitaciones conocidas

- **LWW pierde una de dos escrituras concurrentes** a la misma clave. No hay
  versiones hermanas.
- **Relojes:** el HLC ordena bien aunque los relojes difieran. Pero un nodo con el reloj muy
  adelantado gana los empates entre escrituras *concurrentes*. Una escritura que *conoce* la
  anterior siempre gana, porque observa su sello.
- **Lápidas:** si un nodo vuelve tras estar caído más que `TOMBSTONE_TTL` con una versión que
  luego se borró, puede resucitarla. Se mitiga con un TTL mayor que la caída más larga
  esperable, o con `forget`.
- **Coste de la anti-entropía:** compara listas de (id, versión) con cada responsable; no usa
  árboles de Merkle. Basta para el tamaño del proyecto.
- **LIST:** pregunta a todos los nodos vivos (O(nodos)). No hay índice global.
- **Seguridad:** sin autenticación. Los nodos montan el socket de Docker como root para poder
  crear nodos desde la consola o la interfaz; es sólo para la demo y se desactiva con
  `DOCKER_ADMIN=0`.

## 16. Comparación con sistemas reales

| Aspecto | Bóveda | Amazon S3 | Ceph RADOS | MinIO |
|---|---|---|---|---|
| Arquitectura | Nodos iguales, sin líder | Servicio gestionado, interno no público | OSDs + monitores (Paxos) para el mapa del clúster | Nodos iguales en *server pools* |
| Ubicación | HRW con pesos | No público | CRUSH (straw2 ≈ HRW con pesos) | Hash de la clave → *erasure set* |
| Redundancia | Réplicas N | Réplicas/EC entre zonas | Réplicas o *erasure coding* | *Erasure coding* |
| Durabilidad del ACK | W copias con fsync | Varias zonas | Todas las réplicas del PG | Quórum de escritura del EC |
| Consistencia | R+W>N; AP con sloppy quorum; LWW | Fuerte de lectura tras escritura (desde 2020) | Fuerte (primario del PG) | Fuerte (quórum + bloqueo distribuido) |
| Membresía | Gossip + heartbeats propios | — | Monitores con Paxos | Configuración estática de pools |
| Integridad | SHA-256 por bloque + scrub | Checksums | Deep scrub | Bitrot (HighwayHash) + heal |
| Reparación | Cada nodo, anti-entropía + entrega | Interna | Recovery/backfill por PG | Heal en segundo plano |

Esta tabla compara decisiones de diseño y no declara compatibilidad de API. La principal diferencia:
Ceph y MinIO dan consistencia fuerte con un componente de
consenso (monitores de Ceph) o con bloqueos distribuidos. Bóveda evita ambos, porque el curso
no permite delegarlos en librerías y porque un líder sería un punto de fallo. A cambio acepta
LWW, que es la familia de diseño de Dynamo, Cassandra y Riak.

## 17. Pruebas

- **Unitarias y de escenarios** (`node/tests/`): clúster virtual de 3 a 10 nodos en un solo
  proceso, con red simulada que reproduce caídas, congelaciones y tiempos de espera. Cubren:
  - ubicación HRW;
  - quórums;
  - caídas por turnos y dobles;
  - sloppy quorum;
  - particiones;
  - corrupción;
  - escalado, drenado y pesos;
  - N=5;
  - administración con Docker (contra un Docker simulado);
  - la consola.

  Se ejecutan con `cd node && python3 -m unittest discover -s tests -t .`.
- **Extremo a extremo** (`tests/e2e_test.py`): contra un clúster real de 4 o más nodos.
- **Escenarios de demo** (`escenarios/*.txt`): con `./boveda run`, descritos en la guía.
