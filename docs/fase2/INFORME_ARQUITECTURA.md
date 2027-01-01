# Informe de arquitectura — Bóveda (P16, versión nativa sin Ray)

**Proyecto:** P16 · Servicio distribuido de almacenamiento de objetos
**Equipo:** Ronald Provance Valladares y Agustin A. Carbajal Romero
**Repositorio:** https://github.com/Ronald1301/Distributed-object-storage
**Entrega:** informe de arquitectura de la versión nativa, 1 de enero de 2027

---

## 0. Resumen

Bóveda es un almacén de objetos (`bucket + clave → bytes + metadatos`) formado por **nodos
iguales**. No hay gateway, base de datos central, líder ni reconciliador central. Cada nodo atiende
la API, guarda bloques en su disco y una réplica local de los metadatos que le corresponden,
detecta fallos de los demás y repara sus propias copias.

| Decisión | Mecanismo propio | Dónde |
|---|---|---|
| Ubicación de réplicas | Weighted Rendezvous Hashing (HRW) | `placement.py` |
| Orden de versiones | Reloj lógico híbrido (HLC) + last-writer-wins (LWW) | `hlc.py`, `meta_store.py` |
| Cuándo es durable una escritura | Quórum W con `fsync` + verificación SHA-256 por bloque | `coordinator.py`, `blob_store.py` |
| Membresía | Tabla replicada por gossip push-pull (LWW por sello HLC) | `membership.py` |
| Detección de fallos | Heartbeats; cada nodo tiene su detector local | `membership.py`, `node.py` |
| Reparación | Anti-entropía, re-replicación, entrega segura, GC, scrub, en cada nodo | `repair.py` |

Lo que en la Fase 1 hacía Ray (o PostgreSQL en la línea base `native-v1`) lo hace ahora el código
del proyecto. No se usa ninguna biblioteca que tome decisiones distribuidas
(`node/requirements.txt`: `fastapi`, `uvicorn`, `httpx`).

**Configuración con la que se defiende la tolerancia a dos fallos:** N=5, W=3, R=3 con al menos
7 nodos. Los valores por defecto de `docker-compose.yml` (N=3, W=2, R=2) toleran **un** fallo sin
perder escrituras confirmadas; por qué se necesita W=3 para dos fallos se razona en el apartado 5.2.

---

## 1. Servicio y garantías

### 1.1 Clientes y operaciones

- **Clientes:** aplicaciones por HTTP (API REST en cualquier nodo), la consola `./boveda` y la
  interfaz web `/ui`. El cliente puede hablar con **cualquier** nodo; la consola y la interfaz
  cambian solas a otro nodo vivo si el elegido cae.
- **Operaciones:** `PUT`, `GET`, `HEAD`/metadatos, `DELETE` y `LIST` de objetos identificados por
  `(bucket, clave)`. Hay además operaciones de administración (crear, parar, drenar, ponderar y
  olvidar nodos; `GET /cluster/check` para comprobar convergencia) que no forman parte del contrato
  de datos.

### 1.2 Resultados observables prometidos

| Operación | Resultado observable |
|---|---|
| `PUT` | **2xx** (201 si crea, 200 si sustituye): el objeto completo, con los bloques verificados, y su registro de metadatos están en almacenamiento estable (`fsync`) en **al menos W nodos distintos**. **503**: no se publicó nada y la versión anterior sigue intacta. **422**: un bloque llegó con un SHA-256 distinto y no se guardó |
| `GET` | Los bytes del objeto con el **sello mayor** entre los nodos consultados, con cada bloque verificado por SHA-256 **antes** de enviarse. **404** si el registro ganador es una lápida o no existe. **503** si no se puede confirmar (responden menos de R nodos) |
| `DELETE` | **204**, exista o no el objeto (idempotente). Escribe una lápida con quórum W |
| `HEAD` | Metadatos (tamaño, ETag SHA-256, tipo, metadatos de usuario, versión) |
| `LIST` | Objetos del bucket fusionando por versión lo que contestan los nodos vivos |

### 1.3 Garantías, clasificadas

**Seguridad / corrección (se afirman como garantías del diseño):**

1. *Integridad:* nunca se sirve un bloque cuyo SHA-256 no coincide; una copia corrupta se descarta
   y se repone (`diseno.md` §10).
2. *Atomicidad de publicación:* un objeto nuevo escribe bloques nuevos y **después** publica el
   registro que los referencia; un PUT que no alcanza W no publica nada.
3. *Durabilidad del ACK:* un 2xx implica W copias completas y con `fsync`.
4. *Determinismo de versiones:* dos nodos que comparan las mismas versiones eligen siempre la misma
   ganadora (orden total por sello `"<ms>.<contador>.<nodo>"`).
5. *Las lápidas no se «resucitan»:* una lápida lleva un sello mayor que la versión que borra.

**Disponibilidad y rendimiento (se declaran como objetivos, no como garantías absolutas):**

- Con R+W>N y sin particiones se lee lo último escrito.
- Con fallos el sistema prefiere **disponibilidad** (familia AP, como Dynamo): *sloppy quorum* y
  *hinted handoff*.
- Con una partición, cada lado con al menos W nodos acepta escrituras; al curarse, todas las
  réplicas convergen a la versión de sello mayor (LWW). Dos escrituras concurrentes a la misma
  clave: una se pierde, pero todas las réplicas acaban con la misma.
- Los tiempos de detección y reparación dependen de parámetros configurables (apartado 3.3).

### 1.4 Modelo de fallos

Se toleran: caída de procesos o nodos (parada o `SIGKILL`), nodo congelado o lento, pérdida de
mensajes, particiones de red y corrupción silenciosa de bloques. **No** se toleran fallos
bizantinos, ni hay autenticación (limitación declarada, apartado 6).

---

## 2. Arquitectura sin Ray

### 2.1 Nodos, procesos y canales

![Arquitectura de Boveda: procesos por nodo, almacenamiento y canales](img/arquitectura-boveda.svg)

- **Nodo:** una instancia de Docker (o un proceso local, en modo `local`) con su propio volumen,
  que simula una máquina. La caída de un nodo afecta a todo lo que aloja.
- **Procesos por nodo:** un único proceso del sistema operativo (`uvicorn` ejecutando
  `node/app/main.py`). Dentro hay **procesos lógicos** que son tareas asíncronas del mismo proceso:
  API, coordinador, heartbeat, gossip, reparación y scrub (`node.py`: `_loops`).
- **Canales:** HTTP/JSON entre nodos (`/internal/*`, `rpc.py`), con tiempo de espera por petición
  (`PEER_TIMEOUT_SECONDS`, 5 s por defecto; ×4 para transferir bloques). No hay bus de mensajes,
  cola ni servicio intermedio.
- **Docker** solo se usa para crear y parar contenedores desde la consola o la interfaz
  (`docker_admin.py`); no interviene en datos, membresía ni detección de fallos. Sin Docker, el mismo
  sistema corre como procesos locales (`local_admin.py`).

### 2.2 Qué hacía Ray y quién lo hace ahora

La tabla parte de `docs/fase1/mapa-dependencias.md` (Ray 2.60.1 en la Fase 1).

| # | Responsabilidad que asumía Ray | Quién la asume ahora y cómo |
|---|---|---|
| 1 | Reiniciar actores con estado caídos (`max_restarts`) | **El operador y cada nodo.** El contenedor se arranca con `./boveda start` (el `docker-compose.yml` usa `restart: "no"` a propósito: un nodo matado se queda muerto hasta que se arranca). Al volver, el nodo reconstruye su estado desde su disco (SQLite + bloques) y se pone al día por anti-entropía (`repair.py`) |
| 2 | Encontrar los servicios (actores con nombre, registro de nombres) | **Membresía por gossip.** Un nodo nuevo arranca con `SEEDS` (cualquier nodo vivo sirve), se anuncia y el gossip push-pull propaga la tabla de miembros (`membership.py`). No hay registro central |
| 3 | Serializar las mutaciones de metadatos (un actor síncrono `MetadataService`, SPOF declarado) | **Ningún componente serializa.** Cada réplica fusiona registros por sello HLC con merge idempotente y conmutativo en SQLite (`meta_store.py`); el orden lo da el sello, no un actor único |
| 4 | Reintentar tareas que fallan (`max_retries`) | **El coordinador.** Si un destino falla, usa el siguiente de la lista de preferencia (*sloppy quorum*); las lecturas prueban otra copia. Los reintentos del cliente se tratan en 3.1 |
| 5 | Resultado ambiguo de una llamada a actor (¿se ejecutó?) | **Quórum y publicación en dos fases.** Los bloques se escriben antes que el registro; si no se alcanza W, no se publica nada (503) y los bloques sueltos los recoge la GC como huérfanos tras `ORPHAN_GRACE`. El merge LWW es idempotente |
| 6 | Esperar W confirmaciones (`ray.wait`) | **El coordinador**, con `rpc.gather` y conteo explícito de respuestas correctas frente a `write_quorum` (`coordinator.py`) |
| 7 | Réplicas en nodos distintos (`SPREAD`, afinidad de nodo) | **HRW:** las N réplicas se toman de un ranking de nodos, por construcción en nodos distintos (`placement.py`) |
| 8 | Mover los bytes (`ObjectRef`, object store) | **HTTP entre nodos**, troceado en bloques de 4 MB con SHA-256 por bloque, con memoria acotada a un bloque cada vez |
| 9 | Observabilidad (dashboard de Ray) | `GET /cluster/check`, feed de eventos por nodo, cabeceras `X-Coordinator`, `X-Served-By`, `X-Read-Attempts`, `X-Object-Version`, e interfaz web en vivo |
| 10 | Membresía y nodo cabeza (GCS; si cae, cae el clúster) | **Cada nodo** tiene su tabla de miembros y su detector; no hay nodo cabeza. Cualquier nodo acepta cambios administrativos |
| 11 | Decisión de ubicación y planificación | **El código del proyecto:** HRW ponderado, calculado localmente por cualquier nodo sin consultar a nadie |

Además, lo que en `native-v1` delegaba PostgreSQL (orden de versiones con `SELECT … FOR UPDATE` y
exclusión mutua del reconciliador con `pg_try_advisory_lock`) **ya no se delega**: el orden lo da
el HLC y no hay reconciliador único que excluir, porque cada nodo repara lo suyo.

---

## 3. Ficha por componente

Cada ficha responde a: responsabilidad, ubicación, entradas/salidas, estado, dependencias,
protocolo, cómo decide, por qué, y respuesta a fallos propios o de dependencias. Valores por
defecto de `docker-compose.yml`.

### 3.1 Coordinador (`coordinator.py`)

- **Responsabilidad:** atender PUT/GET/HEAD/DELETE/LIST que llegan a este nodo: ubicación,
  troceado, quórums, read-repair.
- **Ubicación:** dentro de cada nodo; coordina el nodo que recibe la petición (cualquiera).
- **Entradas/salidas:** petición HTTP de cliente → respuesta (2xx/404/422/503) con cabeceras de
  diagnóstico; hacia los pares, `put_blob`, `put_records`, `get_record`, `get_blob`.
- **Estado:** ninguno propio duradero; usa el disco y los metadatos locales y la tabla de miembros.
- **Dependencias:** `membership` (candidatos vivos), `placement`, `rpc`, `blob_store`, `meta_store`, `hlc`.
- **Protocolo:** PUT (apartado 4.1): calcular `object_id` y destinos → leer metadatos actuales con
  quórum R → enviar cada bloque a todos los destinos en paralelo → si hay menos de W destinos
  completos, 503 sin publicar → enviar el registro → responder con W confirmaciones. GET (4.2).
- **Cómo decide:** los destinos son los N primeros nodos **vivos** en la lista HRW del objeto; el
  sello de la nueva versión es mayor que el de la que sustituye porque el HLC observa el sello leído.
- **Por qué:** sin líder, cualquier nodo puede coordinar; el quórum fija la garantía de durabilidad.
- **Fallos:** si un destino falla un bloque, queda fuera; si quedan menos de W, aborta (503). En
  lectura, si una copia está corrupta o no responde, prueba la siguiente. Si cae el coordinador a mitad
  de un PUT, el cliente ve un error de conexión; la versión anterior sigue intacta y los bloques
  sueltos los recoge la GC. Si el nodo que el cliente usa cae, la consola cambia a otro nodo.
- **Reintentos del cliente:** **no hay clave de idempotencia en el PUT** (no se encontró en
  `node/app`): reintentar un PUT crea otra versión con el mismo contenido y gana la de mayor sello;
  el estado final es el mismo. `DELETE` sí es idempotente (204 exista o no).

### 3.2 Ubicación (`placement.py`)

- **Responsabilidad:** decidir en qué nodos debe estar cada objeto.
- **Ubicación:** función pura, ejecutada localmente por cada nodo.
- **Entradas/salidas:** `object_id` y lista de nodos con peso → lista de preferencia ordenada.
- **Estado:** ninguno.
- **Dependencias:** la tabla de miembros (de `membership`).
- **Protocolo:** ninguno (cálculo local y determinista).
- **Cómo decide:** puntuación `-peso / ln(u)` con `u = hash(object_id, node_id) ∈ (0,1)`; ordena de
  mayor a menor. Tres conjuntos: *deseados* (N primeros por membresía, no por salud), *responsables*
  (N primeros que cuentan para durabilidad) y *candidatos de escritura* (nodos vivos en orden).
- **Por qué:** determinista, réplicas en nodos distintos, al añadir o quitar un nodo solo se mueve
  ~1/N de las réplicas y la carga es proporcional al peso (mismo principio que *straw2* de CRUSH).
  `node/tools/simulate_placement.py` lo compara con módulo y con anillo consistente.
- **Fallos:** no falla (es un cálculo). Dos nodos con vistas distintas de la membresía pueden
  calcular listas distintas; las reglas de reparación son seguras con vistas distintas (3.4).

### 3.3 Membresía y detector de fallos (`membership.py`, `node.py`)

- **Responsabilidad:** saber qué nodos existen, su peso y su estado administrativo, y cuáles están vivos.
- **Ubicación:** en cada nodo; la tabla está replicada en todos; el detector es local.
- **Entradas/salidas:** `ping` a los pares cada `HEARTBEAT_INTERVAL` (1 s); gossip push-pull cada
  `GOSSIP_INTERVAL` (1 s) con `GOSSIP_FANOUT` (3) nodos al azar; salida: estado de cada nodo.
- **Estado:** dos dimensiones. *Membresía* (ACTIVE · DRAINING · DECOMMISSIONED + peso), replicada,
  con un sello HLC por entrada y persistida en SQLite. *Salud* (HEALTHY · SUSPECT · DOWN ·
  RECOVERING), observada y local.
- **Dependencias:** `rpc`, `hlc`, `meta_store`.
- **Protocolo:** gana el sello mayor al fusionar tablas. `SUSPECT_AFTER` (2) fallos → SUSPECT;
  `DOWN_AFTER` (4) → DOWN; vuelta por RECOVERING tras `RECOVER_AFTER` (3) respuestas. Un error en una
  petición real también cuenta como fallo (detección pasiva). Un nodo que no ve a ninguno de sus
  pares vuelve a contactar con las semillas.
- **Cómo decide:** cada nodo por su cuenta, con su vista local; los cambios administrativos (`drain`,
  `weight`, `forget`) los acepta **cualquier** nodo y el gossip los lleva a todos en O(log n) rondas.
- **Por qué:** sin nodo cabeza ni registro central; un error de un detector no pone en riesgo los
  datos porque las decisiones destructivas exigen confirmación de los N responsables (3.4).
- **Fallos:** si cae un nodo, los demás lo ven DOWN en ~4 s con los valores por defecto. Si cae el
  nodo semilla, cualquier otro vivo sirve de semilla. Las vistas pueden discrepar un momento.

### 3.4 Reparación (`repair.py`)

- **Responsabilidad:** que cada objeto tenga sus N copias completas en sus N responsables, y
  limpiar lo que sobra.
- **Ubicación:** un ciclo en cada nodo (cada `REPAIR_INTERVAL` = 5 s y de inmediato ante un
  evento); scrub en otro ciclo (`SCRUB_INTERVAL` = 300 s).
- **Entradas/salidas:** compara `(id, versión)` con los demás responsables; pide o envía bloques y registros.
- **Estado:** el disco y los metadatos locales; no guarda estado de reparación propio.
- **Dependencias:** `membership`, `placement`, `rpc`, `blob_store`, `meta_store`.
- **Protocolo:** (1) anti-entropía de metadatos con fusión LWW idempotente; (2) convergencia de
  datos: si soy responsable y me falta un bloque, lo pido a otra copia y verifico su SHA-256;
  (3) entrega: si tengo una copia que ya no me toca, pregunto a los N responsables y **solo si los
  N confirman** que la tienen completa borro la mía; (4) GC de bloques sustituidos, huérfanos
  (`ORPHAN_GRACE` = 60 s) y lápidas caducadas (`TOMBSTONE_TTL` = 24 h); (5) drenado; (6) scrub.
- **Cómo decide:** con reglas deterministas y conservadoras: re-replica tras `REPAIR_DELAY` (30 s),
  para que un reinicio corto no mueva datos; `forget` lo salta.
- **Por qué:** sin reconciliador central; repetir mensajes no hace daño; el número de copias nunca
  baja de N por una entrega aunque las vistas difieran.
- **Fallos:** si un nodo cae a mitad de un ciclo, el siguiente ciclo (propio o de otro nodo) lo
  completa, porque el estado deseado se recalcula cada vez.

### 3.5 Reloj lógico híbrido (`hlc.py`)

- **Responsabilidad:** dar a cada versión un sello con orden total.
- **Ubicación:** un reloj por nodo.
- **Entradas/salidas:** `now()` devuelve `"<ms>.<contador>.<nodo>"`; `observe(sello)` lo adelanta.
- **Estado:** último sello emitido, en memoria.
- **Dependencias:** reloj del sistema.
- **Protocolo:** el coordinador observa el sello leído antes de crear el suyo.
- **Cómo decide:** compara sellos como texto; el mayor gana.
- **Por qué:** una escritura que *conoce* a la anterior siempre gana aunque los relojes difieran;
  el desempate entre concurrentes es determinista.
- **Fallos:** el estado del HLC está en memoria y se reinicia junto con el proceso. Al sobrescribir
  una clave, el coordinador lee la versión anterior y observa su sello antes de emitir el nuevo;
  no se afirma que el HLC reconstruya al arrancar el máximo sello de todos los registros locales.
  Un reloj muy adelantado gana los empates entre escrituras *concurrentes* (limitación declarada).

### 3.6 Almacén de bloques (`blob_store.py`)

- **Responsabilidad:** guardar y servir bloques inmutables con su SHA-256.
- **Ubicación:** disco local del nodo (su volumen).
- **Entradas/salidas:** `put(blob_id, bytes, sha256)` → guarda o rechaza (422); `get`, `delete`, `inventory`, verificación.
- **Estado:** ficheros de bloque con su huella; escritura a `tmp/`, `fsync` y `rename` atómico.
- **Dependencias:** sistema de ficheros.
- **Protocolo:** el receptor recalcula el SHA-256 y, si no coincide, responde 422 y no deja fichero.
- **Cómo decide:** acepta solo bloques verificados; nunca reescribe un bloque existente.
- **Por qué:** un bloque inmutable y verificado hace seguro copiarlo, repararlo y servirlo.
- **Fallos:** un corte durante la escritura deja un `tmp/` que nunca se publica; el scrub retira
  bloques corruptos y la reparación los repone.

### 3.7 Almacén de metadatos (`meta_store.py`)

- **Responsabilidad:** guardar la réplica **local** de los registros de objetos y la tabla de miembros.
- **Ubicación:** SQLite por nodo (WAL, `synchronous=FULL`).
- **Entradas/salidas:** `upsert` fusionando por sello; consultas por id, bucket y prefijo.
- **Estado:** una fila por objeto: versión, `version_id`, `deleted`, tamaño, ETag, tipo, metadatos de
  usuario, lista de bloques `{blob_id, size, sha256}`, fechas, coordinador, `superseded`.
- **Dependencias:** SQLite (biblioteca estándar).
- **Protocolo:** la fusión en cualquier orden, repetida o no, deja el mismo estado.
- **Cómo decide:** gana el sello mayor.
- **Por qué:** SQLite solo persiste **localmente**; no replica ni ordena nada entre nodos (eso es de
  quórums, anti-entropía y LWW, programados en el proyecto).
- **Fallos:** el disco del nodo se pierde con el nodo; los otros N−1 tienen la réplica y la
  re-replicación la reconstruye.

### 3.8 Comunicación entre nodos (`rpc.py`, `local_ops.py`, `api_internal.py`)

- **Responsabilidad:** transportar las operaciones entre coordinador y pares por HTTP.
- **Ubicación:** en cada nodo (cliente en `rpc.py`, servidor en `/internal/*`).
- **Entradas/salidas:** `ping`, `gossip`, `put_records`, `get_record`, `digest`, `holdings`,
  `put_blob`, `get_blob`, `delete_blob`, `verify_blob`, `status`…
- **Estado:** ninguno.
- **Dependencias:** `httpx`, `faults`.
- **Protocolo:** HTTP/JSON con tiempo de espera; los errores de conexión y los tiempos agotados se
  reportan al detector de fallos.
- **Cómo decide:** no decide; reintentar o cambiar de nodo lo decide el coordinador.
- **Por qué:** `httpx` solo transporta; la política es de la aplicación.
- **Fallos:** nodo caído → error de conexión inmediato; nodo congelado → espera hasta el tiempo límite.

### 3.9 Inyección de fallos (`faults.py`)

- **Responsabilidad:** reproducir particiones, pérdida de mensajes y lentitud **a nivel de
  aplicación**, solo para pruebas y demostración.
- **Estado:** conjunto de nodos bloqueados, probabilidad de pérdida, retardo en ms.
- **Protocolo:** configurable por nodo en `/internal`; el código de replicación ve los mismos errores
  que vería con una red real. No cambia ninguna regla del sistema.

### 3.10 Administración, consola e interfaz (`docker_admin.py`, `local_admin.py`, `scripts/boveda.py`, `static/`)

- **Responsabilidad:** crear, parar, matar, pausar, drenar, ponderar y olvidar nodos; lanzar
  escenarios; mostrar el estado.
- **Ubicación:** en el cliente (consola) y, para crear contenedores, en los nodos con el socket de Docker.
- **Por qué:** es infraestructura de demostración; se desactiva con `DOCKER_ADMIN=0`.
- **Fallos:** su caída no detiene el servicio; los nodos no dependen de ella para replicar ni detectar fallos.

---

## 4. Operación de extremo a extremo

Se sigue una misma petición: **`PUT bucket/foto` con 6 MB** enviada por el cliente a `node2`, con
N=5, W=3, R=3 en un clúster de 7 nodos sanos, y después `GET bucket/foto` enviado a `node6`.

### 4.1 PUT

| Paso | Quién | Qué ocurre | Estado que cambia |
|---|---|---|---|
| 1 | cliente → `node2` | `PUT /buckets/bucket/objects/foto` (cuerpo de 6 MB). `node2` pasa a ser **coordinador** de esta petición | — |
| 2 | `node2` | Valida nombres; calcula `object_id = SHA-256(bucket\0clave)` (base32 Crockford) | — |
| 3 | `node2` | Calcula la lista HRW y toma los 5 primeros nodos **vivos** como destinos | — |
| 4 | `node2` → destinos | Lee en paralelo el registro actual con quórum R; el HLC observa el sello leído para que el nuevo sea mayor | reloj de `node2` |
| 5 | `node2` | Trocea el cuerpo: dos bloques (4 MB + 2 MB), con SHA-256 cada uno | — |
| 6 | `node2` → 5 destinos | `put_blob` de cada bloque, en paralelo. Cada destino recalcula el SHA-256; si no coincide, 422 y nada queda en disco; si coincide, escribe en `tmp/`, `fsync` y `rename` | bloques nuevos en disco de cada destino |
| 7 | `node2` | Si menos de W=3 destinos tienen **todos** los bloques: 503, **no se publica nada**, la versión anterior sigue intacta | — |
| 8 | `node2` | Crea el registro: nuevo `version_id` (ULID), sello HLC, ETag (SHA-256 del objeto), lista de bloques | — |
| 9 | `node2` → destinos | `put_records`: cada destino fusiona por sello en su SQLite con `fsync` | fila de metadatos en cada destino |
| 10 | `node2` | Con W=3 confirmaciones, responde **201** (o 200 si sustituía) | — |
| 11 | cada nodo | Más tarde, la reparación de cada nodo detecta bloques de la versión sustituida y los borra tras `DELETE_GRACE` | GC |

### 4.2 GET

| Paso | Quién | Qué ocurre |
|---|---|---|
| 1 | cliente → `node6` | `GET /buckets/bucket/objects/foto`; `node6` coordina |
| 2 | `node6` | Calcula `object_id` y los candidatos vivos en orden HRW |
| 3 | `node6` → R primeros | Pide el registro; si alguno falla, pregunta a los siguientes. Gana el sello mayor |
| 4 | `node6` | Si el registro ganador es una lápida o no existe: 404. Si respondieron menos de R nodos: 503 |
| 5 | `node6` | Si alguna réplica respondió con un sello menor, lanza **read-repair** en segundo plano |
| 6 | `node6` → copias | Lee cada bloque de la primera copia disponible y **verifica su SHA-256 antes de enviar nada**. Una copia corrupta se salta, se avisa al nodo que la tenía, que la retira y la repone |
| 7 | `node6` → cliente | Responde con los bytes y cabeceras `X-Coordinator`, `X-Served-By`, `X-Read-Attempts`, `X-Object-Version` |

---

## 5. Dos fallos y recuperación

### 5.1 Qué cuenta como componente

- **Nodo:** un contenedor con su volumen. Su pérdida afecta a todo lo que aloja. Puede ser
  **temporal** (`kill`/`stop`, el disco sobrevive y el nodo vuelve con `start`) o **permanente**
  (`remove --wipe --forget`, el disco se pierde).
- **Proceso:** cada nodo ejecuta un único proceso del sistema operativo. Los procesos lógicos que
  aloja (API, coordinador, heartbeat, gossip, reparación, scrub) son tareas del mismo proceso, de
  modo que **en Bóveda el fallo de un proceso es el de su nodo**, con una diferencia relevante:
  un proceso que muere con disco intacto se recupera **sin re-replicar**, mientras que un nodo
  perdido con su disco obliga a re-replicar. Por eso la matriz de pares distingue ambos casos.

### 5.2 Por qué el diseño cubre cualquier par

**Argumento estructural.** Todos los nodos son iguales y ninguno tiene un rol único: cualquier
nodo coordina, guarda datos, tiene metadatos, detecta fallos y repara. No existe un componente cuyo
par de fallos sea distinto por ser «el componente central». Los pares solo se diferencian por
**su relación con las réplicas de cada objeto**, y eso da tres clases (con N=5, W=3, R=3):

| Clase del par | Efecto sobre un objeto | Comportamiento |
|---|---|---|
| Ninguno de los dos es réplica del objeto | Ninguno | Sin cambios |
| Uno es réplica | Quedan 4 copias | Lectura y escritura con quórum completo; el PUT usa el siguiente de la lista (*sloppy quorum*) |
| Ambos son réplica | Quedan 3 copias = R | La lectura aún alcanza R (los nodos vivos responden, también los que no guardan el objeto y contestan «no lo tengo»); la escritura usa los siguientes candidatos vivos y se entrega después (*hinted handoff*) |

**Durabilidad de lo ya confirmado.** Un 2xx significa W copias completas. Con **W=3**, dos
fallos destruyen como máximo 2 de ellas, así que **queda al menos una copia de cada
escritura confirmada** y la reparación vuelve a N copias. Con los valores por defecto (W=2), un par
de fallos puede destruir justo las dos copias confirmadas de una escritura reciente si la tercera
aún no existe; por eso la tolerancia a dos fallos **se declara con N=5, W=3, R=3 (R+W>N)** y no
con N=3/W=2/R=2.

**Disponibilidad.** Con 7 nodos y 2 caídos quedan 5 vivos ≥ W=3 y ≥ R=3, de modo que tanto PUT
como GET siguen aceptando tráfico. El razonamiento vale igual para un par nodo + proceso, porque ambos
fallos se manifiestan para los demás como un nodo no alcanzable.

**Agrupación de pares con el mismo comportamiento:**
(a) dos nodos temporales (disco intacto) — vuelven por anti-entropía, sin re-replicación de datos;
(b) dos nodos permanentes (disco perdido) — re-replicación a N copias con los nodos que quedan;
(c) uno temporal y otro permanente — ambos efectos a la vez.

### 5.3 Recorrido de diseño para un par representativo

#### 5.3.1 Lo observado en la ejecución

El guion [`escenarios/dos-fallos.txt`](../../escenarios/dos-fallos.txt) se ejecutó con siete
nodos y `N=5`, `W=3`, `R=3`. La salida completa está en
[`docs/evidencia/dos-fallos-2027-01-01.txt`](../evidencia/dos-fallos-2027-01-01.txt).
Terminó con 31/31 acciones correctas en 21 s. Antes de los fallos, `check` confirmó cinco
objetos con cinco copias completas.

Se ejecutó `kill node2` y luego `kill node4`; fueron acciones consecutivas, no una caída
simultánea coordinada. Ambos procesos quedaron `exited`. Después, las vistas registradas
marcaron ambos nodos DOWN: `node5`, `node1` y `node7` lo registraron a las 19:53:47, y
`node6` registró eventos a las 19:53:49. Con cinco de siete nodos respondiendo, el estado
mostró cero objetos sin copia; cuatro tenían menos de cinco copias y dos figuraban fuera
de sitio mientras la reparación seguía pendiente.

Durante la caída, los GET de `a.txt` a `e.txt` terminaron y devolvieron sus contenidos. La
salida de la primera lectura de `a.txt` no incluye el diagnóstico de réplica que sí aparece
en otras lecturas, así que no se atribuye esa respuesta a un nodo concreto. La lectura de
`a.txt` ejecutada después de que ambos nodos se confirmaran DOWN sí informa que los datos
los sirvió `node1`. El objeto `a.txt` tenía como destinos HRW `node2`, `node4`, `node1`,
`node5` y `node3`; `d.txt` tenía `node6`, `node7`, `node4`, `node5` y `node2`.

El PUT de `nuevo.txt` terminó con copias en `node3`, `node7`, `node5`, `node6` y `node1`.
Su lista HRW deseada incluía `node2`, y la salida indicó `node2: omitido: caído`. El GET
posterior devolvió el contenido. Después de que los dos nodos se confirmaran DOWN, un
segundo PUT (`nuevo2.txt`) también terminó y su GET devolvió el contenido.

Se arrancaron `node2` y `node4`; ambos volvieron a HEALTHY. `wait converged` terminó y
`check` informó siete objetos vivos, todos con cinco copias completas. La salida final
cerró con 31/31 acciones correctas.

En la variante con pérdida permanente, el guion
[`escenarios/dos-fallos-permanente.txt`](../../escenarios/dos-fallos-permanente.txt)
mató temporalmente `node2` y retiró `node4` con `--wipe --forget`. La evidencia
[`docs/evidencia/dos-fallos-permanente-2027-01-01.txt`](../evidencia/dos-fallos-permanente-2027-01-01.txt)
registra 21/21 acciones correctas en 19 s. Los GET de `a.txt`, `b.txt` y `c.txt` durante
el fallo devolvieron su contenido; el PUT y GET de `nuevo.txt` también terminaron. Se
registraron eventos `repair.copied` antes de que el nodo temporal regresara. Al arrancar
`node2`, `wait converged` terminó y `check` informó 11 objetos vivos con cinco copias
completas.

**Límites de lo observado:** los dos fallos del primer guion se activaron en secuencia;
solo se ejecutaron estos pares concretos; la consola usó `node1` como coordinador; y estos
ensayos no prueban particiones de red ni pérdida simultánea de máquinas físicas.

#### 5.3.2 Comportamiento esperado según el diseño

La tabla describe el comportamiento que las reglas del diseño esperan; no añade mediciones
fuera de las ejecuciones anteriores.

| Instante | Qué ocurre | Qué observa el cliente |
|---|---|---|
| t0 | `kill node2` y luego `kill node4`; la CLI ejecuta las acciones en secuencia | — |
| Detección | Los heartbeats marcan los nodos sospechosos y luego DOWN según los umbrales configurados | El cliente puede usar los nodos vivos; no se fija un tiempo observado aquí |
| Durante la caída | El coordinador busca respuestas entre los nodos disponibles; con 5 vivos puede reunir R=3 y W=3 | GET y PUT deben poder completar si se alcanza el quórum |
| Reparación | Se recalcula la colocación y se completan copias faltantes cuando vence `REPAIR_DELAY` | No cambia el resultado de una operación ya confirmada |
| `start node2`, `start node4` | Los nodos vuelven y el mecanismo de reparación/anti-entropía sincroniza las copias | El escenario guardado verifica convergencia final |
| final | `wait converged` / `GET /cluster/check` → cada objeto con sus 5 copias completas | — |

### 5.4 Cómo se comprueba

**Guiones reproducibles** (`escenarios/dos-fallos.txt` y `escenarios/dos-fallos-permanente.txt`):
levanta 7 nodos con N=5/W=3/R=3, escribe objetos, ejecuta dos fallos consecutivos, comprueba GET y
PUT durante el fallo, restaura o retira los nodos y espera convergencia.

```bash
REPLICATION_FACTOR=5 WRITE_QUORUM=3 READ_QUORUM=3 REPAIR_DELAY_SECONDS=10 REPAIR_INTERVAL_SECONDS=3 ./boveda up --nodes 7
./boveda run escenarios/dos-fallos.txt --yes
./boveda check
```

### 5.5 Estado de la verificación (lo que está y lo que no)

| Evidencia | Resultado | Dónde |
|---|---|---|
| e2e Docker, primer intento (30-dic) | 7 tests, 3 fallos y 1 error | `docs/evidencia/b0/docker-e2e-2026-12-30.txt` |
| e2e Docker, reintento antes de la corrección (30-dic) | 7 tests, 3 fallos y 1 error | `docs/evidencia/b0/docker-e2e-reintento-fallido-2026-12-30.txt` |
| e2e real con Docker (4 nodos): caída y re-replicación, partición con LWW, corrupción, alta y drenado de nodo | 7 tests, OK, 58 s | `docs/evidencia/b0/docker-e2e-fix-2026-12-30.txt` |
| Suite unitaria registrada por Agustín (30-dic) | 95 tests, 3 fallos | `docs/evidencia/b0/agustin-unittest.stdout.txt`, `docs/evidencia/b0/agustin-unittest.stderr.txt`, `docs/evidencia/b0/agustin-unittest.exit-code.txt` |
| Suite unitaria en contenedor Docker/Linux, primer intento (30-dic) | 95 tests, 20 fallos y 4 errores | `docs/evidencia/b0/unittest-docker-2026-12-30.txt` |
| Suite unitaria de Bóveda en contenedor Docker/Linux (31-dic) | **95 tests, OK**; 1565.663 s | `docs/evidencia/b0/unittest-docker-final-2026-12-31.txt` |
| Ruff, primera revisión de Agustín (30-dic) | Exit code 1; salida conservada | `docs/evidencia/b0/agustin-ruff.stdout.txt`, `docs/evidencia/b0/agustin-ruff.stderr.txt`, `docs/evidencia/b0/agustin-ruff.exit-code.txt` |
| Ruff sobre el estado previo del repo (30-dic) | Exit code 1; salida reporta 51 errores | `docs/evidencia/b0/ruff-main.stdout.txt`, `docs/evidencia/b0/ruff-main.stderr.txt`, `docs/evidencia/b0/ruff-main.exit-code.txt` |
| Ruff sobre Bóveda (30-dic) | All checks passed | `docs/evidencia/b0/ruff-boveda-final-2026-12-30.txt` |
| Ruff sobre Bóveda (31-dic) | **All checks passed** | `docs/evidencia/b0/ruff-boveda-final-2026-12-31.txt` |
| Diagnóstico aislado de reparación (30-dic) | 4 tests, OK | `docs/evidencia/b0/unittest-local-admin-2026-12-30.txt` |
| Diagnóstico aislado de quórum (30-dic) | 1 test falló con «Sin quórum de lectura» | `docs/evidencia/b0/unittest-quorum-isolated-2026-12-30.txt` |
| Reintento unitario con Python 3.14 en Windows (1-ene) | **47 tests descubiertos; 2 fallos de escenarios que invocan comandos Unix y 6 errores de importación por `httpx` ausente**. No representa una ejecución completa | `docs/evidencia/unittest-main-2027-01-01-reintento.txt` |
| Ruff local (1-ene) | **No ejecutado:** Ruff no está instalado en el Python local; no se instaló una dependencia | `docs/evidencia/ruff-main-2027-01-01.txt` |
| Dos nodos caídos y restaurados con disco intacto (Docker Desktop, N=5/W=3/R=3, 7 nodos) | **31/31 acciones correctas**; durante la caída hubo GET y PUT; tras volver, 7 objetos convergidos con 5 copias | `docs/evidencia/dos-fallos-2027-01-01.txt` |
| Un nodo caído temporalmente y otro retirado con disco borrado (Docker Desktop, N=5/W=3/R=3, 7 nodos) | **21/21 acciones correctas**; GET y PUT durante el fallo; tras recuperar el temporal, 11 objetos convergidos con 5 copias | `docs/evidencia/dos-fallos-permanente-2027-01-01.txt` |

Los escenarios se ejecutaron en Windows usando Docker Desktop con contenedores Linux. Las acciones
`kill` se ejecutan secuencialmente, no en paralelo. En ambos, `check` mostró menos copias mientras
los nodos estaban fuera; después de recuperar el nodo temporal y esperar la convergencia, todos los
objetos comprobados tenían las cinco copias requeridas. La salida completa se conserva en las rutas
de evidencia indicadas.

---

## 6. Limitaciones conocidas

- **Dos fallos:** probados con los dos escenarios guardados en `docs/evidencia/`; los `kill` se
  ejecutan consecutivamente y el caso permanente borra el disco de `node4`.
- **Pruebas históricas:** las salidas fallidas del 30-dic se conservan como evidencia histórica;
  la suite final del 31-dic pasó los 95 tests.
- **Valores por defecto:** `docker-compose.yml` arranca con N=3/W=2/R=2; la tolerancia a dos fallos
  exige pasar `REPLICATION_FACTOR=5 WRITE_QUORUM=3 READ_QUORUM=3` y al menos 7 nodos.
- **LWW:** pierde una de dos escrituras concurrentes a la misma clave; no hay versiones hermanas.
- **Relojes:** un reloj muy adelantado gana los empates entre escrituras concurrentes.
- **Lápidas:** un nodo caído más de `TOMBSTONE_TTL` (24 h) puede resucitar una versión ya borrada.
- **Idempotencia del PUT:** no hay clave de idempotencia; un reintento crea otra versión.
- **Anti-entropía:** compara listas `(id, versión)` sin árboles de Merkle; LIST es O(nodos).
- **Seguridad:** sin autenticación; los nodos montan el socket de Docker solo para la demostración.
- **Campaña de la Fase 3:** la matriz completa de escenarios comunes (pérdida, duplicados, sobrecarga)
  queda para la fase de verificación.

## 7. Elección de lenguaje

El curso considera Go la opción habitual y admite otro lenguaje si se justifica por el dominio. Se
usa **Python** (FastAPI, uvicorn, httpx, asyncio) porque el sistema está limitado por **E/S de red
y de disco, no por CPU**: el trabajo de cada nodo es mover bloques por HTTP, escribir ficheros con
`fsync`, consultar SQLite y calcular SHA-256 (que `hashlib` ejecuta en código nativo). La
concurrencia es de E/S y `asyncio` la cubre. A cambio se pierde rendimiento de CPU, tipado estático
y facilidad de despliegue frente a Go; el efecto sobre este proyecto no se ha medido [pendiente de
medir, issue #13]. La elección **no oculta ningún mecanismo distribuido**: FastAPI solo enruta y
valida peticiones; quórums, HRW, HLC, gossip, detección de fallos y reparación están en el código
del proyecto (tabla del apartado 0 y `diseno.md` §13).

## 8. Respuesta a las ocho preguntas del enunciado P16

| # | Pregunta | Dónde se responde |
|---|---|---|
| 1 | ¿Qué estado existe y qué nodos lo guardan o replican? | §3.6–3.7 y `diseno.md` §2: bloques y metadatos en los N nodos que elige HRW; tabla de miembros en todos |
| 2 | ¿Cuándo está completada y durable una operación? | §1.2 y §4.1: 2xx = W copias completas con `fsync` |
| 3 | ¿Qué operaciones se pueden reintentar y cómo se detectan duplicados? | §3.1: DELETE idempotente; PUT sin clave de idempotencia (un reintento crea otra versión); el merge LWW es idempotente |
| 4 | ¿Cómo se descubren miembros o endpoints? | §2.2 fila 2 y §3.3: `SEEDS` + gossip |
| 5 | ¿Qué pasa con el fallo de un nodo? | §3.3, §3.4 y §5.3 |
| 6 | ¿Qué pasa en una partición y tras repararla? | §1.3 y `diseno.md` §7: cada lado con ≥W nodos escribe; LWW al curar |
| 7 | ¿Qué es garantía de corrección y qué es objetivo de disponibilidad? | §1.3 |
| 8 | ¿Qué evidencia usará la Fase 3? | §5.4–5.5 y la matriz de escenarios F0–F21 (pendiente) |
