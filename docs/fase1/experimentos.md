# Experimentos de la versión Ray

**Fecha:** 29-nov-2026 · **Entorno:** Windows, Python 3.14.10, Ray 2.60.0, clúster
local de una sola máquina. Cada ejecución usa directorios temporales en el workspace.

Los cinco primeros experimentos se ejecutaron antes de integrar el driver; ensayan las
interfaces reales de `StorageNode` y `MetadataService`, no un flujo end-to-end. La sección
de operaciones del driver, añadida después, ejercita además el driver y registra sus
límites. Ninguna prueba local demuestra aislamiento entre máquinas físicas.

## Vocabulario y alcance

Uso el vocabulario y las etiquetas del [catálogo oficial de escenarios F0–F21 y
W1–W8](https://matcom.github.io/distributed-systems-2026/es/labs/scenarios/). La taxonomía
está publicada en el sitio del curso, aunque no forme parte de la carpeta local `Clases/`.
La correspondencia exacta de cada experimento ejecutado, y los casos del catálogo que aún
faltan o no aplican a P16, están en
[`cobertura_orientacion_p16.md`](cobertura_orientacion_p16.md). No todos los F son
requisitos del object store: por ejemplo, F13/F14 presuponen 2PC y F19 presupone CRDT,
mecanismos que el diseño actual no declara.

Referencias de vocabulario: materiales descargados del curso (`Clases/Lab0`,
`Clases/Lab1 - Materiales` y `Clases/Lab3 - Materiales`); esos archivos no forman parte
del repositorio.

## Cómo reproducir

Desde la raíz del repo, con Ray ya instalado en `.venv`:

```powershell
.\.venv\Scripts\python.exe -m ray_proto.experiments.actor_failure --output docs/fase1/evidencia/r4/actor_failure.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.ray_wait --output docs/fase1/evidencia/r4/ray_wait.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.actor_retry --output docs/fase1/evidencia/r4/actor_retry.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.latency --delay 1.5 --output docs/fase1/evidencia/r4/latency.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.concurrent_put --output docs/fase1/evidencia/r4/concurrent_put.json
```

En Linux, sustituye el ejecutable por `.venv/bin/python`. Cada archivo JSON enlazado abajo
es la salida guardada por una ejecución real en el entorno indicado arriba. Cada guion crea además un informe HTML autocontenido junto al JSON. Para generar de nuevo los informes usando las evidencias guardadas, sin repetir los experimentos:

```powershell
.\.venv\Scripts\python.exe -m ray_proto.experiments.render_reports
```

En Linux: `.venv/bin/python -m ray_proto.experiments.render_reports`.

## Escenarios y resultados observados

### 1. Caída del actor después del efecto, antes de responder (PUT y GET)

**Hipótesis.** Si el actor cae después de ejecutar el efecto, pero antes de devolver la
respuesta, el cliente no puede distinguir una operación no ejecutada de una ejecutada sin
respuesta. Ray debe informar que murió el actor; un PUT ya persistido debe seguir en disco.

**Procedimiento.** `PausingStorageNode` delega en `_StorageNode`. Para PUT espera hasta que
el blob y el sidecar se escribieron; para GET espera hasta haber leído y calculado el hash.
En ambos casos publica una marca de evidencia y se bloquea antes de retornar. El driver ve
la marca, llama `ray.kill(..., no_restart=True)` y espera el `ObjectRef`.

**Resultado.** En ambos casos el cliente recibió `ActorDiedError`, que el propio script
identificó como instancia de `RayActorError`. En PUT, el blob seguía legible y el checksum
coincidía tras la muerte del actor. En GET, la marca registró que el objeto existía y fue
leído (33 bytes, SHA-256
`1167c7a393d3abc160ce96dfb3d4b8da827517bb3dadefd28a567d59b367b237`), pero el cliente no
recibió los bytes. Es un **resultado ambiguo** para el llamante aunque el efecto ya ocurrió.

**Evidencia:** [salida PUT/GET](evidencia/r4/actor_failure.json) · [informe visual](evidencia/r4/actor_failure.html) · [guion](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/ray_proto/experiments/actor_failure.py).

### 2. `ray.wait`: tarea todavía no lista

**Hipótesis.** `ray.wait` devuelve la tarea rápida y deja la lenta en la lista de no listas;
la tarea lenta continúa, no queda cancelada por esa llamada.

**Procedimiento.** Se lanza una tarea lenta de 2 s, se espera su marca de inicio y se lanza
otra inmediata. Se llama `ray.wait([lenta, rápida], num_returns=1)`; después se consulta la
marca de fin y se espera el resultado de la tarea lenta.

**Resultado.** `ray.wait` devolvió `fast-result` y una referencia no lista. La marca de fin
de la tarea lenta todavía no existía al volver de `ray.wait`; más tarde apareció y
`ray.get` devolvió `slow-result`. En esta ejecución, la tarea no lista **siguió ejecutándose**.

**Evidencia:** [salida de `ray.wait`](evidencia/r4/ray_wait.json) · [informe visual](evidencia/r4/ray_wait.html) · [guion](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/ray_proto/experiments/ray_wait.py).

### 3. Reintento de una tarea de actor y su ID

**Hipótesis.** Si se habilita `max_task_retries=1` y muere el actor tras registrar un efecto,
Ray reintentará la llamada; el log permite comparar los IDs de tarea de ambos intentos.

**Procedimiento.** El actor tiene `max_restarts=1`. Su método registra el ID de tarea en un
archivo y se bloquea en la primera ejecución. El driver espera la marca, mata el actor con
reinicio permitido y espera el mismo `ObjectRef` con un reintento configurado.

**Resultado.** Ray informó que quedaba un reintento. La primera ejecución y la segunda
escribieron el mismo ID
`16310a0f0a45af5c58452b4d43f5ca69d514e65501000000`; el cliente recibió ese ID como resultado
y no recibió error. El efecto instrumentado aparece dos veces, así que compartir ID de tarea
no evita por sí mismo duplicar efectos: hace falta idempotencia de aplicación.

**Evidencia:** [salida del reintento](evidencia/r4/actor_retry.json) · [informe visual](evidencia/r4/actor_retry.html) · [guion](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/ray_proto/experiments/actor_retry.py).

### 4. Latencia artificial en un nodo

**Hipótesis.** Un retraso dentro del actor aumenta la latencia observada por el cliente sin
impedir que el PUT termine.

**Procedimiento.** Dos actores usan `_StorageNode` y discos temporales distintos. El actor
lento duerme 1,5 s antes de ejecutar cada PUT; el rápido no añade retraso.

**Resultado.** El PUT rápido tardó **0,070 s**; el lento, **1,545 s**. Ambos terminaron con
el mismo checksum correcto y 19 bytes. El ensayo inyecta latencia de aplicación en el actor;
no simula latencia de red.

**Evidencia:** [salida de latencia](evidencia/r4/latency.json) · [informe visual](evidencia/r4/latency.html) · [guion](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/ray_proto/experiments/latency.py).

### 5. Dos PUT concurrentes sobre la misma clave

**Hipótesis.** Las dos operaciones pueden reservar el mismo objeto; `MetadataService`, que
procesa llamadas secuencialmente, confirmará dos versiones completas y dejará una versión
activa cuyo checksum corresponde al blob almacenado.

**Procedimiento.** Dos clientes Ray se sincronizan en una barrera y envían contenidos A y B
para `r4/same-key`. Cada uno llama `reserve`, escribe un ULID de blob distinto en el mismo
actor de almacenamiento y confirma con su propio `request_id`.

**Resultado.** Ambas operaciones completaron: B confirmó la versión 1 y A la versión 2. La
versión activa fue A y su checksum coincidió con el blob leído. Es el orden de esta corrida,
no una garantía de que A gane siempre. Se observaron dos commits serializados en el actor; no
se probó el driver completo, la política de conflictos condicionales ni un cliente HTTP.

**Evidencia:** [salida de PUT concurrentes](evidencia/r4/concurrent_put.json) · [informe visual](evidencia/r4/concurrent_put.html) · [guion](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/ray_proto/experiments/concurrent_put.py).

## Límites de la evidencia

- El clúster corrió en una sola máquina local. Los actores son procesos separados, pero
  comparten host, sistema operativo, disco y energía; no se demuestra tolerancia a fallos de
  máquina ni aislamiento entre nodos físicos.
- La caída se inyectó en la ventana **después del efecto y antes de la respuesta**; no se
  ensayó una interrupción en mitad de `fsync`, rename ni lectura de disco.
- Para que `BlobStore` funcione en Windows, el guion de prueba omite únicamente el `fsync`
  del directorio, no soportado por ese sistema. El código del producto no se modificó.
- Los resultados cubren Ray 2.60.0/Python 3.14.10 en Windows y no se generalizan a otras
  versiones o sistemas operativos.

## Operaciones del driver Ray

Estos escenarios usan `ray_proto/driver.py` y las interfaces de los actores `StorageNode` y `MetadataService`. Ejecuta
cada comando desde la raíz del repositorio; las salidas JSON y los informes HTML se guardan
en `docs/fase1/evidencia/r6/`.

```powershell
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations lifecycle --output docs/fase1/evidencia/r6/lifecycle.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations read-failover --output docs/fase1/evidencia/r6/read-failover.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations node-down --output docs/fase1/evidencia/r6/node-down.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations corrupt-fallback --output docs/fase1/evidencia/r6/corrupt-fallback.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations partial --output docs/fase1/evidencia/r6/partial-put.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations ambiguous --output docs/fase1/evidencia/r6/ambiguous-retry.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations metadata-ambiguous --output docs/fase1/evidencia/r6/metadata-ambiguous.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations latency --delay 1.5 --output docs/fase1/evidencia/r6/slow-replica.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations concurrent --output docs/fase1/evidencia/r6/concurrent-put.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations placement --output docs/fase1/evidencia/r6/physical-placement.json
```

Para ejecutar el conjunto en un solo clúster local y generar todos los pares JSON/HTML:

```powershell
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations all --output docs/fase1/evidencia/r6
```

En Linux, sustituye el ejecutable por `.venv/bin/python`. Los escenarios locales configuran
explícitamente `require_distinct_nodes=False` para poder ejecutar varias réplicas en el
clúster local de una máquina. `placement` usa el modo estricto y debe rechazar esa topología;
la factory `create_named_storage_node(..., ray_node_id=...)` permite fijar un actor a un nodo
con afinidad dura. Hace falta un clúster con al menos dos nodos Ray para observar la
separación física real.

### Resultados observados en esta ejecución

**Entorno:** Windows, Python 3.14.10, Ray 2.60.0; clúster local con un solo Ray node.
Los tres StorageNode eran actores distintos en ese mismo host. Los archivos JSON son la
evidencia completa y el HTML se generó a partir de esos JSON, sin recalcular los resultados.

| Escenario | Resultado observado | Evidencia |
|---|---|---|
| Ciclo de vida PUT/GET/LIST/DELETE | Dos réplicas respondieron; GET conservó el SHA-256; LIST pasó de 1 objeto a 0 después de DELETE. | [JSON](evidencia/r6/lifecycle.json) · [HTML](evidencia/r6/lifecycle.html) |
| PUT concurrentes sobre la misma clave | B confirmó versión 1 y A versión 2 en esta corrida; quedó un objeto visible y el checksum activo coincidió con GET. El orden no es determinista. | [JSON](evidencia/r6/concurrent.json) · [HTML](evidencia/r6/concurrent.html) |
| Fallo antes de llegar a W | Se obtuvo `WriteQuorumError`; no quedó objeto activo/listado y los tres inventarios quedaron vacíos. | [JSON](evidencia/r6/partial.json) · [HTML](evidencia/r6/partial.html) |
| `ActorDiedError` después del efecto PUT | La marca confirmó escritura antes de matar al actor. El cliente observó el error ambiguo; se usó `exp-ambiguous-stable-id` en ambos intentos con blob IDs distintos. El segundo intento llegó a W, quedó una versión visible y el blob huérfano se limpió tras reponer el actor. | [JSON](evidencia/r6/ambiguous.json) · [HTML](evidencia/r6/ambiguous.html) |
| MetadataService cae después de confirmar | El primer commit quedó en WAL antes de matar al actor. Se observaron dos invocaciones con el mismo `request_id`; tras el reinicio quedó una versión y el checksum de GET coincidió. | [JSON](evidencia/r6/metadata-ambiguous.json) · [HTML](evidencia/r6/metadata-ambiguous.html) |
| Lectura tras caída de actor StorageNode | Se mató `node-b`; GET devolvió los bytes y checksum desde la otra réplica. | [JSON](evidencia/r6/read-failover.json) · [HTML](evidencia/r6/read-failover.html) |
| PUT con un actor caído | Tras matar `node-a`, el GET existente siguió leyendo y un PUT nuevo alcanzó W en el segundo intento usando `node-b` y `node-c`. | [JSON](evidencia/r6/node-down.json) · [HTML](evidencia/r6/node-down.html) |
| Réplica corrupta y fallback | GET devolvió los bytes originales; MetadataService registró `node-a=CORRUPT` y `node-c=OK`. | [JSON](evidencia/r6/corrupt-fallback.json) · [HTML](evidencia/r6/corrupt-fallback.html) |
| Nodo lento durante PUT | Con demora configurada de 1,5 s, PUT tardó 3,756 s en total y obtuvo dos ACK. El tiempo incluye inicio/gestión local de Ray y no mide latencia de red. | [JSON](evidencia/r6/latency.json) · [HTML](evidencia/r6/latency.html) |
| Colocación física estricta | Los tres actores reportaron el mismo Ray node ID. El driver rechazó PUT con `RF=2 requires distinct physical Ray nodes`; no se demostró tolerancia a caída de máquina. | [JSON](evidencia/r6/placement.json) · [HTML](evidencia/r6/placement.html) |

La corrida agregada está en [summary.json](evidencia/r6/summary.json) ·
[summary.html](evidencia/r6/summary.html). Para regenerar todos los resultados y los
informes, ejecuta el comando `all` de la sección anterior; los ensayos modifican datos
temporales y no usan el Gateway/Docker nativo.

## Escenarios adicionales de cobertura P16 y curso

Los ensayos de llamada fallida, aislamiento/heal a nivel de actor, pérdida permanente de
réplica tras ACK, doble caída, perfil de carga acotado y objetos grandes están documentados
con sus límites y resultados en
[`experimentos_brechas_p16.md`](experimentos_brechas_p16.md). Sus JSON y HTML están en
[`evidencia/curso-p16/`](evidencia/curso-p16/). No representan particiones IP ni una campaña
de sobrecarga sostenida.
