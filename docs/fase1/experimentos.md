# Experimentos de la versión Ray (R4, issue #33)

**Fecha:** 29-nov-2026 · **Entorno:** Windows, Python 3.14.10, Ray 2.60.0, clúster
local de una sola máquina. Cada ejecución usa directorios temporales en el workspace.

Los guiones ensayan las interfaces reales de `StorageNode` y `MetadataService`, pero el
driver de R6 (`ray_proto/driver.py`) todavía no existe en esta rama. Por tanto, son pruebas
de actores y de los pasos de PUT/GET que exponen esas interfaces, no una prueba end-to-end
del servicio ni de un quórum de réplicas.

## Vocabulario y alcance

Uso términos vistos en los laboratorios: **caída de proceso (crash-stop)**, **operación en
vuelo**, **respuesta perdida**, **resultado ambiguo**, **retraso**, **concurrencia**,
**serialización**, **reintento** y **efecto duplicado**. La carpeta `Clases/` del repo no
contiene una tabla que asocie las etiquetas **F0–F21** a escenarios concretos. No asigno
números F para no inventar una correspondencia; si el curso tiene esa tabla en otro
material, queda pendiente añadir sus etiquetas exactas.

Referencias de vocabulario: [Lab 0: notas del profesor](../../Clases/Lab0/Lab0%20-%20Notas%20del%20profesor.md),
[Lab 1: solución en Python](<../../Clases/Lab1 - Materiales/Lab1 - Notas de la solución del laboratorio.md>) y
[Lab 3: notas del profesor](<../../Clases/Lab3 - Materiales/Lab3 - Notas del profesor.md>).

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

**Evidencia:** [salida PUT/GET](evidencia/r4/actor_failure.json) · [informe visual](evidencia/r4/actor_failure.html) · [guion](../../ray_proto/experiments/actor_failure.py).

### 2. `ray.wait`: tarea todavía no lista

**Hipótesis.** `ray.wait` devuelve la tarea rápida y deja la lenta en la lista de no listas;
la tarea lenta continúa, no queda cancelada por esa llamada.

**Procedimiento.** Se lanza una tarea lenta de 2 s, se espera su marca de inicio y se lanza
otra inmediata. Se llama `ray.wait([lenta, rápida], num_returns=1)`; después se consulta la
marca de fin y se espera el resultado de la tarea lenta.

**Resultado.** `ray.wait` devolvió `fast-result` y una referencia no lista. La marca de fin
de la tarea lenta todavía no existía al volver de `ray.wait`; más tarde apareció y
`ray.get` devolvió `slow-result`. En esta ejecución, la tarea no lista **siguió ejecutándose**.

**Evidencia:** [salida de `ray.wait`](evidencia/r4/ray_wait.json) · [informe visual](evidencia/r4/ray_wait.html) · [guion](../../ray_proto/experiments/ray_wait.py).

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

**Evidencia:** [salida del reintento](evidencia/r4/actor_retry.json) · [informe visual](evidencia/r4/actor_retry.html) · [guion](../../ray_proto/experiments/actor_retry.py).

### 4. Latencia artificial en un nodo

**Hipótesis.** Un retraso dentro del actor aumenta la latencia observada por el cliente sin
impedir que el PUT termine.

**Procedimiento.** Dos actores usan `_StorageNode` y discos temporales distintos. El actor
lento duerme 1,5 s antes de ejecutar cada PUT; el rápido no añade retraso.

**Resultado.** El PUT rápido tardó **0,070 s**; el lento, **1,545 s**. Ambos terminaron con
el mismo checksum correcto y 19 bytes. El ensayo inyecta latencia de aplicación en el actor;
no simula latencia de red.

**Evidencia:** [salida de latencia](evidencia/r4/latency.json) · [informe visual](evidencia/r4/latency.html) · [guion](../../ray_proto/experiments/latency.py).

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

**Evidencia:** [salida de PUT concurrentes](evidencia/r4/concurrent_put.json) · [informe visual](evidencia/r4/concurrent_put.html) · [guion](../../ray_proto/experiments/concurrent_put.py).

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
