# Guía de la consola de Bóveda

Bóveda es el almacén de objetos distribuido de la versión final, sin Ray. Esta guía explica
cómo manejarlo **entero desde la consola**:

- levantar el clúster;
- crear tantos nodos de almacenamiento como quieras;
- hacer peticiones;
- provocar fallos de cualquier tipo;
- observar cómo el sistema se repara.

Con el clúster ya levantado, los objetos, los nodos y los fallos también se manejan desde la
interfaz web (`/ui`), que además trae **ejemplos ejecutables** (sección 10), y con `curl` contra
la API HTTP.

> **En una frase:** todos los nodos son iguales. Cada uno atiende peticiones, guarda bloques,
> guarda una réplica de los metadatos que le tocan y repara sus copias. No hay gateway, ni
> base de datos central, ni coordinador. Si se cae cualquier nodo, incluido el que usa la
> consola, el servicio sigue funcionando a través de los demás.

---

## 1. Requisitos

| Para… | Necesitas |
|---|---|
| La consola (`./boveda`) | Python 3.11 o superior. No usa ninguna librería externa. |
| Clúster con Docker (recomendado) | Docker Desktop (Windows/macOS) o Docker Engine con `docker compose` (Linux) |
| Clúster sin Docker (modo `local`) | FastAPI, uvicorn y httpx: `pip install -r node/requirements.txt` (ver más abajo) |
| Tests del nodo | Lo mismo que el modo local |

La consola se lanza de cualquiera de estas formas:

```bash
./boveda help                       # macOS / Linux (atajo de scripts/boveda.py)
```

```bash
python3 scripts/boveda.py help      # cualquier sistema
```

En Windows (PowerShell o cmd) se usa el atajo `boveda.cmd`:

```text
.\boveda.cmd help
```

El atajo elige Python en este orden:

1. `BOVEDA_PYTHON=/ruta/a/python`, si está definido;
2. el entorno virtual `.venv` del proyecto, si existe;
3. `python3` (en Windows, `py -3` o `python`).

El modo local lanza los nodos con ese mismo Python. Si le faltan las dependencias, la consola
lo detecta y muestra el comando exacto para instalarlas. Lo más cómodo es usar un entorno virtual:

```bash
python3 -m venv .venv
```

```bash
.venv/bin/python -m pip install -r node/requirements.txt
```

En Windows el segundo paso es `.venv\Scripts\python -m pip install -r node\requirements.txt`.

---

## 2. Arranque rápido

```bash
./boveda up --nodes 5          # 3 nodos de docker-compose.yml + 2 creados en caliente
```

```bash
./boveda status                # nodos, salud, réplicas y últimos eventos
```

```bash
./boveda put foto.jpg fotos/gato.jpg     # subir un fichero
```

```bash
./boveda get fotos/gato.jpg copia.jpg    # bajarlo
```

```bash
./boveda kill node2            # matar un nodo de golpe (como un corte de luz)
```

```bash
./boveda status                # node2 pasa a ✖ DOWN; todo sigue funcionando
```

```bash
./boveda ui                    # abrir la interfaz web
```

```bash
./boveda down                  # apagar todo y borrar los datos
```

Para las demos conviene acortar los tiempos de reparación. Por defecto se espera 30 s con un
nodo caído antes de re-replicar sus datos:

```bash
REPAIR_DELAY_SECONDS=10 REPAIR_INTERVAL_SECONDS=3 ./boveda up --nodes 5
```

**Sin Docker** todo funciona igual con procesos locales (puertos 9001, 9002…):

```bash
REPAIR_DELAY_SECONDS=10 ./boveda local up -n 5      # requiere las dependencias de la sección 1
```

Los comandos de esta guía funcionan igual en los dos modos. `kill`, `start`, `pause`, `add` y
`remove` detectan solos si el nodo es un contenedor o un proceso local.

---

## 3. A qué nodo habla la consola

- La consola busca un nodo vivo en `http://localhost:9001`, `9002`, `9003`… y usa el primero
  que responde.
- Si ese nodo deja de responder a mitad de un comando, **cambia sola al siguiente**: la consola
  tampoco depende de ningún nodo.
- Se puede fijar un nodo concreto con `--node http://host:puerto` o con la variable `BOVEDA_URL`.
  `BOVEDA_NODES=url1,url2` da una lista de nodos donde buscar, útil con nodos en otras máquinas.
- `--via node3` hace que **ese** nodo coordine la petición. Sirve para demostrar que cualquier
  nodo puede atender cualquier operación.
- `--bucket fotos` (o `-b fotos`, o `BOVEDA_BUCKET`) elige el bucket. Por defecto es `default`.
- `--json` muestra la respuesta tal cual, para usarla en scripts.

```bash
./boveda --via node4 -b fotos put gato.jpg      # coordina node4
```

```bash
./boveda --via node2 -b fotos get gato.jpg x.jpg  # coordina node2; los datos pueden venir de otro nodo
```

---

## 4. Crear todos los nodos que quieras

### 4.1 Con Docker

| Comando | Qué hace |
|---|---|
| `./boveda up --nodes N` | Levanta los 3 nodos de `docker-compose.yml` y crea los que falten hasta N |
| `./boveda add` | Crea 1 nodo más (`node4`, `node5`… con puerto 9004, 9005…) |
| `./boveda add --count 5 --wait` | Crea 5 nodos y espera a que estén HEALTHY |
| `./boveda add --id rapido --weight 3` | Nodo con nombre propio y el triple de capacidad (recibe ~3× objetos) |
| Botón **＋ Añadir nodo** en `/ui` | Lo mismo desde la interfaz (con cuántos y peso) |

Cada nodo nuevo se crea así:

1. Es un contenedor `boveda-nodeK` con su propio volumen `boveda-nodeK`, que simula una
   máquina por nodo.
2. Arranca y contacta con las semillas (los nodos vivos).
3. Por **gossip**, en 1–3 s todos lo conocen.
4. La reparación le pasa los objetos que ahora le tocan según HRW, y los nodos que dejan de ser
   responsables entregan su copia. Sólo se mueve lo necesario, alrededor de 1/N de las réplicas.

Puedes comprobarlo con `./boveda wait converged` y `./boveda nodes`.

Cualquier nodo puede crear nodos, porque todos montan el socket de Docker. Ese socket es
sólo gestión de infraestructura, igual que `docker run`, y no interviene en la replicación.

### 4.2 Sin Docker (procesos locales)

| Comando | Qué hace |
|---|---|
| `./boveda local up -n 5` | 5 nodos como procesos (`.boveda-local/nodeK/` es el disco de cada uno) |
| `./boveda local add -c 3` (o `./boveda add --count 3`) | 3 nodos más |
| Botón **＋ Añadir nodo** en `/ui` | Lo mismo desde la interfaz; el menú «acciones» de cada nodo lo para, mata, congela, arranca o elimina |
| `./boveda local ps` | Procesos y su PID |
| `./boveda local down` | Para todos y borra `.boveda-local/` (`--keep-data` para conservarlos) |

Los logs de cada nodo están en `.boveda-local/nodeK.log`.

### 4.3 Un nodo en otra máquina

Un nodo es sólo `uvicorn app.main:app` con unas variables de entorno:

```bash
cd node && NODE_ID=node9 NODE_URL=http://192.168.1.50:9000 PUBLIC_URL=http://192.168.1.50:9000 SEEDS=http://192.168.1.10:9001 DATA_DIR=./datos uvicorn app.main:app --host 0.0.0.0 --port 9000
```

Si arrancó sin semillas, se le presenta al clúster con `./boveda join http://192.168.1.50:9000`.
Los parámetros del contrato (N, W, R…) deben ser los mismos en todos los nodos (sección 11).

---

## 5. Peticiones (objetos)

| Comando | Qué hace |
|---|---|
| `./boveda put FICHERO [CLAVE]` | Sube un fichero. La clave por defecto es su nombre. `--meta autor=ana` añade metadatos; `--content-type` fija el tipo |
| `./boveda put --text "hola" saludos/1.txt` | Sube un texto |
| `./boveda get CLAVE [SALIDA]` | Descarga. Si es texto corto lo muestra; si no, lo guarda en SALIDA |
| `./boveda head CLAVE` | Metadatos: tamaño, versión, ETag, bloques, metadatos de usuario… |
| `./boveda rm CLAVE` | Borra de forma idempotente; responde 204 aunque la clave no exista |
| `./boveda ls [PREFIJO]` | Lista un bucket (fusiona lo que saben todos los nodos) |
| `./boveda buckets` | Buckets con número de objetos y tamaño |
| `./boveda verify FICHERO [CLAVE]` | Comprueba que lo guardado es idéntico al fichero local (SHA-256) |
| `./boveda where CLAVE` | Ranking HRW, nodos deseados y qué nodo tiene de verdad cada copia |
| `./boveda fill 100 --size 64KB` | Crea 100 objetos de prueba |

Ejemplo de salida de `put`:

```text
✔ creado fotos/grande.bin · 8.6 MB en 3 bloque(s) · 0.06 s
  coordinó node1 · copias en node4, node1, node2 (ubicación HRW: node4, node1, node2)
  versión 1796757201375.00000.node1 · sha256 276833b37b136f0f…
```

**Qué garantiza una respuesta 200/201 del PUT:** el objeto está entero (todos sus bloques, con
SHA-256 verificado y `fsync`) en al menos **W** nodos distintos, y sus metadatos están
confirmados (SQLite con `fsync`) en esos mismos W nodos. Si no se llega a W, la respuesta es
503 y **no se publica ninguna versión nueva**: la anterior sigue intacta.

`get` indica qué nodo coordinó y de qué nodo salieron los datos:

```text
· 12 B · coordinó node5 · datos de node7 · intentos node7=ok
```

Equivalentes con `curl`, contra cualquier nodo:

```bash
curl -T foto.jpg http://localhost:9002/buckets/fotos/objects/gato.jpg
```

```bash
curl -o copia.jpg http://localhost:9003/buckets/fotos/objects/gato.jpg
```

```bash
curl -I http://localhost:9001/buckets/fotos/objects/gato.jpg
```

```bash
curl -X DELETE http://localhost:9004/buckets/fotos/objects/gato.jpg
```

```bash
curl "http://localhost:9001/buckets/fotos/objects?prefix=gatos/&limit=50"
```

---

## 6. Manejar nodos

| Comando | Qué le pasa al nodo | Qué hace el sistema |
|---|---|---|
| `kill NODO` | Muere de golpe (SIGKILL, como un corte de luz) | Los demás lo ven SUSPECT → DOWN en ~4 s; las lecturas y escrituras siguen; pasado `REPAIR_DELAY` se re-crean sus copias en otros nodos |
| `stop NODO` | Se apaga ordenadamente (SIGTERM) | Igual que `kill` |
| `start NODO` | Arranca otra vez **sobre su disco** | Vuelve a HEALTHY, recibe por anti-entropía lo que se perdió y se devuelven las copias prestadas |
| `pause NODO` | Se congela: no responde pero tampoco se cae | Las peticiones a él agotan el tiempo de espera (`PEER_TIMEOUT`) y el sistema sigue sin él |
| `unpause NODO` | Se descongela | Como `start` |
| `restart NODO` | Reinicio | Breve DOWN, nada se re-replica si vuelve antes de `REPAIR_DELAY` |
| `remove NODO [--wipe] [--forget]` | Se elimina el contenedor o proceso (`--wipe`: también su disco) | Es una caída permanente. Con `--forget` el sistema re-replica sus datos al momento |
| `drain NODO` | Pasa a DRAINING | Sus copias se mueven a otros nodos; cuando ha entregado todo pasa solo a **⊘ RETIRADO** y ya se puede apagar sin perder nada |
| `activate NODO` | Vuelve a ACTIVE | Vuelve a recibir objetos |
| `forget NODO` | Se da por perdido (DECOMMISSIONED) | Re-replica sus datos ya, sin esperar `REPAIR_DELAY` |
| `weight NODO W` | Cambia su capacidad relativa | Con peso 3 recibe ~3 veces más objetos; se reequilibra solo |
| `join URL` | — | Presenta al clúster un nodo arrancado a mano |

Los cambios de membresía (`drain`, `activate`, `forget`, `weight`) se pueden pedir a
**cualquier** nodo. Ese nodo los sella con su reloj HLC y el gossip los lleva a todos. Si dos
nodos aceptan cambios distintos a la vez, gana el sello mayor.

---

## 7. Provocar fallos de red y de datos

| Comando | Qué simula |
|---|---|
| `partition node1,node2 node3,node4,node5` | Parte la red en grupos: cada grupo sólo habla consigo mismo (en los dos sentidos). Los nodos no nombrados forman otro grupo |
| `isolate node3` | Aísla un nodo del resto |
| `heal` | Quita todos los fallos simulados de todos los nodos (funciona aunque haya partición) |
| `slow node2 3000` | node2 responde con 3 s de retraso (0 = normal) |
| `loss node2 0.3` | node2 pierde el 30 % de los mensajes que envía (0 = normal) |
| `corrupt CLAVE [NODO]` | Corrompe en disco un bloque de una copia, sin cambiar su tamaño |
| `orphan NODO` | Crea un bloque sin metadatos, como un PUT que murió antes de confirmar |

Estos fallos se inyectan en la capa de red de cada nodo. El código de replicación ve
exactamente los mismos errores que con una red real: conexión rechazada o tiempo agotado.

---

## 8. Observar

| Comando | Qué muestra |
|---|---|
| `status` | Tabla de nodos (membresía, salud, objetos, bloques, disco, fallos simulados, estado de reparación), resumen de réplicas, objetos con problemas y últimos eventos |
| `nodes` | Sólo la tabla de nodos |
| `watch` | `status` que se refresca cada 2 s |
| `events [N]` / `events -f` | Últimos eventos de todos los nodos / seguirlos en vivo (`--requests` añade las peticiones) |
| `check` | ¿Cada objeto tiene sus N copias completas en su sitio? Termina con código 2 si no |
| `wait converged` | Espera a que `check` dé convergido (`--timeout 120`) |
| `wait members 5` | Espera a que haya 5 nodos HEALTHY |
| `wait node2 DOWN` | Espera a que node2 esté en ese estado (salud o membresía) |
| `config` | Parámetros del clúster (N, W, R, tiempos) |
| `logs node2 [-f]` | Logs del contenedor |
| `ui` | Abre la interfaz web |

Cómo leer los estados. Cada uno lleva icono y texto, no sólo color:

| Salud (vista por cada nodo) | Membresía (replicada por gossip) | Réplicas de un objeto |
|---|---|---|
| ● HEALTHY responde | ACTIVE participa en la ubicación | ✔ en su sitio (N copias completas donde tocan) |
| ◐ SUSPECT falló algún heartbeat | ⇢ DRAINING entregando sus copias | ▼ copias de menos |
| ✖ DOWN no responde | ⊘ RETIRADO (DECOMMISSIONED) | ▲ copias de más (entrega pendiente) |
| ↻ RECOVERING acaba de volver | | ⇄ fuera de sitio · ✖ sin copia accesible |

La salud es **local**: cada nodo decide por su cuenta quién está caído, y `status` indica
desde qué nodo se ve.

---

## 9. Reparación manual

La reparación es automática: cada nodo repara sus copias cada `REPAIR_INTERVAL` segundos y
enseguida tras un evento. Estos comandos la lanzan al momento para no esperar:

| Comando | Qué hace cada nodo |
|---|---|
| `repair [NODO]` | Un ciclo completo: anti-entropía de metadatos, copia de los bloques que le faltan, entrega de las copias que ya no le tocan y recogida de basura |
| `scrub [NODO]` | Recalcula el SHA-256 de todos sus bloques; los corruptos se retiran y se reponen desde otra copia |

---

## 10. Guiones de escenarios (`run`)

Un guion es un fichero de texto con un comando por línea; `run` los ejecuta en orden y para
en el primero que falla.

| Línea | Significado |
|---|---|
| `# texto` | Comentario |
| `echo TEXTO` | Título en pantalla |
| `kill node2`, `-b fotos put $1 $NAME`… | Cualquier comando de esta guía (sin `./boveda`) |
| `!docker ps` | Comando de terminal (se ejecuta en la carpeta del proyecto) |
| `sleep 5` | Esperar 5 s |
| `pause` (sin argumentos) | Esperar ENTER (se salta con `--yes`) |
| `-COMANDO` | Si falla, se sigue |
| `?COMANDO` | Se espera que **falle**, por ejemplo escribir en un nodo aislado |

Variables: `$1`…`$9` son los argumentos que siguen al guion, `$NAME` es el nombre del fichero
`$1` y `$BUCKET` el bucket de `--bucket`.

Guiones incluidos en `escenarios/`:

| Guion | Situación |
|---|---|
| `demo-completa.txt` | Recorrido por todos los requisitos (≈ 5 min, con pausas) |
| `caida-nodo.txt FICHERO NODO` | Cae un nodo que guarda tu fichero: se sigue leyendo y escribiendo, se re-replica y vuelve |
| `sin-spof.txt` | Se cae cada nodo por turnos, incluido node1; el servicio no se interrumpe |
| `particion.txt` | Partición: los dos lados escriben, al curar gana la última escritura; un nodo aislado no llega a W |
| `escalar.txt` | Añadir 2 nodos, cambiar pesos, drenar y eliminar un nodo |
| `corrupcion.txt` | Copia corrupta no servida y reparada; recogida de bloques huérfanos |
| `membresia.txt` | Congelar un nodo, propagación de cambios por gossip, dar un nodo por perdido |
| `red-lenta.txt` | Nodo lento y pérdida de mensajes |
| `objeto-grande.txt FICHERO` | Troceado en bloques de 4 MB y verificación |
| `archivo.txt FICHERO` | Subir un fichero y comprobarlo desde varios nodos |

```bash
REPAIR_DELAY_SECONDS=10 REPAIR_INTERVAL_SECONDS=3 ./boveda up --nodes 5
```

```bash
./boveda run escenarios/demo-completa.txt
```

```bash
./boveda run escenarios/caida-nodo.txt ~/Descargas/video.mp4 node2 --yes
```

### Ejemplos desde la interfaz

El panel **Ejemplos** de `/ui` tiene once casos: operaciones básicas, cualquier nodo atiende,
objeto grande, se cae un nodo, dos caídas a la vez, partición, nodo aislado, copia corrupta, nodo
lento, mensajes perdidos y crecer/decrecer. Cada uno explica qué demuestra, qué hace y qué
debería pasar. Al pulsar **Ejecutar** se ve cada paso con su comprobación.

- Trabajan en el bucket `ejemplos` y usan la misma API que la consola.
- Al terminar, fallar o pulsar **Detener**, curan la red y arrancan los nodos que mataron. Si se
  cierra la página a mitad, hay que hacerlo a mano: `./boveda heal` y `./boveda start NODO`.
- Si faltan nodos, el botón queda desactivado y se indica cuántos hacen falta. Con N=5, W=3, R=3
  bastan 6 nodos para todos.

---

## 11. Recetas: «quiero ver qué pasa si…»

**…se cae un nodo de 5:**

```bash
./boveda kill node3 && ./boveda wait node3 DOWN
```

```bash
./boveda fill 10 && ./boveda ls relleno/           # se sigue escribiendo y leyendo
```

```bash
./boveda wait converged && ./boveda check          # pasado REPAIR_DELAY: 3 copias otra vez
```

**…se caen 2 nodos a la vez:** `kill node2` y `kill node4`. Con N=3, cada objeto conserva al
menos una copia viva y se puede leer. `wait converged` muestra cómo se vuelve a 3 copias con
los nodos que quedan.

**…vuelve un nodo con datos viejos:** mátalo, sobrescribe y borra objetos que tenía, y
arráncalo con `start`. La anti-entropía le lleva las versiones nuevas y las lápidas, y la
recogida de basura borra sus bloques viejos.

**…se cae el nodo que uso:** `kill node1` y después cualquier comando. La consola dice que
sigue con otro nodo, y la interfaz web también cambia sola de nodo.

**…crece el clúster de 3 a 10 nodos:** `add --count 7 --wait`, luego `wait converged` y `nodes`.
Cada nodo queda con ~3/10 de los objetos.

**…dos clientes escriben la misma clave a la vez:** `--via node1 put --text A k` y
`--via node2 put --text B k`. Todos los nodos acaban con la misma versión, la de sello HLC
mayor.

**…hay una partición de red:**

```bash
./boveda partition node1,node2 node3,node4,node5
```

```bash
./boveda --via node1 put --text izquierda k
```

```bash
./boveda --via node4 put --text derecha k
```

```bash
./boveda heal && ./boveda wait converged && ./boveda --via node1 get k
```

El resultado es `derecha`, la última escritura.

**…se estropea un disco:** usa `corrupt CLAVE NODO` y después `get CLAVE`: los datos llegan
bien. `scrub` y luego `check` muestran la copia repuesta.

**…retiro un nodo para siempre:** `drain node4`, `wait node4 DECOMMISSIONED` y después
`remove node4 --wipe`.

**…pierdo un nodo y no va a volver:** `remove node4 --wipe --forget`. Se re-replica sin
esperar.

**…quiero más copias:** apaga con `down`, arranca con
`REPLICATION_FACTOR=5 WRITE_QUORUM=3 READ_QUORUM=3 ./boveda up --nodes 7`, y luego mata 2
nodos: todo sigue legible y escribible.

---

## 12. Parámetros (variables de entorno)

Se pasan al arrancar (`VAR=valor ./boveda up …` o `… ./boveda local up …`). Los nodos creados
en caliente heredan los mismos valores.

| Variable | Por defecto | Qué controla |
|---|---|---|
| `REPLICATION_FACTOR` (N) | 3 | Copias de datos y de metadatos de cada objeto |
| `WRITE_QUORUM` (W) | 2 | Copias confirmadas (con fsync) para responder a un PUT/DELETE |
| `READ_QUORUM` (R) | 2 | Réplicas de metadatos consultadas en cada lectura (R+W>N: lectura fuerte sin partición) |
| `CHUNK_SIZE_KB` | 4096 | Tamaño de bloque al trocear objetos |
| `MAX_OBJECT_SIZE_MB` | 1024 | Tamaño máximo de objeto |
| `PEER_TIMEOUT_SECONDS` | 5 | Espera máxima a otro nodo |
| `HEARTBEAT_INTERVAL_SECONDS` | 1 | Cada cuánto sondea cada nodo a los demás |
| `SUSPECT_AFTER` / `DOWN_AFTER` | 2 / 4 | Fallos seguidos para SUSPECT / DOWN |
| `RECOVER_AFTER` | 3 | Respuestas seguidas para volver de RECOVERING a HEALTHY |
| `GOSSIP_INTERVAL_SECONDS` / `GOSSIP_FANOUT` | 1 / 3 | Ritmo y alcance del gossip de membresía |
| `REPAIR_DELAY_SECONDS` | 30 | Tiempo en DOWN antes de re-replicar lo de ese nodo (evita mover datos por un simple reinicio) |
| `REPAIR_INTERVAL_SECONDS` | 5 | Cada cuánto repara cada nodo |
| `SCRUB_INTERVAL_SECONDS` | 300 | Cada cuánto comprueba cada nodo los checksums de todo su disco |
| `ORPHAN_GRACE_SECONDS` | 60 | Edad mínima de un bloque sin metadatos antes de borrarlo |
| `DELETE_GRACE_SECONDS` | 5 | Retraso del borrado físico de bloques de versiones viejas |
| `TOMBSTONE_TTL_SECONDS` | 86400 | Cuánto se conserva la lápida de un DELETE (debe superar la caída más larga esperable) |
| `MAX_COPIES_PER_CYCLE` | 200 | Bloques que copia un nodo por ciclo de reparación |
| `DOCKER_ADMIN` | 1 (compose) | Permite crear y parar nodos desde la consola o la interfaz |
| `PUBLIC_HOST` | localhost | Host con el que se anuncian las URLs públicas (para usar el clúster desde otra máquina) |

---

## 13. API HTTP (todo lo que usa la consola)

| Método y ruta | Uso |
|---|---|
| `PUT/GET/HEAD/DELETE /buckets/{b}/objects/{clave}` | Objetos (atajo `/objects/{clave}` = bucket `default`) |
| `GET /buckets/{b}/objects?prefix=&after=&limit=` · `GET /buckets` | Listados |
| `GET /cluster/status` · `/cluster/nodes` · `/cluster/config` | Estado global, membresía, parámetros |
| `GET /cluster/check` · `/cluster/locate?bucket=&key=` | Convergencia de réplicas · dónde está un objeto |
| `GET /cluster/events` · `/cluster/feed?cursors=` | Eventos · actividad en vivo |
| `POST /cluster/nodes` `{"count":2,"weight":1}` | Crear nodos (contenedores, o procesos en modo local) |
| `POST /cluster/nodes/{id}/{stop,start,kill,pause,unpause,restart}` | Proceso o contenedor del nodo |
| `POST /cluster/nodes/{id}/{drain,activate,forget}` · `/weight {"weight":2}` | Membresía |
| `DELETE /cluster/nodes/{id}?wipe=true&forget=true` | Eliminar un nodo |
| `POST /cluster/join {"url":…}` | Presentar un nodo |
| `POST /cluster/repair?node=` · `/cluster/scrub?node=` | Reparación |
| `POST /cluster/partition {"groups":[["node1","node2"]]}` · `/cluster/heal` | Particiones |
| `POST /cluster/faults {"node":"node2","delay_ms":2000,"loss":0.3}` | Lentitud y pérdida |
| `POST /cluster/chaos/corrupt {"bucket","key","node"}` · `/cluster/chaos/orphan {"node"}` | Corrupción y basura |

La documentación interactiva de FastAPI está en `http://localhost:9001/docs`.

---

## 14. Tests

Hay tests unitarios y de escenarios con clústeres virtuales de 3 a 10 nodos, en un solo
proceso y sin Docker. Cubren:

- CRUD;
- troceado;
- caída de cada nodo por turnos;
- dos caídas simultáneas;
- quórum perdido;
- sloppy quorum y entrega de copias;
- nodo congelado o lento;
- corrupción y scrub;
- particiones con escrituras en los dos lados;
- pérdida de mensajes y escrituras concurrentes;
- escalado de 5 a 7 nodos, drenado y pesos;
- 10 nodos con 100 objetos;
- N=5/W=3/R=3;
- administración con Docker (contra un Docker simulado);
- la propia consola.

```bash
cd node && python3 -m unittest discover -s tests -t .
```

Prueba de extremo a extremo contra un clúster real, con Docker o en modo local:

```bash
REPAIR_DELAY_SECONDS=10 REPAIR_INTERVAL_SECONDS=3 ./boveda up --nodes 4
```

```bash
python3 tests/e2e_test.py
```

---

## 15. Problemas frecuentes

| Síntoma | Causa y solución |
|---|---|
| `Ningún nodo de Bóveda responde` | El clúster no está levantado (`./boveda up` o `./boveda local up`), o está en otra máquina (`--node URL`) |
| `add` responde 501 | El nodo se arrancó a mano, sin acceso a Docker ni al modo local. Levanta el clúster con `./boveda up` (activa `DOCKER_ADMIN=1`) o `./boveda local up` |
| `Docker: No such image boveda-node` | Falta construir la imagen: `docker compose build` |
| `wait converged` tarda | Con un nodo caído se espera `REPAIR_DELAY_SECONDS` (30 s por defecto) antes de re-replicar. Usa `forget NODO` o arranca con un valor menor |
| Un nodo no se puede drenar | Quedarían menos de N nodos activos: el sistema conserva su copia hasta que haya sitio (`add`) |
| `docker compose down` falla porque la red está en uso | Usa `./boveda down`, que elimina también los nodos creados en caliente |
| PUT da 503 | No hay W nodos alcanzables desde el nodo que coordina (por ejemplo, un nodo aislado). No se ha publicado nada; repite cuando haya red |
