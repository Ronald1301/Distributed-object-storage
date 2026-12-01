# P16 — Servicio distribuido de almacenamiento de objetos

Almacén de objetos estilo S3 (`clave + bytes + metadatos`) repartido entre varios
**Storage Nodes** independientes, con replicación, verificación de integridad SHA-256,
detección de fallos, reparación automática, reconciliación y cambios de membresía.

- **Stack**: Python 3.13 · FastAPI · PostgreSQL 17 · Docker Compose (sin Kafka, Redis ni Kubernetes).
- **Diseño y justificación** de cada decisión: [`docs/DISENO.md`](docs/DISENO.md).
- **Orientación oficial**: [`docs/ORIENTACION.md`](docs/ORIENTACION.md).
- **Guion de la demo** para la defensa: [`docs/DEMO.md`](docs/DEMO.md).
- **Todos los comandos** (Docker, CLI, guiones, curl): [`docs/COMANDOS.md`](docs/COMANDOS.md).
- **Interfaz visual en vivo**: <http://localhost:8080/ui> (o `python3 scripts/p16.py watch`).

## Ramas y versiones

El trabajo se organiza por fases. Cada cambio se integra mediante un pull request dirigido a la rama de la versión correspondiente.

| Rama | Estado y propósito |
|---|---|
| `main` | Rama estable; contiene la versión nativa, la entrega Ray integrada y un entrypoint opcional para usar la UI compartida con Ray. |
| `native-v1` | Línea base nativa con FastAPI, PostgreSQL y HRW para comparación con Ray. Se conserva en el tag `baseline-postgres-2026-11` y está protegida. |
| `ray-prototype` | Rama de referencia y trabajo para el core Ray de Fase 1; la entrega está integrada en `main`. |
| `native-v2` | Rama planificada para la Fase 2: rediseño nativo sin Ray. Se creará después de la entrega del prototipo. |

Los PR de la versión nativa de referencia deben dirigirse a `native-v1`; los del prototipo, a `ray-prototype`. Los cambios documentales generales pueden proponerse contra `main`.

### Ejecutar la versión nativa (`native-v1`)

Esta es la versión con API HTTP y UI. Clona su rama y levanta los servicios con Docker Compose:

```bash
git clone --branch native-v1 https://github.com/Ronald1301/Distributed-object-storage.git native-project
cd native-project
docker compose up -d --build --wait
```

Abre <http://localhost:8080/ui>. Para comprobar el servicio usa `docker compose ps` y
`python scripts/p16.py status`. Los requisitos, comandos de uso y opciones para detener el
sistema están en las secciones siguientes de este README.

### Ejecutar y probar la versión Ray

`ray-prototype` contiene los actores y el driver de las operaciones P16, además de los
experimentos. Es un prototipo de biblioteca/driver: no levanta la API HTTP ni la UI de
`native-v1`. Los experimentos arrancan un clúster Ray local de un nodo; no demuestran
separación física entre máquinas.

#### Abrir la misma UI con backend Ray

El backend nativo sigue siendo el predeterminado en Docker. Para operar el prototipo Ray
con la misma página `gateway/app/static/ui.html`, instala los requisitos opcionales y
arranca `gateway.app.ray_main:app` en el puerto 8081. Este entrypoint conecta a un clúster
Ray compartido ya iniciado y descubre actores persistentes; nunca crea un clúster separado
por worker web. En la vista Ray, salud, reparación y scrub aparecen explícitamente como no
disponibles porque `MetadataService` no mantiene esas funciones.

Hazlo desde un clon de `main` (la rama contiene el core Ray y este adaptador), crea un
entorno e instala los requisitos en cada host que vaya a ejecutar actores:

```powershell
git clone --branch main https://github.com/Ronald1301/Distributed-object-storage.git ray-ui
cd ray-ui
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-ray-ui.txt
```

Prepara un clúster Ray de al menos dos Ray nodes físicos (un solo nodo local no cumple RF=2
con ubicación física distinta). En la máquina coordinadora inicia el head y, en otra máquina,
conecta un worker. Cada host worker debe tener también el clon y los requisitos instalados:

```powershell
\.venv\Scripts\ray.exe start --head --port=6379
# En cada máquina worker, sustituye la IP por la del head:
\.venv\Scripts\ray.exe start --address=<IP_DEL_HEAD>:6379
```

Prepara una sola vez los actores con disco persistente. Cada `RAY_NODE_ID` debe ser distinto;
la ruta de datos de un StorageNode es local a ese Ray node. El MetadataService se agenda en
el Ray node indicado por el primer `--storage`, así que `--metadata-dir` también debe ser
un directorio persistente de ese host.

```powershell
# En otra sesión, consulta IDs disponibles del clúster; cada actor debe ir en un ID distinto.
\.venv\Scripts\python.exe -c "import ray; ray.init(address='auto'); [print(n['NodeID']) for n in ray.nodes() if n['Alive']]; ray.shutdown()"
\.venv\Scripts\python.exe -m ray_proto.init_ui_actors --address auto `
  --metadata-dir C:\P16\ray-data\metadata `
  --storage storage1=<RAY_NODE_ID_1>=C:\P16\ray-data\storage1 `
  --storage storage2=<RAY_NODE_ID_2>=C:\P16\ray-data\storage2
$env:RAY_ADDRESS = "auto"
$env:REPLICATION_FACTOR = "2"
$env:WRITE_ACKS = "2"
\.venv\Scripts\python.exe -m uvicorn gateway.app.ray_main:app --host 0.0.0.0 --port 8081
```

En Linux/macOS, clona `main`, crea el entorno e instala los requisitos en cada host que
ejecutará actores. Inicia el head, conecta workers y consulta los IDs:

```bash
git clone --branch main https://github.com/Ronald1301/Distributed-object-storage.git ray-ui
cd ray-ui
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-ray-ui.txt
.venv/bin/ray start --head --port=6379
# En cada worker: .venv/bin/ray start --address=<IP_DEL_HEAD>:6379
.venv/bin/python -c "import ray; ray.init(address='auto'); [print(n['NodeID']) for n in ray.nodes() if n['Alive']]; ray.shutdown()"
```

Con los IDs distintos, crea los actores persistentes (usa directorios duraderos locales a
cada Ray node) y arranca la API:

```bash
.venv/bin/python -m ray_proto.init_ui_actors --address auto \
  --metadata-dir /var/lib/p16/metadata \
  --storage storage1=<RAY_NODE_ID_1>=/var/lib/p16/storage1 \
  --storage storage2=<RAY_NODE_ID_2>=/var/lib/p16/storage2
export RAY_ADDRESS="auto"  # usa IP_DEL_HEAD:6379 si el adaptador corre en otra máquina
export REPLICATION_FACTOR=2 WRITE_ACKS=2
.venv/bin/python -m uvicorn gateway.app.ray_main:app --host 0.0.0.0 --port 8081
```

Abre <http://localhost:8081/ui>. El feed de actividad es temporal y vive en memoria del
proceso web; los metadatos y blobs confirmados viven en los actores.
Este adaptador no implementa health checks, reconciliación, scrub ni reparación automática.

Clona la rama y crea un entorno virtual:

```bash
git clone --branch ray-prototype https://github.com/Ronald1301/Distributed-object-storage.git ray-project
cd ray-project
python -m venv .venv
```

Instala Ray y ejecuta las pruebas. La evidencia del driver se generó con Ray 2.60.0 en
Windows; el mapa de dependencias registra además una comprobación con Ray 2.60.1 en macOS.

```powershell
# Windows PowerShell
.\.venv\Scripts\python.exe -m pip install "ray==2.60.0"
.\.venv\Scripts\python.exe -m unittest discover -s ray_proto\tests -p "test_*.py"
.\.venv\Scripts\python.exe -m unittest ray_proto.tests.e2e_test
```

```bash
# Linux / macOS
.venv/bin/python -m pip install "ray==2.60.0"
.venv/bin/python -m unittest discover -s ray_proto/tests -p 'test_*.py'
.venv/bin/python -m unittest ray_proto.tests.e2e_test
```

Para repetir los experimentos, usa los comandos desde la raíz de ese clon:

```powershell
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations all --output docs/fase1/evidencia/r6
.\.venv\Scripts\python.exe -m ray_proto.experiments.course_gap_scenarios all --output docs/fase1/evidencia/curso-p16
```

```bash
.venv/bin/python -m ray_proto.experiments.driver_operations all --output docs/fase1/evidencia/r6
.venv/bin/python -m ray_proto.experiments.course_gap_scenarios all --output docs/fase1/evidencia/curso-p16
```

En el clon Ray consulta el [manual de experimentos](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/docs/fase1/experimentos.md), la [auditoría P16](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/docs/fase1/cobertura_orientacion_p16.md) y los [experimentos de brechas](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/docs/fase1/experimentos_brechas_p16.md). Para levantar la versión nativa con HTTP y UI, sigue las instrucciones de Docker de este README; no mezcles sus comandos con el prototipo Ray.

```
Cliente ──HTTP──▶ Gateway :8080 ──▶ storage1 / storage2 / storage3 (+ storage4 opcional)
                     │                   (cada uno con su propio volumen Docker)
                     └──▶ PostgreSQL (metadatos: objetos, versiones, réplicas, nodos)
```

## Empezar desde cero: qué versión ejecutar

Este repositorio tiene dos líneas de trabajo con objetivos distintos:

| Versión | Para qué sirve | Qué puedes abrir |
|---|---|---|
| `native-v1` | Sistema de almacenamiento funcional con Docker Compose, API y nodos de almacenamiento. | La interfaz web en `http://localhost:8080/ui`. |
| `ray-prototype` | Prototipo académico de actores Ray: operaciones PUT/GET/DELETE/LIST con quórum e idempotencia, y sus experimentos de fallos. No es el servicio HTTP/Docker nativo. | Los informes de `docs/fase1/evidencia/`; los flujos están en [`escenarios/ray/README.md`](escenarios/ray/README.md). Para la UI compartida usa el entrypoint opcional documentado arriba. |

### Levantar el sistema nativo y ver la interfaz

Necesitas Git, Docker con Docker Compose v2 y un navegador. Clona la rama nativa:

```bash
git clone --branch native-v1 https://github.com/Ronald1301/Distributed-object-storage.git
cd Distributed-object-storage
docker compose up -d --build --wait
docker compose ps
```

Cuando los contenedores aparezcan como `healthy`, abre **<http://localhost:8080/ui>**. La interfaz muestra nodos, réplicas y eventos mientras usas el almacén. Prueba una operación desde otra terminal:

```bash
python scripts/p16.py status
python scripts/p16.py seed 3
```

Para detener el servicio y conservar sus datos:

```bash
docker compose down
```

Para detenerlo y borrar los volúmenes con los datos:

```bash
docker compose down -v
```

### Abrir y repetir los experimentos Ray

Los informes ya guardados se pueden consultar sin instalar Ray: abre `docs/fase1/experimentos.md` y sigue los enlaces “informe visual”. Para generar HTML de nuevo a partir de los JSON existentes, clona `ray-prototype` y ejecuta desde la raíz:

```bash
git clone --branch ray-prototype https://github.com/Ronald1301/Distributed-object-storage.git ray-project
cd ray-project
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\python.exe -m pip install "ray==2.60.0"
.\.venv\Scripts\python.exe -m ray_proto.experiments.render_reports
# Linux:
# .venv/bin/python -m pip install "ray==2.60.0"
# .venv/bin/python -m ray_proto.experiments.render_reports
```

Los resultados visuales y su salida JSON quedan en `docs/fase1/evidencia/r4/`. Abre en el navegador los archivos `actor_failure.html`, `ray_wait.html`, `actor_retry.html`, `latency.html` y `concurrent_put.html`. Cada informe es un HTML autocontenido; el bloque “Salida JSON completa” conserva los valores de la evidencia original. Para ejecutar de nuevo un escenario, consulta el comando exacto y sus límites en [`docs/fase1/experimentos.md`](docs/fase1/experimentos.md).

Los escenarios se ejecutaron en Windows con Python 3.14.10 y Ray 2.60.0. En Linux, crea el entorno virtual como arriba y usa `.venv/bin/python`; el comportamiento debe verificarse en el entorno donde se vaya a presentar. Los experimentos usan Ray local en una sola máquina y no levantan el servicio HTTP ni sus componentes de Docker Compose.

### Probar las operaciones del driver Ray

Estos guiones llaman a `RayObjectDriver` para probar el ciclo PUT/GET/LIST/DELETE, la
lectura tras caída/corrupción, PUT parcial y ambiguo, latencia, concurrencia y el rechazo de
réplicas co-ubicadas. Con Ray instalado en `.venv`, desde la raíz:

La revisión contra la metodología y las brechas de escenarios F/W están en
[`docs/fase1/cobertura_orientacion_p16.md`](docs/fase1/cobertura_orientacion_p16.md).
Los ensayos nuevos sobre esas brechas (hipótesis, límites, resultados y evidencia JSON/HTML)
están en [`docs/fase1/experimentos_brechas_p16.md`](docs/fase1/experimentos_brechas_p16.md).

Para repetirlos en Ray local:

```bash
python -m ray_proto.experiments.course_gap_scenarios all --output docs/fase1/evidencia/curso-p16
```

En PowerShell utiliza `\.venv\Scripts\python.exe` si Ray está instalado en `.venv`.
Estos ensayos simulan fallos en las llamadas de actores, no fallos de red físicos; los
resultados y limitaciones están descritos en el informe enlazado.

```bash
python -m ray_proto.experiments.driver_operations lifecycle --output docs/fase1/evidencia/r6/lifecycle.json
python -m ray_proto.experiments.driver_operations node-down --output docs/fase1/evidencia/r6/node-down.json
python -m ray_proto.experiments.driver_operations corrupt-fallback --output docs/fase1/evidencia/r6/corrupt-fallback.json
python -m ray_proto.experiments.driver_operations partial --output docs/fase1/evidencia/r6/partial-put.json
python -m ray_proto.experiments.driver_operations ambiguous --output docs/fase1/evidencia/r6/ambiguous-retry.json
python -m ray_proto.experiments.driver_operations metadata-ambiguous --output docs/fase1/evidencia/r6/metadata-ambiguous.json
python -m ray_proto.experiments.driver_operations latency --delay 1.5 --output docs/fase1/evidencia/r6/slow-replica.json
python -m ray_proto.experiments.driver_operations concurrent --output docs/fase1/evidencia/r6/concurrent-put.json
python -m ray_proto.experiments.driver_operations placement --output docs/fase1/evidencia/r6/physical-placement.json
```

En PowerShell usa `\.venv\Scripts\python.exe` en lugar de `python` si tu entorno no está
activado. Cada comando produce un JSON de evidencia y un HTML junto a él. El cluster local
tiene una sola máquina; estos experimentos no prueban separación física ni reparación
automática. Revisa [la correspondencia con los escenarios nativos](escenarios/ray/README.md)
antes de la demo.

---
## Contrato que ofrece el sistema

| | |
|---|---|
| Ubicación | Rendezvous hashing ponderado (HRW) sobre el id estable (ULID) del objeto |
| Redundancia | 2 copias (RF=2) en nodos distintos, sin nodo primario |
| Durabilidad | Un PUT responde 2xx sólo tras escribir **2 copias con `fsync` y SHA-256 verificado** y confirmar los metadatos |
| Tolerancia | Sin pérdida de datos confirmados si se pierde 1 nodo; se puede leer mientras quede 1 copia válida y escribir mientras haya 2 nodos |
| Consistencia | Lectura-tras-escritura fuerte por clave; PUT concurrentes: gana el último (o `If-Match` / `If-None-Match`) |
| Integridad | SHA-256 al escribir, al leer, al copiar entre nodos y en un *scrub* periódico; nunca se sirven datos corruptos |
| Reparación | Reconciliación cada 10 s; re-replicación de un nodo caído tras 30 s; *read-repair* inmediato |

(Se puede consultar en vivo: `curl localhost:8080/cluster/config`).

---

## 1. Requisitos

- **Docker Desktop** (o Docker Engine) con Docker Compose v2.
- **Python 3.10+** en tu máquina, sólo para la CLI de ayuda, la demo y los tests (no necesita instalar paquetes).
- **curl** (opcional).
- Puerto **8080** libre.

## 2. Arrancar y parar

```bash
docker compose up -d --build --wait     # gateway + 3 storage nodes + PostgreSQL
docker compose ps                       # todos deben estar "healthy"
```

```bash
docker compose down                     # parar (los datos se conservan en los volúmenes)
docker compose down -v                  # parar y BORRAR todos los datos
```

La primera vez tarda un poco (descarga `python:3.13-slim` y `postgres:17-alpine`).
Comprobación rápida:

```bash
curl -s localhost:8080/health
python3 scripts/p16.py status
```

## 3. Usar el almacén con curl

Las claves pueden llevar `/` (como carpetas). `/objects/...` usa el bucket `default`;
para otros buckets: `/buckets/<bucket>/objects/<clave>` (se crean solos al primer PUT).

**Subir (PUT)**

```bash
curl -X PUT --data-binary @foto.jpg http://localhost:8080/objects/fotos/foto.jpg
```

La respuesta indica el id estable, la versión, el SHA-256 y en qué nodos quedaron las copias:

```json
{
  "id": "01M3MR91WWM02M7GK81PQSDTKY",
  "key": "fotos/foto.jpg",
  "version": 1,
  "checksum_sha256": "9117d4…",
  "replicas": ["storage3", "storage1"],
  "durability": "2 copias en nodos distintos, cada una con checksum verificado y fsync; …"
}
```

Opciones útiles del PUT:

```bash
# tipo de contenido y metadatos de usuario
curl -X PUT -H "Content-Type: image/jpeg" -H "X-Meta-Autor: ana" \
     --data-binary @foto.jpg localhost:8080/objects/fotos/foto.jpg
# crear sólo si no existe
curl -X PUT -H "If-None-Match: *" --data-binary @foto.jpg localhost:8080/objects/fotos/foto.jpg
# en otro bucket
curl -X PUT --data-binary @notas.txt localhost:8080/buckets/trabajo/objects/notas.txt
```

**Descargar (GET)**

```bash
curl -o copia.jpg http://localhost:8080/objects/fotos/foto.jpg
curl -si http://localhost:8080/objects/fotos/foto.jpg -o /dev/null   # ver cabeceras
```

Cabeceras interesantes: `X-Served-By` (nodo que sirvió el objeto), `X-Read-Attempts`
(p. ej. `storage2=error,storage1=ok`), `ETag` (= SHA-256), `X-Object-Version`.

**Metadatos (HEAD)**

```bash
curl -I http://localhost:8080/objects/fotos/foto.jpg        # incluye X-Replicas
```

**Listar (LIST)**

```bash
curl http://localhost:8080/objects                           # bucket default
curl "http://localhost:8080/objects?prefix=fotos/&limit=50"  # por prefijo, paginado (after=)
curl http://localhost:8080/buckets                           # buckets existentes
```

**Borrar (DELETE)**

```bash
curl -X DELETE http://localhost:8080/objects/fotos/foto.jpg  # 204 (idempotente)
```

Documentación interactiva (Swagger) en <http://localhost:8080/docs>.

## 4. CLI de ayuda: `scripts/p16.py`

Sólo usa la librería estándar de Python. Resume lo más útil:

```bash
python3 scripts/p16.py status                 # nodos, salud, reparto de réplicas, estado de los objetos
python3 scripts/p16.py watch                  # abre la interfaz visual en el navegador (ver § 4.1)
python3 scripts/p16.py watch --terminal       # estado + eventos en la terminal, refrescado cada 2 s
python3 scripts/p16.py put foto.jpg fotos/foto.jpg
python3 scripts/p16.py get fotos/foto.jpg copia.jpg   # indica qué nodo lo sirvió
python3 scripts/p16.py head fotos/foto.jpg
python3 scripts/p16.py ls fotos/
python3 scripts/p16.py rm fotos/foto.jpg
python3 scripts/p16.py seed 20                # sube 20 objetos de prueba (demo/…)
python3 scripts/p16.py locate fotos/foto.jpg  # ranking HRW (dónde debería estar) vs réplicas reales
python3 scripts/p16.py events 30              # fallos, reparaciones, corrupción, GC…
python3 scripts/p16.py wait converged         # esperar a que todo esté en su sitio
python3 scripts/p16.py verify foto.jpg fotos/foto.jpg  # ¿lo descargado es idéntico a mi fichero?
```

Para buckets distintos de `default`: `python3 scripts/p16.py --bucket trabajo ls`.
La lista completa, con ejemplos, está en [`docs/COMANDOS.md`](docs/COMANDOS.md).

### 4.1 Interfaz visual en vivo

```bash
python3 scripts/p16.py watch
```

Abre en el navegador <http://localhost:8080/ui>, una vista del almacén que se mueve con cada petición:

- **Plano de aplicación**: el cliente, el gateway (con sus módulos: API, ubicación HRW, detector de
  fallos, reconciliador, scrub) y PostgreSQL. Cada `curl` aparece en la lista del cliente y se
  anima su recorrido real: `PUT` → SHA-256 y HRW → 2 copias (`✓ guardado (fsync)`) → `commit` en
  PostgreSQL → `201`; `GET` → "¿dónde está?" → lectura de una réplica (`✗ SHA-256 no coincide` si
  está corrupta) → `200`; `HEAD`/`LIST` sólo consultan metadatos; `DELETE` deja una lápida.
- **Plano de datos**: cada Storage Node es una estantería y cada caja una **réplica**; **mismo
  color = mismo objeto**, así se ve que cada objeto está en 2 nodos distintos. Estados: `↗` copia
  fuera de su sitio, hueco punteado = "aquí debería haber una copia", rojo rayado = corrupta, gris
  tachada = pendiente de borrado físico. Un nodo caído se tapa con una trama roja.
- **Eventos**: sondeos del detector de fallos, caídas, re-replicación y reequilibrado (paquetes que
  viajan de nodo a nodo), corrupción, GC…
- Pulsa una caja para ver el **ranking HRW** de ese objeto y dónde están sus réplicas (Esc para soltar).
  Arriba puedes poner la animación en modo **lento** para explicarla en la defensa.

Déjala a la vista (idealmente proyectada) y lanza los `curl` o `p16.py` en una terminal.

### Guiones: varias acciones desde un fichero

`run` ejecuta en orden las acciones escritas en un fichero (una por línea) y puede recibir
tus propios ficheros como argumentos:

```bash
python3 scripts/p16.py run escenarios/archivo.txt ~/Desktop/foto.jpg     # ciclo completo de tu fichero
python3 scripts/p16.py run escenarios/caida-nodo.txt ~/Desktop/foto.jpg  # tu fichero con un nodo caído
python3 scripts/p16.py run escenarios/membresia.txt                      # añadir y retirar storage4
python3 scripts/p16.py run escenarios/demo-completa.txt                  # demo completa con pausas
```

Formato y cómo escribir los tuyos: [`docs/COMANDOS.md` § 3](docs/COMANDOS.md#3-guiones-ejecutar-varias-acciones-desde-un-fichero).

## 5. Probar la tolerancia a fallos

Deja abierta la interfaz visual (`python3 scripts/p16.py watch`) para ver los cambios en vivo.

| Escenario | Comandos | Qué debe pasar |
|---|---|---|
| Nodo caído | `docker compose stop storage2` y luego `python3 scripts/p16.py get demo/objeto-001.txt` | GET sigue funcionando (desde la otra réplica); storage2 pasa a `SUSPECT` y `DOWN` (~6 s); los PUT van a los otros nodos |
| Re-replicación | esperar 30 s con el nodo caído (`python3 scripts/p16.py wait repaired`) | Las copias perdidas se re-crean en los nodos vivos |
| Vuelta del nodo | `docker compose start storage2` | `RECOVERING → HEALTHY`; recibe sus réplicas, se retiran las sobrantes, se aplican los borrados pendientes |
| Nodo colgado | `docker compose pause storage3` / `unpause` | Timeouts → `SUSPECT`/`DOWN`; el servicio sigue |
| Dos nodos caídos | `docker compose stop storage1 storage2` | PUT → 503 (no hay 2 nodos); GET → 200 si hay copia en storage3, si no 503 (nunca datos erróneos) |
| Corrupción | `python3 scripts/p16.py corrupt demo/objeto-003.txt` y después `get` | `intentos: storageX=corrupt,storageY=ok`; la copia mala se repara sola |
| Corrupción sin lecturas | `corrupt …` y después `python3 scripts/p16.py scrub` | El scrub la detecta y la repara |
| Disco perdido | `python3 scripts/p16.py wipe storage1` y `python3 scripts/p16.py reconcile` | Réplicas `MISSING` detectadas y repuestas |
| Blob huérfano | `python3 scripts/p16.py orphan storage2` | Se elimina tras 60 s (`gc.orphan`) |
| PostgreSQL caído | `docker compose stop metadata-db` / `start` | 503 mientras no está; se recupera solo |

Ver los ficheros reales de un nodo: `docker compose exec storage1 ls -l /data/blobs`.

## 6. Añadir, retirar y ponderar nodos

```bash
# añadir storage4 (se registra solo y recibe ~25 % de las réplicas)
docker compose --profile scale up -d --wait storage4
python3 scripts/p16.py wait converged && python3 scripts/p16.py status

# retirarlo de forma ordenada (sus datos pasan a los demás)
python3 scripts/p16.py drain storage4
python3 scripts/p16.py wait storage4 DECOMMISSIONED
docker compose --profile scale stop storage4

# dar más capacidad a un nodo (recibe proporcionalmente más datos)
python3 scripts/p16.py weight storage3 2
```

Las mismas operaciones por HTTP: `POST /cluster/nodes/{id}/drain`, `POST /cluster/nodes/{id}/activate`,
`PATCH /cluster/nodes/{id}` con `{"weight": 2}`.

## 7. Demo guiada y tests

```bash
FAST=1 ./scripts/demo.sh           # demo completa paso a paso (ENTER para avanzar)
```

```bash
# tests end-to-end contra el clúster real (≈1–2 min con tiempos cortos)
REPAIR_DELAY_SECONDS=10 RECONCILE_INTERVAL_SECONDS=3 docker compose up -d --build --wait
python3 tests/e2e_test.py

# tests unitarios: ubicación/ids y convergencia del reconciliador con dobles en memoria
docker compose exec gateway python -m unittest discover -s tests -t .
# (o en local, sin Docker: cd gateway && pip install -r requirements.txt && python3 -m unittest discover -s tests -t .)

# comparar hash % N, anillo consistente y HRW al pasar de 3 a 4 nodos
docker compose exec gateway python -m tools.simulate_placement
```

## 8. Configuración

Variables del gateway (se pueden pasar al lanzar `docker compose up`, p. ej.
`REPAIR_DELAY_SECONDS=10 docker compose up -d`):

| Variable | Defecto | Significado |
|---|---|---|
| `REPLICATION_FACTOR` | 2 | Copias por objeto (RF) |
| `WRITE_ACKS` | 2 | Copias confirmadas necesarias para responder a un PUT (W ≤ RF) |
| `MAX_OBJECT_SIZE_MB` | 64 | Tamaño máximo de objeto |
| `STORAGE_TIMEOUT_SECONDS` | 5 | Timeout de cada operación contra un nodo |
| `HEALTH_INTERVAL_SECONDS` / `HEALTH_TIMEOUT_SECONDS` | 2 / 1 | Sondeo del detector de fallos |
| `SUSPECT_AFTER` / `DOWN_AFTER` | 1 / 3 | Fallos seguidos para SUSPECT / DOWN |
| `REPAIR_DELAY_SECONDS` | 30 | Tiempo en DOWN antes de re-replicar sus datos |
| `RECONCILE_INTERVAL_SECONDS` | 10 | Periodo de la reconciliación |
| `SCRUB_INTERVAL_SECONDS` | 300 | Periodo del scrub (verificación de checksums) |
| `ORPHAN_GRACE_SECONDS` | 60 | Edad mínima de un blob sin metadatos antes de borrarlo |
| `DELETE_GRACE_SECONDS` | 5 | Retardo del borrado físico (protege lecturas en curso) |
| `MAX_COPIES_PER_CYCLE` | 200 | Límite de copias por ciclo (reequilibrado gradual) |

## 9. Estructura del proyecto

```
docker-compose.yml         gateway, storage1-3, storage4 (perfil scale), metadata-db
gateway/app/
  main.py                  arranque, tareas de fondo, errores
  api_objects.py           API de objetos (PUT/GET/HEAD/DELETE/LIST)
  api_cluster.py           API de operación (/cluster/...)
  objects_service.py       semántica de cada operación (plano de aplicación)
  placement.py             rendezvous hashing ponderado (HRW)
  membership.py            membresía y máquina de estados de salud
  health_monitor.py        detector de fallos
  reconciler.py            reconciliación, reparación, reequilibrado, GC, scrub
  metadata.py              todas las consultas SQL (fuente de verdad)
  db.py                    esquema de PostgreSQL
  storage_client.py        cliente HTTP hacia los nodos
  live.py                  feed en memoria de la actividad (para la interfaz visual)
  static/ui.html           interfaz visual en vivo (/ui)
gateway/tests/             tests unitarios (placement, ids)
gateway/tools/             simulación comparativa de estrategias de ubicación
storage-node/app/
  main.py                  API del nodo (blobs, health, push, join)
  blob_store.py            escritura atómica con fsync y verificación SHA-256
scripts/p16.py             CLI de ayuda (incluye `run` para guiones)
scripts/demo.sh            demo guiada
escenarios/                guiones de acciones listos para `p16.py run`
tests/e2e_test.py          pruebas end-to-end (21 comprobaciones)
docs/DISENO.md             diseño y justificación (A–H)
docs/DEMO.md               guion de la defensa
docs/COMANDOS.md           referencia de todos los comandos
```

## 10. Problemas frecuentes

- **`port is already allocated`**: el 8080 está ocupado; libéralo o cambia `"8080:8080"` en
  `docker-compose.yml` (y usa `P16_URL=http://localhost:NUEVO` con la CLI).
- **La CLI dice que no puede conectar**: `docker compose ps` y `docker compose logs gateway`.
- **Empezar de cero**: `docker compose --profile scale down -v`.
- **Ver qué está pasando**: `docker compose logs -f gateway` o `python3 scripts/p16.py events 50`.

---

<!-- ai_use:start -->
## ai_use — Declaración de uso de inteligencia artificial

- **Herramienta registrada:** OpenAI Codex.
- **Uso:** apoyo para explorar el repositorio, preparar y revisar cambios de código,
  redactar y mantener documentación, y preparar guiones de experimentación.
- **Decisiones y responsabilidad:** las decisiones de diseño distribuido y la aceptación
  de cambios corresponden a Ronald y Agustín. El equipo revisa las propuestas y responde
  por el código y los documentos integrados.
- **Resultados:** los informes experimentales deben reflejar sólo ejecuciones observadas;
  la asistencia de IA no sustituye la ejecución ni la revisión de la evidencia.
- **Alcance de esta declaración:** registra el uso de Codex visible en el trabajo del repo.
  Cada integrante debe añadir otras herramientas que haya usado para producir aportes al
  proyecto antes de la entrega.

<!-- ai_use:end -->

## Enunciado inicial del proyecto

# 🥈 P16 — Almacenamiento distribuido de objetos

Una arquitectura posible:

```text
             ┌──────────┐
             │ Cliente  │
             └────┬─────┘
                  │
             ┌────▼─────┐
             │  Server  │
             └────┬─────┘
                  │
        ┌─────────┼─────────┐
        │         │         │
   ┌────▼───┐ ┌───▼────┐ ┌──▼─────┐
   │ Nodo 1 │ │ Nodo 2 │ │ Nodo 3 │
   └────────┘ └────────┘ └────────┘
```

Metodos a implementar primero:

```text
PUT
GET
DELETE
LIST
```

Propiedades a cumplir:

- Replicación.
- Hashing/ubicación.
- Checksums.
- Fallo de nodos.
- Recuperación.
- Reconciliación.

Esto permite empezar con algo sencillo y añadir progresivamente los conceptos de distribución.

---
