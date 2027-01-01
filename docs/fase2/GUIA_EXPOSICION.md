# Guía para aprender y exponer Bóveda

Este documento sirve para aprender a levantar el proyecto, recorrer la interfaz web y la
consola, y explicar el diseño en una exposición. Describe la versión nativa de `main`.
La guía de comandos completa está en [`GUIA_CLI.md`](GUIA_CLI.md); el diseño está en
[`diseno.md`](diseno.md) y el informe de arquitectura en
[`INFORME_ARQUITECTURA.md`](INFORME_ARQUITECTURA.md).

## 1. Qué hace el proyecto

Bóveda almacena objetos identificados por `bucket + clave`. El contenido se guarda como
bloques y los metadatos describen la versión, el tamaño y los checksums. Cada nodo ejecuta
la misma aplicación. Un nodo puede recibir una petición, coordinarla y guardar las réplicas
que le corresponden.

El diseño no tiene gateway, líder ni catálogo central. Cada nodo conserva bloques y una
réplica local de metadatos en SQLite. La aplicación implementa ubicación HRW, quórums,
membresía por gossip, detección mediante heartbeats, versiones HLC y reparación. HTTP,
FastAPI, SQLite y Docker proporcionan transporte, almacenamiento local o administración;
no deciden la replicación por el sistema.

### Vocabulario mínimo

| Término | En este proyecto |
|---|---|
| Objeto | Bytes identificados por bucket y clave. |
| Réplica | Copia completa del objeto en un nodo. |
| `N` | Número deseado de réplicas por objeto. |
| `W` | Confirmaciones requeridas para dar por durable un PUT o DELETE. |
| `R` | Respuestas de metadatos consultadas para un GET. |
| HRW | Regla determinista que ordena los nodos candidatos para cada objeto. |
| HLC | Sello lógico híbrido usado para ordenar versiones. |
| Read-repair | Reparación de réplicas atrasadas detectadas al leer. |
| Anti-entropía | Intercambio periódico de metadatos para converger. |
| Sloppy quorum | Si un destino preferido está caído, una réplica sustituta puede recibir la escritura. |

Los valores habituales de Compose son `N=3`, `W=2`, `R=2`. El escenario de dos fallos usa
7 nodos disponibles y `N=5`, `W=3`, `R=3`. No confundas el número de procesos levantados
con el factor de replicación: son valores diferentes.

## 2. Preparar y levantar el proyecto

### Windows (PowerShell)

1. Abre Docker Desktop y espera a que indique que el motor está activo.
2. Abre PowerShell en la carpeta raíz del repositorio.
3. Comprueba Python y Docker:

```powershell
python --version
docker compose version
```

4. Levanta siete nodos con la configuración del escenario de dos fallos:

```powershell
$env:REPLICATION_FACTOR = '5'
$env:WRITE_QUORUM = '3'
$env:READ_QUORUM = '3'
$env:REPAIR_DELAY_SECONDS = '10'
$env:REPAIR_INTERVAL_SECONDS = '3'
.\boveda.cmd up --nodes 7
```

5. Comprueba el estado y abre la UI:

```powershell
.\boveda.cmd status
.\boveda.cmd ui
```

Abre `http://localhost:9001/ui` si el navegador no se abre automáticamente.

### Linux

Con Docker Engine y el plugin `docker compose` disponibles, desde la raíz:

```bash
REPLICATION_FACTOR=5 WRITE_QUORUM=3 READ_QUORUM=3 \
REPAIR_DELAY_SECONDS=10 REPAIR_INTERVAL_SECONDS=3 ./boveda up --nodes 7
./boveda status
./boveda ui
```

La UI está en `http://localhost:9001/ui`. Para una demostración normal de tres nodos,
puedes ejecutar `./boveda up --nodes 3` (PowerShell: `.\boveda.cmd up --nodes 3`).

### Apagar

Al terminar la demostración:

```powershell
.\boveda.cmd down
```

```bash
./boveda down
```

`down` apaga el clúster y limpia los datos de la demostración. No lo ejecutes si quieres
conservar ese estado para seguir inspeccionándolo.

## 3. Recorrido de la interfaz web

La UI muestra el estado vivo del clúster y permite operar sin memorizar comandos.

1. **Nodos:** mira salud, membresía y estadísticas. “Añadir nodo” crea nodos que se unen
   al clúster. En las acciones de un nodo se pueden provocar o recuperar fallos.
2. **Ejemplos:** selecciona un ejemplo, revisa su explicación y pulsa ejecutar. La UI
   muestra cada paso; varios ejemplos revierten los fallos que provocan al terminar.
3. **Partición:** marca los nodos de un lado, pulsa “Partir” y luego “Curar red” para
   restablecer la comunicación.
4. **Objetos y réplicas:** consulta claves, versiones y distribución. Úsalo junto con
   `check` para hablar de convergencia y ubicación.
5. **Operaciones:** elige el coordinador automático o uno concreto, y ejecuta PUT, GET,
   HEAD, DELETE o LIST. Puedes subir un fichero o escribir contenido de texto.
6. **Peticiones y eventos:** observa resultados de las peticiones y eventos de membresía,
   reparación y fallos.
7. **Accesibilidad:** cambia el tema claro/oscuro y activa “letra grande”.

Para una exposición, empieza mostrando los nodos sanos y una operación PUT/GET. Después
provoca un fallo controlado, repite una operación y enseña la recuperación. Evita ejecutar
ejemplos que alteren datos que quieras conservar.

## 4. Consola: comandos que conviene dominar

En PowerShell usa `.\boveda.cmd`; en Linux usa `./boveda`. Los ejemplos siguientes usan la
forma Linux. En Windows, cambia solo el prefijo.

| Necesito… | Comando |
|---|---|
| Ver ayuda | `./boveda help` |
| Ver nodos y salud | `./boveda status` |
| Ver nodos registrados | `./boveda nodes` |
| Subir un fichero | `./boveda put foto.jpg fotos/gato.jpg` |
| Descargarlo | `./boveda get fotos/gato.jpg copia.jpg` |
| Verificar bytes/checksum contra el original | `./boveda verify foto.jpg fotos/gato.jpg` |
| Consultar una clave | `./boveda head fotos/gato.jpg` |
| Listar un bucket/prefijo | `./boveda ls fotos/` |
| Borrar una clave (escribe una lápida) | `./boveda delete fotos/gato.jpg` |
| Guardar 10 objetos de muestra | `./boveda fill 10` |
| Verificar colocación/convergencia | `./boveda check` |
| Forzar reparación | `./boveda repair` |
| Añadir nodos | `./boveda add --count 2 --wait` |
| Matar un nodo | `./boveda kill node2` |
| Esperar detección | `./boveda wait node2 DOWN` |
| Volver a arrancarlo | `./boveda start node2` |
| Esperar recuperación de réplicas | `./boveda wait converged` |
| Ejecutar una demostración guiada | `./boveda run escenarios/demo-completa.txt` |

El cliente puede coordinar por cualquier nodo. Por ejemplo, `./boveda --via node4 put
foto.jpg fotos/gato.jpg` obliga a la consola a iniciar la petición en `node4`; el nodo
coordinador puede enviar trabajo a otros nodos.

### Ejercicio de cinco minutos

```bash
./boveda status
./boveda put README.md demo/readme.md
./boveda get demo/readme.md /tmp/readme-recuperado.md
./boveda verify README.md demo/readme.md
./boveda kill node2
./boveda wait node2 DOWN
./boveda get demo/readme.md /tmp/readme-durante-fallo.md
./boveda put README.md demo/readme-durante-fallo.md
./boveda start node2
./boveda wait converged
./boveda check
```

En Windows cambia las rutas `/tmp/...` por rutas de Windows, por ejemplo
`$env:TEMP\readme-recuperado.md`. Para el escenario formal de dos fallos, sigue los comandos
y las evidencias del [informe](INFORME_ARQUITECTURA.md) y los guiones de `escenarios/`.

## 5. Guion oral sugerido (8–10 minutos)

### Minutos 0–1: problema y servicio

“Construimos un almacén distribuido de objetos. El cliente identifica cada objeto por
bucket y clave; el sistema guarda bytes y metadatos y debe seguir atendiendo operaciones
cuando fallan nodos.” Explica PUT, GET, DELETE y LIST.

### Minutos 1–3: arquitectura

“Todos los nodos ejecutan el mismo programa. Cualquiera recibe una petición. HRW propone
réplicas; el coordinador busca quórums; cada nodo almacena datos y metadatos localmente.
No hay gateway, líder ni base central.” Señala `coordinator.py`, `placement.py`,
`membership.py`, `repair.py`, `blob_store.py` y `meta_store.py`.

### Minutos 3–5: escritura y lectura

En PUT, el nodo coordina, consulta metadatos, calcula bloques y SHA-256, escribe a destinos
con fsync y solo publica el registro si consigue W confirmaciones. En GET, consulta R
réplicas, selecciona la versión con sello HLC mayor, verifica bloques antes de devolverlos
y puede reparar réplicas atrasadas. Aclara que un ACK 2xx representa confirmaciones según
la configuración activa.

### Minutos 5–7: fallo

Muestra una operación antes del fallo, detén un nodo, revisa `status`, realiza GET/PUT y
explica que un destino sustituto puede recibir la escritura. Cuando el nodo regresa, observa
`wait converged` y `check`. Si presentas el caso de dos fallos, cita la configuración y la
evidencia real del informe; indica que los kills registrados fueron consecutivos si aún no
existe una prueba concurrente.

### Minutos 7–9: trade-offs y límites

Explica que la membresía y salud pueden diferir temporalmente entre nodos; la reparación
converge con gossip y anti-entropía. Las escrituras concurrentes se resuelven por LWW/HLC,
por lo que una versión puede sustituir a otra. `N`, `W` y `R` determinan tolerancia y
disponibilidad; tolerar un par concreto de fallos no significa tolerar cualquier pérdida
de discos o partición.

### Minuto 9–10: cierre

Resume qué se probó realmente, dónde está cada evidencia y qué limitaciones quedan. No
presentes un recorrido de diseño como un resultado experimental. Responde con los límites
que figuran en [`INFORME_ARQUITECTURA.md`](INFORME_ARQUITECTURA.md).

## 6. Preguntas que pueden hacer

**¿Por qué no hay un coordinador central?** Cada nodo puede iniciar y coordinar operaciones;
la ubicación y las réplicas se calculan por objeto, y el estado se replica entre nodos.

**¿Por qué hay quórums?** Para pedir un nivel configurable de confirmación y lectura. En la
configuración por defecto, `N=3`, `W=2`, `R=2`, de modo que `R + W > N` en el caso sin
partición. Con fallos y vistas distintas, las garantías dependen de las reglas de réplica,
versiones y convergencia descritas en el diseño.

**¿Cómo evitan servir datos corruptos?** El bloque se valida con SHA-256 al escribir y al
leer; una réplica mala se descarta para intentar otra y reparar.

**¿Qué pasa si el PUT pierde su respuesta?** El cliente puede no saber si se confirmó; la
versión actual no ofrece una clave de idempotencia HTTP para reconocer un reintento. Es una
limitación que debe explicarse, no ocultarse.

**¿Ray participa en Bóveda?** No. Ray corresponde a la rama de referencia `ray-prototype`.
La versión nativa de `main` implementa sus propias decisiones distribuidas.

## 7. Ruta de estudio

1. Lee esta guía y practica los comandos de la sección 4.
2. Recorre `docs/fase2/GUIA_CLI.md` para aprender las opciones restantes.
3. Lee `docs/fase2/diseno.md` para entender garantías y decisiones.
4. Usa `docs/fase2/INFORME_ARQUITECTURA.md` para preparar la explicación formal y citar
   resultados.
5. Para la comparación de versiones, continúa con
   [`COMPARACION_RAY_BOVEDA.md`](COMPARACION_RAY_BOVEDA.md).
