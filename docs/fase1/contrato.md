# Contrato de comportamiento del servicio de objetos (P16)

Qué ve y qué puede esperar un cliente, **independientemente de cómo esté implementado**
el sistema. Es el contrato de la versión de la Fase 1 y la referencia para la versión
nativa final; los códigos HTTP de `native-v1` se dan como equivalencia. Cuando una cifra
es un parámetro, se indica su valor por defecto.

Contrastado el 29-nov-2026 con la versión final de la capa de operaciones de la Fase 1
(issues #32 y #46) y con sus experimentos (`experimentos.md`). Donde la implementación
todavía no cumple algo, se dice en el propio punto.

## 1. Modelo

- Un **objeto** es una secuencia de bytes con metadatos, identificada por su nombre
  `(bucket, clave)`. Si no se indica bucket, se usa `default`. Los buckets se crean
  implícitamente con el primer PUT.
- Cada objeto tiene un **identificador estable**, que no cambia al sobrescribirlo. Si se
  borra y se vuelve a crear con el mismo nombre, recibe un identificador nuevo.
- Cada PUT confirmado publica una **versión** nueva: un número que empieza en 1 y sube de
  uno en uno por objeto. Las versiones son inmutables, y solo la última es visible.
- El **ETag** de una versión es el SHA-256 de su contenido.
- Metadatos de un objeto: tamaño, tipo de contenido, ETag, versión, fecha de la última
  modificación y metadatos de usuario (pares clave-valor de texto).

### Nombres válidos

| Elemento | Regla |
|---|---|
| Bucket | 3–63 caracteres de `a-z`, `0-9`, `.` y `-`; empieza y termina con letra o dígito |
| Clave | 1–1024 bytes (UTF-8), sin caracteres de control; puede contener `/` (prefijos tipo carpeta) |
| Prefijo de LIST | Hasta 1024 bytes (UTF-8), sin caracteres de control; puede ser vacío |

## 2. Parámetros del contrato

| Parámetro | Valor por defecto | Significado |
|---|---|---|
| RF (factor de replicación) | 2 | Copias que se escriben de cada versión, siempre en nodos distintos |
| W (confirmaciones de escritura) | 2 | Copias persistidas y verificadas que hacen falta para confirmar un PUT |
| Copias en máquinas distintas | Obligatorio | Las RF copias deben quedar en máquinas distintas; si no hay suficientes, el PUT se rechaza. Solo las pruebas locales lo desactivan, y lo hacen de forma explícita |
| Intentos de escritura por PUT | 3 | Si un intento no llega a W, el siguiente prueba otros nodos con un blob nuevo |
| Ventana de idempotencia | 10 000 peticiones | Cuántos identificadores de petición de PUT recuerda el sistema (`native-v1` no tiene identificador de petición) |
| Página de LIST | 1000 | Objetos por respuesta si no se indica otro límite (no hay máximo) |
| Tamaño máximo de objeto | Sin límite en la Fase 1 | `native-v1` rechaza los objetos de más de 64 MB; la Fase 1 no tiene límite |

## 3. Operaciones

| Operación | Entrada | Resultado si va bien | Errores posibles |
|---|---|---|---|
| **PUT** | bucket, clave, bytes; opcionales: tipo de contenido (`application/octet-stream` por defecto), metadatos de usuario, `If-Match`, `If-None-Match`, identificador de petición | El objeto publicado (identificador, versión, ETag, tamaño, tipo, metadatos), si fue **creación** o **sobrescritura**, en qué nodos quedaron las copias y el identificador de petición usado | `ARGUMENTO_INVALIDO`, `PRECONDICION_FALLIDA`, `CONFLICTO`, `NO_DISPONIBLE` |
| **GET** | bucket, clave | Los bytes de la última versión (solo los bytes) | `ARGUMENTO_INVALIDO`, `NO_ENCONTRADO`, `NO_DISPONIBLE` |
| **DELETE** | bucket, clave | Éxito siempre: los metadatos del objeto borrado, o nada si no existía | `ARGUMENTO_INVALIDO`, `NO_DISPONIBLE` |
| **LIST** | bucket; opcionales: prefijo, `after` (clave a partir de la cual seguir), límite | Objetos activos ordenados por clave, cada uno con identificador, clave, tamaño, tipo, ETag, versión, fecha y nodos con copia válida | `ARGUMENTO_INVALIDO`, `NO_DISPONIBLE` |

- **Paginación de LIST:** para pedir la página siguiente se pasa como `after` la última
  clave recibida. No hay indicador de "hay más": si la respuesta trae tantos objetos como
  el límite, puede haber más.
- **Identificador de petición del PUT:** si el cliente no lo da, el sistema genera uno y
  lo devuelve. Ese identificador protege los reintentos internos de ese PUT, pero no los
  del cliente (ver §6).
- **Precondiciones del PUT** (control optimista de concurrencia):
  - `If-None-Match: *`: solo escribe si el objeto **no** existe.
  - `If-Match: <etag>`: solo escribe si la versión actual tiene ese ETag.
  - Se comprueban de forma atómica en el momento de publicar la versión: entre la
    comprobación y la publicación no puede colarse otro PUT.

Fuera del contrato de la Fase 1, pero presentes en `native-v1`: **HEAD** (solo
metadatos), **LIST de buckets**, **GET condicional** con `If-None-Match` (resultado
`NO_MODIFICADO`) y el **límite de tamaño** (error `DEMASIADO_GRANDE`).

## 4. Errores

| Código | Cuándo | ¿Reintentar? | En la Fase 1 | HTTP en `native-v1` |
|---|---|---|---|---|
| `ARGUMENTO_INVALIDO` | Bucket, clave, prefijo, límite o tipo de contenido inválidos; los datos no son bytes | No; corregir la petición | `ValueError`, `TypeError` | 400 |
| `NO_ENCONTRADO` | GET de un objeto que no existe o ya se borró | No | `ObjectNotFound` | 404 |
| `PRECONDICION_FALLIDA` | Falla `If-Match` o `If-None-Match` | Solo tras releer el objeto | `PreconditionFailed` | 412 |
| `CONFLICTO` | El objeto se borró mientras se escribía el PUT; o el identificador de petición ya se usó para otro objeto | Sí, el PUT completo (en el segundo caso, con un identificador nuevo) | `CommitConflict` | 409 |
| `NO_DISPONIBLE` | PUT: no hay RF nodos activos en máquinas distintas, o ningún intento llegó a W. GET: el objeto existe, pero ninguna copia válida es accesible. Cualquier operación: el servicio de metadatos no responde | Sí, más tarde | `InsufficientNodes`, `NodePlacementError`, `WriteQuorumError`, `DataUnavailable` | 503 |
| `NO_MODIFICADO` | Solo `native-v1`: GET condicional cuyo ETag coincide (no es un fallo) | — | No existe | 304 |
| `DEMASIADO_GRANDE` | Solo `native-v1`: objeto de más de 64 MB | No | No existe | 413 |

Un error **nunca** deja una versión a medias: si un PUT falla, el objeto sigue con la
versión que tenía antes.

**Diferencia conocida de la Fase 1:** cuando el servicio de metadatos no responde, la
mayoría de las operaciones no devuelve `NO_DISPONIBLE`, sino el error de la plataforma de
ejecución tal cual, sin traducir. La excepción es la publicación de la versión, que se
reintenta antes de rendirse. El cliente debe tratar ese error como `NO_DISPONIBLE`.

### Resultado desconocido

Si el cliente no recibe respuesta (se corta la conexión, vence un plazo o cae un componente
a mitad de la operación), **no sabe** si la operación se aplicó. No es un código de error,
es una situación que el cliente tiene que tratar:

- **PUT**: reintentar con el **mismo identificador de petición**. Si la primera vez llegó a
  publicarse, el reintento devuelve esa misma versión y no crea otra.
- **DELETE**: reintentar sin más; es idempotente.
- **GET y LIST**: reintentar sin más; no cambian nada.

La implementación de la Fase 1 ya hace esto por dentro dentro de un mismo PUT:

- Si se pierde la respuesta de un nodo de almacenamiento, el intento se da por fallido y el
  siguiente escribe un blob nuevo.
- Si se pierde la respuesta del servicio de metadatos al publicar, vuelve a publicar con el
  mismo identificador de petición.

En ambos casos queda una sola versión visible (experimentos `ambiguous` y
`metadata-ambiguous`).

## 5. Garantías

### Durabilidad (W = 2)

Un PUT solo se confirma **después** de que:

1. los bytes están persistidos en **2 nodos distintos**, en **máquinas distintas**, cada
   uno habiendo verificado el SHA-256 recibido antes de confirmar; y
2. la versión nueva está registrada de forma duradera en los metadatos.

Consecuencia: un objeto confirmado no se pierde mientras sobreviva al menos una de sus 2
máquinas y el almacenamiento de los metadatos. Tampoco se pierde si el servicio de
metadatos se reinicia: lo confirmado se reconstruye desde su registro en disco.

En las pruebas locales, con la exigencia de máquinas distintas desactivada, las 2 copias
comparten máquina y esta garantía se reduce a la pérdida de un proceso, no de una máquina.

### Atomicidad del PUT

O se ve la versión nueva completa, o la anterior. Nunca un objeto a medias ni una mezcla
de dos versiones. Lo escrito por un PUT que no llegó a confirmarse es invisible, y se borra
en cuanto se comprueba que nada lo referencia (experimento `partial`: sin objeto visible
y sin blobs en los nodos).

### Lectura tras escritura

Después de que un PUT se confirma, cualquier GET o LIST posterior, de cualquier cliente, ve
esa versión o una más reciente. Nunca devuelve una versión anterior ya sustituida.

### Integridad

El cliente **nunca** recibe bytes cuyo SHA-256 no coincide con el ETag de la versión. Si
una copia está corrupta o falta, se marca como tal y se sirve otra copia válida. Si no
queda ninguna accesible, el resultado es `NO_DISPONIBLE`, nunca datos incorrectos
(experimento `corrupt-fallback`).

### Versiones y concurrencia

- Cada PUT confirmado incrementa la versión en 1. La versión y el ETag identifican sin
  ambigüedad lo que se leyó.
- Varios PUT concurrentes al mismo nombre se ordenan por el momento en que se publican:
  **gana el último en publicarse**. Cada uno publica su versión completa y la siguiente la
  sustituye. Para evitar pisar a otro cliente se usa `If-Match`. El orden entre clientes no
  es determinista (experimento `concurrent`).
- Un GET que coincide con una sobrescritura devuelve la versión anterior completa o la
  nueva completa. Si la versión cambia mientras se lee, la lectura se repite una vez con la
  versión nueva.

### Borrado

- DELETE es **idempotente**: borrar algo que no existe también es un éxito.
- En cuanto se confirma, GET da `NO_ENCONTRADO` y LIST deja de mostrarlo, para todos los
  clientes.
- Las copias se intentan borrar en el momento. Si un nodo no responde, su borrado queda en
  una cola duradera y se reintenta cuando se vuelve a procesar esa cola.

### LIST

Refleja solo versiones **confirmadas**: no muestra PUT en curso ni objetos borrados. Está
ordenado por clave y se pagina con `after` y el límite.

### Disponibilidad ante la caída de un nodo de almacenamiento

Con RF = 2, la caída de **un** nodo no impide leer ningún objeto: queda la otra copia
(experimento `read-failover`). Un PUT puede completarse con un nodo caído si quedan al
menos RF nodos sanos: el intento que falla se repite en otros nodos (experimento
`node-down`).

**Diferencia conocida de la Fase 1:** con la exigencia de máquinas distintas activada (el
valor por defecto), el PUT comprueba en qué máquina está cada nodo registrado y falla con
`NO_DISPONIBLE` si alguno no responde, aunque queden suficientes nodos sanos. La escritura
con un nodo caído solo se ha observado con esa exigencia desactivada.

## 6. Lo que NO se garantiza

- **Exactly-once.** Una operación sin respuesta puede haberse aplicado o no (ver
  "Resultado desconocido").
- **Idempotencia del PUT sin identificador de petición.** Si el cliente no lo da, el que
  genera el sistema solo protege los reintentos internos. Reintentar desde el cliente un PUT
  confirmado sin identificador crea **otra versión** con el mismo contenido (versión + 1).
- **Idempotencia ilimitada.** El sistema solo recuerda las últimas 10 000 peticiones de PUT;
  un reintento posterior crea una versión nueva.
- **Disponibilidad del servicio de metadatos.** Hay un único servicio de metadatos. Mientras
  no responde (por ejemplo, durante un reinicio), las operaciones fallan. Si se pierde su
  almacenamiento, se pierden los metadatos, aunque las copias de los datos sigan en los
  nodos. Es un punto único de fallo **declarado** de esta versión.
- **Escrituras con menos de RF nodos.** Si no hay al menos RF = 2 nodos activos, en máquinas
  distintas, los PUT fallan con `NO_DISPONIBLE`.
- **Lectura si caen los dos nodos de un objeto.** Ese objeto da `NO_DISPONIBLE` hasta que
  vuelva uno de ellos. No se pierde lo confirmado, salvo que la pérdida de ambos sea
  permanente.
- **Plazo de respuesta.** No hay tiempo máximo. Un PUT espera a W copias, así que un nodo
  lento lo retrasa (experimento `latency`: 3,8 s con un nodo que tardaba 1,5 s). Un GET
  prueba las copias de una en una. Según el código, un nodo colgado sin caerse puede
  bloquear la operación indefinidamente; esto no se ha probado.
- **Reparación.** La Fase 1 no repone copias: una copia marcada como corrupta o ausente
  sigue así, y el objeto queda con menos de RF copias válidas. Si se pierde la otra, se
  pierde el objeto.
- **Liberación inmediata de espacio.**
  - Tras un DELETE o una sobrescritura, las copias que no se pudieron borrar ocupan disco
    hasta que se vuelve a procesar la cola de borrados.
  - Los blobs de un PUT fallido que no se pudieron borrar los recuerda solo el proceso
    cliente que los escribió; si ese proceso termina, quedan en disco.
- **Acceso a versiones anteriores.** Solo se puede leer la última versión.
- **Metadatos en GET.** GET solo devuelve los bytes; los metadatos se ven en el resultado
  del PUT y en LIST.
- **Transacciones entre objetos.** No hay orden ni atomicidad entre operaciones sobre
  claves distintas.
- **LIST como foto fija.** Cada página es consistente, pero si hay cambios entre una página
  y la siguiente, un objeto puede aparecer o desaparecer de las páginas posteriores.
- **Una regla concreta de orden alfabético.** LIST ordena por clave, pero el contrato no
  fija cómo se comparan mayúsculas, acentos o la `ñ`; dos versiones del sistema pueden
  ordenarlas distinto.
- **Autenticación y cifrado.** Fuera del alcance.

## 7. Evidencia de la Fase 1

Experimentos de `experimentos.md`, ejecutados en una sola máquina local (no demuestran
tolerancia a la caída de una máquina):

| Garantía | Experimento | Resultado |
|---|---|---|
| Ciclo PUT, GET, LIST, DELETE | `lifecycle` | Dos copias confirmadas; GET con el SHA-256 correcto; LIST pasa de 1 objeto a 0 tras DELETE |
| Atomicidad del PUT | `partial` | Error de quórum; ningún objeto visible ni blobs en los nodos |
| Resultado desconocido en un nodo | `ambiguous` | Mismo identificador de petición en los dos intentos, blobs distintos; una sola versión visible |
| Resultado desconocido en los metadatos | `metadata-ambiguous` | Dos publicaciones con el mismo identificador; una sola versión tras el reinicio |
| Integridad | `corrupt-fallback` | GET devuelve los bytes originales; la copia mala queda marcada como corrupta |
| Lectura con un nodo caído | `read-failover` | GET sirve desde la otra copia |
| PUT con un nodo caído | `node-down` | Llega a W en el segundo intento con los otros dos nodos (exigencia de máquinas distintas desactivada) |
| Concurrencia | `concurrent` | Dos versiones completas, una visible; orden no determinista |
| Nodo lento | `latency` | El PUT espera a la copia lenta |
| Máquinas distintas | `placement` | Con todos los nodos en la misma máquina, el PUT se rechaza |

Las salidas están en `evidencia/r6/`, que llega con el PR #59 (el 29-nov-2026 todavía no
estaba integrado en la rama de la versión de la Fase 1).

## 8. Resumen para el cliente

| Situación | Qué hacer |
|---|---|
| PUT confirmado | Los datos están en 2 nodos y se leerán tal cual desde cualquier cliente |
| PUT sin respuesta | Reintentar con el mismo identificador de petición |
| `NO_DISPONIBLE` (o error de la plataforma sin traducir) | Reintentar más tarde; nada se ha publicado a medias |
| `PRECONDICION_FALLIDA` | Releer el objeto y decidir si volver a escribir |
| `CONFLICTO` en PUT | El objeto se borró mientras tanto: repetir el PUT si se quiere recrear |
| DELETE sin respuesta | Reintentar; es idempotente |
| LIST con tantos objetos como el límite | Pedir la página siguiente con `after` igual a la última clave |
