# Comparación entre Ray y Bóveda nativa

Este documento ayuda a explicar las dos versiones del proyecto. `ray-prototype` es la
referencia de Fase 1; Bóveda en `main` es la versión nativa. Son arquitecturas y ramas
distintas. La comparación no implica que Ray forme parte del runtime nativo.

Documentos de respaldo: [arquitectura Ray](../fase1/arquitectura.md),
[mapa de responsabilidades](../fase1/mapa-dependencias.md),
[experimentos Ray](../fase1/experimentos.md), [diseño Bóveda](diseno.md) e
[informe nativo](INFORME_ARQUITECTURA.md).

## 1. Resumen para decir en voz alta

“En la primera versión, Ray proporciona actores, ejecución remota, referencias de tareas,
reinicio de actores y planificación. El código del proyecto todavía define la semántica de
almacenamiento: checksums, quórum, versiones, reintentos de aplicación y qué réplica cuenta.
En Bóveda retiramos Ray y hacemos explícitas esas responsabilidades en cada nodo: HTTP
propio, membresía por gossip, heartbeats, HRW, quórums, HLC y reparación. Ganamos control
sobre la arquitectura y evitamos depender de un actor o cabeza central, a cambio de
implementar y probar más mecanismos distribuidos nosotros.”

## 2. Tabla de comparación

| Tema | Prototipo Ray (`ray-prototype`) | Bóveda nativa (`main`) |
|---|---|---|
| Unidad de ejecución | Actores `StorageNode` y `MetadataService`, llamados desde un driver. | Procesos de nodo iguales; cada proceso atiende API pública e interna y ejecuta sus ciclos locales. |
| Comunicación | Llamadas remotas de Ray y `ObjectRef`; el driver usa `ray.wait`/`ray.get`. | HTTP entre nodos mediante la API interna y un coordinador dentro de cada nodo. |
| Almacenamiento de blobs | Actores `StorageNode` guardan blobs en disco con checksum y escritura atómica. | Cada nodo guarda bloques locales con verificación SHA-256 y escritura temporal, fsync y rename. |
| Metadatos | `MetadataService` actor serializa mutaciones; el prototipo persiste su estado según su diseño. | Réplicas locales SQLite; la aplicación intercambia y fusiona registros mediante quórums y anti-entropía. |
| Ubicación | El driver selecciona candidatos con HRW y considera la separación de nodos Ray configurada. | Cada coordinador calcula candidatos mediante HRW ponderado y el estado de membresía local. |
| Disponibilidad de control | El `MetadataService` y el GCS/nodo cabeza son puntos centrales señalados en el análisis Ray. | No existe líder o gateway único; los nodos mantienen sus vistas y reparan por separado. |
| Detección y recuperación | Parte del ciclo de vida de actores y del control de Ray, además de la lógica del driver. | Heartbeats, gossip, estados de salud, reparación, entrega y scrub implementados por la aplicación. |
| Ambigüedad/reintentos | El driver conserva `request_id` de aplicación en operaciones y experimenta fallos de actor; Ray por sí solo no vuelve idempotente el efecto. | La versión actual documenta que un PUT con respuesta perdida puede dejar al cliente sin saber si se confirmó; no hay `Idempotency-Key` HTTP implementada. |
| Evidencia y límites | Experimentos locales sobre una sola máquina; no prueban separación física. | Pruebas virtuales y escenarios Docker documentados; revisar cada evidencia y configuración antes de afirmar tolerancia. |

## 3. Qué significa “lo implementamos nosotros”

Ray no es el algoritmo de replicación del prototipo. Aporta un runtime distribuido: crear y
nombrar actores, ejecutar métodos en workers, transportar argumentos/resultados y gestionar
algunos reinicios y reintentos. El driver del proyecto decide qué actores representan
réplicas, cómo elegirlos, cuántos ACK cuentan y cómo publicar una versión.

En la versión nativa no se usa Ray. La aplicación tiene código propio para:

- ordenar nodos por objeto con HRW;
- leer y escribir con quórums;
- versionar con HLC y reconciliar por last-writer-wins;
- anunciar membresía con gossip y detectar salud con heartbeats;
- reparar copias mediante anti-entropía, re-replicación y entrega;
- validar bloques con SHA-256 y evitar que una copia corrupta llegue al cliente.

Esto exige asumir la corrección de esos algoritmos. “No hay middleware” no significa “no hay
dependencias”: la versión nativa sigue usando bibliotecas de red/API y SQLite local. La
diferencia es que estas piezas no toman por Bóveda sus decisiones de coordinación,
replicación o membresía.

## 4. Comparación de PUT

### En el prototipo Ray

1. El driver identifica el objeto y consulta el servicio de metadatos.
2. Calcula los destinos de almacenamiento y llama actores `StorageNode`.
3. Espera resultados de referencias de tareas; `ray.wait` indica qué referencias están
   listas, y el driver obtiene cada resultado para contar ACK exitosos.
4. El driver confirma metadatos si se cumple el quórum. La clave de petición de aplicación
   ayuda a repetir el commit sin publicar otra versión en los casos cubiertos por las
   pruebas.

### En Bóveda

1. Cualquier nodo recibe PUT y calcula object ID y destinos HRW.
2. Consulta metadatos, observa el sello previo y genera una versión posterior.
3. Divide el contenido en bloques y los envía a candidatos; cada destino valida SHA-256 y
   persiste el bloque de forma atómica.
4. Si no se obtiene `W` réplicas completas, devuelve error y no publica el registro nuevo.
5. Publica metadatos a los destinos y responde 2xx tras `W` confirmaciones.

La implementación y garantías completas están en las secciones 4 y 5 de `diseno.md`.

## 5. Cómo comparar sin engañarse

Una comparación justa debe mantener iguales la carga, tamaño de objetos, número de
réplicas, quórum, hardware y condiciones de fallo. Hay que guardar comandos, configuración,
salida cruda y versiones de software.

La evidencia Ray descrita en `docs/fase1/experimentos.md` se obtuvo en un clúster local de
una sola máquina. Sirve para observar comportamiento de actores, `ray.wait`, reintentos y
latencia de aplicación en esos ensayos; no prueba tolerancia a caída de máquinas físicas.
Los escenarios Docker de Bóveda prueban el despliegue y fallos de procesos/contenedores de
ese entorno; no los conviertas automáticamente en una medición comparable de rendimiento.

En la exposición, separa tres categorías:

1. **Diseño:** lo que el código intenta garantizar según sus reglas.
2. **Prueba automatizada:** lo que verifican los tests con un clúster virtual o mocks.
3. **Experimento ejecutado:** lo observado en una ejecución real y respaldado por un
   archivo de evidencia.

No atribuyas a Ray un algoritmo que implementó el driver, ni atribuyas al diseño nativo un
resultado que todavía no aparece en evidencia.

## 6. Preguntas para la defensa

**¿Entonces Ray implementó nuestro middleware?** Ray ofreció el runtime de actores y
comunicación remota. El equipo escribió la lógica del object store y el driver que usa esos
actores. El mapa de dependencias explica la frontera módulo por módulo.

**¿Qué problema se elimina al pasar a Bóveda?** Se elimina la dependencia de la topología
central del prototipo (MetadataService único y GCS/nodo cabeza) para la arquitectura de la
versión nativa. A cambio, la aplicación debe mantener membresía, réplicas y convergencia
sin un coordinador global.

**¿La versión nativa es automáticamente más rápida?** No se puede afirmar sin ejecutar una
carga equivalente y medirla. La arquitectura cambia; el rendimiento necesita evidencia
comparable.

**¿Los experimentos Ray prueban fallos físicos?** No: los experimentos registrados corren
localmente en una máquina y documentan ese límite.

**¿Qué significa que se comparan las versiones?** Que se comparan responsabilidades,
garantías y comportamiento medido con condiciones explícitas; no que sean la misma
implementación ni que todos sus números sean directamente comparables.

## 7. Material que revisar antes de exponer

- `docs/fase1/arquitectura.md`: componentes, flujos y puntos únicos de fallo del prototipo.
- `docs/fase1/mapa-dependencias.md`: frontera entre Ray y la lógica de la aplicación.
- `docs/fase1/experimentos.md`: procedimientos, resultados y límites observados.
- `docs/fase2/diseno.md`: algoritmos y garantías de Bóveda.
- `docs/fase2/INFORME_ARQUITECTURA.md`: arquitectura final y escenarios con fallos.
- `docs/fase2/GUIA_CLI.md`: operación completa desde la consola.
