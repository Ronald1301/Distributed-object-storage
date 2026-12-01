# Estado de la versión Ray

**Corte:** 1 de diciembre de 2026.

## Entrega e integración

La versión Ray y sus documentos base están completos en `ray-prototype`. La integración de
esa rama en `main` también se completó; el branch principal contiene el prototipo, R9 y los
diagramas actualizados. `native-v1` permanece como línea base nativa. `native-v2` todavía no
se ha creado.

## Qué contiene el prototipo

| Área | Estado |
|---|---|
| `StorageNode` | Blobs persistentes, escritura atómica, SHA-256 y reinicio/descubrimiento por nombre. |
| `MetadataService` | Actor serializado con WAL, snapshots y recuperación desde disco. |
| Driver | PUT/GET/DELETE/LIST, HRW, RF=2/W=2, validación de checksums, fallback e idempotencia limitada por `request_id`. |
| Experimentos | Caída de actores, latencia, concurrencia, quórum, resultados ambiguos y casos adicionales P16, con JSON/HTML guardados. |
| Arquitectura y contrato | Diagramas de componentes y secuencia PUT/GET, puntos únicos de fallo, contrato y mapa de dependencias Ray/aplicación. |
| Declaración y guía | Bloque `ai_use` e instrucciones para ejecutar las versiones nativa y Ray. El formato de `ai_use` es provisional porque no se encontró una plantilla exacta del curso. |

## Límites demostrados o declarados

- La evidencia Ray disponible se ejecutó en una sola máquina con un nodo Ray. No demuestra
  tolerancia a la caída de una máquina ni réplica en dominios físicos separados.
- Los experimentos de “partición” y “pérdida de mensaje” inyectan errores en llamadas de
  actor; no son una partición ni pérdida de paquetes de red.
- El driver no tiene reparación periódica ni reequilibrado completo. El fallback GET no
  repara la réplica fallida.
- En modo de ubicación estricta, un StorageNode registrado que no responda al chequeo de
  `ray_node_id` puede hacer fallar el PUT aunque queden otros nodos sanos.
- Algunas llamadas de metadatos pueden propagar errores Ray y no hay un timeout general.
- `MetadataService`, el nodo head/GCS y el host local son puntos únicos de fallo declarados.

Estos límites están detallados con evidencia y preguntas pendientes en `contrato.md`,
`arquitectura.md`, `mapa-dependencias.md`, `cobertura_orientacion_p16.md` y los informes de
`experimentos.md`/`experimentos_brechas_p16.md`.

## UI nativa y backend Ray

La UI de `main` existe, pero sigue conectada al servicio nativo FastAPI/PostgreSQL. El
prototipo Ray ofrece `RayObjectDriver` como biblioteca Python y no implementa las rutas que
consulta la página (`/cluster/map`, `/cluster/feed`, `/cluster/config` y las rutas HTTP de
objetos). Que `ray-prototype` se haya integrado a `main` no cambia el backend que arranca
Docker.

Para reutilizar esa UI hace falta un trabajo separado: crear un adaptador HTTP sobre el
driver, preservar las formas de respuesta que consume la página, construir el mapa desde el
MetadataService, definir el origen del feed y la configuración pública, iniciar/conectar un
clúster Ray compartido y persistir los directorios de los actores. Hay que evitar que cada
worker FastAPI cree un clúster local propio. La implementación debe probarse por HTTP y no
debe mostrar como “salud” o “réplica” datos que Ray no proporciona.

Hasta que exista ese adaptador, para la demo de Ray se usan el driver Python y los informes
HTML de los experimentos; `/ui` demuestra `native-v1`.
