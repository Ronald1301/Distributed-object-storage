# Estado de las tareas Ray

**Corte:** 1 de diciembre de 2026. R1–R9 y sus extensiones se integraron primero en
`ray-prototype`; la entrega se promovió después a `main` por PR #54.

## Tareas completadas

| Tarea | Qué quedó |
|---|---|
| Nodos de almacenamiento (`StorageNode`) | Escritura atómica y verificable, reinicio por Ray y descubrimiento por nombre |
| Servicio de metadatos (`MetadataService`) | WAL, snapshot, recuperación tras reinicio y actor `detached` |
| Experimentos de actores | Caída durante PUT y GET, nodo lento, concurrencia, `ray.wait` y reintentos, con evidencia en `evidencia/r4/` |
| Operaciones del driver | PUT/GET/DELETE/LIST con quórum, idempotencia por `request_id` y réplicas en máquinas distintas, con evidencia en `evidencia/r6/` |
| Contrato del servicio | [contrato.md](contrato.md) |
| Arquitectura | [arquitectura.md](arquitectura.md): componentes, puntos únicos de fallo, flujos PUT/GET cotejados con el driver y las cuatro imágenes exportadas |
| Mapa de dependencias | [mapa-dependencias.md](mapa-dependencias.md), contrastado con la documentación de Ray y con la evidencia de los experimentos |
| Documentación de uso | Declaración de uso de IA (`ai_use`), guía de ejecución y documentos de trabajo |

## Pendiente

| Trabajo | Estado y próximo paso |
|---|---|
| Limitaciones descritas en el contrato | El driver puede fallar al inspeccionar un actor caído aunque haya otros sanos; algunos errores de metadata se propagan como errores Ray; las llamadas no tienen timeout. Están descritas en [contrato.md](contrato.md) y requieren una tarea de código separada. |
| Reutilizar la UI nativa con Ray | Issue #65; adaptador opcional `gateway.app.ray_main:app` en `feat/65-ray-ui-adapter`, con PR dirigido a `main`. Usa clúster y actores nombrados ya existentes. |

## Integración final con `main`

La entrega Ray ya está integrada en `main` por PR #54. La UI nativa sigue siendo el backend
predeterminado; el adaptador opcional del issue #65 conserva la misma página y deja visibles
los límites de salud, reparación y telemetría del prototipo.

## Criterio de estado

Una tarea se considera terminada cuando el cambio correspondiente se fusionó en su rama de
versión y cumple sus criterios. Las limitaciones conocidas del driver son seguimiento
técnico adicional y no reabren automáticamente las tareas ya cerradas.
