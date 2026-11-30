# Estado de las tareas Ray

**Corte:** 30 de noviembre de 2026. El orden de integración acordado es completar los
cambios en `ray-prototype` y promover esa versión a `main` después.

## Resumen

- **Completadas e integradas en `ray-prototype`:** R2 (#31/#45), R3 (#35/#47), R4 (#33),
  R6/EX6 (#32/#46), R7 (#36) y la extensión Ray del mapa (#48).
- **R9 (#34):** [PR #62](https://github.com/Ronald1301/Distributed-object-storage/pull/62)
  añade `ai_use`, instrucciones de ejecución y actualizaciones a los documentos de trabajo.
  Está dirigido a `ray-prototype`; el issue se cierra cuando se fusione.
- **Pendiente en Ray:** #37, revisar los flujos de arquitectura contra el driver y regenerar
  las imágenes exportadas.
- **Pendiente de la versión nativa:** #38 continúa asignado a Agustín.

## Tareas Ray completadas

| Tarea | Evidencia integrada | Issue |
|---|---|---|
| R2 — `StorageNode` atómico y verificable | [PR #42](https://github.com/Ronald1301/Distributed-object-storage/pull/42) y extensión [PR #49](https://github.com/Ronald1301/Distributed-object-storage/pull/49) | [#31](https://github.com/Ronald1301/Distributed-object-storage/issues/31), [#45](https://github.com/Ronald1301/Distributed-object-storage/issues/45) cerrados |
| R3 — `MetadataService`, WAL y recuperación | [PR #43](https://github.com/Ronald1301/Distributed-object-storage/pull/43), [#51](https://github.com/Ronald1301/Distributed-object-storage/pull/51), [#52](https://github.com/Ronald1301/Distributed-object-storage/pull/52) | [#35](https://github.com/Ronald1301/Distributed-object-storage/issues/35), [#47](https://github.com/Ronald1301/Distributed-object-storage/issues/47) cerrados |
| R4 — experimentos de actores | [PR #57](https://github.com/Ronald1301/Distributed-object-storage/pull/57) | [#33](https://github.com/Ronald1301/Distributed-object-storage/issues/33) cerrado |
| R6/EX6 — operaciones, quórum e idempotencia | [PR #61](https://github.com/Ronald1301/Distributed-object-storage/pull/61) | [#32](https://github.com/Ronald1301/Distributed-object-storage/issues/32), [#46](https://github.com/Ronald1301/Distributed-object-storage/issues/46) cerrados |
| R7 — contrato del servicio | [PR #60](https://github.com/Ronald1301/Distributed-object-storage/pull/60) | [#36](https://github.com/Ronald1301/Distributed-object-storage/issues/36) cerrado |
| R8/EX8 — mapa de dependencias Ray | [PR #55](https://github.com/Ronald1301/Distributed-object-storage/pull/55) | [#48](https://github.com/Ronald1301/Distributed-object-storage/issues/48) cerrado |

## Pendiente en `ray-prototype`

| Issue / trabajo | Estado y próximo paso |
|---|---|
| [#34 — R9](https://github.com/Ronald1301/Distributed-object-storage/issues/34) | [PR #62](https://github.com/Ronald1301/Distributed-object-storage/pull/62), abierto contra `ray-prototype`. Incluye `ai_use`, la guía de ejecución y la actualización de `AGENTS.md`/`PLAN_CODEX.md`. |
| [#37 — R5, arquitectura Ray](https://github.com/Ronald1301/Distributed-object-storage/issues/37) | El diagrama está en [arquitectura.md](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/docs/fase1/arquitectura.md); cotejar los flujos con el driver y regenerar los SVG/PNG obsoletos. Responsable asignado: Agustín. |
| Limitaciones descritas en el contrato | El driver puede fallar al inspeccionar un actor caído aunque haya otros sanos; algunos errores de metadata se propagan como errores Ray; las llamadas no tienen timeout. Están descritas en [contrato.md](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/docs/fase1/contrato.md) y requieren una tarea de código separada. |
| Reutilizar la UI nativa con Ray | Trabajo posterior a R1–R9; crear un issue y un PR independientes antes de implementar el adaptador HTTP. |

## Integración final con `main`

La versión Ray se integra a `main` cuando las tareas previstas para `ray-prototype` estén
terminadas y revisadas. El [PR #54](https://github.com/Ronald1301/Distributed-object-storage/pull/54)
se había abierto para esa integración antes de acordar este orden; no debe usarse como
integración final prematura. Revisar su estado y reemplazarlo por el PR de integración final
cuando corresponda.

## Criterio de estado

Un issue se considera terminado cuando el cambio correspondiente se fusionó en su rama de
versión y cumple sus criterios. Las limitaciones conocidas del driver son seguimiento
técnico adicional y no reabren automáticamente los issues ya cerrados.
