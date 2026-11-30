# Estado de las tareas Ray

**Corte:** 30 de noviembre de 2026. Se contrastó con los issues, PR y ramas remotos.

## Resumen

- **Completadas e integradas:** R2 (#31/#45), R3 (#35/#47), R4 (#33), R6/EX6 (#32/#46), R7 (#36) y la extensión Ray del mapa (#48).
- **R9 (#34):** [PR #62](https://github.com/Ronald1301/Distributed-object-storage/pull/62) añade `ai_use`, el paso a paso de README y actualiza el plan y las reglas para agentes. El issue se cierra al fusionar este PR.
- **Pendientes de documentación Ray:** #37, diagrama actualizado al driver y regeneración de imágenes exportadas.
- **Pendiente fuera de Ray:** #38 continúa asignado a Agustín para el mapa de dependencias de la versión nativa.

## Tareas Ray completadas

| Tarea | Evidencia integrada | Issue |
|---|---|---|
| R2 — `StorageNode` atómico y verificable | [PR #42](https://github.com/Ronald1301/Distributed-object-storage/pull/42) y extensión [PR #49](https://github.com/Ronald1301/Distributed-object-storage/pull/49) | [#31](https://github.com/Ronald1301/Distributed-object-storage/issues/31), [#45](https://github.com/Ronald1301/Distributed-object-storage/issues/45) cerrados |
| R3 — `MetadataService`, WAL y recuperación | [PR #43](https://github.com/Ronald1301/Distributed-object-storage/pull/43), [#51](https://github.com/Ronald1301/Distributed-object-storage/pull/51), [#52](https://github.com/Ronald1301/Distributed-object-storage/pull/52) | [#35](https://github.com/Ronald1301/Distributed-object-storage/issues/35), [#47](https://github.com/Ronald1301/Distributed-object-storage/issues/47) cerrados |
| R4 — experimentos de actores | [PR #57](https://github.com/Ronald1301/Distributed-object-storage/pull/57) | [#33](https://github.com/Ronald1301/Distributed-object-storage/issues/33) cerrado |
| R6/EX6 — operaciones, quórum e idempotencia | [PR #61](https://github.com/Ronald1301/Distributed-object-storage/pull/61), integrado en `ray-prototype` | [#32](https://github.com/Ronald1301/Distributed-object-storage/issues/32), [#46](https://github.com/Ronald1301/Distributed-object-storage/issues/46) cerrados |
| R7 — contrato del servicio | [PR #60](https://github.com/Ronald1301/Distributed-object-storage/pull/60) | [#36](https://github.com/Ronald1301/Distributed-object-storage/issues/36) cerrado |
| R8/EX8 — mapa de dependencias Ray | [PR #55](https://github.com/Ronald1301/Distributed-object-storage/pull/55) | [#48](https://github.com/Ronald1301/Distributed-object-storage/issues/48) cerrado |

## Pendiente en `ray-prototype`

| Issue / trabajo | Estado y próximo paso |
|---|---|
| [#34 — R9](https://github.com/Ronald1301/Distributed-object-storage/issues/34) | [PR #62](https://github.com/Ronald1301/Distributed-object-storage/pull/62), abierto contra `main`. Incluye el bloque `ai_use`, guía de las dos versiones y actualización de `AGENTS.md`/`PLAN_CODEX.md`. |
| [#37 — R5, arquitectura Ray](https://github.com/Ronald1301/Distributed-object-storage/issues/37) | El diagrama de componentes está en [arquitectura.md](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/docs/fase1/arquitectura.md), pero hay que cotejar los flujos con el driver integrado y regenerar las imágenes SVG/PNG que se documentan como obsoletas. Responsable asignado: Agustín. |
| [#54 — integración de Ray a `main`](https://github.com/Ronald1301/Distributed-object-storage/pull/54) | PR abierto; Agustín figura como revisor requerido. |
| Limitaciones descritas en el contrato | El driver puede fallar al inspeccionar un actor caído aunque haya otros sanos; algunos errores de metadata se propagan como errores Ray; las llamadas no tienen timeout. Están documentadas en [contrato.md](https://github.com/Ronald1301/Distributed-object-storage/blob/ray-prototype/docs/fase1/contrato.md), pero requieren una tarea de código aparte. |
| Reutilizar la UI nativa con Ray | Trabajo posterior al plan R1–R9; crear un issue y un PR independientes antes de implementar el adaptador HTTP. |

## PR documentales compartidos observados al corte

- [PR #50](https://github.com/Ronald1301/Distributed-object-storage/pull/50): `docs/1-restaura-orientacion` → `main`; incluye actualizaciones de `AGENTS.md`, `PIPELINE.md` y acuerdos. Espera revisión de Agustín.
- [PR #54](https://github.com/Ronald1301/Distributed-object-storage/pull/54): `ray-prototype` → `main`; espera revisión de Agustín.

## Criterio de estado

Un issue se considera terminado cuando el cambio correspondiente se fusionó en su rama de versión y cumple los criterios del issue. La implementación de R6/EX6 ya está integrada; los fallos conocidos arriba son seguimiento técnico adicional, no vuelven a abrir #32/#46.
