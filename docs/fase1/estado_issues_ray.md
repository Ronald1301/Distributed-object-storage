# Estado de issues del proyecto

**Revisado:** 29 de noviembre de 2026. Estado contrastado con GitHub y las ramas disponibles.

## Resumen

- Cerrados: #1, #2, #6, #30, #31, #33, #35, #45, #47 y #48.
- [R6/#32](https://github.com/Ronald1301/Distributed-object-storage/issues/32) espera la revisión de Agustín en [PR #58](https://github.com/Ronald1301/Distributed-object-storage/pull/58).
- [EX6/#46](https://github.com/Ronald1301/Distributed-object-storage/issues/46) está implementada en [PR #59](https://github.com/Ronald1301/Distributed-object-storage/pull/59), apilada hacia `feat/32-ray-driver`; tras integrar #58 se cambia la base de #59 a `ray-prototype`.
- Los PR de R6/EX6 requieren aprobación y merge del otro integrante.

## Issues cerrados

| Issue | Trabajo integrado |
|---|---|
| [#1](https://github.com/Ronald1301/Distributed-object-storage/issues/1) | Flujo de ramas y PRs #26/#27 |
| [#2](https://github.com/Ronald1301/Distributed-object-storage/issues/2) | Limpieza de repositorio, PR #28 |
| [#6](https://github.com/Ronald1301/Distributed-object-storage/issues/6) | Tests del reconciliador, PR #29 |
| [#30](https://github.com/Ronald1301/Distributed-object-storage/issues/30) | Ramas y escenario base, PRs #40/#41 |
| [#31](https://github.com/Ronald1301/Distributed-object-storage/issues/31) | StorageNode, PR #42 |
| [#33](https://github.com/Ronald1301/Distributed-object-storage/issues/33) | Experimentos Ray de crash PUT/GET, nodo lento, concurrencia y evidencia, PR #57 |
| [#35](https://github.com/Ronald1301/Distributed-object-storage/issues/35) | MetadataService/WAL, PRs #43/#51 |
| [#45](https://github.com/Ronald1301/Distributed-object-storage/issues/45) | Reinicio de StorageNode, PR #49 |
| [#47](https://github.com/Ronald1301/Distributed-object-storage/issues/47) | MetadataService detached, PRs #51/#52 |
| [#48](https://github.com/Ronald1301/Distributed-object-storage/issues/48) | Mapa de dependencias Ray, PR #55 |

## Issues abiertos

| Issue | Estado | Próximo paso |
|---|---|---|
| [#32 — R6](https://github.com/Ronald1301/Distributed-object-storage/issues/32) | PR #58 abierto a `ray-prototype`, Agustín solicitado como revisor. | Esperar aprobación/merge. |
| [#34 — R9](https://github.com/Ronald1301/Distributed-object-storage/issues/34) | Sin PR que lo complete. | Preparar `ai_use`, guía de ejecución Ray y documentación solicitada. |
| [#36 — contrato de comportamiento](https://github.com/Ronald1301/Distributed-object-storage/issues/36) | PR #53 se cerró sin merge. | Retomar contrato desde el comportamiento actual. |
| [#37 — arquitectura Ray](https://github.com/Ronald1301/Distributed-object-storage/issues/37) | PR #56 aporta el diagrama; los flujos del driver se actualizaron en PR #59. | Revisar después de integrar #58 y retargetear #59. |
| [#38 — mapa del middleware nativo](https://github.com/Ronald1301/Distributed-object-storage/issues/38) | Pendiente, asignado a Agustín. | Completar el mapa nativo; no confundir con #48, ya cerrado. |
| [#46 — EX6](https://github.com/Ronald1301/Distributed-object-storage/issues/46) | PR #59 abierto contra `feat/32-ray-driver`, Agustín solicitado como revisor. | Fusionar #58 primero; cambiar base de #59 a `ray-prototype`; esperar revisión/merge. |

Los issues originales #3–#25 que no aparecen en las tablas anteriores siguen abiertos.
Consultar GitHub para sus responsables y criterios vigentes.

## Por qué R6 tiene base y extensión

El issue #32 pide el driver y las operaciones Ray, RF=2/W=2, HRW, idempotencia,
checksum/fallback, DELETE/LIST y pruebas. El issue #46 añade `ray.wait`/`ray.get`, ACK
reales, respuestas ambiguas y colocación de réplicas en nodos distintos. Por eso #58 cubre
el issue base y #59, apilado, cubre EX6. La integración debe conservar ese orden.

## Identificadores EX

Las extensiones son issues separados: EX2=#45, EX6=#46, EX3=#47 y EX8=#48. Los números de
issue son las referencias oficiales; las etiquetas EX sólo ayudan a relacionarlas con R2/R6/R3/R8.
