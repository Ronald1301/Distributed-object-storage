# Estado de issues del proyecto

**Revisado:** 29 de noviembre de 2026. Estado contrastado con GitHub y con las ramas
locales. Un issue sólo se considera integrado cuando el PR correspondiente se fusiona.

## Resumen

- Cerrados: #1, #2, #6, #30, #31, #33, #35, #45, #47 y #48.
- R6/#32 está implementada en PR #58, que espera revisión de Agustín.
- EX6/#46 está implementada en `feat/46-ray-quorum`, apilada sobre #58. Su PR debe
  esperar a que #58 se integre y después cambiar su base a `ray-prototype`.
- Ninguno de los PRs de R6/EX6 debe fusionarse por Ronald: corresponde la aprobación del
  otro integrante, como establece el flujo del equipo.

## Cerrados

| Issue | Trabajo integrado |
|---|---|
| [#1](https://github.com/Ronald1301/Distributed-object-storage/issues/1) | Ramas y flujo de PR, PRs [#26](https://github.com/Ronald1301/Distributed-object-storage/pull/26) y [#27](https://github.com/Ronald1301/Distributed-object-storage/pull/27) |
| [#2](https://github.com/Ronald1301/Distributed-object-storage/issues/2) | Limpieza del repo, PR [#28](https://github.com/Ronald1301/Distributed-object-storage/pull/28) |
| [#6](https://github.com/Ronald1301/Distributed-object-storage/issues/6) | Tests del reconciliador, PR [#29](https://github.com/Ronald1301/Distributed-object-storage/pull/29) |
| [#30](https://github.com/Ronald1301/Distributed-object-storage/issues/30) | Ramas y escenario base, PRs [#40](https://github.com/Ronald1301/Distributed-object-storage/pull/40) y [#41](https://github.com/Ronald1301/Distributed-object-storage/pull/41) |
| [#31](https://github.com/Ronald1301/Distributed-object-storage/issues/31) | StorageNode, PR [#42](https://github.com/Ronald1301/Distributed-object-storage/pull/42) |
| [#33](https://github.com/Ronald1301/Distributed-object-storage/issues/33) | Experimentos Ray R4, PR [#57](https://github.com/Ronald1301/Distributed-object-storage/pull/57); se verificó que caída PUT/GET, latencia, concurrencia y documentación/evidencia cumplen el criterio del issue |
| [#35](https://github.com/Ronald1301/Distributed-object-storage/issues/35) | MetadataService y WAL, PRs [#43](https://github.com/Ronald1301/Distributed-object-storage/pull/43) y [#51](https://github.com/Ronald1301/Distributed-object-storage/pull/51) |
| [#45](https://github.com/Ronald1301/Distributed-object-storage/issues/45) | Reinicio de StorageNode, PR [#49](https://github.com/Ronald1301/Distributed-object-storage/pull/49); cerrado en GitHub durante esta tarea |
| [#47](https://github.com/Ronald1301/Distributed-object-storage/issues/47) | MetadataService detached, PRs [#51](https://github.com/Ronald1301/Distributed-object-storage/pull/51) y [#52](https://github.com/Ronald1301/Distributed-object-storage/pull/52); cerrado durante esta tarea |
| [#48](https://github.com/Ronald1301/Distributed-object-storage/issues/48) | Mapa comparativo Ray, PR [#55](https://github.com/Ronald1301/Distributed-object-storage/pull/55); cerrado durante esta tarea |

## Abiertos y estado del trabajo

| Issue | Estado actual | Próximo paso |
|---|---|---|
| [#32 — R6, operaciones Ray](https://github.com/Ronald1301/Distributed-object-storage/issues/32) | Implementada en [`feat/32-ray-driver`](https://github.com/Ronald1301/Distributed-object-storage/pull/58); PR #58 abierto a `ray-prototype`, Agustín solicitado como revisor. | Esperar aprobación y merge de Agustín. |
| [#33 — R4, experimentos Ray](https://github.com/Ronald1301/Distributed-object-storage/issues/33) | Los cinco experimentos originales están en PR #57. Esta rama añade reportes HTML y escenarios del driver para CRUD, fallos, latencia, concurrencia, quórum y ubicación. | Incluir la ampliación en el PR apilado y cerrar después del merge si cubre el criterio del issue. |
| [#34 — R9, ai_use/README/plan](https://github.com/Ronald1301/Distributed-object-storage/issues/34) | Sin PR que lo complete. | Preparar guía y cambios requeridos por el issue. |
| [#36 — contrato de comportamiento](https://github.com/Ronald1301/Distributed-object-storage/issues/36) | PR #53 se cerró sin merge. | Retomar el contrato desde el comportamiento actual. |
| [#37 — arquitectura Ray](https://github.com/Ronald1301/Distributed-object-storage/issues/37) | Diagrama base en PR #56; esta rama actualiza los flujos PUT/GET y escenarios en `docs/fase1/arquitectura.md`. | Revisar los cambios tras integrar #58 y el PR apilado. |
| [#38 — mapa del middleware nativo](https://github.com/Ronald1301/Distributed-object-storage/issues/38) | Pendiente; no es la extensión Ray #48, ya cerrada. | Agustín continúa el mapa nativo. |
| [#46 — EX6, extensión de R6](https://github.com/Ronald1301/Distributed-object-storage/issues/46) | Implementada localmente en `feat/46-ray-quorum`: `ray.wait`/`ray.get`, ACK exitosos, retry con el mismo `request_id`, commit idempotente, placement estricto, tests y evidencia reproducible. | Crear PR apilado sobre #58 y esperar review/merge. La prueba local demuestra rechazo de actores co-ubicados; no demuestra separación física positiva. |

**Actualización de PR:** [#59](https://github.com/Ronald1301/Distributed-object-storage/pull/59) está abierto contra `feat/32-ray-driver`, con Agustín solicitado como revisor. Tras integrar #58, cambiar su base a `ray-prototype`.

Siguen abiertos también los issues originales #3, #4, #5, #7, #8 y #9–#25, salvo los
marcados arriba como cerrados. Ver sus responsables y requisitos directamente en GitHub.

## Por qué R6 tuvo un PR base y una extensión

El issue #32 especifica las operaciones del driver, RF=2/W=2, HRW, idempotencia,
checksum/fallback, DELETE/LIST y pruebas. La extensión #46 exige manejo explícito de
respuestas de actor ambiguas, `ray.wait` para reunir ACKs y colocación en nodos distintos.
Por eso #58 puede completar su alcance y aun así dejar trabajo para EX6. La rama actual
implementa ambos alcances de forma apilada; el orden de integración sigue siendo primero
#58 y luego el PR de #46.

## Identificadores EX

Las extensiones son issues separados: EX2=#45, EX6=#46, EX3=#47 y EX8=#48. Sus números
oficiales son los IDs de GitHub; las etiquetas EX sólo ayudan a relacionarlas con R2/R6/R3/R8.
