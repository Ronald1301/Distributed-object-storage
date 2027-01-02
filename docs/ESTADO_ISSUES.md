# Estado de issues del repositorio

**Consulta:** 1 de enero de 2027. Fuente: issues abiertos de
[`Ronald1301/Distributed-object-storage`](https://github.com/Ronald1301/Distributed-object-storage/issues).
Este archivo resume el alcance; el estado vivo está en GitHub. La consulta devuelve 22
issues abiertos. El PR #70 se lista aparte porque es un pull request, no un issue.

## Entrega de hoy: diseño final P16

La entrega del 1 de enero es el diseño de la versión distribuida final. El profesor pidió
publicar un issue en el repositorio del curso con tema, integrantes/grupos y enlace público
de la solución. El informe actual en Markdown cubre servicio y garantías, arquitectura,
componentes, flujos PUT/GET y fallos. El tag público existente es
[`entrega-fase2-2027-01-01`](https://github.com/Ronald1301/Distributed-object-storage/tree/entrega-fase2-2027-01-01).

El issue **#22 del repositorio del curso** ya está abierto y documenta la entrega de Fase 1
(Ray); se debe actualizar agregando la entrega final, no crear otro issue. El issue
**#22 de este repositorio** se llama “Memoria final del proyecto (PDF)”. El formato del
profesor no exige explícitamente un PDF; confirmar si esa exigencia interna sigue vigente
antes de afirmar que hace falta exportarlo. El borrador para copiar está en
[`ENTREGA_FASE2_BORRADOR.md`](ENTREGA_FASE2_BORRADOR.md).

## Issues abiertos y decisión recomendada

| Issue | Estado/alcance frente a Bóveda | Qué hacer |
|---|---|---|
| [#3 CI, lint, tests y build](https://github.com/Ronald1301/Distributed-object-storage/issues/3) | Abierto. La descripción usa rutas antiguas `gateway/` y `storage-node/`; no se encontró workflow de CI en `.github/workflows/`. | Reescribir para `node/`, `scripts/` y `tests/`; sigue pendiente como mejora de repo. |
| [#4 e2e en CI](https://github.com/Ronald1301/Distributed-object-storage/issues/4) | Abierto. El e2e manual se ha ejecutado, pero la tarea de CI no está cubierta; la descripción usa variables y Compose antiguos. | Reescribir para Bóveda. No declarar CI completa por los resultados manuales del PR #70. |
| [#5 tests de blob_store](https://github.com/Ronald1301/Distributed-object-storage/issues/5) | Abierto. El issue apunta a `storage-node/`; Bóveda tiene `node/app/blob_store.py` y pruebas en `node/tests/test_building_blocks.py`. | Contrastar cada criterio antiguo con esas pruebas; cerrar con evidencia o reabrir como brecha concreta. |
| [#7 test de estrés concurrente](https://github.com/Ronald1301/Distributed-object-storage/issues/7) | Abierto. No hay `tests/stress_test.py` en el árbol actual. | Pendiente para la campaña de rendimiento; adaptar a Bóveda. |
| [#8 instalación desde cero](https://github.com/Ronald1301/Distributed-object-storage/issues/8) | Abierto. La guía existe, pero no acredita instalación por cada integrante/OS. | Hacer checklist de cada persona; cerrar solo cuando se ejecute. |
| [#9 capacidad de nodos/peso automático](https://github.com/Ronald1301/Distributed-object-storage/issues/9) | Abierto. Bóveda permite pesos manuales; no se encontró medición de disco libre/peso automático. | Mantener como mejora opcional y reescribir sin prometer automatismo no implementado. |
| [#10 recuperar metadatos desde sidecars](https://github.com/Ronald1301/Distributed-object-storage/issues/10) | Abierto. Describe el diseño anterior; Bóveda replica metadatos SQLite y no documenta reconstrucción global desde sidecars. | Cerrar como obsoleto o reformular como procedimiento de recuperación acorde a Bóveda. |
| [#11 inyección de fallos/UI](https://github.com/Ronald1301/Distributed-object-storage/issues/11) | Abierto. La UI actual puede aislar nodos, demorar/perder mensajes y corromper bloques; el issue habla de endpoints del gateway anterior. | Verificar criterios y actualizar rutas; podría estar parcialmente cubierto. |
| [#12 accesibilidad/proyector](https://github.com/Ronald1301/Distributed-object-storage/issues/12) | Abierto. La UI tiene tema y letra grande; no se halló evidencia de prueba en ambos tamaños/modos y daltonismo. | Mantener como validación manual; guardar resultados antes de cerrar. |
| [#13 benchmarks](https://github.com/Ronald1301/Distributed-object-storage/issues/13) | Abierto. No hay campaña comparable de rendimiento completa. | Fase posterior: carga y latencias con evidencia reproducible. |
| [#14 streaming por bloques](https://github.com/Ronald1301/Distributed-object-storage/issues/14) | Abierto, pero el código actual trocea y transmite bloques; `node/tests/test_cluster_basic.py` tiene un test de objeto grande. | Revisar criterios exactos y cerrar si quedan cubiertos por pruebas/evidencia. |
| [#15 alta disponibilidad PostgreSQL](https://github.com/Ronald1301/Distributed-object-storage/issues/15) | Abierto y obsoleto: Bóveda no usa PostgreSQL. | Cerrar como no aplicable a la arquitectura final. |
| [#16 gateways redundantes/nginx](https://github.com/Ronald1301/Distributed-object-storage/issues/16) | Abierto y obsoleto: Bóveda no tiene gateway central. | Cerrar como no aplicable a la arquitectura final. |
| [#17 versionado estilo S3](https://github.com/Ronald1301/Distributed-object-storage/issues/17) | Abierto y no alineado con las reglas actuales del curso. | No implementar ni afirmar compatibilidad; cerrar o reformular como versiones HLC de Bóveda. |
| [#18 API key en gateway](https://github.com/Ronald1301/Distributed-object-storage/issues/18) | Abierto; la descripción depende del gateway anterior y la versión actual no declara autenticación. | Fuera de la entrega de diseño; si se conserva, reescribir para API nativa y revisar con el profesor. |
| [#19 métricas/Prometheus](https://github.com/Ronald1301/Distributed-object-storage/issues/19) | Abierto; no es requisito de la entrega indicada por el profesor. | Mejora posterior, sin introducir dependencias hasta revisar restricciones del curso. |
| [#20 detalle/búsqueda UI](https://github.com/Ronald1301/Distributed-object-storage/issues/20) | Abierto. La UI ya tiene paneles de nodos, tabla de objetos y filtro, pero falta contrastar cada criterio. | Revisar implementación y cerrar solo lo que esté demostrado; documentar cualquier brecha. |
| [#21 diagramas de secuencia](https://github.com/Ronald1301/Distributed-object-storage/issues/21) | Abierto. El informe explica flujos; no se encontró una serie de diagramas de secuencia para Bóveda. | No bloquea el formato de issue del profesor; considerar para defensa/memoria. |
| [#22 memoria PDF](https://github.com/Ronald1301/Distributed-object-storage/issues/22) | Abierto. Existe `docs/fase2/INFORME_ARQUITECTURA.md`; PDF no está verificado como requisito del curso. | Confirmar formato; el issue de entrega puede enlazar el Markdown público ahora. |
| [#23 presentación](https://github.com/Ronald1301/Distributed-object-storage/issues/23) | Abierto. Preparación de exposición/reparto del equipo. | Fase de defensa, después de publicar el diseño. |
| [#24 ensayo y vídeo](https://github.com/Ronald1301/Distributed-object-storage/issues/24) | Abierto. Demo de respaldo y checklist. | Fase de defensa; no es parte del formato mínimo del issue de hoy. |
| [#25 revisión cruzada](https://github.com/Ronald1301/Distributed-object-storage/issues/25) | Abierto. Ambos integrantes deben poder explicar módulos del otro. | Completar para la defensa; registrar revisión del equipo. |

## PR abierto relacionado

El [PR #70](https://github.com/Ronald1301/Distributed-object-storage/pull/70) está abierto
desde `test/cli-shell-portability` hacia `main`. Contiene la corrección de tests de CLI que
usan comandos portables y evidencia de pruebas. Esa rama todavía no está integrada; no
atribuyas su contenido al tag de entrega hasta que se fusione.

## Resumen por fase

- **Hoy:** actualizar el issue #22 del curso sobre P16, agregando Bóveda junto a la entrega
  previa Ray; incluir integrantes/grupos y enlaces públicos. Los nombres y grupos ya están
  copiados del issue existente y deben confirmarse antes de editarlo.
- **Después:** limpiar/reformular issues viejos (#3–#21), preparar presentación, demo,
  vídeo y revisión cruzada (#23–#25); ejecutar benchmarks (#13) si se hace la campaña de
  Fase 3.
- **No aplicables a Bóveda:** #15 y #16; #17 no debe implementarse como compatibilidad
  externa. Confirmar #22 antes de asumir que el informe necesita PDF.

Este resumen no cierra ni edita issues. Ronald debe hacer esos cambios en GitHub después de
revisar cada criterio y la evidencia correspondiente.
