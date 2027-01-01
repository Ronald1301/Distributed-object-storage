# Plan de Fase 2 — Bóveda

> **Documento histórico de planificación.** Bóveda se integró en `main` mediante el PR #68.
> Conserva decisiones y estados de trabajo previos a la integración; consulta el README y el
> informe en `docs/fase2/` para el estado técnico actual.

**Corte del estado de GitHub:** 30 de diciembre de 2026

**Objetivo:** revisar, validar y preparar Bóveda como versión nativa final, conservando las versiones anteriores como referencias comparativas.

## Ramas que se conservan

| Rama | Función | Estado / acción |
|---|---|---|
| `main` | Rama estable y destino del enlace público ya entregado | Protegida; PR #67 fusionado el 29-dic. El enlace enviado para la Fase 1 apunta a `main` y debe conservarse. |
| `native-v1` | Línea base FastAPI/PostgreSQL | Protegida; mantener congelada para comparación. |
| `ray-prototype` | Referencia de la Fase 1 | Protegida; mantenerla como referencia. |
| `native-v2` | Rama temporal anterior | Creada desde `main` y protegida el 29-dic. Se retirará después de integrar Bóveda en `main`; no se borrará antes. |
| `feat/native-v2-boveda` | Fuente de Bóveda | Actualizada al commit `bd7a01d` de Agustín. Su contenido ya está integrado localmente en `merge/boveda-to-main`, rama preparada para proponer el PR a `main`. |
| `merge/boveda-to-main` | Integración propuesta | Publicada en GitHub; combina `main`, el árbol completo de Bóveda y la evidencia B0. El PR aún no está abierto; `main` remoto no ha cambiado. |

Las ramas históricas enumeradas más adelante ya fueron borradas de GitHub. La rama temporal `docs/plan-fase2-boveda` quedó integrada por el PR #67 y no se elimina automáticamente.

## Paso 1 completado: criterios de aceptación propuestos

Para poder avanzar sin bloquear el trabajo, dejo estas decisiones de trabajo documentadas. Son revisables por Ronald y Agustín antes del PR de Bóveda.

1. **Versión objetivo:** Bóveda será la implementación de Fase 2. `native-v1` y `ray-prototype` quedan como referencias; no se reemplazan ni se borran.
2. **Integración (decisión del 30-dic):** llevar Bóveda directamente a `main` desde `merge/boveda-to-main`, mediante PR. Conservar el árbol de Bóveda al resolver conflictos. Retirar `native-v2` sólo después de que el PR llegue a `main`.
3. **Dos fallos:** la demostración de disponibilidad de lectura y escritura usará `REPLICATION_FACTOR=5`, `WRITE_QUORUM=3`, `READ_QUORUM=3` y siete nodos. Durante dos fallos simultáneos se deben poder hacer GET y PUT, verificar checksums y comprobar la recuperación/convergencia posterior. La matriz incluirá dos nodos detenidos y un nodo más un proceso, si son fallos distintos en el entorno de defensa.
4. **Prueba de dos fallos:** el test de clúster virtual existente es cobertura automatizada, pero no sustituye una ejecución e2e con procesos/nodos reales y evidencia guardada. `escenarios/sin-spof.txt` debe ampliarse o acompañarse con un guion de dos caídas simultáneas.
5. **Lenguaje:** mantener Python en esta iteración porque Bóveda ya está implementada en Python; documentar la justificación técnica y contrastarla con el criterio del curso antes de presentar el diseño como final. No iniciar una reescritura a Go sin decisión del equipo.
6. **Rama Ray protegida:** protección aplicada en GitHub el 15 de diciembre de 2026 con la cuenta propietaria `Ronald1301`: PR obligatorio, una aprobación, descartar aprobaciones obsoletas, aplicar reglas a administradores y bloquear force-push y borrado.

## B0 completado — ramas y enlace de entrega (29 de diciembre de 2026)

- El enlace público enviado para la Fase 1 apunta a la rama por defecto `main`. Se conserva ese enlace; no se cambia la rama por defecto como parte de B0.
- En B0 se creó `native-v2` como rama temporal desde `main`. La decisión posterior de Ronald del 30-dic cambia el destino: integrar Bóveda directamente en `main` mediante PR, conservando el enlace público de entrega.
- El PR #67 se fusionó como merge commit en `main` (`266533f`). No tenía aprobaciones registradas; se hizo el merge con autorización de Ronald y se restauró inmediatamente la aplicación de reglas a administradores.
- `native-v2` se creó y publicó desde ese commit. Tiene PR obligatorio, una aprobación de CODEOWNER, reglas aplicadas a administradores y force-push/borrado bloqueados.
- Agustín actualizó después `feat/native-v2-boveda` con `bd7a01d`: añadió administración de nodos como procesos locales, integró esa administración con la API y la UI, añadió ejemplos ejecutables a la interfaz, documentó el modo local y añadió tests para el ciclo de vida de esos procesos. El commit anterior (`d58ea0f`) es el reemplazo amplio por Bóveda.
- El `native-v2` remoto todavía contiene los artefactos históricos de Ray. El árbol integrado de Bóveda elimina esos archivos del código final. La rama `merge/boveda-to-main` contiene la integración local; hasta que el PR sea revisado y fusionado, `main` y `native-v2` remotos no cambian.

## Plan de ejecución y dependencias

| Orden | Trabajo | Depende de | Criterio de salida |
|---:|---|---|---|
| 1 | Crear `native-v2` desde `main` y confirmar base del PR | Paso 1 | **Completado el 29-dic**; `native-v2` apunta al merge del PR #67. |
| 2 | Instalar `node/requirements.txt`; ejecutar unittest, lint aplicable y e2e; corregir fallos | 1 | Comandos y resultados reproducibles; los errores de dependencias se resuelven instalando el entorno documentado. |
| 3 | Ejecutar campaña de dos fallos con N=5/W=3/R=3 en siete nodos; guardar resultados y checksums | 2 | Lecturas/escrituras durante los fallos y convergencia posterior comprobadas en clúster real. |
| 4 | Añadir guion repetible para fallos simultáneos y aclarar el escenario de caída secuencial existente | 3 | Una persona puede repetir la demo desde cero con comandos exactos. |
| 5 | Escribir informe técnico específico de Bóveda: garantías, responsabilidades antes cubiertas por Ray, ficha de componentes, flujo extremo a extremo y recuperación ante dos fallos | 2–4 | El informe describe Bóveda; no presenta `docs/INFORME_TECNICO.md` de `native-v1` como informe actual. |
| 6 | Actualizar README, guía de demo, `AGENTS.md` y estado de ramas | 1–5 | Los documentos indican que Bóveda se propone directamente a `main` y conservan el enlace público. |
| 7 | Auditar y reescribir/cerrar los issues abiertos que ya no correspondan | 2–6 | Cada issue tiene alcance vigente para Bóveda o una razón registrada para cerrarlo. |
| 8 | Abrir PR desde `merge/boveda-to-main` hacia `main`, pedir revisión cruzada y esperar aprobación | 1–7 | PR con plantilla completa, limitaciones de pruebas declaradas y una aprobación del otro integrante. |
| 9 | Ensayar defensa, vídeo de respaldo y revisión cruzada de módulos | 3–8 | Ambos integrantes pueden explicar decisiones, límites, fallos y resultados medidos. |

## Validación y evidencia de B0 — 29 de diciembre de 2026

La evidencia cruda de B0 está en [`docs/evidencia/b0/`](evidencia/b0/): respuestas de GitHub para el PR y la protección, salida de unittest, salida completa de Ruff y códigos de salida.

- Los tests de ubicación y reconciliación disponibles en el `main` usado como base de `native-v2` se ejecutaron con `python -m unittest tests.test_placement tests.test_reconciler` desde `gateway/`; la salida está en `unittest-gateway.stderr.txt` y `unittest-gateway.exit-code.txt`.
- Ruff se ejecutó sobre `gateway storage-node scripts tests`; el resultado completo está en `ruff-main.stdout.txt` y su código de salida en `ruff-main.exit-code.txt`. Esta base reporta hallazgos preexistentes y B0 no modifica código para corregirlos.
- La carpeta `node/` visible localmente no está versionada en `native-v2`; no se ejecutó allí la suite de Bóveda. La campaña de Bóveda en Linux y su e2e quedan **NO EJECUTADO** hasta que se prepare la rama con el código correspondiente y un entorno Linux/Docker disponible.
- El resumen de una ejecución anterior en Windows, del 17-dic, no tiene salida cruda archivada. Por esa razón se retira como evidencia de aceptación y se debe repetir en Linux; sus cifras y diagnósticos anteriores no se usan como resultados verificados en este plan.
- `native-v2`, creada desde `main`, aún contiene artefactos versionados de la etapa Ray: `ray_proto/`, `requirements-ray-ui.txt`, `gateway/app/ray_main.py` y referencias en `gateway/app/ray_backend.py`. No se instaló ni ejecutó ese software en B0. Hay que retirar/desacoplar esos restos durante B1–B6 antes de considerar nativa la rama.

## Estado de la rama de Agustín — 30 de diciembre de 2026

- `git fetch --all` encontró `bd7a01d` y la referencia local `feat/native-v2-boveda` se adelantó de forma fast-forward a ese commit. Las ramas remotas activas quedan descargadas; las ramas locales que ya no tienen rama remota se conservaron.
- La rama contiene el sistema Bóveda bajo `node/` y elimina `gateway/`, `storage-node/`, `ray_proto/` y `requirements-ray-ui.txt`. No añadió dependencias a `node/requirements.txt` en el último commit.
- No había PR abierto para Bóveda. La rama publicada `merge/boveda-to-main` parte de `main`, conserva el árbol de `feat/native-v2-boveda` y añade la evidencia B0. El PR preparado debe apuntar a `main` y requiere revisión antes del merge.
- En Windows, la suite completa del commit `bd7a01d` ejecutó 95 tests y terminó con 3 fallos. La salida cruda está en `agustin-unittest.stderr.txt` y `agustin-unittest.exit-code.txt`:
  - Dos fallos de CLI (`test_echo_sleep_and_shell`, `test_optional_and_expected_failures`) dependen de `true`/`false` como comandos del shell Unix; en esta ejecución de Windows `!true` falló. Queda decidir si se corrige portabilidad o se documenta tras ejecutar en Linux.
  - `test_ten_nodes_many_objects_two_crashes_and_recovery` falló en la convergencia después de reiniciar las dos víctimas. El informe de `n1` marcó los demás nodos como `DOWN` y dejó 31 objetos subreplicados. La causa raíz no está aislada; este escenario no se da por aprobado.
- La salida también contiene avisos de `PermissionError` durante limpieza final de algunos temporales de Windows. No aparecen como errores de unittest en el resumen, pero deben revisarse en una ejecución Linux antes de clasificar el resultado como limpio.
- `ruff check node` encontró 3 `UP017` en `node/app/blob_store.py`, `node/app/coordinator.py` y `node/app/live.py`. No se cambiaron tests ni código para ocultar esos resultados.
- E2E en Docker Desktop (Windows), tras corregir la coordinación de acciones `stop`/`kill`/`restart`: build de la imagen y arranque de 4 nodos correctos; 7 tests en 58.387 s, `OK`. Salida cruda y limpieza en `docker-e2e-fix-2026-12-30.txt`.
- Causa del fallo anterior: cuando la CLI elegía como coordinador al mismo nodo que iba a matar, el primer POST lo detenía antes de devolver la respuesta y la CLI lo repetía desde otro nodo; Docker contestaba 409 porque el contenedor ya estaba parado. `scripts/boveda.py` ahora selecciona otro nodo HEALTHY como coordinador para esas acciones; con `--via` explícito hacia el nodo objetivo, devuelve un error descriptivo antes de enviar la acción.
- Suite unitaria en la imagen del proyecto (Linux/Python 3.13, workspace montado desde Windows): la primera ejecución completa del 30-dic ejecutó 95 tests en 1933.124 s y terminó con 20 fallos y 4 errores. Esa salida se conserva en `unittest-docker-2026-12-30.txt` como registro histórico; el diagnóstico y la corrección se detallan en la sección de validación final del 31-dic.
- `uvx --from ruff ruff check node scripts tests`: **All checks passed!**; se corrigieron los tres `UP017` preexistentes usando `datetime.UTC`. La ejecución y salida están en `ruff-boveda-final-2026-12-30.txt`.
- El clúster y sus volúmenes de prueba se apagaron y eliminaron. En el corte del 30-dic el e2e estaba aprobado y la suite unitaria seguía pendiente; la sección del 31-dic registra su resolución.
- GitHub no muestra PRs abiertos. Los issues abiertos siguen pendientes de auditoría; su listado y la salida de consulta están en `github-open-issues.json`.

## Correcciones y validación final — 31 de diciembre de 2026

- `node/app/local_admin.py`: se quitó la dependencia del ejecutable externo `ps` en Linux. El estado del proceso local se obtiene desde `/proc/<pid>/cmdline` y `/proc/<pid>/stat`, validando que el PID corresponda a `app.main:app` y al puerto registrado. No se añadió una dependencia de sistema. El grupo `tests.test_local_admin` pasó en Docker; su salida está en `unittest-local-admin-2026-12-30.txt`.
- `node/tests/harness.py`: el clúster virtual usaba `heartbeat_interval_s=0.1`, y `Rpc.ping()` limita cada ping a `max(0.5, heartbeat_interval_s * 2)`. El timeout efectivo de heartbeat era 0.5 s. En la salida inicial del test se ven tareas del event loop demorándose aproximadamente 0.7 s, por lo que nodos vivos se marcaban `DOWN` y luego fallaban quórum, lectura y convergencia. Se fijó un intervalo de 3 s en el harness, que da hasta 5 s según el timeout del peer, y un timeout general de 5 s.
- `node/tests/test_cluster_failures.py`: la clase que congela nodos usa `peer_timeout_s=2.0` para conservar su requisito de respuesta menor a 10 s, ya que las operaciones de blob multiplican por cuatro ese timeout. Así se evita que el margen de los tests de topologías grandes alargue la simulación de un nodo congelado.
- La suite final confirma los escenarios dirigidos de pérdida de quórum, nodo congelado, nodo lento y reequilibrio: todos están incluidos en los 95 tests aprobados y su salida completa queda en `unittest-docker-final-2026-12-31.txt`.
- Suite completa final: `docker run` en Docker Desktop Linux, Python 3.13, `python -m unittest discover -s tests -t .`: **95 tests en 1565.663 s, OK**. Salida íntegra en `unittest-docker-final-2026-12-31.txt`.
- Ruff final: `uvx --from ruff ruff check node scripts tests`: **All checks passed!** Salida en `ruff-boveda-final-2026-12-31.txt`.
- `git diff --check` también pasó en la revisión del cambio. La prueba e2e anterior permanece aprobada: 7 tests en 58.387 s, evidencia `docker-e2e-fix-2026-12-30.txt`.

## Issues abiertos en GitHub

Estos 22 issues aparecen abiertos al corte de este plan. Su estado abierto no demuestra por sí solo que falte código: hay que contrastarlos con Bóveda y actualizar el alcance.

| Issue | Título | Acción propuesta para Bóveda |
|---:|---|---|
| #3 | CI con GitHub Actions: lint, tests unitarios y build de imágenes | Adaptar rutas y comandos a `node/`, CLI y Compose de Bóveda. |
| #4 | Tests e2e en la CI con docker compose | Adaptar al clúster Bóveda y a la nueva prueba de dos fallos. |
| #5 | Tests unitarios del Storage Node (`blob_store`) | Revisar cobertura existente en `node/tests/`; cerrar o ampliar según resultados. |
| #7 | Versionar el test de estrés concurrente | Reescribir para el API y nodos de Bóveda si sigue siendo necesario. |
| #8 | Instalación desde cero en el equipo de cada uno | Verificar la guía contra Windows/Linux y dependencias reales. |
| #9 | Capacidad real de los nodos y peso automático | Comparar con soporte actual de pesos; aclarar si el cálculo de capacidad sigue pendiente. |
| #10 | Recuperar los metadatos desde los sidecars | Revisar pertinencia: Bóveda replica SQLite/metadatos con mecanismos propios. |
| #11 | Inyección de fallos desde la interfaz | Adaptar al panel de Bóveda o cerrar si la cobertura actual satisface el objetivo. |
| #12 | Interfaz apta para proyector y daltónicos | Verificar la UI nueva en resoluciones, temas y `?big=1`. |
| #13 | Benchmarks y experimentos para la memoria | Replantear benchmarks comparativos `native-v1`/Ray/Bóveda. |
| #14 | Objetos grandes en streaming por bloques con SHA-256 por bloque | Comprobar contra el troceado y los límites ya implementados. |
| #15 | Alta disponibilidad de PostgreSQL | Cerrar: Bóveda no utiliza PostgreSQL; dejar claro que era de la versión anterior. |
| #16 | Varios gateways sin estado detrás de nginx | Cerrar o archivar: Bóveda elimina el gateway único y la arquitectura del issue ya no aplica. |
| #17 | Versionado de objetos | Aclarar alcance: Bóveda usa LWW/HLC y no conserva necesariamente historial de versiones. |
| #18 | Autenticación por API key en el gateway | Replantear para nodos iguales o cerrar; ya no existe ese gateway. |
| #19 | Métricas y gráficas en la UI | Decidir alcance y adaptar endpoints/componentes a Bóveda. |
| #20 | Vista de detalle por nodo y buscador de objetos en la UI | Comparar con la interfaz nueva; mantener o reescribir criterios. |
| #21 | Diagramas de secuencia de los flujos principales | Crear/actualizar diagramas para PUT, GET, reparación y fallos de Bóveda. |
| #22 | Memoria final del proyecto (PDF) | Mantener como entregable; debe comparar las versiones. |
| #23 | Presentación de la defensa y reparto de la exposición | Mantener; preparar explicación dividida por componentes y decisiones. |
| #24 | Ensayo de la demo, vídeo de respaldo y checklist | Mantener; incluir la campaña con dos fallos simultáneos. |
| #25 | Revisión cruzada: cada uno explica los módulos del otro | Mantener como revisión final de Agustín y Ronald. |

## Ramas remotas históricas borradas

Se borraron de GitHub el 15 de diciembre de 2026 después de confirmar sus PRs cerrados; #53 fue cerrado sin merge y reemplazado por #60. Las ramas locales que aún existan en clones de integrantes no se borran con esta acción.

- `docs/1-restaura-orientacion` (#50)
- `docs/34-r9-ai-use` (#62)
- `docs/34-ray-status-ui` (#64)
- `docs/36-contrato` (#53, reemplazado)
- `docs/36-contrato-driver` (#60)
- `docs/37-38-arquitectura-mapa` (#63)
- `docs/37-diagrama-arquitectura` (#56)
- `docs/48-mapa-dependencias-ray` (#55)
- `feat/32-ray-driver` (#58)
- `feat/33-ray-experiments` (#57)
- `feat/45-storage-actor-restart` (#49)
- `feat/46-ray-quorum` (#61; #59 se integró en `feat/32-ray-driver`)
- `feat/47-metadata-detached` (#52)
- `feat/65-ray-ui-adapter` (#66)
- `feature/p16-metadata-actor-wal-recovery` (#43 y #51)

Después de fusionar el PR #67, la lista de ramas acordadas cambió por la decisión de integrar Bóveda directamente en `main`. Una vez fusionado el PR de `merge/boveda-to-main`, retirar `native-v2`; conservar `main`, `native-v1`, `ray-prototype` y la rama fuente de Bóveda sólo mientras siga siendo necesaria para el equipo.

## Protección de `ray-prototype` — aplicada

GitHub confirmó estas reglas:

- exigir pull request antes de integrar cambios;
- exigir una aprobación;
- impedir force-push y borrado de la rama;
- mantener la rama como referencia de Fase 1 para las comparaciones con Bóveda.
- aplicar las reglas también a administradores; las aprobaciones obsoletas se descartan al actualizar el PR.

## Estado de PR y issues relacionados

- PR #67, que contiene este plan, está fusionado en `main`.
- PR #66 está fusionado en `main`; README y documentos de estado aún conservan frases que dicen que está pendiente.
- Los issues #30–#38 y #45–#48 están cerrados; issue #65 también está cerrado por el PR #66.
- Issues #3–#25 (excepto #6) siguen abiertos según GitHub y están enumerados arriba.
