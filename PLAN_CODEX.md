# Plan para Codex: Distributed-object-storage

Actualizado el 1-dic-2026 (visión general en `PIPELINE.md`). La entrega Ray se completó en `ray-prototype` y se integró en `main` por PR #54 después de los PRs #62 y #63. `native-v1` se conserva como línea base; el diseño final nativo se entrega el 1 de enero. Cada cambio nuevo sigue usando una rama y un PR contra la versión correspondiente. Codex debe leer `AGENTS.md` antes de empezar. El estado de la versión Ray está en [`docs/fase1/estado_issues_ray.md`](docs/fase1/estado_issues_ray.md).

Leyenda: 🤖 lo hace Codex · 🧑 lo haces tú (Codex sólo prepara) · ⚠️ ojo con conflictos.

## Estado de las tareas anteriores

- Las tareas R1–R9 y sus extensiones están integradas en `ray-prototype`; la rama Ray se integró después en `main`.
- Los issues #34, #37 y #38 se cerraron el 1-dic tras verificar que PR #62/#63 y la integración en `main` cumplen sus criterios. El formato exacto de `ai_use` no se encontró en el repositorio público del curso; sustituir el bloque si el profesor comparte una plantilla.
- El backlog heredado de `native-v1`/`main` va por separado. No uses un número de issues abiertos guardado aquí como fuente de verdad: consulta GitHub antes de empezar cada tarea.
- Las tareas de interfaz, seguridad, métricas y memoria dependen del plan de Fase 2 y no se mezclan con la entrega Ray.

## Nuevo bloque: entrega Ray del 1 de diciembre

Reparto C: Ronald se queda con la logística (ramas, README, `ai_use`, AGENTS.md), los actores, las operaciones y los experimentos; Agustín con el `MetadataService`, el contrato, el diagrama y el mapa de dependencias. Lo de enviar el mensaje al profesor y publicar el issue de entrega en matcom/distributed-systems-2026 lo hace Ronald por su cuenta y no es una tarea del plan.

| # | Tarea | Quién | Puntos | Plazo |
|---|---|---|---|---|
| R1 | Ramas `native-v1` y `ray-prototype`, tag de línea base y escenario base | Ronald 🧑 | 1 | 25–26 nov | Hecha: PR #40, PR #41; rama protegida verificada |
| R2 | Actores `StorageNode` con persistencia atómica | Ronald 🤖 | 3 | 26–27 nov | Base #31 y extensión #45 implementadas por PR #42/#49; issues cerrados |
| R3 | Actor `MetadataService` con snapshot/WAL | Agustín 🤖 | 3 | 26–27 nov | Implementado por PR #43/#51; extensión #47 integrada por PR #52; issues cerrados |
| R4 | Experimentos de caída, lento y concurrencia | Ronald 🤖+🧑 | 3 | 28 nov | Evidencia integrada por PR #57; issue #33 cerrado |
| R5 | Diagrama de arquitectura | Agustín 🤖 | 2 | 27–28 nov | Flujos PUT/GET cotejados con el driver y cuatro imágenes regeneradas por PR #63; issue #37 cerrado |
| R6 | Operaciones put/get/delete/list con réplicas e idempotencia | Ronald 🤖 | 5 | 27–28 nov | R6/EX6 integradas en `ray-prototype` por PR #61; issues #32/#46 cerrados |
| R7 | Contrato de comportamiento/API | Agustín 🤖 | 2 | 26–27 nov | Contrato integrado por PR #60; issue #36 cerrado |
| R8 | Mapa de dependencias del middleware | Agustín 🤖 | 3 | 29 nov | Mapa Ray revisado con evidencia adicional por PR #63; issue #38 cerrado |
| R9 | `ai_use`, README y actualización de AGENTS.md/plan | Ronald 🤖 | 2 | 29–30 nov | PR #62 integrado en Ray y luego en `main` por PR #54; issue #34 cerrado; plantilla exacta no localizada |

La entrega Ray está integrada en `main`; no repetir R1–R9 ni sus extensiones. El issue #65 implementa el adaptador opcional de la UI en `feat/65-ray-ui-adapter`, mediante el PR #66 dirigido a `main`; queda pendiente la revisión del compañero. El siguiente trabajo es la Fase 2 nativa y los ensayos de entrega/defensa. La rama `native-v2` aún no existe. Las fechas generales se mantienen en `PIPELINE.md`.

### R1. Ramas, tag y escenario base (🧑, Ronald)
**Estado: completada.** `native-v1` y `ray-prototype` existen, el tag `baseline-postgres-2026-11` está publicado, `native-v1` está protegida, `escenarios/baseline.txt` está en `native-v1` (PR #40) y README documenta las ramas (PR #41). El issue [#30](https://github.com/Ronald1301/Distributed-object-storage/issues/30) está cerrado; no repetir los pasos ni volver a crear estos artefactos.

### R2. Actores StorageNode (🤖, Ronald)
**Base completada por PR #42** en `ray-prototype`: actor con put/get/delete, persistencia atómica por disco, verificación de checksum y tests unitarios. El issue base [#31](https://github.com/Ronald1301/Distributed-object-storage/issues/31) está cerrado; la extensión se mantiene aparte para no reabrir el alcance ya integrado.

**Extensión implementada y fusionada por el PR [#49](https://github.com/Ronald1301/Distributed-object-storage/pull/49).** Incluye `max_restarts` explícito, nombre con `lifetime="detached"`, namespace definido, descubrimiento y test real de reinicio con Ray 2.60.1. El issue #45 está cerrado; no repetir el cambio.

### R3. MetadataService (🤖, Agustín)
> Tarea R3. En `ray-prototype` crea `ray_proto/metadata_actor.py`: actor con el modelo de `gateway/app/db.py` y `metadata.py` sin SQL (objetos, versiones, réplicas, cola de borrados). El commit de versión se serializa dentro del actor. Persistencia con WAL + snapshot en disco y recuperación tras reinicio. El actor es `lifetime="detached"` con `max_restarts` explícito y recupera su estado (WAL + snapshot) en el constructor, porque el reinicio lo vuelve a ejecutar. Declara en el docstring que es un punto único de fallo y qué se pierde si cae. No uses PostgreSQL (el profesor lo permite en la versión Ray, pero por defecto queremos que Ray haga ese trabajo; Ronald decide si cambia). Anota en `docs/fase1/dependencias-notas.md` qué hizo Ray y qué hizo la aplicación.

### R4. Experimentos (🤖+🧑, Ronald)
> Tarea R4. En `ray-prototype` crea scripts en `ray_proto/experiments/` para: matar un actor durante PUT y GET, inyectar latencia en un nodo y PUT concurrentes sobre la misma clave. Genera `docs/fase1/experimentos.md` con hipótesis, resultado y evidencia de cada uno (vocabulario F0–F21 del curso). Incluye comprobar: (a) si `ray.wait` deja ejecutando las tareas no listas, (b) qué ve el cliente con un `RayActorError` cuando la tarea sí se ejecutó, (c) si los reintentos conservan el mismo id de tarea. No inventes resultados: sólo lo que se ejecutó.
**Tú:** ejecútalos y revisa que la evidencia sea real.
**Nota histórica:** R4 se ejecutó primero con actores disponibles; la cobertura end-to-end del driver se añadió después en R6/EX6. Los límites de los resultados están indicados en los informes.
**Nota sobre F0–F21:** esas etiquetas aparecen en el enunciado de R4/#33 que compartió Ronald. No se encontró en `Clases/` una leyenda que defina cada código; hasta recibirla, registrar el vocabulario de los temas sin asignar números.

### R5. Diagrama de arquitectura (🤖, Agustín) — COMPLETADA, PR #63
> Tarea R5. Dibuja en Mermaid (`docs/fase1/arquitectura.md`) los componentes de `ray-prototype` y los flujos PUT y GET, marcando puntos únicos de fallo y qué proporciona Ray. Basado en el código real. Exporta una imagen en `docs/fase1/`.

### R6. Operaciones con réplicas e idempotencia (🤖, Ronald)
> Tarea R6 / issue #32. En una rama basada en el último `ray-prototype`, crea `ray_proto/driver.py` con PUT, GET, DELETE y LIST usando RF=2/W=2 y HRW de `gateway/app/placement.py`. El PUT escribe en paralelo mediante los actores `StorageNode` y confirma la versión con `MetadataService` sólo después de alcanzar W escrituras. Usa el mismo `request_id` al reintentar la operación, un blob ID nuevo por intento y recolecta blobs sin referencia. GET verifica SHA-256 y prueba otra réplica si una falla. Añade pruebas e2e propias para el driver, incluidas repetición idempotente, fallback por checksum, eliminación/listado y fallo que no publique una versión parcial. Mantén separados `ray_proto/tests/e2e_test.py` y los tests nativos. Respeta las interfaces de R2/R3. Esta tarea es la base #32; ray.wait para quórum, resultado ambiguo tras RayActorError y ubicación en hosts distintos se trabajan sólo en EX6/#46. Abre un PR dirigido a `ray-prototype` que cierre #32.

### R7. Contrato de comportamiento (🤖, Agustín) — COMPLETADA, PR #60
> Tarea R7. Escribe `docs/fase1/contrato.md`: operaciones, errores, garantías (durabilidad W=2, lectura tras escritura, versiones, borrado) y lo que NO se garantiza (p. ej. exactly-once). No menciones Ray ni detalles internos. Basado en `docs/DISENO.md` y el comportamiento real.

### R8. Mapa de dependencias (🤖, Agustín) — COMPLETADA, PR #63
> Tarea R8. Crea `docs/fase1/mapa-dependencias.md`: tabla requisito | qué da Ray | supuesto | pregunta para la versión nativa. Filas mínimas: descubrimiento de actores, reintentos de tareas (no exactly-once), reinicio de actores (pierde estado), scheduling por recursos lógicos (no es aislamiento), movimiento de datos/ObjectRef no duradero, observabilidad. Cada fila cita evidencia de `docs/fase1/experimentos.md` o código. Si falta evidencia, márcalo `TODO`; no la inventes.

### R9. ai_use, README y documentos de agentes (🤖, Ronald) — COMPLETADA, PR #62
> Tarea R9. Declara el uso de IA en el bloque `ai_use`, actualiza el README para mostrar cómo ejecutar `native-v1` y `ray-prototype`, y conserva `AGENTS.md` y este plan alineados con el flujo vigente. No modifiques `docs/ORIENTACION.md`. La plantilla exacta del curso no está en el repositorio público consultado; deja una declaración transparente y reemplázala si el equipo recibe el formato oficial.

### Prompts para extensiones Ray (EX)

Las extensiones se separaron en issues propios después de redactar los prompts R1–R9. No ejecutar prompts marcados **completados**: sus cambios están fusionados en `ray-prototype` y en la integración de `main`. El estado técnico está en [`docs/fase1/estado_issues_ray.md`](docs/fase1/estado_issues_ray.md); el estado abierto/cerrado de cada issue se consulta en GitHub.

#### EX2. Reinicio y descubrimiento de StorageNode — issue #45 — COMPLETADA

PR [#49](https://github.com/Ronald1301/Distributed-object-storage/pull/49) fusionado. Prompt histórico:

> Lee `AGENTS.md` y el contrato actual de `ray_proto/storage_actor.py`. Extensión #45 de R2. Haz que la creación/recuperación del StorageNode use nombre estable, `lifetime="detached"`, namespace explícito y `max_restarts` explícito. El constructor debe recuperar desde disco los blobs confirmados. Añade una prueba de integración que mate el proceso del actor, espere a que Ray lo reinicie y compruebe que el blob sigue disponible. No cambies las operaciones de almacenamiento salvo que sea imprescindible. Ejecuta tests y Ruff, registra el entorno y abre un PR dirigido a `ray-prototype` que cierre #45.

#### EX6. Quórum, resultado ambiguo y hosts distintos — issue #46 — COMPLETADA, PR #61 FUSIONADO

La implementación y sus experimentos están integrados en `ray-prototype` por el PR #61. El issue #46 está cerrado. No repetirla; las limitaciones conocidas están documentadas en el contrato y en `docs/fase1/experimentos_brechas_p16.md`.

> Lee `AGENTS.md`, `docs/fase1/estado_issues_ray.md`, `ray_proto/driver.py`, los contratos de `StorageNode` y `MetadataService`, y el issue #46. Extensión EX6 de R6. En PUT usa `ray.wait(num_returns=W)` para obtener respuestas listas y luego `ray.get` en cada referencia lista; cuenta como ACK sólo las escrituras que realmente terminaron con éxito. Trata `RayActorError` como resultado ambiguo: la escritura pudo tener efecto aunque el cliente no recibiera respuesta. Todo reintento de la misma operación conserva el mismo `request_id`, y la confirmación de metadatos debe impedir publicar una versión parcial o duplicada. Asegura con una estrategia de afinidad o placement group que las réplicas se ejecuten en nodos físicos distintos; no supongas que `SPREAD` por sí solo lo garantiza. Añade tests que demuestren el caso de fallo a mitad de PUT y documenta qué se puede probar en el clúster disponible; no afirmes separación física si sólo se usó un clúster local de un nodo. Conserva las APIs existentes salvo acuerdo explícito con Agustín. Ejecuta los tests pertinentes y Ruff, actualiza la evidencia/documentación basada sólo en resultados observados y abre un PR dirigido a `ray-prototype` que cierre #46.

#### EX3. MetadataService detached y recuperación — issue #47 — COMPLETADA

PRs [#51](https://github.com/Ronald1301/Distributed-object-storage/pull/51) y [#52](https://github.com/Ronald1301/Distributed-object-storage/pull/52) fusionados. Prompt histórico:

> Lee `AGENTS.md` y `ray_proto/metadata_actor.py`. Extensión #47 de R3. Configura el MetadataService con nombre y namespace estables, `lifetime="detached"` y `max_restarts` explícito validado. Verifica que el constructor reconstruye el estado desde snapshot y WAL al reiniciar. Documenta el punto único de fallo y sus límites de durabilidad en el docstring y `docs/fase1/dependencias-notas.md`. Añade o conserva una prueba real de reinicio. No repitas el trabajo si los criterios ya están en la rama. Ejecuta tests y Ruff y abre un PR a `ray-prototype` que cierre #47.

#### EX8. Contraste del mapa de dependencias con Ray — issue #48 — COMPLETADA

PR [#55](https://github.com/Ronald1301/Distributed-object-storage/pull/55) fusionado. Prompt histórico:

> Lee `AGENTS.md`, `docs/fase1/mapa-dependencias.md`, `docs/fase1/experimentos.md` y el issue #48. Extensión EX8 de R8. Contrasta cada fila del mapa con documentación oficial de la misma versión de Ray y con evidencia propia o código. Incluye observabilidad. En cada fila enlaza las fuentes y marca `TODO` si falta una prueba; no conviertas documentación en resultado experimental. Revisa que no queden afirmaciones obsoletas y abre un PR dirigido a `ray-prototype` que cierre #48.

### Reutilizar la UI nativa con el motor Ray (issue #65, PR #66)

La UI de `main` (`gateway/app/static/ui.html`) sigue operando el backend nativo. El `lifespan` de `gateway/app/main.py` crea PostgreSQL, `ObjectService`, StorageClient y el reconciliador; integrar los archivos Ray en `main` no cambia esa selección. La página consulta `/cluster/map`, `/cluster/feed`, `/cluster/config` y rutas HTTP de objetos, mientras que `RayObjectDriver` expone métodos Python y no implementa esas rutas.

La implementación está en `feat/65-ray-ui-adapter`, dirigida a `main`. El PR requiere revisión de Agustín antes de integrarse. El adaptador debe cumplir estos criterios:

1. Conservar la página y las formas JSON/endpoints que ésta consume.
2. Delegar PUT/GET/DELETE/LIST en `RayObjectDriver` y traducir sus errores al contrato HTTP.
3. Construir `/cluster/map` y `/cluster/config` desde MetadataService sin inventar estado de salud o réplicas que el modelo Ray no registra.
4. Definir el feed de actividad como telemetría separada de los metadatos fuente de verdad.
5. Conectar a un clúster Ray y actores con almacenamiento persistente compartidos; no iniciar un clúster local distinto desde cada worker FastAPI.
6. Añadir pruebas HTTP de las acciones de la UI y documentar qué funciones no ofrece el backend Ray.

El adaptador usa `RayObjectDriver`, no el `ObjectService` nativo; Docker continúa con backend nativo. No declarar el adaptador disponible en `main` hasta que el PR y sus pruebas estén fusionados.

---

## Orden de las tareas heredadas (sobre `native-v1`, después del 1 dic salvo las marcadas)

| Orden | Tarea | Quién | Nota |
|---|---|---|---|
| ahora | #5 Tests de blob_store | 🤖 | Barata; ambos |
| ahora | #7 Test de estrés | 🤖 | Barata; ambos |
| ahora | #3 CI (lint + unit + build) | 🤖 | Necesita #5 |
| ahora | #4 E2E en la CI | 🤖 | Apoya en #3 |
| ahora | #21 Diagramas Mermaid | 🤖 | Reutiliza R5 |
| después | #8 Instalación desde cero | 🧑+🤖 | |
| después | #22 Memoria final | 🧑+🤖 | Tras decidir la versión final |
| después | #24 Ensayo de la demo | 🧑+🤖 | |
| después | #25 Revisión cruzada | 🧑 | |
| pausadas | #11, #12, #18, #19, #20 | | Profundizan en PostgreSQL/FastAPI/UI |

⚠️ Las tareas de UI (#11, #12, #19, #20, #18) tocan la misma carpeta: si se reactivan, una por una.

---

## Prompts para Codex

### 1. #1 Unificar ramas y flujo de trabajo (🧑 + 🤖)

**Lo haces tú en GitHub (Codex no puede):** poner `main` como rama por defecto, borrarla `master` y activar la protección de `main` (PR obligatorio con 1 aprobación).

**Prompt para Codex:**
> Lee `AGENTS.md`. Tarea #1. Fusiona `master` en `main` conservando el código y el enunciado. Mueve `Orientación oficial.md` a `docs/ORIENTACION.md` y enlázalo desde el README. Crea `.github/pull_request_template.md` con las secciones: qué cambia, cómo se probó, issue relacionado. No borres ramas ni cambies ajustes del repo. Abre un PR.

**Hecho cuando:** `main` contiene todo, el enunciado está en `docs/ORIENTACION.md` y la plantilla de PR existe.

### 2. #5 Tests unitarios de blob_store (🤖)

> Tarea #5. Crea `storage-node/tests/test_blob_store.py` con `unittest` y directorio temporal. Casos: (1) escritura correcta: existen el fichero y su sidecar y el checksum coincide; (2) checksum incorrecto lanza `ChecksumMismatch` y no queda ningún fichero; (3) `init()` borra restos de `tmp/`; (4) `blob_id` inválido (`../etc/passwd`) lanza `InvalidBlobId`; (5) `inventory()` ignora sidecars y devuelve tamaño y edad; (6) sobrescribir una copia corrupta con la buena (reparación). No cambies el código de `blob_store` salvo que un test revele un bug real; en ese caso explícalo en el PR.

**Hecho cuando:** `cd storage-node && python -m unittest discover -s tests -t .` pasa.

### 3. #7 Test de estrés concurrente (🤖)

> Tarea #7. Crea `tests/stress_test.py` usando sólo la librería estándar. Hilos escritores hacen PUT y lectores hacen GET sobre una misma clave. Comprueba que cada GET devuelve una versión previamente confirmada y que no hay respuestas 5xx. Parámetros por línea de comandos: duración, número de escritores y número de lectores. Documenta el uso en `docs/COMANDOS.md`.

**Hecho cuando:** corre contra el sistema levantado y termina con código de salida distinto de 0 si hay un fallo.

### 4. #3 CI: lint, tests unitarios y build (🤖)

> Tarea #3. Crea `.github/workflows/ci.yml` que se ejecute en cada push y PR con: lint con `ruff` sobre `gateway/`, `storage-node/`, `scripts/` y `tests/`; tests unitarios del gateway (`python -m unittest discover -s tests -t .` dentro de `gateway/`) y del storage node; y `docker compose build`. Añade el badge de estado al README. Si `ruff` falla en código existente, corrige lo mínimo o configura `ruff` en el repo con explicación en el PR.

**Hecho cuando:** el workflow sale en verde en el propio PR.

### 5. #4 E2E en la CI (🤖)

> Tarea #4. Añade un job al workflow de CI que levante el sistema con `REPAIR_DELAY_SECONDS=10 RECONCILE_INTERVAL_SECONDS=3 docker compose up -d --build --wait`, ejecute `python3 tests/e2e_test.py`, suba `docker compose logs` como artefacto si falla y siempre termine con `docker compose --profile scale down -v` (usa `if: always()`).

**Hecho cuando:** el job pasa y, forzando un fallo, aparece el artefacto de logs.

### 6. #8 Instalación desde cero (🧑 + 🤖)

**Tú y @agustin030902:** clonar el repo limpio y seguir el README en vuestros equipos (Windows con WSL, Linux, macOS), anotando todo lo que falle.

**Prompt para Codex (con vuestras notas pegadas):**
> Tarea #8. Estas son las incidencias al instalar desde cero: [pega tus notas]. Corrige el README y los scripts para resolverlas y deja el paso a paso claro: Docker, `up`, `status`, `watch`, e2e. No cambies comportamiento del sistema.

### 7. #11 Modo chaos (🤖)

> Tarea #11. En el storage node añade `POST /chaos` con modos `none`, `down` (responde 503), `slow` (latencia configurable) y `corrupt-reads` (devuelve bytes alterados). En el gateway añade `POST /cluster/nodes/{id}/chaos` que lo reenvíe. En `/ui` añade botones por estantería para activar y desactivar cada modo y muestra los eventos `chaos.*`. Añade tests unitarios y cubre al menos `corrupt-reads` con read-repair en el e2e. El modo por defecto es `none` y debe resetearse al reiniciar el nodo.

### 8. #12 UI para proyector y daltónicos (🤖)

> Tarea #12. En `/ui`: añade icono o texto a cada estado (HEALTHY/DOWN, réplica corrupta, hueco…) para no depender del color; añade modo de alto contraste o letra grande con `?big=1`; verifica la legibilidad a 1366×768 y 1920×1080 en claro y oscuro. Incluye capturas antes/después en el PR.

**Tú:** revisa con un simulador de daltonismo (el agente no puede hacerlo).

### 9. #21 Diagramas de secuencia (🤖)

> Tarea #21. Crea diagramas Mermaid de PUT, GET con réplica corrupta (read-repair), DELETE, re-replicación tras caída y alta de nodo. Basa cada paso en el código real de `gateway/` y `storage-node/`, no en suposiciones. Inclúyelos en `docs/DISENO.md` y exporta cada uno como imagen en `docs/img/` para la memoria.

### 10. #19 Métricas y gráficas (🤖, P2)

> Tarea #19. Añade `/metrics` en formato Prometheus al gateway: peticiones por operación, latencias, reparaciones y corrupciones. En la UI, gráficas pequeñas: latencia PUT/GET, réplicas por nodo y objetos degradados. Opcional: perfil de compose con Prometheus y Grafana.

### 11. #20 Detalle por nodo y buscador (🤖, P2)

> Tarea #20. En `/ui`, al pulsar un nodo muestra su inventario, uso de disco y eventos. Añade un buscador por clave o prefijo que resalte las réplicas del objeto.

### 12. #18 API key en el gateway (🤖, P2)

> Tarea #18. El gateway valida la cabecera `X-Api-Key` contra la variable de entorno `API_KEYS`. Los endpoints de lectura de estado pueden ser públicos opcionalmente para la UI. La CLI (`P16_API_KEY`) y la UI envían la clave. Responde 401 con un mensaje claro. Si `API_KEYS` no está definida, el comportamiento actual no cambia. Añade tests y actualiza `docs/COMANDOS.md`.

### 13. #22 Memoria final (🧑 + 🤖)

**Codex:** genera un borrador por secciones en `docs/MEMORIA.md` a partir de `docs/DISENO.md`, el código y los resultados.

> Tarea #22. Redacta `docs/MEMORIA.md` con: introducción, arquitectura, decisiones distribuidas, modelo de datos, API, flujos (con los diagramas de `docs/img/`), modelo de fallos, pruebas, benchmarks, limitaciones y comparación con S3/Ceph/MinIO. Marca con `TODO` cualquier dato que no pueda sacar del repo; no inventes cifras de benchmarks.

**Tú:** completar los benchmarks reales, revisarla con tu compañero y exportar a PDF.

### 14. #24 Ensayo de la demo y checklist (🧑 + 🤖)

> Tarea #24. Crea `docs/CHECKLIST_DEMO.md` con: imágenes ya construidas (sin depender de Docker Hub), puerto 8080 libre, `docker compose down -v` antes de empezar, orden de la demo (`FAST=1 ./scripts/demo.sh` o `escenarios/demo-completa.txt`), plan B si algo falla.

**Tú:** ensayar con la UI proyectada y grabar el vídeo de respaldo.

### 15. #25 Revisión cruzada (🧑)

Sesión con @agustin030902. Para prepararla puedes pedirle a Codex:
> Genera un resumen de cada módulo (qué hace, cómo se conecta, decisiones clave) y 10 preguntas difíciles probables para la defensa, añadiéndolas a las de `docs/DEMO.md`.

---

## Consejos de uso

- Pasa un prompt cada vez y revisa el diff antes de mergear. Que los tests pasen no significa que el cambio sea correcto.
- Si Codex propone cambiar un invariante de `AGENTS.md`, es mala señal: pídele que lo justifique.
- Las tareas compartidas (#8, #24, #25) coordínalas con tu compañero antes de pedir cambios, para no duplicar trabajo.




### Seguimiento previo a la entrega Ray (30 nov)

| Tarea | Estado actual | Próximo paso |
|---|---|---|
| R6/#32 y EX6/#46 | Integradas en `ray-prototype` por PR #61; issues cerrados. | No repetir la implementación. |
| R7/#36 | Contrato integrado por PR #60; issue cerrado. | Mantener el texto coherente si cambia el comportamiento del driver. |
| R5/#37 | Parcial; issue abierto. | Agustín actualiza los flujos PUT/GET contra el driver y regenera SVG/PNG obsoletos. |
| R9/#34 | PR #62 actualiza README, `ai_use`, `AGENTS.md` y `PLAN_CODEX.md`; se integró en la entrega Ray y PR #54. | Completado; el issue #34 está cerrado. |
| #38 | Cerrado tras integrar el mapa de dependencias de Ray. | No confundirlo con la extensión Ray #48, ya integrada por PR #55. |
| PR #54 (`ray-prototype` → `main`) | Integrado; la entrega Ray de Fase 1 está en `main`. | No repetir la integración. |
| Issue #65 / PR #66 | Adaptador opcional en `feat/65-ray-ui-adapter`, dirigido a `main`; reutiliza la UI, conserva el backend nativo por defecto y declara los estados no disponibles. | Agustín debe revisar y aprobar el PR; no cambia Docker ni fusiona el PR automáticamente. |

Las fallas conocidas del driver —actor caído en placement estricto, errores de MetadataService sin traducir y llamadas sin timeout— están documentadas en `docs/fase1/contrato.md`; no forman parte de R9 y necesitan una tarea de código independiente.
