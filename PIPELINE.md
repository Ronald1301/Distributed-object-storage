# PIPELINE: hoja de ruta del proyecto P16

Servicio distribuido de almacenamiento de objetos (Sistemas Distribuidos, Universidad de La Habana, curso 2026).
Equipo: @Ronald1301 y @agustin030902. Última actualización: 1-dic-2026.

Este documento explica **qué versiones del sistema existen, en qué rama vive cada una, qué se entrega y cuándo, y cómo trabajamos**. Si llegas al repo por primera vez, empieza aquí.

## 1. Resumen

### Estado al 1 de diciembre de 2026

- La versión Ray, sus experimentos y documentos de Fase 1 están fusionados en
  `ray-prototype`; esa rama fue integrada en `main` mediante PR #54 después de integrar
  R9 (#62) y la arquitectura/mapa (#63).
- La UI y Docker mantienen el backend nativo FastAPI/PostgreSQL como predeterminado. El
  adaptador opcional del issue #65 (`gateway.app.ray_main:app`) permite conectar la misma UI
  a un clúster Ray existente; su PR #66 está dirigido a `main` y requiere revisión.
- `native-v1` sigue congelada como línea base. `native-v2` aún no se ha creado; es la rama
  prevista para diseñar la Fase 2 sin Ray.
- Los issues de ai_use, arquitectura y mapa (#34, #37 y #38) se cerraron después de
  verificar los PR fusionados. El bloque `ai_use` sigue declarado como provisional por no
  haberse localizado una plantilla oficial exacta.

El curso evalúa el proyecto en tres fases:

| Fase | Qué se hace | Peso |
|---|---|---|
| 1. Prototipo con Ray | Versión que **saca partido de Ray**, con arquitectura, contrato, mapa de dependencias del middleware y un experimento inicial de fallos | 15 % |
| 2. Rediseño nativo | El mismo servicio sin Ray; decisiones de diseño explícitas (descubrimiento, estado, reintentos, failover…) | 50 % |
| 3. Verificación y defensa | Campaña de fallos y carga, comparación Ray/nativa, defensa individual | 35 % |

Fechas confirmadas por el profesor: **1 de diciembre de 2026** entrega de la versión Ray; **1 de enero de 2027** entrega del diseño final.

## 2. Versiones y ramas

| Rama | Qué contiene | Estado |
|---|---|---|
| `main` | Rama estable; recibe merges graduales por PR | activa |
| `native-v1` | Versión actual: gateway FastAPI, 3 nodos de almacenamiento, PostgreSQL de una sola instancia, ubicación HRW, replicación RF=2/W=2, checksums SHA-256, reconciliación, read-repair y scrub. Tag `baseline-postgres-2026-11` | congelada; **línea base y comparativa**, no es la entrega final |
| `ray-prototype` | Versión Ray de la Fase 1 (`ray_proto/`, documentos en `docs/fase1/`) | entrega integrada en `main`; se conserva para comparación |
| `native-v2` | Rediseño nativo de la Fase 2, sin Ray y sin puntos únicos de fallo | pendiente de crear y diseñar |

La versión `native-v1` declara dos puntos únicos de fallo (PostgreSQL y el gateway). Por eso sirve para comparar, pero no puede ser la entrega final (ver sección 3).

## 3. Reglas del profesor que condicionan el diseño

Resumen de las aclaraciones de Roberto Martí Cedeño (23 y 25 de noviembre de 2026):

1. **Prohibido** usar tecnologías que automaticen o simplifiquen las decisiones de diseño distribuido. Ante la duda se pregunta; sin respuesta se asume que no está permitido.
2. **FastAPI** es válido, pero no cuenta como "cliente" del sistema.
3. **PostgreSQL** solo en su variante **no distribuida**.
4. **Versión Ray (1 dic):** se pueden usar PostgreSQL de una instancia y FastAPI, pero se espera un proyecto que **saque partido de Ray**, no solo uno que lo use.
5. **Entrega final:** si desde el cliente se observa que el software no funciona, o si se detecta **por diseño un único punto de fallo**, no se supera el intento.

Consecuencias que asumimos:
- La versión final **no puede depender de una sola instancia** de PostgreSQL ni de un solo gateway. Los metadatos, el orden de versiones y la exclusión mutua tendrán que resolverse con mecanismos propios replicados, y habrá más de un punto de entrada para el cliente.
- En la versión Ray, un componente único (por ejemplo, el servicio de metadatos) es aceptable si está **declarado**: su limitación alimenta el mapa de dependencias del middleware.
- Decisión por defecto de la versión Ray: metadatos en un actor propio (`MetadataService`) y no en PostgreSQL, porque así Ray hace más trabajo visible. PostgreSQL queda permitido como alternativa si hay un motivo técnico, que se anotará en `docs/fase1/`.

## 4. Fase 1: entrega Ray (completada el 1 de diciembre)

La implementación Ray, los documentos de diseño y la evidencia de Fase 1 están en
`ray-prototype` y se integraron en `main` por PR #54. Los PR #62 y #63 se integraron
primero en `ray-prototype`; sus issues asociados (#34, #37 y #38) están cerrados.

| Entregable | Estado y ubicación |
|---|---|
| Operaciones PUT/GET/DELETE/LIST, actores y persistencia | Integradas en `ray-prototype`; código en `ray_proto/` |
| Experimentos R4 y R6, informes y evidencia | `ray_proto/experiments/` y `docs/fase1/` |
| Arquitectura, contrato y mapa Ray/aplicación | `docs/fase1/arquitectura.md`, `contrato.md` y `mapa-dependencias.md` |
| Uso de IA e instrucciones de ejecución | README raíz y archivos del repositorio; la plantilla exacta de `ai_use` sigue provisional |
| Adaptación de la UI de `main` a Ray | Implementada en `feat/65-ray-ui-adapter`, PR #66 dirigido a `main`; revisión pendiente. Es un entrypoint opcional; Docker conserva el backend nativo |

No quedan tareas R1–R9 ni extensiones EX pendientes de implementación según el estado
actual revisado. Los prompts que aparecen más adelante son el registro histórico de las
tareas ya completadas. Consulta GitHub para el estado vivo de issues y PRs.

### Hallazgos y límites que deben conservarse en la defensa

- Los experimentos locales se ejecutaron en un solo nodo Ray; no demuestran tolerancia a
  caída de máquina ni separación física entre réplicas.
- Ray aporta actores, reinicio, descubrimiento por nombre, scheduling y transporte de
  objetos; la aplicación persiste blobs y metadatos y aplica sus reglas de quórum e
  idempotencia. El detalle con evidencia está en `docs/fase1/mapa-dependencias.md` y
  `docs/fase1/experimentos.md`.
- `RayActorError` puede dejar ambiguo si una operación de actor tuvo efecto. Los reintentos
  no garantizan exactly-once; el driver conserva `request_id`, crea un `blob_id` por intento
  y confirma la versión en metadatos sólo tras satisfacer el quórum.
- `MetadataService` y el gateway/adaptador HTTP serían puntos únicos de fallo del diseño
  actual. Están declarados en la arquitectura y no satisfacen por sí mismos el requisito
  final de no tener puntos únicos de fallo.

La UI nativa y Docker siguen conectados a FastAPI/PostgreSQL. El entrypoint opcional
`gateway.app.ray_main:app` conecta la misma página a actores Ray persistentes; requiere un
clúster ya iniciado y no ofrece health checks, reconciliación, scrub ni reparación automática.
El PR #66 propone este adaptador para `main` y todavía requiere revisión.

Fuentes de Ray consultadas: [fallos de actores](https://docs.ray.io/en/latest/ray-core/fault_tolerance/actors.html), [fallos de tareas](https://docs.ray.io/en/latest/ray-core/fault_tolerance/tasks.html), [fallos de objetos](https://docs.ray.io/en/latest/ray-core/fault_tolerance/objects.html), [`ray.wait`](https://docs.ray.io/en/latest/ray-core/api/doc/ray.wait.html), [scheduling](https://docs.ray.io/en/latest/ray-core/scheduling/index.html), [actores con nombre](https://docs.ray.io/en/latest/ray-core/actors/named-actors.html).

## 5. Fase 2: diseño final nativo (hasta el 1 de enero)

El reparto de tareas se define después del 1 de diciembre. Los criterios ya conocidos:

- Sin Ray como dependencia de ejecución.
- **Ningún punto único de fallo por diseño**, incluido el gateway: más de un punto de entrada y metadatos replicados con mecanismos propios.
- Decisiones documentadas para: descubrimiento, estado, reintentos, failover, orden de versiones y exclusión mutua.
- Lenguaje habitual para la implementación nativa: Go (Python sigue siendo posible si se justifica).
- No usar servicios que resuelvan por nosotros el mecanismo que presentamos como aporte principal.

Alternativas de metadatos a comparar: metadatos replicados por la propia colocación HRW; líder elegido con un protocolo propio simplificado; primario con réplica (esta última tendría que demostrar que no deja un punto único de fallo).

## 6. Fase 3: verificación y defensa

- Campaña de fallos y carga con el vocabulario de escenarios F0–F21 del curso, ejecutada sobre las tres versiones (`native-v1`, `ray-prototype`, `native-v2`).
- Registro experimental con el formato del curso.
- Informe comparativo Ray/nativa.
- Defensa individual. El uso de IA se declara en `ai_use`.

## 7. Cómo trabajamos

- Una tarea = una rama = un PR, siempre contra la rama de la versión que se modifica. Nombres: `feat/<n>-<slug>`, `fix/…`, `docs/…`, `test/…`.
- Nada de push directo a `main` ni a las ramas de versión; cada PR lo aprueba la otra persona (hay CODEOWNERS).
- Cada tarea tiene su issue; el PR dice `Closes #N` y cómo se probó.
- Reglas para agentes de código en [`AGENTS.md`](AGENTS.md); prompts por tarea en [`PLAN_CODEX.md`](PLAN_CODEX.md); lista de issues en [`ISSUES_PLAN.md`](ISSUES_PLAN.md).
- Las preguntas al profesor las canaliza Ronald; las respuestas se resumen en la sección 3 con su fecha.

## 8. Criterios de "hecho" para la entrega final

- [ ] El cliente puede subir, leer, listar y borrar objetos mientras cae cualquier nodo individual.
- [ ] No hay ningún componente cuya caída detenga el servicio (se comprueba matando cada contenedor o proceso por turno).
- [ ] Las decisiones de diseño están justificadas y la campaña de fallos las respalda.
- [ ] La comparación Ray/nativa usa la misma batería de escenarios.
- [ ] Cada integrante sabe defender todo el sistema.

## 9. Documentos relacionados

| Archivo | Contenido |
|---|---|
| `README.md` | Cómo levantar y usar cada versión |
| `docs/DISENO.md` | Diseño de la versión `native-v1` |
| `docs/ORIENTACION.md` | Enunciado oficial (no se modifica) |
| `docs/fase1/` | Entregables de la Fase 1 (contrato, arquitectura, experimentos, mapa de dependencias) |
| `AGENTS.md`, `PLAN_CODEX.md`, `ISSUES_PLAN.md` | Guía de trabajo del equipo y de los agentes |
