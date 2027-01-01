# PLAN_ORGANIZACION_CODEX.md — Organizar el repositorio tras integrar Bóveda

> Estado de partida (comprobado el 1-ene-2027): `main` contiene Bóveda desde el merge del PR #68
> (commit `69c0084`, 15:43 UTC−04:00, aprobado por Agustín). Plazo del informe: **1-ene, 23:59:59 UTC−04:00**
> (22:59 en La Habana). `main` está protegida: todo cambio entra por PR con revisión del otro integrante.

## Estado de ejecución (1-ene-2027)

- **PR #68:** integrado en `origin/main`; el checkout local está en `main` y conserva el commit local
  `f73f88a`, con las correcciones y evidencia del 31-dic que no estaban en el merge remoto.
- **O1/O2:** ejecutados localmente. Los dos escenarios terminaron (31/31 y 21/21 acciones) y sus salidas
  están en `docs/evidencia/dos-fallos-2027-01-01.txt` y
  `docs/evidencia/dos-fallos-permanente-2027-01-01.txt`; el informe está en `docs/fase2/`.
- **O3:** README y AGENTS actualizados para describir Bóveda integrada y documentar la configuración
  5/3/3 con siete nodos.
- **O4/O5:** pendientes de Ronald y Agustín. El bloque `ai_use` requiere declaración personal y el tag
  y el issue de entrega no se han confirmado. El tag de entrega no está en las etiquetas locales; no se
  pudo consultar GitHub desde esta sesión.
- **O6–O10:** no iniciadas. La reorganización histórica sigue condicionada a fijar primero la entrega.
- **Limpieza local:** se eliminaron scratch dirs vacíos, `.tmp` antiguo, `.ruff_cache` y `__pycache__`.
  Se conservaron `.venv`, `Clases` y directorios ignorados que contienen copias de código o documentos,
  porque no son cachés y el plan no autoriza borrar ese trabajo.

---

## 1. Qué hay ahora en `main` (verificado)

```
/
├─ README.md  AGENTS.md  PIPELINE.md  PLAN_CODEX.md      ← README y AGENTS ya hablan de Bóveda;
│                                                           PIPELINE y PLAN_CODEX siguen siendo de la era Ray
├─ boveda  boveda.cmd  docker-compose.yml
├─ node/        app/  tests/  tools/  Dockerfile  requirements.txt      ← código de Bóveda
├─ scripts/boveda.py                                                     ← consola
├─ tests/e2e_test.py                                                     ← e2e con Docker
├─ escenarios/  (10 guiones .txt)
└─ docs/
   ├─ ORIENTACION.md                                    ← enunciado oficial
   ├─ DISENO.md  INFORME_TECNICO.md  MANUAL_USUARIO.md  ← native-v1 (ya llevan aviso "Versión anterior")
   ├─ DEMO.md  COMANDOS.md                              ← native-v1 (idem)
   ├─ Acuerdos.md  PLAN_FASE2_BOVEDA.md                 ← notas de trabajo
   ├─ fase1/    (Ray: arquitectura, contrato, mapa de dependencias, experimentos, evidencia)
   ├─ fase2/    GUIA_CLI.md  diseno.md
   └─ evidencia/b0/                                     ← pruebas del 29-30 dic
```

**Problemas de organización detectados**

| # | Problema | Consecuencia |
|---|---|---|
| 1 | **Falta el informe de arquitectura** (`docs/fase2/INFORME_ARQUITECTURA.md`) | Es lo que se entrega hoy |
| 2 | `PIPELINE.md` y `PLAN_CODEX.md` describen la Fase 1 (Ray) como presente y no mencionan Bóveda | Un profesor o compañero que los lea se confunde |
| 3 | Cinco documentos de `native-v1` mezclados en `docs/` con los vigentes | No se distingue qué es versión final |
| 4 | `AGENTS.md` dice "la integración de Bóveda **se prepara** para main", pero ya está integrada | Texto obsoleto |
| 5 | No hay escenarios de dos fallos ni evidencia de un clúster real con dos caídas | Es el requisito de nivel dos |
| 6 | `docs/evidencia/b0/` es un nombre interno de tarea, sin índice | Evidencia difícil de citar |
| 7 | No hay índice de la documentación en `docs/` | — |
| 8 | 22 issues abiertos, casi todos de la versión con gateway y PostgreSQL | Ruido en la revisión |
| 9 | El bloque `ai_use` termina con un «cada integrante debe añadir otras herramientas» | Hay que cerrarlo antes de entregar |

---

## 2. Estructura objetivo

Principio: **no mover nada que ejecute código** (`node/`, `scripts/`, `tests/`, `escenarios/`,
`docker-compose.yml`, `boveda*`). Solo se reorganiza documentación, y con enlaces comprobados.

```
/
├─ README.md                  ← punto de entrada: qué es, arranque rápido, mapa de documentos,
│                               versiones y ramas, ai_use
├─ AGENTS.md                  ← guía para agentes (actualizada)
├─ boveda  boveda.cmd  docker-compose.yml
├─ node/  scripts/  tests/  escenarios/          ← SIN CAMBIOS de ubicación
│   └─ escenarios/ + dos-fallos.txt  dos-fallos-permanente.txt          (nuevos)
└─ docs/
   ├─ README.md               ← ÍNDICE de toda la documentación (nuevo)
   ├─ enunciado/ORIENTACION.md
   ├─ fase2/                  ← VERSIÓN FINAL (lo que se evalúa)
   │   ├─ INFORME_ARQUITECTURA.md      ← ENTREGA DEL 1-ENE (nuevo)
   │   ├─ diseno.md   GUIA_CLI.md
   ├─ fase3/                  ← verificación (nuevo, vacío hasta la campaña)
   │   └─ campana.md                   ← matriz de escenarios del curso → Bóveda
   ├─ evidencia/
   │   ├─ README.md                    ← índice: qué prueba cada archivo y cómo se generó
   │   └─ fase2/                       ← (antes b0/) + resultados de los dos fallos
   ├─ historico/              ← lo que YA NO es la versión final, conservado como referencia
   │   ├─ fase1-ray/                   ← (antes docs/fase1/)
   │   ├─ native-v1/                   ← DISENO, INFORME_TECNICO, MANUAL_USUARIO, DEMO, COMANDOS
   │   └─ planificacion/               ← PIPELINE, PLAN_CODEX, PLAN_FASE2_BOVEDA, Acuerdos
   └─ (nada más en la raíz de docs/)
```

**Por qué `historico/` y no borrar:** la Fase 3 compara las versiones (Ray y nativa) y el curso valora
el análisis de dependencias de la Fase 1. Se conserva, pero fuera del camino de lectura.

---

## 3. Orden de trabajo (dos etapas, importante)

**Reorganizar mueve archivos y rompe enlaces. Hacerlo a última hora es el mayor riesgo de hoy.**
Por eso:

### Etapa 1 — ANTES de la entrega (PR pequeño, revisable en minutos)

Solo **añadir y corregir**, sin mover nada: tareas **O1–O5**.
Al fusionarla, Ronald crea el tag `entrega-fase2-2027-01-01` sobre `main` y enlaza **ese tag** en el issue.

### Etapa 2 — DESPUÉS de la entrega (PR aparte, sin prisa)

Mover a `historico/`, crear índices, limpiar issues: tareas **O6–O10**.
El tag ya fijado conserva lo entregado tal cual.

---

## 4. Reglas para Codex (pegar al inicio de cada sesión)

```
Repo Ronald1301/Distributed-object-storage. Rama base: main (ya contiene Bóveda). Lee AGENTS.md primero.
REGLAS:
1. Trabaja SIEMPRE en una rama nueva desde main; nunca hagas push a main. Abre el PR pero NO lo fusiones.
2. Etapa 1: solo añadir o corregir archivos. PROHIBIDO mover, renombrar o borrar.
   Etapa 2: mover con `git mv` (conserva el historial). PROHIBIDO mover node/, scripts/, tests/, escenarios/,
   docker-compose.yml, boveda, boveda.cmd.
3. No cambies código de node/, scripts/ ni tests/. No cambies los valores por defecto de docker-compose.yml
   (N=3, W=2, R=2): un N=5 por defecto rompe el arranque con 3 nodos y los tests. La configuración de dos
   fallos se pasa por variables de entorno (ya documentado).
4. No inventes resultados. Toda cifra o "pasa" debe venir de una ejecución real con su salida guardada.
   Si no puedes ejecutar algo (p. ej. Docker), escribe "NO EJECUTADO" y por qué.
5. No afirmes compatibilidad con S3, Ceph ni MinIO (la página del proyecto lo prohíbe).
6. No escribas al profesor, no abras el issue de entrega, no cierres ni crees issues salvo que la tarea diga
   "prepara el script"; en ese caso NO lo ejecutes.
7. Tras cualquier cambio de documentación, comprueba los enlaces relativos (ver §6) y pega el resultado.
8. Un commit por tarea, en español. Termina cada commit con:
   Co-Authored-By: Codex <noreply@openai.com>
```

---

## 5. Tareas

### Etapa 1 (hoy, antes de la entrega)

#### O1 [completada] — Ejecutar los dos fallos en un clúster real

Ejecutada por Codex el 1-ene con Docker Desktop. Los dos guiones terminaron todas sus acciones;
las salidas completas, incluido el apagado del clúster, están bajo `docs/evidencia/`. Para repetir:

```bash
REPLICATION_FACTOR=5 WRITE_QUORUM=3 READ_QUORUM=3 REPAIR_DELAY_SECONDS=10 REPAIR_INTERVAL_SECONDS=3 ./boveda up --nodes 7
./boveda run escenarios/dos-fallos.txt --yes            2>&1 | tee dos-fallos-salida.txt
./boveda down
# repetir "up --nodes 7" con las mismas variables y luego:
./boveda run escenarios/dos-fallos-permanente.txt --yes 2>&1 | tee dos-fallos-permanente-salida.txt
./boveda down
```

Guardar las salidas **completas** (también si algo falla) en `docs/evidencia/fase2/dos-fallos/`. Este
resultado es el que falta en la tabla del apartado 5.5 del informe.

#### O2 [Codex] — Añadir el informe y los escenarios

**Estado: completada localmente.** Informe y escenarios están en sus rutas objetivo; las dos salidas
reales están documentadas en el apartado 5.5. Los comandos del CLI usados por ambos guiones se
ejecutaron correctamente. Las filas de la tabla citan los intentos históricos y los resultados finales.

```
Tarea O2. Rama: docs/informe-arquitectura (desde main).
Añade exactamente estos archivos, sin modificar nada más:
  - docs/fase2/INFORME_ARQUITECTURA.md
  - escenarios/dos-fallos.txt
  - escenarios/dos-fallos-permanente.txt
(Ronald te los entrega; cópialos tal cual.)
Después:
1. Verifica cada afirmación del informe que cite código contra node/app/*.py (archivo y función). Lista en la PR
   las que NO coincidan. No las corrijas en silencio.
2. Verifica que los comandos de los escenarios existen en la consola: ejecuta `python3 scripts/boveda.py --help`
   y comprueba que kill, start, remove (--wipe --forget), wait (converged, members, NODO ESTADO), check, status,
   put, get y ls se aceptan. Informa de cualquier comando o sintaxis que no exista.
3. Resuelve los marcadores del informe: [VERIFICAR] (comportamiento del reloj HLC tras un reinicio: lee
   node/app/node.py y hlc.py y corrige el texto con lo que el código haga) y deja el [COMPLETAR] del apartado
   5.5 tal cual hasta que Ronald aporte la salida de O1.
4. Añade a la tabla del apartado 5.5 una fila por cada archivo de docs/evidencia/b0/ que pruebe algo
   (ruff, e2e, unittest), con su ruta.
```

#### O3 [Codex] — Corregir el texto obsoleto de entrada (README, AGENTS)

**Estado: completada localmente.** README y AGENTS reflejan que el PR #68 integró Bóveda en main;
README documenta la configuración especial para dos fallos. Los valores por defecto de Compose no cambiaron.

```
Tarea O3. Misma rama que O2 (commit aparte).
1. AGENTS.md: "La integración de Bóveda se prepara para main" → Bóveda YA está integrada en main (PR #68).
   Actualiza la sección "Ramas y versiones" a: main = Bóveda (versión final); native-v1 = línea base con
   gateway + PostgreSQL (congelada); ray-prototype = Fase 1 (congelada). Comprueba con `git branch -r`
   qué ramas existen realmente y no menciones las que no existan.
2. README.md: añade, en la tabla de documentos, una fila al informe de arquitectura
   (docs/fase2/INFORME_ARQUITECTURA.md). Añade una frase que diga que la tolerancia a dos fallos se declara con
   REPLICATION_FACTOR=5 WRITE_QUORUM=3 READ_QUORUM=3 y al menos 7 nodos, con el comando exacto de arranque.
3. No toques docker-compose.yml.
```

#### O4 [Ambos, manual] — Cerrar el bloque `ai_use`

El README termina con «cada integrante debe añadir otras herramientas que haya usado». Cada uno añade
lo que realmente usó (y para qué) y quita esa frase. **Codex no debe rellenar esto por vosotros**: es
una declaración personal y debe ser verdadera.

#### O5 [Ronald + Agustín] — Revisión cruzada, fusión y tag

1. Agustín revisa el PR de O2+O3; Ronald revisa lo que cambie Agustín. Nadie aprueba lo suyo.
2. Fusionar. Crear el tag: `git tag -a entrega-fase2-2027-01-01 -m "Entrega Fase 2" && git push origin entrega-fase2-2027-01-01`.
3. Abrir en incógnito `https://github.com/Ronald1301/Distributed-object-storage/tree/entrega-fase2-2027-01-01` y comprobar que está el informe.
4. Abrir el issue de entrega en `matcom/distributed-systems-2026` (tema, nombre completo y grupo de cada uno, enlace al tag). **Antes de las 22:59 de La Habana.**

---

### Etapa 2 (después de entregar)

#### O6 [Codex] — Mover lo histórico

```
Tarea O6. Rama: docs/organizar-historico (desde main). Usa SOLO `git mv`.
Mueve:
  docs/fase1/                        → docs/historico/fase1-ray/
  docs/DISENO.md INFORME_TECNICO.md MANUAL_USUARIO.md DEMO.md COMANDOS.md → docs/historico/native-v1/
  PIPELINE.md PLAN_CODEX.md docs/PLAN_FASE2_BOVEDA.md docs/Acuerdos.md    → docs/historico/planificacion/
  docs/ORIENTACION.md                → docs/enunciado/ORIENTACION.md
  docs/evidencia/b0/                 → docs/evidencia/fase2/
Después, en TODOS los .md del repo, corrige cada enlace relativo roto por los movimientos (el avisos
"Versión anterior" de los documentos de native-v1 apuntan a fase2/diseno.md: ajusta a la nueva profundidad).
Pega la salida del comprobador de enlaces (§6) sin errores. No cambies el contenido de los documentos,
solo rutas y enlaces.
```

En `PIPELINE.md` y `PLAN_CODEX.md` (ya en `historico/planificacion/`) añadir al principio un aviso:
«Documento histórico de planificación (Fase 1 con Ray). No describe la versión final.»

#### O7 [Codex] — Índices

```
Tarea O7. Rama: docs/indices (tras fusionar O6).
1. docs/README.md: índice con una línea por carpeta (enunciado, fase2, fase3, evidencia, historico) y qué hay en
   cada una; indica cuál es la versión final y cuál es histórica.
2. docs/evidencia/README.md: tabla archivo → qué prueba → comando con el que se generó → fecha → entorno
   (Windows/Linux/Docker). Lee cada archivo de docs/evidencia/fase2/; si no puedes saber cómo se generó, escribe
   "desconocido" en vez de suponerlo.
3. README.md raíz: actualiza la tabla de documentos con las rutas nuevas.
```

#### O8 [Codex] — Campaña de la Fase 3 (plan, sin ejecutar)

```
Tarea O8. Rama: docs/fase3-campana.
Crea docs/fase3/campana.md con una matriz: cada escenario de la línea base común del curso
(https://matcom.github.io/distributed-systems-2026/es/labs/scenarios/) → guion de escenarios/ o comando de ./boveda
que lo reproduce → garantía que desafía → predicción.
Obligatorios: F0 línea base, F1 crash de un proceso, F2 crash+restart, F3/F4 nodo lento y pérdida, F5–F7 partición,
heal y reconciliación, F8/F9 respuesta perdida y duplicado, F16/F17 sobrecarga y reintentos; workloads W2, W3, W5.
Marca cuáles ya existen en escenarios/ y cuáles faltan; para los que faltan, crea el guion con su predicción
sin ejecutarlo. Usa la plantilla de evidencia del curso: scenario, workload, prediction, configuration,
fault trigger, evidence, observed result, conclusion, remaining uncertainty.
Añade una columna "equivalente en la versión Ray" apoyada en docs/historico/fase1-ray/experimentos.md.
```

#### O9 [Codex + Ronald] — Limpieza de issues

```
Tarea O9. NO ejecutes nada contra GitHub. Con `gh issue view <n> --json title,body,labels,assignees`
para cada issue abierto, genera scripts/limpiar_issues.sh (un bloque por issue) y docs/issues-fase2.md
(tabla issue → decisión → motivo → responsable).
Propuesta inicial que debes VERIFICAR contra el código antes de confirmarla:
  cerrar (dependen de gateway/PostgreSQL): #15, #16, #18
  cerrar o reescribir según lo que Bóveda ya cubra: #10, #14, #17 (quitar "S3")
  reescribir para node/: #3, #4, #5, #7, #8, #11, #12, #19, #20, #21
  mantener: #13, #22, #23, #24, #25
Cada "cerrar" lleva un comentario con el motivo. Ronald revisa y ejecuta el script.
```

#### O10 [Codex] — Comprobación final de coherencia

```
Tarea O10 (solo lectura, devuelve un informe; no edites).
Revisa el repo en main y lista, con archivo:línea:
1. Menciones a Ray, PostgreSQL o gateway como parte de la versión final (deben estar solo en historico/).
2. Afirmaciones de compatibilidad con S3, Ceph o MinIO.
3. Enlaces relativos rotos.
4. Valores de N/W/R que se contradigan entre docker-compose.yml, README, diseno.md e INFORME_ARQUITECTURA.md.
5. Frases del informe sin respaldo en node/app (afirmaciones que el código no sostiene).
6. Cualquier "pendiente", "TODO", "[VERIFICAR]" o "[COMPLETAR]" que siga en documentos de docs/fase2/.
```

---

## 6. Comprobador de enlaces (pegar en la PR como evidencia)

```bash
python3 -I - <<'EOF'
import re, pathlib
root = pathlib.Path(".")
bad = []
for md in root.rglob("*.md"):
    if ".git" in md.parts:
        continue
    text = md.read_text(encoding="utf-8", errors="ignore")
    for m in re.finditer(r"\]\((?!https?://|mailto:|#)([^)\s#]+)(#[^)]*)?\)", text):
        target = (md.parent / m.group(1)).resolve()
        if not target.exists():
            bad.append(f"{md}: {m.group(1)}")
print("\n".join(bad) or "Sin enlaces rotos")
EOF
```

---

## 7. Lista de comprobación antes de enviar el issue (hoy)

- [ ] `docs/fase2/INFORME_ARQUITECTURA.md` está en `main`, sin `[VERIFICAR]`.
- [ ] El apartado 5.5 tiene el resultado **real** de O1 (o dice con claridad que no se ejecutó).
- [ ] `escenarios/dos-fallos*.txt` están en `main` y se ejecutan.
- [ ] `ai_use` completo y veraz, firmado por ambos.
- [ ] Tag `entrega-fase2-2027-01-01` creado y abierto en incógnito.
- [ ] Issue abierto en `matcom/distributed-systems-2026` con tema, nombres y grupos, y el enlace al tag.
- [ ] Captura del issue guardada.
