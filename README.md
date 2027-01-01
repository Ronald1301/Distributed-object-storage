# P16 — Bóveda, almacén distribuido de objetos

Bóveda guarda objetos identificados por `bucket + clave` y distribuye réplicas entre nodos
iguales. Cada nodo puede recibir peticiones, conservar bloques y metadatos locales, y
participar en la reparación. La versión nativa no usa Ray, PostgreSQL ni un gateway central.

## Documentación

| Documento | Contenido |
|---|---|
| [Guía de exposición](docs/fase2/GUIA_EXPOSICION.md) | Arranque, UI, comandos básicos, guion oral y preguntas frecuentes. |
| [Guía CLI](docs/fase2/GUIA_CLI.md) | Referencia completa de consola, operaciones, fallos y escenarios. |
| [Diseño de Bóveda](docs/fase2/diseno.md) | Arquitectura, algoritmos, garantías y límites. |
| [Informe de arquitectura](docs/fase2/INFORME_ARQUITECTURA.md) | Componentes, flujos y evidencia de fallos. |
| [Comparación Ray/Bóveda](docs/fase2/COMPARACION_RAY_BOVEDA.md) | Diferencias de responsabilidades y límites de las pruebas. |
| [Borrador de entrega](docs/ENTREGA_FASE2_BORRADOR.md) | Texto para el issue del curso; completar integrantes y grupos antes de publicar. |
| [Estado de issues](docs/ESTADO_ISSUES.md) | Resumen de issues abiertos y alcance respecto a Bóveda. |
| [Orientación oficial](docs/ORIENTACION.md) | Enunciado del proyecto. |
| [Documentos de Fase 1](docs/fase1/) | Implementación Ray, experimentos y análisis históricos. |

## Inicio rápido

Con Docker Desktop abierto en Windows, desde PowerShell:

```powershell
.\boveda.cmd up --nodes 3
.\boveda.cmd status
.\boveda.cmd ui
```

En Linux:

```bash
./boveda up --nodes 3
./boveda status
./boveda ui
```

La interfaz está en `http://localhost:9001/ui`. Para detener el clúster:

```powershell
.\boveda.cmd down
```

```bash
./boveda down
```

Para probar tolerancia a dos nodos fallidos, inicia siete nodos con `N=5`, `W=3`, `R=3`:

```powershell
$env:REPLICATION_FACTOR = '5'
$env:WRITE_QUORUM = '3'
$env:READ_QUORUM = '3'
$env:REPAIR_DELAY_SECONDS = '10'
$env:REPAIR_INTERVAL_SECONDS = '3'
.\boveda.cmd up --nodes 7
```

```bash
REPLICATION_FACTOR=5 WRITE_QUORUM=3 READ_QUORUM=3 \
REPAIR_DELAY_SECONDS=10 REPAIR_INTERVAL_SECONDS=3 ./boveda up --nodes 7
```

La configuración activa depende de estas variables y del número de nodos: siete procesos
no cambian por sí solos el factor de replicación.

## Operaciones habituales

```bash
./boveda put README.md documentos/readme.md
./boveda get documentos/readme.md copia.md
./boveda verify README.md documentos/readme.md
./boveda status
./boveda check
./boveda run escenarios/demo-completa.txt
```

En Windows, reemplaza `./boveda` por `.\boveda.cmd`. La [Guía CLI](docs/fase2/GUIA_CLI.md)
incluye las variantes de PowerShell y Linux, modo local, operaciones y escenarios.

## Versiones conservadas

- **`main`:** Bóveda, versión nativa de entrega.
- **`native-v1`:** línea base histórica anterior; su diseño está en
  [`docs/DISENO.md`](docs/DISENO.md), que no describe Bóveda.
- **`ray-prototype`:** versión Ray de Fase 1, conservada para análisis comparativo.

Las demás ramas son de trabajo o integración. Verifica su estado en GitHub antes de basar
trabajo nuevo en ellas; los cambios a `main` se proponen mediante PR.

## Estructura del repositorio

```text
node/app/                 código de los nodos nativos y UI
node/tests/               pruebas unitarias y clúster virtual
scripts/boveda.py         CLI
escenarios/               guiones reproducibles de Bóveda
tests/e2e_test.py         pruebas contra el clúster real
docs/fase1/               documentación y evidencia histórica de Ray
docs/fase2/               diseño, operación e informe de Bóveda
docs/evidencia/           salidas crudas de ejecuciones guardadas
```

## Comprobaciones

Con dependencias instaladas desde `node/requirements.txt`:

```bash
cd node && python3 -m unittest discover -s tests -t .
```

```bash
ruff check node scripts tests
```

Con un clúster de cuatro o más nodos levantado:

```bash
python3 tests/e2e_test.py
```

## Uso de inteligencia artificial (`ai_use`)

- **Herramientas registradas:** OpenAI Codex y Claude Code (Anthropic).
- **Uso de Codex:** exploración del repositorio, preparación y revisión de código, diagnóstico
  de pruebas, registro de validaciones, documentación y guiones de experimentación.
- **Uso de Claude Code:** código del nodo, consola, UI, pruebas, escenarios y documentación
  de Bóveda, según el historial de trabajo del repositorio.
- **Responsabilidad:** las decisiones de diseño y la aceptación corresponden a Ronald y
  Agustín; el equipo revisa y responde por lo integrado.
- **Evidencia:** los resultados documentados deben corresponder a ejecuciones observadas.

Cada integrante debe confirmar que esta lista incluye todas las herramientas de IA que usó
antes de la entrega.
