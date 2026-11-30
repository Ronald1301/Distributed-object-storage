# Experimentos para cubrir brechas de P16

**Fecha de ejecución:** 29 de noviembre de 2026  
**Entorno:** Windows, Python 3.14.10, Ray 2.60.0, un único nodo Ray local. Los tres actores de almacenamiento se ejecutaron en el mismo host.  
**Propósito:** añadir evidencia experimental para los casos que la auditoría de cobertura identificó como faltantes. Estos ensayos son sobre el driver Ray y no sustituyen la ejecución de los guiones nativos.

## Cómo reproducir

Desde la raíz del repositorio, ejecutar todos los casos:

```powershell
.venv\Scripts\python.exe -m ray_proto.experiments.course_gap_scenarios all --output docs/fase1/evidencia/curso-p16
```

Linux:

```bash
.venv/bin/python -m ray_proto.experiments.course_gap_scenarios all --output docs/fase1/evidencia/curso-p16
```

Cada caso guarda un JSON con los valores capturados y un HTML autocontenido derivado de ese JSON. La carpeta `.tmp/p16-course-experiments` se usa para los blobs y se elimina al terminar cada caso.

## Resultados ejecutados

| Caso y relación con el curso | Hipótesis | Resultado observado | Evidencia |
|---|---|---|---|
| Pérdida de llamada de almacenamiento (análogo limitado a F4) | Si una llamada PUT falla antes de tener efecto en un nodo, el driver puede reintentar en otro nodo y el cliente obtiene un objeto íntegro. | Se inyectó un rechazo de llamada en `node-b` antes de escribir. El PUT terminó con dos nodos exitosos; GET devolvió el SHA-256 esperado y hubo una versión visible. Se conservó el mismo `request_id`; los `blob_id` de los intentos no fueron iguales. | [JSON](evidencia/curso-p16/message-loss.json) · [HTML](evidencia/curso-p16/message-loss.html) |
| Aislamiento y heal (análogo limitado a F5/F7) | Mientras no se pueda contactar con suficientes réplicas, PUT no debe confirmar; tras restablecer el camino, la misma petición puede completarse sin crear dos versiones. | Dos endpoints de actor rechazaron llamadas durante el primer PUT, que no alcanzó quorum y no dejó objeto activo. Tras quitar el rechazo, se reenvió el mismo `request_id`; se confirmó versión 1 y GET verificó el checksum. | [JSON](evidencia/curso-p16/partition-heal.json) · [HTML](evidencia/curso-p16/partition-heal.html) |
| ACK y pérdida permanente de disco de una réplica (escenario específico de P16) | Después de un PUT reconocido, perder una copia deja el objeto legible desde la otra, pero una solución sin repair no restaura RF. | El PUT confirmó dos copias. Se mató el actor de una copia y se registró un reemplazo sobre un directorio vacío. GET desde la réplica superviviente tuvo checksum correcto; el inventario mostró una sola copia y el disco reemplazado quedó vacío. No hay reparación automática. La metadata siguió enumerando ambas réplicas como `OK`, lo que evidencia estado obsoleto. | [JSON](evidencia/curso-p16/ack-loss.json) · [HTML](evidencia/curso-p16/ack-loss.html) |
| Dos fallos simultáneos (contraste con tolerancia nivel 2) | Si ambas copias confirmadas dejan de estar disponibles, GET falla con RF=2. | Se mataron los dos actores que guardaban las copias confirmadas. GET falló con `DataUnavailable` y errores `ActorDiedError`. Ambos actores estaban en una máquina local; no se probaron dos hosts físicos. | [JSON](evidencia/curso-p16/two-failures.json) · [HTML](evidencia/curso-p16/two-failures.html) |
| Perfil concurrente acotado (W2/W5; no es F16 completo) | Al aumentar PUT concurrentes, latencia y throughput permiten observar el comportamiento bajo ráfagas cerradas. | Para 1/4/12 clientes se completaron 1/4/12 PUT. Throughput observado: 20.188/21.635/22.168 PUT/s; p95: 0.049/0.183/0.536 s. Se configuró 25 ms de demora por operación de actor. No se mantuvo una tasa abierta ni se midió cola o rechazo por sobrecarga. | [JSON](evidencia/curso-p16/load-profile.json) · [HTML](evidencia/curso-p16/load-profile.html) |
| Objetos grandes (W8, limitado) | El driver puede almacenar y recuperar objetos de varios tamaños sin alterar su contenido. | PUT/GET y checksum coincidieron para 256 KiB, 4 MiB y 16 MiB. El driver transporta el objeto completo en memoria; esto no valida streaming, interrupción durante transferencia ni el límite de 64 MiB de la API nativa. | [JSON](evidencia/curso-p16/large-objects.json) · [HTML](evidencia/curso-p16/large-objects.html) |

Resumen de los seis escenarios: [summary.json](evidencia/curso-p16/summary.json) · [summary.html](evidencia/curso-p16/summary.html).

## Límites de interpretación

- `message-loss` y `partition-heal` inyectan excepciones en el límite de métodos de actores. **No** son pérdida de paquetes, partición IP ni heal de red; no se usó `tc netem`.
- Los fallos son muertes de procesos Ray sobre un solo host. No son pérdida de un host, rack, disco físico ni fallo simultáneo de componentes independientes.
- El ensayo ACK→pérdida demuestra que la copia sobreviviente sigue sirviendo lecturas y que el driver Ray actual no repara; no demuestra reparación satisfactoria.
- El perfil de carga es una ráfaga local de tamaño acotado. No prueba F16/F17 de sobrecarga sostenida, amplificación de reintentos ni control de admisión.
- No se ejecutaron los escenarios nativos de `escenarios/`: Docker Desktop no estaba disponible en este entorno (error de acceso al pipe de Docker). Por tanto, esta evidencia no afirma resultados de `native-v1`.
- Los casos de autenticación, 2PC, elección de líder, CRDT y transacciones entre shards no se simulan: no forman parte del diseño actual declarado. La cobertura completa y las brechas restantes siguen en [cobertura_orientacion_p16.md](cobertura_orientacion_p16.md).

## Conclusión de esta corrida

Se agregó evidencia ejecutada para llamadas fallidas, aislamiento/reintento, pérdida permanente de una réplica tras ACK, doble caída de réplicas, carga concurrente acotada y objetos grandes. La evidencia también confirma brechas del prototipo Ray: metadata de réplica obsoleta tras perder el disco, ausencia de repair, indisponibilidad cuando fallan las dos copias, ausencia de una prueba real de red y falta de sobrecarga sostenida. Esas brechas no deben marcarse como resueltas por estos experimentos.
