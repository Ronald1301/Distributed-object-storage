# Flujos equivalentes para el prototipo Ray

Los ficheros `../*.txt` son guiones de la versión nativa: `scripts/p16.py` entiende sus
comandos y estos dependen del Gateway HTTP, Docker Compose, el reconciliador y la UI nativa.
No se pueden ejecutar directamente contra `ray-prototype`, que aún no tiene ese CLI ni una
capa HTTP. Esta carpeta documenta los flujos que ya se pueden probar con
`ray_proto/experiments/driver_operations.py`.

Desde la raíz del repositorio, instala el entorno Ray según el README y ejecuta cada
escenario de forma independiente. Cada comando levanta y apaga un clúster local, crea un
MetadataService y tres StorageNode temporales y guarda un JSON y un HTML autocontenido.

```powershell
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations lifecycle --output docs/fase1/evidencia/r6/lifecycle.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations read-failover --output docs/fase1/evidencia/r6/read-failover.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations node-down --output docs/fase1/evidencia/r6/node-down.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations corrupt-fallback --output docs/fase1/evidencia/r6/corrupt-fallback.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations partial --output docs/fase1/evidencia/r6/partial-put.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations ambiguous --output docs/fase1/evidencia/r6/ambiguous-retry.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations metadata-ambiguous --output docs/fase1/evidencia/r6/metadata-ambiguous.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations latency --delay 1.5 --output docs/fase1/evidencia/r6/slow-replica.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations concurrent --output docs/fase1/evidencia/r6/concurrent-put.json
.\.venv\Scripts\python.exe -m ray_proto.experiments.driver_operations placement --output docs/fase1/evidencia/r6/physical-placement.json
```

## Correspondencia con los guiones nativos

La [`baseline.txt` de la rama `native-v1`](https://github.com/Ronald1301/Distributed-object-storage/blob/native-v1/escenarios/baseline.txt) sube dos archivos, detiene un nodo,
espera la re-replicaciÃ³n y verifica checksums antes/despuÃ©s. Su equivalente aproximado en
Ray es ejecutar `lifecycle` como W1 y luego `node-down`/`read-failover`; la corrida `all`
actual no es una comparaciÃ³n de rendimiento porque se ejecuta en un solo Ray node y no mide
throughput ni percentiles. La evidencia nativa debe generarse en `native-v1`; ese archivo no
estÃ¡ presente en la rama del prototipo Ray.

| Guion nativo | Adaptación disponible en Ray | Diferencias que siguen pendientes |
|---|---|---|
| [`archivo.txt`](../archivo.txt) | `lifecycle` cubre PUT, GET con SHA-256, LIST y DELETE; `corrupt-fallback` altera una réplica y prueba la lectura de la copia válida. | No hay operaciones de terminal `HEAD`, `locate` ni `events`. La colocación se puede consultar en metadatos/código, pero aún no existe una API equivalente de inspección. |
| [`caida-nodo.txt`](../caida-nodo.txt) | `read-failover` prueba la lectura de otra réplica; `node-down` prueba lectura y un PUT nuevo con un StorageNode actor caído; `ambiguous` mata un actor después de persistir, pero antes de responder. | La re-replicación periódica/reconciliación del nodo que volvió no está implementada en Ray. En el entorno local, los actores separados comparten una sola máquina. |
| [`demo-completa.txt`](../demo-completa.txt) | Reunir `lifecycle`, `node-down`, `corrupt-fallback`, `partial` y `concurrent` para presentar operaciones, fallo, checksum y concurrencia. Cada comando empieza con estado temporal nuevo. | `scrub`, pérdida de disco, reparación automática, eventos UI, alta/baja de nodo y `drain` no tienen equivalente en el driver Ray todavía. |
| [`membresia.txt`](../membresia.txt) | Ninguna adaptación completa. `register_storage_node` registra un actor al preparar el driver; no es un flujo dinámico de membresía. | Alta dinámica, equilibrio de réplicas, descomisionado y retirada segura requieren trabajo separado. |

El escenario `placement` debe rechazar el clúster local de un solo nodo al usar el modo
estricto. Para probar dos ubicaciones físicas hace falta ejecutar Ray en al menos dos nodos
y crear cada StorageNode con `create_named_storage_node(..., ray_node_id=<id>, ...)`. El
resultado local no se presentará como evidencia de aislamiento entre máquinas.
