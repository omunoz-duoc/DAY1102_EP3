# Simulador de orígenes TechNova Retail 2026

La fase 2 implementa el origen canónico y su log de cambios. La ingesta hacia Silver y la publicación efectiva para Speed pertenecen a fases posteriores.

El escenario base apunta a **40.000 ventas confirmadas** entre el **1 de enero y el 28 de noviembre de 2026**, ambos inclusive. El origen simulado será un SQLite independiente. El simulador define el estado de negocio y sus entregas. El pipeline comercial adquiere, valida, conserva Bronze y publica Silver. Los archivos y el baseline de 2025 permanecen como referencia inmutable.

- [Contratos, identidad, reservas y entregas](CONTRATOS.md).
- [Configuración base](config/base.json) y [escenarios independientes](config/escenarios.json).

## Ejecutar el origen local

Desde la raíz del repositorio, con Python 3.10 o superior y datos de zona horaria IANA disponibles. En Windows se puede usar el entorno del baseline, que ya incluye `tzdata`. `$BaselineDb` debe apuntar al warehouse validado, cerrado y con el corte comercial 2025-12-31. La CLI lo abre en modo de solo lectura y toma únicamente el perfil comercial, los maestros y los IDs internos resueltos.

```powershell
$BaselineDb = 'ruta/al/warehouse.sqlite'
python -B -m simulador --baseline-db $BaselineDb --output simulador/.salidas/piloto --smoke
python -B -m simulador --baseline-db $BaselineDb --output simulador/.salidas/base
python -B -m simulador --baseline-db $BaselineDb --output simulador/.salidas/base-replay
python -B -m unittest discover -s simulador/tests -v
```

La salida debe ser un directorio nuevo bajo `simulador/.salidas/` o fuera del repositorio. Cada corrida publica `origen.sqlite` y `manifiesto.json` después de validar y confirmar la carga. La CLI rechaza destinos existentes. Dos corridas equivalentes se comprueban con `estado_sha256_logico`, `tablas_sha256_logico` y `entrega_id`. El manifiesto también incluye la huella física de SQLite para comprobar la integridad del archivo.

El piloto conserva el calendario completo con 720 ventas confirmadas y reduce la cohorte a una muestra de hasta 80 clientes existentes y 20 altas. La base usa todas las identidades resueltas disponibles. La tabla restringida de trabajo `identidad_cliente` conserva su correspondencia con el ID interno 2025. Para las altas solo se asigna una llave opaca en origen. La asignación de un ID interno a las altas corresponderá al pipeline. El SQLite de origen y su mapa se mantienen en el entorno aislado.

La CLI admite `--scenario crecimiento`, `cambio_canal`, `inactividad` o `alto_volumen` con salidas separadas. Los escenarios de entrega permanecen como configuración para la fase correspondiente y se rechazan explícitamente en esta CLI. La vista SQL `compras_online_speed` prepara la proyección acordada. La exportación y la coordinación de su consumo quedan pendientes.

### Módulos

| Archivo | Responsabilidad |
|---|---|
| `__main__.py` | CLI, configuración y límites de salida. |
| `reference.py` | Huellas y llaves crudas, perfil y maestros del warehouse 2025. |
| `generation.py` | Calendario, cohortes, hechos, reservas y revisiones canónicas. |
| `schema.sql` y `storage.py` | Persistencia SQLite, registro de cambios, preparación de compras Speed y manifiesto. |
| `validation.py` | Validaciones dentro de la transacción antes de publicar. |
| `tests/test_simulador.py` | Pruebas locales de integridad, replay, identidad, capacidad y recuperación de una publicación fallida. |

## Silver lógica unificada

La entidad lógica `silver_int_ventas` tiene una fila vigente por `id_venta` para cualquier año e incluye `fecha_negocio`, `origen_datos`, llave de cliente resuelta cuando exista, atributos comerciales y linaje. Pedidos, despachos, notas, postventa y clientes siguen la misma regla de independencia del año. El año se deriva de la fecha para filtros y, si se necesita, para partición física. La unicidad de negocio es global.

| Alternativa | Uso y condición |
|---|---|
| Vista lógica sobre 2025 y staging Silver 2026 aislado | Transición recomendada para desarrollar y verificar la ingesta. Proyecciones explícitas y `UNION ALL` solo tras probar disyunción de IDs. La vista cliente une por identidad persistente y conserva una sola entidad por cliente. Los nombres físicos describen su función de transición, no un esquema anual. |
| Tablas Silver canónicas únicas y vistas de consumo | Arquitectura objetivo. Sembrar una vez el estado 2025 en un destino nuevo, conservar linaje y restringir los UPSERT del simulador al origen que le corresponde. Comparar conteos, huellas y montos de 2025 antes de exponer la nueva entidad. |
| Escribir 2026 directamente en las tablas actuales | Se difiere hasta que todos los escritores estén acotados y se acuerde el cambio de lectura. Los snapshots actuales de ventas, CRM, catálogo y postventa pueden reemplazar tablas enteras. |

El aislamiento debe ser operativo, además de lógico. Usar un warehouse de validación distinto, una lista explícita de tablas destino y una comprobación de procedencia por fila. La CLI de snapshots actual seguirá fuera de la ruta de 2026. Una actualización de 2026 jamás puede cambiar una fila 2025, incluso si se recibe una llave ya ocupada. Los marts registran el rango de negocio y el corte de disponibilidad, en lugar de inferir un año de la fecha de publicación.

## Coordinación con Speed

| Alternativa sin modificar Speed | Comportamiento y decisión |
|---|---|
| Vista comercial de compras contra la Silver lógica | Recomendada para la transición. Speed conserva sus tablas y su vista. El cruce comercial encuentra ventas de ambos períodos. La vista web actual seguirá mostrando una compra 2026 como pendiente mientras el ID no esté en `silver_ventas`. |
| Warehouse de integración aislado, con `silver_ventas` poblada con ambos períodos | Permite verificar la vista web actual con sus dependencias intactas. Requiere que el otro desarrollador apunte la instancia de prueba al mismo warehouse y que la tabla la publique solo el carril comercial. |
| Exponer la tabla Silver canónica como `silver_ventas` | Alternativa de migración al objetivo. Mantiene el nombre y las columnas leídas por Speed, sin editar sus módulos ni SQL. Requiere validar dependencias, retirar o acotar escritores snapshot y acordar un cambio coordinado de ambiente. |

Antes de la prueba conjunta, ambos responsables acuerdan la versión del manifiesto, el namespace de eventos y sesiones, el subset de compras Online, el reloj local y los cortes, el warehouse de integración y la vista que se usará para medir vínculos. Speed conserva la propiedad de las escrituras web. Comercial conserva la propiedad de ventas e identidad. Validar el estado pendiente cuando una compra web se procesa antes de que su venta esté visible.

## Calibración del escenario base

El perfil aceptado aporta **36.641 ventas confirmadas en 2025**, de las cuales **31.843** pertenecen a enero–noviembre. Ese tramo contiene **308 fechas observadas**. La extensión tiene **332 fechas**, de modo que 40.000 ventas equivalen a un aumento de volumen de 25,6% frente al tramo observado y a un aumento de aproximadamente **16,5% por día de cobertura**. Son supuestos de simulación, no una proyección comercial.

| Señal | Referencia 2025 | Supuesto base 2026 |
|---|---|---|
| Volumen y estacionalidad | 103,39 ventas confirmadas/día en enero–noviembre, con meses de 28 días observados | Objetivo 120,48/día. Asignar pesos a los meses por intensidad diaria observada × días incluidos en 2026. Permitir variación diaria y de mezcla dentro de bandas. |
| Canal Online | 12.337 de 36.641 ventas, 33,67% | Objetivo 35%, banda 31–39%. Modificar probabilidades dentro de tienda y categoría. T18 continúa Online exclusivamente. |
| Categoría | Cuotas anuales entre 10,01% y 22,99% según categoría | Usar las cuotas de referencia como centro. Tolerancia de 3 puntos porcentuales por categoría. |
| Venta anónima | 1.849 de 36.641, 5,05% | Objetivo 5%, banda 3–8%. |
| Clientes | 2.501 identidades en el baseline y 2.500 con compra confirmada | 800 altas nuevas como supuesto de calibración. 20% de la cohorte elegible preexistente inactiva todo el período. Al menos 65% de los clientes con compra repiten. Las altas tardías pueden quedar sin compra. |
| Despachos, notas y postventa | Extractos de 60, 47 y 30 filas, con alcances diferentes | Metas de simulación de 0,20%, 0,15% y 0,10% sobre confirmadas. Son densidades de estos extractos sintéticos, no estimaciones de tasas operativas reales. |

Usar perfiles agregados de precio, costo y cantidad por SKU. En segmentos pequeños, usar agregados de categoría como respaldo. Contemplar variación de volumen, mezcla y clientes por mes. Las anomalías de entrega se aplican después del estado válido y no cambian sus cuotas. El escenario base no usa clima, tendencias ni eventos externos como explicación causal.

Los objetivos y bandas se expresan como enteros o puntos básicos. En la composición de configuración, se elige un solo escenario y se aplican sus overrides a la base por clave. Los objetos se fusionan y los valores escalares y listas se reemplazan. El nombre del escenario identifica el manifiesto resultante. Los escenarios de negocio se materializan de forma aislada. Los escenarios de entrega comparten el estado canónico base y usan secuencias y cursores independientes.

Publicar dos coberturas explícitas. La ventana 2026 utiliza los 332 días válidos e incluye los días 29–31 que correspondan. El panel interanual usa **308 fechas por año**, los días 1–28 de enero a noviembre. Un día observado con cero transacciones y un día fuera de cobertura tienen estados distintos. Para comparar tasas, usar el mismo corte de disponibilidad cuando la pregunta lo requiera.

## Pruebas y criterios de aceptación para próximas fases

| Área | Criterio verificable |
|---|---|
| Histórico e integridad | Hashes de todos los archivos 2025 intactos. Huellas de sus filas y montos iguales antes y después de cualquier full, backfill o incremental 2026. Cero llaves canónicas duplicadas, referencias inválidas o cruces de procedencia no autorizados. |
| Reserva e identidad | Validar colisiones contra datos y referencias crudas, además del registro de reservas. Validar formato, agotamiento y límites inclusivos. Repetir altas y recuperaciones con el mismo registro de identidad produce un único `customer_id` por cliente. |
| Reproducibilidad | Igual semilla, perfil, versión y configuración producen los mismos hashes lógicos. Cambiar solo el perfil de entrega conserva el hash del estado canónico. |
| Cobertura y plausibilidad | Calendario de 332 fechas consecutivas, 308 pares comparables, fin inclusivo 28 de noviembre. Verificar que las fechas 29–31 válidas tienen cobertura y que las transacciones quedan en la ventana. Base dentro de bandas y coherencia explícita por canal, SKU, tienda y cliente. |
| Incremental y recuperación | Full e incremental convergen para el mismo límite de disponibilidad. Empates temporales, cambios atrasados, correcciones, reenvíos y caída antes o después del commit conservan cursor y unicidad. Backfill no cambia el cursor operativo. |
| Compatibilidad | Verificar tipos y formatos contra contratos vigentes. Ningún paso 2026 llama a persistencia snapshot de 2025. Los joins conservan montos y granularidad, incluso con despachos múltiples. Speed usa el payload actual y puede cruzar ID de venta en la vista comercial. |

## Decisiones pendientes

1. Registrar formalmente la reserva con el equipo y definir si algún escenario compartirá warehouse. Los rangos de prueba predeterminados se reutilizan en corridas aisladas.
2. Aprobar el baseline exacto del puente de identidad y el responsable de su registro durable, incluido el procedimiento de recuperación.
3. Elegir la alternativa de integración Speed para la primera prueba conjunta, su namespace y la visibilidad esperada de las compras.
4. Ratificar las bandas propuestas y las cuotas de extractos secundarios. Son parámetros ajustables de diseño.
5. Antes de generar, autorizar la ruta local del SQLite de origen y las exportaciones. La base propuesta usa la biblioteca estándar de Python y una fuente IANA de zona horaria versionada. En Windows se puede reutilizar la dependencia `tzdata` del proyecto.
