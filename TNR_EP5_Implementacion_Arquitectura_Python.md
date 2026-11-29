# Implementación de la arquitectura de datos de TechNova Retail

*Guía técnica de desarrollo en Python para la EP5*

La solución usa un pipeline de ingesta por fuente. Cada pipeline conserva la entrada en Bronze y publica una tabla con contrato en Silver compartido. Los procesos de publicación leen esas tablas y construyen los marts de Gold para dos dashboards. El flujo web suma una vista provisional que se actualiza durante la recepción de eventos.

## Arquitectura y componentes

```text
Fuente → Bronze → Silver → Gold → Dashboard
Eventos web → Bronze → Silver → Serving provisional → Dashboard
```

Bronze conserva originales, lotes y recepciones. Silver almacena registros tipados y deduplicados con llaves comunes. Gold contiene los resultados cerrados. Serving ofrece una interfaz estable para leer el resultado provisional o cerrado de una misma ventana.

| Componente | Implementación | Propósito |
| --- | --- | --- |
| Ingesta | Python 3.10+, CSV y JSON estándar, Pandas y openpyxl para XLSX | Lectores independientes por origen. Flask recibe el stream y un cliente HTTP lee postventa. |
| Almacenamiento | Archivos en Bronze, SQLite y SQLAlchemy en Silver y Gold | SQLite persiste tablas y vistas consultables. PyArrow exporta snapshots Parquet versionados para inspección y evidencia. |
| Consumo | SQL y Plotly Dash | Dos dashboards. Las consultas comerciales leen Gold y el tablero web lee Serving cada tres segundos. |

Para la prueba de concepto, Bronze vive en el sistema de archivos y `warehouse.sqlite` concentra Silver, Gold, Serving y las tablas de control. La base fuente `ventas_origen.sqlite` se crea con el SQL entregado y se abre aparte para extraer la venta transaccional.

## Organización del código

```text
src/tnr/ingest/       Un módulo por fuente
src/tnr/common/       Contratos, fechas, identidad y persistencia
src/tnr/gold/         Marts y cierre de ventanas
src/tnr/apps/         Receptor HTTP y dashboards
data/bronze/          Lotes y archivos originales
data/parquet/         Exportaciones versionadas de Silver y Gold
sql/                  DDL, vistas y consultas de los marts
```

Utilizar el paquete `TNR_EP5_datos_de_entrada.zip`. El XLSX docente en `referencia/` sirve para contrastar cifras. Los nombres de módulos, tablas y comandos de esta guía definen el proyecto que se debe implementar.

## Contratos y ejecución compartida

### Preparación del proyecto

1. Crear un entorno virtual Python e instalar `pandas`, `openpyxl`, `sqlalchemy`, `pyarrow`, `flask`, `requests`, `dash` y `tzdata`. Registrar las versiones probadas en `requirements.txt` y configurar `pyproject.toml` para que `pip install -e .` habilite la ejecución del paquete desde `src/`.
2. Definir `INPUT_DIR`, `BRONZE_DIR`, `PARQUET_DIR`, `WAREHOUSE_PATH`, la URL de postventa y la zona `America/Santiago`. Parametrizar fecha de corte y ventana de simulación.
3. Crear el esquema SQL con tablas de control, Silver y Gold. Habilitar `foreign_keys` por conexión donde se declaren restricciones. Usar WAL, un tiempo de espera y transacciones cortas para compartir SQLite entre el receptor y la UI. Cada relación Silver tiene un responsable lógico de escritura.
4. Exponer una interfaz común para lotes y funciones pequeñas reutilizables para tipar, validar, poner en cuarentena y persistir. Para eventos, reutilizar las mismas reglas en la ruta rápida y en el reproceso.

```text
extract(config) -> Iterable[RawRecord]
normalize(record) -> SilverRecord | Rejection
persist(records, run_id) -> LoadResult
```

### Control de cargas e idempotencia

1. Asignar `run_id` y registrar fuente, ruta o página, SHA-256, hora de ingesta, versión de esquema y recuentos. Archivar el archivo original. Para SQL, extraer una copia estable ordenada por `fila_origen`. Para HTTP, conservar el cuerpo con un `id_recepcion` independiente de `id_evento`.
2. Convertir montos a enteros CLP, llaves a texto y fechas de negocio a ISO. Almacenar timestamps de eventos en UTC con formato uniforme y convertirlos a hora local al servirlos. Preservar los valores originales en Bronze para auditoría.
3. Validar en staging. Registrar rechazos en `etl_rechazos` con `run_id`, referencia de Bronze y código de motivo. Los duplicados se cuentan como exclusiones trazables. Si los valores de negocio del mismo ID discrepan, conservar la evidencia y aplicar la regla de esa fuente antes de publicarlo.
4. Publicar Silver y el estado del lote en una transacción. Usar recarga atómica para snapshots completos y `UPSERT` o inserción idempotente para flujos incrementales. Registrar un `run_id` exitoso por combinación de fuente, huella y versión. Un reproceso solicitado puede reconstruir desde Bronze con reglas nuevas.
5. Exportar un snapshot Parquet desde las tablas publicadas y guardar su ruta en el manifiesto. Los consumidores leen la versión publicada de SQLite. Proteger Bronze y las equivalencias de identidad y publicar solo `customer_id` en los marts.

## Pipelines de ingesta comercial

### Ventas transaccionales

1. Ejecutar `ventas_db.sql` en la base fuente y leer `ventas_crudas` por `fila_origen`. El CSV ampliado con separador `;` es una entrada equivalente para el mismo pipeline. Capturar 37.971 filas en Bronze.
2. Convertir `fecha`, `cantidad`, `precio_unitario` y `costo_unitario_aplicado_clp`. Validar fecha de 2025, precio positivo y cantidad con la regla de la simulación que marca `999` como error. Mantener `pendiente` y `cancelada` como estados válidos de Silver.
3. Deduplicar `id_venta`. Si las diferencias se limitan a `observaciones`, elegir la menor `fila_origen` y contar las demás. Si cambian campos de negocio, enviar el grupo a revisión. Conservar pedidos sin identidad de cliente, marcando el vínculo como pendiente.
4. Publicar `silver_ventas` con PK `id_venta`, cantidad, precio, costo, fecha, canal, estado, `id_producto`, `id_pedido_omnicanal` y ubicación de despacho. Mantener el RUT normalizado en una relación restringida. Esperar 36.988 IDs antes de aplicar las reglas de calidad de campos.

### Productos

1. Archivar `productos_tnr_ampliados.xlsx` y leer la hoja `productos` con `pandas.read_excel` y `openpyxl`. Cargar SKU y descripciones como texto.
2. Limpiar espacios y normalizar categorías con un mapa canónico. Parsear `precio_lista` con separadores CLP. Registrar valores ausentes o no interpretables como nulos con alerta de calidad. Conservar el SKU para que siga siendo posible cruzarlo con ventas.
3. Validar unicidad de SKU, subcategoría y costo de referencia no negativo cuando existe. Publicar `silver_productos` con PK `id_producto`. Comprobar 45 SKU y seis categorías normalizadas.

### Clientes CRM

1. Archivar y leer `clientes_crm.csv` con `sep=';'` y campos de identidad como texto. Validar y normalizar RUT por módulo 11, correo en minúsculas, teléfono y los estados de consentimiento.
2. Resolver las fichas por RUT válido. Con RUT ausente, exigir que correo y teléfono apunten al mismo cliente. Enviar coincidencias contradictorias a revisión. Aplicar el consentimiento más restrictivo ante conflicto y preferir el correo verificado para contacto.
3. Persistir el mapa estable `id_crm → customer_id` y la equivalencia restringida `rut_normalizado → customer_id`. Publicar `silver_clientes` con PK `customer_id`, comuna, canal y fecha de alta, y estado de consentimiento. Comprobar los casos `CRM-D0001`, `CRM-D0002`, `CRM-D0003` y `CRM-D0005`.

## Pipelines de despacho y servicios comerciales

### Despachos

1. Archivar `despachos.csv` y extraer las 60 filas. Tipar `fecha_despacho` y validar `id_despacho`, `id_pedido_omnicanal` e `id_ubicacion_despacho`.
2. Deduplicar por `id_despacho` y publicar `silver_despachos`. Conservar cada despacho individual. En la integración, cruzar por pedido y contar referencias pendientes cuando la venta todavía no está disponible.
3. Verificar `DSP-0001` → `PED-V025409`. En Gold, la venta conserva el canal Online y la ubicación operativa es T07. Si un pedido tiene varios despachos, preagregar por pedido y usar el primero por fecha e ID como ubicación principal de la vista comercial. El detalle sigue disponible en Silver.

### Notas de crédito

1. Archivar `notas_credito.csv` y extraer 47 filas. Validar `id_nota` único, fecha ISO e importe positivo. Cargar `silver_notas_credito` con grano de una nota y conservar `id_venta_origen`.
2. En la publicación comercial, resolver la venta de origen. Verificar que la nota se emita desde la fecha de venta y que el conjunto de abonos válidos no supere su monto bruto. Evaluar los abonos en orden de fecha e ID. Registrar en control cualquier nota pendiente o rechazada para reintentar tras nuevas cargas.
3. Comprobar que `NC-0001` y `NC-0046` se agregan como dos notas de `V023142`. `NC-0047` se reporta como huérfana y su monto queda fuera del neto.

### Postventa

1. Levantar `postventa_mock.py` y consultar `GET /ordenes?page=1` con timeout. Seguir `siguiente` dentro del mismo origen hasta encontrar nulo. Archivar cada respuesta en Bronze con página, estado HTTP e instante de extracción.
2. Reintentar errores transitorios con espera acotada. Validar que las tres páginas sean coherentes con `total=30` antes de publicar el lote. Usar `id_orden` como PK. Validar estado, booleano `en_garantia` y coherencia entre fecha de apertura, cierre y estado.
3. Publicar `silver_postventa`. Vincular `id_venta` en la integración y agregar órdenes por cliente para Cliente 360. Calcular días de resolución únicamente para órdenes cerradas con ambas fechas. Validar 30 órdenes únicas al finalizar.

### Dependencias de publicación

Las ingestas de CSV, XLSX, SQL y API se pueden ejecutar de forma independiente. El publicador comercial lee una combinación trazable de lotes exitosos. Las referencias sin contraparte se auditan durante la integración y pueden resolverse en la publicación siguiente.

## Pipelines de eventos web y carril speed

### Logs históricos por lote

1. Archivar `logs_web_tnr.json` y leer el arreglo completo de 5.000 eventos. Aplanar `evento`, `usuario` y `contexto`. Validar `id_evento` y `timestamp`. Aplicar la zona declarada a timestamps históricos sin offset y registrar como incidencias las horas ambiguas o inexistentes que requieran resolución.
2. Publicar en `silver_eventos_web` con `origen='historico'` y `id_evento` único. Mantener sesión, código HTTP y latencia como nulos si no están presentes. Usar el histórico para métricas de actividad. El denominador del checkout se restringe a eventos `checkout_request` con código HTTP válido.

### Eventos web continuos

1. Crear un productor con Python que lea `eventos_web_stream.jsonl` línea a línea y haga `POST /eventos` en el orden del archivo. Mantener `timestamp` como hora de negocio. Registrar `ts_ingesta` en el servidor y usar el reloj simulado para seleccionar la ventana durante la defensa.
2. Guardar cada recepción en Bronze antes de responder y generar un `id_recepcion`. Implementar un único escritor por archivo activo. Conservar el original y un punto de reproceso. Si Silver falla, recuperar desde las recepciones sin confirmar mediante una carga idempotente.
3. Normalizar con el mismo contrato del lote. Validar `id_sesion` en eventos nuevos, código HTTP entre 100 y 599 y `latencia_ms` no negativa en `checkout_request`. Validar el formato de `evento.id_venta` en `purchase` cuando aparece. El cruce con ventas se realiza después y puede quedar pendiente.
4. Insertar por `id_evento` en `silver_eventos_web`. Los reenvíos idénticos generan una sola fila. Los ID repetidos con payload incompatible van a revisión. Publicar el cálculo provisional por minuto y dispositivo desde Silver con una vista SQL. Dash consulta la vista cada tres segundos.

### Cierre y precedencia de ventanas

1. Agrupar por `ts_evento` y dispositivo usando ventanas de un minuto con inicio inclusivo y fin exclusivo. Registrar la hora de última actualización y derivar la tasa como errores `5xx` divididos por intentos elegibles. Exponer sumas y recuentos de latencia para reagrupar promedios.
2. Para el cierre, releer Bronze hasta el corte de ingesta, aplicar las reglas compartidas y resolver `id_evento` globalmente antes de filtrar el minuto de negocio. Reemplazar ese minuto en `gold_mart_checkout_minuto` junto con su registro de cierre, versión y corte. Si llega otro evento válido después de cerrar, marcar la ventana para reproceso.
3. `serving_checkout_minuto` usa Gold para una ventana cerrada y Silver para las abiertas. La prueba del minuto de las 13:00 del 26 de diciembre arroja 5/20 tras el reenvío. El cierre con `SIM-021-R` arroja 5/21.

## Pipelines de inventario y movimientos

### Inventario inicial por lote

1. Archivar `inventario_inicial.csv` y leer sus 10 filas. Validar SKU, ubicación, `fecha_corte` y cantidades enteras. Validar `stock_fisico ≥ stock_reservado ≥ 0` y un umbral no negativo.
2. Publicar `silver_inventario` con PK compuesta por `id_producto`, `id_ubicacion` y `fecha_corte`. Derivar `stock_disponible_inicial = stock_fisico - stock_reservado` en la consulta. El snapshot representa los movimientos ya incorporados hasta el corte indicado.
3. Cruzar con `silver_productos` en la publicación y registrar SKU sin catálogo. Verificar que P001 en CD01 inicia con seis unidades disponibles.

### Movimientos continuos de inventario

1. Leer `movimientos_inventario.jsonl` en orden de llegada y pasar cada línea al consumidor de Python. Archivar las 36 recepciones en Bronze con `ts_ingesta` e `id_recepcion`.
2. Validar ID, SKU, ubicación, timestamp, tipo y delta entero distinto de cero. Confirmación de venta resta, reposición suma y ajuste admite ambos signos. Publicar `silver_movimientos_inventario` con `id_evento` único.
3. Seleccionar el último snapshot válido al corte y aplicar una vez los movimientos posteriores al snapshot y hasta el corte consultado. Un movimiento sin snapshot queda pendiente de integración. Exponer saldo provisional y alerta si el disponible es menor o igual a su umbral.
4. Reprocesar los movimientos archivados al cerrar y publicar `gold_mart_stock_ubicacion`. Con P001, `MOV-0001` deja dos disponibles, su reenvío mantiene dos y `MOV-0035` tardío produce un cierre de cinco.

### Integración en la entrega

El mart de stock tiene grano SKU × ubicación × corte. Se puede presentar como panel de Operaciones junto al checkout y conserva su propia llave, regla de corte y fuente de hechos. Esto deja dos dashboards de defensa y permite ejecutar todos los pipelines de fuente de manera independiente.

### Trazabilidad de movimientos

En el cálculo provisional y cerrado, guardar el corte del snapshot, la hora de última ingesta incorporada y el `run_id` del proceso. Un saldo negativo puede indicar un problema de datos o de oportunidad de la reposición. Mostrarlo como incidencia y conservar el saldo calculado para su revisión.

## Construcción de marts y dashboards

| Mart o vista | Grano y dependencias | Publicación y consumo |
| --- | --- | --- |
| gold_mart_ventas | Una venta confirmada. Ventas, productos, identidad, despachos y notas. | Agregar despachos por pedido y notas por venta antes de unir. Usar `fecha` como reconocimiento en la PoC. Calcular cantidad × precio y descontar notas válidas emitidas hasta el corte. |
| gold_mart_cliente_360 | Un cliente. CRM, ventas integradas y postventa por cliente. | Calcular recencia a fecha de corte, frecuencia de compras confirmadas, monto neto y preferencia de canal. Guardar los clientes sin ventas con frecuencia cero. |
| gold_mart_conciliacion_ventas | Una corrida y etapa de validación. | Registrar filas y montos en crudo, tras deduplicación, validación y ajustes. Mostrar la referencia docente por separado del escenario ampliado. |
| gold_mart_checkout_minuto | Un minuto cerrado y dispositivo. Eventos web. | Guardar intentos, errores, sesiones afectadas y latencia. `serving_checkout_minuto` aplica la precedencia sobre la vista provisional. |
| gold_mart_stock_ubicacion | Un SKU, ubicación y corte. Snapshot y movimientos. | Guardar saldo cerrado y umbral. Una vista de stock provisional puede alimentar el panel operativo durante la reproducción. |

### Reglas de publicación

1. Publicar los marts comerciales en una transacción tras validar sus dependencias. Registrar fecha de negocio, versión de reglas y los `run_id` leídos. Una nueva ejecución para el mismo corte reemplaza la publicación correspondiente.
2. Verificar granularidad y llaves únicas después de los cruces. Auditar el monto bruto, las notas aplicadas y la venta neta. Las ventas sin cliente vinculado se mantienen en el total comercial.
3. Filtrar montos por el corte elegido. La ficha docente de CLP 48.500 millones es una referencia de la simulación original. Las ampliaciones incorporan estados y notas sintéticas, por lo que el escenario final tiene su propia conciliación.
4. En el dashboard web, obtener la tasa global sumando errores e intentos antes de dividir. Para sesiones únicas en varios minutos o dispositivos, calcular `COUNT(DISTINCT id_sesion)` en el intervalo seleccionado. Publicar el estado de la ventana y su hora de actualización.

### Consultas de los dashboards

El dashboard comercial presenta la cascada de conciliación, ventas por canal y modalidad y un perfil por `customer_id`. El dashboard operativo muestra intentos, tasa de error, sesiones afectadas y latencia. Los lectores abren conexiones de consulta y aíslan la visualización de las escrituras.

## Orden de desarrollo y pruebas de aceptación

### Secuencia de implementación

1. Crear el entorno y los contratos comunes. Implementar las tablas de control y SQLite. Ejecutar ventas y productos hasta `gold_mart_ventas` con una primera consulta de prueba.
2. Agregar CRM, despachos, notas de crédito y postventa. Publicar Cliente 360 y conciliación. Probar dependencias incompletas, ventas anónimas y reejecución de lotes.
3. Implementar el lote web histórico, el receptor y la vista provisional. Reproducir el JSONL, validar la deduplicación y construir el cierre de una ventana desde Bronze.
4. Implementar snapshot y movimientos de inventario. Comprobar el saldo provisional y cerrado. Conectar los dos dashboards a sus vistas o marts y guardar evidencias de ejecución.

### Comandos de referencia para el proyecto

```bash
python -m tnr init
python -m tnr ingest ventas --input sql
python -m tnr ingest productos
python -m tnr publish comercial --corte 2025-12-31
python -m tnr serve web
python -m tnr replay web --file eventos_web_stream.jsonl
python -m tnr close web --minuto 2025-12-26T13:00:00-03:00
```

La CLI debe exponer `ingest` para `ventas`, `productos`, `clientes`, `despachos`, `notas_credito`, `postventa`, `inventario`, `movimientos_inventario`, `web_historico` y `web_stream`. Las cargas continuas pueden operar mediante `serve` o `replay`, invocando el mismo módulo de ingesta.

### Evidencias verificables

| Prueba | Resultado esperado |
| --- | --- |
| Ventas y CRM | 37.971 recepciones de ventas y 36.988 ID antes del filtro de calidad. Reejecutar un lote conserva las claves y montos de Silver. Los casos de identidad contradicha quedan trazados. |
| Integración | La venta V025409 aparece una vez con canal Online y retiro preparado por T07. Dos notas aplicadas a V023142 y una nota huérfana reportada. |
| Checkout y stock | Checkout 25% provisional, 23,81% al cierre. Stock P001 en CD01 cambia de 6 a 2 y cierra en 5. Cada reenvío queda en Bronze sin duplicar el hecho en Silver. |

Guardar consultas SQL, recuentos de control, capturas de los dos dashboards y los `run_id` de la defensa. El criterio funcional es poder rastrear una cifra publicada hasta el dato recibido y repetir la ejecución con el mismo resultado para el mismo corte.

Referencias del proyecto. Caso TechNova Retail 360, pauta EP5 de DAY1102, informe previo de arquitectura `body.tex` y paquete `TNR_EP5_datos_de_entrada.zip`.
