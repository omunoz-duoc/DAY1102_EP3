# Contratos del origen simulado TNR 2026

Versión propuesta `1.0.0`. Los intervalos de identificadores son inclusivos. Los campos son obligatorios salvo indicación. Los identificadores son texto ASCII, se comparan en mayúsculas en los dominios heredados y conservan los ceros iniciales.

## Reservas de identificadores

El perfil se hizo sobre los archivos de entrada del árbol en `19f8f1a`. El CSV y el SQL de ventas contienen 37.971 filas y coinciden en los sets de venta, pedido, producto, tienda y ubicación de despacho. La hoja `1_Ventas_Crudo` del libro docente contiene los mismos 36.988 IDs de venta. El catálogo operativo y docente coinciden en sus 45 SKU. También se revisaron las llaves y referencias de CRM, despachos, notas, postventa, inventario, movimientos y eventos web. El registro de exclusión toma IDs emitidos y referenciados en crudo, independientemente del resultado de validación.

| Dominio | Ocupación observada en 2025 | Capacidad y reserva provisional |
|---|---|---|
| Venta `Vdddddd` | 36.988 IDs `V000001`–`V036988`. Adicionalmente, la nota huérfana referencia `V999999`. | 963.010 sufijos positivos libres después de bloquear los 36.989 IDs. Reserva `V100000`–`V299999`, **200.000 IDs**, con cero coincidencias observadas. |
| Pedido `PED-Vdddddd` | 36.988 pedidos distintos. Las 60 referencias de despacho están dentro de este conjunto. | Reutilizar el sufijo reservado de venta. Primer alcance con una venta por pedido, **200.000 pares posibles**. |
| Despacho `DSP-dddd` | 60 IDs `DSP-0001`–`DSP-0060`. | 9.939 sufijos positivos libres. Reserva `DSP-1000`–`DSP-9999`, **9.000 IDs**. |
| Nota `NC-dddd` | 47 IDs `NC-0001`–`NC-0047`. | 9.952 sufijos positivos libres. Reserva `NC-1000`–`NC-9999`, **9.000 IDs**. |
| Postventa `ST-dddd` | 30 IDs `ST-0001`–`ST-0030` entre las tres páginas. | 9.969 sufijos positivos libres. Reserva `ST-1000`–`ST-9999`, **9.000 IDs**. |
| Ficha CRM heredada | 2.500 IDs `CRM-00001`–`CRM-02500` y 30 con prefijo `CRM-D`. | El validador permite una letra opcional y 4 o 5 dígitos. Reservar `CRM-S10000`–`CRM-S29999` para nuevas fichas si se requiere exportación compatible, **20.000 IDs**. El prefijo no tiene ocupación observada. |
| SKU y ubicaciones | `P001`–`P045`, `T01`–`T18`, `CD01`. | Reutilizar los maestros de referencia. El alcance base no asigna códigos nuevos en estos dominios. |
| Evento y sesión web | 5.000 `E...` en histórico, 77 IDs `SIM-...` y 22 sesiones `SIM-SES-...` en la muestra. | Proponer `TNRS26-<namespace>-EV-<secuencia>` y `TNRS26-<namespace>-SES-<secuencia>`. Coordinar con Speed un namespace por dataset y escenario de entrega. |

`d` representa un dígito. La capacidad numérica excluye el sufijo todo cero. Cada reserva debe contrastarse contra el crudo y contra las asignaciones ya registradas antes de generar. La secuencia por entidad se asigna por orden lógico estable, sin reutilizar IDs eliminados ni reciclarlos después de un replay. Un registro de asignación vincula `dataset_id`, entidad y rango. El escenario base y alto volumen pueden reutilizar rangos en warehouses separados. Para coexistir requieren subrangos disjuntos y una nueva comprobación de capacidad.

## Entidades del estado canónico

Campos comunes de registros versionados: `dataset_id`, `origen_datos = sintetico_2026`, `revision` (entero positivo), `created_at` y `updated_at` (ISO 8601 UTC con milisegundos fijos). `created_at <= updated_at` y `created_at` es inmutable por llave. Los hechos conservan fecha de negocio local como `YYYY-MM-DD`. La zona se fija en `America/Santiago`. Los importes CLP y las cantidades se expresan como enteros.

| Entidad | Llave y campos de negocio mínimos | Restricciones canónicas |
|---|---|---|
| Cliente | `customer_source_id`, `fecha_alta`, `tipo_cohorte`, `estado`. `id_crm` opcional como referencia de ficha. | Una identidad de origen estable por cliente. Estado y actividad se pueden modificar sin reasignar su identidad. |
| Producto | `id_producto`, categoría, subcategoría, marca opcional, costo de referencia opcional | Maestro de referencia congelado para la corrida. Se registra su versión o huella. |
| Ubicación | `id_ubicacion`, tipo, etiqueta | Tienda, virtual o logística. El origen simulado reutiliza los códigos existentes. |
| Pedido | `id_pedido_omnicanal`, `customer_source_id` opcional, `ts_pedido_utc`, `canal`, `modalidad_entrega` | Un cliente identificado debe existir y estar dado de alta al momento del pedido. Canal y modalidad concuerdan con la venta. |
| Venta | `id_venta`, `id_pedido_omnicanal`, `id_producto`, `id_tienda`, `fecha`, `estado_venta`, `cantidad`, `precio_unitario_clp`, `costo_unitario_clp`, `ts_confirmacion_utc` opcional | Un pedido y un SKU por fila. `cantidad > 0`, precio positivo y costo no negativo. Estados `confirmada`, `pendiente` y `cancelada`. Una confirmada tiene timestamp de confirmación dentro de su fecha local. |
| Despacho | `id_despacho`, `id_pedido_omnicanal`, `id_ubicacion_despacho`, `fecha_despacho` | Pedido existente y fecha no anterior a la elegibilidad de despacho. La proyección compatible conserva la llave de pedido. |
| Nota de crédito | `id_nota`, `id_venta_origen`, `fecha_emision`, `monto_clp` | Venta confirmada, fecha no anterior a venta y suma de notas válidas como máximo igual al bruto de la venta. |
| Postventa | `id_orden`, `id_venta`, `fecha_apertura`, `fecha_cierre` opcional, `estado`, `en_garantia` booleano | Venta existente. Estados `recibida`, `en_reparacion` y `cerrada`. Solo una cerrada tiene fecha de cierre, igual o posterior a apertura. |

El primer alcance vincula hechos secundarios a ventas del mismo dataset. Producto y ubicación se referencian por su ID de maestro. El consumidor valida las reglas de negocio antes de fusionar. Los CSV, JSON o vistas de compatibilidad serán proyecciones de estos contratos y no entrarán por los escritores snapshot existentes.

Los objetivos de venta por estado aplican a la versión vigente al corte. Las transiciones `pendiente → confirmada` y `pendiente → cancelada` reutilizan la llave y se cuentan una vez según su estado final. La fecha de una venta confirmada corresponde a la fecha local de confirmación. El cierre de postventa conserva su llave y registra una revisión, con operaciones posteriores al corte fuera del estado visible de la corrida base.

## Identidad persistente

El pipeline comercial mantiene un registro restringido `(sistema_origen, customer_source_id) → customer_id`, con llave primaria compuesta, fecha de asignación, tipo de vínculo y versión del insumo autorizado. `customer_id` usa el dominio interno vigente. Dentro de la fuente canónica del simulador, un cliente tiene una sola llave opaca. Diferentes sistemas pueden referenciar al mismo cliente mediante puentes autorizados.

- **Cliente conocido:** sembrar una asociación a partir de un snapshot versionado de identidades internas resueltas de 2025, con llave opaca estable asignada una vez por cliente. Fijar el snapshot por hash y excluir identidades en revisión de la población conocida hasta resolverlas. El simulador recibe solo llaves opacas y atributos permitidos. No necesita datos de contacto ni identificadores personales.
- **Alta:** el simulador asigna una llave opaca reproducible dentro de su namespace, por ejemplo por ordinal estable de alta. El pipeline inserta el puente y asigna un `customer_id` libre en una transacción protegida por restricciones únicas. Recuperar una alta existente devuelve su mismo ID. `CRM-S...` representa una ficha opcional. La llave de identidad es `customer_source_id`.
- **Recuperación y continuidad:** conservar el registro y la secuencia de asignación como insumos persistentes. Recuperar una corrida desde un snapshot de ese registro o del journal de asignaciones. Si se reconstruye desde cero, aplicar el mismo orden de altas sobre el mismo snapshot y reserva. Fallar ante dos mapeos incompatibles para la misma llave. Una desactivación cambia atributos, no el puente. Las ventas anónimas conservan una referencia nula.

## Registro de cambios y watermark

El origen SQLite conserva réplicas vigentes y revisiones canónicas. El flujo de entrega expone una secuencia append-only por `(dataset_id, stream_id)`. En el caso base, la visibilidad del estado y el alta del cambio se registran en una transacción del origen. Los escenarios de entrega utilizan su propio `stream_id` y pueden retrasar, repetir o alterar una entrega, dejando intacta la revisión canónica. `stream_id` separa los escenarios. `entrega_id` identifica un lote adquirido.

| Campo del log | Contrato |
|---|---|
| `change_seq` | Entero positivo creciente, único en el flujo. Su orden corresponde a visibilidad. Admite huecos. Un cambio ya visible es inmutable. |
| `published_at` | Timestamp UTC de visibilidad. Orden no decreciente por secuencia. Puede repetirse. |
| `entity_type`, `entity_key`, `revision` | Tipo, llave y versión de negocio. Una entrega repetida puede replicar la misma revisión con otro `change_seq`. |
| `op` | `UPSERT` con estado completo, o `TOMBSTONE` con identidad, vigencia y procedencia para bajas explícitas habilitadas. |
| `payload`, `payload_sha256` | Contenido recibido y huella de su representación canónica. Serializar JSON UTF-8 sin BOM ni espacios superfluos, claves en orden estable, texto NFC y números enteros donde corresponda. Versionar el método. Excluir metadatos de transporte. |

Para un flujo conjunto, el corte abarca todas las entidades. El orden del log permite descubrir dependencias tardías. Un piloto con flujos separados conserva un cursor por flujo y aplica una política de dependencias entre ellos. El full lee snapshot y máximo `change_seq` en la misma vista consistente. El incremental lee `(desde_exclusivo, hasta_inclusivo]`, incluyendo límites y no solo los registros recibidos. El consumidor nunca infiere un nuevo cursor del máximo de una página parcial. Para aplicar un lote, conserva Bronze y registra en una transacción los resultados Silver, disposiciones y cursor, con comprobación del cursor previo para impedir avances concurrentes incompatibles. El backfill y el replay acotado conservan el cursor operativo.

Revisión superior válida actualiza. Misma revisión y huella idéntica se registra como reenvío. Misma revisión y huella diferente se envía a revisión. Revisión inferior no pisa el estado vigente. Una FK pendiente se conserva en control y se resuelve cuando llegue el padre. Solo se confirma el cursor si el contenido acordado está íntegro y cada recepción tiene una disposición durable. Un lote corrupto o un rango incompleto no se confirma.

## Manifiesto de entrega

Campos mínimos:

- `manifest_version`, `contract_version`, `dataset_id`, `stream_id`, `entrega_id`, `modo` y `origen_datos`.
- `scenario_id`, `simulator_version`, `seed`, versión de Python y de la base de zonas horarias, `config_sha256`, `profile_sha256` y huellas de las versiones de maestros y mapa autorizado cuando apliquen.
- Fecha de negocio inicial y final inclusivas, zona horaria, corte de disponibilidad exclusivo en UTC, `change_seq_desde_exclusivo` y `change_seq_hasta_inclusivo`. El full declara su watermark de arranque. El backfill declara su ventana y corte sin avanzar ese watermark.
- Inventario de archivos con nombre o ruta relativa, formato, tamaño, SHA-256 de bytes y número de registros. Registrar recuentos por entidad y operación, y huella lógica del estado cuando se entregue un snapshot.

`entrega_id` identifica la entrega lógica. Un reenvío de los mismos archivos conserva su identidad. Las recepciones usan identificadores separados. El manifiesto de expectativas de inyección queda accesible a las pruebas y fuera de la entrada de Silver.

## Intercambio con Speed

Publicar un manifiesto desde la misma vista consistente de origen, con una fila por venta Online confirmada y visible al corte. Metadatos: `contract_version`, `dataset_id`, `stream_id`, namespace acordado, zona horaria, corte de disponibilidad, número de ventas y SHA-256. Campos por fila: `id_venta`, `id_pedido_omnicanal`, `id_producto`, `canal`, `id_tienda`, `fecha_negocio` y `ts_confirmacion_utc`. Un identificador opaco de sesión de demostración es opcional. La identidad del cliente se resuelve por la venta en la Silver comercial.

El payload web existente puede transportar el ID de venta en `evento.id_venta`, la sesión en `id_sesion` y el SKU de navegación en `evento.pagina`. Speed decide qué compras elegibles emite, el orden de los eventos de sesión y su cobertura. Debe conservar el namespace, distinguir reenvíos de compras reales y evitar duplicar importes al validar. La condición de aceptación es una referencia válida por compra emitida y coincidencia de SKU y fecha local cuando exista navegación asociada. El recorrido de integración debe ejercitar también la visibilidad tardía de la venta. Los nombres, esquemas y escrituras propios de Speed se conservan.
