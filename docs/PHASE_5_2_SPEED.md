# Fase 5.2 · Integración digital con el pipeline Speed

**Estado:** implementada el 29-11-2026 sobre copias aisladas; el commit funcional queda pendiente de revisión. Evidencias en `../DAY1102_EP3-evidencias/fase-5.2-2026-11-29-090bff7/`.
**Base:** `feature/commercial-intelligence` en `41b059b`, que ya incluye la sincronización con `origin/main` (`9797ad7`).

## 1. Objetivo

Vincular la actividad digital registrada por Speed con la Silver comercial unificada 2025–2026, para Customer 360. Las garantías son cuatro:

- Ningún objeto de Speed se modifica.
- Los importes se toman siempre de `vw_int_ventas` y nunca se duplican.
- Cada población de eventos se identifica con su origen y cobertura.
- Las métricas que requieren coincidencia válida excluyen las discrepancias, sin ocultarlas de la auditoría.

## 2. Hallazgos que condicionan el diseño

| Hallazgo (datos reales) | Consecuencia |
|---|---|
| Speed es dueño de `silver_eventos_web`, `stream_recepciones`, `ctl_ventanas_web`, `gold_mart_checkout_minuto`, `gold_checkout_sesiones`, el receptor, el productor, `tnr simulate web`, los dashboards y el despliegue. | La integración se hace por contrato, por el receptor y con lectura. |
| `vw_purchase_web_venta` (Speed) cruza solo contra `silver_ventas`, es decir, 2025. | Conciliación propia contra `vw_int_ventas`; la vista de Speed no se modifica. |
| `tnr simulate web` emite solo `checkout_request` con el reloj actual e IDs `LIVE-<uuid>` no deterministas. | No cubre compras 2026. Su cliente HTTP (`http_post`, `enviar`) es reutilizable. |
| `checkout_request` alimenta las métricas operacionales: provisional, cierre y serving. | El emisor comercial **no emite `checkout_request`**. |
| Los IDs de venta 2026 (`V100000`–`V140099`) cumplen el formato `V\d{6}` que valida Speed. | No hace falta cambiar el contrato de eventos. |
| 2026: 14.000 ventas Online confirmadas, todas con `ts_confirmacion_utc`. | El manifiesto es solo de 2026. |
| Histórico web 2025: 5.000 eventos, 0 con `id_sesion` o `id_venta`. 3.037 (60,7 %) tienen identidad determinista por RUT restringido → `ident_rut_customer`, que cubre 1.762 clientes sin ambigüedad. 1.963 son anónimos. 868 tienen un SKU verificable (`/producto/Pxxx` presente en el catálogo). | Integración **agregada** por cliente, limitada a actividad e intereses. |

## 3. Poblaciones de eventos (nunca se mezclan sin etiqueta)

Cada hecho derivado lleva `poblacion` y `cobertura`. Las métricas se calculan por población, y cualquier total combinado declara qué poblaciones suma.

| `poblacion` | Origen | Identificación | Usos permitidos | Usos prohibidos |
|---|---|---|---|---|
| `historico_2025_identificado` | `silver_eventos_web` con `origen='historico'` y RUT → `customer_id` determinista | `customer_id` (sin sesión ni venta) | Actividad digital por cliente; frecuencia de eventos por tipo y mes; intereses por SKU o categoría verificables | Conversión, sesiones, embudos, atribución de ingresos y vínculo de `purchase` con ventas |
| `historico_2025_anonimo` | Histórico sin RUT válido | Ninguna | Solo totales agregados de actividad, sin cliente | Todo uso por cliente |
| `compra_digital_2026` | Eventos `TNR26-` de tipo `purchase` conciliados contra `vw_int_ventas` | `id_venta` → `customer_id` | Compras digitales vinculadas, coincidencias de SKU y fecha, latencia de visibilidad | Montos tomados del evento |
| `demo_sintetica` | Navegación `TNR26-` (`page_view`, `add_to_cart`) emitida por el emisor de demostración | `id_sesion` sintética | Pruebas de integración y demostración de sesiones | Presentarla como comportamiento real |
| `operacional_speed` | `SIM-`, `LIVE-` y `checkout_request` | Sesión técnica | No se consume en Customer 360; pertenece a las métricas de Speed | Cualquier uso comercial |

Las compras 2026 son sintéticas como las ventas que las respaldan. La etiqueta `compra_digital_2026` indica que el vínculo es verificable, no que los datos sean reales.

## 4. Contrato de intercambio v1 (manifiesto)

- **Alcance:** ventas 2026 con canal Online, estado confirmada y visibles al corte. Sale de `vw_int_ventas` y `silver_int_estado` (`ts_confirmacion_utc`).
- **Metadatos:** `contract_version` (`tnr-speed-compras.v1`), `dataset_id` (`tnr-sintetico-2026-v1`), `stream_id` y `namespace` (a coordinar), `zona_horaria` (America/Santiago), `corte_disponibilidad`, `watermark_comercial`, `n_ventas`, `sha256` y `entrega_id`.
  - `entrega_id` es la huella del contenido: un reenvío conserva su identidad y un corte nuevo crea otra entrega.
- **Filas:** `id_venta`, `id_pedido_omnicanal`, `id_producto`, `canal`, `id_tienda`, `fecha_negocio` y `ts_confirmacion_utc`.
- **Excluidos:** `customer_id`, montos y cualquier dato personal.
- **Formato:** `ventas.parquet` + `manifiesto.json` en `simulador/.salidas/<copia>/intercambio/speed/<stream_id>/<entrega_id>/`, ignorado por Git.
- **Compatibilidad:** los cambios que no rompen agregan columnas opcionales; cualquier otro cambio exige `v2`.

## 5. Emisor determinista de demostración (solo `tests/` y fixtures)

- Lee el manifiesto y una semilla, y genera sesiones deterministas: `page_view` del SKU (`/producto/<id_producto>`), `add_to_cart` y `purchase` con `evento.id_venta`.
- **Nunca emite `checkout_request`.**
- **IDs:** `TNR26-EVT-<hash(semilla, id_venta, paso)>` y `TNR26-SES-<hash(semilla, id_venta)>`. Son estables entre ejecuciones; el prefijo está pendiente de coordinación con Speed.
- **Timestamps:** usa la hora de negocio coherente con `ts_confirmacion_utc`, no el reloj actual, así que no cae en la ventana en vivo de Operaciones.
- **Envío:** con `http_post` y `enviar()` de Speed, sin modificarlos, al receptor de Speed ejecutado en proceso y solo sobre copias aisladas del warehouse (`simulador/.salidas/spd-f52`).
- **Casos programados:**
  - reenvío idéntico, que queda como `duplicada` en Speed;
  - dos `purchase` para la misma venta;
  - SKU que no coincide;
  - fecha local que no coincide;
  - venta cancelada o pendiente;
  - `id_venta` inexistente;
  - compra de una venta aún no visible (visibilidad tardía);
  - `purchase` sin `id_venta`.
- **Volumen:** configurable, con una muestra por defecto (por ejemplo, 300 ventas).

## 6. Conciliación compra web ↔ venta (migración 006, objetos propios)

### Objetos

| Objeto | Contenido |
|---|---|
| `int_web_compra` | Estado vigente por evento `purchase` (PK `id_evento`): `id_venta`, `poblacion`, `estado`, banderas y `run_id`. |
| `int_web_compra_hist` | Transiciones append-only (estado anterior → nuevo, `ts`, `run_id`). |
| `int_web_conciliacion_runs` | Corte, watermark comercial, conteos y umbral de pendientes. |
| `vw_int_web_compra_valida` | Compras con estado `vinculada` y las tres banderas en verdadero. |
| `vw_int_cliente_digital` | Agregado por `customer_id` y `poblacion` (sección 7). |

### Estados

| Estado | Condición |
|---|---|
| `vinculada` | La venta existe en `vw_int_ventas`, es Online, confirmada y visible al corte. |
| `pendiente` | La venta aún no es visible. Se reevalúa en cada conciliación. |
| `invalida` | La venta existe pero no es Online o no está confirmada. |
| `duplicada` | Hay otra compra web para la misma `id_venta`. Se conserva la primera por (`ts_evento`, `id_evento`). |
| `sin_referencia` | `purchase` sin `id_venta`, como en el histórico 2025. |

### Banderas (auditables y que no impiden el vínculo)

- `sku_coincide`: hay un `page_view` previo en la misma sesión cuya página es `/producto/<id_producto>`. Si no hubo navegación, el valor es NULL.
- `fecha_coincide`: la fecha local America/Santiago del evento, calculada con la regla `parse_ts` de Speed, coincide con `fecha_negocio`.
- `orden_temporal_ok`: `ts_evento` cae en la ventana configurada respecto de `ts_confirmacion_utc` (por defecto ±24 h).

### Reglas

- **Métricas de compra digital válida:** solo `vw_int_web_compra_valida`. Las discrepancias quedan visibles en `int_web_compra` y en la auditoría.
- **Importes:** salen solo de `vw_int_ventas`, con un `id_venta` contado una vez.
- **Pendientes:** se alerta cuando un pendiente supera `TNR_WEB_PENDIENTE_DIAS`, 7 días por defecto. El umbral es configurable y se registra en `int_web_conciliacion_runs`.
- **Eventos tardíos:** después de cada `tnr intelligence incremental`, `tnr speed conciliar` reevalúa los pendientes. La transición `pendiente → vinculada` queda en el historial con su latencia.
- **Idempotencia:** conciliar dos veces con las mismas entradas no genera transiciones ni cambios.

## 7. Actividad digital por cliente

### `historico_2025_identificado`

- El vínculo es solo determinista: `silver_eventos_web_identidad.rut_normalizado` → `ident_rut_customer.customer_id`, con exactamente un cliente por RUT.
- El RUT queda en las relaciones restringidas existentes. Los objetos nuevos solo exponen `customer_id`.
- **Métricas por cliente:** eventos por tipo y mes, días activos, y primera y última actividad.
- **Intereses:** SKU y categoría solo si `pagina = /producto/<SKU>` y el SKU existe en `silver_productos` (cubre 868 eventos).
- Los eventos `purchase` del histórico cuentan **solo como actividad**: no se vinculan a ventas, no generan conversión ni ingresos, y quedan en estado `sin_referencia` en `int_web_compra`.
- **Cobertura reportada:** 3.037 de 5.000 eventos (60,7 %) y 1.762 clientes.

### `compra_digital_2026`

- Compras digitales válidas por cliente, coincidencias de SKU y fecha, latencia de visibilidad y participación online. Los montos vienen de `vw_int_ventas`.

### Exclusiones

- Las sesiones, embudos y conversiones se calculan solo en `demo_sintetica` o `compra_digital_2026`, donde existe `id_sesion`. Nunca sobre el histórico.

## 8. Componentes previstos

- `sql/intelligence/006.sql` (objetos de la sección 6 y `vw_int_cliente_digital`).
- `src/tnr/ingest/speed.py`:
  - `build_manifest`: genera el manifiesto.
  - `conciliar`: concilia compras web contra ventas.
  - `status`: estado de la conciliación.
  - `actividad_historica`: agregado del histórico 2025.
- CLI: `tnr speed manifest | conciliar | status --warehouse … [--corte …]`, con destino explícito, al estilo de `intelligence`.
- `tests/fixtures/emisor_tnr26.py` y `tests/test_speed_integracion.py`, que levantan el receptor de Speed en proceso como en `test_fase3_web`.

## 9. Pruebas de aceptación

1. **Manifiesto:** 14.000 filas al corte 2026-11-28; huella estable; reenvío con el mismo `entrega_id`; sin `customer_id`, montos ni datos personales.
2. **Emisor:**
   - IDs deterministas con prefijo `TNR26-`;
   - **0** eventos `checkout_request`;
   - `vw_checkout_provisional`, `gold_mart_checkout_minuto`, `gold_checkout_sesiones` y `serving_checkout_minuto` byte a byte iguales antes y después de emitir;
   - el reenvío queda como `duplicada` en Speed.
3. **Conciliación:**
   - cada caso programado del emisor recibe su estado y banderas esperados;
   - `vw_int_web_compra_valida` excluye las discrepancias;
   - los importes vinculados son iguales a la suma en `vw_int_ventas` de las ventas válidas, sin duplicar.
4. **Visibilidad tardía:** `pendiente` → `tnr intelligence incremental --through-seq N` → `vinculada`, registrado en el historial. La alerta a los 7 días se prueba con un reloj inyectado.
5. **Histórico 2025:** 3.037 eventos identificados, 1.963 sin cliente y 1.762 clientes; intereses solo con SKU verificable; ninguna sesión, conversión ni ingreso.
6. **Poblaciones:** ningún agregado mezcla poblaciones sin la columna `poblacion`.
7. **Conservación:** 76.743 ventas (76.641 confirmadas), 3.301 identidades, 200 contactos HubSpot y 5.000 eventos históricos, sin cambios.
8. **Regresión:** las suites completas (79 + 8, incluidas las de Speed), los SHA-256 de los 16 originales y la idempotencia de `conciliar`.

## 10. Coordinación pendiente con Speed

1. Prefijo `TNR26-` para `id_evento` e `id_sesion`, y valores de `stream_id` y `namespace`.
2. Futuro de `vw_purchase_web_venta`: que Speed la mantenga en 2025 o la reemplace usando `int_web_compra`.
3. Exposición pública del dashboard (perfil `website`), que incluye un perfil por `customer_id` y una imagen con `data/`. Se recomienda el túnel privado documentado o autenticación.
4. Confirmar que el despliegue de Speed no incorporará salidas del carril comercial ni datos de HubSpot.

## 11. Fuera de alcance

Modificar código o tablas de Speed, desplegar en GCP, Gold y Power BI, HubSpot, emitir eventos fuera de copias aisladas del warehouse y atribuir causalidad comercial a la actividad digital.

## 12. Implementación (29-11-2026)

### Componentes

| Componente | Archivo | Detalle |
|---|---|---|
| Migración 006 | `sql/intelligence/006.sql` | `int_speed_config`, `int_speed_manifiesto`, `int_web_compra`, `int_web_compra_hist`, `int_web_conciliacion_runs` y las vistas `vw_int_web_poblacion`, `vw_int_web_compra_valida`, `vw_int_web_actividad_2025`, `vw_int_web_interes_2025` y `vw_int_cliente_digital` |
| Módulo | `src/tnr/ingest/speed.py` | `build_manifest`, `read_manifest` (verifica huellas), `conciliar` (idempotente; con `now` inyectable) y `status` |
| CLI | `tnr speed init`, `manifest --corte --output`, `conciliar` y `status --warehouse …` | — |
| Emisor | `tests/fixtures/emisor_tnr26.py` | Solo para pruebas y copias aisladas |
| Pruebas | `tests/test_speed_integracion.py` | 5 pruebas |

### Configuración

- `TNR_SPEED_STREAM_ID`, `TNR_SPEED_NAMESPACE` y `TNR_SPEED_PREFIJO` (por defecto `TNR26-`, provisional).
- `TNR_WEB_PENDIENTE_DIAS` (7) y `TNR_WEB_TOLERANCIA_HORAS` (24).

### Decisiones de implementación

- **Conciliación de todas las compras:** se clasifican todos los eventos `purchase`, cada uno con su `poblacion`. Las compras operacionales de Speed (`SIM-…`, que apuntan a ventas de 2025) se concilian, pero nunca entran a `vw_int_web_compra_valida`, que exige `compra_digital_2026`.
- **Banderas:** `sku_coincide` es NULL cuando la sesión no navegó un producto; no se considera una discrepancia.
- **IDs del emisor:** `TNR26-DEMO-EVT-…` y `TNR26-DEMO-SES-…`. El navegador declarado es `demo-sintetico`. Nunca emite `checkout_request`.
- **Protección de las ventanas de Speed:** el receptor de Speed (`_marcar_tardio`) marca para reproceso el minuto de **cualquier** evento nuevo en una ventana cerrada. Por eso el emisor verifica `ctl_ventanas_web` antes de enviar y se detiene si hay coincidencia. Debe coordinarse con Speed.
- **Muestra:** 20 ventas por mes más la mejor rankeada de cada SKU no cubierto. Resultado: 222 de 14.000 (1,6 %), con 11/11 meses, 45/45 SKU y 18/18 tiendas. Así se ejercitan todos los estados sin generar unos 42.000 eventos.
- **Métricas por cliente:** `vw_int_cliente_digital` excluye las ventas sin `customer_id`; el total de compras válidas sí las incluye.

### Verificaciones de cierre (copia `spd-f52`)

- **Cobertura de "18 tiendas":** se refiere a `id_tienda`, la **ubicación comercial** de la venta. No es el canal ni la ubicación de despacho.
  - Las 220 compras válidas son de **canal** Online.
  - **Ubicación comercial:** 76 compras en T18 (virtual, e-commerce) y 144 en 17 tiendas físicas (`tipo='tienda'`).
  - **Modalidad:** 155 `despacho` y 65 `retiro_tienda`.
  - **Ubicación de despacho:** solo 1 de las 220 ventas tiene registro en `vw_int_despachos` (en 2026 hay 80 despachos en total), así que para el resto es desconocida.
- **Composición de las 220 compras válidas:** son todas de la población `compra_digital_2026`, que la vista exige.
  - Se parte de las 222 compras vinculadas de la demostración y se restan las 2 con discrepancia (SKU y fecha).
  - La compra web duplicada no agrega una venta: 220 filas, 220 `id_venta` distintas.
  - Las 15 compras vinculadas de `operacional_speed` (ventas 2025 del stream `SIM-`) están excluidas.
  - 13 de las 220 ventas no tienen `customer_id`.
- **Importes:**
  - CLP 282.926.077 es **bruto** (Σ cantidad × precio unitario), igual al recálculo desde `vw_int_ventas`.
  - Esas ventas no tienen notas de crédito (0 en `vw_int_notas_credito`), así que el **neto** también es CLP 282.926.077.
  - Costo: CLP 187.169.713. Margen bruto: CLP 95.756.364.
- **Orquestación de pendientes:** la conciliación **no** se dispara sola después del incremental comercial; es un comando independiente e idempotente. Orden operativo: `tnr intelligence incremental` → `tnr speed conciliar`. El incremental no lee Speed, y la conciliación no escribe ventas ni Silver web.
- **Acceso al origen del simulador** (`simulador/.salidas/base`, `base-replay`, `piloto`, `piloto-validado`): el sistema niega listar la carpeta, abrir `origen.sqlite` e incluso leer la ACL. No se modificaron permisos ni propietarios. Recuperar el acceso requiere intervención de la responsable.

### Comportamiento del receptor de Speed ante ventanas cerradas

- `WebStreamReceiver._process` llama a `_marcar_tardio` por **cada evento nuevo insertado**, sin filtrar por tipo.
- `_marcar_tardio` hace `UPDATE ctl_ventanas_web SET estado='reproceso_pendiente'` sobre el minuto UTC del evento si ese minuto ya tenía un cierre.
- **Consecuencia:** un `page_view` o un `purchase` que cae en un minuto cerrado marca la ventana de checkout para reproceso, aunque no altere sus métricas.
- **Mitigación sin modificar Speed:** el emisor consulta `ctl_ventanas_web` antes de enviar y cancela toda la emisión si algún minuto coincide (probado en `test_emisor_no_toca_ventanas_cerradas_ni_emite_checkout`).
- **Coordinación:** Speed podría limitar `_marcar_tardio` a `checkout_request`, que es el único tipo que entra al cierre. La decisión es de Speed.

### Limitación

- El origen del simulador tiene acceso restringido, por lo que en la copia real no se ejecutó un incremental.
- En la copia se demostró una compra `pendiente` y su alerta a los 8 días.
- La transición `pendiente → vinculada` con el incremental real (`pipeline.publish`) está demostrada en las pruebas automatizadas.
