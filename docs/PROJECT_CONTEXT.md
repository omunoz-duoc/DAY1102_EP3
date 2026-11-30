# Contexto del proyecto — TechNova Retail Intelligence 360

Empresa retail omnicanal ficticia. El repositorio parte del pipeline académico original (baseline 2025, ver [README](../README.md)) y lo extiende con un carril de inteligencia comercial:

- un origen transaccional sintético 2026;
- una ingesta incremental;
- fuentes externas reales;
- más adelante, Gold y Power BI.

> **Nota de nomenclatura.** Los commits `feat(fase1..fase4)` del historial corresponden al proyecto original. Las fases de este documento (1 a 4.2) son las del carril de inteligencia comercial.

## Arquitectura

```text
data/ (16 originales, inmutables) ──▶ baseline 2025 (Bronze → Silver → Gold, tnr ingest/publish)
                                              │ warehouse cerrado, solo lectura
                                              ▼
simulador/ ──▶ origen.sqlite + manifiesto.json (log de cambios con change_seq)
                                              │ tnr intelligence full|incremental|backfill|replay
                                              ▼
              Bronze por páginas ─▶ silver_int_estado (UPSERT por revisión) ─▶ vistas vw_int_*
                                              │ (Silver lógica unificada 2025–2026)
fuentes oficiales ──▶ tnr external ingest ──▶ Bronze + silver_ext_* (versionadas por run_id)
                                              │
                                              ▼
                         tnr external verify (conservación y cobertura; no materializa mart)
                                              ▼
                         [pendiente] Gold comercial ─▶ Power BI
HubSpot (contactos sintéticos) ──▶ tnr hubspot ingest full|incremental ──▶ Bronze + silver_hs_* + ident_hubspot_customer
```

Arquitectura Medallion sobre SQLite + SQLAlchemy; Parquet (PyArrow) como snapshot y outbox. Cada lote queda en `etl_runs` con `run_id`, SHA-256 y estado (`exitoso`, `omitido`, `fallido`, `reemplazado`). Los rechazos van a `etl_rechazos`, con referencia a Bronze.

### Componentes del carril comercial

| Componente | Archivos | Responsabilidad |
|---|---|---|
| Simulador 2026 | `simulador/` | Origen SQLite independiente con revisiones, hashes, `change_seq`, identidad persistente y reservas de ID sin colisiones con 2025. Semillas reproducibles. |
| Pipeline incremental | `src/tnr/ingest/intelligence*.py`, `sql/intelligence/001–003.sql` | Full/incremental por `change_seq` con paginación keyset, Bronze inmutable por página, contratos, UPSERT por revisión, watermark transaccional, auditoría, cuarentena, dependencias pendientes, backfill, replay y outbox Parquet recuperable. |
| Fuentes externas | `src/tnr/ingest/external.py`, `sql/intelligence/004.sql` | Adaptadores `BatchSource` sobre `run_batch`: geo, censo, calendario y clima. |
| Framework batch | `src/tnr/common/batch.py` (compartido) | Ganchos opcionales: `verify_bronze` (re-verifica huellas en reproceso), `validate_batch` (quórum antes de publicar, conservando rechazos) y `export_by_run` (Parquet solo del lote). |
| CLI | `src/tnr/cli.py`, `src/tnr/tasks.py` | `tnr intelligence …` y `tnr external …`. Ambos exigen `--warehouse` explícito. |

## Contratos

### Silver lógica unificada (`vw_int_*`)

- Una fila vigente por llave de negocio, sin importar el año. `origen_datos` vale `historico_2025` o `sintetico_2026`.
- `vw_int_ventas` es el grano de venta (`id_venta`) y la referencia de conservación para todo cruce.
- `vw_int_clientes` une las 2.501 identidades 2025 con las 800 altas 2026, para un total de 3.301. Las altas 2026 **no traen comuna** en el simulador.
- Las bajas lógicas están fuera de alcance.

### Fuentes externas (`silver_ext_*`)

Todas las tablas llevan `run_id` en la PK. Cada lote es un snapshot versionado; los consumidores eligen la versión.

| Tabla | Grano | Fuente | Validación de lote |
|---|---|---|---|
| `silver_ext_geo` | `(run_id, cut)` | MOP/SUBDERE DPA, ArcGIS | Exactamente 345 CUT válidos y 16 regiones; jerarquía CUT coherente; rechaza `exceededTransferLimit`. |
| `silver_ext_alias_geo` | `(run_id, rol, llave)` | Derivada de geo + Silver | Rol cliente, comercial o logística. Estado `declarada`, `candidata` (coincidencia de nombre, sin dirección validada), `pendiente` o `virtual`. T18 es virtual; CD01 queda pendiente. |
| `silver_ext_censo` | `(run_id, cut)` | INE Censo 2024 | 345 filas; los tramos etarios suman la población; conjunto de CUT igual al de geo vigente. |
| `silver_ext_calendario` | `(run_id, evento_id)` | CCS (campañas) y BCN/DT (feriados de comercio) | 14 eventos curados (`curado-v1`) con fecha `publicado` y URL de evidencia oficial; HTML archivado en Bronze. |
| `silver_ext_clima` | `(run_id, punto, fecha, modelo)` | Open-Meteo ERA5 | Día local America/Santiago con 23, 24 o 25 horas UTC completas; precipitación válida. Rechaza huecos internos y admite una cola incompleta de hasta 8 días. |

**Adquisición** (`fetch`): 3 intentos con backoff, reintenta solo errores transitorios (408/429/5xx), timeout (5, 20) s, límite de 8 MB y rechazo de respuestas vacías.

**Idempotencia:** la huella excluye metadatos volátiles (`generationtime_ms` de Open-Meteo y la metadata HTTP). Repetir una ingesta con contenido igual deja el lote `omitido`.

**Fallo externo:** el lote queda `fallido` en `etl_runs` y el último snapshot válido no se toca.

**Clima incremental:** el lote empieza en la última fecha publicada menos `--solape` días (21 por defecto) y avanza hasta `--corte`. Los días incompletos se rechazan y se vuelven a pedir en la corrida siguiente.

## HubSpot CRM (fase 5.1)

`src/tnr/ingest/hubspot.py` y `sql/intelligence/005.sql`. Es un CRM externo real, con contactos **exclusivamente sintéticos** del piloto `tnr-hubspot-piloto-v1`.

### Cuenta y API

- **Cuenta:** HubSpot Free CRM, de uso académico exclusivo.
- **Contactos preexistentes:** al 29-11-2026 la cuenta tenía 67 a 68 contactos creados en el onboarding. **No se modifican ni se ingieren:** toda lectura filtra en origen con `tnr_dataset = tnr-hubspot-piloto-v1`, y la normalización rechaza como `FUERA_DE_DATASET` cualquier fila que se cuele.
- **API:** versión `2026-09`, configurable con `TNR_HUBSPOT_API_VERSION`. Se validaron en vivo `2026-09`, `2026-03` y `v3`. La versión v3 deja de tener soporte en septiembre de 2027.
- **Endpoints:**
  - lectura: `POST /crm/objects/{v}/contacts/search`;
  - siembra: `POST /crm/properties/{v}/contacts[/groups]` y `POST /crm/objects/{v}/contacts/batch/upsert` con `idProperty=tnr_contact_key`.

### Propiedades del grupo `technova`

| Propiedad | Tipo | Notas |
|---|---|---|
| `tnr_contact_key` | texto | **Única** (`TNRSYN-` + 16 hex). Es la llave de upsert idempotente. |
| `tnr_customer_id` | texto | **No única**. Es el `customer_id` maestro declarado. |
| `tnr_cohorte` | enumeración | existente_activo, existente_inactivo, nuevo_comprador, nuevo_sin_compra, prospecto |
| `tnr_consentimiento_publicidad` | enumeración | si, no, sin_registro |
| `tnr_comuna` | texto | — |
| `tnr_dataset` | texto | Identifica el piloto sintético. |

**Minimización:** la ingesta solo solicita esas propiedades, `lifecyclestage`, `createdate`, `lastmodifieddate`, `hs_object_id` y `hs_merged_object_ids`. Nunca pide nombre, email ni teléfono.

### Bronze y Silver

- **Bronze** (`ext_hubspot/<fecha>/<run_id>/`):
  - `pagina-NNNN.json`: respuesta original;
  - `solicitud-NNNN.json`: método, ruta, cuerpo, HTTP, tiempo, intento y headers de rate limit, **sin `Authorization`**;
  - `ventana.json`: modo, rango, watermark previo y subventanas;
  - `contenido.json`: base de la huella de idempotencia.
- **Silver:**

| Tabla | Grano | Contenido |
|---|---|---|
| `silver_hs_contacto` | `hs_object_id` | Estado vigente. |
| `silver_hs_revision` | (`hs_object_id`, `lastmodifieddate`, `sha`) | Historial: insertado, actualizado, tardío o conflicto de marca. |
| `ident_hubspot_customer` | `hs_object_id` | Mapa estable; `customer_id` es único. |
| `hs_cuarentena` | — | Vínculos no resueltos. |
| `hs_watermark` | — | Watermark del incremental. |

- **Auditoría:** usa `etl_runs`, `etl_rechazos`, `etl_revision` y `etl_alertas_calidad` del framework.

### Carga full e incremental

- **Full:** search sobre [epoch, ahora − retraso].
- **Incremental:** search sobre [watermark − solape, ahora − retraso]; por defecto el solape es de 15 minutos y el retraso de 5.
- **Detalles comunes:**
  - filtros de `lastmodifieddate` en milisegundos epoch (validado en vivo);
  - orden ascendente y páginas de 200;
  - si una ventana supera 10.000 resultados, se divide en mitades.
- **Watermark:** es el máximo `lastmodifieddate` publicado y avanza en la misma transacción que Silver.
- **Deduplicación:**
  - dentro de un lote se conserva la marca más reciente;
  - si llega igual marca e igual `sha`, la fila no tiene efecto;
  - una marca anterior queda como `tardio`;
  - igual marca con contenido distinto va a revisión.
- **Recálculos internos de HubSpot:** si llega una marca nueva con el mismo `sha`, solo avanza `lastmodifieddate`; no cuenta como actualización efectiva ni genera revisión.
- **Archivados:** search no los devuelve. `reconcile_archived` hace una conciliación de solo lectura por IDs conocidos:
  - lee `GET contacts?archived=true` pidiendo solo propiedades `tnr_*`;
  - marca `archivado=1` en los contactos del piloto y registra la revisión `ARCHIVADO_HUBSPOT`, conservando el vínculo;
  - descarta los IDs ajenos sin guardarlos.
  - Todavía no tiene un comando en la CLI.

### Identidad

Determinista por `tnr_customer_id`. HubSpot **nunca crea ni reasigna** un `customer_id`.

Formatos válidos de la maestra:
- `CUS-NNNNNN`: identidades 2025;
- `INT-<32 hex>`: altas 2026 asignadas por `intelligence`.

La condición decisiva es que el valor exista en `vw_int_clientes`.

| Caso | Resultado |
|---|---|
| Existe en `vw_int_clientes` y está libre | `determinista` |
| Vacío | `prospecto_sin_identidad` |
| Formato inválido o desconocido en la maestra | `cuarentena`. Se reevalúa cada vez que se observa el contacto, incluido `--reproceso` desde Bronze, y se marca `resuelta` al vincularse. No se duplican cuarentenas pendientes. |
| El contacto ya estaba vinculado y declara otro valor o nada | `conflicto`: se conserva el vínculo previo y va a revisión |
| El `customer_id` ya está vinculado a otro contacto | `conflicto` (`CUSTOMER_ID_COMPARTIDO`) |
| Merges de HubSpot (`hs_merged_object_ids`) | Revisión `FUSION_HUBSPOT` |

### Consentimiento y atributos faltantes

- La API de Communication Preferences identifica al contacto por email, así que no aplica a contactos sin email.
- El consentimiento viaja en `tnr_consentimiento_publicidad`. Si falta o es inválido se registra `sin_registro` con alerta de calidad; **nunca se presume consentimiento**.
- Los atributos faltantes quedan NULL con alerta `ATRIBUTO_FALTANTE`.

### Errores

- **Throttling local:** 80 llamadas cada 10 s y 4 por segundo en search. El límite real de la cuenta es 100 cada 10 s, 10 por segundo y 250.000 al día.
- **429, 5xx y errores de red:** backoff exponencial con jitter, respetando `Retry-After`, hasta 5 intentos.
- **423:** espera de 2 s.
- **400, 401, 403 y 404:** fallo inmediato, sin reintento.
- **Cupo diario:** si `Daily-Remaining` baja de 1.000, la corrida se detiene.
- **Al fallar,** el lote queda `fallido` y no se modifican Silver, el watermark ni Bronze.

### Piloto (`tnr hubspot plan` / `seed`)

- 200 contactos deterministas, tomados de la maestra con la semilla `tnr-hubspot-piloto-v1`.
- "Activo" significa tener una compra confirmada en 2026 hasta el 28-11-2026.
- El consentimiento y la comuna se copian de la maestra. Las altas 2026 no tienen ninguno de los dos, y hay 10 comunas omitidas a propósito.
- `firstname` y `lastname` son ficticios ("Contacto" / "Sintético NNN"); sin email ni teléfono.
- `seed` es dry-run sin red por defecto. La escritura real exige `--ejecutar` y la clave de escritura.
- **Controles de la siembra:**
  - antes de escribir verifica la huella del plan;
  - ante un 409, lee el grupo o la propiedad existente y exige que cumpla el contrato (tipo, `fieldType`, grupo, unicidad y opciones); si no, se detiene;
  - en cada batch upsert valida el resultado de cada contacto (`tnr_contact_key` → id), también en respuestas 207 con éxito parcial, y reporta los contactos sin confirmar;
  - la reejecución no duplica, porque el upsert usa la llave única.
- **Modificaciones controladas** (`update_pilot_contacts`, clave de escritura): solo se pueden cambiar `tnr_consentimiento_publicidad`, `tnr_comuna` y `lifecyclestage`. `tnr_customer_id`, `tnr_dataset` y `tnr_cohorte` están bloqueados. La clave `INGEST` nunca escribe.

### Credenciales HubSpot

- **Dos Service Keys:**
  - `TNR_HUBSPOT_INGEST_TOKEN`, de solo lectura, con `crm.objects.contacts.read` y `crm.schemas.contacts.read`;
  - `TNR_HUBSPOT_SEED_TOKEN`, de escritura, solo para la siembra; se revoca al cerrar el piloto.
- **Ubicación:** solo en `.env` (ignorado junto con `.env.*`, `*.env` y `.envrc`). `.env.example` lleva los nombres sin valores. `tasks.hubspot` carga `.env` en el entorno **sin sobrescribir** variables existentes. No hay argumentos de CLI para tokens.
- **Protección:**
  - los mensajes de error enmascaran el token y `repr` del cliente muestra `***`;
  - Bronze excluye los headers de autenticación;
  - una prueba recorre Bronze, Parquet y SQLite buscando el token.
- **Rotación futura:**
  1. En HubSpot (Development → Keys → Service keys), rotar la clave. La rotación manual da 7 días de gracia; también existe rotación automática cada 3, 6 o 12 meses.
  2. Reemplazar el valor en `.env` local.
  3. Ejecutar una lectura de verificación, por ejemplo `tnr hubspot status` y una ingesta incremental.
  4. Confirmar que no hay tokens en el repositorio ni en el historial; el escaneo está en PROJECT_STATUS.
  5. Revocar la clave anterior antes de que termine la gracia.
  - Si un token aparece en Git, en un log o en un chat, hay que rotarlo de inmediato.
- **Estado actual:** las claves vigentes quedaron expuestas en la sesión de trabajo del 29-11-2026. **Su rotación queda pendiente por decisión de la responsable del proyecto.**

## Integración digital con Speed (fase 5.2)

El detalle está en [PHASE_5_2_SPEED.md](PHASE_5_2_SPEED.md).

- **Manifiesto:** `tnr-speed-compras.v1` con las ventas Online confirmadas de 2026, sin `customer_id` ni montos.
- **Conciliación:** propia, contra `vw_int_ventas` (migración 006), con historial de transiciones.
- **Poblaciones** (nunca se mezclan sin etiqueta): `historico_2025_identificado`, `historico_2025_anonimo`, `compra_digital_2026`, `demo_sintetica` y `operacional_speed`.
- **Histórico 2025:** solo actividad e intereses verificables por cliente.
- **Métricas válidas:** `vw_int_web_compra_valida`, que excluye las discrepancias.
- **Importes:** siempre desde `vw_int_ventas`.

## Gold Cliente 360 y RFM (fases 5.3 + 5.4)

El detalle está en [PHASE_5_3_5_4_CUSTOMER_360.md](PHASE_5_3_5_4_CUSTOMER_360.md).

- **Grano:** `customer_id` × corte × modalidad × publicación. La población son las identidades con alta ≤ corte.
- **Publicación:** versionada por huella de contenido (idempotente), con Parquet, conciliación, cobertura, umbrales RFM, cohortes y exclusiones.
- **Fechas:** se distinguen negocio, disponibilidad y publicación.
  - **PIT:** no usa enriquecimientos ingeridos después del corte ni reconstruye el consentimiento.
  - **Retrospectiva:** marca los enriquecimientos posteriores.
- **RFM** (solo compradores con identidad resuelta):
  - R por días;
  - F y M en una ventana de 12 meses, como quintiles por rango con empates compartidos;
  - segmentos por prioridad;
  - es descriptivo, no un modelo predictivo de abandono.
- **Datos excluidos:**
  - datos personales directos y eventos de demostración;
  - lectura de resultados sintéticos como descubrimientos de negocio: la retención y la omnicanalidad están fijadas por el simulador.

## Inteligencia comercial (fases 6 + 7)

El detalle está en [PHASE_6_7_COMMERCIAL_INTELLIGENCE.md](PHASE_6_7_COMMERCIAL_INTELLIGENCE.md).

- **Estrella única:** `fact_ventas` (una venta confirmada = un pedido de una línea) con `dim_fecha`, `dim_producto`, `dim_tienda`, `dim_canal_modalidad` y `dim_cliente`, que toma Cliente 360 al corte e incluye `ANONIMO`. Sin SCD2.
- **Regla compartida:** `cliente360.ventas_netas` para las notas preagregadas por venta.
- **KPIs:** 11 certificados, con valores de referencia para conciliar con Power BI.
- **Comparación interanual:** sobre 308 pares mes-día; las fechas sin cobertura no son ventas cero.
- **Oportunidades `opp.v1`** (A reactivación, B retención, C activación, D planificación por evento):
  - el contacto exige consentimiento efectivo `si`;
  - estados: `contactable`, `analisis_interno`, `no_elegible` y `evidencia_insuficiente`;
  - sin causalidad, pronóstico ni inventario.
- **Consumo:** Parquet por tabla con manifiesto SHA-256 en `powerbi/vigente/`.

## Objetivo del producto final

Un dashboard ejecutivo de una sola página en Power BI. Toda nueva fuente, tecnología o funcionalidad debe aportar directamente a ese objetivo y a la evaluación de ingeniería de datos: profundidad técnica, calidad, integración, trazabilidad y valor de negocio.

## Modalidades analíticas

El proyecto admite dos lecturas de las fuentes externas. Cada análisis debe declarar cuál usa.

### 1. Retrospectiva descriptiva

- **Pregunta:** ¿cómo se ven las ventas históricas a la luz de toda la información externa disponible hoy?
- Usa la versión vigente más reciente de cada fuente, sin importar cuándo se ingirió. Sirve para describir patrones, por ejemplo ventas por comuna, por población censal o en días de campaña.
- **Restricciones:**
  - Es descriptiva. No sirve para evaluar decisiones pasadas ni para entrenar o validar modelos predictivos, porque usa información que no existía en la fecha analizada (por ejemplo, el Censo 2024 aplicado a ventas de enero de 2025).
  - Las coincidencias entre fuentes reales y ventas sintéticas 2026 no implican causalidad.
- **Estado:** no implementada como consulta. Corresponde a la fase Gold.

### 2. Point-in-Time (PIT)

- **Pregunta:** ¿qué se sabía en la fecha de corte?
- Cada fuente se usa solo si estaba disponible al corte:

| Fuente | Regla de disponibilidad |
|---|---|
| Calendario | Evento visible si `publicado <= corte`; se toma la versión más reciente por `evento_id`. |
| Geo y censo | Snapshot ingerido antes del fin del día de corte (`ts_ingesta`), porque no hay evidencia archivada de su fecha de publicación. Es la regla conservadora. |
| Clima | Última versión ERA5 por día con `ts_ingesta` antes del corte y `fecha <= corte`. Un día sin observación queda NULL. |

- **Estado:** implementada en `tnr external verify --corte`, que también verifica conservación y fanout.
- **Consecuencia actual:** como geo, censo y clima se ingirieron el 29-11-2026, los cortes anteriores no tienen cobertura geo, censal ni climática. Para habilitarla en PIT hay que documentar con evidencia la fecha de publicación de la DPA y del Censo 2024 (no inventarla) y modelar el rezago de publicación de ERA5.

## Clima: alcance espacial

- El clima actual es **un único punto aproximado de Santiago**: se pidió −33,45 / −70,67 y la celda ERA5 devuelta es −33,5 / −70,75. Su identificador es `santiago_punto_aproximado_v1`.
- **No representa** el clima de cada sucursal, de regiones ni de la ubicación del cliente. Tampoco hay coordenadas reales de sucursales.
- Todo cruce con clima es por fecha y aplica el mismo valor a todas las ventas del día, incluidas T18 y las ventas fuera de la Región Metropolitana.
- Para usar clima por sucursal hacen falta coordenadas validadas y un punto por ubicación. Ese trabajo no está planificado.

## Decisiones registradas

| Decisión | Motivo |
|---|---|
| Fuentes externas versionadas por `run_id`, sin sobrescritura | Procedencia y reproducibilidad de cortes PIT. |
| Quórum de lote completo (345, 14) antes de publicar | Una respuesta parcial no debe reemplazar un catálogo válido. |
| Calendario curado con evidencia archivada, no scraping | Las páginas CCS no tienen estructura estable; la evidencia HTML queda en Bronze. |
| Alias geográficos por nombre normalizado, marcados `candidata` | No hay direcciones validadas; no se asume la ubicación de una tienda. |
| `verify` diagnostica sin materializar | Gold queda para una fase posterior. |
| Ticketmaster y MNBA no integrados | Ticketmaster pendiente de autenticación; MNBA fuera del alcance actual. |
| HubSpot: solo `tnr_contact_key` es única; `tnr_customer_id` es una propiedad normal | La unicidad en HubSpot es irreversible. Los duplicados de `customer_id` se detectan en Silver como conflicto. |
| HubSpot: filtro en origen por `tnr_dataset` | Los contactos preexistentes de la cuenta no se leen ni se modifican. |
| HubSpot: los prospectos no reciben `customer_id` | La identidad maestra no se crea desde el CRM. |
