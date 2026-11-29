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
| Ticketmaster, MNBA y HubSpot no integrados | Ticketmaster pendiente de autenticación; los demás quedan fuera del alcance actual. |
