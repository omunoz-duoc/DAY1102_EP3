# Estado del proyecto

Actualizado al 2026-11-29. La rama es `feature/commercial-intelligence`. Las fases 2 a 4.2 tienen commits locales, sin push (ver la sección Git).

## Fases

| Fase | Estado | Evidencia (`../DAY1102_EP3-evidencias/`) |
|---|---|---|
| 1. Auditoría y baseline | Cerrada | `baseline-2026-11-29-32c3d66/` |
| 2. Simulador transaccional 2026 | Cerrada | `fase-3-2026-11-29-19f8f1a/` (suites) y `simulador/README.md` |
| 3. Pipeline incremental | Cerrada | `fase-3-2026-11-29-19f8f1a/` |
| 4.1 Validación de fuentes externas | Cerrada | Informe de la fase; sin carpeta propia |
| 4.2 Ingestas externas reales | Cerrada | `fase-4.2-2026-11-29-19f8f1a/` |
| 4.3+ Gold comercial y Power BI | Pendiente | — |

## Resultados verificados

### Baseline 2025 (fase 1)

| Indicador | Valor |
|---|---|
| Pruebas originales | 46, exitosas |
| Ventas Silver | 36.643, de las cuales 36.641 confirmadas |
| Identidades | 2.501 |
| Catálogo | 45 SKU y 18 códigos de sucursal (incluye T18 virtual) |
| Venta neta 2025 | CLP 48.055.496.260 |
| Cobertura de fechas | Días 1 a 28 de cada mes |

### Simulador 2026 (fase 2)

| Indicador | Valor |
|---|---|
| Ventas | 40.100: 40.000 confirmadas, 60 pendientes y 40 canceladas |
| Calendario | 332 días, del 01-01 al 28-11-2026 |
| Clientes nuevos | 800 |
| Cambios | 84.210 |
| Pruebas | 8, exitosas |

### Pipeline incremental (fase 3)

- Watermark final 84.210.
- Convergencia exacta entre full e incremental.
- 76.743 ventas, de las cuales 76.641 confirmadas.
- 3.301 identidades unificadas.

### Ingestas externas (fase 4.2)

Ejecutadas sobre la copia aislada `simulador/.salidas/ext-f42`.

| Fuente | Resultado |
|---|---|
| Geo | 345 CUT texto, 16 regiones. Un intento previo `fallido` por red no alteró Silver. |
| Censo 2024 | 345 filas, población total 18.480.372. Todos sus CUT existen en geo. |
| Calendario | 14 eventos: 6 campañas CCS y 8 feriados de comercio 2025–2026. |
| Clima ERA5 | Primera carga: 691 días publicados (01-01-2025 a 22-11-2026, con días de 23, 24 y 25 h); 6 días (23 a 28-11) rechazados por incompletos. Solape de 21 días: 21 publicados y los mismos 6 rechazados. |
| Idempotencia | Las cuatro fuentes quedan `omitido` al repetirse. |

**Conservación de ventas:** idéntica a la fase 3 por origen y estado en los tres cortes (2025-12-31, 2026-11-28 y 2026-11-29). Filas = IDs, y unidades, bruto y costo sin cambios.

| Origen | Filas | Confirmadas | Bruto CLP | Costo CLP |
|---|---|---|---|---|
| historico_2025 | 36.643 | 36.641 | 48.071.953.970 | 31.537.036.424 |
| sintetico_2026 | 40.100 | 40.000 | 52.677.830.941 | 34.574.162.612 |

El bruto es cantidad × precio y no es comparable con la venta neta del baseline.

**Cobertura en el corte 2026-11-29 (modalidad PIT):**

| Origen | Cliente con CUT y censo | Tienda candidata | Ventas con clima | Días de venta sin clima |
|---|---|---|---|---|
| historico_2025 | 34.794 | 29.233 | 36.643 | 0 |
| sintetico_2026 | 31.508 | 31.742 | 39.109 | 6 (rezago ERA5; 991 ventas, quedan NULL) |

**Cortes anteriores:** en 2025-12-31 y 2026-11-28 la cobertura geo, censal y climática es 0, por la regla PIT de ingesta (ver PROJECT_CONTEXT). El calendario sí aplica, con 1.580 y 1.574 ventas en días de evento.

**Rendimiento:** `verify` tarda entre 3,5 y 5,5 s por corte, con CTE `MATERIALIZED` y el índice `int_estado_venta_pedido`.

### Regresión y archivos originales

- Pytest principal: 59/59 (53 previas + 6 de fuentes externas). Simulador: 8/8.
- Los 16 archivos de `data/` son **binariamente idénticos** al manifiesto `baseline-2026-11-29-32c3d66/inputs-antes.csv`.
- Contra el blob de Git, 8 difieren solo por la conversión CRLF del checkout (`core.autocrlf=true`). Esa es una equivalencia por normalización, no una modificación.

## Limitaciones vigentes

1. **Geo, censo y clima en PIT:** solo disponibles desde su ingesta. Falta evidencia de la fecha de publicación de la DPA y del Censo 2024.
2. **Clima:** un único punto de Santiago, aplicado a todas las ventas del día. No es clima por sucursal.
3. **Comuna de clientes 2026:** las altas 2026 no tienen comuna, por diseño del simulador. Además, en el corte 2026-11-29 hay ventas sin cliente resuelto: 1.849 de 2025 y 2.100 de 2026.
4. **Ubicaciones:**
   - Las tiendas solo tienen alias `candidata` por nombre, sin dirección validada.
   - T01 ("Santiago Centro") queda pendiente porque no es un nombre de comuna.
   - CD01 sigue sin georreferencia y T18 es virtual.
5. **Calendario:** curado manualmente (`curado-v1`). No incluye eventos culturales: MNBA quedó como candidato y Ticketmaster requiere autenticación.
6. **Alcance:** no hay bajas lógicas ni publicaciones de origen distintas de SQLite cerrado.
7. **Entorno:** el Python global de la máquina de desarrollo no tiene `dash`; se usa `.venv` con `requirements.txt`.

## Pendientes

- [ ] Push de la rama y PR hacia `main`, cuando se apruebe.
- [ ] Decidir la modalidad analítica por defecto del Gold comercial y, si se requiere PIT con geo o censo histórico, documentar las fechas de publicación con evidencia.
- [ ] Gold comercial: Cliente 360 enriquecido e indicadores de oportunidades.
- [ ] Dashboard comercial en Power BI.
- [ ] Más adelante: HubSpot, Ticketmaster y eventos culturales; clima por ubicación si se obtienen coordenadas validadas.

## Comandos reproducibles

```bash
W=simulador/.salidas/ext-f42/warehouse.sqlite
tnr external init   --warehouse $W
tnr external ingest geo        --warehouse $W
tnr external ingest censo      --warehouse $W
tnr external ingest calendario --warehouse $W
tnr external ingest clima      --warehouse $W --corte 2026-11-28 [--solape 21]
tnr external ingest geo        --warehouse $W --reproceso   # republica desde Bronze, verificando huellas
tnr external verify --warehouse $W --corte 2026-11-29

tnr intelligence init        --warehouse <nuevo> --reference <warehouse baseline>
tnr intelligence full        --warehouse <w> --source <origen.sqlite> [--manifest ...]
tnr intelligence incremental --warehouse <w> --source <origen.sqlite>
tnr intelligence backfill    --warehouse <w> --source <origen.sqlite> --from AAAA-MM-DD --to AAAA-MM-DD
tnr intelligence replay      --warehouse <w> --entrega <id>
tnr intelligence export      --warehouse <w> [--run-id <id>]
```

## Git

Commits locales sobre `19f8f1a`, sin push ni merge. Cada estado se validó con sus pruebas antes del commit.

| Commit | Mensaje | Contenido | Pruebas |
|---|---|---|---|
| `1cedc0b` | `feat(simulador): origen transaccional sintético 2026` | `simulador/` (13 archivos) | 46 + 8 |
| `5432df4` | `feat(intelligence): pipeline incremental y Silver unificada 2025–2026` | `sql/intelligence/001–003`, `intelligence*.py`, `test_intelligence_ingest.py`, parte `intelligence` de `cli.py` y `tasks.py` | 53 + 8 |
| `7622979` | `feat(external): ingestas oficiales versionadas y verificación PIT` | `004.sql`, `external.py`, `test_external.py`, `batch.py`, parte `external` de `cli.py` y `tasks.py` | 59 + 8 |
| (siguiente) | `docs: contexto, estado y guía de agentes` | `AGENTS.md`, `docs/` | sin cambio de código |

- **Ignorados (nunca versionados):** `.venv/`, `simulador/.salidas/`, `*.sqlite*`, `data/bronze/`, `data/parquet/` y credenciales.
- **Evidencias:** quedan fuera del repositorio, en `../DAY1102_EP3-evidencias/`.
