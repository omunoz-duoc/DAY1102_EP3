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
| 5.1 HubSpot CRM | Cerrada, con una incidencia corregida (INC-1) | `fase-5.1-conectividad-…`, `fase-5.1-offline-…` y `fase-5.1-real-2026-11-29-667d475/` |
| Sincronización con `origin/main` | Cerrada (merge `41b059b`) | Ver sección Git |
| 5.2 Integración digital con Speed | Cerrada (`e2f62b4`) | [PHASE_5_2_SPEED.md](PHASE_5_2_SPEED.md) y `fase-5.2-2026-11-29-090bff7/` |
| 5.3 + 5.4 Gold Cliente 360 y RFM | Cerrada (`a7712c8`) | [PHASE_5_3_5_4_CUSTOMER_360.md](PHASE_5_3_5_4_CUSTOMER_360.md) y `fase-5.3-5.4-2026-11-29-e2f62b4/` |
| 6 + 7 Inteligencia comercial, modelo dimensional y oportunidades | Cerrada (este commit; cierre de ingeniería) | [PHASE_6_7_COMMERCIAL_INTELLIGENCE.md](PHASE_6_7_COMMERCIAL_INTELLIGENCE.md) y `fase-6-7-2026-11-29-a7712c8/` |
| Gold comercial y Power BI | Pendiente | — |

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

### HubSpot CRM (fase 5.1)

**Conectividad (solo lectura):**
- Las dos Service Keys responden 200 en propiedades, grupos, listado y search.
- Versiones: `2026-09`, `2026-03` y `v3` funcionan; se usa `2026-09`.
- Propiedades: 412 estándar, 0 personalizadas y ningún conflicto con las 6 propuestas.
- Contactos: 67 preexistentes, todos con email. Después hubo 68.
- `lastmodifieddate` filtra en ms epoch. El filtro por `tnr_dataset` responde 400 hasta que se cree la propiedad.
- Rate limits informados: 100 cada 10 s, 10 por segundo y 250.000 al día.

**Implementación offline:**
- Conector, migración 005, full, incremental, watermark, identidad, cuarentena, auditoría y plan del piloto.
- 14 pruebas nuevas.

**Copia `simulador/.salidas/hs-f51`:**
- Migración 005 aplicada.
- Plan de 200 contactos válido contra la maestra real: cohortes 80/50/30/20/20, 180 `customer_id` únicos y existentes, 20 prospectos sin identidad, 10 comunas omitidas, sin campos personales.
- Determinista: SHA `fd04cd85…`.
- Dry-run de 9 solicitudes: 1 grupo, 6 propiedades y 2 upserts de 100.
- `vw_int_clientes` sigue en 3.301.

**Corrida real** (29-11-2026 local / 30-11 UTC; escrituras autorizadas, siempre con la clave `SEED`):

| Paso | Resultado |
|---|---|
| Siembra | Grupo y 6 propiedades creados (201). 2 batch upsert `COMPLETE`: 200/200 contactos confirmados uno a uno, 200 nuevos, 0 errores, 200 IDs distintos. |
| Visibilidad | Los 200 contactos visibles en search bajo el retraso de 5 minutos tras 347 s. |
| Full (tras INC-1 y reproceso) | 200 contactos, **180 vínculos deterministas**, 20 prospectos, 0 contactos externos, 0 duplicados (`hs_object_id`, `contact_key`, `customer_id`), 10 comunas omitidas. |
| Incremental sin cambios | `omitido`, mismo contenido y misma huella; watermark sin cambios. |
| 5 cambios controlados | 2 de consentimiento (si→no, no→si), 2 de comuna (Santiago→Temuco, Maipú→Viña del Mar) y 1 de lifecycle (lead→marketingqualifiedlead). Batch `COMPLETE`, 5/5 confirmados, 0 nuevos. |
| Incremental con cambios | 5 actualizaciones efectivas; revisiones de 200 a 205; watermark de 00:17:00.240Z a 00:23:54.005Z en la misma transacción; identidades intactas. La reejecución quedó `omitido`. |
| Archivados | Conciliación de solo lectura por 200 IDs conocidos: 0 archivados. |
| Contactos ajenos | Eran 68 y quedaron 69. Ninguno de los 68 cambió ni desapareció. El nuevo (creado a las 00:17:59Z, sin `tnr_contact_key`) no es atribuible al pipeline. |
| Conservación | 3.301 identidades; 76.743 ventas, de las cuales 76.641 confirmadas. |
| Calidad | 0 rechazos. **80 contactos únicos sin comuna:** 10 existentes con la comuna omitida a propósito en el plan (prueba de atributo faltante), 50 altas 2026 (sin comuna en la maestra) y 20 prospectos (sin identidad). **240 filas de alerta acumuladas** = 80 contactos × 3 lotes que normalizaron (full, reproceso e incremental con cambios). |
| Rendimiento | Upserts de 1,6 s cada uno; resto de llamadas entre 0,4 y 0,6 s; cupo diario restante 249.957 de 250.000. |

**INC-1:**
- **Qué pasó:** el primer full dejó 50 altas 2026 en cuarentena (`CUSTOMER_ID_FORMATO`).
- **Causa:** el contrato solo aceptaba `CUS-NNNNNN`, pero las altas 2026 usan `INT-<32 hex>`.
- **Efecto:** no se creó ningún vínculo incorrecto.
- **Corrección:**
  - se aceptan los dos formatos;
  - la cuarentena se reevalúa al observar el contacto, sin duplicarse;
  - el fixture usa IDs `INT-`.
- **Recuperación:** `--reproceso` desde Bronze, sin volver a descargar; las 50 cuarentenas quedaron resueltas.

**Credenciales:**
- Tokens solo en `.env`.
- 0 tokens en Bronze, Parquet, warehouse y evidencias de la corrida real.
- Escaneo de 12 commits del historial, staging, archivos versionables y evidencias: 0 coincidencias.
- **La rotación de las claves vigentes queda pendiente por decisión de la responsable del proyecto.**

### Integración digital con Speed (fase 5.2)

Corrida sobre la copia aislada `simulador/.salidas/spd-f52`. La línea base operacional de Speed se preparó con sus propias funciones: replay del stream y cierre de la ventana 13:00.

| Paso | Resultado |
|---|---|
| Manifiesto | 14.000 ventas Online confirmadas 2026. Entrega `fb18c66d…`; la segunda ejecución reutiliza la misma entrega, con el mismo archivo y huella. 0,4 s. |
| Muestra | 222 ventas (1,6 %): 11/11 meses, 45/45 SKU y 18/18 tiendas. 13 ventas sin cliente. |
| Emisión `TNR26-DEMO` | 679 eventos: 226 `page_view`, 226 `add_to_cart`, 227 `purchase` y **0 `checkout_request`**. 1 reenvío que Speed registró como `duplicada`. 1,3 s. |
| Conciliación | 1.281 compras. Estados: 237 vinculadas (222 de demostración + 15 operacionales de Speed), 1 duplicada, 2 inválidas (cancelada y pendiente), 1 pendiente y 1.040 sin referencia (1.039 del histórico + 1 de demostración). 0,4 s. |
| Casos | SKU discrepante (`0/1/1`) y fecha discrepante (`1/0/1`) quedan vinculados pero excluidos de las compras válidas. La duplicada no suma ingresos. |
| Reejecución | 0 transiciones. A 8 días: 1 alerta de pendiente y 0 transiciones. |
| Importes | 220 compras válidas = 220 ventas distintas = CLP 282.926.077, igual al recálculo desde `vw_int_ventas`. Por cliente: 196 clientes, CLP 272.146.067 (se excluyen 13 ventas anónimas). |
| Histórico 2025 | 3.037 eventos identificados (1.762 clientes) y 1.963 anónimos. 511 eventos con SKU verificable; 448 pares cliente–SKU de interés. Ninguna sesión, conversión ni ingreso. |
| Poblaciones | `compra_digital_2026` 227, `demo_sintetica` 452, `historico_2025_identificado` 3.037, `historico_2025_anonimo` 1.963 y `operacional_speed` 77. |
| Speed | `ctl_ventanas_web`, `gold_mart_checkout_minuto`, `gold_checkout_sesiones`, `vw_checkout_provisional` y `serving_checkout_minuto` **idénticos** antes y después. |
| Conservación | 76.743 ventas (76.641 confirmadas), 3.301 identidades, 200 contactos HubSpot (180 vínculos) y 5.000 eventos históricos, sin cambios. |

### Gold Cliente 360 y RFM (fases 5.3 + 5.4)

Corrida sobre la copia aislada `simulador/.salidas/c360-f53`. Hay 4 publicaciones: cortes 2025-12-31 y 2026-11-28, en modalidades retrospectiva (predeterminada) y pit. Todas superan los 13 controles, con diferencias de conciliación en 0, en 1,3–1,9 s cada una. Republicar con las mismas entradas da `omitida`.

| Métrica | 2025-12-31 | 2026-11-28 |
|---|---|---|
| Población (identidades con alta ≤ corte) | 2.501 (800 altas 2026 excluidas) | 3.301 |
| Elegibles RFM | 2.500 | 3.219 (81 sin compras + 1 en revisión fuera) |
| Neto total = identificado + anónimo (CLP) | 48.055.496.260 = 45.657.767.850 + 2.397.728.410 (igual al baseline) | 100.473.163.285 = 95.243.683.510 + 5.229.479.775 |
| Segmentos | recurrente 1.274, alto_valor 1.010, en_riesgo 216 | alto_valor 1.252, recurrente 671, inactivo 605, en_riesgo 424, nuevo 260, sin_compras 81, ocasional 7 |
| Oportunidades contactables (retrospectiva) | 64 | 322 |

- **Retrospectiva frente a PIT:** difieren solo en consentimiento, contacto, territorio, HubSpot y la marca de enriquecimiento posterior.
- **Conservación:** las capas anteriores quedaron intactas.

### Inteligencia comercial (fases 6 + 7)

Publicación `ci-2026-11-28-4afac2fc127d` sobre la copia `simulador/.salidas/ci-f67`: 14/14 controles, 4,1 s, idempotente.

| Elemento | Resultado |
|---|---|
| Hecho | 76.641 ventas confirmadas (ambos años); conciliación exacta con C360 (bruto, notas, neto y costo); 3.849 ventas anónimas en `ANONIMO` |
| Dimensiones | Fecha 730 (668 cubiertas, 29 sin cobertura, 33 futuras), producto 46, tienda 20, canal-modalidad 4, cliente 3.302 |
| KPIs | 11 certificados (33 valores por periodo) con ficha técnica y marca de aditividad |
| Comparación | 308 pares: neto +17,44 % (bruto +17,48 %); 44 días de cada día de la semana por año; acumulados separados (+9,08 %). Escenario sintético. |
| Oportunidades `opp.v1` | A: 163 contactables y 362 no elegibles. B: 321 contactables y 931 de análisis interno. C: 0/81 elegibles. D: 5 de análisis interno y 37 con evidencia insuficiente. |
| Contactables / oportunidades | 832 clientes contactables y 484 con oportunidad contactable |
| Power BI | `powerbi/vigente/`: 9 Parquet, relaciones, diccionario y manifiesto SHA-256 (1,9 MB) |
| Regresión | 4 publicaciones C360 `omitida` (la regla compartida no cambia resultados); capas anteriores y Speed intactos |

### Regresión y archivos originales

- Pytest principal: 103/103 (53 previas + 6 de fuentes externas + 18 de HubSpot + 2 de Speed integradas desde main + 5 de la fase 5.2 + 10 de las fases 5.3 + 5.4 + 9 de las fases 6 + 7). Simulador: 8/8.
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
8. **HubSpot:**
   - **Archivados:** la conciliación por IDs conocidos solo marca; todavía no tiene comando CLI ni se programa periódicamente. En la corrida real solo se probó con 0 archivados; el caso positivo está cubierto offline.
   - **409:** la verificación ante un 409 está probada offline; en la corrida real todos los recursos se crearon nuevos (201).
   - **Scopes:** confirmados por la responsable en la UI; no son verificables por API solo con lecturas.
   - **Solape:** recibe la ventana completa (200 contactos mientras todo el piloto cae en 15 minutos); los repetidos no tienen efecto.
   - **Alertas de calidad:** se registran por cada lote normalizado. Las métricas de calidad deben contar contactos únicos (`COUNT(DISTINCT id_registro)`: 80), no filas (240).
   - **Archivados:** la conciliación periódica no está programada.
   - **Credenciales:** la rotación de las Service Keys vigentes está pendiente por decisión de la responsable del proyecto.
   - **Contactos ajenos:** la cuenta recibe contactos por vías ajenas al pipeline (67 → 68 → 69).
9. **Speed (fase 5.2):**
   - **Visibilidad tardía:** el origen del simulador tiene acceso restringido; la transición `pendiente → vinculada` con incremental real solo está demostrada en pruebas.
   - **Ventanas cerradas:** el receptor de Speed marca para reproceso el minuto de cualquier evento nuevo en una ventana cerrada; el emisor lo evita con una verificación previa.
   - **Prefijo:** `TNR26-` sigue siendo provisional.

## Pendientes

- [ ] Push de la rama y PR hacia `main`, cuando se apruebe.
- [ ] Fase 8 (Power BI): commit tras revisar el informe de cierre.
- [ ] Coordinar con Speed: prefijo `TNR26-`, `stream_id`/namespace, destino de `vw_purchase_web_venta` (sigue limitada a 2025) y exposición pública del dashboard.
- [ ] Commit de la documentación de sincronización y del diseño 5.2, cuando se apruebe.
- [ ] Rotar las Service Keys HubSpot (pendiente por decisión de la responsable del proyecto) y revocar la clave de escritura al cerrar el piloto.
- [ ] Exponer `reconcile_archived` en la CLI y programarlo; deduplicar alertas por contacto.
- [ ] Revisar en la UI el origen de los contactos ajenos que aparecen en la cuenta.
- [ ] Decidir la modalidad analítica por defecto del Gold comercial y, si se requiere PIT con geo o censo histórico, documentar las fechas de publicación con evidencia.
- [ ] Power BI Desktop: construir la página única desde `powerbi/vigente/` y conciliar las medidas contra `kpi.parquet`.
- [ ] Documentación académica final.
- [ ] **Producto final:** dashboard ejecutivo de una sola página en Power BI. No incorporar infraestructura, fuentes ni funcionalidades que no aporten directamente a ese objetivo.
- [ ] Más adelante: Ticketmaster y eventos culturales; clima por ubicación si se obtienen coordenadas validadas.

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

H=simulador/.salidas/hs-f51/warehouse.sqlite      # tokens: solo en .env (ver .env.example)
tnr hubspot init   --warehouse $H
tnr hubspot plan   --warehouse $H --output simulador/.salidas/hs-f51/plan-piloto.json
tnr hubspot seed   --plan simulador/.salidas/hs-f51/plan-piloto.json              # dry-run, sin red
tnr hubspot seed   --plan ... --ejecutar                                         # SOLO con aprobación
tnr hubspot ingest full|incremental --warehouse $H [--solape-min 15 --retraso-min 5]
tnr hubspot status --warehouse $H

tnr intelligence init        --warehouse <nuevo> --reference <warehouse baseline>
tnr intelligence full        --warehouse <w> --source <origen.sqlite> [--manifest ...]
tnr intelligence incremental --warehouse <w> --source <origen.sqlite>
tnr intelligence backfill    --warehouse <w> --source <origen.sqlite> --from AAAA-MM-DD --to AAAA-MM-DD
tnr intelligence replay      --warehouse <w> --entrega <id>
tnr intelligence export      --warehouse <w> [--run-id <id>]
```

## Git

Commits locales sobre `19f8f1a` (fases 2 a 5.1) y merge de sincronización `41b059b`; sin push. Cada estado se validó con sus pruebas antes del commit.

| Commit | Mensaje | Contenido | Pruebas |
|---|---|---|---|
| `1cedc0b` | `feat(simulador): origen transaccional sintético 2026` | `simulador/` (13 archivos) | 46 + 8 |
| `5432df4` | `feat(intelligence): pipeline incremental y Silver unificada 2025–2026` | `sql/intelligence/001–003`, `intelligence*.py`, `test_intelligence_ingest.py`, parte `intelligence` de `cli.py` y `tasks.py` | 53 + 8 |
| `7622979` | `feat(external): ingestas oficiales versionadas y verificación PIT` | `004.sql`, `external.py`, `test_external.py`, `batch.py`, parte `external` de `cli.py` y `tasks.py` | 59 + 8 |
| `667d475` | `docs: contexto, estado y guía de agentes` | `AGENTS.md`, `docs/` | sin cambio de código |
| `6ae6379` | `feat(hubspot): integrate CRM with incremental ingestion and identity resolution` | `hubspot.py`, `005.sql`, `test_hubspot.py`, `.env.example`, la parte HubSpot de `cli.py` y `tasks.py`, `.gitignore`, `AGENTS.md` y `docs/` | 77 + 8 |

**Sincronización con `origin/main`:**
- Commits integrados: `70ba3c8` (generador de checkout en vivo), `8326230` (Docker/Compose/GCE) y `9797ad7` (estilos de operaciones), todos de Speed.
- Merge `--no-ff` en la rama temporal `integration/sync-main-9797ad7` → **`41b059b`**, sin conflictos. Su árbol es idéntico al de la simulación previa (`66852ca`).
- `feature/commercial-intelligence` avanzó por fast-forward a `41b059b`. Sin rebase, cherry-pick ni push.
- Validación:
  - pruebas: 79/79 (77 propias + 2 nuevas de Speed) y 8/8 del simulador; 16/16 originales binariamente idénticos;
  - `tnr init` sobre la copia `simulador/.salidas/sync-f52`: solo agrega `gold_checkout_sesiones`;
  - quedan iguales las migraciones 1–5, 76.743 ventas (76.641 confirmadas), 3.301 identidades, 200 contactos HubSpot (180 vínculos, 20 prospectos), el watermark HubSpot, 5.000 eventos web y las fuentes externas;
  - `tnr external verify` y `tnr hubspot status` siguen funcionando sobre esa copia.
- Despliegue de Speed: el contexto Docker (73 archivos) excluye `.env`, `.env.example`, SQLite, Parquet, Bronze y `.venv`; no contiene tokens, y `compose.yaml`, `Dockerfile` y `deploy/` no referencian credenciales HubSpot.
- **Riesgo a coordinar:** el perfil `website` publica el dashboard (incluye el perfil por `customer_id`) en un dominio público, y la imagen incluye `data/`. Se recomienda el túnel privado documentado.

- **Ignorados (nunca versionados):** `.venv/`, `simulador/.salidas/`, `*.sqlite*`, `data/bronze/`, `data/parquet/` y credenciales.
- **Evidencias:** quedan fuera del repositorio, en `../DAY1102_EP3-evidencias/`.
