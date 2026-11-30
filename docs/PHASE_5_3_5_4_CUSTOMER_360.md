# Fases 5.3 + 5.4 · Gold Cliente 360 y segmentación RFM (diseño)

**Estado:** diseño aprobado e implementado el 29-11-2026 (ver sección 10). El commit funcional queda pendiente de revisión.
**Base:** `feature/commercial-intelligence` en `e2f62b4`.
**Producto final:** un dashboard ejecutivo de una sola página en Power BI. El alcance se limita a lo que ese dashboard y la evaluación de ingeniería de datos necesitan. Sin fuentes nuevas, sin machine learning y sin cloud.

## 1. Perfilamiento de los datos disponibles

Las cifras se calcularon sobre la copia `simulador/.salidas/spd-f52`, con corte 2026-11-28, en modo solo lectura.

| Fuente | Cifras clave | Implicancia para Gold |
|---|---|---|
| Ventas (`vw_int_ventas`) | 76.743 ventas (76.641 confirmadas, 61 pendientes, 41 canceladas); `id_venta` único; 0 costos nulos | Solo las confirmadas cuentan. El grano venta coincide con el grano pedido (`PED-` + `id_venta`). |
| Ventas anónimas | 3.849 confirmadas sin `customer_id`, CLP 5.229.536.278 brutos (5,2 %) | Quedan fuera de las filas de cliente, pero **dentro** de la conciliación. |
| Notas de crédito | 107 en total; 106 válidas (CLP 55.350.901); 1 huérfana; 0 emitidas antes de la venta; 0 exceden el bruto; 1 venta con 2 notas | Neto = bruto − notas válidas, preagregadas por venta. |
| Identidades (`vw_int_clientes`) | 3.301 únicas: 2.501 de 2025 (1 en revisión) y 800 altas 2026 | Población base de Gold. |
| Compradores | 3.219 con alguna compra confirmada y 82 sin compras; 0 compradores fuera de la maestra; 2.000 compran en ambos años | Hay que distinguir explícitamente a los clientes sin compras. |
| R (días desde la última compra) | p50 20, p75 96, p80 158, p90 342, máx. 508; asimetría 1,47 | Distribución bimodal: los activos de 2026 frente a los que solo compraron en 2025. |
| F (compras distintas) | p20 10,6, p50 19, p80 36, máx. 75; moda 2; 70 valores distintos; asimetría 0,78 | Muchos empates: los cuantiles deben tratarlos de forma explícita. |
| M (venta neta por cliente) | p20 CLP 9,1 M, p50 24,2 M, p80 47,6 M, máx. 162 M; asimetría 1,18; 0 valores ≤ 0 | Sesgo a la derecha: conviene usar rangos (percentiles) y no valores absolutos. |
| Margen | Total identificado CLP 32.710.517.791; 0 clientes con margen negativo | Margen = neto − costo. |
| Cohortes | Primera compra: 2.500 en 2025 y 719 en 2026. Inactivos >180 días: 605; >365 días: 78. Retención 2025→2026: 2.000/2.500 = 80 % | La retención del 80 % y el 20 % de inactivos están fijados por diseño en el simulador. Se informan como **sintéticos**, no como comportamiento real. |
| Canal | Omnicanal (Online y Tienda): 3.032 de 3.219 (94 %) | Indicador poco discriminante en estos datos; se mantiene como atributo, sin peso en la segmentación. |
| Categoría | 6 categorías; 0 ventas sin categoría; 0 empates en la categoría principal por neto | Categoría preferida por neto, con desempate determinista. |
| Postventa | 70 órdenes (30 de 2025 y 40 de 2026); 69 asociadas a cliente | Atributo menor; cobertura baja. |
| Consentimiento | Maestra 2025: si 834, no 834, sin_registro 833. Las altas 2026 no tienen consentimiento en la maestra. HubSpot difiere de la maestra en 2 de 130 casos comparables (los cambios controlados de la fase 5.1) | Regla: gana el valor **más restrictivo**. |
| Territorio | Comuna solo para identidades 2025 (8 comunas, todas con CUT y censo); 800 identidades sin comuna | Atributo con nulos explícitos; se informa la cobertura. |
| Digital | Histórico 2025 identificado: 1.762 clientes. `compra_digital_2026`: 196 clientes, **todos de la demostración sintética** | Gold usa solo el histórico 2025. Las compras de demostración quedan **excluidas** de las métricas de comportamiento. |
| HubSpot | 180 vínculos deterministas y 20 prospectos sin identidad | Los prospectos van a una tabla separada. |

## 2. Arquitectura

```text
vw_int_ventas ─┐  (confirmadas ≤ corte)            ┌─ agg_venta (neto por venta: bruto − notas válidas ≤ corte)
notas válidas ─┘──────────────────────────────────▶│
productos ────────────────────────────────────────▶├─ agg_cliente_ventas (R, F, M, margen, canal, categoría, cohortes)
vw_int_postventa ─▶ agg_cliente_postventa ─────────┤
vw_int_clientes ──▶ población (3.301) ─────────────┤  LEFT JOIN 1:1 por customer_id (cada agregado ya tiene ese grano)
consentimiento (maestra ∧ HubSpot, más restrictivo)┤
silver_clientes.comuna ─▶ alias CUT ─▶ censo ──────┤
vw_int_web_actividad_2025 ─────────────────────────┘
                     ▼
     gold_c360_cliente (customer_id × corte × modalidad) ─▶ RFM + segmento ─▶ vistas de consumo ─▶ Power BI
     gold_c360_prospecto (HubSpot sin identidad) · gold_c360_conciliacion · gold_c360_cobertura · gold_c360_rfm_umbral
```

- **Regla anti-fanout:** cada fuente se preagrega a su grano final, sea `id_venta` o `customer_id`, antes de cualquier join. La tabla de clientes se construye con `LEFT JOIN` 1:1 desde la población, y después de cada join se verifica que sigan siendo 3.301 filas y 3.301 `customer_id` distintos.
- **Ejecución:** la publicación lee cada vista una sola vez, en una lectura consistente, y agrega en Python con pandas, que ya es parte del stack. Durante la verificación de la fase 5.2 un cruce entre vistas JSON sin índices tardó más de 120 s; materializar antes de cruzar lo evita.

## 3. Modelo lógico (migración 007)

| Objeto | Grano / PK | Contenido |
|---|---|---|
| `gold_c360_publicacion` | `publish_id` | Corte, modalidad (`retrospectiva` o `pit`), `version_reglas` (`c360.v1`), `run_id` y watermark de cada fuente, conteos, resultado de los controles, SHA-256 del contenido, ruta Parquet, tiempos y estado |
| `gold_c360_cliente` | (`fecha_corte`, `modalidad`, `customer_id`) + `publish_id` | Atributos de la sección 4, más RFM y segmento |
| `gold_c360_prospecto` | (`fecha_corte`, `modalidad`, `hs_object_id`) | Prospectos HubSpot sin identidad comercial: cohorte, consentimiento, lifecycle. Sin métricas comerciales. |
| `gold_c360_rfm_umbral` | (`publish_id`, `dimension`, `score`) | Límites, número de clientes y método de cada puntaje, para reproducibilidad |
| `gold_c360_conciliacion` | (`publish_id`, `concepto`) | Bruto, notas, neto, identificado, anónimo, notas huérfanas, diferencias |
| `gold_c360_cobertura` | (`publish_id`, `fuente`) | Clientes con dato, total y porcentaje por fuente |
| `vw_c360_vigente` | — | Última publicación exitosa por (`fecha_corte`, `modalidad`) |
| `vw_c360_segmentos` | — | Resumen por segmento: clientes, % de clientes, neto, % del neto, margen, ticket, contactables |
| `vw_c360_kpi` | — | KPIs ejecutivos de una fila (para la página de Power BI) |

## 4. Diccionario de atributos (`gold_c360_cliente`)

Todas las métricas comerciales usan ventas **confirmadas** con `fecha ≤ corte` y **notas válidas** con `fecha_emision ≤ corte`.

| Atributo | Tipo | Definición | Nulos y exclusiones |
|---|---|---|---|
| `customer_id` | texto | Identidad maestra (`CUS-` o `INT-`) | Nunca nulo. Gold no crea identidades. |
| `origen_identidad` | texto | `historico_2025` o `sintetico_2026` | — |
| `estado_identidad` | texto | `resuelto` o `revision` | El cliente en revisión se incluye con bandera. |
| `fecha_alta` | fecha | Desde la maestra | En modo PIT, las altas posteriores al corte quedan fuera de la población. |
| `es_comprador` | 0/1 | F ≥ 1 | — |
| `primera_compra`, `ultima_compra` | fecha | Mínimo y máximo de `fecha` | NULL si no hay compras. |
| `recencia_dias` | entero | `corte − ultima_compra` | NULL si no hay compras (no 0 ni ∞). |
| `antiguedad_dias` | entero | `corte − primera_compra` | NULL si no hay compras. |
| `frecuencia` | entero | Número de `id_venta` confirmadas distintas | 0 si no hay compras. |
| `venta_bruta_clp` | entero | Σ cantidad × precio unitario | 0 si no hay compras. |
| `notas_clp` | entero | Σ notas válidas de sus ventas | 0 si no hay notas. |
| `venta_neta_clp` (M) | entero | bruto − notas | 0 si no hay compras. |
| `ticket_promedio_clp` | entero | neto / frecuencia | NULL si F = 0. |
| `costo_clp` | entero | Σ cantidad × costo unitario | 0 si no hay compras. |
| `margen_clp` | entero | neto − costo. Las notas reducen el ingreso, no el costo (supuesto PoC) | 0 si no hay compras. |
| `margen_pct` | real | margen / neto | NULL si neto = 0. |
| `compras_12m`, `neto_12m_clp` | entero | Ventana (corte − 365 días, corte] | 0 si no hay compras en la ventana. |
| `compras_12m_previos` | entero | Ventana (corte − 730 días, corte − 365 días] | 0 si no hay compras en la ventana. |
| `recurrente` | 0/1 | F ≥ 2 | 0 si F ≤ 1. |
| `cohorte_primera_compra` | texto | Año-mes de la primera compra | NULL si no hay compras. |
| `inactivo_180d` | 0/1 | Recencia > 180 días | NULL si no hay compras. |
| `canal_preferido` | texto | Canal con mayor neto; empate → mayor número de compras → orden alfabético | NULL si no hay compras. |
| `omnicanal` | 0/1 | Compró en Online y en Tienda | 0 si tiene un solo canal o ninguno. |
| `participacion_online` | real | Neto Online / neto | NULL si neto = 0. |
| `categoria_preferida` | texto | Categoría con mayor neto; mismo desempate que el canal | NULL si no hay compras. |
| `n_categorias` | entero | Número de categorías distintas compradas | — |
| `postventa_ordenes`, `postventa_abiertas`, `postventa_garantia` | entero | Órdenes de sus ventas con `fecha_apertura ≤ corte` | 0 si no tiene órdenes. |
| `dias_resolucion_promedio` | real | Solo órdenes cerradas con ambas fechas | NULL si no hay órdenes cerradas. |
| `consentimiento_publicidad` | texto | Más restrictivo entre maestra y HubSpot (`no` > `sin_registro` > `si`) | `sin_registro` si no hay dato; nunca se presume `si`. |
| `fuente_consentimiento` | texto | `maestra`, `hubspot`, `ambas` o `ninguna` | — |
| `comuna`, `cut`, `region` | texto | Comuna declarada → alias CUT → catálogo geo | NULL y `territorio_disponible = 0` si falta. |
| `poblacion_comuna` | entero | Censo 2024 del CUT, como contexto territorial | NULL si no hay CUT. |
| `actividad_digital_2025_eventos` | entero | Eventos del histórico 2025 identificado | NULL si el cliente no tiene identidad digital (≠ 0). |
| `actividad_digital_2025_dias`, `interes_categoria_2025` | entero / texto | Días activos y categoría más vista con SKU verificable | NULL si no hay dato. |
| `hubspot_vinculado` | 0/1 | Tiene vínculo en `ident_hubspot_customer` | — |
| `r_score`, `f_score`, `m_score`, `fm_score` | 1–5 | Sección 5 | NULL si no es comprador. |
| `segmento` | texto | Sección 5 | Nunca nulo (incluye `sin_compras`). |
| `contactable` | 0/1 | Consentimiento = `si` | — |
| `oportunidad` | texto | `retencion`, `reactivacion`, `activacion`, `fidelizacion` o NULL | Solo se informa si `contactable = 1`. |

**Excluidos por diseño:** RUT, nombre, email, teléfono, `hs_object_id` en la tabla de clientes, compras digitales de demostración (`compra_digital_2026`) y eventos operacionales de Speed.

## 5. Estrategia RFM (fase 5.4)

**Población:** solo compradores (F ≥ 1, 3.219 al corte). Los 82 clientes sin compras forman el segmento `sin_compras` y no reciben puntaje.

### Puntajes

| Dimensión | Método | Justificación |
|---|---|---|
| R | **Umbrales de negocio en días, contrastados con la distribución** (corte 2026-11-28, 3.219 compradores): ≤ 14 → 5 (1.380; 42,9 %); 15–30 → 4 (507; 15,8 %); 31–90 → 3 (502; 15,6 %); 91–180 → 2 (225; 7,0 %); > 180 → 1 (605; 18,8 %) | R es bimodal y tiene cola larga; los cuantiles partirían el grupo de activos en cortes de días sin significado. Los días son interpretables en el dashboard. |
| F | **Quintiles por rango con empates promediados:** `pct = rank(method='average', pct=True)`; `score = ceil(5 × pct)` | Hay 70 valores distintos y la moda es 2: los empates comparten puntaje, por lo que los grupos no tienen exactamente 20 %. Se publica el tamaño real de cada grupo. |
| M | Igual que F, sobre la venta neta | Asimetría 1,18: los rangos neutralizan los extremos sin recortar datos. |
| FM | `round((F + M) / 2)` | F y M están muy correlacionados en estos datos; combinarlos evita segmentos vacíos. |

### Segmentos

Se asignan por prioridad: la primera regla que se cumple gana, así que cada cliente tiene un solo segmento.

| Prioridad | Segmento | Regla | Oportunidad (solo si `contactable`) |
|---|---|---|---|
| 1 | `sin_compras` | F = 0 | `activacion` |
| 2 | `nuevo` | `antiguedad_dias` ≤ 90 | `fidelizacion` |
| 3 | `alto_valor` | R ≥ 4 y FM ≥ 4 | — (cuidar) |
| 4 | `en_riesgo` | R ∈ {2, 3} y FM ≥ 3 | `retencion` |
| 5 | `inactivo` | R = 1 | `reactivacion` |
| 6 | `recurrente` | F ≥ 2 (resto) | — |
| 7 | `ocasional` | Resto (F = 1) | — |

- **Reproducibilidad:** misma entrada → mismos puntajes. Los umbrales efectivos se guardan en `gold_c360_rfm_umbral` y una prueba lo verifica.
- **Alcance de la segmentación:** es **descriptiva**. No es un modelo predictivo de abandono, no estima probabilidades y no se valida contra un resultado futuro. "En riesgo" significa recencia en descenso con valor histórico alto.
- **Consentimiento:** `oportunidad` solo se informa si el consentimiento efectivo es `si`. El resto aparece como "oportunidad no contactable" en los agregados.

## 6. Publicación, calidad y Point-in-Time

### Modalidades

| Modalidad | Fuentes que entran |
|---|---|
| `retrospectiva` | La versión vigente de cada fuente: geo, censo, HubSpot y comuna. |
| `pit` | Solo lo disponible al corte. HubSpot (ingerido el 30-11-2026 UTC), geo y censo (ingeridos el 29-11) quedan **fuera** para cortes anteriores, con cobertura informada en 0. Las ventas y notas posteriores al corte también quedan fuera. |

Para el dashboard se propone `retrospectiva` con corte 2026-11-28, y `pit` como evidencia de rigor.

### Publicación

- **Versionado:** `publish_id = c360-<corte>-<modalidad>-<huella>`. La huella combina las entradas (`run_id` y watermarks de cada fuente) con la versión de reglas.
- **Idempotencia:** si la huella coincide con una publicación existente, el resultado es `omitida`, sin nueva escritura.
- **Atomicidad:** una transacción escribe la publicación, los clientes, los prospectos, los umbrales, la conciliación y la cobertura.
- **Parquet:** la tabla de clientes se exporta por publicación (`export_parquet`, ya existente).
- **Auditoría:** se registra en `etl_runs` como fuente `gold_c360`.

### Controles (si alguno falla, no se publica)

1. Unicidad: filas = 3.301 = `customer_id` distintos, y PK única.
2. Identidades: los `customer_id` de Gold coinciden exactamente con los de `vw_int_clientes`; no hay altas creadas por Gold.
3. Conciliación de neto: identificado (Σ `venta_neta_clp`) + anónimo = total confirmado al corte (neto). Diferencia 0. Perfilamiento al 2026-11-28: CLP 95.243.683.510 + 5.229.479.775 = 100.473.163.285.
4. Conciliación de bruto y notas: la diferencia queda trazada a las notas huérfanas o inválidas (1 huérfana).
5. Frecuencia: Σ `frecuencia` = ventas confirmadas identificadas.
6. Rangos: los puntajes RFM están en 1–5 si F ≥ 1 y son NULL si F = 0; el segmento nunca es nulo.
7. PII: ninguna columna con RUT, email, teléfono ni nombre, verificado por lista blanca de columnas y por patrones.
8. Separación digital: 0 contribuciones de `demo_sintetica`, `compra_digital_2026` u `operacional_speed`.
9. Coherencia del consentimiento: si alguna fuente dice `no`, el valor efectivo es `no`; `contactable` implica `si`.

## 7. Pruebas de aceptación

| Prueba | Criterio |
|---|---|
| Unicidad del grano | PK única; 3.301 filas por corte y modalidad retrospectiva |
| Conservación de identidades | Conjunto de `customer_id` igual a la maestra; HubSpot no aporta identidades |
| Importes sin duplicar | Fixture con cliente omnicanal, varias notas y despachos: Σ neto Gold = Σ neto Silver |
| Clientes sin compras | F = 0, métricas NULL o 0 según el diccionario, segmento `sin_compras` |
| Clientes sin CRM (altas 2026) | Presentes, con consentimiento `sin_registro` y territorio NULL |
| Prospectos sin identidad | En `gold_c360_prospecto`, nunca en la tabla de clientes |
| Consentimiento restrictivo | Maestra `si` + HubSpot `no` → `no`; sin dato → `sin_registro`; `contactable` solo si `si` |
| Sin territorio | NULL más bandera; cobertura informada |
| Compras anónimas | Fuera de los clientes, dentro de la conciliación; diferencia 0 |
| Segmentación reproducible | Dos publicaciones con las mismas entradas dan las mismas huellas, puntajes y umbrales; los empates comparten puntaje |
| Cortes temporales | Una venta, nota o alta posterior al corte no afecta la publicación; en PIT, HubSpot y geo se excluyen según la ingesta |
| Sin PII directa | Lista blanca de columnas y escaneo de patrones de RUT, email y teléfono |
| Separación digital sintética | Emitir eventos de demostración no altera Gold |
| Idempotencia | Republicar con las mismas entradas → `omitida` |
| Regresión | Suites completas (84 + 8) y SHA-256 de los 16 originales |

## 8. Consumo en Power BI (una página)

- **KPIs:** clientes, compradores, venta neta, margen %, ticket promedio, % de la venta en clientes anónimos.
- **Visuales:**
  - barras de clientes y venta neta por segmento;
  - tabla de oportunidades contactables por tipo;
  - tendencia mensual de la venta neta, de compradores 2025 frente a 2026;
  - cobertura de fuentes.
- **Etiquetas:** fecha de corte, modalidad, `publish_id` y la marca "datos 2026 sintéticos".
- **Consumo:** Power BI lee el Parquet de la publicación o las vistas `vw_c360_*`. Sin infraestructura adicional.

## 9. Limitaciones y decisiones pendientes

**Limitaciones:**

1. La retención (80 %) y la inactividad están fijadas por diseño en el simulador: describen el escenario sintético, no comportamiento real.
2. La omnicanalidad (94 %) no discrimina entre clientes en estos datos.
3. El territorio solo existe para identidades 2025 y abarca 8 comunas. La comuna declarada es del cliente, no de la tienda.
4. La actividad digital se limita al histórico 2025: 1.762 clientes, sin sesiones ni conversión. No hay compras digitales reales de 2026.
5. El margen no ajusta el costo por devoluciones (supuesto PoC).
6. En PIT con corte 2026-11-28, HubSpot, geo y censo no están disponibles, porque se ingirieron después.
7. El origen del simulador sigue con acceso restringido. No afecta a Gold, que lee Silver.

**Decisiones pendientes (tuyas):**

1. Modalidad por defecto del dashboard: retrospectiva (recomendada) o PIT.
2. Umbrales de R en días: ≤14, 15–30, 31–90, 91–180, >180.
3. Definición de "nuevo": antigüedad ≤ 90 días.
4. Si el cliente en `revision` entra al RFM o queda solo con bandera.
5. Si la publicación oficial cubre un solo corte (2026-11-28) o también 2025-12-31 como comparación.

## 10. Implementación (29-11-2026)

### Componentes

| Componente | Archivo | Detalle |
|---|---|---|
| Migración 007 | `sql/intelligence/007.sql` | Tablas de publicación, clientes, prospectos, umbrales RFM, conciliación, cobertura, cohortes y exclusiones; vistas `vw_c360_vigente`, `vw_c360_segmentos` y `vw_c360_kpi` |
| Pipeline | `src/tnr/gold/cliente360.py` | `build` (en memoria, lectura consistente), `publish` (atómica, idempotente, Parquet) y `status` |
| CLI | `tnr c360 init`, `publish --corte --modalidad` y `status --warehouse …` | — |
| Pruebas | `tests/test_c360.py` | 9 pruebas que cubren las 15 de aceptación más los controles temporales y de población |

### Decisiones definitivas aplicadas

**Fechas:**

| Fecha | Qué es |
|---|---|
| Negocio | La fecha del hecho. |
| Disponibilidad | Para hechos transaccionales internos (ventas, notas, postventa, altas, eventos web históricos) es la fecha de negocio. Para HubSpot, geo y censo es su ingesta. Para los atributos del CRM sin historial (consentimiento, comuna) **no se reconstruye** en PIT. |
| Publicación | `ts_publicacion`. |

La fecha de carga al warehouse (29 y 30-11-2026) no es disponibilidad de negocio.

**Población por corte:** identidades con `fecha_alta ≤ corte`.
- 2025-12-31: 2.501 identidades. Las 800 altas 2026 quedan en `gold_c360_exclusion` con motivo `alta_posterior_al_corte`.
- 2026-11-28: el universo actual, 3.301.

**Exclusiones de calidad:** `CUS-002501` (en revisión) se mantiene con `calidad_identidad='revision'`, `elegible_rfm=0` y segmento `no_elegible_calidad`, sin puntajes ni oportunidad.

**Ventanas:**
- R: días desde la última compra confirmada hasta el corte, considerando todo el historial.
- **F y M: ventana móvil de 12 meses**, (corte − 364 días, corte]. F cuenta `id_venta` confirmadas distintas (grano venta = pedido) y M suma la venta neta (bruto − notas válidas al corte).
- La frecuencia, el neto y el margen históricos se publican como columnas descriptivas.

**Puntajes y segmentos:**
- R por días (0–14, 15–30, 31–90, 91–180, >180).
- F y M con `ceil(5 × rango_porcentual_promedio)`: los empates comparten puntaje.
- FM = `(F + M + 1) // 2`.
- Prioridad de segmentos: `no_elegible_calidad` > `sin_compras` > `nuevo` (primera compra hace < 90 días) > `alto_valor` > `en_riesgo` > `inactivo` > `recurrente` > `ocasional`.

**Consentimiento y oportunidades:**
- Retrospectiva: consentimiento efectivo vigente al publicar, aplicando el más restrictivo entre maestra y HubSpot.
- PIT: consentimiento, `contactable` y `oportunidad` quedan NULL (`no_reconstruido_pit`).

**Retrospectiva:** `enriquecimiento_posterior = 1` en las filas que usan fuentes disponibles después del corte. La cobertura informa `disponible_desde` y `posterior_al_corte` de cada fuente.

**Censo:** `comuna_poblacion_censo` describe la comuna (agregado), no al cliente.

### Resultados (copia `simulador/.salidas/c360-f53`)

| Publicación | Clientes | Elegibles RFM | Prospectos | Tiempo | Controles | Diferencias de conciliación |
|---|---|---|---|---|---|---|
| 2025-12-31 retrospectiva | 2.501 | 2.500 | 20 | 1,5 s | 13/13 | 0 |
| 2025-12-31 pit | 2.501 | 2.500 | 0 | 1,3 s | 13/13 | 0 |
| 2026-11-28 retrospectiva | 3.301 | 3.219 | 20 | 1,9 s | 13/13 | 0 |
| 2026-11-28 pit | 3.301 | 3.219 | 0 | 1,8 s | 13/13 | 0 |

- **Conciliación 2025-12-31:**
  - neto total **CLP 48.055.496.260**, igual a la venta neta 2025 del baseline (fase 1);
  - identificado CLP 45.657.767.850 + anónimo CLP 2.397.728.410;
  - 60 notas 2026 excluidas por ser posteriores al corte y 1 nota huérfana.
- **Conciliación 2026-11-28:** neto total CLP 100.473.163.285 = identificado CLP 95.243.683.510 + anónimo CLP 5.229.479.775. Margen 34,3 %.
- **Segmentos 2026-11-28:** `alto_valor` 1.252, `recurrente` 671, `inactivo` 605, `en_riesgo` 424, `nuevo` 260, `sin_compras` 81, `ocasional` 7, `no_elegible_calidad` 1.
- **Oportunidades contactables:** 322 (195 de reactivación y 127 de retención). No hay activación ni fidelización contactables, porque las altas 2026 no tienen consentimiento `si`.
- **Retrospectiva frente a PIT:** difieren **solo** en consentimiento, contacto, territorio, vínculo HubSpot y marca de enriquecimiento. Las métricas comerciales, RFM, segmentos y digitales son idénticas.
- **Conservación:** ventas, identidades, HubSpot, conciliación web y Silver quedaron sin cambios.
- **Idempotencia:** republicar con las mismas entradas da `omitida`.

### Hallazgos durante la implementación

- **Control de PII:** con pandas 3 el texto usa dtype `str` y no `object`, así que el control revisaba 0 columnas. Se corrigió y una prueba ahora fuerza un email en la comuna para verificar que bloquea. Las publicaciones previas a la corrección se descartaron y se rehicieron sobre una copia nueva.
- **Cobertura de consentimiento:** ahora cuenta solo los clientes con alguna fuente; los que reciben `sin_registro` por defecto no cuentan.

### Verificaciones de cierre

#### Población fuera del RFM

3.301 − 3.219 = **82** identidades fuera del RFM:

- **81** `sin_compras`: identidad resuelta, sin compras confirmadas al corte.
- **1** `no_elegible_calidad` (`CUS-002501`, en revisión, que además no tiene compras). Con la prioridad de segmentos, la calidad de identidad se evalúa antes que la condición de comprador.

#### Definiciones formales

| Métrica | Fórmula | Numerador / denominador | Nulo |
|---|---|---|---|
| `recurrente` (cliente) | `frecuencia ≥ 2`; la frecuencia es el número de ventas confirmadas distintas hasta el corte (todo el historial) | — | Nunca nulo (0 si F ≤ 1) |
| Tasa de recurrencia (agregado) | Σ `recurrente` / Σ `es_comprador` | Compradores con ≥ 2 compras / compradores al corte | — |
| `retenido_12m` (cliente) | 1 si `compras_12m_previos ≥ 1` y `compras_12m ≥ 1`; 0 si `compras_12m_previos ≥ 1` y `compras_12m = 0` | Ventana actual (corte − 364 d, corte]; previa (corte − 729 d, corte − 364 d) | NULL si no compró en la ventana previa: no forma parte de la base |
| Tasa de retención 12 m (agregado, `vw_c360_kpi`) | Σ `retenido_12m` / número de `retenido_12m` no nulos | Clientes que compraron en la ventana previa y también en la actual / clientes que compraron en la ventana previa | NULL si la base es 0 (corte 2025-12-31: no hay datos de 2024) |
| `inactivo_180d` (cliente) | `recencia_dias > 180` | — | NULL si no es comprador |
| Inactivos (agregado) | Σ `inactivo_180d` | Conteo; como tasa, se divide por los compradores | — |
| `nuevo_90d` (activación reciente) | `antiguedad_dias < 90`: primera compra en los últimos 90 días, corte incluido | — | NULL si no es comprador |
| Activación (oportunidad) | Segmento `sin_compras` y `contactable = 1` | Identidades resueltas sin compras con consentimiento `si` | — |

Los valores de retención y de inactividad reflejan parámetros del simulador (cohorte inactiva fija y recompra programada): no son comportamiento real.

#### Margen comercial

`margen_clp = venta_neta_clp − costo_clp`. Las notas de crédito reducen el ingreso, pero **el costo no se ajusta por devoluciones**: no hay evidencia de reingreso de mercadería. Es margen comercial, no utilidad.

#### Alcance real del Point-in-Time (aproximación documentada)

- **Hechos internos:** se filtran por **fecha de negocio** (`fecha`, `fecha_emision`, `fecha_apertura`/`fecha_cierre`, `fecha_alta`). **No** se usan `published_at` ni `updated_at` del simulador como fecha de disponibilidad.
- **Revisiones:** Silver conserva solo la revisión vigente. `int_revisiones` guarda revisiones y huellas, no valores, por lo que **no es posible reconstruir el estado histórico** de una venta o postventa revisada. En 2026 hubo 440 ventas y 26 órdenes de postventa con una segunda revisión.
- **Exposición verificada en los dos cortes publicados:**
  - 2025-12-31: ninguna venta, nota, postventa ni identidad usada tiene revisión ni actualización posterior al corte.
  - 2026-11-28: 0 filas con `updated_at` posterior al fin del corte (2026-11-29T03:00Z); las 440 ventas revisadas se actualizaron antes.
  - En estos dos cortes, la aproximación coincide con una reconstrucción completa.
- **Cortes intermedios:** una venta con fecha anterior al corte pero confirmada o cancelada después se clasificaría con su estado final. **No se garantiza PIT estricto** para esos cortes; para lograrlo haría falta conservar los valores de cada revisión.
- **Enriquecimientos:** HubSpot, geo y censo se rigen por su ingesta. El consentimiento y la comuna del CRM no se reconstruyen.

#### Control de datos personales: alcance

- **Cobertura:** detección por patrones (RUT `\d{7,8}-[\dkK]`, email y teléfono móvil chileno) sobre **todas las columnas no numéricas** de las tablas publicadas de clientes, prospectos y exclusiones, de cualquier dtype (object, str de pandas 3, category). Si detecta algo, la publicación se bloquea.
- **Esquema:** una lista blanca excluye RUT, nombre, email, teléfono y `hs_object_id` de la tabla de clientes.
- **No es una garantía de anonimización:**
  - `customer_id` es un seudónimo;
  - combinaciones de atributos (comuna, fechas, montos) pueden ser cuasi-identificadoras;
  - Gold es un insumo analítico interno, no un conjunto anonimizado para publicación abierta.
- **Pruebas:** `test_sin_pii_y_control_bloqueante` (email en la comuna) y `test_control_pii_inspecciona_prospectos_y_todo_texto` (teléfono en prospectos; RUT en una columna category).

#### Incidencias registradas (con regresión)

1. Control de datos personales inefectivo con pandas 3 (dtype `str`) → `test_sin_pii_y_control_bloqueante`. Se amplió después a todas las columnas no numéricas y a prospectos y exclusiones → `test_control_pii_inspecciona_prospectos_y_todo_texto`.
2. Máscara de elegibles desalineada tras reindexar → la detectó el control `rfm_rangos`; cubierta por `test_segmentos_exclusivos_rfm_y_calidad`.
3. Cobertura de consentimiento inflada por `sin_registro` por defecto → la cobertura ahora cuenta solo clientes con fuente (evidencia `03-cobertura.json`).
