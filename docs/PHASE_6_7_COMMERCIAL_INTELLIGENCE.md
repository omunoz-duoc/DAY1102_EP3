# Fases 6 + 7 · Inteligencia comercial, modelo dimensional y oportunidades (diseño)

**Estado:** diseño aprobado e implementado el 29-11-2026 (sección 11). El commit funcional queda pendiente de revisión.
**Base:** `feature/commercial-intelligence` en `a7712c8`.
**Producto final:** un dashboard ejecutivo de una página en Power BI Desktop. Sin fuentes, frameworks, machine learning, cloud ni aplicaciones nuevas.

## 1. Inventario y reutilización

Revisado sobre `simulador/.salidas/c360-f53`, en modo solo lectura.

| Objeto existente | Estado | Decisión |
|---|---|---|
| `vw_int_ventas`, `vw_int_pedidos`, `vw_int_notas_credito`, `vw_int_productos`, `vw_int_ubicaciones` | Silver unificada 2025–2026 | **Fuente** del hecho y de las dimensiones |
| `gold_mart_ventas` (baseline) | Solo corte 2025-12-31 (36.641 filas); reglas de notas del pipeline original | No se extiende: no cubre 2026. Se usa como **referencia de conciliación** del corte 2025 |
| `gold_mart_cliente_360` y `gold_mart_conciliacion_ventas` (baseline) | 2025 | Se mantienen; no se duplican |
| `gold_c360_*` y `vw_c360_*` (fases 5.3 + 5.4) | Versionados, conciliados y con RFM | **Fuente** de `dim_cliente`, de los segmentos y de las reglas A, B y C |
| Notas válidas por venta (`cliente360.build`) | Regla certificada (fecha ≤ corte, ≥ fecha de venta, acumulado ≤ bruto) | **Se extrae a una función compartida** para que hecho y Cliente 360 usen el mismo cálculo |
| `silver_ext_calendario` (14 eventos) | Curado y versionado | Atributos de `dim_fecha` y base de la regla D |
| `silver_ext_alias_geo` (comercial) y `silver_ext_geo` | Alias de tienda `candidata` por nombre; T01 pendiente; T18 virtual | Atributos de `dim_tienda`, con su estado |
| `gold_mart_stock_ubicacion` y `silver_inventario` | 1 snapshot (2025-12-26), 10 filas, 1 ubicación y 0 movimientos en la copia | **Fuera de alcance:** cobertura insuficiente para recomendaciones de inventario |
| `int_web_compra` y `vw_int_web_*` | Conciliación de demostración y actividad 2025 | No entran al hecho: la actividad digital llega solo por atributos de `dim_cliente` |

## 2. Perfilamiento de cobertura y grano

| Hallazgo | Evidencia |
|---|---|
| Grano venta = pedido de una línea | 2025: 36.643 ventas = 36.643 pedidos distintos, 0 nulos, 0 con `id_pedido ≠ PED-id_venta`. 2026: 40.100 = 40.100, y el contrato de `intelligence` lo exige. Cada venta tiene un solo `id_producto` y cantidad 1–3. |
| Canal y modalidad | Online → `despacho` (19.568) o `retiro_tienda` (6.769); Tienda → `entrega_en_tienda` (50.304). No hay otras combinaciones. |
| Dimensiones completas | 45 SKU (6 categorías, 27 subcategorías), 0 ventas sin producto en catálogo; 18 tiendas (T01–T18), 0 nulas |
| Cobertura de fechas | 2025: 336 fechas (días 1–28; ninguna > 28). 2026: 332 fechas (01-01 al 28-11; 24 son > 28). 0 fechas cubiertas sin ventas. |
| Comparables | 308 pares mes-día (días 1–28, enero a noviembre). 2025: 31.843 ventas, bruto CLP 41.580.255.330. 2026: 37.155 ventas, CLP 48.847.243.495. **Variación +17,48 %** (sintética). |
| Día de la semana | 44 días de cada día de la semana en cada año (cada mes comparable tiene 4 semanas exactas). Efecto de composición: CLP 83, nulo. |
| Acumulados (no comparables) | 2025: CLP 48.069.794.070 (36.641 ventas). 2026: CLP 52.458.720.116 (40.000). |
| Eventos | Black Friday: 2 de 4 días cubiertos en cada año. Navidad 2026 aún no ocurre. Los índices frente a la referencia (mismos días de la semana, 4 semanas previas) cambian de signo entre años; por ejemplo, CyberDay 2025 −7,3 % y 2026 +18,8 %. El simulador **no modela eventos**. |
| Identidad | 94,98 % de las ventas y 94,8 % del bruto tienen `customer_id` |
| Clientes (2026-11-28, retrospectiva) | Activos 12 m: 3.132. Activos 90 d: 2.389. Recurrentes: 3.172. Contactables: 832 (alto_valor 321, inactivo 195, recurrente 189, en_riesgo 127). `sin_compras` contactables: 0 (81 con `sin_registro`). |

## 3. Modelo dimensional (estrella única)

```text
                    dim_fecha (fecha_key)
                          │ 1
dim_producto ─1──*── fact_ventas ──*──1─ dim_tienda
                          │ *    │ *
                          1      1
              dim_canal_modalidad   dim_cliente (cliente_key; incluye ANONIMO)
```

### Hecho

**`fact_ventas` · grano: una venta confirmada al corte** (= un pedido de una línea, según el contrato verificado), por publicación.

| Columna | Descripción |
|---|---|
| `publish_id`, `id_venta` | PK; `id_venta` es una dimensión degenerada |
| `fecha_key` | Entero `AAAAMMDD` |
| `producto_key`, `tienda_key`, `canal_modalidad_key`, `cliente_key` | Claves de integración; `'-1'` si son desconocidas o anónimas |
| `cantidad`, `venta_bruta_clp`, `notas_clp`, `venta_neta_clp`, `costo_clp`, `margen_clp` | Medidas aditivas. Las notas vienen **preagregadas por venta** con la regla compartida |
| `origen_datos` | `historico_2025` o `sintetico_2026` |
| `comparable_yoy` | 0/1 |

### Dimensiones

| Dimensión | Grano / PK | Atributos | Miembro desconocido |
|---|---|---|---|
| `dim_fecha` | Fecha (2025-01-01 a 2026-12-31) | Año, mes, día, día de la semana, semana ISO, `cobertura_datos` (`cubierta`, `sin_cobertura`, `futura`), `comparable_yoy`, `evento_id`, `evento_tipo`, `evento_nombre` (sin solapes verificados; si hubiera uno, la publicación falla) | — |
| `dim_producto` | `id_producto` | Categoría y subcategoría (catálogo vigente) | `-1` «Sin producto» |
| `dim_tienda` | `id_tienda` | Etiqueta, tipo (`tienda` o `virtual`), comuna, CUT y región **candidatas** con `estado_ubicacion` (`candidata`, `pendiente` o `virtual`) | `-1` |
| `dim_canal_modalidad` | 3 combinaciones | Canal y modalidad | `-1` |
| `dim_cliente` | `cliente_key` = `customer_id` | Atributos de la publicación C360 **retrospectiva** del mismo corte: segmento, puntajes RFM, consentimiento, `contactable`, cohorte, origen, calidad, comuna y región, digital 2025 | `ANONIMO`, con segmento `anonimo` |

### Decisiones del modelo

- **Una sola dimensión para canal y modalidad (junk dimension):** la modalidad depende del canal, y dos dimensiones de 2 y 3 filas agregarían relaciones sin valor. Equivale a `dim_canal` + `dim_modalidad` con un único camino de filtro.
- **Sin SCD Tipo 2:** no hay historial confiable de cambios en productos, tiendas ni clientes (ver el Point-in-Time de las fases 5.3 + 5.4). Cada publicación es una foto del corte.
- **Cliente 360 y RFM:** atributos de `dim_cliente` (1:\*), con un único camino de filtro. Las medidas de cliente (por ejemplo, el neto histórico de C360) **no** se suman en el hecho: los KPIs de venta salen del hecho y los de clientes, de `dim_cliente`. Así no hay relaciones ambiguas ni importes multiplicados.
- **Anónimos:** las 3.849 ventas sin `customer_id` apuntan a `ANONIMO`. Sus importes cuentan en los totales y quedan fuera de los KPIs por cliente.

## 4. KPIs certificados

Valores calculados en el servidor (`gold_ci_kpi`), con los que las medidas DAX se concilian.

| KPI | Fórmula | Grano / filtros | Ventana | Denominador | Unidad | Exclusiones y limitaciones |
|---|---|---|---|---|---|---|
| Ventas brutas | Σ cantidad × precio | Hecho; ventas confirmadas | Periodo seleccionado (fecha de negocio ≤ corte) | — | CLP | Sin pendientes ni canceladas |
| Notas de crédito | Σ notas válidas preagregadas por venta | Hecho | Igual | — | CLP | Excluye huérfanas, anteriores a la venta, posteriores al corte y excedentes |
| Ventas netas | Bruto − notas | Hecho | Igual | — | CLP | — |
| Costo comercial | Σ cantidad × costo unitario | Hecho | Igual | — | CLP | Costo de la mercadería vendida; sin ajuste por devoluciones |
| Margen comercial | Neto − costo | Hecho | Igual | — | CLP | **No es utilidad:** no descuenta gastos operativos, logística ni impuestos |
| Margen % | Margen / neto | Hecho | Igual | Neto | % | NULL si el neto es 0 |
| Ticket promedio | Neto / número de ventas | Hecho | Igual | Ventas confirmadas distintas (= pedidos) | CLP por venta | Incluye anónimos (es un KPI de venta, no de cliente) |
| Clientes activos | Clientes distintos con ≥ 1 venta | Hecho sin `ANONIMO` | Últimos 12 meses (corte − 364 d) | — | Clientes | Solo identidades; 5 % de las ventas son anónimas |
| Clientes recurrentes | Clientes con ≥ 2 ventas | `dim_cliente` (C360: `recurrente`) | Historial hasta el corte | Compradores (para la tasa) | Clientes / % | Fijado en parte por el simulador |
| Variación interanual comparable | (Neto 2026 / neto 2025) − 1 | Hecho con `comparable_yoy = 1` | Pares mes-día 1–28, enero–noviembre, ≤ corte | Neto 2025 comparable | % | Excluye los días 29–31 y diciembre; **separada de los acumulados** |
| Cobertura de identidad | Ventas con cliente / ventas | Hecho | Periodo | Ventas confirmadas | % (también sobre el neto) | — |
| Clientes contactables | `contactable = 1` | `dim_cliente` | Vigente al publicar | Clientes elegibles (para la tasa) | Clientes | Consentimiento efectivo `si` e identidad resuelta |

## 5. Comparación temporal

- **`comparable_yoy = 1`** solo en fechas `(mes, día)` con día ≤ 28, mes ≤ 11 y presentes en ambos años, sin pasar el corte. Son 308 pares.
- **Fechas fuera de cobertura** (2025 días 29–31 y diciembre después del 28) quedan como `sin_cobertura` en `dim_fecha`: **no son ventas cero** y no entran en la comparación.
- **Acumulados:** se informan aparte (2025: 336 días; 2026: 332 días). Nunca se usan para calcular la variación interanual.
- **Día de la semana:** en los pares comparables cada día de la semana aparece 44 veces por año, así que el efecto de composición es nulo y se documenta. `gold_ci_yoy` publica la mezcla por día de la semana como control.
- **Publicación `gold_ci_yoy`:** por mes, días comparables, neto, bruto, ventas y clientes de cada año, y la variación. Una fila de total comparable más una fila de acumulados claramente separada.

## 6. Oportunidades (4 reglas, versión `opp.v1`)

Todas reutilizan los segmentos y el consentimiento de C360. Las oportunidades de contacto exigen `contactable = 1`, que implica consentimiento efectivo `si` e identidad resuelta.

| Regla | Entidad | Condición | Acción sugerida | Prioridad (justificable) | Restricciones |
|---|---|---|---|---|---|
| **A** Reactivación de clientes valiosos con recencia deteriorada | Cliente | (`segmento = en_riesgo`) o (`segmento = inactivo` y neto histórico ≥ p60 de los compradores) | Contacto de reactivación | Alta si el neto histórico ≥ p80 o R = 1 con FM ≥ 3; media en otro caso | Solo `contactable`; los no contactables quedan con estado `no_contactable` |
| **B** Retención de alto valor | Cliente | `segmento = alto_valor` | Programa de cuidado o fidelización | Alta si M = 5; media si M = 4 | Contacto solo si `contactable`; sin contacto, la acción es interna (servicio) |
| **C** Activación sin compras | Segmento | `segmento = sin_compras` | Bienvenida o primera compra | Según el número de elegibles | Hoy: **0 elegibles** (81 con `sin_registro`). Se registra 1 oportunidad de segmento con estado `no_contactable` y evidencia «0/81 con consentimiento». No se alteran datos. |
| **D** Planificación por categoría y evento | Categoría × tipo de evento | Para eventos del calendario con **cobertura completa en ambos años**: índice de la categoría frente a la referencia (mismos días de la semana, 4 semanas previas) > +10 % **en ambos años** | Priorizar la categoría en la planificación comercial del próximo evento de ese tipo | Media como máximo, por la baja evidencia; además «evidencia_insuficiente» si la cobertura es parcial o los signos no coinciden | Sin causalidad, sin pronóstico de demanda y **sin recomendaciones de inventario** (cobertura de stock insuficiente). Con los datos actuales se espera mayoritariamente «evidencia_insuficiente», porque el simulador no modela eventos. |

### Registro por oportunidad (`gold_ci_oportunidad`)

| Campo | Contenido |
|---|---|
| `oportunidad_id` | Huella de regla + versión + entidad + corte |
| `tipo` | A, B, C o D |
| `fecha_generacion` | `ts_publicacion` |
| `entidad_tipo` / `entidad_id` | `customer_id`, `segmento` o `categoria|tipo_evento` |
| `regla`, `version_regla` | — |
| `evidencia` | JSON con R, F, M, neto histórico y percentil, o índices por año y días cubiertos |
| `accion_sugerida` | — |
| `prioridad`, `prioridad_motivo` | — |
| `restricciones` | — |
| `estado_elegibilidad` | `elegible`, `no_contactable`, `no_elegible_calidad` o `evidencia_insuficiente` |

## 7. Persistencia y consumo (migración 008)

### Tablas

- `gold_ci_publicacion` (`publish_id`, corte, `c360_publish_id`, huella del contenido, controles, rutas Parquet).
- `gold_ci_fact_ventas`.
- `gold_ci_dim_fecha`, `gold_ci_dim_producto`, `gold_ci_dim_tienda`, `gold_ci_dim_canal_modalidad`, `gold_ci_dim_cliente`.
- `gold_ci_kpi` (KPI, valor, periodo, filtro, versión).
- `gold_ci_yoy`.
- `gold_ci_oportunidad`.
- Vistas: `vw_ci_vigente_*` (última publicación) y `vw_ci_oportunidades_resumen`.

### Publicación

- Atómica (una transacción), versionada por huella e idempotente (`omitida` si se repite), auditada en `etl_runs` (fuente `gold_ci`).
- Depende de una publicación C360 retrospectiva existente para el mismo corte; si no existe, falla.
- Corte por defecto: 2026-11-28.

### Consumo desde Power BI Desktop

- **Formato:** un Parquet por tabla de la publicación vigente, en `simulador/.salidas/<copia>/powerbi/<publish_id>/`. Se copia a una carpeta estable `powerbi/vigente/` junto con un `manifiesto.json` con las huellas SHA-256.
- **Por qué Parquet:** Power BI Desktop lo lee con su conector nativo, conserva tipos y no requiere controladores ODBC para SQLite.
- **Modelo semántico:** 5 relaciones 1:\* con filtro en una sola dirección, sin relaciones bidireccionales ni muchos a muchos.
- **DAX mínimo:**
  - `[Venta Neta] = SUM(fact[venta_neta_clp])`;
  - `[Margen %] = DIVIDE([Margen], [Venta Neta])`;
  - `[Ticket] = DIVIDE([Venta Neta], DISTINCTCOUNT(fact[id_venta]))`;
  - `[Neto Comparable] = CALCULATE([Venta Neta], dim_fecha[comparable_yoy] = 1)`;
  - `[Var. Interanual] = DIVIDE([Neto Comparable 2026], [Neto Comparable 2025]) − 1`;
  - `[Clientes Activos 12m]`, sobre el hecho filtrado sin `ANONIMO`;
  - `[Contactables]`, sobre `dim_cliente`.
- **Una página:**
  - KPIs: neto, margen %, ticket, variación interanual comparable, cobertura de identidad;
  - tendencia mensual comparable 2025 frente a 2026;
  - neto por categoría;
  - segmentos de clientes;
  - tabla de oportunidades A–D con su estado.

## 8. Controles y pruebas de aceptación

| Prueba | Criterio |
|---|---|
| Unicidad del grano | (`publish_id`, `id_venta`) único; `id_venta` = `PED-…` 1:1 |
| Integridad referencial | Toda clave del hecho existe en su dimensión (o es `-1`/`ANONIMO`); 0 huérfanos |
| Sin fan-out | Filas del hecho = ventas confirmadas al corte; notas preagregadas (fixture con 2 notas por venta) |
| Conciliación exacta | Σ bruto, notas, neto y costo del hecho = Silver = conciliación C360 del mismo corte; 2025-12-31 = CLP 48.055.496.260 |
| Clientes y anónimos | `dim_cliente` = población C360 + `ANONIMO`; ventas anónimas = conciliación C360 |
| Comparación temporal | `comparable_yoy` solo en los 308 pares; el total comparable se recalcula de forma independiente |
| Fechas sin cobertura | Días 29–31 de 2025 marcados `sin_cobertura`; ninguna medida igual a 0 inventada |
| Consentimiento restrictivo | Oportunidades de contacto solo con `contactable = 1`; regla C sin consentimiento → `no_contactable`, sin datos alterados |
| Reglas reproducibles | Misma entrada → mismos `oportunidad_id`, prioridades y evidencia |
| Trazabilidad | Cada oportunidad tiene regla, versión, evidencia y estado; la regla D marca `evidencia_insuficiente` con cobertura parcial |
| Idempotencia | Republicar → `omitida`; Parquet con huellas estables |
| Capas anteriores | Silver, C360, HubSpot y Speed sin cambios |
| Sin PII | Control por patrones en todas las columnas no numéricas de todas las tablas publicadas; lista blanca de columnas |
| Regresión | Suites completas y SHA-256 de los 16 originales |

## 9. Limitaciones

1. Datos 2026 sintéticos: la variación (+17,48 %), la retención, la omnicanalidad y la estacionalidad son parámetros del simulador.
2. El simulador no modela eventos: los índices de la regla D son descriptivos y mayormente no concluyentes.
3. Stock sin cobertura útil: no hay recomendaciones de inventario.
4. La ubicación de las tiendas es candidata por nombre; T01 está pendiente y T18 es virtual.
5. El grano "pedido de una línea" es una propiedad de los datos actuales; si aparecieran pedidos con varias líneas, el contrato del hecho debería cambiar a nivel de línea.
6. No hay historial de cambios de dimensiones (sin SCD); cada publicación es una foto.
7. Point-in-Time: hereda la aproximación por fecha de negocio de las fases 5.3 + 5.4.

## 10. Decisiones pendientes

1. Umbral de "cliente valioso" en la regla A: neto histórico ≥ p60 de los compradores.
2. Umbral de la regla D: índice > +10 % en ambos años con cobertura completa.
3. Cortes publicados en el modelo dimensional: solo 2026-11-28 (recomendado) o también 2025-12-31.
4. Formato de consumo: Parquet (recomendado) o CSV.
5. Si la regla B genera también acciones internas para alto valor no contactable, o solo contacto.

## 11. Implementación (29-11-2026)

### Componentes

| Componente | Archivo | Detalle |
|---|---|---|
| Migración 008 | `sql/intelligence/008.sql` | Tablas `gold_ci_publicacion`, `gold_ci_fact_ventas`, las cinco `gold_ci_dim_*`, `gold_ci_kpi`, `gold_ci_comparacion` y `gold_ci_oportunidad`; vistas `vw_ci_vigente` y `vw_ci_oportunidades_resumen` |
| Regla compartida | `cliente360.ventas_netas` | Notas válidas preagregadas por venta, extraídas de `cliente360.build` sin cambiar su resultado: las 4 publicaciones C360 se republican como `omitida`, con la misma huella |
| Pipeline | `src/tnr/gold/inteligencia.py` | `build` (lectura consistente), `publish` (atómica, idempotente por huella, auditada en `etl_runs` como `gold_ci`, 14 controles bloqueantes) y `_export` |
| CLI | `tnr ci init`, `publish --corte` y `status --warehouse …` | — |
| Pruebas | `tests/test_ci.py` | 9 pruebas que reutilizan el fixture de C360 y agregan un calendario mínimo |

### Decisiones aplicadas

**Grano y dimensiones:**
- Grano: una venta confirmada por fila (= un pedido de una línea), 76.641 filas al 2026-11-28, ambos años.
- Miembros desconocidos: `-1` en producto, tienda y canal-modalidad (las combinaciones incompletas van a `-1`).
- `ANONIMO` en `dim_cliente` (`es_anonimo = 1`, segmento `anonimo`): no es una identidad comercial.

**`dim_cliente`:** toma los atributos de la publicación C360 **retrospectiva** del corte (`atributos_al_corte`). El segmento, los puntajes RFM y el consentimiento describen al cliente **al corte**: **no** son el segmento vigente en la fecha de cada venta. No se usan como atributos históricos.

**Regla A (`opp.v1`):**
- Condición: `en_riesgo`, o `inactivo` con neto histórico ≥ p60 de los elegibles.
- Prioridad alta si el neto es ≥ p80 o R = 1 con FM ≥ 3.
- Estado `contactable` solo con `contactable = 1`; en otro caso, `no_elegible`.

**Regla B:**
- Condición: `alto_valor`.
- Estado `contactable` si hay consentimiento; si no, `analisis_interno` (acción interna, **sin contacto publicitario**).

**Regla C:**
- Una oportunidad a nivel de segmento: "0/81 con consentimiento afirmativo", estado `no_elegible`.
- Se conserva sin alterar datos.

**Regla D:**
- Familia de evento × categoría.
- Índice = neto por día en la ventana / neto por día en la referencia − 1. La referencia son los mismos días de la semana de las 4 semanas previas, cubiertos y sin otro evento.
- Exige cobertura completa en ambos años y al menos el doble de días de referencia que de días del evento.
- Umbral: índice > 10 % en ambos años → `analisis_interno`; si no, `evidencia_insuficiente` con su motivo.
- Restricción explícita: sin causalidad, sin pronóstico y sin inventario.

**Fechas:**
- `dim_fecha` tiene 730 días: 668 `cubierta`, 29 `sin_cobertura` (días 29–31 de 2025) y 33 `futura`.
- Hay 616 filas comparables (308 pares). No se imputan ventas en cero.

### Resultados (copia `simulador/.salidas/ci-f67`, corte 2026-11-28)

**Publicación:**
- `ci-2026-11-28-4afac2fc127d`; 14/14 controles; 4,1 s.
- Volúmenes: hecho 76.641, `dim_cliente` 3.302 (3.301 + ANONIMO), `dim_fecha` 730, `dim_producto` 46, `dim_tienda` 20, `dim_canal_modalidad` 4, `kpi` 33, `comparacion` 20, `oportunidad` 1.820.

**Conciliación exacta con C360:**
- Bruto CLP 100.528.514.186, notas 55.350.901, neto 100.473.163.285, costo 65.965.204.481.
- Margen CLP 34.507.958.804 (34,35 %).
- 3.849 ventas anónimas, con neto CLP 5.229.479.775.

**Comparación temporal:**
- Comparable (308 pares): neto 2025 CLP 41.565.957.520 → 2026 CLP 48.814.774.424, **+17,44 %**. Es el KPI certificado (neto).
- En bruto la variación es **+17,48 %**, igual a la cifra del perfilamiento, que era bruta.
- Cada día de la semana aparece 44 veces por año: la composición semanal está controlada, pero eso **no** descarta otros sesgos temporales (por ejemplo, la estacionalidad del simulador).
- Acumulados, separados y no comparables: CLP 48.055.496.260 (336 días) frente a CLP 52.417.667.025 (332 días), +9,08 %.
- **Todos estos resultados provienen del escenario sintético 2026.**

**KPIs (total hasta el corte):**
- Ticket promedio: CLP 1.310.958 por venta.
- Clientes activos 12 m: 3.132. Recurrentes: 3.172 (tasa 98,5 %, parámetro del simulador).
- Cobertura de identidad: 94,98 % de las ventas y 94,80 % del neto.
- **Clientes contactables (832) frente a oportunidades contactables (484 clientes distintos en las reglas A y B):** contactable describe al cliente; la oportunidad exige además cumplir una regla.

**Oportunidades:**

| Regla | Estado | Cantidad |
|---|---|---|
| A | `contactable` | 163 (27 alta, 136 media) |
| A | `no_elegible` | 362 |
| B | `contactable` | 321 (154 alta, 167 media) |
| B | `analisis_interno` | 931 |
| C | `no_elegible` | 1 (0/81 con consentimiento) |
| D | `analisis_interno` | 5 |
| D | `evidencia_insuficiente` | 37 (18 por cobertura parcial o un solo año; 19 por umbral no cumplido) |

Las 5 combinaciones de la regla D que superan el umbral son `cyberday|Gaming`, `cyberday|Smart Home`, `cybermonday|Smart Home`, `fiestas-patrias|Smart Home` y `trabajo|Computación`.

**Cautela con la regla D:** se evaluaron 42 combinaciones sobre un escenario que **no modela eventos**, así que algunas pueden superar el umbral por azar (comparaciones múltiples). Se publican como insumo de planificación con prioridad media como máximo, no como efecto demostrado.

**Conservación:** Silver, Speed (incluido `serving_checkout_minuto`), HubSpot, la conciliación web y C360 quedaron sin cambios. La republicación da `omitida`.

### Consumo desde Power BI Desktop

**Carpeta:** `simulador/.salidas/ci-f67/powerbi/vigente/`, copia exacta de `powerbi/<publish_id>/`. Contiene:
- 9 archivos Parquet: `fact_ventas`, `dim_fecha`, `dim_producto`, `dim_tienda`, `dim_canal_modalidad`, `dim_cliente`, `kpi`, `comparacion` y `oportunidad`;
- `relaciones.json`, `diccionario.json` y `manifiesto.json` (con el SHA-256 y las filas de cada archivo, más el `publish_id`).

Pesa 1,9 MB y no contiene Bronze, SQLite, credenciales ni datos personales directos. `customer_id` es un seudónimo.

**Relaciones:** las 5 de `relaciones.json`, todas `*:1` con filtro en una sola dirección desde la dimensión hacia el hecho. `kpi`, `comparacion` y `oportunidad` son tablas independientes de referencia, sin relación.

**Medidas DAX mínimas:**
- `Venta Neta = SUM(fact_ventas[venta_neta_clp])`
- `Margen = SUM(fact_ventas[margen_clp])`
- `Margen % = DIVIDE([Margen], [Venta Neta])`
- `Ticket = DIVIDE([Venta Neta], DISTINCTCOUNT(fact_ventas[id_venta]))`
- `Neto Comparable = CALCULATE([Venta Neta], dim_fecha[comparable_yoy] = 1)`
- `Var. Interanual = DIVIDE(CALCULATE([Neto Comparable], dim_fecha[anio] = 2026), CALCULATE([Neto Comparable], dim_fecha[anio] = 2025)) - 1`
- `Clientes Activos 12m`: `DISTINCTCOUNT(fact_ventas[cliente_key])` con `cliente_key <> "ANONIMO"` y la fecha en los últimos 365 días al corte.

**Conciliación con Power BI:** los valores de `kpi.parquet` son la referencia. Los porcentajes, tickets y conteos distintos **no se suman** entre grupos (`aditiva = 0`).

### Verificaciones de cierre de ingeniería

#### Oportunidades de Cliente 360 (322) frente a `opp.v1` (484 clientes contactables distintos)

| Conjunto | Composición |
|---|---|
| C360 (`gold_c360_cliente.oportunidad`) | 195 `reactivacion` (todos los `inactivo` contactables) + 127 `retencion` (`en_riesgo` contactables) = **322** |
| `opp.v1` regla A, contactables | 127 `en_riesgo` + 36 `inactivo` **valiosos** (neto histórico ≥ p60) = **163** |
| `opp.v1` regla B, contactables | 321 `alto_valor` |
| Total `opp.v1` | 163 + 321 = **484 clientes distintos**: A ∩ B = 0, porque los segmentos son excluyentes |

**Cruce:** 163 en común. 159 solo en C360: `inactivo` contactables con neto < p60, que la regla A excluye por no ser "valiosos". 321 solo en `opp.v1`: retención de alto valor, que C360 no marcaba como oportunidad.

El atributo `oportunidad` de C360 es una etiqueta descriptiva del segmento. `opp.v1` es el motor de reglas certificado y el que se consume en Power BI.

#### Variación interanual certificada

**+17,44 % neta comparable** (KPI `variacion_interanual_comparable`, 308 pares). La cifra **+17,48 %** es la variación **bruta** sobre los mismos pares y solo se informa como referencia. Los acumulados (+9,08 %) no son una comparación interanual.

#### Fechas

`dim_fecha` tiene 668 días `cubierta` (616 comparables), 29 `sin_cobertura` y 33 `futura`. Hay 0 ventas en fechas futuras o sin cobertura, y no se imputan ceros.

#### Regla D

Las 5 combinaciones `analisis_interno` son **hipótesis exploratorias para análisis interno**: no son evidencia causal, ni predicciones de demanda, ni recomendaciones de inventario. Se evaluaron 42 combinaciones sobre un escenario sin efectos de evento modelados.

#### Coherencia

- La carpeta `powerbi/vigente/` corresponde a la publicación vigente `ci-2026-11-28-4afac2fc127d`: mismas filas que Gold en las 9 tablas y SHA-256 del manifiesto verificado.
- 0 coincidencias de patrones de datos personales en las tablas `gold_ci_*` y en los Parquet.
