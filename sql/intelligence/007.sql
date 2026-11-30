-- Fases 5.3 + 5.4 · Gold Cliente 360 y segmentación RFM (carril comercial).
-- Grano: customer_id × fecha_corte × modalidad × publicación. Sin identificadores personales directos.

CREATE TABLE IF NOT EXISTS gold_c360_publicacion (
    publish_id        TEXT PRIMARY KEY,
    fecha_corte       TEXT NOT NULL,
    modalidad         TEXT NOT NULL CHECK(modalidad IN ('retrospectiva','pit')),
    version_reglas    TEXT NOT NULL,
    contenido_sha256  TEXT NOT NULL,
    ts_publicacion    TEXT NOT NULL,
    corte_fin_utc     TEXT NOT NULL,
    n_poblacion       INTEGER NOT NULL,
    n_elegibles_rfm   INTEGER NOT NULL,
    n_prospectos      INTEGER NOT NULL,
    fuentes           TEXT NOT NULL CHECK(json_valid(fuentes)),
    controles         TEXT NOT NULL CHECK(json_valid(controles)),
    parquet_path      TEXT,
    segundos          REAL NOT NULL,
    run_id            TEXT NOT NULL REFERENCES etl_runs(run_id)
);
CREATE INDEX IF NOT EXISTS ix_c360_pub_corte ON gold_c360_publicacion(fecha_corte, modalidad, ts_publicacion);

CREATE TABLE IF NOT EXISTS gold_c360_cliente (
    publish_id                 TEXT NOT NULL REFERENCES gold_c360_publicacion(publish_id),
    fecha_corte                TEXT NOT NULL,
    modalidad                  TEXT NOT NULL,
    customer_id                TEXT NOT NULL,
    origen_identidad           TEXT NOT NULL,
    calidad_identidad          TEXT NOT NULL CHECK(calidad_identidad IN ('resuelto','revision')),
    fecha_alta                 TEXT,
    elegible_rfm               INTEGER NOT NULL,
    es_comprador               INTEGER NOT NULL,
    primera_compra             TEXT,
    ultima_compra              TEXT,
    recencia_dias              INTEGER,
    antiguedad_dias            INTEGER,
    frecuencia                 INTEGER NOT NULL,
    venta_bruta_clp            INTEGER NOT NULL,
    notas_clp                  INTEGER NOT NULL,
    venta_neta_clp             INTEGER NOT NULL,
    costo_clp                  INTEGER NOT NULL,
    margen_clp                 INTEGER NOT NULL,
    margen_pct                 REAL,
    ticket_promedio_clp        INTEGER,
    compras_12m                INTEGER NOT NULL,
    neto_12m_clp               INTEGER NOT NULL,
    compras_12m_previos        INTEGER NOT NULL,
    recurrente                 INTEGER NOT NULL,
    retenido_12m               INTEGER,
    inactivo_180d              INTEGER,
    nuevo_90d                  INTEGER,
    cohorte_primera_compra     TEXT,
    canal_preferido            TEXT,
    omnicanal                  INTEGER NOT NULL,
    participacion_online       REAL,
    categoria_preferida        TEXT,
    n_categorias               INTEGER NOT NULL,
    postventa_ordenes          INTEGER NOT NULL,
    postventa_abiertas         INTEGER NOT NULL,
    postventa_garantia         INTEGER NOT NULL,
    dias_resolucion_promedio   REAL,
    consentimiento_publicidad  TEXT,
    fuente_consentimiento      TEXT NOT NULL,
    comuna                     TEXT,
    cut                        TEXT,
    region                     TEXT,
    comuna_poblacion_censo     INTEGER,
    territorio_disponible      INTEGER NOT NULL,
    digital_2025_eventos       INTEGER,
    digital_2025_dias          INTEGER,
    digital_2025_categoria_interes TEXT,
    hubspot_vinculado          INTEGER,
    enriquecimiento_posterior  INTEGER NOT NULL,
    r_score                    INTEGER CHECK(r_score BETWEEN 1 AND 5),
    f_score                    INTEGER CHECK(f_score BETWEEN 1 AND 5),
    m_score                    INTEGER CHECK(m_score BETWEEN 1 AND 5),
    fm_score                   INTEGER CHECK(fm_score BETWEEN 1 AND 5),
    segmento                   TEXT NOT NULL,
    contactable                INTEGER,
    oportunidad                TEXT,
    PRIMARY KEY (publish_id, customer_id)
);

CREATE TABLE IF NOT EXISTS gold_c360_prospecto (
    publish_id      TEXT NOT NULL REFERENCES gold_c360_publicacion(publish_id),
    hs_object_id    TEXT NOT NULL,
    cohorte_piloto  TEXT,
    consentimiento  TEXT NOT NULL,
    lifecyclestage  TEXT,
    PRIMARY KEY (publish_id, hs_object_id)
);

CREATE TABLE IF NOT EXISTS gold_c360_rfm_umbral (
    publish_id  TEXT NOT NULL REFERENCES gold_c360_publicacion(publish_id),
    dimension   TEXT NOT NULL CHECK(dimension IN ('R','F','M','FM')),
    score       INTEGER NOT NULL,
    minimo      REAL,
    maximo      REAL,
    clientes    INTEGER NOT NULL,
    metodo      TEXT NOT NULL,
    PRIMARY KEY (publish_id, dimension, score)
);

CREATE TABLE IF NOT EXISTS gold_c360_conciliacion (
    publish_id  TEXT NOT NULL REFERENCES gold_c360_publicacion(publish_id),
    concepto    TEXT NOT NULL,
    valor       INTEGER,
    PRIMARY KEY (publish_id, concepto)
);

CREATE TABLE IF NOT EXISTS gold_c360_cobertura (
    publish_id         TEXT NOT NULL REFERENCES gold_c360_publicacion(publish_id),
    fuente             TEXT NOT NULL,
    disponible_desde   TEXT,
    posterior_al_corte INTEGER NOT NULL,
    usada              INTEGER NOT NULL,
    clientes_con_dato  INTEGER NOT NULL,
    poblacion          INTEGER NOT NULL,
    nota               TEXT,
    PRIMARY KEY (publish_id, fuente)
);

CREATE TABLE IF NOT EXISTS gold_c360_cohorte (
    publish_id     TEXT NOT NULL REFERENCES gold_c360_publicacion(publish_id),
    cohorte        TEXT NOT NULL,
    clientes       INTEGER NOT NULL,
    activos_90d    INTEGER NOT NULL,
    activos_365d   INTEGER NOT NULL,
    recurrentes    INTEGER NOT NULL,
    base_retencion INTEGER NOT NULL,
    retenidos_12m  INTEGER NOT NULL,
    PRIMARY KEY (publish_id, cohorte)
);

CREATE TABLE IF NOT EXISTS gold_c360_exclusion (
    publish_id  TEXT NOT NULL REFERENCES gold_c360_publicacion(publish_id),
    customer_id TEXT NOT NULL,
    motivo      TEXT NOT NULL,
    PRIMARY KEY (publish_id, customer_id, motivo)
);

-- Última publicación por corte y modalidad.
CREATE VIEW IF NOT EXISTS vw_c360_vigente AS
SELECT c.* FROM gold_c360_cliente c
JOIN (SELECT publish_id FROM gold_c360_publicacion p
      WHERE ts_publicacion = (SELECT MAX(ts_publicacion) FROM gold_c360_publicacion q
                              WHERE q.fecha_corte = p.fecha_corte AND q.modalidad = p.modalidad)) v
  USING (publish_id);

CREATE VIEW IF NOT EXISTS vw_c360_segmentos AS
SELECT fecha_corte, modalidad, segmento,
       COUNT(*) AS clientes,
       ROUND(1.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY fecha_corte, modalidad), 4) AS pct_clientes,
       SUM(venta_neta_clp) AS venta_neta_clp,
       ROUND(1.0 * SUM(venta_neta_clp) / NULLIF(SUM(SUM(venta_neta_clp)) OVER (PARTITION BY fecha_corte, modalidad), 0), 4) AS pct_venta_neta,
       SUM(margen_clp) AS margen_clp,
       CAST(1.0 * SUM(venta_neta_clp) / NULLIF(SUM(frecuencia), 0) AS INTEGER) AS ticket_promedio_clp,
       SUM(COALESCE(contactable, 0)) AS contactables,
       SUM(oportunidad IS NOT NULL) AS oportunidades
FROM vw_c360_vigente
GROUP BY fecha_corte, modalidad, segmento;

CREATE VIEW IF NOT EXISTS vw_c360_kpi AS
SELECT v.fecha_corte, v.modalidad, p.publish_id, p.ts_publicacion,
       COUNT(*) AS clientes, SUM(v.es_comprador) AS compradores,
       SUM(v.venta_neta_clp) AS venta_neta_identificada_clp,
       (SELECT valor FROM gold_c360_conciliacion k WHERE k.publish_id = p.publish_id AND k.concepto = 'neto_anonimo') AS venta_neta_anonima_clp,
       (SELECT valor FROM gold_c360_conciliacion k WHERE k.publish_id = p.publish_id AND k.concepto = 'neto_total') AS venta_neta_total_clp,
       ROUND(1.0 * SUM(v.margen_clp) / NULLIF(SUM(v.venta_neta_clp), 0), 4) AS margen_pct,
       CAST(1.0 * SUM(v.venta_neta_clp) / NULLIF(SUM(v.frecuencia), 0) AS INTEGER) AS ticket_promedio_clp,
       ROUND(1.0 * SUM(v.retenido_12m) / NULLIF(SUM(v.retenido_12m IS NOT NULL), 0), 4) AS tasa_retencion_12m,
       SUM(v.inactivo_180d) AS inactivos_180d,
       SUM(v.oportunidad IS NOT NULL) AS oportunidades_contactables
FROM vw_c360_vigente v
JOIN gold_c360_publicacion p USING (publish_id)
GROUP BY v.fecha_corte, v.modalidad, p.publish_id, p.ts_publicacion;

INSERT OR IGNORE INTO int_migrations VALUES (7);
