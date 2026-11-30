-- Fases 6 + 7 · Modelo dimensional comercial, KPIs certificados, comparación temporal y oportunidades.
-- Publicación versionada por huella de contenido; todas las tablas llevan publish_id.

CREATE TABLE IF NOT EXISTS gold_ci_publicacion (
    publish_id        TEXT PRIMARY KEY,
    fecha_corte       TEXT NOT NULL,
    c360_publish_id   TEXT NOT NULL REFERENCES gold_c360_publicacion(publish_id),
    version_modelo    TEXT NOT NULL,
    version_reglas    TEXT NOT NULL,
    contenido_sha256  TEXT NOT NULL,
    ts_publicacion    TEXT NOT NULL,
    volumenes         TEXT NOT NULL CHECK(json_valid(volumenes)),
    controles         TEXT NOT NULL CHECK(json_valid(controles)),
    export_dir        TEXT,
    manifiesto_sha256 TEXT,
    segundos          REAL NOT NULL,
    run_id            TEXT NOT NULL REFERENCES etl_runs(run_id)
);

CREATE TABLE IF NOT EXISTS gold_ci_fact_ventas (
    publish_id          TEXT NOT NULL REFERENCES gold_ci_publicacion(publish_id),
    id_venta            TEXT NOT NULL,
    fecha_key           INTEGER NOT NULL,
    producto_key        TEXT NOT NULL,
    tienda_key          TEXT NOT NULL,
    canal_modalidad_key TEXT NOT NULL,
    cliente_key         TEXT NOT NULL,
    cantidad            INTEGER NOT NULL,
    venta_bruta_clp     INTEGER NOT NULL,
    notas_clp           INTEGER NOT NULL,
    venta_neta_clp      INTEGER NOT NULL,
    costo_clp           INTEGER NOT NULL,
    margen_clp          INTEGER NOT NULL,
    origen_datos        TEXT NOT NULL,
    comparable_yoy      INTEGER NOT NULL,
    PRIMARY KEY (publish_id, id_venta)
);

CREATE TABLE IF NOT EXISTS gold_ci_dim_fecha (
    publish_id      TEXT NOT NULL REFERENCES gold_ci_publicacion(publish_id),
    fecha_key       INTEGER NOT NULL,
    fecha           TEXT NOT NULL,
    anio            INTEGER NOT NULL,
    mes             INTEGER NOT NULL,
    dia             INTEGER NOT NULL,
    dia_semana      INTEGER NOT NULL,
    nombre_dia      TEXT NOT NULL,
    semana_iso      INTEGER NOT NULL,
    mes_dia         TEXT NOT NULL,
    cobertura_datos TEXT NOT NULL CHECK(cobertura_datos IN ('cubierta','sin_cobertura','futura')),
    comparable_yoy  INTEGER NOT NULL,
    evento_id       TEXT,
    evento_familia  TEXT,
    evento_tipo     TEXT,
    evento_nombre   TEXT,
    PRIMARY KEY (publish_id, fecha_key)
);

CREATE TABLE IF NOT EXISTS gold_ci_dim_producto (
    publish_id      TEXT NOT NULL REFERENCES gold_ci_publicacion(publish_id),
    producto_key    TEXT NOT NULL,
    nombre_producto TEXT,
    categoria       TEXT,
    subcategoria    TEXT,
    PRIMARY KEY (publish_id, producto_key)
);

CREATE TABLE IF NOT EXISTS gold_ci_dim_tienda (
    publish_id        TEXT NOT NULL REFERENCES gold_ci_publicacion(publish_id),
    tienda_key        TEXT NOT NULL,
    etiqueta          TEXT,
    tipo              TEXT,
    comuna_candidata  TEXT,
    cut_candidato     TEXT,
    region_candidata  TEXT,
    estado_ubicacion  TEXT NOT NULL,
    PRIMARY KEY (publish_id, tienda_key)
);

CREATE TABLE IF NOT EXISTS gold_ci_dim_canal_modalidad (
    publish_id          TEXT NOT NULL REFERENCES gold_ci_publicacion(publish_id),
    canal_modalidad_key TEXT NOT NULL,
    canal               TEXT NOT NULL,
    modalidad           TEXT NOT NULL,
    PRIMARY KEY (publish_id, canal_modalidad_key)
);

CREATE TABLE IF NOT EXISTS gold_ci_dim_cliente (
    publish_id                TEXT NOT NULL REFERENCES gold_ci_publicacion(publish_id),
    cliente_key               TEXT NOT NULL,
    es_anonimo                INTEGER NOT NULL,
    atributos_al_corte        TEXT NOT NULL,
    origen_identidad          TEXT,
    calidad_identidad         TEXT,
    elegible_rfm              INTEGER,
    es_comprador              INTEGER,
    recurrente                INTEGER,
    activo_12m                INTEGER,
    segmento                  TEXT NOT NULL,
    r_score                   INTEGER,
    f_score                   INTEGER,
    m_score                   INTEGER,
    fm_score                  INTEGER,
    consentimiento_publicidad TEXT,
    contactable               INTEGER,
    cohorte_primera_compra    TEXT,
    comuna                    TEXT,
    region                    TEXT,
    digital_2025_eventos      INTEGER,
    PRIMARY KEY (publish_id, cliente_key)
);

CREATE TABLE IF NOT EXISTS gold_ci_kpi (
    publish_id   TEXT NOT NULL REFERENCES gold_ci_publicacion(publish_id),
    kpi          TEXT NOT NULL,
    periodo      TEXT NOT NULL,
    valor        REAL,
    unidad       TEXT NOT NULL,
    aditiva      INTEGER NOT NULL,
    formula      TEXT NOT NULL,
    grano        TEXT NOT NULL,
    filtros      TEXT NOT NULL,
    ventana      TEXT NOT NULL,
    denominador  TEXT,
    exclusiones  TEXT,
    PRIMARY KEY (publish_id, kpi, periodo)
);

CREATE TABLE IF NOT EXISTS gold_ci_comparacion (
    publish_id    TEXT NOT NULL REFERENCES gold_ci_publicacion(publish_id),
    tipo          TEXT NOT NULL CHECK(tipo IN ('mes','total_comparable','acumulado','dia_semana')),
    clave         TEXT NOT NULL,
    dias_2025     INTEGER NOT NULL,
    dias_2026     INTEGER NOT NULL,
    ventas_2025   INTEGER NOT NULL,
    ventas_2026   INTEGER NOT NULL,
    bruto_2025    INTEGER NOT NULL,
    bruto_2026    INTEGER NOT NULL,
    neto_2025     INTEGER NOT NULL,
    neto_2026     INTEGER NOT NULL,
    clientes_2025 INTEGER,
    clientes_2026 INTEGER,
    var_neto      REAL,
    PRIMARY KEY (publish_id, tipo, clave)
);

CREATE TABLE IF NOT EXISTS gold_ci_oportunidad (
    publish_id        TEXT NOT NULL REFERENCES gold_ci_publicacion(publish_id),
    oportunidad_id    TEXT NOT NULL,
    regla             TEXT NOT NULL CHECK(regla IN ('A','B','C','D')),
    version_regla     TEXT NOT NULL,
    tipo              TEXT NOT NULL,
    c360_publish_id   TEXT NOT NULL,
    fecha_generacion  TEXT NOT NULL,
    entidad_tipo      TEXT NOT NULL,
    entidad_id        TEXT NOT NULL,
    evidencia         TEXT NOT NULL CHECK(json_valid(evidencia)),
    accion_sugerida   TEXT NOT NULL,
    prioridad         TEXT NOT NULL,
    prioridad_motivo  TEXT NOT NULL,
    estado            TEXT NOT NULL CHECK(estado IN ('contactable','analisis_interno','no_elegible','evidencia_insuficiente')),
    restricciones     TEXT NOT NULL,
    consentimiento    TEXT,
    PRIMARY KEY (publish_id, oportunidad_id)
);

CREATE VIEW IF NOT EXISTS vw_ci_vigente AS
SELECT * FROM gold_ci_publicacion p
WHERE ts_publicacion = (SELECT MAX(ts_publicacion) FROM gold_ci_publicacion q WHERE q.fecha_corte = p.fecha_corte);

CREATE VIEW IF NOT EXISTS vw_ci_oportunidades_resumen AS
SELECT o.publish_id, o.regla, o.tipo, o.estado, o.prioridad, COUNT(*) AS oportunidades
FROM gold_ci_oportunidad o JOIN vw_ci_vigente v USING (publish_id)
GROUP BY 1, 2, 3, 4, 5;

INSERT OR IGNORE INTO int_migrations VALUES (8);
