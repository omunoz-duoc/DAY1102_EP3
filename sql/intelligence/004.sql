CREATE TABLE IF NOT EXISTS silver_ext_geo (
    run_id TEXT NOT NULL REFERENCES etl_runs(run_id),
    cut TEXT NOT NULL CHECK(length(cut)=5),
    cut_region TEXT NOT NULL CHECK(length(cut_region)=2),
    cut_provincia TEXT NOT NULL CHECK(length(cut_provincia)=3),
    comuna TEXT NOT NULL, provincia TEXT NOT NULL, region TEXT NOT NULL,
    fuente TEXT NOT NULL, edicion TEXT NOT NULL,
    PRIMARY KEY (run_id, cut)
);
CREATE TABLE IF NOT EXISTS silver_ext_censo (
    run_id TEXT NOT NULL REFERENCES etl_runs(run_id),
    cut TEXT NOT NULL CHECK(length(cut)=5),
    edicion INTEGER NOT NULL CHECK(edicion=2024),
    poblacion INTEGER NOT NULL CHECK(poblacion>=0), hogares INTEGER NOT NULL CHECK(hogares>=0),
    edad_0_5 INTEGER NOT NULL, edad_6_13 INTEGER NOT NULL, edad_14_17 INTEGER NOT NULL,
    edad_18_24 INTEGER NOT NULL, edad_25_44 INTEGER NOT NULL, edad_45_59 INTEGER NOT NULL, edad_60_mas INTEGER NOT NULL,
    fuente TEXT NOT NULL, PRIMARY KEY(run_id, cut)
);
CREATE TABLE IF NOT EXISTS silver_ext_calendario (
    run_id TEXT NOT NULL REFERENCES etl_runs(run_id),
    evento_id TEXT NOT NULL, nombre TEXT NOT NULL, tipo TEXT NOT NULL,
    inicio TEXT NOT NULL, fin TEXT NOT NULL CHECK(fin>=inicio),
    publicado TEXT NOT NULL, fuente TEXT NOT NULL, evidencia TEXT NOT NULL,
    version TEXT NOT NULL, PRIMARY KEY(run_id, evento_id)
);
CREATE TABLE IF NOT EXISTS silver_ext_alias_geo (
    run_id TEXT NOT NULL, rol TEXT NOT NULL CHECK(rol IN ('cliente','comercial','logistica')),
    llave TEXT NOT NULL, etiqueta TEXT NOT NULL,
    cut TEXT, estado TEXT NOT NULL, metodo TEXT NOT NULL, evidencia TEXT NOT NULL,
    PRIMARY KEY(run_id,rol,llave), FOREIGN KEY(run_id,cut) REFERENCES silver_ext_geo(run_id,cut)
);
CREATE INDEX IF NOT EXISTS int_estado_venta_pedido
    ON silver_int_estado(entidad,json_extract(payload,'$.id_pedido_omnicanal'));

CREATE TABLE IF NOT EXISTS silver_ext_clima (
    run_id TEXT NOT NULL REFERENCES etl_runs(run_id),
    punto TEXT NOT NULL, fecha TEXT NOT NULL, modelo TEXT NOT NULL,
    lat_solicitada REAL NOT NULL, lon_solicitada REAL NOT NULL, lat_celda REAL NOT NULL, lon_celda REAL NOT NULL,
    horas INTEGER NOT NULL CHECK(horas IN (23,24,25)),
    temp_min_c REAL NOT NULL, temp_max_c REAL NOT NULL CHECK(temp_max_c>=temp_min_c),
    precipitacion_mm REAL NOT NULL CHECK(precipitacion_mm>=0),
    fuente TEXT NOT NULL, PRIMARY KEY(run_id,punto,fecha,modelo)
);
INSERT OR IGNORE INTO int_migrations VALUES (4);
