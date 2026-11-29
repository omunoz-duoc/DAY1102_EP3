CREATE TABLE IF NOT EXISTS int_migrations (version INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS int_watermark (
    dataset TEXT NOT NULL, flujo TEXT NOT NULL, generacion TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK(seq >= 0), run_id TEXT NOT NULL REFERENCES etl_runs(run_id),
    PRIMARY KEY(dataset, flujo)
);
CREATE TABLE IF NOT EXISTS int_entregas (
    id TEXT PRIMARY KEY, dataset TEXT NOT NULL, flujo TEXT NOT NULL, generacion TEXT NOT NULL,
    desde INTEGER NOT NULL, hasta INTEGER NOT NULL,
    run_id TEXT NOT NULL REFERENCES etl_runs(run_id), resultado TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS silver_int_estado (
    entidad TEXT NOT NULL, clave TEXT NOT NULL, dataset TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK(revision > 0), seq INTEGER NOT NULL,
    sha TEXT NOT NULL, payload TEXT NOT NULL CHECK(json_valid(payload)),
    PRIMARY KEY(entidad, clave)
);
CREATE TABLE IF NOT EXISTS int_identidad (
    clave TEXT PRIMARY KEY, customer_id TEXT NOT NULL UNIQUE
);
INSERT OR IGNORE INTO int_migrations VALUES (1);
