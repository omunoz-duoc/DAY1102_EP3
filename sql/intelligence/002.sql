CREATE TABLE IF NOT EXISTS int_disposiciones (
    dataset TEXT NOT NULL, flujo TEXT NOT NULL, seq INTEGER NOT NULL,
    entidad TEXT NOT NULL, clave TEXT NOT NULL, revision INTEGER NOT NULL,
    sha TEXT NOT NULL, estado TEXT NOT NULL,
    run_id TEXT NOT NULL REFERENCES etl_runs(run_id),
    PRIMARY KEY(dataset, flujo, seq)
);
CREATE TABLE IF NOT EXISTS int_revisiones (
    dataset TEXT NOT NULL, entidad TEXT NOT NULL, clave TEXT NOT NULL, revision INTEGER NOT NULL,
    sha TEXT NOT NULL, primera_seq INTEGER NOT NULL,
    PRIMARY KEY(dataset, entidad, clave, revision)
);
CREATE TABLE IF NOT EXISTS int_pendientes (
    dataset TEXT NOT NULL, flujo TEXT NOT NULL, seq INTEGER NOT NULL, registro TEXT NOT NULL,
    bronze_path TEXT NOT NULL,
    PRIMARY KEY(dataset, flujo, seq)
);
INSERT OR IGNORE INTO int_migrations VALUES (2);
