-- Fase 5.1 · HubSpot CRM (contactos sintéticos del piloto tnr-hubspot-piloto-v1).
-- Minimización: no se ingieren nombre, email ni teléfono; solo propiedades tnr_* y metadatos.

-- Estado vigente por contacto HubSpot. run_id = último lote que cambió la fila.
CREATE TABLE IF NOT EXISTS silver_hs_contacto (
    hs_object_id          TEXT PRIMARY KEY CHECK(hs_object_id GLOB '[0-9]*'),
    tnr_contact_key       TEXT NOT NULL UNIQUE,
    tnr_dataset           TEXT NOT NULL,
    customer_id_declarado TEXT,
    cohorte               TEXT,
    consentimiento        TEXT NOT NULL CHECK(consentimiento IN ('si','no','sin_registro')),
    comuna                TEXT,
    lifecyclestage        TEXT,
    createdate            TEXT,
    lastmodifieddate      TEXT NOT NULL,
    archivado             INTEGER NOT NULL DEFAULT 0,
    estado_vinculo        TEXT NOT NULL CHECK(estado_vinculo IN
                              ('determinista','prospecto_sin_identidad','cuarentena','conflicto')),
    sha                   TEXT NOT NULL,
    ref_bronze            TEXT NOT NULL,
    run_id                TEXT NOT NULL REFERENCES etl_runs(run_id)
);

-- Historial append-only de revisiones observadas (una por contenido distinto).
CREATE TABLE IF NOT EXISTS silver_hs_revision (
    hs_object_id     TEXT NOT NULL,
    lastmodifieddate TEXT NOT NULL,
    sha              TEXT NOT NULL,
    resultado        TEXT NOT NULL CHECK(resultado IN ('insertado','actualizado','tardio','conflicto_marca')),
    payload          TEXT NOT NULL CHECK(json_valid(payload)),
    ref_bronze       TEXT NOT NULL,
    run_id           TEXT NOT NULL REFERENCES etl_runs(run_id),
    PRIMARY KEY(hs_object_id, lastmodifieddate, sha)
);

-- Mapa ESTABLE hs_object_id -> customer_id. Nunca se borra ni se reasigna automáticamente.
CREATE TABLE IF NOT EXISTS ident_hubspot_customer (
    hs_object_id TEXT PRIMARY KEY,
    customer_id  TEXT NOT NULL,
    metodo       TEXT NOT NULL CHECK(metodo IN ('tnr_customer_id')),
    run_id       TEXT NOT NULL REFERENCES etl_runs(run_id),
    ts_vinculo   TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_ident_hubspot_customer ON ident_hubspot_customer(customer_id);

-- Vínculos no resueltos. Se marcan 'resuelta' cuando una revisión posterior vincula el contacto.
CREATE TABLE IF NOT EXISTS hs_cuarentena (
    id           INTEGER PRIMARY KEY,
    run_id       TEXT NOT NULL REFERENCES etl_runs(run_id),
    hs_object_id TEXT NOT NULL,
    motivo       TEXT NOT NULL,
    detalle      TEXT,
    ref_bronze   TEXT NOT NULL,
    estado       TEXT NOT NULL DEFAULT 'pendiente' CHECK(estado IN ('pendiente','resuelta'))
);
CREATE INDEX IF NOT EXISTS ix_hs_cuarentena_contacto ON hs_cuarentena(hs_object_id, estado);

-- Watermark transaccional del incremental (máximo lastmodifieddate publicado).
CREATE TABLE IF NOT EXISTS hs_watermark (
    dataset          TEXT NOT NULL,
    flujo            TEXT NOT NULL,
    lastmodifieddate TEXT NOT NULL,
    ventana_hasta    TEXT NOT NULL,
    run_id           TEXT NOT NULL REFERENCES etl_runs(run_id),
    PRIMARY KEY(dataset, flujo)
);

INSERT OR IGNORE INTO int_migrations VALUES (5);
