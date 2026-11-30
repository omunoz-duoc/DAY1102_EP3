-- Fase 5.2 · Integración digital con Speed. Objetos propios del carril comercial.
-- Speed sigue siendo el único escritor de silver_eventos_web y de sus tablas operacionales; aquí solo se leen.

-- Parámetros del contrato (provisionales hasta coordinar con Speed).
CREATE TABLE IF NOT EXISTS int_speed_config (
    clave TEXT PRIMARY KEY,
    valor TEXT NOT NULL
);
INSERT OR IGNORE INTO int_speed_config VALUES ('prefijo_eventos', 'TNR26-');

-- Registro de entregas del manifiesto de compras Online 2026.
CREATE TABLE IF NOT EXISTS int_speed_manifiesto (
    entrega_id          TEXT PRIMARY KEY,
    contract_version    TEXT NOT NULL,
    dataset_id          TEXT NOT NULL,
    stream_id           TEXT NOT NULL,
    namespace           TEXT NOT NULL,
    corte               TEXT NOT NULL,
    watermark_comercial INTEGER NOT NULL,
    n_ventas            INTEGER NOT NULL,
    contenido_sha256    TEXT NOT NULL,
    archivo_sha256      TEXT NOT NULL,
    ruta                TEXT NOT NULL,
    ts_registro         TEXT NOT NULL
);

-- Estado vigente de cada evento purchase observado en Silver web.
CREATE TABLE IF NOT EXISTS int_web_compra (
    id_evento             TEXT PRIMARY KEY,
    id_venta              TEXT,
    id_sesion             TEXT,
    poblacion             TEXT NOT NULL,
    ts_evento             TEXT NOT NULL,
    estado                TEXT NOT NULL CHECK(estado IN ('vinculada','pendiente','invalida','duplicada','sin_referencia')),
    motivo                TEXT,
    customer_id           TEXT,
    sku_coincide          INTEGER,
    fecha_coincide        INTEGER,
    orden_temporal_ok     INTEGER,
    ts_primera_pendiente  TEXT,
    latencia_visibilidad_s INTEGER,
    ts_actualizacion      TEXT NOT NULL,
    run_id                TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_int_web_compra_venta ON int_web_compra(id_venta);

-- Historial append-only de transiciones (incluye la primera clasificación).
CREATE TABLE IF NOT EXISTS int_web_compra_hist (
    id               INTEGER PRIMARY KEY,
    id_evento        TEXT NOT NULL,
    estado_anterior  TEXT,
    estado_nuevo     TEXT NOT NULL,
    detalle          TEXT,
    ts               TEXT NOT NULL,
    run_id           TEXT NOT NULL
);

-- Corridas de conciliación (auditoría, umbrales y conteos).
CREATE TABLE IF NOT EXISTS int_web_conciliacion_runs (
    run_id              TEXT PRIMARY KEY,
    ts_inicio           TEXT NOT NULL,
    ts_fin              TEXT NOT NULL,
    watermark_comercial INTEGER,
    umbral_pendiente_dias REAL NOT NULL,
    tolerancia_horas    REAL NOT NULL,
    n_eventos           INTEGER NOT NULL,
    n_transiciones      INTEGER NOT NULL,
    n_alertas_pendiente INTEGER NOT NULL,
    detalle             TEXT NOT NULL CHECK(json_valid(detalle))
);

-- Población de cada evento web. Las poblaciones nunca se mezclan sin esta etiqueta.
CREATE VIEW IF NOT EXISTS vw_int_web_poblacion AS
SELECT e.id_evento, e.tipo, e.ts_evento, e.id_sesion, e.id_venta, e.pagina,
       CASE
         WHEN e.origen = 'historico' AND r.customer_id IS NOT NULL THEN 'historico_2025_identificado'
         WHEN e.origen = 'historico' THEN 'historico_2025_anonimo'
         WHEN e.id_evento LIKE (SELECT valor FROM int_speed_config WHERE clave = 'prefijo_eventos') || '%'
              AND e.tipo = 'purchase' THEN 'compra_digital_2026'
         WHEN e.id_evento LIKE (SELECT valor FROM int_speed_config WHERE clave = 'prefijo_eventos') || '%'
              THEN 'demo_sintetica'
         ELSE 'operacional_speed'
       END AS poblacion,
       CASE WHEN e.origen = 'historico' THEN r.customer_id END AS customer_id_historico
FROM silver_eventos_web e
LEFT JOIN silver_eventos_web_identidad i ON i.id_evento = e.id_evento AND e.origen = 'historico'
LEFT JOIN ident_rut_customer r ON r.rut_normalizado = i.rut_normalizado;

-- Compras digitales válidas: vinculadas y sin discrepancias (SKU NULL = sin navegación, no discrepancia).
CREATE VIEW IF NOT EXISTS vw_int_web_compra_valida AS
SELECT c.*, v.cantidad * v.precio_unitario_clp AS importe_bruto_clp
FROM int_web_compra c
JOIN vw_int_ventas v ON v.id_venta = c.id_venta
WHERE c.estado = 'vinculada' AND c.poblacion = 'compra_digital_2026'
  AND COALESCE(c.sku_coincide, 1) = 1 AND c.fecha_coincide = 1 AND c.orden_temporal_ok = 1;

-- Actividad histórica 2025 por cliente: solo actividad, frecuencia e intereses verificables.
-- Sin sesiones, conversiones, embudos ni ingresos (el histórico no trae sesión ni id_venta).
CREATE VIEW IF NOT EXISTS vw_int_web_actividad_2025 AS
SELECT customer_id_historico AS customer_id,
       COUNT(*) AS eventos,
       COUNT(DISTINCT substr(ts_evento, 1, 10)) AS dias_activos,
       MIN(ts_evento) AS primera_actividad, MAX(ts_evento) AS ultima_actividad,
       SUM(tipo = 'page_view') AS page_view, SUM(tipo = 'search') AS search,
       SUM(tipo = 'add_to_cart') AS add_to_cart, SUM(tipo = 'purchase') AS purchase_actividad,
       SUM(tipo = 'error_500') AS error_500,
       SUM(pagina GLOB '/producto/P[0-9][0-9][0-9]'
           AND substr(pagina, 11) IN (SELECT id_producto FROM silver_productos)) AS eventos_producto_verificable
FROM vw_int_web_poblacion
WHERE poblacion = 'historico_2025_identificado'
GROUP BY 1;

CREATE VIEW IF NOT EXISTS vw_int_web_interes_2025 AS
SELECT w.customer_id_historico AS customer_id, p.id_producto, p.categoria, COUNT(*) AS eventos
FROM vw_int_web_poblacion w
JOIN silver_productos p ON p.id_producto = substr(w.pagina, 11)
WHERE w.poblacion = 'historico_2025_identificado' AND w.pagina GLOB '/producto/P[0-9][0-9][0-9]'
GROUP BY 1, 2, 3;

-- Métricas digitales por customer_id y población (insumo para Cliente 360).
CREATE VIEW IF NOT EXISTS vw_int_cliente_digital AS
SELECT customer_id, 'historico_2025_identificado' AS poblacion, eventos, dias_activos,
       primera_actividad, ultima_actividad, eventos_producto_verificable,
       NULL AS compras_validas, NULL AS compras_con_discrepancia, NULL AS importe_vinculado_clp
FROM vw_int_web_actividad_2025
UNION ALL
SELECT c.customer_id, 'compra_digital_2026', COUNT(*), COUNT(DISTINCT substr(c.ts_evento, 1, 10)),
       MIN(c.ts_evento), MAX(c.ts_evento), NULL,
       COUNT(DISTINCT CASE WHEN val.id_evento IS NOT NULL THEN c.id_venta END),
       COUNT(DISTINCT CASE WHEN c.estado = 'vinculada' AND val.id_evento IS NULL THEN c.id_venta END),
       (SELECT SUM(x.importe_bruto_clp) FROM vw_int_web_compra_valida x WHERE x.customer_id = c.customer_id)
FROM int_web_compra c
LEFT JOIN vw_int_web_compra_valida val ON val.id_evento = c.id_evento
WHERE c.poblacion = 'compra_digital_2026' AND c.estado = 'vinculada' AND c.customer_id IS NOT NULL
GROUP BY c.customer_id;

INSERT OR IGNORE INTO int_migrations VALUES (6);
