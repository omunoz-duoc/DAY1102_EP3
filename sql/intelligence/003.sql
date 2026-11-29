CREATE TABLE IF NOT EXISTS int_exportacion (
    run_id TEXT PRIMARY KEY REFERENCES etl_runs(run_id),
    estado TEXT NOT NULL CHECK(estado IN ('pendiente','publicado','fallido')),
    filas INTEGER NOT NULL, sha TEXT, ruta TEXT, error TEXT
);
CREATE TABLE IF NOT EXISTS int_export_filas (
    run_id TEXT NOT NULL REFERENCES int_exportacion(run_id),
    entidad TEXT NOT NULL, clave TEXT NOT NULL, dataset TEXT NOT NULL,
    revision INTEGER NOT NULL, seq INTEGER NOT NULL, sha TEXT NOT NULL,
    payload TEXT NOT NULL,
    PRIMARY KEY(run_id, entidad, clave)
);
CREATE VIEW IF NOT EXISTS vw_int_clientes AS
SELECT customer_id,fecha_alta,estado_identidad,'historico_2025' AS origen_datos
FROM silver_clientes
UNION ALL
SELECT i.customer_id,json_extract(e.payload,'$.fecha_alta'),'resuelto','sintetico_2026'
FROM silver_int_estado e JOIN int_identidad i ON i.clave=e.clave
WHERE e.entidad='clientes' AND json_extract(e.payload,'$.tipo_cohorte')='nuevo';

CREATE VIEW IF NOT EXISTS vw_int_pedidos AS
SELECT v.id_pedido_omnicanal,ic.customer_id,v.fecha AS fecha,v.canal,v.modalidad_entrega,
       'historico_2025' AS origen_datos
FROM silver_ventas v LEFT JOIN silver_ventas_identidad vi USING(id_venta)
LEFT JOIN ident_rut_customer ic ON ic.rut_normalizado=vi.rut_normalizado
WHERE v.id_pedido_omnicanal IS NOT NULL
UNION ALL
SELECT p.clave,i.customer_id,json_extract(s.payload,'$.fecha'),json_extract(p.payload,'$.canal'),
       json_extract(p.payload,'$.modalidad_entrega'),'sintetico_2026'
FROM silver_int_estado p LEFT JOIN int_identidad i ON i.clave=json_extract(p.payload,'$.customer_source_id')
LEFT JOIN silver_int_estado s ON s.entidad='ventas' AND s.clave=substr(p.clave,5)
WHERE p.entidad='pedidos';

CREATE VIEW IF NOT EXISTS vw_int_ventas AS
SELECT v.id_venta,v.fecha,v.id_pedido_omnicanal,v.id_producto,v.id_tienda,v.estado_venta,
       v.cantidad,v.precio_unitario_clp,v.costo_unitario_clp,p.canal,p.modalidad_entrega,p.customer_id,
       'historico_2025' AS origen_datos
FROM silver_ventas v JOIN vw_int_pedidos p ON p.id_pedido_omnicanal=v.id_pedido_omnicanal
AND p.origen_datos='historico_2025'
UNION ALL
SELECT s.clave,json_extract(s.payload,'$.fecha'),p.id_pedido_omnicanal,json_extract(s.payload,'$.id_producto'),
       json_extract(s.payload,'$.id_tienda'),json_extract(s.payload,'$.estado_venta'),
       json_extract(s.payload,'$.cantidad'),json_extract(s.payload,'$.precio_unitario_clp'),
       json_extract(s.payload,'$.costo_unitario_clp'),p.canal,p.modalidad_entrega,p.customer_id,'sintetico_2026'
FROM silver_int_estado s JOIN vw_int_pedidos p ON p.id_pedido_omnicanal=json_extract(s.payload,'$.id_pedido_omnicanal')
AND p.origen_datos='sintetico_2026' WHERE s.entidad='ventas';

CREATE VIEW IF NOT EXISTS vw_int_productos AS
SELECT id_producto,categoria,subcategoria,marca,costo_referencia_clp,'historico_2025' AS origen_datos FROM silver_productos
UNION ALL
SELECT clave,json_extract(payload,'$.categoria'),json_extract(payload,'$.subcategoria'),
       json_extract(payload,'$.marca'),json_extract(payload,'$.costo_referencia_clp'),'sintetico_2026'
FROM silver_int_estado e WHERE entidad='productos'
AND NOT EXISTS(SELECT 1 FROM silver_productos p WHERE p.id_producto=e.clave);

CREATE VIEW IF NOT EXISTS vw_int_ubicaciones AS
SELECT id_tienda AS id_ubicacion,MIN(ciudad_tienda) AS etiqueta,'historico_2025' AS origen_datos FROM silver_ventas
WHERE id_tienda IS NOT NULL GROUP BY id_tienda
UNION ALL
SELECT clave,json_extract(payload,'$.etiqueta'),'sintetico_2026' FROM silver_int_estado e WHERE entidad='ubicaciones'
AND NOT EXISTS(SELECT 1 FROM silver_ventas v WHERE v.id_tienda=e.clave);

CREATE VIEW IF NOT EXISTS vw_int_despachos AS
SELECT id_despacho, id_pedido_omnicanal, id_ubicacion_despacho, fecha_despacho, 'historico_2025' AS origen_datos FROM silver_despachos
UNION ALL
SELECT json_extract(payload,'$.id_despacho'), json_extract(payload,'$.id_pedido_omnicanal'), json_extract(payload,'$.id_ubicacion_despacho'), json_extract(payload,'$.fecha_despacho'), 'sintetico_2026'
FROM silver_int_estado WHERE entidad='despachos';

CREATE VIEW IF NOT EXISTS vw_int_notas_credito AS
SELECT id_nota, id_venta_origen, fecha_emision, monto_clp, 'historico_2025' AS origen_datos FROM silver_notas_credito
UNION ALL
SELECT json_extract(payload,'$.id_nota'), json_extract(payload,'$.id_venta_origen'), json_extract(payload,'$.fecha_emision'), json_extract(payload,'$.monto_clp'), 'sintetico_2026'
FROM silver_int_estado WHERE entidad='notas_credito';

CREATE VIEW IF NOT EXISTS vw_int_postventa AS
SELECT id_orden, id_venta, estado, fecha_apertura, fecha_cierre, en_garantia, 'historico_2025' AS origen_datos FROM silver_postventa
UNION ALL
SELECT json_extract(payload,'$.id_orden'), json_extract(payload,'$.id_venta'), json_extract(payload,'$.estado'), json_extract(payload,'$.fecha_apertura'), json_extract(payload,'$.fecha_cierre'), json_extract(payload,'$.en_garantia'), 'sintetico_2026'
FROM silver_int_estado WHERE entidad='postventa';

INSERT OR IGNORE INTO int_migrations VALUES (3);
