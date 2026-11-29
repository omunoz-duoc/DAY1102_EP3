CREATE TABLE metadatos (clave TEXT PRIMARY KEY, valor TEXT NOT NULL);
CREATE TABLE calendario (
    fecha TEXT PRIMARY KEY,
    comparable INTEGER NOT NULL CHECK (comparable IN (0, 1))
);
CREATE TABLE productos (
    id_producto TEXT PRIMARY KEY,
    categoria TEXT NOT NULL,
    subcategoria TEXT,
    marca TEXT,
    costo_referencia_clp INTEGER CHECK (costo_referencia_clp >= 0)
);
CREATE TABLE ubicaciones (
    id_ubicacion TEXT PRIMARY KEY,
    tipo TEXT NOT NULL CHECK (tipo IN ('tienda', 'virtual', 'logistica')),
    etiqueta TEXT NOT NULL
);
CREATE TABLE clientes (
    customer_source_id TEXT PRIMARY KEY,
    fecha_alta TEXT,
    tipo_cohorte TEXT NOT NULL CHECK (tipo_cohorte IN ('existente', 'nuevo')),
    estado TEXT NOT NULL CHECK (estado IN ('activo', 'inactivo')),
    id_crm TEXT UNIQUE,
    CHECK (tipo_cohorte <> 'nuevo' OR (fecha_alta IS NOT NULL AND id_crm IS NOT NULL))
);
CREATE TABLE identidad_cliente (
    customer_source_id TEXT PRIMARY KEY REFERENCES clientes(customer_source_id),
    customer_id_2025 TEXT UNIQUE
);
CREATE TABLE pedidos (
    id_pedido_omnicanal TEXT PRIMARY KEY,
    customer_source_id TEXT REFERENCES clientes(customer_source_id),
    ts_pedido_utc TEXT NOT NULL,
    canal TEXT NOT NULL CHECK (canal IN ('Online', 'Tienda')),
    modalidad_entrega TEXT NOT NULL CHECK (modalidad_entrega IN ('despacho', 'retiro_tienda', 'entrega_en_tienda'))
);
CREATE TABLE ventas (
    id_venta TEXT PRIMARY KEY,
    id_pedido_omnicanal TEXT NOT NULL UNIQUE REFERENCES pedidos(id_pedido_omnicanal),
    id_producto TEXT NOT NULL REFERENCES productos(id_producto),
    id_tienda TEXT NOT NULL REFERENCES ubicaciones(id_ubicacion),
    fecha TEXT NOT NULL REFERENCES calendario(fecha),
    estado_venta TEXT NOT NULL CHECK (estado_venta IN ('confirmada', 'pendiente', 'cancelada')),
    cantidad INTEGER NOT NULL CHECK (cantidad > 0 AND cantidad <> 999),
    precio_unitario_clp INTEGER NOT NULL CHECK (precio_unitario_clp > 0),
    costo_unitario_clp INTEGER NOT NULL CHECK (costo_unitario_clp >= 0),
    ts_confirmacion_utc TEXT,
    CHECK (id_pedido_omnicanal = 'PED-' || id_venta),
    CHECK ((estado_venta = 'confirmada') = (ts_confirmacion_utc IS NOT NULL))
);
CREATE TABLE despachos (
    id_despacho TEXT PRIMARY KEY,
    id_pedido_omnicanal TEXT NOT NULL REFERENCES pedidos(id_pedido_omnicanal),
    id_ubicacion_despacho TEXT NOT NULL REFERENCES ubicaciones(id_ubicacion),
    fecha_despacho TEXT NOT NULL REFERENCES calendario(fecha)
);
CREATE TABLE notas_credito (
    id_nota TEXT PRIMARY KEY,
    id_venta_origen TEXT NOT NULL REFERENCES ventas(id_venta),
    fecha_emision TEXT NOT NULL REFERENCES calendario(fecha),
    monto_clp INTEGER NOT NULL CHECK (monto_clp > 0)
);
CREATE TABLE postventa (
    id_orden TEXT PRIMARY KEY,
    id_venta TEXT NOT NULL REFERENCES ventas(id_venta),
    fecha_apertura TEXT NOT NULL REFERENCES calendario(fecha),
    fecha_cierre TEXT REFERENCES calendario(fecha),
    estado TEXT NOT NULL CHECK (estado IN ('recibida', 'en_reparacion', 'cerrada')),
    en_garantia INTEGER NOT NULL CHECK (en_garantia IN (0, 1)),
    CHECK ((estado = 'cerrada') = (fecha_cierre IS NOT NULL)),
    CHECK (fecha_cierre IS NULL OR fecha_cierre >= fecha_apertura)
);
CREATE TABLE change_log (
    dataset_id TEXT NOT NULL,
    stream_id TEXT NOT NULL,
    change_seq INTEGER NOT NULL CHECK (change_seq > 0),
    entity_type TEXT NOT NULL,
    entity_key TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision > 0),
    op TEXT NOT NULL CHECK (op = 'UPSERT'),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    published_at TEXT NOT NULL,
    payload TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL,
    PRIMARY KEY (dataset_id, stream_id, change_seq),
    UNIQUE (dataset_id, stream_id, entity_type, entity_key, revision),
    CHECK (created_at <= updated_at AND updated_at <= published_at)
);
CREATE TRIGGER change_log_no_update BEFORE UPDATE ON change_log
BEGIN SELECT RAISE(ABORT, 'change_log es append-only'); END;
CREATE TRIGGER change_log_no_delete BEFORE DELETE ON change_log
BEGIN SELECT RAISE(ABORT, 'change_log es append-only'); END;

CREATE VIEW estado_canonico AS
SELECT dataset_id, stream_id, change_seq, entity_type, entity_key, revision, op,
       created_at, updated_at, published_at, payload, payload_sha256
FROM (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY dataset_id, stream_id, entity_type, entity_key ORDER BY revision DESC
    ) AS posicion
    FROM change_log
)
WHERE posicion = 1;

CREATE VIEW compras_online_speed AS
SELECT v.id_venta, v.id_pedido_omnicanal, v.id_producto, p.canal, v.id_tienda,
       v.fecha AS fecha_negocio, v.ts_confirmacion_utc
FROM ventas v JOIN pedidos p USING (id_pedido_omnicanal)
WHERE p.canal = 'Online' AND v.estado_venta = 'confirmada';
