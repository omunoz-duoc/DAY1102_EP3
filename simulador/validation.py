"""Validaciones del estado persistido, antes de publicar la corrida."""

from collections import Counter
from datetime import datetime
from zoneinfo import ZoneInfo


def _require(condition, label):
    if not condition:
        raise ValueError(f"Estado canónico inválido: {label}")


def validate(conn, config, ref, identities):
    def scalar(query):
        return conn.execute(query).fetchone()[0]

    _require(scalar("PRAGMA integrity_check") == "ok", "integridad SQLite")
    _require(not conn.execute("PRAGMA foreign_key_check").fetchone(), "llaves foráneas")
    guards = {
        "pedido y venta uno a uno": """
            SELECT COUNT(*) FROM pedidos p LEFT JOIN ventas v USING (id_pedido_omnicanal) WHERE v.id_venta IS NULL
        """,
        "clientes activos y alta anterior al pedido": """
            SELECT COUNT(*) FROM pedidos p JOIN clientes c USING (customer_source_id)
            JOIN ventas v USING(id_pedido_omnicanal)
            WHERE c.estado <> 'activo' OR c.fecha_alta > v.fecha
        """,
        "despacho de confirmada y en secuencia": """
            SELECT COUNT(*) FROM despachos d JOIN ventas v USING(id_pedido_omnicanal)
            JOIN pedidos p USING(id_pedido_omnicanal)
            WHERE v.estado_venta <> 'confirmada' OR d.fecha_despacho <= v.fecha
               OR d.id_ubicacion_despacho = 'T18' OR p.modalidad_entrega = 'entrega_en_tienda'
        """,
        "notas válidas y dentro del bruto": """
            SELECT COUNT(*) FROM (
                SELECT v.id_venta FROM notas_credito n JOIN ventas v ON v.id_venta=n.id_venta_origen
                GROUP BY v.id_venta HAVING v.estado_venta <> 'confirmada'
                OR MIN(n.fecha_emision) <= v.fecha OR SUM(n.monto_clp) > v.cantidad*v.precio_unitario_clp
            )
        """,
        "postventa de confirmada y en secuencia": """
            SELECT COUNT(*) FROM postventa p JOIN ventas v USING(id_venta)
            WHERE v.estado_venta <> 'confirmada' OR p.fecha_apertura <= v.fecha
        """,
        "T18 solo Online": """
            SELECT COUNT(*) FROM ventas v JOIN pedidos p USING (id_pedido_omnicanal)
            WHERE v.id_tienda = 'T18' AND p.canal <> 'Online'
        """,
        "continuidad de versiones": """
            SELECT COUNT(*) FROM (
                SELECT entity_type, entity_key FROM change_log GROUP BY 1, 2
                HAVING MIN(revision) <> 1 OR MAX(revision) <> COUNT(*) OR MIN(created_at) <> MAX(created_at)
            )
        """,
        "orden temporal de cambios": """
            SELECT COUNT(*) FROM (
                SELECT published_at, LAG(published_at) OVER (ORDER BY change_seq) AS previa,
                       updated_at, LAG(updated_at) OVER (
                           PARTITION BY entity_type, entity_key ORDER BY revision
                       ) AS actualizacion_previa
                FROM change_log
            ) WHERE published_at < previa OR updated_at < actualizacion_previa
        """,
    }
    for label, query in guards.items():
        _require(scalar(query) == 0, label)
    cutoff = config["calendar"]["availability_end_exclusive_utc"]
    _require(scalar("SELECT MAX(published_at) FROM change_log") < cutoff, "corte exclusivo de disponibilidad")
    _require(scalar("SELECT COUNT(*) FROM calendario") == 332, "332 fechas")
    _require(scalar("SELECT COUNT(*) FROM calendario WHERE comparable=1") == 308, "308 fechas comparables")
    actual_identities = conn.execute("SELECT * FROM identidad_cliente").fetchall()
    known = {r["customer_id"] for r in ref.clients}
    _require(len(identities) == len(actual_identities) == scalar("SELECT COUNT(*) FROM clientes")
             and set(identities) == set(actual_identities)
             and all(internal is None or internal in known for _, internal in actual_identities)
             and scalar("SELECT COUNT(*) FROM clientes JOIN identidad_cliente USING(customer_source_id) "
                        "WHERE (tipo_cohorte='existente') <> (customer_id_2025 IS NOT NULL)") == 0,
             "puente de identidad")
    for domain, table, field in (
        ("sales", "ventas", "id_venta"), ("orders", "pedidos", "id_pedido_omnicanal"),
        ("optional_crm_records", "clientes", "id_crm"), ("shipments", "despachos", "id_despacho"),
        ("credit_notes", "notas_credito", "id_nota"), ("service_orders", "postventa", "id_orden"),
    ):
        keys = {r[0] for r in conn.execute(f"SELECT {field} FROM {table}")}
        _require(not keys.intersection(ref.domains.get(domain, ())), f"colisión con 2025 en {domain}")

    zone = ZoneInfo(config["calendar"]["timezone"])
    for day, confirmation, order in conn.execute(
        "SELECT fecha,ts_confirmacion_utc,ts_pedido_utc FROM ventas JOIN pedidos USING(id_pedido_omnicanal)"
    ):
        order_day = datetime.fromisoformat(order.replace("Z", "+00:00")).astimezone(zone).date().isoformat()
        _require(order_day == day, "fecha local del pedido")
        if confirmation:
            confirm_day = datetime.fromisoformat(confirmation.replace("Z", "+00:00")).astimezone(zone).date().isoformat()
            _require(order <= confirmation and confirm_day == day, "fecha local de confirmación")

    counts = dict(conn.execute("SELECT estado_venta, COUNT(*) FROM ventas GROUP BY 1"))
    total = counts["confirmada"]
    options = config["canonical"]["sales"]
    _require(counts.get("pendiente", 0) == options["pending_target"] and
             counts.get("cancelada", 0) == options["cancelled_target"], "cuotas de estados no confirmados")
    sales = conn.execute("""
        SELECT v.fecha,p.canal,p.customer_source_id,cat.categoria
        FROM ventas v JOIN pedidos p USING(id_pedido_omnicanal) JOIN productos cat USING(id_producto)
        WHERE v.estado_venta='confirmada'
    """).fetchall()
    online = sum(row[1] == "Online" for row in sales)
    buyers = Counter(row[2] for row in sales if row[2] is not None)
    anonymous = total - sum(buyers.values())
    by_category = Counter(row[3] for row in sales)
    by_month = Counter(row[0][:7] for row in sales)
    _require(len({row[0] for row in sales}) == 332, "ventas confirmadas en todo el calendario")

    def within(value, band, label):
        _require(band[0] <= value <= band[1], label)

    def bps(count, n):
        return 10000 * count / n

    within(total, options["confirmed_band_inclusive"], "banda de confirmadas")
    within(bps(online, total), options["online_band_bps_inclusive"], "banda Online")
    within(bps(anonymous, total), options["anonymous_band_bps_inclusive"], "banda anónima")
    for category, target in options["category_target_bps"].items():
        _require(abs(bps(by_category[category], total) - target) <= options["category_tolerance_bps"],
                 f"banda de categoría {category}")
    days_per_month = Counter(day[:7] for (day,) in conn.execute("SELECT fecha FROM calendario"))
    weights = {month: value * days_per_month[month] for month, value in zip(
        sorted(days_per_month), config["calibration_reference"]["jan_nov_confirmed_by_month"]
    )}
    for month, weight in weights.items():
        _require(abs(bps(by_month[month], total) - bps(weight, sum(weights.values())))
                 <= options["month_share_tolerance_bps"], f"banda mensual {month}")
    client_counts = dict(conn.execute("SELECT tipo_cohorte, COUNT(*) FROM clientes GROUP BY 1"))
    new = client_counts.get("nuevo", 0)
    inactive = scalar("SELECT COUNT(*) FROM clientes WHERE tipo_cohorte='existente' AND estado='inactivo'")
    repeat = sum(n > 1 for n in buyers.values())
    customers = config["canonical"]["customers"]
    _require(new == customers["new_target"], "objetivo de altas")
    within(new, customers["new_band_inclusive"], "banda de altas")
    within(bps(inactive, client_counts["existente"]), customers["existing_inactive_band_bps_inclusive"], "banda inactividad")
    _require(bps(repeat, len(buyers)) >= customers["buyer_repeat_min_bps"], "mínimo de recurrencia")
    gross, cost = conn.execute("""
        SELECT SUM(cantidad * precio_unitario_clp), SUM(cantidad * costo_unitario_clp)
        FROM ventas WHERE estado_venta='confirmada'
    """).fetchone()
    credits = scalar("SELECT COALESCE(SUM(monto_clp),0) FROM notas_credito")
    return {
        "confirmadas": total, "por_estado": counts, "online": online, "anonimas": anonymous,
        "compradores": len(buyers), "compradores_recurrentes": repeat,
        "altas": new, "existentes_inactivos": inactive,
        "por_categoria": dict(by_category), "por_mes": dict(by_month),
        "monto_bruto_clp": gross, "costo_aplicado_clp": cost, "notas_clp": credits,
        "monto_neto_clp": gross - credits,
    }
