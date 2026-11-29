"""Lectura de llaves crudas y del perfil comercial congelado de 2025."""

import csv
import hashlib
import json
import re
import sqlite3
from contextlib import closing
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from unicodedata import normalize


def canonical(value):
    return normalize("NFC", json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False))


def digest(value):
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


def file_hash(path):
    with path.open("rb") as stream:
        h = hashlib.sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
        return h.hexdigest()


def input_hashes(root):
    # La evidencia de 2025 comprende archivos de entrada, no salidas de la CLI.
    names = (
        "LEEME.md", "clientes_crm.csv", "despachos.csv", "eventos_web_stream.jsonl",
        "inventario_inicial.csv", "logs_web_tnr.json", "movimientos_inventario.jsonl",
        "notas_credito.csv", "postventa_mock.py", "postventa_pagina_1.json",
        "postventa_pagina_2.json", "postventa_pagina_3.json", "productos_tnr_ampliados.xlsx",
        "referencia/dataset_tnr_original.xlsx", "ventas_2025_tnr_ampliadas.csv", "ventas_db.sql",
    )
    return {name: file_hash(root / name) for name in names}


def _csv(root, name):
    with (root / name).open(encoding="utf-8-sig", newline="") as stream:
        yield from csv.DictReader(stream, delimiter=";")


def _json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def raw_domains(root):
    """Reserva incluso referencias sin contraparte, sin exportar datos personales."""
    domains = defaultdict(set)
    stores = {}
    for row in _csv(root, "ventas_2025_tnr_ampliadas.csv"):
        domains["sales"].add(row["id_venta"].strip().upper())
        domains["orders"].add(row["id_pedido_omnicanal"].strip().upper())
        store = row["id_tienda"].strip().upper()
        city = row["ciudad_tienda"].strip()
        if stores.setdefault(store, city) != city:
            raise ValueError(f"Tienda sin etiqueta unívoca: {store}")
    # El dump versionado tiene un INSERT multirregistro con una tupla por línea.
    sql_sales, sql_orders = set(), set()
    sql_rows = 0
    with (root / "ventas_db.sql").open(encoding="utf-8-sig") as stream:
        for line in stream:
            if not re.match(r"^\(\d+,\s", line):
                continue
            row = next(csv.reader([line.strip().rstrip(",;")[1:-1]], quotechar="'", skipinitialspace=True))
            if len(row) != 17:
                raise ValueError("Forma inesperada en ventas_db.sql")
            sql_sales.add(row[1].strip().upper())
            sql_orders.add(row[12].strip().upper())
            sql_rows += 1
    if not sql_rows or sql_sales != domains["sales"] or sql_orders != domains["orders"]:
        raise ValueError("Los dominios de ventas/pedidos del dump y el CSV difieren")
    domains["canonical_2025_sales"] = set(sql_sales)
    for row in _csv(root, "despachos.csv"):
        domains["shipments"].add(row["id_despacho"].strip().upper())
        domains["orders"].add(row["id_pedido_omnicanal"].strip().upper())
    for row in _csv(root, "notas_credito.csv"):
        domains["credit_notes"].add(row["id_nota"].strip().upper())
        domains["sales"].add(row["id_venta_origen"].strip().upper())
    for page in range(1, 4):
        for row in _json(root / f"postventa_pagina_{page}.json")["ordenes"]:
            domains["service_orders"].add(row["id_orden"].strip().upper())
            domains["sales"].add(row["id_venta"].strip().upper())
    for row in _csv(root, "clientes_crm.csv"):
        domains["optional_crm_records"].add(row["id_crm"].strip().upper())
    events = _json(root / "logs_web_tnr.json")
    with (root / "eventos_web_stream.jsonl").open(encoding="utf-8-sig") as stream:
        events.extend(json.loads(line) for line in stream if line.strip())
    for event in events:
        sale_id = event.get("evento", {}).get("id_venta")
        if sale_id:
            domains["sales"].add(sale_id.strip().upper())
    domains["sales"].update(order.removeprefix("PED-") for order in domains["orders"])
    return dict(domains), stores


@dataclass
class Reference:
    products: list
    clients: list
    stores: dict
    domains: dict
    sku_weights: dict
    store_weights: dict
    price_examples: dict
    channel_modes: dict
    weekdays: dict
    profile_sha256: str


def read_reference(data, warehouse, calibration):
    domains, stores = raw_domains(data)
    path = warehouse.resolve(strict=True)
    wal = Path(str(path) + "-wal")
    if wal.exists() and wal.stat().st_size:
        raise ValueError("Use un snapshot 2025 cerrado y sin cambios pendientes en WAL")
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        clients = [dict(row) for row in conn.execute(
            "SELECT customer_id, fecha_alta FROM silver_clientes "
            "WHERE estado_identidad='resuelto' ORDER BY customer_id"
        )]
        client_count = conn.execute("SELECT COUNT(*) FROM silver_clientes").fetchone()[0]
        products = [dict(row) for row in conn.execute(
            "SELECT id_producto, categoria, subcategoria, marca, costo_referencia_clp "
            "FROM silver_productos ORDER BY id_producto"
        )]
        rows = conn.execute(
            "SELECT id_venta, fecha, id_producto, categoria, id_tienda, canal, modalidad_entrega, "
            "cantidad, precio_unitario_clp, costo_unitario_clp, customer_id IS NULL AS anonima "
            "FROM gold_mart_ventas WHERE fecha_corte='2025-12-31' ORDER BY id_venta"
        ).fetchall()
    if (len(rows), client_count) != (calibration["annual_confirmed"], calibration["baseline_customer_count"]):
        raise ValueError("El warehouse no coincide con el corte 2025 de calibración")
    if any(row["id_venta"] not in domains["canonical_2025_sales"] for row in rows):
        raise ValueError("El perfil congelado contiene ventas ajenas a los datos crudos")
    months = Counter(row["fecha"][:7] for row in rows)
    if ([months[f"2025-{m:02d}"] for m in range(1, 12)] != calibration["jan_nov_confirmed_by_month"]
            or sum(row["canal"] == "Online" for row in rows) != calibration["annual_online_confirmed"]
            or sum(row["anonima"] for row in rows) != calibration["annual_anonymous_confirmed"]):
        raise ValueError("Los agregados del warehouse difieren de la calibración congelada")
    sku, store, price, modes = defaultdict(Counter), defaultdict(Counter), defaultdict(list), defaultdict(Counter)
    weekdays = Counter()
    profile = hashlib.sha256()
    for row in rows:
        sku[row["canal"], row["categoria"]][row["id_producto"]] += 1
        store[row["canal"], row["categoria"]][row["id_tienda"]] += 1
        price[row["id_producto"]].append((row["cantidad"], row["precio_unitario_clp"], row["costo_unitario_clp"]))
        modes[row["canal"], row["id_tienda"]][row["modalidad_entrega"]] += 1
        weekdays[date.fromisoformat(row["fecha"]).weekday()] += 1
        profile.update((canonical(list(row)) + "\n").encode("utf-8"))
    if set(price) != {p["id_producto"] for p in products} or not clients or not stores:
        raise ValueError("El baseline no contiene todos los maestros necesarios")
    return Reference(products, clients, stores, domains, sku, store, price, modes, weekdays, profile.hexdigest())
