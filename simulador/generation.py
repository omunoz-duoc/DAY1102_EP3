"""Construcción determinista del estado canónico y de sus revisiones."""

from bisect import bisect_right, bisect_left
from calendar import monthrange
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from itertools import accumulate
from random import Random
from zoneinfo import ZoneInfo

from .reference import digest


def count_bps(n, bps):
    return (n * bps + 5000) // 10000


def rng(config, label):
    return Random(int(digest([config["seed"], label]), 16))


def calendar_days(config):
    calendar = config["calendar"]
    start = date.fromisoformat(calendar["business_start_inclusive"])
    end = date.fromisoformat(calendar["business_end_inclusive"])
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    if (start, end) != (date(2026, 1, 1), date(2026, 11, 28)) or len(days) != calendar["expected_calendar_days"]:
        raise ValueError("El calendario debe abarcar los 332 días aprobados de 2026")
    return days


def preflight(config, reference):
    reservations = config["reservations"]
    settings = config["canonical"]
    sales = settings["sales"]
    customer = settings["customers"]
    upper = sales["confirmed_band_inclusive"][1]
    limits = {
        "sales": upper + sales["pending_target"] + sales["cancelled_target"],
        "optional_crm_records": customer["new_band_inclusive"][1],
    }
    for domain in ("shipments", "credit_notes", "service_orders"):
        limits[domain] = count_bps(upper, settings["secondary_records"][domain + "_target_bps"])
    expected_formats = {
        "sales": ("V", 6), "shipments": ("DSP-", 4), "credit_notes": ("NC-", 4),
        "service_orders": ("ST-", 4), "optional_crm_records": ("CRM-S", 5),
    }
    capacity = {}
    for domain, needed in limits.items():
        spec = reservations[domain]
        first, last = spec["first"], spec["last"]
        if (spec["prefix"], spec["digits"]) != expected_formats[domain] or not 0 < first <= last < 10 ** spec["digits"]:
            raise ValueError(f"Formato inválido de reserva: {domain}")
        capacity[domain] = last - first + 1
        if not 0 <= needed <= capacity[domain]:
            raise ValueError(f"Reserva insuficiente para {domain}: {needed} > {capacity[domain]}")
        raw_ids = reference.domains.get(domain, set())
        if domain == "sales":
            raw_ids = raw_ids | {key.removeprefix("PED-") for key in reference.domains.get("orders", ())}
        for value in raw_ids:
            tail = value.removeprefix(spec["prefix"])
            if tail.isascii() and tail.isdecimal() and len(tail) == spec["digits"] and first <= int(tail) <= last:
                raise ValueError(f"Colisión con el histórico en {domain}: {value}")
    if reservations["orders"] != {"prefix": "PED-", "suffix_from": "sales"}:
        raise ValueError("El pedido debe derivar su ID de la venta")
    if settings["secondary_records"]["cross_dataset_children_enabled"] or settings["external_signal_effects_enabled"]:
        raise ValueError("La configuración activa relaciones u observaciones externas fuera del alcance")
    return capacity


def _id(config, entity, ordinal):
    r = config["reservations"][entity]
    number = r["first"] + ordinal
    if not 0 <= ordinal or number > r["last"]:
        raise ValueError(f"Reserva agotada para {entity}")
    return f'{r["prefix"]}{number:0{r["digits"]}d}'


def _allocate(total, weights):
    """Cuotas enteras mediante restos mayores, con orden de desempate estable."""
    denominator = sum(weights)
    if total < 0 or denominator <= 0:
        raise ValueError("Pesos o cupo inválidos")
    shares = [divmod(total * w, denominator) for w in weights]
    counts = [q for q, _ in shares]
    for i in sorted(range(len(weights)), key=lambda i: (-shares[i][1], i))[:total - sum(counts)]:
        counts[i] += 1
    return counts


def _daily_counts(config, ref, days):
    sales = config["canonical"]["sales"]
    target = sales["confirmed_target"]
    historical = config["calibration_reference"]["jan_nov_confirmed_by_month"]
    if target < len(days):
        raise ValueError("Se necesita al menos una venta confirmada por día")
    day_counts = [sum(day.month == m for day in days) for m in range(1, 12)]
    month_counts = _allocate(target, [n * d for n, d in zip(historical, day_counts)])
    counts = []
    for month, n in enumerate(month_counts, 1):
        month_days = [day for day in days if day.month == month]
        random = rng(config, f"calendario-{month}")
        weights = [ref.weekdays[day.weekday()] * random.randint(75, 125) for day in month_days]
        counts.extend(1 + q for q in _allocate(n - len(month_days), weights))
    return counts


def _iso(ts):
    return ts.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Dataset:
    def __init__(self, config):
        self.config = config
        self.current = defaultdict(dict)
        self.changes = []

    def record(self, entity, key, values, ts):
        old = self.current[entity].get(key)
        now = _iso(ts)
        payload = {
            **values,
            "dataset_id": self.config["dataset_id"],
            "origen_datos": self.config["origen_datos"],
            "revision": old["revision"] + 1 if old else 1,
            "created_at": old["created_at"] if old else now,
            "updated_at": now,
        }
        self.current[entity][key] = payload
        self.changes.append((now, entity, key, payload))


def _clients(ds, ref, days, at, smoke):
    c = ds.config
    random = rng(c, "clientes")
    opts = c["canonical"]["customers"]
    known = ref.clients
    if smoke:
        known = sorted(random.sample(known, min(80, len(known))), key=lambda row: row["customer_id"])
    dormant = set(random.sample(range(len(known)), count_bps(len(known), opts["existing_inactive_target_bps"])))
    identities, buyers = [], []
    for i, row in enumerate(known):
        internal = row["customer_id"]
        key = "CO-" + digest(["tnr-2025", internal])[:32]
        identities.append((key, internal))
        inactive = i in dormant
        ds.record("clientes", key, {
            "customer_source_id": key, "fecha_alta": row["fecha_alta"],
            "tipo_cohorte": "existente", "estado": "inactivo" if inactive else "activo", "id_crm": None,
        }, at(days[0]))
        if not inactive:
            buyers.append((key, 0))
    for i in range(opts["new_target"]):
        day = random.randrange(len(days))
        key = "CO-" + digest([c["dataset_id"], c["seed"], "alta", i])[:32]
        identities.append((key, None))
        ds.record("clientes", key, {
            "customer_source_id": key, "fecha_alta": days[day].isoformat(),
            "tipo_cohorte": "nuevo", "estado": "activo", "id_crm": _id(c, "optional_crm_records", i),
        }, at(days[day]))
        if random.randrange(10) != 0:
            buyers.append((key, day))
    return identities, buyers


def _customer_slots(config, buyers, counts):
    """Garantiza actividad para cada comprador de la cohorte y variación en recurrencia."""
    random = rng(config, "asignacion-clientes")
    sales = config["canonical"]["sales"]
    slots = [[i, None] for i, n in enumerate(counts) for _ in range(n)]
    day_starts = list(accumulate([0, *counts]))
    free = list(range(len(slots)))
    repeat_min = config["canonical"]["customers"]["buyer_repeat_min_bps"]
    repeat = set(random.sample([key for key, _ in buyers], (len(buyers) * repeat_min + 9999) // 10000))
    for key, start in sorted(buyers, key=lambda item: (-item[1], item[0])):
        first = bisect_left(free, day_starts[start])
        for _ in range(1 + (key in repeat)):
            if first >= len(free):
                raise ValueError("No hay cupo de compra tras el alta para la cohorte")
            slots[free.pop(random.randrange(first, len(free)))][1] = key
    anonymous = count_bps(len(slots), sales["anonymous_target_bps"])
    if anonymous > len(free):
        raise ValueError("Cupo anónimo incompatible con el tamaño de las cohortes")
    anonymous_slots = set(random.sample(free, anonymous))
    eligible = sorted(buyers, key=lambda item: (item[1], item[0]))
    index = [start for _, start in eligible]
    weights = list(accumulate(random.randint(1, 20) ** 2 for _ in eligible))
    for position in free:
        if position in anonymous_slots:
            continue
        stop = bisect_right(index, slots[position][0])
        if not stop:
            raise ValueError("No hay compradores elegibles al inicio del calendario")
        slots[position][1] = eligible[bisect_right(weights, random.randrange(weights[stop - 1]), hi=stop)][0]
    return slots


def _pick(random, weights):
    return random.choices(tuple(weights), weights=tuple(weights.values()), k=1)[0]


def _sales(ds, ref, days, at, buyers):
    c = ds.config
    opts = c["canonical"]["sales"]
    rev = c["canonical"]["state_revisions"]
    random = rng(c, "ventas")
    slots = _customer_slots(c, buyers, _daily_counts(c, ref, days))
    categories = []
    catalog = sorted(opts["category_target_bps"])
    for label, n in zip(catalog, _allocate(len(slots), [opts["category_target_bps"][k] for k in catalog])):
        categories.extend([label] * n)
    random.shuffle(categories)
    online = set(random.sample(range(len(slots)), count_bps(len(slots), opts["online_target_bps"])))
    revised = set(random.sample(range(len(slots)), count_bps(len(slots), rev["pending_to_confirmed_target_bps_of_confirmed"])))
    pending = opts["pending_target"]
    cancelled = opts["cancelled_target"]
    cancelled_revised = set(random.sample(range(cancelled), count_bps(cancelled, rev["pending_to_cancelled_target_bps_of_cancelled"])))
    records = [(i, customer, "confirmada", j in revised) for j, (i, customer) in enumerate(slots)]
    records.extend((random.randrange(len(days)), None, "pendiente", False) for _ in range(pending))
    records.extend((random.randrange(len(days)), None, "cancelada", i in cancelled_revised) for i in range(cancelled))
    for ordinal, (i, customer, status, transition) in enumerate(records):
        confirm = status == "confirmada"
        channel = "Online" if ordinal in online or (not confirm and random.randrange(2)) else "Tienda"
        category = categories[ordinal] if confirm else random.choice(catalog)
        sku = _pick(random, ref.sku_weights[channel, category])
        candidates = ref.store_weights[channel, category]
        store = _pick(random, candidates)
        mode = _pick(random, ref.channel_modes[channel, store])
        quantity, price, cost = random.choice(ref.price_examples[sku])
        # Muestrear atributos conjuntamente y variar importes sin copiar ventas.
        price = max(1, price * random.randint(92, 108) // 100)
        cost = max(0, cost * random.randint(94, 106) // 100)
        day = days[i]
        when = at(day, random.randrange(8 * 3600, 22 * 3600))
        changed_at = when + timedelta(minutes=5)
        sale = _id(c, "sales", ordinal)
        order = "PED-" + sale
        ds.record("pedidos", order, {
            "id_pedido_omnicanal": order, "customer_source_id": customer,
            "ts_pedido_utc": _iso(when - timedelta(minutes=2)), "canal": channel, "modalidad_entrega": mode,
        }, when - timedelta(minutes=2))
        values = {
            "id_venta": sale, "id_pedido_omnicanal": order, "id_producto": sku, "id_tienda": store,
            "fecha": day.isoformat(), "estado_venta": status, "cantidad": quantity,
            "precio_unitario_clp": price, "costo_unitario_clp": cost,
            "ts_confirmacion_utc": _iso(changed_at if transition else when) if confirm else None,
        }
        if transition:
            ds.record("ventas", sale, {**values, "estado_venta": "pendiente", "ts_confirmacion_utc": None}, when)
        ds.record("ventas", sale, values, changed_at if transition else when)


def _secondary(ds, days, at):
    c = ds.config
    opts = c["canonical"]["secondary_records"]
    eligible = [v for v in ds.current["ventas"].values() if v["estado_venta"] == "confirmada"]
    for domain, entity in (("shipments", "despachos"), ("credit_notes", "notas_credito"), ("service_orders", "postventa")):
        random = rng(c, entity)
        n = count_bps(len(eligible), opts[domain + "_target_bps"])
        if domain == "shipments":
            candidates = [v for v in eligible if ds.current["pedidos"][v["id_pedido_omnicanal"]]["modalidad_entrega"] in {"retiro_tienda", "despacho"}]
        else:
            candidates = eligible
        # La cohorte secundaria necesita un día posterior dentro del corte.
        candidates = [v for v in candidates if v["fecha"] < days[-1].isoformat()]
        closed_count = count_bps(n, c["canonical"]["state_revisions"]["service_orders_eventually_closed_target_bps"])
        for i, sale in enumerate(random.sample(candidates, n)):
            key = _id(c, domain, i)
            sold = date.fromisoformat(sale["fecha"])
            day = sold + timedelta(days=random.randint(1, min(10, (days[-1] - sold).days)))
            if entity == "despachos":
                order = ds.current["pedidos"][sale["id_pedido_omnicanal"]]
                location = sale["id_tienda"]
                if order["modalidad_entrega"] == "despacho" or location == "T18":
                    location = "CD01"
                ds.record(entity, key, {
                    "id_despacho": key, "id_pedido_omnicanal": order["id_pedido_omnicanal"],
                    "id_ubicacion_despacho": location, "fecha_despacho": day.isoformat(),
                }, at(day, 10 * 3600))
            elif entity == "notas_credito":
                gross = sale["precio_unitario_clp"] * sale["cantidad"]
                ds.record(entity, key, {
                    "id_nota": key, "id_venta_origen": sale["id_venta"], "fecha_emision": day.isoformat(),
                    "monto_clp": max(1, gross * random.randint(10, 90) // 100),
                }, at(day, 10 * 3600))
            else:
                values = {
                    "id_orden": key, "id_venta": sale["id_venta"], "fecha_apertura": day.isoformat(),
                    "fecha_cierre": None, "estado": "recibida", "en_garantia": random.randrange(4) != 0,
                }
                ds.record(entity, key, values, at(day, 10 * 3600))
                if i < closed_count:
                    close = min(days[-1], day + timedelta(days=random.randint(1, 10)))
                    ds.record(entity, key, {**values, "estado": "cerrada", "fecha_cierre": close.isoformat()},
                              at(close, 16 * 3600))


def generate(config, ref, smoke=False):
    days = calendar_days(config)
    zone = ZoneInfo(config["calendar"]["timezone"])

    def at(day, seconds=6 * 3600):
        # Evitar horas ambiguas y liberar maestros antes del primer pedido.
        return (datetime.combine(day, time(), zone) + timedelta(seconds=seconds)).astimezone(timezone.utc)

    ds = Dataset(config)
    for row in ref.products:
        ds.record("productos", row["id_producto"], row, at(days[0]))
    for key, label in sorted({**ref.stores, "CD01": "Centro de distribución"}.items()):
        kind = "virtual" if key == "T18" else "logistica" if key.startswith("CD") else "tienda"
        ds.record("ubicaciones", key, {"id_ubicacion": key, "tipo": kind, "etiqueta": label}, at(days[0]))
    identities, buyers = _clients(ds, ref, days, at, smoke)
    _sales(ds, ref, days, at, buyers)
    _secondary(ds, days, at)
    return ds, days, identities
