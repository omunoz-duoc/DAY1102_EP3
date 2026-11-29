"""Ingesta comercial versionada. Los escritores del baseline quedan aislados."""
from __future__ import annotations

import json
import os
import re
import sqlite3
from collections import Counter
from contextlib import closing, contextmanager
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from zoneinfo import ZoneInfo

from tnr.common.batch import export_parquet, new_run_id
from tnr.common.db import get_engine
from tnr.common.tipos import utc_now_iso
from tnr.ingest.intelligence_source import acquire, canonical, digest, file_hash, inspect_manifest, read_delivery, rows_from

SOURCE = "intelligence"
KEYS = {
    "productos": ("id_producto", r"P[0-9]{3}"),
    "ubicaciones": ("id_ubicacion", r"(?:CD|T)[0-9]{2}"),
    "clientes": ("customer_source_id", r"CO-[0-9a-f]{32}"),
    "pedidos": ("id_pedido_omnicanal", r"PED-V[0-9]{6}"),
    "ventas": ("id_venta", r"V[0-9]{6}"),
    "despachos": ("id_despacho", r"DSP-[0-9]{4}"),
    "notas_credito": ("id_nota", r"NC-[0-9]{4}"),
    "postventa": ("id_orden", r"ST-[0-9]{4}"),
}


@contextmanager
def connection(cfg):
    proxy = get_engine(cfg.warehouse_path).raw_connection()
    try:
        yield proxy.driver_connection
    finally:
        proxy.close()


def initialize(cfg, reference):
    target = cfg.warehouse_path.resolve()
    reference = reference.resolve(strict=True)
    if target.exists() or target == reference:
        raise ValueError("La inicialización requiere un warehouse de destino nuevo")
    target.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(reference.as_uri() + "?mode=ro", uri=True)) as old:
        if old.execute("SELECT COUNT(*) FROM silver_clientes").fetchone()[0] != 2501:
            raise ValueError("El baseline debe conservar sus 2.501 identidades")
        with target.open("xb"):
            pass
        with closing(sqlite3.connect(target)) as dest:
            old.backup(dest)
    with connection(cfg) as conn:
        for path in sorted((cfg.sql_dir / "intelligence").glob("[0-9][0-9][0-9].sql")):
            conn.executescript("BEGIN;\n" + path.read_text(encoding="utf-8") + "\nCOMMIT;")
    return {"warehouse": str(target), "identidades_2025": 2501}


def _timestamp(value):
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z", value):
        raise ValueError("Timestamp UTC inválido")
    return datetime.fromisoformat(value[:-1] + "+00:00")


def _business_date(value):
    day = date.fromisoformat(value)
    if value != day.isoformat() or not "2026-01-01" <= value <= "2026-11-28":
        raise ValueError("Fecha ajena al calendario 2026")
    return value


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def decode(row, header):
    entity, key = row["entity_type"], row["entity_key"]
    field, pattern = KEYS[entity]
    p = json.loads(row["payload"])
    _require(re.fullmatch(pattern, key) and p[field] == key, "Llave de negocio inválida")
    _require(digest(p) == row["payload_sha256"], "Huella de payload inválida")
    _require(row["op"] == "UPSERT", "El contrato 1.0.0 solo admite UPSERT")
    _require(p["dataset_id"] == header["dataset"] and p["origen_datos"] == "sintetico_2026", "Procedencia inválida")
    _require(type(row["revision"]) is int and row["revision"] > 0, "Revisión inválida")
    for field in ("revision", "created_at", "updated_at"):
        _require(row[field] == p[field], f"Sobre y payload difieren: {field}")
    _require(_timestamp(row["created_at"]) <= _timestamp(row["updated_at"]) <= _timestamp(row["published_at"])
             < _timestamp(header["corte"]), "Orden temporal inválido")
    deps = []
    if entity == "clientes":
        _require(p["tipo_cohorte"] in ("existente", "nuevo") and p["estado"] in ("activo", "inactivo"),
                 "Cohorte o estado inválido")
        if p["fecha_alta"] is not None:
            date.fromisoformat(p["fecha_alta"])
        if p["tipo_cohorte"] == "nuevo":
            _business_date(p["fecha_alta"])
            _require(re.fullmatch(r"CRM-S[0-9]{5}", p["id_crm"]), "Ficha nueva inválida")
    elif entity == "productos":
        _require(isinstance(p["categoria"], str) and p["categoria"] and
                 (p["costo_referencia_clp"] is None or
                  type(p["costo_referencia_clp"]) is int and p["costo_referencia_clp"] >= 0), "Producto inválido")
    elif entity == "ubicaciones":
        _require(p["tipo"] in ("tienda", "virtual", "logistica") and bool(p["etiqueta"]), "Ubicación inválida")
    elif entity == "pedidos":
        _timestamp(p["ts_pedido_utc"])
        _require(p["canal"] in ("Online", "Tienda") and
                 p["modalidad_entrega"] in ("despacho", "retiro_tienda", "entrega_en_tienda"), "Pedido inválido")
        if p["customer_source_id"] is not None:
            deps.append(("clientes", p["customer_source_id"]))
    elif entity == "ventas":
        _business_date(p["fecha"])
        for field, lower in (("cantidad", 1), ("precio_unitario_clp", 1), ("costo_unitario_clp", 0)):
            _require(type(p[field]) is int and lower <= p[field] <= 2**63-1, f"{field} inválido")
        _require(p["cantidad"] != 999 and p["id_pedido_omnicanal"] == "PED-" + key, "Cantidad o pedido inválido")
        _require(p["estado_venta"] in ("confirmada", "pendiente", "cancelada"), "Estado de venta inválido")
        ts = p["ts_confirmacion_utc"]
        _require(bool(ts) == (p["estado_venta"] == "confirmada"), "Confirmación inválida")
        if ts:
            _require(_timestamp(ts).astimezone(ZoneInfo("America/Santiago")).date().isoformat() == p["fecha"],
                     "Fecha de confirmación inválida")
        deps = [("pedidos", p["id_pedido_omnicanal"]), ("productos", p["id_producto"]), ("ubicaciones", p["id_tienda"])]
    elif entity == "despachos":
        _business_date(p["fecha_despacho"])
        deps = [("pedidos", p["id_pedido_omnicanal"]), ("ubicaciones", p["id_ubicacion_despacho"]),
                ("ventas", p["id_pedido_omnicanal"].removeprefix("PED-"))]
    elif entity == "notas_credito":
        _business_date(p["fecha_emision"])
        _require(type(p["monto_clp"]) is int and 0 < p["monto_clp"] <= 2**63-1, "Monto inválido")
        deps = [("ventas", p["id_venta_origen"])]
    elif entity == "postventa":
        _business_date(p["fecha_apertura"])
        _require(p["estado"] in ("recibida", "en_reparacion", "cerrada") and type(p["en_garantia"]) is bool,
                 "Postventa inválida")
        close = p["fecha_cierre"]
        _require(bool(close) == (p["estado"] == "cerrada") and
                 (not close or _business_date(close) >= p["fecha_apertura"]), "Cierre inválido")
        deps = [("ventas", p["id_venta"])]
    for parent, value in deps:
        _require(re.fullmatch(KEYS[parent][1], value), "Referencia de origen inválida")
    return p, deps


def _lookup(conn, entity, key):
    row = conn.execute("SELECT payload FROM silver_int_estado WHERE entidad=? AND clave=?", (entity, key)).fetchone()
    return json.loads(row[0]) if row else None


def _identity(conn, p, bridge, key):
    _require(key in bridge, "Cliente ausente del puente de origen")
    historical = bridge[key]
    exists = conn.execute("SELECT customer_id FROM int_identidad WHERE clave=?", (key,)).fetchone()
    if p["tipo_cohorte"] == "existente":
        _require(historical and conn.execute("SELECT 1 FROM silver_clientes WHERE customer_id=? "
                                             "AND estado_identidad='resuelto'", (historical,)).fetchone(),
                 "El cliente histórico no está resuelto")
        _require(not exists or exists[0] == historical, "Conflicto de identidad")
        internal = historical
    else:
        _require(historical is None and (not exists or exists[0].startswith("INT-")), "Conflicto de alta")
        internal = "INT-" + key.removeprefix("CO-")
    other = conn.execute("SELECT clave FROM int_identidad WHERE customer_id=?", (internal,)).fetchone()
    _require(not other or other[0] == key, "La identidad ya está vinculada a otra llave")
    conn.execute("INSERT OR IGNORE INTO int_identidad VALUES (?,?)", (key, internal))


def _apply(conn, row, header, bridge):
    p, deps = decode(row, header)
    entity, key = row["entity_type"], row["entity_key"]
    previous = conn.execute("SELECT dataset,revision,sha,payload FROM silver_int_estado WHERE entidad=? AND clave=?",
                            (entity, key)).fetchone()
    if previous:
        _require(previous[0] == header["dataset"], "Llave perteneciente a otro dataset")
        if row["revision"] < previous[1]:
            return "obsoletos"
        if row["revision"] == previous[1]:
            return "duplicados" if row["payload_sha256"] == previous[2] else "conflictos"
        old = json.loads(previous[3])
        _require(p["created_at"] == old["created_at"] and p["updated_at"] >= old["updated_at"],
                 "Una revisión posterior cambió created_at o retrocedió updated_at")
    if any(_lookup(conn, parent, value) is None for parent, value in deps):
        return "pendientes"
    if entity == "clientes":
        _identity(conn, p, bridge, key)
    legacy = {"ventas": ("silver_ventas", "id_venta"), "pedidos": ("silver_ventas", "id_pedido_omnicanal"),
              "despachos": ("silver_despachos", "id_despacho"),
              "notas_credito": ("silver_notas_credito", "id_nota"), "postventa": ("silver_postventa", "id_orden")}
    if entity in legacy and previous is None:
        table, column = legacy[entity]
        _require(not conn.execute(f"SELECT 1 FROM {table} WHERE {column}=? LIMIT 1", (key,)).fetchone(),
                 "Colisión con una llave 2025")
    if entity == "ventas":
        order = _lookup(conn, "pedidos", p["id_pedido_omnicanal"])
        _require(p["id_tienda"] != "T18" or order["canal"] == "Online", "Canal inválido para T18")
        ordered_at = _timestamp(order["ts_pedido_utc"])
        _require(ordered_at.astimezone(ZoneInfo("America/Santiago")).date().isoformat() == p["fecha"] and
                 (not p["ts_confirmacion_utc"] or ordered_at <= _timestamp(p["ts_confirmacion_utc"])),
                 "Fecha del pedido incompatible con la venta")
    if entity == "pedidos" and deps:
        customer = _lookup(conn, *deps[0])
        ordered_day = _timestamp(p["ts_pedido_utc"]).astimezone(ZoneInfo("America/Santiago")).date().isoformat()
        _require(customer["estado"] == "activo" and (customer["fecha_alta"] or "") <= ordered_day,
                 "Cliente no elegible al crear pedido")
    if entity in ("notas_credito", "despachos", "postventa"):
        sale = _lookup(conn, "ventas", deps[0][1] if entity != "despachos" else deps[2][1])
        day = p[{"notas_credito": "fecha_emision", "despachos": "fecha_despacho", "postventa": "fecha_apertura"}[entity]]
        _require(sale["estado_venta"] == "confirmada" and day >= sale["fecha"], "Secuencia comercial inválida")
        if entity == "notas_credito":
            prior = conn.execute("SELECT COALESCE(SUM(json_extract(payload,'$.monto_clp')),0) FROM silver_int_estado "
                                 "WHERE entidad='notas_credito' AND clave<>? AND json_extract(payload,'$.id_venta_origen')=?",
                                 (key, p["id_venta_origen"])).fetchone()[0]
            _require(prior + p["monto_clp"] <= sale["cantidad"] * sale["precio_unitario_clp"], "Notas exceden el bruto")
    conn.execute("""INSERT INTO silver_int_estado VALUES (?,?,?,?,?,?,?)
                  ON CONFLICT(entidad,clave) DO UPDATE SET revision=excluded.revision,
                  seq=excluded.seq,sha=excluded.sha,payload=excluded.payload
                  WHERE silver_int_estado.dataset=excluded.dataset AND silver_int_estado.revision<excluded.revision""",
                 (entity, key, header["dataset"], row["revision"], row["change_seq"], row["payload_sha256"], canonical(p)))
    return "actualizados" if previous else "insertados"


def full(cfg, source, manifest, *, until=None, page_size=1000):
    return _load(cfg, source, manifest, "full", until, page_size)


def incremental(cfg, source, manifest, *, until=None, page_size=1000):
    return _load(cfg, source, manifest, "incremental", until, page_size)


def backfill(cfg, source, manifest, *, start, end, until=None, page_size=1000):
    _require(_business_date(start) <= _business_date(end), "Ventana de backfill invertida")
    return _load(cfg, source, manifest, "backfill", until, page_size, window=(start, end))


def replay(cfg, delivery_id):
    _require(re.fullmatch(r"[0-9a-f]{64}", delivery_id), "Identificador de entrega inválido")
    path = cfg.bronze_dir / SOURCE / delivery_id
    header, _ = read_delivery(path)
    with connection(cfg) as conn:
        cursor = _cursor(conn, header["dataset"], header["flujo"])
    mode = "backfill" if "ventana" in header else "incremental" if cursor else "full"
    return publish(cfg, path, mode)


def _cursor(conn, dataset, flow):
    return conn.execute("SELECT generacion,seq FROM int_watermark WHERE dataset=? AND flujo=?",
                        (dataset, flow)).fetchone()


def _load(cfg, source, manifest, mode, until, page_size, *, window=None):
    started = perf_counter()
    _require(cfg.warehouse_path.is_file() and cfg.warehouse_path.resolve() != source.resolve(),
             "Se requiere un warehouse de desarrollo inicializado y distinto del origen")
    meta, generation = inspect_manifest(source, manifest)
    dataset, flow = meta["dataset_id"], meta["stream_id"]
    lower = 0
    if mode != "full":
        with connection(cfg) as conn:
            cursor = _cursor(conn, dataset, flow)
        _require(cursor is not None, "Se requiere un full inicial")
        _require(cursor[0] == generation, "Generación de origen incompatible con el cursor")
        if mode == "incremental":
            lower = cursor[1]
        else:
            until = cursor[1] if until is None else until
            _require(until <= cursor[1], "El backfill solo puede revisar un prefijo ya confirmado")
    path = acquire(source, manifest, cfg.bronze_dir / SOURCE, lower, until, page_size,
                   expected_generation=generation, window=window)
    acquired = perf_counter()
    result = publish(cfg, path, mode)
    total = perf_counter() - started
    archived, _ = read_delivery(path)
    result.update(tiempos={"adquisicion": round(acquired - started, 3),
                            "publicacion": round(perf_counter() - acquired, 3), "total": round(total, 3)},
                  registros_por_segundo=round(result["adquiridos"] / total, 2),
                  paginas=[p["filas"] for p in archived["paginas"]],
                  bytes_bronze=sum(f.stat().st_size for f in path.iterdir()),
                  bytes_sqlite=cfg.warehouse_path.stat().st_size)
    return result


def _audit(conn, run_id, row, status, path, reason=""):
    ref, key = f"{path.name}#change_seq={row['change_seq']}", row["entity_key"]
    if status == "rechazados":
        conn.execute("INSERT INTO etl_rechazos(run_id,fuente,ref_bronze,id_registro,motivo,detalle) VALUES(?,?,?,?,?,?)",
                     (run_id, SOURCE, ref, key, "CONTRATO_INT", reason))
    elif status == "conflictos":
        conn.execute("INSERT INTO etl_revision(run_id,fuente,id_registro,motivo,evidencia) VALUES(?,?,?,?,?)",
                     (run_id, SOURCE, key, "MISMA_REVISION_DISTINTO_HASH",
                      canonical({"ref": ref, "sha": row["payload_sha256"]})))
    elif status in ("duplicados", "obsoletos"):
        conn.execute("INSERT INTO etl_exclusiones(run_id,fuente,ref_bronze,id_registro,motivo) VALUES(?,?,?,?,?)",
                     (run_id, SOURCE, ref, key, status.upper()))


def _receive(conn, row, header, bridge, run_id, path):
    dataset, flow, seq = row["dataset_id"], row["stream_id"], row["change_seq"]
    entity, key, revision, sha = (row[n] for n in ("entity_type", "entity_key", "revision", "payload_sha256"))
    conn.execute("SAVEPOINT intelligence_row")
    try:
        decode(row, header)
        seen = conn.execute("SELECT sha FROM int_revisiones WHERE dataset=? AND entidad=? AND clave=? AND revision=?",
                            (dataset, entity, key, revision)).fetchone()
        if seen:
            status = "duplicados" if sha == seen[0] else "conflictos"
        else:
            status = _apply(conn, row, header, bridge)
            conn.execute("INSERT INTO int_revisiones VALUES (?,?,?,?,?,?)", (dataset, entity, key, revision, sha, seq))
        if status == "pendientes":
            conn.execute("INSERT INTO int_pendientes VALUES (?,?,?,?,?)", (dataset, flow, seq, canonical(row), str(path)))
        reason = ""
    except (ValueError, TypeError, KeyError, AttributeError, sqlite3.IntegrityError) as exc:
        conn.execute("ROLLBACK TO intelligence_row")
        status, reason = "rechazados", str(exc)
    finally:
        conn.execute("RELEASE intelligence_row")
    _audit(conn, run_id, row, status, path, reason)
    conn.execute("INSERT INTO int_disposiciones VALUES (?,?,?,?,?,?,?,?,?)",
                 (dataset, flow, seq, entity, key, revision, sha, status, run_id))
    return status


def _resolve_pending(conn, header, bridge, run_id, counts):
    dataset, flow = header["dataset"], header["flujo"]
    while True:
        resolved = 0
        for seq, payload, path in conn.execute(
            "SELECT seq,registro,bronze_path FROM int_pendientes WHERE dataset=? AND flujo=? ORDER BY seq",
            (dataset, flow),
        ).fetchall():
            row = json.loads(payload)
            try:
                status = _apply(conn, row, header, bridge)
                reason = ""
            except (ValueError, sqlite3.IntegrityError) as exc:
                status, reason = "rechazados", str(exc)
            if status == "pendientes":
                continue
            conn.execute("DELETE FROM int_pendientes WHERE dataset=? AND flujo=? AND seq=?", (dataset, flow, seq))
            conn.execute("UPDATE int_disposiciones SET estado=? WHERE dataset=? AND flujo=? AND seq=?",
                         (status, dataset, flow, seq))
            _audit(conn, run_id, row, status, Path(path), reason)
            _touch(conn, row, status)
            counts["pendientes_resueltos"] += 1
            counts["resueltos_" + status] += 1
            resolved += 1
        if not resolved:
            break


def _touch(conn, row, status):
    if status in ("insertados", "actualizados"):
        conn.execute("INSERT OR IGNORE INTO int_touched VALUES (?,?)", (row["entity_type"], row["entity_key"]))


def _backfill_row(conn, row, header, bridge, run_id, path):
    receipt = conn.execute("SELECT estado,sha FROM int_disposiciones WHERE dataset=? AND flujo=? AND seq=?",
                           (header["dataset"], header["flujo"], row["change_seq"])).fetchone()
    # El backfill se limita a recepciones previamente aceptadas. Los rechazos
    # conservan su disposición y los pendientes siguen su propio reintento.
    if not receipt or receipt[0] not in ("insertados", "actualizados", "obsoletos") or receipt[1] != row["payload_sha256"]:
        return "no_elegibles"
    payload = json.loads(row["payload"])
    day = next((payload[f] for f in ("fecha", "fecha_despacho", "fecha_emision", "fecha_apertura") if f in payload), None)
    if row["entity_type"] == "pedidos":
        day = _timestamp(payload["ts_pedido_utc"]).astimezone(ZoneInfo("America/Santiago")).date().isoformat()
    if day is None or not header["ventana"][0] <= day <= header["ventana"][1]:
        return "fuera_ventana"
    status = _apply(conn, row, header, bridge)
    _audit(conn, run_id, row, status, path)
    _require(status != "pendientes", "Backfill sin dependencia canónica")
    return status


def _enqueue_export(conn, run_id):
    count = conn.execute("SELECT COUNT(*) FROM int_touched").fetchone()[0]
    if count:
        conn.execute("INSERT INTO int_exportacion(run_id,estado,filas) VALUES (?,'pendiente',?)", (run_id, count))
        conn.execute("""INSERT INTO int_export_filas
            SELECT ?,e.entidad,e.clave,e.dataset,e.revision,e.seq,e.sha,e.payload
            FROM int_touched t JOIN silver_int_estado e USING(entidad,clave)""", (run_id,))
    return count


def publish(cfg, path, mode):
    header, bridge = read_delivery(path)
    _require(mode in ("full", "incremental", "backfill") and (mode == "backfill") == ("ventana" in header),
             "Modo incompatible con entrega Bronze")
    dataset, flow = header["dataset"], header["flujo"]
    with connection(cfg) as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            existing = conn.execute("SELECT resultado FROM int_entregas WHERE id=?", (header["id"],)).fetchone()
            if existing:
                for _ in rows_from(path, header):
                    pass
                conn.rollback()
                return {**json.loads(existing[0]), "omitido": True}
            cursor = _cursor(conn, dataset, flow)
            if mode == "full":
                _require(not conn.execute("SELECT 1 FROM int_watermark").fetchone() and header["desde"] == 0,
                         "El full requiere un destino sin cursor y rango desde cero")
            elif mode == "backfill":
                _require(cursor and cursor[0] == header["generacion"] and header["hasta"] <= cursor[1],
                         "Backfill fuera del prefijo confirmado")
            else:
                _require(cursor == (header["generacion"], header["desde"]), "Conflicto de generación o cursor")
                if header["desde"] == header["hasta"]:
                    _require(not list(rows_from(path, header)), "Entrega vacía inválida")
                    conn.rollback()
                    return {"adquiridos": 0, "watermark_inicial": cursor[1], "watermark_final": cursor[1],
                            "omitido": True}
            run_id = new_run_id(SOURCE)
            conn.execute("CREATE TEMP TABLE IF NOT EXISTS int_touched (entidad TEXT, clave TEXT, PRIMARY KEY(entidad,clave))")
            conn.execute("DELETE FROM int_touched")
            counts = Counter(dict.fromkeys(("insertados", "actualizados", "duplicados", "rechazados",
                                            "pendientes", "obsoletos", "conflictos", "tardios"), 0))
            _record_run(conn, run_id, path, header, counts, "reproceso" if mode == "backfill" else "normal")
            for row in rows_from(path, header):
                status = (_backfill_row(conn, row, header, bridge, run_id, path) if mode == "backfill"
                          else _receive(conn, row, header, bridge, run_id, path))
                if mode == "full":
                    _require(status in ("insertados", "actualizados"), f"Full inválido: {status}")
                _touch(conn, row, status)
                counts[status] += 1
                if status in ("insertados", "actualizados", "pendientes"):
                    p = json.loads(row["payload"])
                    day = next((p[f] for f in ("fecha", "fecha_despacho", "fecha_emision", "fecha_apertura") if f in p), None)
                    if day and day < _timestamp(row["published_at"]).astimezone(ZoneInfo("America/Santiago")).date().isoformat():
                        counts["tardios"] += 1
            if mode != "backfill":
                _resolve_pending(conn, header, bridge, run_id, counts)
            counts["pendientes_vigentes"] = conn.execute("SELECT COUNT(*) FROM int_pendientes WHERE dataset=? AND flujo=?",
                                                         (dataset, flow)).fetchone()[0]
            result = {"entrega_id": header["id"], "run_id": run_id, "watermark_inicial": cursor[1] if cursor else 0,
                      "watermark_final": cursor[1] if mode == "backfill" else header["hasta"],
                      "adquiridos": header["total"], **counts}
            result["filas_parquet_pendientes"] = _enqueue_export(conn, run_id)
            conn.execute("""UPDATE etl_runs SET n_publicados=?,n_excluidos=?,n_revision=?,n_rechazados=?,detalle=?
                          WHERE run_id=?""",
                         (counts["insertados"] + counts["actualizados"] + counts["resueltos_insertados"] + counts["resueltos_actualizados"],
                          counts["duplicados"] + counts["obsoletos"], counts["conflictos"],
                          counts["rechazados"] + counts["resueltos_rechazados"], canonical(dict(counts)), run_id))
            if mode == "full":
                conn.execute("INSERT INTO int_watermark VALUES (?,?,?,?,?)",
                             (dataset, flow, header["generacion"], header["hasta"], run_id))
            elif mode == "incremental":
                updated = conn.execute("UPDATE int_watermark SET seq=?,run_id=? WHERE dataset=? AND flujo=? "
                                       "AND generacion=? AND seq=?",
                                       (header["hasta"], run_id, dataset, flow, header["generacion"], header["desde"]))
                _require(updated.rowcount == 1, "El cursor se movió durante el commit")
            conn.execute("INSERT INTO int_entregas VALUES (?,?,?,?,?,?,?,?)",
                         (header["id"], header["dataset"], header["flujo"], header["generacion"],
                          header["desde"], header["hasta"], run_id, canonical(result)))
            conn.commit()
            return result
        except Exception:
            conn.rollback()
            raise


def _record_run(conn, run_id, path, header, counts, mode):
    now = utc_now_iso()
    conn.execute("""INSERT INTO etl_runs
        (run_id,fuente,sha256,version_esquema,modo,ts_ingesta,ts_fin,estado,n_recibidos,n_publicados,
         n_excluidos,n_revision,n_rechazados,bronze_path,detalle)
        VALUES(?,?,?,?,?,?,?,'exitoso',?,?,?,?,?,?,?)""",
        (run_id, SOURCE, header["id"], header["version"], mode, now, now, header["total"],
         counts["insertados"] + counts["actualizados"], counts["duplicados"] + counts["obsoletos"],
         counts["conflictos"], counts["rechazados"], str(path), canonical(dict(counts))))


def export_pending(cfg, *, run_id=None):
    started = perf_counter()
    with connection(cfg) as conn:
        jobs = conn.execute("SELECT run_id,filas FROM int_exportacion WHERE estado IN ('fallido','pendiente') "
                            "AND (? IS NULL OR run_id=?) ORDER BY run_id", (run_id, run_id)).fetchall()
    results = []
    for publication, count in jobs:
        target = cfg.parquet_dir / "silver" / "int_export_filas" / f"{publication}.parquet"
        target.parent.mkdir(parents=True, exist_ok=True)
        try:
            with TemporaryDirectory(prefix=".int-parquet-", dir=target.parent) as tmp:
                with get_engine(cfg.warehouse_path).connect() as conn:
                    stage = Path(export_parquet(
                        replace(cfg, parquet_dir=Path(tmp)), conn, "int_export_filas", "silver", publication,
                        "WHERE run_id = :publication ORDER BY entidad,clave", {"publication": publication},
                    ))
                from pyarrow.parquet import ParquetFile
                with ParquetFile(stage) as parquet:
                    _require(parquet.metadata.num_rows == count, "Conteo Parquet inválido")
                sha = file_hash(stage)
                os.replace(stage, target)
            with connection(cfg) as conn:
                conn.execute("UPDATE int_exportacion SET estado='publicado',sha=?,ruta=?,error=NULL WHERE run_id=?",
                             (sha, str(target), publication))
                conn.execute("UPDATE etl_runs SET parquet_path=? WHERE run_id=?", (str(target), publication))
                conn.commit()
            results.append({"run_id": publication, "estado": "publicado", "filas": count, "bytes": target.stat().st_size,
                            "sha256": sha, "ruta": str(target)})
        except Exception as exc:
            with connection(cfg) as conn:
                conn.execute("UPDATE int_exportacion SET estado='fallido',error=? WHERE run_id=? AND estado<>'publicado'",
                             (str(exc), publication))
                conn.commit()
            results.append({"run_id": publication, "estado": "fallido", "error": str(exc)})
    return {"exportaciones": results, "segundos": round(perf_counter() - started, 3)}
