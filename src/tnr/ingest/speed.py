"""Fase 5.2 · Integración digital con Speed (carril comercial).

- Manifiesto versionado de ventas Online confirmadas 2026 (contrato tnr-speed-compras.v1).
- Conciliación de eventos purchase de silver_eventos_web contra vw_int_ventas, con historial.
Speed es el único escritor de silver_eventos_web y de sus tablas operacionales: aquí solo se leen.
"""
from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import perf_counter
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import text

from tnr.common.batch import new_run_id
from tnr.common.db import get_engine, run_script
from tnr.common.tipos import utc_now_iso

CONTRACT_VERSION = "tnr-speed-compras.v1"
DATASET_ID = "tnr-sintetico-2026-v1"
ZONE = ZoneInfo("America/Santiago")
MANIFEST_COLUMNS = ("id_venta", "id_pedido_omnicanal", "id_producto", "canal", "id_tienda", "fecha_negocio",
                    "ts_confirmacion_utc")
ESTADOS = ("vinculada", "pendiente", "invalida", "duplicada", "sin_referencia")
POBLACIONES = ("historico_2025_identificado", "historico_2025_anonimo", "compra_digital_2026", "demo_sintetica",
               "operacional_speed")


def settings() -> dict:
    """Parámetros provisionales del contrato; configurables hasta coordinarlos con Speed."""
    return {"stream_id": os.environ.get("TNR_SPEED_STREAM_ID", "tnr-demo-compras-2026"),
            "namespace": os.environ.get("TNR_SPEED_NAMESPACE", DATASET_ID),
            "prefijo": os.environ.get("TNR_SPEED_PREFIJO", "TNR26-"),
            "umbral_pendiente_dias": float(os.environ.get("TNR_WEB_PENDIENTE_DIAS", "7")),
            "tolerancia_horas": float(os.environ.get("TNR_WEB_TOLERANCIA_HORAS", "24"))}


def _canonical(obj) -> bytes:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str).encode()


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def init(cfg):
    engine = get_engine(cfg.warehouse_path)
    with engine.connect() as conn:
        if conn.execute(text("SELECT MAX(version) FROM int_migrations")).scalar_one() < 5:
            raise ValueError("Intelligence 5 debe estar inicializado")
    run_script(engine, "BEGIN;\n" + (cfg.sql_dir / "intelligence/006.sql").read_text(encoding="utf-8") + "\nCOMMIT;")
    with engine.begin() as conn:
        conn.execute(text("UPDATE int_speed_config SET valor=:p WHERE clave='prefijo_eventos'"),
                     {"p": settings()["prefijo"]})


# ------------------------------------------------------------------ manifiesto

def manifest_rows(conn, corte: str) -> list[dict]:
    rows = conn.execute(text("""
        SELECT v.id_venta, v.id_pedido_omnicanal, v.id_producto, v.canal, v.id_tienda, v.fecha AS fecha_negocio,
               json_extract(s.payload, '$.ts_confirmacion_utc') AS ts_confirmacion_utc
        FROM vw_int_ventas v
        JOIN silver_int_estado s ON s.entidad = 'ventas' AND s.clave = v.id_venta
        WHERE v.origen_datos = 'sintetico_2026' AND v.canal = 'Online' AND v.estado_venta = 'confirmada'
          AND v.fecha <= :corte
        ORDER BY v.id_venta"""), {"corte": corte}).mappings().all()
    return [dict(r) for r in rows]


def build_manifest(cfg, corte: str, out_dir: Path) -> dict:
    """Entrega reproducible: el mismo contenido produce el mismo entrega_id y los mismos bytes."""
    started = perf_counter()
    conf = settings()
    with get_engine(cfg.warehouse_path).connect() as conn:
        rows = manifest_rows(conn, corte)
        watermark = conn.execute(text("SELECT MAX(seq) FROM int_watermark")).scalar() or 0
    if any(r["ts_confirmacion_utc"] is None for r in rows):
        raise ValueError("Venta confirmada sin ts_confirmacion_utc: el contrato v1 la exige")
    content_sha = _sha(_canonical(rows))
    header = {"contract_version": CONTRACT_VERSION, "dataset_id": DATASET_ID, "stream_id": conf["stream_id"],
              "namespace": conf["namespace"], "zona_horaria": "America/Santiago", "corte_disponibilidad": corte,
              "watermark_comercial": watermark, "n_ventas": len(rows), "contenido_sha256": content_sha,
              "columnas": list(MANIFEST_COLUMNS)}
    entrega_id = _sha(_canonical(header))
    target = Path(out_dir) / conf["stream_id"] / entrega_id
    table = pa.Table.from_pylist(rows, schema=pa.schema([(c, pa.string()) for c in MANIFEST_COLUMNS]))
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, compression="zstd")
    data = sink.getvalue().to_pybytes()
    reused = target.exists()
    if reused:
        existing = json.loads((target / "manifiesto.json").read_text(encoding="utf-8"))
        if existing["contenido_sha256"] != content_sha or _sha((target / "ventas.parquet").read_bytes()) != \
                existing["archivo"]["sha256"]:
            raise ValueError(f"La entrega {entrega_id} existe con contenido distinto")
    else:
        target.mkdir(parents=True)
        (target / "ventas.parquet").write_bytes(data)
        manifest = {**header, "entrega_id": entrega_id,
                    "archivo": {"ruta": "ventas.parquet", "formato": "parquet", "bytes": len(data), "sha256": _sha(data)}}
        (target / "manifiesto.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
                                                encoding="utf-8")
    file_sha = _sha((target / "ventas.parquet").read_bytes())
    with get_engine(cfg.warehouse_path).begin() as conn:
        conn.execute(text("""INSERT OR IGNORE INTO int_speed_manifiesto VALUES
            (:e,:cv,:d,:s,:n,:c,:w,:nv,:cs,:fs,:r,:t)"""),
                     {"e": entrega_id, "cv": CONTRACT_VERSION, "d": DATASET_ID, "s": conf["stream_id"],
                      "n": conf["namespace"], "c": corte, "w": watermark, "nv": len(rows), "cs": content_sha,
                      "fs": file_sha, "r": str(target), "t": utc_now_iso()})
    return {"entrega_id": entrega_id, "ruta": str(target), "n_ventas": len(rows), "contenido_sha256": content_sha,
            "archivo_sha256": file_sha, "reutilizada": reused, "segundos": round(perf_counter() - started, 3)}


def read_manifest(path: Path) -> tuple[dict, list[dict]]:
    """Lee y verifica una entrega (huella del archivo y del contenido)."""
    path = Path(path)
    header = json.loads((path / "manifiesto.json").read_text(encoding="utf-8"))
    data = (path / "ventas.parquet").read_bytes()
    if _sha(data) != header["archivo"]["sha256"]:
        raise ValueError("Huella del archivo de la entrega inválida")
    rows = pq.read_table(path / "ventas.parquet").to_pylist()
    if _sha(_canonical(rows)) != header["contenido_sha256"] or len(rows) != header["n_ventas"]:
        raise ValueError("Contenido de la entrega inválido")
    return header, rows


# ------------------------------------------------------------------ conciliación

def _local_date(ts_utc: str) -> str:
    return _utc(ts_utc).astimezone(ZONE).date().isoformat()


def conciliar(cfg, *, now: datetime | None = None) -> dict:
    """Clasifica cada purchase de silver_eventos_web y registra solo los cambios efectivos (idempotente)."""
    started = perf_counter()
    conf = settings()
    now = now or datetime.now(timezone.utc)
    ts_now = now.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    run_id = new_run_id("speed_conciliacion")
    tolerance = timedelta(hours=conf["tolerancia_horas"])
    engine = get_engine(cfg.warehouse_path)
    with engine.begin() as conn:
        conn.execute(text("UPDATE int_speed_config SET valor=:p WHERE clave='prefijo_eventos'"), {"p": conf["prefijo"]})
        purchases = conn.execute(text("""
            SELECT id_evento, id_venta, id_sesion, ts_evento, poblacion, customer_id_historico
            FROM vw_int_web_poblacion WHERE tipo = 'purchase' ORDER BY ts_evento, id_evento""")).mappings().all()
        sales = {r["id_venta"]: dict(r) for r in conn.execute(text("""
            SELECT v.id_venta, v.canal, v.estado_venta, v.id_producto, v.fecha, v.customer_id,
                   json_extract(s.payload, '$.ts_confirmacion_utc') AS ts_confirmacion_utc
            FROM vw_int_ventas v
            LEFT JOIN silver_int_estado s ON s.entidad = 'ventas' AND s.clave = v.id_venta
            WHERE v.id_venta IN (SELECT id_venta FROM silver_eventos_web WHERE tipo = 'purchase'
                                 AND id_venta IS NOT NULL)""")).mappings()}
        navigation: dict[str, list[tuple[str, str]]] = {}
        for r in conn.execute(text("""SELECT id_sesion, ts_evento, pagina FROM silver_eventos_web
                WHERE tipo = 'page_view' AND id_sesion IS NOT NULL AND pagina LIKE '/producto/%'""")):
            navigation.setdefault(r.id_sesion, []).append((r.ts_evento, r.pagina))
        previous = {r["id_evento"]: dict(r) for r in conn.execute(text("SELECT * FROM int_web_compra")).mappings()}
        first_valid: dict[str, str] = {}
        counts = {"poblacion": {}, "estado": {}, "por_transicion": {}}
        transitions = alerts = 0
        alert_ids = []
        for p in purchases:
            sale = sales.get(p["id_venta"]) if p["id_venta"] else None
            motivo, sku, fecha, orden = None, None, None, None
            if not p["id_venta"]:
                estado, motivo = "sin_referencia", "purchase sin id_venta"
            elif sale is None:
                estado, motivo = "pendiente", "venta aún no visible en vw_int_ventas"
            elif sale["canal"] != "Online" or sale["estado_venta"] != "confirmada":
                estado, motivo = "invalida", f"venta {sale['canal']}/{sale['estado_venta']}"
            elif p["id_venta"] in first_valid:
                estado, motivo = "duplicada", f"primera compra web: {first_valid[p['id_venta']]}"
            else:
                estado = "vinculada"
                first_valid[p["id_venta"]] = p["id_evento"]
            if sale is not None:
                pages = [pg for ts, pg in navigation.get(p["id_sesion"] or "", []) if ts <= p["ts_evento"]]
                sku = None if not pages else int(f"/producto/{sale['id_producto']}" in pages)
                fecha = int(_local_date(p["ts_evento"]) == sale["fecha"])
                if sale["ts_confirmacion_utc"]:
                    orden = int(abs(_utc(p["ts_evento"]) - _utc(sale["ts_confirmacion_utc"])) <= tolerance)
            old = previous.get(p["id_evento"])
            first_pending = old["ts_primera_pendiente"] if old else None
            if estado == "pendiente" and not first_pending:
                first_pending = ts_now
            latency = old["latencia_visibilidad_s"] if old else None
            if estado == "vinculada" and old and old["estado"] == "pendiente" and first_pending:
                latency = int((now - _utc(first_pending)).total_seconds())
            customer = sale["customer_id"] if sale is not None else None
            record = {"id_evento": p["id_evento"], "id_venta": p["id_venta"], "id_sesion": p["id_sesion"],
                      "poblacion": p["poblacion"], "ts_evento": p["ts_evento"], "estado": estado, "motivo": motivo,
                      "customer_id": customer, "sku_coincide": sku, "fecha_coincide": fecha,
                      "orden_temporal_ok": orden, "ts_primera_pendiente": first_pending,
                      "latencia_visibilidad_s": latency}
            for key in ("poblacion", "estado"):
                counts[key][record[key]] = counts[key].get(record[key], 0) + 1
            if estado == "pendiente" and now - _utc(first_pending) > timedelta(days=conf["umbral_pendiente_dias"]):
                alerts += 1
                alert_ids.append(p["id_evento"])
            changed = old is None or any(old[k] != record[k] for k in record)
            if not changed:
                continue
            conn.execute(text("""INSERT INTO int_web_compra VALUES (:id_evento,:id_venta,:id_sesion,:poblacion,
                    :ts_evento,:estado,:motivo,:customer_id,:sku_coincide,:fecha_coincide,:orden_temporal_ok,
                    :ts_primera_pendiente,:latencia_visibilidad_s,:ts,:run)
                ON CONFLICT(id_evento) DO UPDATE SET id_venta=excluded.id_venta, id_sesion=excluded.id_sesion,
                    poblacion=excluded.poblacion, ts_evento=excluded.ts_evento, estado=excluded.estado,
                    motivo=excluded.motivo, customer_id=excluded.customer_id, sku_coincide=excluded.sku_coincide,
                    fecha_coincide=excluded.fecha_coincide, orden_temporal_ok=excluded.orden_temporal_ok,
                    ts_primera_pendiente=excluded.ts_primera_pendiente,
                    latencia_visibilidad_s=excluded.latencia_visibilidad_s,
                    ts_actualizacion=excluded.ts_actualizacion, run_id=excluded.run_id"""),
                         {**record, "ts": ts_now, "run": run_id})
            if old is None or old["estado"] != estado:
                transitions += 1
                key = f"{old['estado'] if old else None}->{estado}"
                counts["por_transicion"][key] = counts["por_transicion"].get(key, 0) + 1
                conn.execute(text("INSERT INTO int_web_compra_hist(id_evento,estado_anterior,estado_nuevo,detalle,ts,run_id)"
                                  " VALUES (:i,:a,:n,:d,:t,:r)"),
                             {"i": p["id_evento"], "a": old["estado"] if old else None, "n": estado,
                              "d": json.dumps({"motivo": motivo, "latencia_visibilidad_s": latency}, ensure_ascii=False),
                              "t": ts_now, "r": run_id})
        watermark = conn.execute(text("SELECT MAX(seq) FROM int_watermark")).scalar()
        detail = {"conteos": counts, "alertas_pendiente": alert_ids[:50], "segundos": round(perf_counter() - started, 3)}
        conn.execute(text("INSERT INTO int_web_conciliacion_runs VALUES (:r,:i,:f,:w,:u,:tol,:n,:t,:a,:d)"),
                     {"r": run_id, "i": ts_now, "f": utc_now_iso(), "w": watermark, "u": conf["umbral_pendiente_dias"],
                      "tol": conf["tolerancia_horas"], "n": len(purchases), "t": transitions, "a": alerts,
                      "d": json.dumps(detail, ensure_ascii=False)})
    return {"run_id": run_id, "eventos": len(purchases), "transiciones": transitions, "alertas_pendiente": alerts,
            **counts, "segundos": detail["segundos"]}


def status(cfg) -> dict:
    with get_engine(cfg.warehouse_path).connect() as conn:
        q = lambda sql: [dict(r._mapping) for r in conn.execute(text(sql))]
        return {
            "estados": q("SELECT poblacion, estado, COUNT(*) AS n FROM int_web_compra GROUP BY 1,2 ORDER BY 1,2"),
            "banderas": q("""SELECT SUM(sku_coincide=0) AS sku_discrepante, SUM(sku_coincide IS NULL AND estado='vinculada')
                AS sku_sin_navegacion, SUM(fecha_coincide=0) AS fecha_discrepante, SUM(orden_temporal_ok=0) AS orden_discrepante
                FROM int_web_compra WHERE poblacion='compra_digital_2026'"""),
            "compras_validas": conn.execute(text("SELECT COUNT(*) FROM vw_int_web_compra_valida")).scalar(),
            "importe_valido_clp": conn.execute(text("SELECT SUM(importe_bruto_clp) FROM vw_int_web_compra_valida")).scalar(),
            "poblaciones_eventos": q("SELECT poblacion, COUNT(*) AS eventos FROM vw_int_web_poblacion GROUP BY 1 ORDER BY 1"),
            "transiciones": q("SELECT estado_anterior, estado_nuevo, COUNT(*) AS n FROM int_web_compra_hist GROUP BY 1,2"),
            "historico_2025": q("""SELECT COUNT(*) AS clientes, SUM(eventos) AS eventos,
                SUM(eventos_producto_verificable) AS eventos_producto_verificable FROM vw_int_web_actividad_2025"""),
            "ultima_corrida": q("SELECT run_id, n_eventos, n_transiciones, n_alertas_pendiente FROM int_web_conciliacion_runs "
                                "ORDER BY ts_inicio DESC LIMIT 1"),
        }
