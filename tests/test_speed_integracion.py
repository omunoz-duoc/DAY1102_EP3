"""Fase 5.2 · Integración digital con Speed: manifiesto, emisor de demostración y conciliación.

Usa el pipeline incremental real (entregas Bronze), el receptor de Speed en proceso y su cierre de ventana.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from tests.conftest import ROOT, make_cfg
from tests.fixtures.emisor_tnr26 import Emisor, emit, sample
from tests.test_intelligence_ingest import TS, delivery, row
from tnr import tasks
from tnr.apps.productor import replay
from tnr.apps.receptor import create_app
from tnr.common.db import get_engine
from tnr.common.eventos_web import insert_eventos, normalize_evento
from tnr.common.identidad import dv_rut
from tnr.ingest import intelligence as pipeline
from tnr.ingest import speed

DAY = "2026-03-01"
CLIENT = "CO-" + "1" * 32
T0 = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)
MIN_1300 = "2025-12-26T13:00:00-03:00"
SPEED_TABLES = ("ctl_ventanas_web", "gold_mart_checkout_minuto", "gold_checkout_sesiones",
                "vw_checkout_provisional", "serving_checkout_minuto")


def sale(seq, n, *, sku="P001", canal="Online", estado="confirmada", tienda=None, precio=500):
    key = f"V{n:06d}"
    order = row(seq, "pedidos", f"PED-{key}", {"customer_source_id": CLIENT, "ts_pedido_utc": TS, "canal": canal,
                "modalidad_entrega": "despacho" if canal == "Online" else "entrega_en_tienda"})
    venta = row(seq + 1, "ventas", key, {"id_pedido_omnicanal": f"PED-{key}", "id_producto": sku,
                "id_tienda": tienda or ("T18" if canal == "Online" else "T01"), "fecha": DAY, "estado_venta": estado,
                "cantidad": 2, "precio_unitario_clp": precio, "costo_unitario_clp": 100,
                "ts_confirmacion_utc": TS if estado == "confirmada" else None})
    return [order, venta]


@pytest.fixture
def speed_env(tmp_path, monkeypatch):
    monkeypatch.delenv("TNR_SPEED_PREFIJO", raising=False)
    reference = make_cfg(tmp_path / "baseline")
    tasks.init(reference)
    rut = f"11111111-{dv_rut(11111111)}"
    with pipeline.connection(reference) as conn:
        conn.execute("INSERT INTO etl_runs(run_id,fuente,version_esquema,ts_ingesta,estado) VALUES('legacy','f','1',?,'exitoso')", (TS,))
        conn.executemany("INSERT INTO silver_clientes (customer_id,consentimiento_publicidad,estado_identidad,"
                         "n_fichas_crm,run_id) VALUES(?,'sin_registro','resuelto',1,'legacy')",
                         [(f"CUS-{i:06}",) for i in range(1, 2502)])
        conn.execute("INSERT INTO ident_rut_customer VALUES(?, 'CUS-000001', 'legacy')", (rut,))
        conn.execute("INSERT INTO silver_productos(id_producto,categoria,run_id) VALUES('P001','Audio','legacy')")
        conn.commit()
    cfg = make_cfg(tmp_path / "destino")
    pipeline.initialize(cfg, reference.warehouse_path)
    rows = [row(1, "productos", "P001", {"categoria": "Audio", "costo_referencia_clp": 100}),
            row(2, "productos", "P002", {"categoria": "Audio", "costo_referencia_clp": 100}),
            row(3, "ubicaciones", "T18", {"tipo": "virtual", "etiqueta": "E-commerce"}),
            row(4, "ubicaciones", "T01", {"tipo": "tienda", "etiqueta": "Tienda"}),
            row(5, "clientes", CLIENT, {"tipo_cohorte": "existente", "estado": "activo", "fecha_alta": "2025-01-01",
                                        "id_crm": "CRM-00001"})]
    rows += sale(6, 100001) + sale(8, 100002, sku="P002") + sale(10, 100003, estado="cancelada") \
        + sale(12, 100004) + sale(14, 100005) + sale(16, 100006, canal="Tienda")
    pipeline.publish(cfg, delivery(cfg, 0, 17, rows, bridge={CLIENT: "CUS-000001"}), "full")
    # Histórico 2025 (escritor oficial de Speed): 2 eventos identificados por RUT y 1 anónimo.
    with get_engine(cfg.warehouse_path).begin() as conn:
        records = [normalize_evento({"id_evento": f"H-{i}", "timestamp": "2025-05-01T10:00:00",
                                     "evento": {"tipo": tipo, "pagina": pagina},
                                     "usuario": {"rut": r, "dispositivo": "mobile"}},
                                    origen="historico", tz=cfg.tz, ref="fixture", ts_ingesta=TS)
                   for i, (tipo, pagina, r) in enumerate([("page_view", "/producto/P001", rut),
                                                          ("purchase", "/checkout", rut),
                                                          ("page_view", "/home", None)])]
        insert_eventos(conn, records, "legacy")
    speed.init(cfg)
    app = create_app(cfg)
    client = app.test_client()

    def post(body: bytes):
        r = client.post("/eventos", data=body, content_type="application/json")
        return r.status_code, r.get_json()
    # Speed operacional: su stream de ejemplo y el cierre real de la ventana 13:00.
    replay(ROOT / "data" / "eventos_web_stream.jsonl", post)
    tasks.close_web(MIN_1300, cfg=cfg)
    yield cfg, post
    app.config["RECEIVER"].close()


def q(cfg, sql):
    with get_engine(cfg.warehouse_path).connect() as conn:
        return conn.execute(text(sql)).fetchall()


def snapshot(cfg):
    return {t: q(cfg, f"SELECT * FROM {t} ORDER BY 1, 2") for t in SPEED_TABLES}


def manifest(cfg, tmp_path):
    out = speed.build_manifest(cfg, "2026-11-28", tmp_path / "intercambio")
    return out, speed.read_manifest(out["ruta"])[1]


def test_manifiesto_determinista_idempotente_y_verificable(speed_env, tmp_path):
    cfg, _ = speed_env
    first, rows = manifest(cfg, tmp_path)
    second, _ = manifest(cfg, tmp_path)
    assert first["entrega_id"] == second["entrega_id"] and second["reutilizada"]
    assert first["archivo_sha256"] == second["archivo_sha256"]
    assert [r["id_venta"] for r in rows] == ["V100001", "V100002", "V100004", "V100005"]   # sin cancelada ni Tienda
    assert set(rows[0]) == set(speed.MANIFEST_COLUMNS)                                    # sin customer_id ni montos
    assert q(cfg, "SELECT COUNT(*) FROM int_speed_manifiesto") == [(1,)]
    parquet = tmp_path / "intercambio" / speed.settings()["stream_id"] / first["entrega_id"] / "ventas.parquet"
    parquet.write_bytes(parquet.read_bytes() + b"x")
    with pytest.raises(ValueError, match="Huella"):
        speed.read_manifest(parquet.parent)


def test_muestra_estratificada_cubre_meses_y_skus():
    rows = [{"id_venta": f"V1{i:05d}", "fecha_negocio": f"2026-{1 + i % 11:02d}-10", "id_producto": f"P{i % 45 + 1:03d}",
             "id_tienda": "T18"} for i in range(5000)]
    picked, coverage = sample(rows, "s", per_month=3)
    assert coverage["meses"] == "11/11" and coverage["skus"] == "45/45"
    assert picked == sample(rows, "s", per_month=3)[0]


def test_conciliacion_estados_transiciones_y_speed_intacto(speed_env, tmp_path):
    cfg, post = speed_env
    _, rows = manifest(cfg, tmp_path)
    by_id = {r["id_venta"]: r for r in rows}
    ventas_antes = q(cfg, "SELECT COUNT(*), SUM(cantidad*precio_unitario_clp) FROM vw_int_ventas")
    clientes_antes = q(cfg, "SELECT COUNT(*) FROM vw_int_clientes")
    speed_antes = snapshot(cfg)
    assert speed_antes["ctl_ventanas_web"], "el fixture debe tener una ventana de Speed cerrada"

    em = Emisor()
    resend = em.normal(by_id["V100001"])                                   # vinculada (+ reenvío idéntico)
    em.normal(by_id["V100002"]); em.duplicada(by_id["V100002"])            # duplicada
    em.sin_referencia("x", datetime(2026, 3, 1, 14, tzinfo=timezone.utc), "P001")
    em.venta_no_valida("V100003", DAY, "P001", "cancelada")                # invalida
    em.sku_discrepante(by_id["V100004"], "P002")
    em.fecha_discrepante(by_id["V100005"])
    em.venta_no_valida("V100006", DAY, "P001", "canal_tienda")             # invalida (no Online)
    em.tardia("V100007", datetime(2026, 3, 1, 14, 59, tzinfo=timezone.utc), "P001")
    assert {p["evento"]["tipo"] for p in em.payloads} <= {"page_view", "add_to_cart", "purchase"}
    assert all(p["id_evento"].startswith("TNR26-DEMO-") for p in em.payloads)
    sent = emit(cfg, post, em.payloads, reenviar=[resend])
    assert sent["fallidos"] == 0
    assert q(cfg, "SELECT COUNT(*) FROM stream_recepciones WHERE estado='duplicada' AND id_evento=:x".replace(
        ":x", f"'{resend['id_evento']}'")) == [(1,)]
    assert snapshot(cfg) == speed_antes                                     # métricas operacionales intactas

    first = speed.conciliar(cfg, now=T0)
    estado = dict(q(cfg, "SELECT id_evento, estado FROM int_web_compra WHERE poblacion='compra_digital_2026'"))
    caso = lambda c: [estado[i] for i in em.casos[c]]
    assert caso("normal") == ["vinculada", "vinculada"]
    assert caso("duplicada") == ["duplicada"]
    assert caso("sin_referencia") == ["sin_referencia"]
    assert caso("cancelada") == ["invalida"] and caso("canal_tienda") == ["invalida"]
    assert caso("sku_discrepante") == ["vinculada"] and caso("fecha_discrepante") == ["vinculada"]
    assert caso("tardia") == ["pendiente"]
    flags = dict(q(cfg, "SELECT id_evento, sku_coincide || '/' || fecha_coincide || '/' || orden_temporal_ok "
                        "FROM int_web_compra WHERE estado='vinculada'"))
    assert flags[em.casos["sku_discrepante"][0]] == "0/1/1" and flags[em.casos["fecha_discrepante"][0]] == "1/0/1"
    # Válidas: solo V100001 y V100002 (las discrepancias quedan auditadas pero fuera de la métrica).
    assert q(cfg, "SELECT id_venta, importe_bruto_clp FROM vw_int_web_compra_valida ORDER BY 1") == [
        ("V100001", 1000), ("V100002", 1000)]
    assert q(cfg, "SELECT compras_validas, compras_con_discrepancia, importe_vinculado_clp FROM vw_int_cliente_digital "
                  "WHERE poblacion='compra_digital_2026'") == [(2, 2, 2000)]       # duplicada no suma ingresos
    assert first["transiciones"] == first["eventos"]

    again = speed.conciliar(cfg, now=T0)
    assert again["transiciones"] == 0 and again["alertas_pendiente"] == 0
    aged = speed.conciliar(cfg, now=T0 + timedelta(days=8))
    assert aged["alertas_pendiente"] >= 1 and aged["transiciones"] == 0

    # Venta tardía: la publica el incremental comercial real; la compra web pasa a vinculada.
    pipeline.publish(cfg, delivery(cfg, 17, 19, sale(18, 100007)), "incremental")
    late = speed.conciliar(cfg, now=T0 + timedelta(days=9))
    tardia = em.casos["tardia"][0]
    assert q(cfg, f"SELECT estado, latencia_visibilidad_s FROM int_web_compra WHERE id_evento='{tardia}'") == [
        ("vinculada", 9 * 86400)]
    assert q(cfg, f"SELECT estado_anterior, estado_nuevo FROM int_web_compra_hist WHERE id_evento='{tardia}' ORDER BY id") == [
        (None, "pendiente"), ("pendiente", "vinculada")]
    assert late["transiciones"] == 1
    assert speed.conciliar(cfg, now=T0 + timedelta(days=9))["transiciones"] == 0
    assert q(cfg, "SELECT COUNT(*) FROM vw_int_clientes") == clientes_antes
    assert q(cfg, "SELECT COUNT(*) FROM vw_int_ventas")[0][0] == ventas_antes[0][0] + 1   # solo la venta tardía


def test_poblaciones_separadas_e_historico_agregado(speed_env, tmp_path):
    cfg, post = speed_env
    _, rows = manifest(cfg, tmp_path)
    em = Emisor()
    em.normal(rows[0])
    emit(cfg, post, em.payloads)
    speed.conciliar(cfg, now=T0)
    poblaciones = dict(q(cfg, "SELECT poblacion, COUNT(*) FROM vw_int_web_poblacion GROUP BY 1"))
    assert poblaciones == {"historico_2025_identificado": 2, "historico_2025_anonimo": 1,
                           "demo_sintetica": 2, "compra_digital_2026": 1, "operacional_speed": 77}
    # Histórico: actividad por cliente sin sesiones ni conversión; su purchase queda sin referencia.
    assert q(cfg, "SELECT customer_id, eventos, purchase_actividad, eventos_producto_verificable "
                  "FROM vw_int_web_actividad_2025") == [("CUS-000001", 2, 1, 1)]
    assert q(cfg, "SELECT customer_id, id_producto, eventos FROM vw_int_web_interes_2025") == [("CUS-000001", "P001", 1)]
    assert q(cfg, "SELECT estado FROM int_web_compra WHERE poblacion='historico_2025_identificado'") == [("sin_referencia",)]
    assert q(cfg, "SELECT poblacion FROM vw_int_cliente_digital ORDER BY 1") == [
        ("compra_digital_2026",), ("historico_2025_identificado",)]
    # Las compras operacionales de Speed se clasifican aparte y nunca entran a métricas válidas.
    assert q(cfg, "SELECT COUNT(*) FROM vw_int_web_compra_valida WHERE poblacion<>'compra_digital_2026'") == [(0,)]


def test_emisor_no_toca_ventanas_cerradas_ni_emite_checkout(speed_env):
    cfg, post = speed_env
    antes = snapshot(cfg)
    em = Emisor()
    em.tardia("V100001", datetime(2025, 12, 26, 16, 0, 30, tzinfo=timezone.utc), "P001")   # minuto cerrado 13:00 local
    with pytest.raises(ValueError, match="ventana de checkout cerrada"):
        emit(cfg, post, em.payloads)
    bad = [{**em.payloads[0], "evento": {"tipo": "checkout_request", "codigo_http": 200}}]
    with pytest.raises(ValueError, match="checkout_request"):
        emit(cfg, post, bad)
    assert snapshot(cfg) == antes
    assert q(cfg, "SELECT COUNT(*) FROM silver_eventos_web WHERE id_evento LIKE 'TNR26-%'") == [(0,)]
