"""Fases 5.3 + 5.4 · Gold Cliente 360 y RFM: grano, temporalidad, conciliación, consentimiento y separación digital."""
from __future__ import annotations

import json

import pandas as pd
import pytest
from sqlalchemy import text

from tests.conftest import make_cfg
from tnr import tasks
from tnr.common.db import get_engine, run_script
from tnr.common.eventos_web import insert_eventos, normalize_evento
from tnr.common.identidad import dv_rut
from tnr.gold import cliente360 as c360

INT5 = "INT-" + "5" * 32
RUT1 = f"11111111-{dv_rut(11111111)}"
C25, C26 = "2025-12-31", "2026-11-28"


def _estado(conn, entidad, clave, payload):
    conn.execute(text("INSERT INTO silver_int_estado VALUES (:e,:k,'d',1,1,'x',:p)"),
                 {"e": entidad, "k": clave, "p": json.dumps(payload)})


def _sale25(conn, n, fecha, customer_rut, canal="Tienda", sku="P001", qty=2, price=1000, cost=400):
    vid = f"V{n:06d}"
    conn.execute(text("""INSERT INTO silver_ventas(id_venta,fecha,cantidad,precio_unitario_clp,costo_unitario_clp,canal,
        estado_venta,id_producto,id_tienda,id_pedido_omnicanal,estado_vinculo_cliente,fila_origen,run_id)
        VALUES (:v,:f,:q,:p,:c,:canal,'confirmada',:s,'T01',:ped,'rut_disponible',:n,'base')"""),
                 {"v": vid, "f": fecha, "q": qty, "p": price, "c": cost, "canal": canal, "s": sku, "ped": f"PED-{vid}", "n": n})
    if customer_rut:
        conn.execute(text("INSERT INTO silver_ventas_identidad VALUES (:v,:r,'base')"), {"v": vid, "r": customer_rut})
    return vid


def _sale26(conn, n, fecha, source, canal="Online", sku="P002", qty=1, price=5000, cost=2000):
    vid = f"V{n:06d}"
    _estado(conn, "pedidos", f"PED-{vid}", {"customer_source_id": source, "canal": canal, "modalidad_entrega": "despacho"})
    _estado(conn, "ventas", vid, {"fecha": fecha, "id_pedido_omnicanal": f"PED-{vid}", "id_producto": sku, "id_tienda": "T18",
                                  "estado_venta": "confirmada", "cantidad": qty, "precio_unitario_clp": price,
                                  "costo_unitario_clp": cost, "ts_confirmacion_utc": fecha + "T15:00:00.000Z"})
    return vid


@pytest.fixture
def cfg(tmp_path):
    cfg = make_cfg(tmp_path)
    tasks.init(cfg)
    engine = get_engine(cfg.warehouse_path)
    for f in sorted((cfg.sql_dir / "intelligence").glob("[0-9][0-9][0-9].sql")):
        run_script(engine, f.read_text(encoding="utf-8"))
    ruts = {i: f"{10000000 + i}-{dv_rut(10000000 + i)}" for i in range(1, 5)}
    ruts[1] = RUT1
    with engine.begin() as conn:
        for run, fuente, ts in (("base", "fixture", "2025-01-01T00:00:00.000Z"), ("geo", "ext_geo", "2026-11-29T22:27:14.588Z"),
                                ("censo", "ext_censo", "2026-11-29T22:27:16.038Z"), ("hs", "ext_hubspot", "2026-11-30T00:22:17.054Z"),
                                ("crm", "clientes", "2026-11-29T22:08:12.235Z")):
            conn.execute(text("INSERT INTO etl_runs(run_id,fuente,version_esquema,ts_ingesta,estado) VALUES (:r,:f,'1',:t,'exitoso')"),
                         {"r": run, "f": fuente, "t": ts})
        conn.execute(text("INSERT INTO silver_productos(id_producto,categoria,run_id) VALUES ('P001','Audio','base'),('P002','Gaming','base')"))
        for i, (consent, comuna, estado) in enumerate([("si", "Santiago", "resuelto"), ("si", "Temuco", "resuelto"),
                                                       ("sin_registro", "Santiago", "resuelto"), ("no", None, "revision")], 1):
            conn.execute(text("INSERT INTO silver_clientes VALUES (:c,:co,'web','2024-01-01',:s,:e,1,'base')"),
                         {"c": f"CUS-{i:06d}", "co": comuna, "s": consent, "e": estado})
            conn.execute(text("INSERT INTO ident_rut_customer VALUES (:r,:c,'base')"), {"r": ruts[i], "c": f"CUS-{i:06d}"})
        # C1 omnicanal: 2025 Tienda con 3 notas (una posterior al corte 2025) y 2 postventas; 2026 Online.
        s1 = _sale25(conn, 1, "2025-03-10", ruts[1])
        conn.execute(text("INSERT INTO silver_notas_credito VALUES ('NC-0001',:v,'2025-04-01',500,'base'),"
                          "('NC-0002',:v,'2025-05-01',300,'base'),('NC-0003',:v,'2026-01-10',100,'base'),"
                          "('NC-0099','V999999','2025-06-01',50,'base')"), {"v": s1})
        conn.execute(text("INSERT INTO silver_postventa VALUES ('ST-0001',:v,'cerrada','2025-04-01','2025-04-05',1,1,'base'),"
                          "('ST-0002',:v,'recibida','2025-11-01',NULL,0,1,'base')"), {"v": s1})
        _estado(conn, "clientes", "CO-" + "1" * 32, {"tipo_cohorte": "existente", "fecha_alta": "2024-01-01"})
        conn.execute(text("INSERT INTO int_identidad VALUES (:k,'CUS-000001')"), {"k": "CO-" + "1" * 32})
        s2 = _sale26(conn, 100001, "2026-11-01", "CO-" + "1" * 32)
        _estado(conn, "postventa", "ST-0100", {"id_orden": "ST-0100", "id_venta": s2, "estado": "cerrada",
                                               "fecha_apertura": "2026-11-20", "fecha_cierre": "2026-11-29", "en_garantia": True})
        # C2 solo 2025 (inactivo en 2026); C3 sin compras; C4 en revisión con compra.
        _sale25(conn, 2, "2025-02-01", ruts[2], sku="P002")
        _sale25(conn, 3, "2025-06-01", ruts[4])
        # C5 alta 2026 sin CRM con compra reciente; venta anónima 2026.
        _estado(conn, "clientes", "CO-" + "5" * 32, {"tipo_cohorte": "nuevo", "fecha_alta": "2026-10-01"})
        conn.execute(text("INSERT INTO int_identidad VALUES (:k,:c)"), {"k": "CO-" + "5" * 32, "c": INT5})
        _sale26(conn, 100002, "2026-11-15", "CO-" + "5" * 32)
        _sale26(conn, 100003, "2026-11-16", None, price=7000)
        # Enriquecimientos posteriores al corte: HubSpot (C1 'no', prospecto) y territorio (solo Santiago).
        for hs_id, key, cid, consent, estado in (("1001", "a" * 16, "CUS-000001", "no", "determinista"),
                                                 ("1002", "b" * 16, None, "sin_registro", "prospecto_sin_identidad")):
            conn.execute(text("""INSERT INTO silver_hs_contacto VALUES (:h,:k,'tnr-hubspot-piloto-v1',:c,'prospecto',:s,NULL,
                'lead','2026-11-30T00:16:13.936Z','2026-11-30T00:16:13.936Z',0,:e,'x','ref','hs')"""),
                         {"h": hs_id, "k": "TNRSYN-" + key, "c": cid, "s": consent, "e": estado})
        conn.execute(text("INSERT INTO ident_hubspot_customer VALUES ('1001','CUS-000001','tnr_customer_id','hs','2026-11-30T00:22:17Z')"))
        conn.execute(text("INSERT INTO silver_ext_geo VALUES ('geo','13101','13','131','Santiago','Santiago','Metropolitana','MOP','x')"))
        conn.execute(text("INSERT INTO silver_ext_alias_geo VALUES ('geo','cliente','Santiago','Santiago','13101','declarada','m','e')"))
        conn.execute(text("INSERT INTO silver_ext_censo VALUES ('censo','13101',2024,100,40,10,10,10,10,30,20,10,'INE')"))
        # Digital: 2 eventos históricos de C1 y 1 evento de demostración TNR26 (debe excluirse).
        records = [normalize_evento({"id_evento": eid, "timestamp": ts, "id_sesion": ses,
                                     "evento": {"tipo": tipo, "pagina": pag, **({"id_venta": "V100001"} if tipo == "purchase" else {})},
                                     "usuario": {"rut": rut, "dispositivo": "mobile"}},
                                    origen=origen, tz=cfg.tz, ref="f", ts_ingesta="2026-11-29T00:00:00.000Z")
                   for eid, ts, ses, tipo, pag, rut, origen in (
                       ("H-1", "2025-05-01T10:00:00", None, "page_view", "/producto/P001", RUT1, "historico"),
                       ("H-2", "2025-05-02T10:00:00", None, "purchase", "/checkout", RUT1, "historico"),
                       ("TNR26-DEMO-EVT-x", "2026-11-01T12:00:00Z", "TNR26-DEMO-SES-x", "purchase", "/checkout", None, "stream"))]
        insert_eventos(conn, records, "base")
    return cfg


def pub(cfg, corte=C26, modalidad="retrospectiva"):
    return c360.publish(cfg, corte, modalidad)


def rows(cfg, publish_id):
    with get_engine(cfg.warehouse_path).connect() as conn:
        return pd.read_sql_query(text("SELECT * FROM gold_c360_cliente WHERE publish_id=:p"), conn,
                                 params={"p": publish_id}).set_index("customer_id")


def q(cfg, sql, **p):
    with get_engine(cfg.warehouse_path).connect() as conn:
        return conn.execute(text(sql), p).fetchall()


def test_grano_poblacion_conciliacion_y_prospectos(cfg):
    out = pub(cfg)
    df = rows(cfg, out["publish_id"])
    assert sorted(df.index) == ["CUS-000001", "CUS-000002", "CUS-000003", "CUS-000004", INT5]
    assert all(out["controles"].values())
    k = out["conciliacion"]
    assert k["neto_total"] == k["gold_neto"] + k["neto_anonimo"] and k["ventas_anonimo"] == 1 and k["neto_anonimo"] == 7000
    assert df.loc["CUS-000001", "frecuencia"] == 2                      # 2 notas y 2 postventas no multiplican compras
    assert df.loc["CUS-000001", "venta_bruta_clp"] == 2000 + 5000
    assert df.loc["CUS-000001", "notas_clp"] == 900 and df.loc["CUS-000001", "venta_neta_clp"] == 6100
    assert df.loc["CUS-000001", "margen_clp"] == 6100 - 800 - 2000
    assert k["notas_excluidas_sin_venta_confirmada_al_corte"] == 1     # nota huérfana
    assert q(cfg, "SELECT hs_object_id FROM gold_c360_prospecto WHERE publish_id=:p", p=out["publish_id"]) == [("1002",)]
    assert "1002" not in df.index and df.loc["CUS-000001", "hubspot_vinculado"] == 1


def test_cortes_temporales_y_poblacion_historica(cfg):
    out = pub(cfg, C25)
    df = rows(cfg, out["publish_id"])
    assert INT5 not in df.index and len(df) == 4                          # el alta 2026 no existía al corte 2025
    assert q(cfg, "SELECT customer_id, motivo FROM gold_c360_exclusion WHERE publish_id=:p ORDER BY 1",
             p=out["publish_id"]) == [("CUS-000004", "calidad_identidad_revision"), (INT5, "alta_posterior_al_corte")]
    c1 = df.loc["CUS-000001"]
    assert (c1.frecuencia, c1.notas_clp, c1.ultima_compra) == (1, 800, "2025-03-10")   # venta y nota 2026 excluidas
    assert out["conciliacion"]["notas_excluidas_posterior_al_corte"] == 1
    assert (c1.postventa_ordenes, c1.postventa_abiertas) == (2, 1)
    c1_26 = rows(cfg, pub(cfg)["publish_id"]).loc["CUS-000001"]
    assert (c1_26.postventa_ordenes, c1_26.postventa_abiertas) == (3, 2)   # ST-0100 cierra después del corte


def test_pit_no_usa_informacion_posterior_ni_reconstruye_consentimiento(cfg):
    retro, pit = rows(cfg, pub(cfg)["publish_id"]), rows(cfg, (p := pub(cfg, modalidad="pit"))["publish_id"])
    assert retro.loc["CUS-000001", ["cut", "comuna_poblacion_censo", "enriquecimiento_posterior"]].tolist() == ["13101", 100, 1]
    assert pit[["cut", "consentimiento_publicidad", "contactable", "oportunidad", "hubspot_vinculado"]].isna().all().all()
    assert (pit.fuente_consentimiento == "no_reconstruido_pit").all() and (pit.enriquecimiento_posterior == 0).all()
    assert q(cfg, "SELECT COUNT(*) FROM gold_c360_prospecto WHERE publish_id=:p", p=p["publish_id"]) == [(0,)]
    cov = dict(q(cfg, "SELECT fuente, usada FROM gold_c360_cobertura WHERE publish_id=:p", p=p["publish_id"]))
    assert cov["hubspot"] == 0 and cov["territorio_geo_censo"] == 0 and cov["crm_consentimiento"] == 0
    # Las métricas comerciales no dependen de la modalidad.
    cols = ["frecuencia", "venta_neta_clp", "r_score", "f_score", "m_score", "segmento"]
    assert retro[cols].equals(pit[cols])


def test_consentimiento_restrictivo_y_oportunidades(cfg):
    df = rows(cfg, pub(cfg)["publish_id"])
    assert df.loc["CUS-000001", ["consentimiento_publicidad", "fuente_consentimiento", "contactable"]].tolist() == ["no", "ambas", 0]
    assert pd.isna(df.loc["CUS-000001", "oportunidad"])
    assert df.loc["CUS-000002", ["consentimiento_publicidad", "segmento", "contactable", "oportunidad"]].tolist() == \
        ["si", "inactivo", 1, "reactivacion"]
    assert df.loc["CUS-000003", ["consentimiento_publicidad", "segmento", "contactable"]].tolist() == ["sin_registro", "sin_compras", 0]
    assert df.loc[INT5, ["consentimiento_publicidad", "fuente_consentimiento", "territorio_disponible"]].tolist() == \
        ["sin_registro", "ninguna", 0]


def test_segmentos_exclusivos_rfm_y_calidad(cfg):
    out = pub(cfg)
    df = rows(cfg, out["publish_id"])
    assert df.loc["CUS-000004", ["segmento", "elegible_rfm", "es_comprador"]].tolist() == ["no_elegible_calidad", 0, 1]
    assert df.loc[["CUS-000003", "CUS-000004"], ["r_score", "f_score", "m_score"]].isna().all().all()
    assert df.loc[INT5, "segmento"] == "nuevo" and df.loc[INT5, "nuevo_90d"] == 1
    assert df.loc["CUS-000002", "r_score"] == 1 and df.loc["CUS-000002", "inactivo_180d"] == 1
    assert df.segmento.notna().all() and df.index.is_unique
    th = q(cfg, "SELECT dimension, COUNT(*), SUM(clientes) FROM gold_c360_rfm_umbral WHERE publish_id=:p GROUP BY 1 ORDER BY 1",
           p=out["publish_id"])
    assert th == [("F", 5, 3), ("FM", 5, 3), ("M", 5, 3), ("R", 5, 3)]   # 3 elegibles
    # Empates comparten puntaje: rango promedio 2 de 4 -> pct 0,5 -> ceil(2,5) = 3.
    assert c360._quintile(pd.Series([2, 2, 2, 9])).tolist() == [3, 3, 3, 5]


def test_digital_solo_historico_e_idempotencia(cfg):
    first = pub(cfg)
    df = rows(cfg, first["publish_id"])
    assert (df.loc["CUS-000001", "digital_2025_eventos"], df.loc["CUS-000001", "digital_2025_categoria_interes"]) == (2, "Audio")
    assert df.drop(index="CUS-000001").digital_2025_eventos.isna().all()
    # Más eventos de demostración no cambian Gold: la republicación queda omitida con la misma huella.
    with get_engine(cfg.warehouse_path).begin() as conn:
        insert_eventos(conn, [normalize_evento({"id_evento": "TNR26-DEMO-EVT-y", "timestamp": "2026-11-02T12:00:00Z",
                                                "id_sesion": "TNR26-DEMO-SES-y", "evento": {"tipo": "page_view", "pagina": "/producto/P002"},
                                                "usuario": {"dispositivo": "mobile"}}, origen="stream", tz=cfg.tz, ref="f",
                                               ts_ingesta="2026-11-29T00:00:00.000Z")], "base")
    again = pub(cfg)
    assert again["estado"] == "omitida" and again["publish_id"] == first["publish_id"]
    assert q(cfg, "SELECT COUNT(*) FROM etl_runs WHERE fuente='gold_c360' AND estado='omitido'") == [(1,)]
    assert q(cfg, "SELECT parquet_path IS NOT NULL FROM gold_c360_publicacion") == [(1,)]


def test_sin_pii_y_control_bloqueante(cfg):
    out = pub(cfg)
    cols = {r[1] for r in q(cfg, "PRAGMA table_info(gold_c360_cliente)")}
    assert not cols & {"rut", "rut_normalizado", "email", "telefono", "nombre", "hs_object_id"}
    with get_engine(cfg.warehouse_path).begin() as conn:
        conn.execute(text("UPDATE silver_clientes SET comuna='alguien@correo.cl' WHERE customer_id='CUS-000002'"))
    with pytest.raises(c360.PublicationError, match="sin_pii"):
        c360.publish(cfg, C26, "retrospectiva")
    assert q(cfg, "SELECT COUNT(*) FROM gold_c360_publicacion") == [(1,)]       # la fallida no publica
    assert q(cfg, "SELECT estado FROM etl_runs WHERE fuente='gold_c360' ORDER BY ts_ingesta DESC LIMIT 1") == [("fallido",)]
    assert out["publish_id"]


def test_control_pii_inspecciona_prospectos_y_todo_texto(cfg):
    with get_engine(cfg.warehouse_path).begin() as conn:     # PII en la tabla de prospectos (no en clientes)
        conn.execute(text("UPDATE silver_hs_contacto SET lifecyclestage='+56912345678' WHERE hs_object_id='1002'"))
    with pytest.raises(c360.PublicationError, match="sin_pii"):
        pub(cfg)
    frame = pd.DataFrame({"a": pd.Series(["x", "11111111-1"], dtype="category"), "n": [1, 2]})
    assert any(c360.PII.search(str(v)) for c in frame.columns if not pd.api.types.is_numeric_dtype(frame[c])
               for v in frame[c].dropna().unique())


def test_vistas_de_consumo(cfg):
    pub(cfg); pub(cfg, C25)
    kpi = q(cfg, "SELECT fecha_corte, clientes, venta_neta_identificada_clp + venta_neta_anonima_clp = venta_neta_total_clp "
                 "FROM vw_c360_kpi ORDER BY 1")
    assert kpi == [(C25, 4, 1), (C26, 5, 1)]
    seg = q(cfg, "SELECT SUM(clientes) FROM vw_c360_segmentos WHERE fecha_corte=:c", c=C26)
    assert seg == [(5,)]


def test_fanout_detectado():
    with pytest.raises(c360.PublicationError, match="Cardinalidad"):
        c360._unique(pd.DataFrame({"customer_id": ["A", "A"]}), "customer_id", "prueba")
