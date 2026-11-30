"""Fases 6 + 7 · Modelo dimensional, KPIs certificados, comparación temporal y oportunidades opp.v1."""
from __future__ import annotations

import hashlib
import json

import pandas as pd
import pytest
from sqlalchemy import text

from tests.test_c360 import C26, _sale25, _sale26, cfg  # noqa: F401  (fixture cfg reutilizado)
from tnr.common.db import get_engine
from tnr.gold import cliente360 as c360
from tnr.gold import inteligencia as ci


def q(cfg, sql, **p):
    with get_engine(cfg.warehouse_path).connect() as conn:
        return conn.execute(text(sql), p).fetchall()


def frame(cfg, table, pid):
    with get_engine(cfg.warehouse_path).connect() as conn:
        return pd.read_sql_query(text(f"SELECT * FROM gold_ci_{table} WHERE publish_id=:p"), conn, params={"p": pid})


@pytest.fixture
def env(cfg):
    """Fixture C360 + calendario: 'trabajo' (1 día, ambos años) con alza de Gaming y 'blackfriday' 2025 parcial."""
    with get_engine(cfg.warehouse_path).begin() as conn:
        conn.execute(text("INSERT INTO etl_runs(run_id,fuente,version_esquema,ts_ingesta,estado) VALUES "
                          "('cal','ext_calendario','1','2026-11-29T22:27:17.507Z','exitoso')"))
        conn.execute(text("""INSERT INTO silver_ext_calendario VALUES
            ('cal','trabajo-2025','Día del Trabajo','feriado_comercio','2025-05-01','2025-05-01','2016-05-30','BCN','u','v'),
            ('cal','trabajo-2026','Día del Trabajo','feriado_comercio','2026-05-01','2026-05-01','2016-05-30','BCN','u','v'),
            ('cal','blackfriday-2025','Black Friday','campania','2025-11-28','2025-12-01','2025-10-23','CCS','u','v'),
            ('cal','blackfriday-2026','Black Friday','campania','2026-11-27','2026-11-30','2026-10-21','CCS','u','v')"""))
        for n, fecha, qty in ((10, "2025-05-01", 3), (11, "2025-04-24", 1)):
            _sale25(conn, n, fecha, None, sku="P002", qty=qty)
        for n, fecha, qty in ((100010, "2026-05-01", 3), (100011, "2026-04-24", 1)):
            _sale26(conn, n, fecha, None, sku="P002", qty=qty)
    out = c360.publish(cfg, C26, "retrospectiva")
    assert out["estado"] == "publicada"
    return cfg, out["publish_id"]


def test_grano_integridad_conciliacion_y_anonimo(env):
    cfg, c360_pid = env
    out = ci.publish(cfg, C26)
    pid = out["publish_id"]
    assert all(out["controles"].values())
    fact, dim_cli = frame(cfg, "fact_ventas", pid), frame(cfg, "dim_cliente", pid)
    concil = dict(q(cfg, "SELECT concepto, valor FROM gold_c360_conciliacion WHERE publish_id=:p", p=c360_pid))
    assert len(fact) == fact.id_venta.nunique() == concil["ventas_confirmadas"]
    assert int(fact.venta_neta_clp.sum()) == concil["neto_total"] and int(fact.notas_clp.sum()) == concil["notas_validas_clp"]
    assert int(fact.costo_clp.sum()) == concil["costo_total"] and int(fact.venta_bruta_clp.sum()) == concil["bruto_total"]
    anon = fact[fact.cliente_key == ci.ANONIMO]
    assert len(anon) == concil["ventas_anonimo"] and int(anon.venta_neta_clp.sum()) == concil["neto_anonimo"]
    assert dim_cli[dim_cli.cliente_key == ci.ANONIMO][["es_anonimo", "segmento"]].values.tolist() == [[1, "anonimo"]]
    assert set(dim_cli.cliente_key) - {ci.ANONIMO} == {r[0] for r in q(cfg, "SELECT customer_id FROM gold_c360_cliente "
                                                                        "WHERE publish_id=:p", p=c360_pid)}
    assert (dim_cli.atributos_al_corte == C26).all()
    for col, dim, key in (("fecha_key", "dim_fecha", "fecha_key"), ("producto_key", "dim_producto", "producto_key"),
                          ("tienda_key", "dim_tienda", "tienda_key"), ("canal_modalidad_key", "dim_canal_modalidad", "canal_modalidad_key"),
                          ("cliente_key", "dim_cliente", "cliente_key")):
        d = frame(cfg, dim, pid)
        assert d[key].is_unique and set(fact[col]) <= set(d[key])          # relación *:1 sin huérfanos
    assert all(r["cardinalidad"] == "*:1" and r["filtro"] == "unico" for r in ci.RELACIONES)


def test_notas_preagregadas_sin_fanout(env):
    cfg, _ = env
    pid = ci.publish(cfg, C26)["publish_id"]
    fact = frame(cfg, "fact_ventas", pid).set_index("id_venta")
    assert fact.loc["V000001", ["venta_bruta_clp", "notas_clp", "venta_neta_clp"]].tolist() == [2000, 900, 1100]
    assert (fact.margen_clp == fact.venta_neta_clp - fact.costo_clp).all()


def test_dim_fecha_cobertura_comparable_y_dias_semana(env):
    cfg, _ = env
    pid = ci.publish(cfg, C26)["publish_id"]
    df = frame(cfg, "dim_fecha", pid).set_index("fecha")
    assert len(df) == 730 and df.loc["2025-01-29", "cobertura_datos"] == "sin_cobertura"
    assert df.loc["2026-11-29", "cobertura_datos"] == "futura" and df.loc["2026-01-29", "comparable_yoy"] == 0
    comp = df[df.comparable_yoy == 1]
    assert len(comp) == 616 and comp.mes_dia.nunique() == 308
    assert comp.groupby(["anio", "dia_semana"]).size().eq(44).all()
    fact = frame(cfg, "fact_ventas", pid)
    keys = set(df[df.cobertura_datos != "cubierta"].fecha_key)
    assert not fact.fecha_key.isin(keys).any()                         # no hay ventas imputadas fuera de cobertura
    rows = frame(cfg, "comparacion", pid).set_index(["tipo", "clave"])
    total = rows.loc[("total_comparable", "comparable")]
    f = fact[fact.comparable_yoy == 1]
    n25, n26 = (int(f[f.fecha_key // 10000 == y].venta_neta_clp.sum()) for y in (2025, 2026))
    assert (total.neto_2025, total.neto_2026) == (n25, n26) and total.var_neto == pytest.approx(n26 / n25 - 1)
    assert rows.loc[("acumulado", "no_comparable"), "dias_2025"] == 336


def test_kpis_certificados_no_aditivos(env):
    cfg, _ = env
    pid = ci.publish(cfg, C26)["publish_id"]
    k = frame(cfg, "kpi", pid).set_index(["kpi", "periodo"])
    assert k.loc[("ventas_netas", "total_hasta_corte"), "aditiva"] == 1
    for name in ("margen_pct", "ticket_promedio", "clientes_activos", "variacion_interanual_comparable", "tasa_recurrencia"):
        assert (k.xs(name, level="kpi").aditiva == 0).all()
    tot = k.loc[("ventas_netas", "total_hasta_corte"), "valor"]
    assert tot == k.loc[("ventas_netas", "2025"), "valor"] + k.loc[("ventas_netas", "2026"), "valor"]
    m = k.loc[("margen_comercial", "total_hasta_corte"), "valor"]
    assert k.loc[("margen_pct", "total_hasta_corte"), "valor"] == pytest.approx(m / tot)
    assert ci._div(5, 0) is None and ci._div(5, None) is None
    assert k.loc[("clientes_contactables", "vigente"), "valor"] >= k.loc[("oportunidades_contactables", "vigente"), "valor"]


def test_oportunidades_consentimiento_estados_y_trazabilidad(env):
    cfg, c360_pid = env
    pid = ci.publish(cfg, C26)["publish_id"]
    o = frame(cfg, "oportunidad", pid)
    cli = dict(q(cfg, "SELECT customer_id, contactable FROM gold_c360_cliente WHERE publish_id=:p", p=c360_pid))
    contact = o[(o.estado == "contactable") & (o.entidad_tipo == "cliente")]
    assert all(cli[c] == 1 for c in contact.entidad_id)
    c_rule = o[o.regla == "C"].iloc[0]
    assert c_rule.estado == "no_elegible" and json.loads(c_rule.evidencia)["con_consentimiento_si"] == 0
    assert set(o[(o.regla == "B") & (o.estado != "contactable")].estado) <= {"analisis_interno"}
    assert set(o[(o.regla == "A") & (o.estado != "contactable")].estado) <= {"no_elegible"}
    assert (o.c360_publish_id == c360_pid).all() and (o.version_regla == "opp.v1").all() and o.oportunidad_id.is_unique
    assert o[["regla", "evidencia", "accion_sugerida", "prioridad_motivo", "restricciones", "fecha_generacion"]].notna().all().all()


def test_regla_d_umbral_y_evidencia_insuficiente(env):
    cfg, _ = env
    pid = ci.publish(cfg, C26)["publish_id"]
    d = frame(cfg, "oportunidad", pid).query("regla == 'D'").set_index("entidad_id")
    assert d.loc["trabajo|Gaming", "estado"] == "analisis_interno"           # alza > 10% en ambos años
    ev = json.loads(d.loc["trabajo|Gaming", "evidencia"])
    assert ev["2025"]["indice"] > 0.10 and ev["2026"]["indice"] > 0.10
    assert d.loc["trabajo|Audio", "estado"] == "evidencia_insuficiente"      # sin señal: umbral no cumplido
    assert d.loc["blackfriday|Gaming", "estado"] == "evidencia_insuficiente"  # cobertura parcial
    assert d.loc["blackfriday|Gaming", "prioridad_motivo"] == "cobertura parcial o un solo año"
    assert "sin acciones de inventario" in d.loc["trabajo|Gaming", "restricciones"]


def test_idempotencia_export_coherente_y_sin_pii(env):
    cfg, _ = env
    first = ci.publish(cfg, C26)
    again = ci.publish(cfg, C26)
    assert again["estado"] == "omitida" and again["publish_id"] == first["publish_id"]
    from pathlib import Path
    target = Path(first["export_dir"])
    current = target.parent / "vigente"
    manifest = json.loads((target / "manifiesto.json").read_text(encoding="utf-8"))
    assert manifest["publish_id"] == first["publish_id"]
    for name, meta in manifest["archivos"].items():
        assert hashlib.sha256((target / name).read_bytes()).hexdigest() == meta["sha256"]
        assert (current / name).read_bytes() == (target / name).read_bytes()
        if "filas" in meta:
            assert len(pd.read_parquet(target / name)) == meta["filas"]
    assert sorted(p.name for p in target.iterdir()) == sorted([f"{t}.parquet" for t in ci.TABLES] +
                                                              ["diccionario.json", "manifiesto.json", "relaciones.json"])
    text_blob = b"".join(p.read_bytes() for p in target.iterdir())
    assert not ci.PII.search(text_blob.decode("latin-1"))
    with get_engine(cfg.warehouse_path).begin() as conn:
        conn.execute(text("UPDATE silver_productos SET nombre_producto='ventas@tienda.cl' WHERE id_producto='P001'"))
    with pytest.raises(c360.PublicationError, match="sin_pii"):
        ci.publish(cfg, C26)


def test_capas_anteriores_y_c360_intactos(env):
    cfg, c360_pid = env
    tables = ("silver_int_estado", "silver_ventas", "silver_clientes", "silver_eventos_web", "gold_c360_cliente",
              "silver_hs_contacto", "ctl_ventanas_web", "gold_mart_checkout_minuto")
    before = {t: q(cfg, f"SELECT COUNT(*) FROM {t}") for t in tables}
    ci.publish(cfg, C26)
    assert {t: q(cfg, f"SELECT COUNT(*) FROM {t}") for t in tables} == before
    assert c360.publish(cfg, C26, "retrospectiva")["estado"] == "omitida"   # regla compartida sin cambio de resultado


def test_sin_publicacion_c360_falla(cfg):
    with pytest.raises(c360.PublicationError, match="C360"):
        ci.publish(cfg, C26)
