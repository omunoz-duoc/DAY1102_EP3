"""Fases 6 + 7 · Modelo dimensional comercial, KPIs certificados, comparación temporal y oportunidades (opp.v1).

Reutiliza la regla de notas de Cliente 360 (cliente360.ventas_netas) y la publicación C360 retrospectiva del corte.
Grano del hecho: una venta confirmada (= un pedido de una línea, contrato verificado) por publicación.
Los atributos de dim_cliente corresponden al corte de la publicación C360: NO describen el segmento histórico
de cada venta.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
from datetime import date, timedelta
from pathlib import Path
from time import perf_counter

import pandas as pd
from sqlalchemy import text

from tnr.common.batch import new_run_id
from tnr.common.db import get_engine, run_script
from tnr.common.tipos import utc_now_iso
from tnr.gold.cliente360 import PII, PublicationError, _unique, ventas_netas

VERSION_MODELO = "ci.v1"
VERSION_REGLAS = "opp.v1"
UNKNOWN, ANONIMO = "-1", "ANONIMO"
P_VALIOSO, P_ALTO, D_UMBRAL, D_REF_SEMANAS = 0.60, 0.80, 0.10, 4
DIAS = ("lunes", "martes", "miercoles", "jueves", "viernes", "sabado", "domingo")
TABLES = ("fact_ventas", "dim_fecha", "dim_producto", "dim_tienda", "dim_canal_modalidad", "dim_cliente", "kpi",
          "comparacion", "oportunidad")
RELACIONES = [
    {"desde": "fact_ventas.fecha_key", "hacia": "dim_fecha.fecha_key", "cardinalidad": "*:1", "filtro": "unico"},
    {"desde": "fact_ventas.producto_key", "hacia": "dim_producto.producto_key", "cardinalidad": "*:1", "filtro": "unico"},
    {"desde": "fact_ventas.tienda_key", "hacia": "dim_tienda.tienda_key", "cardinalidad": "*:1", "filtro": "unico"},
    {"desde": "fact_ventas.canal_modalidad_key", "hacia": "dim_canal_modalidad.canal_modalidad_key", "cardinalidad": "*:1",
     "filtro": "unico"},
    {"desde": "fact_ventas.cliente_key", "hacia": "dim_cliente.cliente_key", "cardinalidad": "*:1", "filtro": "unico"},
]
KPI_FICHAS = {
    "ventas_brutas": ("CLP", 1, "SUM(cantidad*precio_unitario)", "venta confirmada", "fecha <= corte", "periodo", None,
                      "pendientes y canceladas"),
    "notas_credito": ("CLP", 1, "SUM(notas válidas preagregadas por venta)", "venta confirmada", "nota válida al corte",
                      "periodo", None, "huérfanas, anteriores a la venta, posteriores al corte, excedentes"),
    "ventas_netas": ("CLP", 1, "ventas_brutas - notas_credito", "venta confirmada", "fecha <= corte", "periodo", None, None),
    "costo_comercial": ("CLP", 1, "SUM(cantidad*costo_unitario)", "venta confirmada", "fecha <= corte", "periodo", None,
                        "sin ajuste de costo por devoluciones"),
    "margen_comercial": ("CLP", 1, "ventas_netas - costo_comercial", "venta confirmada", "fecha <= corte", "periodo", None,
                         "no es utilidad: excluye gastos operativos, logística e impuestos"),
    "margen_pct": ("ratio", 0, "margen_comercial / ventas_netas", "agregado", "fecha <= corte", "periodo", "ventas_netas",
                   "NULL si ventas_netas = 0; no se suma entre grupos"),
    "ticket_promedio": ("CLP/venta", 0, "ventas_netas / COUNT(DISTINCT id_venta)", "agregado", "incluye anónimos",
                        "periodo", "ventas confirmadas (= pedidos)", "NULL si 0 ventas; no se suma entre grupos"),
    "clientes_activos": ("clientes", 0, "COUNT(DISTINCT cliente_key) con >= 1 venta", "cliente", "excluye ANONIMO",
                         "(corte-364d, corte]", None, "conteo distinto: no aditivo entre grupos"),
    "clientes_recurrentes": ("clientes", 0, "COUNT(dim_cliente) con recurrente = 1", "cliente", "identidades al corte",
                             "historial hasta el corte", "compradores (para la tasa)", "parámetro del simulador"),
    "tasa_recurrencia": ("ratio", 0, "recurrentes / compradores", "cliente", "identidades al corte", "historial",
                         "compradores", "NULL si 0 compradores"),
    "variacion_interanual_comparable": ("ratio", 0, "neto_comparable_2026 / neto_comparable_2025 - 1", "agregado",
                                        "comparable_yoy = 1", "308 pares mes-día (1-28, ene-nov)", "neto comparable 2025",
                                        "resultado del escenario sintético; separado de acumulados"),
    "cobertura_identidad_ventas": ("ratio", 0, "ventas con cliente / ventas", "venta", "fecha <= corte", "periodo",
                                   "ventas confirmadas", "NULL si 0 ventas"),
    "cobertura_identidad_neto": ("ratio", 0, "neto con cliente / neto total", "venta", "fecha <= corte", "periodo",
                                 "ventas_netas", "NULL si neto 0"),
    "clientes_contactables": ("clientes", 0, "COUNT(dim_cliente) con contactable = 1", "cliente",
                              "consentimiento efectivo 'si' e identidad resuelta", "vigente al publicar C360", None,
                              "no equivale a oportunidades elegibles"),
    "oportunidades_contactables": ("clientes", 0, "COUNT(DISTINCT entidad) reglas A/B con estado contactable", "cliente",
                                   "opp.v1", "vigente", None, "subconjunto de clientes_contactables"),
}


def init(cfg):
    engine = get_engine(cfg.warehouse_path)
    with engine.connect() as conn:
        if conn.execute(text("SELECT MAX(version) FROM int_migrations")).scalar_one() < 7:
            raise ValueError("Intelligence 7 debe estar inicializado")
    run_script(engine, "BEGIN;\n" + (cfg.sql_dir / "intelligence/008.sql").read_text(encoding="utf-8") + "\nCOMMIT;")


def _h(*parts) -> str:
    return hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest()[:16]


def _div(a, b):
    return None if not b else a / b


# ------------------------------------------------------------------ dimensiones

def _dim_fecha(corte: str, events: pd.DataFrame) -> pd.DataFrame:
    cut = date.fromisoformat(corte)
    rows = []
    for i in range((date(2026, 12, 31) - date(2025, 1, 1)).days + 1):
        d = date(2025, 1, 1) + timedelta(i)
        if d > cut:
            cov = "futura"
        elif d.year == 2025 and d.day > 28:
            cov = "sin_cobertura"     # el histórico 2025 solo contiene días 1-28
        else:
            cov = "cubierta"
        rows.append({"fecha_key": int(d.strftime("%Y%m%d")), "fecha": d.isoformat(), "anio": d.year, "mes": d.month,
                     "dia": d.day, "dia_semana": d.isoweekday(), "nombre_dia": DIAS[d.weekday()],
                     "semana_iso": d.isocalendar()[1], "mes_dia": d.strftime("%m-%d"), "cobertura_datos": cov})
    df = pd.DataFrame(rows)
    covered = {(r.mes, r.dia, r.anio) for r in df[df.cobertura_datos == "cubierta"].itertuples()}
    df["comparable_yoy"] = df.apply(lambda r: int(r.mes <= 11 and r.dia <= 28 and (r.mes, r.dia, 2025) in covered
                                                  and (r.mes, r.dia, 2026) in covered), axis=1)
    df["evento_id"] = df["evento_familia"] = df["evento_tipo"] = df["evento_nombre"] = None
    for e in events.itertuples():
        mask = (df.fecha >= e.inicio) & (df.fecha <= e.fin)
        if df.loc[mask, "evento_id"].notna().any():
            raise PublicationError(f"Eventos solapados en dim_fecha: {e.evento_id}")
        df.loc[mask, ["evento_id", "evento_familia", "evento_tipo", "evento_nombre"]] = \
            [e.evento_id, e.evento_id.rsplit("-", 1)[0], e.tipo, e.nombre]
    return df


def build(conn, corte: str) -> dict:
    rd = lambda sql, **p: pd.read_sql_query(text(sql), conn, params=p)
    c360_pid = conn.execute(text("""SELECT publish_id FROM gold_c360_publicacion WHERE fecha_corte=:c AND modalidad='retrospectiva'
                                    ORDER BY ts_publicacion DESC LIMIT 1"""), {"c": corte}).scalar()
    if c360_pid is None:
        raise PublicationError(f"No existe publicación C360 retrospectiva para {corte}")
    sales, notes = ventas_netas(conn, corte)
    c360 = _unique(rd("SELECT * FROM gold_c360_cliente WHERE publish_id=:p", p=c360_pid), "customer_id", "c360")
    concil = dict(rd("SELECT concepto, valor FROM gold_c360_conciliacion WHERE publish_id=:p", p=c360_pid).values)
    geo_run = conn.execute(text("SELECT run_id FROM etl_runs WHERE fuente='ext_geo' AND estado IN ('exitoso','reemplazado') "
                                "ORDER BY ts_ingesta DESC LIMIT 1")).scalar()
    events = rd("""SELECT evento_id, nombre, tipo, inicio, fin FROM (
                     SELECT e.*, ROW_NUMBER() OVER (PARTITION BY evento_id ORDER BY r.ts_ingesta DESC, e.run_id DESC) rn
                     FROM silver_ext_calendario e JOIN etl_runs r USING(run_id) WHERE r.estado IN ('exitoso','reemplazado'))
                   WHERE rn = 1 ORDER BY inicio""")

    dim_fecha = _dim_fecha(corte, events)
    prod = rd("SELECT id_producto AS producto_key, nombre_producto, categoria, subcategoria FROM silver_productos")
    prod_int = rd("""SELECT clave AS producto_key, NULL AS nombre_producto, json_extract(payload,'$.categoria') AS categoria,
                            NULL AS subcategoria FROM silver_int_estado WHERE entidad='productos'""")
    dim_producto = pd.concat([prod, prod_int[~prod_int.producto_key.isin(prod.producto_key)],
                              pd.DataFrame([{"producto_key": UNKNOWN, "nombre_producto": "Sin producto",
                                             "categoria": "Desconocida", "subcategoria": "Desconocida"}])], ignore_index=True)
    loc = rd("""SELECT clave AS tienda_key, json_extract(payload,'$.etiqueta') AS etiqueta, json_extract(payload,'$.tipo') AS tipo
                FROM silver_int_estado WHERE entidad='ubicaciones'""")
    alias = rd("""SELECT a.llave AS tienda_key, g.comuna AS comuna_candidata, a.cut AS cut_candidato, g.region AS region_candidata,
                         a.estado AS estado_ubicacion
                  FROM silver_ext_alias_geo a LEFT JOIN silver_ext_geo g ON g.run_id=a.run_id AND g.cut=a.cut
                  WHERE a.run_id=:r AND a.rol='comercial'""", r=geo_run)
    dim_tienda = loc.merge(alias, on="tienda_key", how="left")
    dim_tienda["estado_ubicacion"] = dim_tienda.estado_ubicacion.fillna(dim_tienda.tipo.map({"logistica": "logistica"})).fillna("pendiente")
    dim_tienda = pd.concat([dim_tienda, pd.DataFrame([{"tienda_key": UNKNOWN, "etiqueta": "Sin tienda", "tipo": "desconocida",
                                                       "estado_ubicacion": "desconocida"}])], ignore_index=True)
    cm = sales[["canal", "modalidad_entrega"]].dropna().drop_duplicates().rename(columns={"modalidad_entrega": "modalidad"})
    cm["canal_modalidad_key"] = cm.canal + "|" + cm.modalidad
    dim_cm = pd.concat([cm.sort_values("canal_modalidad_key"),
                        pd.DataFrame([{"canal_modalidad_key": UNKNOWN, "canal": "Desconocido", "modalidad": "Desconocida"}])],
                       ignore_index=True)[["canal_modalidad_key", "canal", "modalidad"]]
    cli = c360.assign(cliente_key=c360.customer_id, es_anonimo=0, atributos_al_corte=corte,
                      activo_12m=(c360.compras_12m > 0).astype(int))
    cli_cols = ["cliente_key", "es_anonimo", "atributos_al_corte", "origen_identidad", "calidad_identidad", "elegible_rfm",
                "es_comprador", "recurrente", "activo_12m", "segmento", "r_score", "f_score", "m_score", "fm_score",
                "consentimiento_publicidad", "contactable", "cohorte_primera_compra", "comuna", "region", "digital_2025_eventos"]
    dim_cliente = pd.concat([cli[cli_cols], pd.DataFrame([{"cliente_key": ANONIMO, "es_anonimo": 1, "atributos_al_corte": corte,
                                                           "segmento": "anonimo"}])], ignore_index=True)[cli_cols]

    # ---- hecho (una fila por venta confirmada; notas ya preagregadas por venta)
    fact = pd.DataFrame({
        "id_venta": sales.id_venta, "fecha_key": sales.fecha.str.replace("-", "").astype(int),
        "producto_key": sales.id_producto.where(sales.id_producto.isin(dim_producto.producto_key), UNKNOWN),
        "tienda_key": sales.id_tienda.where(sales.id_tienda.isin(dim_tienda.tienda_key), UNKNOWN),
        "canal_modalidad_key": (sales.canal + "|" + sales.modalidad_entrega).where(
            (sales.canal + "|" + sales.modalidad_entrega).isin(dim_cm.canal_modalidad_key), UNKNOWN),
        "cliente_key": sales.customer_id.fillna(ANONIMO), "cantidad": sales.cantidad, "venta_bruta_clp": sales.bruto,
        "notas_clp": sales.notas, "venta_neta_clp": sales.neto, "costo_clp": sales.costo,
        "margen_clp": sales.neto - sales.costo, "origen_datos": sales.origen_datos})
    fact = fact.merge(dim_fecha[["fecha_key", "comparable_yoy", "cobertura_datos"]], on="fecha_key", how="left")
    fact = fact.sort_values("id_venta").reset_index(drop=True)

    # ---- KPIs certificados
    kpis = []

    def kpi(name, periodo, valor):
        unidad, aditiva, formula, grano, filtros, ventana, denom, excl = KPI_FICHAS[name]
        kpis.append({"kpi": name, "periodo": periodo, "valor": None if valor is None else float(valor), "unidad": unidad,
                     "aditiva": aditiva, "formula": formula, "grano": grano, "filtros": filtros, "ventana": ventana,
                     "denominador": denom, "exclusiones": excl})
    year = fact.fecha_key // 10000
    for periodo, f in (("total_hasta_corte", fact), ("2025", fact[year == 2025]), ("2026", fact[year == 2026])):
        bruto, notas, neto, costo = (int(f[c].sum()) for c in ("venta_bruta_clp", "notas_clp", "venta_neta_clp", "costo_clp"))
        kpi("ventas_brutas", periodo, bruto); kpi("notas_credito", periodo, notas); kpi("ventas_netas", periodo, neto)
        kpi("costo_comercial", periodo, costo); kpi("margen_comercial", periodo, neto - costo)
        kpi("margen_pct", periodo, _div(neto - costo, neto)); kpi("ticket_promedio", periodo, _div(neto, f.id_venta.nunique()))
        ident = f.cliente_key != ANONIMO
        kpi("cobertura_identidad_ventas", periodo, _div(int(ident.sum()), len(f)))
        kpi("cobertura_identidad_neto", periodo, _div(int(f[ident].venta_neta_clp.sum()), neto))
    w_start = int((date.fromisoformat(corte) - timedelta(days=364)).strftime("%Y%m%d"))
    kpi("clientes_activos", "ultimos_12m", fact[(fact.fecha_key >= w_start) & (fact.cliente_key != ANONIMO)].cliente_key.nunique())
    buyers = int(c360.es_comprador.sum())
    kpi("clientes_recurrentes", "al_corte", int(c360.recurrente.sum()))
    kpi("tasa_recurrencia", "al_corte", _div(int(c360.recurrente.sum()), buyers))
    kpi("clientes_contactables", "vigente", int(c360.contactable.fillna(0).sum()))

    # ---- comparación temporal (308 pares) y acumulados separados
    comp_rows = []
    fact_c = fact[fact.comparable_yoy == 1]
    fd = dim_fecha.set_index("fecha_key")

    def comp(tipo, clave, f, d25, d26):
        a, b = f[f.fecha_key // 10000 == 2025], f[f.fecha_key // 10000 == 2026]
        n25, n26 = int(a.venta_neta_clp.sum()), int(b.venta_neta_clp.sum())
        comp_rows.append({"tipo": tipo, "clave": clave, "dias_2025": int(d25), "dias_2026": int(d26), "ventas_2025": len(a),
                          "ventas_2026": len(b), "bruto_2025": int(a.venta_bruta_clp.sum()), "bruto_2026": int(b.venta_bruta_clp.sum()),
                          "neto_2025": n25, "neto_2026": n26,
                          "clientes_2025": int(a[a.cliente_key != ANONIMO].cliente_key.nunique()),
                          "clientes_2026": int(b[b.cliente_key != ANONIMO].cliente_key.nunique()),
                          "var_neto": _div(n26, n25) - 1 if n25 else None})
    cdays = dim_fecha[dim_fecha.comparable_yoy == 1]
    for mes in range(1, 13):
        days = cdays[cdays.mes == mes]
        if len(days):
            comp("mes", f"{mes:02d}", fact_c[fact_c.fecha_key.map(fd.mes) == mes],
                 (days.anio == 2025).sum(), (days.anio == 2026).sum())
    comp("total_comparable", "comparable", fact_c, (cdays.anio == 2025).sum(), (cdays.anio == 2026).sum())
    for dow in range(1, 8):
        days = cdays[cdays.dia_semana == dow]
        comp("dia_semana", f"{dow}-{DIAS[dow - 1]}", fact_c[fact_c.fecha_key.map(fd.dia_semana) == dow],
             (days.anio == 2025).sum(), (days.anio == 2026).sum())
    cov = dim_fecha[dim_fecha.cobertura_datos == "cubierta"]
    comp("acumulado", "no_comparable", fact, (cov.anio == 2025).sum(), (cov.anio == 2026).sum())
    comparacion = pd.DataFrame(comp_rows)
    total_c = comparacion[comparacion.tipo == "total_comparable"].iloc[0]
    kpi("variacion_interanual_comparable", "comparable_2026_vs_2025", total_c.var_neto)

    # ---- oportunidades opp.v1
    opps, ts = [], None
    elig = c360[c360.elegible_rfm == 1]
    p60, p80 = elig.venta_neta_clp.quantile(P_VALIOSO), elig.venta_neta_clp.quantile(P_ALTO)
    pct_rank = elig.set_index("customer_id").venta_neta_clp.rank(pct=True)

    def opp(regla, tipo, entidad_tipo, entidad_id, evidencia, accion, prioridad, motivo, estado, restricciones, consent=None):
        opps.append({"oportunidad_id": _h(VERSION_REGLAS, regla, entidad_tipo, entidad_id, corte), "regla": regla,
                     "version_regla": VERSION_REGLAS, "tipo": tipo, "c360_publish_id": c360_pid, "entidad_tipo": entidad_tipo,
                     "entidad_id": entidad_id, "evidencia": json.dumps(evidencia, ensure_ascii=False, sort_keys=True, default=float),
                     "accion_sugerida": accion, "prioridad": prioridad, "prioridad_motivo": motivo, "estado": estado,
                     "restricciones": restricciones, "consentimiento": consent})
    no_consent = "Contacto publicitario solo con consentimiento efectivo 'si' e identidad resuelta"
    for r in elig.itertuples():
        ev = {"segmento": r.segmento, "r_score": r.r_score, "fm_score": r.fm_score, "m_score": r.m_score,
              "recencia_dias": r.recencia_dias, "venta_neta_historica_clp": int(r.venta_neta_clp),
              "percentil_neto": round(float(pct_rank[r.customer_id]), 4), "umbral_p60_clp": float(p60)}
        contact = r.contactable == 1
        if r.segmento == "en_riesgo" or (r.segmento == "inactivo" and r.venta_neta_clp >= p60):
            alta = r.venta_neta_clp >= p80 or (r.r_score == 1 and (r.fm_score or 0) >= 3)
            opp("A", "reactivacion", "cliente", r.customer_id, ev, "Contacto de reactivación (canal con consentimiento)",
                "alta" if alta else "media",
                "neto histórico >= p80 o R=1 con FM>=3" if alta else "valioso (>= p60) con recencia deteriorada",
                "contactable" if contact else "no_elegible", no_consent, r.consentimiento_publicidad)
        if r.segmento == "alto_valor":
            opp("B", "retencion_alto_valor", "cliente", r.customer_id, ev,
                "Programa de cuidado y fidelización" if contact else "Análisis interno de servicio (sin contacto publicitario)",
                "alta" if r.m_score == 5 else "media", f"m_score = {r.m_score}",
                "contactable" if contact else "analisis_interno",
                no_consent + "; sin consentimiento solo acciones internas sin contacto", r.consentimiento_publicidad)
    sin = c360[(c360.segmento == "sin_compras")]
    n_ok = int((sin.contactable == 1).sum())
    opp("C", "activacion", "segmento", "sin_compras",
        {"clientes_sin_compras": len(sin), "con_consentimiento_si": n_ok,
         "consentimiento": sin.consentimiento_publicidad.value_counts().to_dict()},
        "Bienvenida / primera compra a clientes con consentimiento", "media" if n_ok else "baja",
        f"{n_ok}/{len(sin)} con consentimiento afirmativo", "contactable" if n_ok else "no_elegible",
        no_consent + "; no se alteran datos para generar elegibles")

    # D: familia de evento x categoría, ventanas cubiertas y referencia (mismos días de semana, 4 semanas previas)
    cat = fact.merge(dim_producto[["producto_key", "categoria"]], on="producto_key", how="left")
    covered = set(dim_fecha[dim_fecha.cobertura_datos == "cubierta"].fecha_key)
    event_days = set(dim_fecha[dim_fecha.evento_id.notna()].fecha_key)
    for fam, grp in events.assign(fam=events.evento_id.str.rsplit("-", n=1).str[0]).groupby("fam"):
        per_year = {}
        for e in grp.itertuples():
            days = [date.fromisoformat(e.inicio) + timedelta(i) for i in range((date.fromisoformat(e.fin) - date.fromisoformat(e.inicio)).days + 1)]
            keys = [int(d.strftime("%Y%m%d")) for d in days]
            win = [k for k in keys if k in covered]
            ref = sorted({int((d - timedelta(weeks=w)).strftime("%Y%m%d")) for d in days for w in range(1, D_REF_SEMANAS + 1)}
                         & covered - event_days)
            per_year[e.evento_id[-4:]] = {"evento": e.evento_id, "dias": len(keys), "dias_cubiertos": len(win),
                                          "dias_referencia": len(ref), "win": win, "ref": ref}
        for categoria in sorted(dim_producto[dim_producto.producto_key != UNKNOWN].categoria.dropna().unique()):
            c = cat[cat.categoria == categoria]
            evid, idx = {"familia": fam, "categoria": categoria, "umbral": D_UMBRAL}, {}
            for y, info in sorted(per_year.items()):
                w = c[c.fecha_key.isin(info["win"])].venta_neta_clp.sum() / len(info["win"]) if info["win"] else None
                rf = c[c.fecha_key.isin(info["ref"])].venta_neta_clp.sum() / len(info["ref"]) if info["ref"] else None
                idx[y] = (w / rf - 1) if (w is not None and rf) else None
                evid[y] = {k: info[k] for k in ("evento", "dias", "dias_cubiertos", "dias_referencia")} | \
                          {"indice": None if idx[y] is None else round(float(idx[y]), 4)}
            complete = len(per_year) >= 2 and all(i["dias_cubiertos"] == i["dias"] and i["dias_referencia"] >= 2 * i["dias"]
                                                  for i in per_year.values())
            passes = complete and all(v is not None and v > D_UMBRAL for v in idx.values())
            motivo = ("índice > 10% en ambos años con cobertura completa" if passes else
                      "cobertura parcial o un solo año" if not complete else "umbral no cumplido en ambos años")
            opp("D", "planificacion_evento", "categoria_evento", f"{fam}|{categoria}", evid,
                "Priorizar la categoría en la planificación comercial del próximo evento de la familia" if passes
                else "Sin recomendación: mantener observación", "media" if passes else "baja", motivo,
                "analisis_interno" if passes else "evidencia_insuficiente",
                "Descriptivo; sin causalidad, sin pronóstico de demanda ni ingresos; sin acciones de inventario "
                "(cobertura de stock insuficiente); escenario 2026 sintético sin eventos modelados")
    oportunidad = pd.DataFrame(opps)
    kpi("oportunidades_contactables", "vigente",
        oportunidad[(oportunidad.estado == "contactable") & oportunidad.regla.isin(["A", "B"])].entidad_id.nunique())
    kpi_df = pd.DataFrame(kpis)

    # ---- controles bloqueantes
    keys_ok = {d: set(fact[k]) <= set(dim[k]) for d, k, dim in (
        ("fecha", "fecha_key", dim_fecha), ("producto", "producto_key", dim_producto), ("tienda", "tienda_key", dim_tienda),
        ("canal_modalidad", "canal_modalidad_key", dim_cm), ("cliente", "cliente_key", dim_cliente))}
    tot = {k: int(fact[c].sum()) for k, c in (("bruto", "venta_bruta_clp"), ("notas", "notas_clp"), ("neto", "venta_neta_clp"),
                                               ("costo", "costo_clp"))}
    anon = fact[fact.cliente_key == ANONIMO]
    contact_ids = set(c360[c360.contactable == 1].customer_id)
    frames = {"fact_ventas": fact.drop(columns=["cobertura_datos"]), "dim_fecha": dim_fecha, "dim_producto": dim_producto,
              "dim_tienda": dim_tienda, "dim_canal_modalidad": dim_cm, "dim_cliente": dim_cliente, "kpi": kpi_df,
              "comparacion": comparacion, "oportunidad": oportunidad}
    checks = {
        "grano_unico": bool(fact.id_venta.is_unique),
        "ventas_confirmadas_conservadas": len(fact) == concil.get("ventas_confirmadas"),
        "integridad_referencial": all(keys_ok.values()),
        "dimensiones_unicas": all(df[k].is_unique for df, k in ((dim_fecha, "fecha_key"), (dim_producto, "producto_key"),
                                  (dim_tienda, "tienda_key"), (dim_cm, "canal_modalidad_key"), (dim_cliente, "cliente_key"))),
        "conciliacion_exacta_c360": all(tot[k] == concil.get(c) for k, c in (("bruto", "bruto_total"), ("notas", "notas_validas_clp"),
                                                                            ("neto", "neto_total"), ("costo", "costo_total"))),
        "anonimos_conservados": len(anon) == concil.get("ventas_anonimo") and int(anon.venta_neta_clp.sum()) == concil.get("neto_anonimo"),
        "margen_consistente": int(fact.margen_clp.sum()) == tot["neto"] - tot["costo"],
        "dim_cliente_poblacion_c360": set(dim_cliente.cliente_key) - {ANONIMO} == set(c360.customer_id),
        "sin_ventas_en_fechas_sin_cobertura": bool((fact.cobertura_datos == "cubierta").all()),
        "comparable_308_pares": int(cdays.mes_dia.nunique()) == len(cdays) // 2 == 308,
        "yoy_recalculado": abs(_div(int(fact_c[fact_c.fecha_key // 10000 == 2026].venta_neta_clp.sum()),
                                    int(fact_c[fact_c.fecha_key // 10000 == 2025].venta_neta_clp.sum())) - 1 - total_c.var_neto) < 1e-12,
        "oportunidades_contacto_con_consentimiento": bool(set(oportunidad[(oportunidad.estado == "contactable") &
                                                              (oportunidad.entidad_tipo == "cliente")].entidad_id) <= contact_ids),
        "oportunidad_id_unico": bool(oportunidad.oportunidad_id.is_unique),
        "sin_pii": not any(PII.search(str(v)) for df in frames.values() for c in df.columns
                           if not pd.api.types.is_numeric_dtype(df[c]) for v in df[c].dropna().unique()),
    }
    checks = {k: bool(v) for k, v in checks.items()}
    volumes = {k: len(v) for k, v in frames.items()} | {"notas_excluidas": int(notes.motivo.notna().sum())}
    return {"frames": frames, "controles": checks, "volumenes": volumes, "c360_publish_id": c360_pid}


def _content_sha(corte, built) -> str:
    h = hashlib.sha256(json.dumps([VERSION_MODELO, VERSION_REGLAS, corte, built["c360_publish_id"]]).encode())
    for name in TABLES:
        h.update(name.encode())
        h.update(built["frames"][name].to_json(orient="split", index=False).encode())
    return h.hexdigest()


def _export(base_dir: Path, publish_id: str, frames: dict, meta: dict) -> tuple[str, str]:
    """Parquet por tabla + manifiesto SHA-256 en powerbi/<publish_id>; copia coherente en powerbi/vigente."""
    target = base_dir / "powerbi" / publish_id
    tmp = target.with_name(target.name + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    files = {}
    for name in TABLES:
        path = tmp / f"{name}.parquet"
        frames[name].to_parquet(path, engine="pyarrow", index=False)
        files[path.name] = {"sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "filas": len(frames[name])}
    (tmp / "relaciones.json").write_text(json.dumps(RELACIONES, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    (tmp / "diccionario.json").write_text(json.dumps(DICCIONARIO, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    for extra in ("relaciones.json", "diccionario.json"):
        files[extra] = {"sha256": hashlib.sha256((tmp / extra).read_bytes()).hexdigest()}
    manifest = meta | {"archivos": files}
    (tmp / "manifiesto.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    shutil.rmtree(target, ignore_errors=True)
    os.replace(tmp, target)
    current, staging = base_dir / "powerbi" / "vigente", base_dir / "powerbi" / "vigente.tmp"
    shutil.rmtree(staging, ignore_errors=True)
    shutil.copytree(target, staging)
    shutil.rmtree(current, ignore_errors=True)
    os.replace(staging, current)
    return str(target), hashlib.sha256((target / "manifiesto.json").read_bytes()).hexdigest()


def publish(cfg, corte: str = "2026-11-28") -> dict:
    started = perf_counter()
    engine = get_engine(cfg.warehouse_path)
    run_id, ts = new_run_id("gold_ci"), utc_now_iso()
    with engine.connect() as conn:
        conn.exec_driver_sql("BEGIN")
        built = build(conn, corte)
        conn.rollback()
    sha = _content_sha(corte, built)
    publish_id = f"ci-{corte}-{sha[:12]}"
    failed = [k for k, ok in built["controles"].items() if not ok]
    with engine.begin() as conn:
        if conn.execute(text("SELECT 1 FROM gold_ci_publicacion WHERE publish_id=:p"), {"p": publish_id}).first():
            conn.execute(text("INSERT INTO etl_runs(run_id,fuente,version_esquema,ts_ingesta,ts_fin,estado,detalle) "
                              "VALUES (:r,'gold_ci',:v,:t,:t,'omitido',:d)"),
                         {"r": run_id, "v": VERSION_MODELO, "t": ts, "d": json.dumps({"publicacion_vigente": publish_id})})
            return {"publish_id": publish_id, "estado": "omitida", "contenido_sha256": sha}
        if failed:
            conn.execute(text("INSERT INTO etl_runs(run_id,fuente,version_esquema,ts_ingesta,ts_fin,estado,detalle) "
                              "VALUES (:r,'gold_ci',:v,:t,:t,'fallido',:d)"),
                         {"r": run_id, "v": VERSION_MODELO, "t": ts, "d": json.dumps({"controles_fallidos": failed})})
    if failed:
        raise PublicationError(f"Controles fallidos: {failed}")
    frames = built["frames"]
    frames["oportunidad"] = frames["oportunidad"].assign(fecha_generacion=ts)
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO etl_runs(run_id,fuente,version_esquema,ts_ingesta,estado,n_publicados) "
                          "VALUES (:r,'gold_ci',:v,:t,'en_proceso',:n)"),
                     {"r": run_id, "v": VERSION_MODELO, "t": ts, "n": len(frames["fact_ventas"])})
        conn.execute(text("""INSERT INTO gold_ci_publicacion VALUES (:p,:c,:c360,:vm,:vr,:s,:t,:vol,:co,NULL,NULL,0,:r)"""),
                     {"p": publish_id, "c": corte, "c360": built["c360_publish_id"], "vm": VERSION_MODELO, "vr": VERSION_REGLAS,
                      "s": sha, "t": ts, "vol": json.dumps(built["volumenes"]), "co": json.dumps(built["controles"]), "r": run_id})
        for name in TABLES:
            frames[name].assign(publish_id=publish_id).to_sql(f"gold_ci_{name}", conn, if_exists="append", index=False)
    meta = {"publish_id": publish_id, "fecha_corte": corte, "c360_publish_id": built["c360_publish_id"],
            "version_modelo": VERSION_MODELO, "version_reglas": VERSION_REGLAS, "contenido_sha256": sha, "ts_publicacion": ts,
            "nota": "Atributos de dim_cliente al corte; datos 2026 sintéticos; sin datos personales directos."}
    export_dir, manifest_sha = _export(Path(cfg.warehouse_path).parent, publish_id, frames, meta)
    seconds = round(perf_counter() - started, 3)
    with engine.begin() as conn:
        conn.execute(text("UPDATE gold_ci_publicacion SET export_dir=:e, manifiesto_sha256=:m, segundos=:s WHERE publish_id=:p"),
                     {"e": export_dir, "m": manifest_sha, "s": seconds, "p": publish_id})
        conn.execute(text("UPDATE etl_runs SET estado='exitoso', ts_fin=:t WHERE run_id=:r"), {"t": utc_now_iso(), "r": run_id})
    return {"publish_id": publish_id, "estado": "publicada", "contenido_sha256": sha, "volumenes": built["volumenes"],
            "controles": built["controles"], "export_dir": export_dir, "manifiesto_sha256": manifest_sha, "segundos": seconds}


def status(cfg) -> dict:
    with get_engine(cfg.warehouse_path).connect() as conn:
        q = lambda sql: [dict(r._mapping) for r in conn.execute(text(sql))]
        return {"publicaciones": q("SELECT publish_id, fecha_corte, c360_publish_id, segundos, export_dir FROM gold_ci_publicacion"),
                "oportunidades": q("SELECT regla, estado, prioridad, oportunidades FROM vw_ci_oportunidades_resumen ORDER BY 1,2,3"),
                "kpi": q("SELECT kpi, periodo, valor, unidad, aditiva FROM gold_ci_kpi WHERE publish_id IN "
                         "(SELECT publish_id FROM vw_ci_vigente) ORDER BY kpi, periodo")}


DICCIONARIO = {
    "fact_ventas": {"grano": "una venta confirmada (= pedido de una línea) al corte",
                    "columnas": {"id_venta": "Clave natural (dimensión degenerada)", "fecha_key": "AAAAMMDD de la fecha de negocio",
                                 "producto_key": "id_producto o -1", "tienda_key": "id_tienda o -1",
                                 "canal_modalidad_key": "canal|modalidad o -1", "cliente_key": "customer_id o ANONIMO",
                                 "cantidad": "Unidades (aditiva)", "venta_bruta_clp": "cantidad*precio (aditiva)",
                                 "notas_clp": "Notas válidas preagregadas por venta (aditiva)",
                                 "venta_neta_clp": "bruta - notas (aditiva)", "costo_clp": "cantidad*costo unitario (aditiva)",
                                 "margen_clp": "neta - costo; no es utilidad (aditiva)",
                                 "origen_datos": "historico_2025 | sintetico_2026", "comparable_yoy": "1 si la fecha es uno de los 308 pares comparables"}},
    "dim_fecha": {"grano": "un día 2025-01-01..2026-12-31",
                  "columnas": {"cobertura_datos": "cubierta | sin_cobertura (2025 días 29-31) | futura (> corte); sin cobertura no es venta cero",
                               "comparable_yoy": "mes<=11, día<=28 y cubierto en ambos años",
                               "evento_*": "evento del calendario curado (CCS/BCN); sin solapes"}},
    "dim_producto": {"grano": "un SKU del catálogo", "columnas": {"producto_key": "id_producto; -1 = desconocido"}},
    "dim_tienda": {"grano": "una ubicación", "columnas": {"estado_ubicacion": "candidata (por nombre) | pendiente | virtual | logistica",
                                                         "comuna_candidata": "no validada por dirección"}},
    "dim_canal_modalidad": {"grano": "combinación canal|modalidad (3 + desconocido)",
                            "columnas": {"canal_modalidad_key": "la modalidad depende del canal"}},
    "dim_cliente": {"grano": "una identidad de la publicación C360 retrospectiva del corte + ANONIMO",
                    "columnas": {"atributos_al_corte": "Fecha de los atributos: NO es el segmento histórico de cada venta",
                                 "segmento": "Segmento RFM al corte; 'anonimo' para el miembro ANONIMO",
                                 "contactable": "Consentimiento efectivo 'si' e identidad resuelta"}},
    "kpi": {"grano": "kpi x periodo", "columnas": {"aditiva": "1 = se puede sumar entre grupos; 0 = no (ratios, tickets, distintos)"}},
    "comparacion": {"grano": "tipo x clave", "columnas": {"tipo": "mes | total_comparable | dia_semana | acumulado (no comparable)",
                                                         "clientes_*": "conteo distinto, no aditivo"}},
    "oportunidad": {"grano": "una oportunidad opp.v1",
                    "columnas": {"estado": "contactable | analisis_interno | no_elegible | evidencia_insuficiente",
                                 "evidencia": "JSON cuantitativo de la regla", "oportunidad_id": "huella determinista regla|entidad|corte"}},
}
