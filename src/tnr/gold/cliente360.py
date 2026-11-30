"""Fases 5.3 + 5.4 · Gold Cliente 360 y segmentación RFM (carril comercial).

Fechas: negocio (fecha del hecho), disponibilidad (cuándo pudo conocerse) y publicación (ts_publicacion).
- Hechos transaccionales internos (ventas, notas, postventa, altas, eventos web históricos): disponibles en su
  fecha de negocio (sistema de registro). La fecha de carga al warehouse no es disponibilidad de negocio.
- Enriquecimientos externos (HubSpot, geo, censo): disponibles desde su ingesta (sin evidencia de publicación).
- Atributos CRM sin historial (consentimiento, comuna): en Point-in-Time no se reconstruyen.
Cada fuente se preagrega a su grano antes de unir; las cardinalidades se verifican explícitamente.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import date, datetime, time, timedelta, timezone
from time import perf_counter
from zoneinfo import ZoneInfo

import pandas as pd
from sqlalchemy import text

from tnr.common.batch import export_parquet, new_run_id
from tnr.common.db import get_engine, run_script
from tnr.common.tipos import utc_now_iso

VERSION_REGLAS = "c360.v1"
ZONE = ZoneInfo("America/Santiago")
R_BANDS = ((14, 5), (30, 4), (90, 3), (180, 2))      # recencia_dias <= límite -> score; resto -> 1
NUEVO_DIAS = 90
CONSENT_RANK = {"no": 0, "sin_registro": 1, "si": 2}  # menor = más restrictivo
SEGMENT_OPPORTUNITY = {"sin_compras": "activacion", "nuevo": "fidelizacion", "en_riesgo": "retencion",
                       "inactivo": "reactivacion"}
PII = re.compile(r"\b\d{7,8}-[\dkK]\b|[^\s@]+@[^\s@]+\.\w+|\+?569\d{8}")
COLUMNS = ["fecha_corte", "modalidad", "customer_id", "origen_identidad", "calidad_identidad", "fecha_alta",
           "elegible_rfm", "es_comprador", "primera_compra", "ultima_compra", "recencia_dias", "antiguedad_dias",
           "frecuencia", "venta_bruta_clp", "notas_clp", "venta_neta_clp", "costo_clp", "margen_clp", "margen_pct",
           "ticket_promedio_clp", "compras_12m", "neto_12m_clp", "compras_12m_previos", "recurrente", "retenido_12m",
           "inactivo_180d", "nuevo_90d", "cohorte_primera_compra", "canal_preferido", "omnicanal",
           "participacion_online", "categoria_preferida", "n_categorias", "postventa_ordenes", "postventa_abiertas",
           "postventa_garantia", "dias_resolucion_promedio", "consentimiento_publicidad", "fuente_consentimiento",
           "comuna", "cut", "region", "comuna_poblacion_censo", "territorio_disponible", "digital_2025_eventos",
           "digital_2025_dias", "digital_2025_categoria_interes", "hubspot_vinculado", "enriquecimiento_posterior",
           "r_score", "f_score", "m_score", "fm_score", "segmento", "contactable", "oportunidad"]


class PublicationError(ValueError):
    pass


def init(cfg):
    engine = get_engine(cfg.warehouse_path)
    with engine.connect() as conn:
        if conn.execute(text("SELECT MAX(version) FROM int_migrations")).scalar_one() < 6:
            raise ValueError("Intelligence 6 debe estar inicializado")
    run_script(engine, "BEGIN;\n" + (cfg.sql_dir / "intelligence/007.sql").read_text(encoding="utf-8") + "\nCOMMIT;")


def _corte_fin_utc(corte: str) -> str:
    end = datetime.combine(date.fromisoformat(corte) + timedelta(days=1), time.min, ZONE).astimezone(timezone.utc)
    return end.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _unique(df: pd.DataFrame, key, name: str) -> pd.DataFrame:
    if df.duplicated(key).any():
        raise PublicationError(f"Cardinalidad inválida en {name}: {key} no es único")
    return df


def _first_ingest(conn, fuente_like: str):
    return conn.execute(text("SELECT MIN(ts_ingesta) FROM etl_runs WHERE fuente LIKE :f AND estado IN ('exitoso','reemplazado')"),
                        {"f": fuente_like}).scalar()


def _latest_run(conn, fuente: str):
    return conn.execute(text("SELECT run_id FROM etl_runs WHERE fuente=:f AND estado IN ('exitoso','reemplazado') "
                             "ORDER BY ts_ingesta DESC, run_id DESC LIMIT 1"), {"f": fuente}).scalar()


def _preferred(df: pd.DataFrame, by: str) -> pd.Series:
    """Valor con mayor neto; empate -> más compras -> orden alfabético."""
    g = df.groupby(["customer_id", by]).agg(neto=("neto", "sum"), n=("id_venta", "nunique")).reset_index()
    g = g.sort_values(["customer_id", "neto", "n", by], ascending=[True, False, False, True])
    return g.drop_duplicates("customer_id").set_index("customer_id")[by]


def _quintile(values: pd.Series) -> pd.Series:
    """Rango porcentual con empates promediados: valores iguales reciben el mismo puntaje."""
    pct = values.rank(method="average", pct=True)
    return pct.apply(lambda p: max(1, math.ceil(5 * p))).astype(int)


def _r_score(days: int) -> int:
    for limit, score in R_BANDS:
        if days <= limit:
            return score
    return 1


def ventas_netas(conn, corte: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Regla compartida (Cliente 360 y modelo dimensional): ventas confirmadas con fecha <= corte, una fila por
    id_venta, con notas de crédito válidas PREAGREGADAS por venta. Una nota es válida si su venta está confirmada
    al corte, fecha_emision <= corte, fecha_emision >= fecha de la venta y el acumulado (orden fecha, id) no excede
    el bruto. Devuelve (ventas, notas con columna 'motivo' de exclusión; NULL = válida)."""
    rd = lambda sql, **p: pd.read_sql_query(text(sql), conn, params=p)
    sales = _unique(rd("""SELECT id_venta, fecha, customer_id, id_producto, id_tienda, canal, modalidad_entrega,
                              origen_datos, cantidad, precio_unitario_clp, costo_unitario_clp
                          FROM vw_int_ventas WHERE estado_venta='confirmada' AND fecha <= :c""", c=corte),
                    "id_venta", "ventas")
    sales["bruto"] = sales.cantidad * sales.precio_unitario_clp
    sales["costo"] = sales.cantidad * sales.costo_unitario_clp
    notes = rd("SELECT id_nota, id_venta_origen, fecha_emision, CAST(monto_clp AS INTEGER) AS monto FROM vw_int_notas_credito")
    notes = _unique(notes, "id_nota", "notas")
    n = notes.merge(sales[["id_venta", "fecha", "bruto"]], left_on="id_venta_origen", right_on="id_venta", how="left")
    n["motivo"] = None
    n.loc[n.fecha_emision > corte, "motivo"] = "posterior_al_corte"
    n.loc[n.motivo.isna() & n.id_venta.isna(), "motivo"] = "sin_venta_confirmada_al_corte"
    n.loc[n.motivo.isna() & (n.fecha_emision < n.fecha), "motivo"] = "anterior_a_la_venta"
    cand = n[n.motivo.isna()].sort_values(["id_venta_origen", "fecha_emision", "id_nota"]).copy()
    cand["acum"] = cand.groupby("id_venta_origen").monto.cumsum()
    n.loc[cand[cand.acum > cand.bruto].index, "motivo"] = "excede_bruto"
    per_sale_notes = n[n.motivo.isna()].groupby("id_venta_origen").monto.sum()
    sales["notas"] = sales.id_venta.map(per_sale_notes).fillna(0).astype(int)
    sales["neto"] = sales.bruto - sales.notas
    return sales, n


def build(conn, corte: str, modalidad: str) -> dict:
    """Construye la publicación en memoria (sin escribir). Devuelve dataframes y controles."""
    if modalidad not in ("retrospectiva", "pit"):
        raise ValueError("modalidad debe ser retrospectiva o pit")
    cut_day = date.fromisoformat(corte)
    corte_fin = _corte_fin_utc(corte)
    rd = lambda sql, **p: pd.read_sql_query(text(sql), conn, params=p)
    pit = modalidad == "pit"
    available = {"hubspot": _first_ingest(conn, "ext_hubspot"), "geo": _first_ingest(conn, "ext_geo"),
                 "censo": _first_ingest(conn, "ext_censo"), "crm": _first_ingest(conn, "clientes")}
    usable = lambda src: (not pit) or (available[src] is not None and available[src] < corte_fin)

    # ---- población: identidades que existían al corte (alta <= corte)
    ident = _unique(rd("SELECT customer_id, origen_datos AS origen_identidad, fecha_alta, estado_identidad "
                       "FROM vw_int_clientes"), "customer_id", "identidades")
    pop = ident[ident.fecha_alta.notna() & (ident.fecha_alta <= corte)].copy()
    excluded_future = ident[~ident.customer_id.isin(pop.customer_id)]

    # ---- ventas confirmadas al corte (grano id_venta) y notas válidas preagregadas por venta (regla compartida)
    sales, n = ventas_netas(conn, corte)
    valid_notes = n[n.motivo.isna()]
    w_start = (cut_day - timedelta(days=364)).isoformat()
    w_prev = (cut_day - timedelta(days=729)).isoformat()
    sales["en_12m"] = sales.fecha >= w_start
    sales["en_12m_prev"] = (sales.fecha >= w_prev) & (sales.fecha < w_start)
    products = rd("""SELECT clave AS id_producto, json_extract(payload,'$.categoria') AS categoria FROM silver_int_estado
                     WHERE entidad='productos' UNION ALL SELECT id_producto, categoria FROM silver_productos""")
    products = products.drop_duplicates("id_producto")
    sales = sales.merge(products, on="id_producto", how="left")
    if len(sales) != sales.id_venta.nunique():
        raise PublicationError("Fan-out al agregar categoría")

    in_pop = sales.customer_id.isin(pop.customer_id)
    ident_sales, anon = sales[in_pop], sales[sales.customer_id.isna()]
    outside = sales[sales.customer_id.notna() & ~in_pop]

    # ---- agregados por cliente (grano customer_id)
    agg = ident_sales.groupby("customer_id").agg(
        primera_compra=("fecha", "min"), ultima_compra=("fecha", "max"), frecuencia=("id_venta", "nunique"),
        venta_bruta_clp=("bruto", "sum"), notas_clp=("notas", "sum"), venta_neta_clp=("neto", "sum"),
        costo_clp=("costo", "sum"), n_categorias=("categoria", "nunique"), canales=("canal", "nunique"))
    agg["compras_12m"] = ident_sales[ident_sales.en_12m].groupby("customer_id").id_venta.nunique()
    agg["neto_12m_clp"] = ident_sales[ident_sales.en_12m].groupby("customer_id").neto.sum()
    agg["compras_12m_previos"] = ident_sales[ident_sales.en_12m_prev].groupby("customer_id").id_venta.nunique()
    agg["neto_online"] = ident_sales[ident_sales.canal == "Online"].groupby("customer_id").neto.sum()
    agg["canal_preferido"] = _preferred(ident_sales, "canal")
    agg["categoria_preferida"] = _preferred(ident_sales, "categoria")
    agg = agg.reset_index()

    # ---- postventa al corte (grano orden -> cliente)
    pv = rd("SELECT id_orden, id_venta, fecha_apertura, fecha_cierre, en_garantia FROM vw_int_postventa")
    pv = _unique(pv, "id_orden", "postventa")
    owners = rd("SELECT id_venta, customer_id FROM vw_int_ventas")
    pv = pv[pv.fecha_apertura <= corte].merge(owners, on="id_venta", how="left")
    closed = pv.fecha_cierre.notna() & (pv.fecha_cierre <= corte)
    pv["abierta"] = (~closed).astype(int)
    pv["garantia"] = pv.en_garantia.astype(str).str.lower().isin(["1", "true"]).astype(int)
    pv["dias"] = (pd.to_datetime(pv.fecha_cierre) - pd.to_datetime(pv.fecha_apertura)).dt.days.where(closed)
    pv_agg = pv.groupby("customer_id").agg(postventa_ordenes=("id_orden", "nunique"), postventa_abiertas=("abierta", "sum"),
                                            postventa_garantia=("garantia", "sum"),
                                            dias_resolucion_promedio=("dias", "mean")).reset_index()

    # ---- consentimiento y territorio (CRM sin historial: no se reconstruyen en PIT)
    crm = _unique(rd("SELECT customer_id, consentimiento_publicidad AS consent_crm, comuna FROM silver_clientes"),
                  "customer_id", "crm")
    hs = rd("""SELECT h.customer_id, s.consentimiento AS consent_hs FROM ident_hubspot_customer h
               JOIN silver_hs_contacto s USING(hs_object_id)""")
    hs = _unique(hs, "customer_id", "hubspot")
    geo_run, censo_run = _latest_run(conn, "ext_geo"), _latest_run(conn, "ext_censo")
    alias = _unique(rd("SELECT llave AS comuna_key, cut FROM silver_ext_alias_geo WHERE run_id=:r AND rol='cliente'",
                       r=geo_run), "comuna_key", "alias_geo")
    geo = _unique(rd("SELECT cut, region FROM silver_ext_geo WHERE run_id=:r", r=geo_run), "cut", "geo")
    censo = _unique(rd("SELECT cut, poblacion AS comuna_poblacion_censo FROM silver_ext_censo WHERE run_id=:r", r=censo_run),
                    "cut", "censo")

    # ---- digital: solo histórico 2025 identificado y eventos hasta el corte
    dig = rd("""SELECT w.customer_id_historico AS customer_id, w.ts_evento, w.pagina, w.poblacion
                FROM vw_int_web_poblacion w WHERE w.poblacion='historico_2025_identificado' AND w.ts_evento < :f""",
             f=corte_fin)
    dig["sku"] = dig.pagina.str.extract(r"^/producto/(P\d{3})$", expand=False)
    dig = dig.merge(products.rename(columns={"id_producto": "sku"}), on="sku", how="left")
    dig_agg = dig.groupby("customer_id").agg(digital_2025_eventos=("ts_evento", "size"),
                                             digital_2025_dias=("ts_evento", lambda s: s.str[:10].nunique())).reset_index()
    interest = dig[dig.categoria.notna()].groupby(["customer_id", "categoria"]).size().reset_index(name="n")
    interest = interest.sort_values(["customer_id", "n", "categoria"], ascending=[True, False, True]) \
        .drop_duplicates("customer_id").rename(columns={"categoria": "digital_2025_categoria_interes"})

    # ---- unión 1:1 desde la población
    df = pop.merge(agg, on="customer_id", how="left")
    for part, name in ((pv_agg, "postventa"), (crm, "crm"), (hs, "hubspot"), (dig_agg, "digital"),
                       (interest[["customer_id", "digital_2025_categoria_interes"]], "interes")):
        df = df.merge(part, on="customer_id", how="left")
        if len(df) != len(pop) or df.customer_id.nunique() != len(pop):
            raise PublicationError(f"Fan-out al unir {name}")
    df["comuna_key"] = df.comuna.str.strip()
    df = df.merge(alias, on="comuna_key", how="left").merge(geo, on="cut", how="left").merge(censo, on="cut", how="left")
    if len(df) != len(pop):
        raise PublicationError("Fan-out al unir territorio")

    cutoff = pd.Timestamp(corte)
    df["fecha_corte"], df["modalidad"] = corte, modalidad
    df["calidad_identidad"] = df.estado_identidad
    df["es_comprador"] = df.frecuencia.notna().astype(int)
    for col in ("frecuencia", "venta_bruta_clp", "notas_clp", "venta_neta_clp", "costo_clp", "compras_12m",
                "neto_12m_clp", "compras_12m_previos", "n_categorias", "postventa_ordenes", "postventa_abiertas",
                "postventa_garantia"):
        df[col] = df[col].fillna(0).astype(int)
    df["margen_clp"] = df.venta_neta_clp - df.costo_clp
    df["margen_pct"] = (df.margen_clp / df.venta_neta_clp.where(df.venta_neta_clp != 0)).round(6)
    df["ticket_promedio_clp"] = (df.venta_neta_clp / df.frecuencia.where(df.frecuencia > 0)).round(0)
    df["recencia_dias"] = (cutoff - pd.to_datetime(df.ultima_compra)).dt.days
    df["antiguedad_dias"] = (cutoff - pd.to_datetime(df.primera_compra)).dt.days
    buyer = df.es_comprador == 1
    df["recurrente"] = (df.frecuencia >= 2).astype(int)
    df["retenido_12m"] = ((df.compras_12m >= 1).astype(int)).where(df.compras_12m_previos >= 1)
    df["inactivo_180d"] = (df.recencia_dias > 180).astype(float).where(buyer)
    df["nuevo_90d"] = (df.antiguedad_dias < NUEVO_DIAS).astype(float).where(buyer)
    first = pd.to_datetime(df.primera_compra)
    df["cohorte_primera_compra"] = (first.dt.year.astype("Int64").astype(str) + "-Q" +
                                    first.dt.quarter.astype("Int64").astype(str)).where(buyer)
    df["omnicanal"] = (df.canales.fillna(0) >= 2).astype(int)
    df["participacion_online"] = (df.neto_online.fillna(0) / df.venta_neta_clp.where(df.venta_neta_clp != 0)).round(6)
    df["dias_resolucion_promedio"] = df.dias_resolucion_promedio.round(2)

    # Consentimiento efectivo (más restrictivo) vigente al publicar; no se reconstruye en PIT.
    if pit:
        df["consentimiento_publicidad"], df["fuente_consentimiento"] = None, "no_reconstruido_pit"
    else:
        def consent(row):
            values = [v for v in (row.consent_crm, row.consent_hs) if isinstance(v, str)]
            src = "ambas" if len(values) == 2 else "maestra" if isinstance(row.consent_crm, str) else \
                "hubspot" if isinstance(row.consent_hs, str) else "ninguna"
            return (min(values, key=CONSENT_RANK.get) if values else "sin_registro"), src
        df[["consentimiento_publicidad", "fuente_consentimiento"]] = df.apply(consent, axis=1, result_type="expand")
    df["hubspot_vinculado"] = df.consent_hs.notna().astype(int) if usable("hubspot") else None
    territory_ok = (not pit) and usable("geo") and usable("censo")
    if not territory_ok:
        for col in ("comuna", "cut", "region", "comuna_poblacion_censo"):
            df[col] = None
    df["territorio_disponible"] = df.cut.notna().astype(int)
    late = {s for s in ("hubspot", "geo", "censo", "crm") if available[s] and available[s] >= corte_fin}
    if pit:
        df["enriquecimiento_posterior"] = 0
    else:
        uses_late = pd.Series(False, index=df.index)
        if "hubspot" in late:
            uses_late |= df.consent_hs.notna()
        if late & {"geo", "censo"}:
            uses_late |= df.cut.notna()
        if "crm" in late:
            uses_late |= df.consent_crm.notna()
        df["enriquecimiento_posterior"] = uses_late.astype(int)

    # ---- RFM (solo compradores con identidad resuelta)
    df["elegible_rfm"] = (buyer & (df.calidad_identidad == "resuelto")).astype(int)
    el = df.elegible_rfm == 1
    df["r_score"] = df.loc[el, "recencia_dias"].apply(_r_score)
    df["f_score"] = _quintile(df.loc[el, "compras_12m"])
    df["m_score"] = _quintile(df.loc[el, "neto_12m_clp"])
    df["fm_score"] = ((df.f_score + df.m_score + 1) // 2).where(el)

    def segment(r):
        if r.calidad_identidad != "resuelto":
            return "no_elegible_calidad"
        if not r.es_comprador:
            return "sin_compras"
        if r.nuevo_90d == 1:
            return "nuevo"
        if r.r_score >= 4 and r.fm_score >= 4:
            return "alto_valor"
        if r.r_score in (2, 3) and r.fm_score >= 3:
            return "en_riesgo"
        if r.r_score == 1:
            return "inactivo"
        return "recurrente" if r.frecuencia >= 2 else "ocasional"
    df["segmento"] = df.apply(segment, axis=1)
    if pit:
        df["contactable"], df["oportunidad"] = None, None
    else:
        df["contactable"] = ((df.consentimiento_publicidad == "si") & (df.calidad_identidad == "resuelto")).astype(int)
        df["oportunidad"] = df.segmento.map(SEGMENT_OPPORTUNITY).where(df.contactable == 1)

    df = df[COLUMNS].sort_values("customer_id").reset_index(drop=True)
    el = df.elegible_rfm == 1                              # máscara recalculada tras reindexar

    # ---- umbrales, cohortes, prospectos, exclusiones, conciliación y cobertura
    thresholds = []
    bounds = {5: (0, 14), 4: (15, 30), 3: (31, 90), 2: (91, 180), 1: (181, None)}
    for score, (lo, hi) in bounds.items():
        thresholds.append({"dimension": "R", "score": score, "minimo": lo, "maximo": hi,
                           "clientes": int((df.r_score == score).sum()), "metodo": "dias_negocio"})
    for dim, col in (("F", "compras_12m"), ("M", "neto_12m_clp")):
        for score in range(1, 6):
            vals = df.loc[df[f"{dim.lower()}_score"] == score, col]
            thresholds.append({"dimension": dim, "score": score, "minimo": float(vals.min()) if len(vals) else None,
                               "maximo": float(vals.max()) if len(vals) else None, "clientes": int(len(vals)),
                               "metodo": "quintil_rango_promedio_12m"})
    for score in range(1, 6):
        thresholds.append({"dimension": "FM", "score": score, "minimo": None, "maximo": None,
                           "clientes": int((df.fm_score == score).sum()), "metodo": "ceil_promedio_F_M"})
    thresholds = pd.DataFrame(thresholds)

    cohort = df[df.es_comprador == 1].groupby("cohorte_primera_compra").agg(
        clientes=("customer_id", "size"), activos_90d=("recencia_dias", lambda s: int((s <= 90).sum())),
        activos_365d=("compras_12m", lambda s: int((s > 0).sum())), recurrentes=("recurrente", "sum"),
        base_retencion=("retenido_12m", lambda s: int(s.notna().sum())),
        retenidos_12m=("retenido_12m", lambda s: int(s.fillna(0).sum()))).reset_index() \
        .rename(columns={"cohorte_primera_compra": "cohorte"})

    if pit and not usable("hubspot"):
        prospects = pd.DataFrame(columns=["hs_object_id", "cohorte_piloto", "consentimiento", "lifecyclestage"])
    else:
        prospects = rd("""SELECT hs_object_id, cohorte AS cohorte_piloto, consentimiento, lifecyclestage
                          FROM silver_hs_contacto WHERE estado_vinculo='prospecto_sin_identidad' ORDER BY 1""")
    exclusions = pd.concat([
        pd.DataFrame({"customer_id": excluded_future.customer_id, "motivo": "alta_posterior_al_corte"}),
        pd.DataFrame({"customer_id": df.loc[df.calidad_identidad != "resuelto", "customer_id"],
                      "motivo": "calidad_identidad_revision"})]).sort_values(["customer_id", "motivo"])

    total = {"ventas": len(sales), "bruto": int(sales.bruto.sum()), "notas": int(sales.notas.sum()),
             "neto": int(sales.neto.sum()), "costo": int(sales.costo.sum())}
    part = lambda d: {"ventas": len(d), "bruto": int(d.bruto.sum()), "notas": int(d.notas.sum()),
                      "neto": int(d.neto.sum()), "costo": int(d.costo.sum())}
    concil = {"ventas_confirmadas": total["ventas"], "bruto_total": total["bruto"], "notas_validas_clp": total["notas"],
              "notas_validas_n": len(valid_notes), "neto_total": total["neto"], "costo_total": total["costo"],
              "margen_total": total["neto"] - total["costo"]}
    for name, d in (("identificado", ident_sales), ("anonimo", anon), ("fuera_poblacion", outside)):
        for k, v in part(d).items():
            concil[f"{k}_{name}"] = v
    for motivo, cnt in n.motivo.value_counts().items():
        concil[f"notas_excluidas_{motivo}"] = int(cnt)
    concil.update({"gold_neto": int(df.venta_neta_clp.sum()), "gold_bruto": int(df.venta_bruta_clp.sum()),
                   "gold_notas": int(df.notas_clp.sum()), "gold_costo": int(df.costo_clp.sum()),
                   "gold_margen": int(df.margen_clp.sum()), "gold_frecuencia": int(df.frecuencia.sum())})
    for k in ("bruto", "notas", "neto", "costo"):
        concil[f"diferencia_{k}"] = total[k] - concil[f"gold_{k}"] - concil[f"{k}_anonimo"] - concil[f"{k}_fuera_poblacion"]

    population = len(df)
    def cov(fuente, avail, used, with_data, nota):
        return {"fuente": fuente, "disponible_desde": avail,
                "posterior_al_corte": int(bool(avail) and avail >= corte_fin), "usada": int(used),
                "clientes_con_dato": int(with_data), "poblacion": population, "nota": nota}
    coverage = pd.DataFrame([
        cov("ventas", corte, True, df.es_comprador.sum(), "transaccional: disponible en la fecha de negocio"),
        cov("postventa", corte, True, (df.postventa_ordenes > 0).sum(), "transaccional"),
        cov("crm_consentimiento", available["crm"], not pit,
            int(df.fuente_consentimiento.isin(["maestra", "hubspot", "ambas"]).sum()) if not pit else 0,
            "sin historial: no se reconstruye en PIT; vigente al publicar; sin fuente -> sin_registro"),
        cov("hubspot", available["hubspot"], usable("hubspot"),
            int((df.hubspot_vinculado == 1).sum()) if usable("hubspot") else 0, "enriquecimiento externo"),
        cov("territorio_geo_censo", max(filter(None, [available["geo"], available["censo"]]), default=None), territory_ok,
            df.territorio_disponible.sum(), "atributos agregados de la comuna, no del cliente"),
        cov("digital_2025", corte, True, df.digital_2025_eventos.notna().sum(),
            "histórico identificado; sin sesiones ni conversión; demo sintética excluida"),
    ])

    # ---- controles (bloqueantes)
    crm_no = df.customer_id.isin(crm[crm.consent_crm == "no"].customer_id) | df.customer_id.isin(hs[hs.consent_hs == "no"].customer_id)
    checks = {
        "unicidad_customer_id": bool(df.customer_id.is_unique),
        "poblacion_conservada": set(df.customer_id) == set(pop.customer_id),
        "sin_altas_nuevas": set(df.customer_id) <= set(ident.customer_id),
        "conciliacion_exacta": all(concil[f"diferencia_{k}"] == 0 for k in ("bruto", "notas", "neto", "costo")),
        "frecuencia_conciliada": concil["gold_frecuencia"] == concil["ventas_identificado"],
        "margen_consistente": concil["gold_margen"] == concil["gold_neto"] - concil["gold_costo"],
        "fuera_poblacion_cero": concil["ventas_fuera_poblacion"] == 0,
        "rfm_rangos": bool(df.loc[el, ["r_score", "f_score", "m_score", "fm_score"]].notna().all().all()
                           and df.loc[~el, ["r_score", "f_score", "m_score", "fm_score"]].isna().all().all()),
        "segmento_no_nulo": bool(df.segmento.notna().all()),
        # Detección por patrones (RUT, email, teléfono) sobre TODAS las columnas no numéricas de las tablas
        # publicadas con texto libre o códigos (object, str, category, fechas como texto). No es una garantía
        # de anonimización: customer_id es seudónimo y combinaciones de atributos pueden ser cuasi-identificadoras.
        "sin_pii": not any(PII.search(str(v)) for frame in (df, prospects, exclusions)
                           for c in frame.columns if not pd.api.types.is_numeric_dtype(frame[c])
                           for v in frame[c].dropna().unique()),
        "digital_solo_historico": set(dig.poblacion.unique()) <= {"historico_2025_identificado"},
        "consentimiento_restrictivo": bool(pit or ((df.loc[crm_no, "consentimiento_publicidad"] == "no").all()
                                                   and (df.loc[df.contactable == 1, "consentimiento_publicidad"] == "si").all())),
        "pit_sin_enriquecimiento_posterior": bool(not pit or (df.enriquecimiento_posterior == 0).all()),
    }
    sources = {"available": available, "geo_run": geo_run if territory_ok else None,
               "censo_run": censo_run if territory_ok else None,
               "watermark_comercial": conn.execute(text("SELECT MAX(seq) FROM int_watermark")).scalar()}
    return {"cliente": df, "umbrales": thresholds, "cohorte": cohort, "prospecto": prospects, "exclusion": exclusions,
            "conciliacion": concil, "cobertura": coverage, "controles": checks, "fuentes": sources,
            "corte_fin_utc": corte_fin}


def _content_sha(corte, modalidad, built) -> str:
    h = hashlib.sha256()
    h.update(json.dumps([VERSION_REGLAS, corte, modalidad], ensure_ascii=False).encode())
    for key in ("cliente", "umbrales", "cohorte", "prospecto", "exclusion"):
        h.update(built[key].to_json(orient="split", index=False, date_format="iso").encode())
    h.update(json.dumps(built["conciliacion"], sort_keys=True).encode())
    h.update(built["cobertura"].drop(columns=["disponible_desde"]).to_json(orient="split", index=False).encode())
    return h.hexdigest()


def publish(cfg, corte: str, modalidad: str = "retrospectiva") -> dict:
    started = perf_counter()
    engine = get_engine(cfg.warehouse_path)
    run_id, ts = new_run_id("gold_c360"), utc_now_iso()
    with engine.connect() as conn:
        conn.exec_driver_sql("BEGIN")                     # lectura consistente de todas las fuentes
        built = build(conn, corte, modalidad)
        conn.rollback()
    sha = _content_sha(corte, modalidad, built)
    publish_id = f"c360-{corte}-{modalidad}-{sha[:12]}"
    failed = [k for k, ok in built["controles"].items() if not ok]
    with engine.begin() as conn:
        if conn.execute(text("SELECT 1 FROM gold_c360_publicacion WHERE publish_id=:p"), {"p": publish_id}).first():
            conn.execute(text("INSERT INTO etl_runs(run_id,fuente,version_esquema,ts_ingesta,ts_fin,estado,detalle) "
                              "VALUES (:r,'gold_c360',:v,:t,:t,'omitido',:d)"),
                         {"r": run_id, "v": VERSION_REGLAS, "t": ts, "d": json.dumps({"publicacion_vigente": publish_id})})
            return {"publish_id": publish_id, "estado": "omitida", "contenido_sha256": sha}
        if failed:
            conn.execute(text("INSERT INTO etl_runs(run_id,fuente,version_esquema,ts_ingesta,ts_fin,estado,detalle) "
                              "VALUES (:r,'gold_c360',:v,:t,:t,'fallido',:d)"),
                         {"r": run_id, "v": VERSION_REGLAS, "t": ts,
                          "d": json.dumps({"controles_fallidos": failed, "conciliacion": built["conciliacion"]})})
    if failed:
        raise PublicationError(f"Controles fallidos: {failed}")
    df = built["cliente"]
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO etl_runs(run_id,fuente,version_esquema,ts_ingesta,estado,n_recibidos,n_publicados) "
                          "VALUES (:r,'gold_c360',:v,:t,'en_proceso',:n,:n)"),
                     {"r": run_id, "v": VERSION_REGLAS, "t": ts, "n": len(df)})
        conn.execute(text("""INSERT INTO gold_c360_publicacion VALUES (:p,:c,:m,:v,:s,:t,:f,:np,:ne,:npr,:fu,:co,NULL,0,:r)"""),
                     {"p": publish_id, "c": corte, "m": modalidad, "v": VERSION_REGLAS, "s": sha, "t": ts,
                      "f": built["corte_fin_utc"], "np": len(df), "ne": int(df.elegible_rfm.sum()),
                      "npr": len(built["prospecto"]), "fu": json.dumps(built["fuentes"], default=str),
                      "co": json.dumps(built["controles"]), "r": run_id})
        frames = {"gold_c360_cliente": df, "gold_c360_rfm_umbral": built["umbrales"], "gold_c360_cohorte": built["cohorte"],
                  "gold_c360_prospecto": built["prospecto"], "gold_c360_exclusion": built["exclusion"],
                  "gold_c360_cobertura": built["cobertura"],
                  "gold_c360_conciliacion": pd.DataFrame(list(built["conciliacion"].items()), columns=["concepto", "valor"])}
        for table, frame in frames.items():
            if len(frame):
                frame.assign(publish_id=publish_id).to_sql(table, conn, if_exists="append", index=False)
        path = export_parquet(cfg, conn, "gold_c360_cliente", "gold", publish_id, "WHERE publish_id = :p", {"p": publish_id})
        seconds = round(perf_counter() - started, 3)
        conn.execute(text("UPDATE gold_c360_publicacion SET parquet_path=:x, segundos=:s WHERE publish_id=:p"),
                     {"x": path, "s": seconds, "p": publish_id})
        conn.execute(text("UPDATE etl_runs SET estado='exitoso', ts_fin=:t, parquet_path=:x WHERE run_id=:r"),
                     {"t": utc_now_iso(), "x": path, "r": run_id})
    return {"publish_id": publish_id, "estado": "publicada", "contenido_sha256": sha, "poblacion": len(df),
            "elegibles_rfm": int(df.elegible_rfm.sum()), "prospectos": len(built["prospecto"]),
            "segmentos": df.segmento.value_counts().to_dict(), "controles": built["controles"],
            "conciliacion": built["conciliacion"], "parquet": path, "segundos": seconds}


def status(cfg) -> dict:
    with get_engine(cfg.warehouse_path).connect() as conn:
        q = lambda sql: [dict(r._mapping) for r in conn.execute(text(sql))]
        return {"publicaciones": q("SELECT publish_id, fecha_corte, modalidad, n_poblacion, n_elegibles_rfm, n_prospectos, "
                                   "segundos FROM gold_c360_publicacion ORDER BY fecha_corte, modalidad, ts_publicacion"),
                "kpi": q("SELECT * FROM vw_c360_kpi ORDER BY fecha_corte, modalidad"),
                "segmentos": q("SELECT * FROM vw_c360_segmentos ORDER BY fecha_corte, modalidad, segmento")}
