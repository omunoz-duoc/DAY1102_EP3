"""Dashboards de la defensa (Plotly Dash), una app con dos páginas:

  /comercial    lee Gold: cascada de conciliación, ventas por canal y modalidad, perfil Cliente 360
  /operaciones  lee Serving cada 3 s: checkout por minuto y dispositivo + panel de stock por ubicación

Las consultas usan conexiones de solo lectura (tnr.apps.consultas)."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import plotly.graph_objects as go
from dash import Dash, Input, Output, dcc, html

from tnr.apps import consultas as q
from tnr.config import Config
from tnr.gold.web import rango_en_vivo

# Paleta de referencia (validada: 3 slots all-pairs, light). Color sigue a la entidad, no al rango.
SURFACE, PAGE = "#fcfcfb", "#f9f9f7"
INK, INK_2, MUTED = "#0b0b0b", "#52514e", "#898781"
GRID, AXIS = "#e1e0d9", "#c3c2b7"
SERIES = {"mobile": "#2a78d6", "desktop": "#eb6834", "tablet": "#1baf7a"}
BLUE, ORANGE = "#2a78d6", "#eb6834"
STATUS = {"good": "#0ca30c", "warning": "#fab219", "serious": "#ec835a", "critical": "#d03b3b"}
REFRESCO_MS = 3000
TRAFICO_RECIENTE_SEG = 15

# Look "reporte Power BI": barra de título oscura, lienzo gris, visuales blancos con sombra, pestañas de página abajo
CANVAS, CHROME, CHROME_2 = "#eaeaea", "#252423", "#3b3a39"

CSS = f"""
:root {{ color-scheme: light; }}
* {{ box-sizing: border-box; }}
body {{ margin:0; background:{CANVAS}; color:{INK};
       font-family: "Segoe UI", Inter, system-ui, -apple-system, Roboto, sans-serif; }}
.topbar {{ position:sticky; top:0; z-index:10; display:flex; align-items:center; gap:12px; height:44px;
          padding:0 16px; background:{CHROME}; color:#fff; }}
.topbar .logo {{ width:24px; height:24px; border-radius:4px; background:linear-gradient(135deg,{BLUE},#1baf7a);
                display:grid; place-items:center; font-size:12px; font-weight:700; }}
.topbar h1 {{ font-size:14px; font-weight:600; margin:0; white-space:nowrap; }}
.topbar .crumb {{ font-size:13px; color:#c8c6c4; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }}
.wrap {{ max-width: 1400px; margin: 0 auto; padding: 16px 16px 72px; }}
.pagetabs {{ position:fixed; bottom:0; left:0; right:0; z-index:10; display:flex; align-items:stretch; gap:2px;
            height:36px; padding:0 16px; background:#f3f2f1; border-top:1px solid #d2d0ce; }}
.pagetabs a {{ display:flex; align-items:center; padding:0 18px; font-size:13px; color:{INK_2};
              text-decoration:none; border-top:3px solid transparent; }}
.pagetabs a:hover {{ background:#e1dfdd; }}
.pagetabs a.activo {{ background:#fff; color:{INK}; font-weight:600; border-top-color:{BLUE}; }}
.filtros {{ display:flex; gap:12px; flex-wrap:wrap; align-items:flex-end; margin-bottom:12px; }}
.filtros > div {{ background:{SURFACE}; border-radius:4px; padding:8px 10px; box-shadow:0 1px 3px rgba(0,0,0,.12); }}
.filtros > [hidden] {{ display:none; }}
.filtros label {{ display:block; font-size:11px; font-weight:600; color:{INK_2}; margin-bottom:4px;
                 text-transform:uppercase; letter-spacing:.04em; }}
.filtros input {{ font: inherit; font-size:13px; padding:6px 8px; border:1px solid {AXIS}; border-radius:2px; width: 200px; }}
.kpis {{ display:grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap:12px; margin-bottom:12px; }}
.tile {{ position:relative; background:{SURFACE}; border-radius:4px; padding:12px 14px 10px;
        box-shadow:0 1px 3px rgba(0,0,0,.12); display:flex; flex-direction:column; overflow:hidden; }}
.tile::before {{ content:""; position:absolute; left:0; top:0; bottom:0; width:4px; background:var(--acento,{BLUE}); }}
.tile .k {{ order:2; font-size:12px; color:{INK_2}; font-weight:600; }}
.tile .v {{ order:1; font-size:32px; font-weight:600; line-height:1.1; font-variant-numeric: tabular-nums; }}
.tile .s {{ order:3; font-size:12px; color:{MUTED}; margin-top:2px; }}
.tile .spark {{ order:4; margin:6px -6px -4px; }}
.card {{ background:{SURFACE}; border-radius:4px; padding:12px 14px; margin-bottom:12px;
        box-shadow:0 1px 3px rgba(0,0,0,.12); min-width:0; }}
.card h2 {{ font-size:14px; font-weight:600; margin:0 0 2px; }}
.card .sub {{ font-size:12px; color:{INK_2}; margin-bottom:8px; }}
.grid2 {{ display:grid; grid-template-columns: repeat(auto-fit, minmax(340px, 1fr)); gap:12px; }}
.grid2 > .card, .g12 > .card {{ margin-bottom:0; }}
.g12 {{ display:grid; grid-template-columns: repeat(12, minmax(0,1fr)); gap:12px; margin-bottom:12px; }}
.c8 {{ grid-column: span 8; }} .c7 {{ grid-column: span 7; }} .c5 {{ grid-column: span 5; }} .c6 {{ grid-column: span 6; }} .c4 {{ grid-column: span 4; }} .c12 {{ grid-column: span 12; }}
@media (max-width: 900px) {{ .c8, .c7, .c6, .c5, .c4 {{ grid-column: span 12; }} }}
.seccion {{ font-size:12px; font-weight:600; color:{INK_2}; text-transform:uppercase; letter-spacing:.06em;
           margin:20px 0 8px; display:flex; align-items:center; gap:12px; flex-wrap:wrap; }}
.seccion .sub {{ text-transform:none; letter-spacing:0; font-weight:400; margin:0; }}
table {{ width:100%; border-collapse:collapse; font-size:13px; font-variant-numeric: tabular-nums; }}
th {{ position:sticky; top:0; background:{SURFACE}; text-align:left; color:{INK}; font-weight:600;
     border-bottom:2px solid {INK_2}; padding:6px 8px; white-space:nowrap; }}
td {{ border-bottom:1px solid {GRID}; padding:5px 8px; white-space:nowrap; }}
tbody tr:nth-child(even) td {{ background:#f3f2ef; }}
tbody tr:hover td {{ background:#e8eef8; }}
td.n, th.n {{ text-align:right; }}
.tabla {{ overflow:auto; max-height:340px; }}
.databar {{ display:flex; align-items:center; justify-content:flex-end; gap:8px; }}
.databar .bar {{ height:10px; border-radius:0 2px 2px 0; min-width:1px; }}
.databar .track {{ flex:1; min-width:48px; display:flex; }}
.mix {{ display:grid; grid-template-columns:max-content 1fr max-content; gap:10px 12px; align-items:center;
       font-size:13px; font-variant-numeric: tabular-nums; margin-top:8px; }}
.mix .track {{ height:12px; background:{GRID}; border-radius:2px; overflow:hidden; display:flex; }}
.mix .fill {{ height:100%; border-radius:0 2px 2px 0; }}
.mix .fig {{ text-align:right; color:{INK_2}; }} .mix .fig b {{ color:{INK}; }}
.badge {{ display:inline-flex; align-items:center; gap:6px; font-size:12px; font-weight:500; }}
.dot {{ width:10px; height:10px; border-radius:50%; display:inline-block; }}
.estado {{ font-size:12px; color:{INK_2}; margin-bottom:12px; background:{SURFACE}; border-radius:4px;
          padding:6px 10px; box-shadow:0 1px 3px rgba(0,0,0,.12); }}
dl {{ display:grid; grid-template-columns: max-content 1fr; gap:4px 16px; margin:0; font-size:13px; }}
dt {{ color:{INK_2}; }} dd {{ margin:0; font-variant-numeric: tabular-nums; }}
"""

# Estados con ícono + etiqueta: el color nunca va solo
ESTADOS = {
    "cerrada": ("✓", "Cerrada", STATUS["good"]),
    "provisional": ("◐", "Provisional", BLUE),
    "reproceso_pendiente": ("↻", "Reproceso pendiente", STATUS["warning"]),
    "ok": ("✓", "OK", STATUS["good"]),
    "reposicion": ("⚠", "Bajo umbral", STATUS["warning"]),
    "negativo": ("⛔", "Saldo negativo", STATUS["critical"]),
    "activo": ("●", "Tráfico activo", STATUS["good"]),
    "inactivo": ("○", "Sin tráfico reciente", MUTED),
}


def badge(clave: str) -> html.Span:
    icono, etiqueta, color = ESTADOS[clave]
    return html.Span([html.Span(className="dot", style={"background": color}), f"{icono} {etiqueta}"],
                     className="badge")


def clp(v) -> str:
    if v is None:
        return "—"
    return ("−" if v < 0 else "") + "$" + f"{abs(int(v)):,}".replace(",", ".")


def mm(v) -> str:
    if v is None:
        return "—"
    signo = "−" if v < 0 else ""
    return f"{signo}${abs(v) / 1e6:,.0f} M".replace(",", ".")


ETAPAS = {"crudo_bronze": "Recibido<br>(Bronze)", "tras_deduplicacion": "Duplicados",
          "tras_validacion": "Rechazos<br>de calidad", "confirmadas_al_corte": "No<br>confirmadas",
          "notas_credito_aplicadas": "Notas de<br>crédito", "venta_neta": "Venta<br>neta"}
REF_ETAPAS = {"ficha_docente": "Ficha docente", "reproduccion_reglas_pipeline": "Reglas del pipeline sobre XLSX docente",
              "diferencia_vs_ficha": "Diferencia vs ficha"}


def num(v) -> str:
    if v is None:
        return "—"
    return ("−" if v < 0 else "") + f"{abs(int(v)):,}".replace(",", ".")


def tile(k: str, v: str, s="", *, acento: str | None = None, spark: go.Figure | None = None) -> html.Div:
    """Tarjeta KPI. El orden del DOM es (etiqueta, valor, subtítulo); el CSS muestra el valor arriba."""
    hijos = [html.Div(k, className="k"), html.Div(v, className="v"), html.Div(s, className="s")]
    if spark is not None:
        hijos.append(html.Div(dcc.Graph(figure=spark, config={"staticPlot": True, "displayModeBar": False}),
                              className="spark"))
    return html.Div(hijos, className="tile", style={"--acento": acento} if acento else None)


def sparkline(x, y, *, color: str = BLUE, formato: str = ",") -> go.Figure:
    """Mini serie del intervalo: línea de 2 px con área tenue y el último punto marcado."""
    fig = go.Figure(go.Scatter(x=list(x), y=list(y), mode="lines", line=dict(color=color, width=2, shape="spline",
                                                                              smoothing=0.6),
                               fill="tozeroy", fillcolor=color + "22", hoverinfo="skip"))
    if len(y):
        fig.add_scatter(x=[list(x)[-1]], y=[list(y)[-1]], mode="markers", hoverinfo="skip",
                        marker=dict(size=8, color=color, line=dict(color=SURFACE, width=2)))
    fig.update_layout(height=40, margin=dict(l=6, r=6, t=4, b=4), showlegend=False,
                      paper_bgcolor=SURFACE, plot_bgcolor=SURFACE)
    fig.update_xaxes(visible=False)
    fig.update_yaxes(visible=False, rangemode="tozero")
    return fig


def databar(texto: str, frac: float, color: str = BLUE) -> html.Div:
    """Celda con barra de datos (formato condicional): el número manda, la barra acompaña."""
    frac = max(0.0, min(1.0, frac or 0.0))
    return html.Div([html.Div(html.Div(className="bar", style={"width": f"{frac:.0%}", "background": color}),
                              className="track"), html.Span(texto)], className="databar")


def medidores(partes: list[tuple[str, str, float, str, str]]) -> html.Div:
    """Lista de medidores: (nombre, color, fracción 0–1, cifra destacada, detalle)."""
    hijos = []
    for nombre, color, frac, cifra, detalle in partes:
        hijos += [html.Span([html.Span(className="dot", style={"background": color}), f" {nombre}"],
                            className="badge"),
                  html.Div(html.Div(className="fill", style={"width": f"{max(0.0, min(1.0, frac)):.1%}",
                                                             "background": color}), className="track"),
                  html.Span([html.B(cifra), f" · {detalle}"], className="fig")]
    return html.Div(hijos, className="mix")


def base_layout(fig: go.Figure, *, height: int = 320, ytitle: str = "", yformat: str | None = None) -> go.Figure:
    fig.update_layout(
        height=height, margin=dict(l=8, r=8, t=8, b=8), paper_bgcolor=SURFACE, plot_bgcolor=SURFACE,
        font=dict(family="Segoe UI, Inter, system-ui, sans-serif", size=12, color=INK_2),
        hoverlabel=dict(bgcolor=SURFACE, bordercolor=AXIS, font=dict(color=INK)),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0, title=None),
        barcornerradius=4, bargap=0.35,
    )
    fig.update_xaxes(showgrid=False, linecolor=AXIS, tickcolor=AXIS, zeroline=False)
    fig.update_yaxes(gridcolor=GRID, gridwidth=1, zeroline=True, zerolinecolor=AXIS, title=ytitle,
                     tickformat=yformat)
    return fig


def _rango_local(cfg: Config, desde: str, hasta: str) -> list[str] | None:
    """Rango del eje temporal = intervalo elegido (medio minuto de margen para centrar las barras)."""
    try:
        zone = ZoneInfo(cfg.tz)
        lo, hi = (datetime.fromisoformat(x).replace(tzinfo=zone) if datetime.fromisoformat(x).tzinfo is None
                  else datetime.fromisoformat(x).astimezone(zone) for x in (desde, hasta))
    except (TypeError, ValueError):
        return None
    return [(lo - timedelta(seconds=30)).isoformat(), (hi - timedelta(seconds=30)).isoformat()]


def tabla(columnas: list[tuple[str, str, bool]], filas: list[dict]) -> html.Div:
    """columnas: (clave, título, numérica)."""
    head = html.Thead(html.Tr([html.Th(t, className="n" if n else None) for _, t, n in columnas]))
    body = html.Tbody([html.Tr([html.Td(f.get(c), className="n" if n else None) for c, _, n in columnas])
                       for f in filas])
    return html.Div(html.Table([head, body]), className="tabla")


# ====================================================================== páginas
def pagina_comercial(cfg: Config) -> html.Div:
    cortes = q.cortes_publicados(cfg)
    if not cortes:
        return html.Div("No hay publicaciones comerciales. Ejecuta `python -m tnr publish comercial`.", className="card")
    return html.Div([
        html.Div([html.Div([html.Label("Fecha de corte"),
                            dcc.Dropdown(cortes, cortes[0], id="corte", clearable=False, style={"width": 220})])],
                 className="filtros"),
        html.Div(id="kpis-comercial", className="kpis"),
        html.Div([
            html.Div([html.H2("Conciliación de ventas"),
                      html.Div("Escenario ampliado: de las filas recibidas a la venta neta publicada", className="sub"),
                      dcc.Graph(id="cascada", config={"displayModeBar": False}),
                      html.Div(id="referencia")], className="card"),
            html.Div([html.H2("Venta neta por canal y modalidad"),
                      html.Div("Ventas confirmadas al corte, CLP", className="sub"),
                      dcc.Graph(id="canal-modalidad", config={"displayModeBar": False}),
                      html.Div(id="canal-tabla")], className="card"),
        ], className="grid2"),
        html.Div([html.H2("Perfil Cliente 360"),
                  html.Div("Solo se publica customer_id; la identidad queda en relaciones restringidas", className="sub"),
                  dcc.Dropdown(id="cliente", placeholder="Buscar customer_id…", style={"maxWidth": 320}),
                  html.Div(id="perfil", style={"marginTop": 12})], className="card"),
    ])


def pagina_operaciones(cfg: Config) -> html.Div:
    zone = ZoneInfo(cfg.tz)
    ini = datetime.fromisoformat(cfg.sim_inicio).astimezone(zone).strftime("%Y-%m-%dT%H:%M")
    fin = datetime.fromisoformat(cfg.sim_fin).astimezone(zone).strftime("%Y-%m-%dT%H:%M")
    return html.Div([
        dcc.Interval(id="tick", interval=REFRESCO_MS),
        html.Div([
            html.Div([html.Label("Modo de checkout"),
                      dcc.Dropdown({"live": "En vivo", "historical": "Histórico"}, "live", id="modo-web",
                                   clearable=False, style={"width": 160})]),
            html.Div([html.Label(f"Desde (hora local {cfg.tz})"),
                      dcc.Input(id="desde", value=ini, debounce=True, style={"width": 200})],
                     id="filtro-desde", hidden=True),
            html.Div([html.Label("Hasta (excluido)"), dcc.Input(id="hasta", value=fin, debounce=True, style={"width": 200})],
                     id="filtro-hasta", hidden=True),
            html.Div([html.Label("Corte de stock"), dcc.Input(id="corte-stock", value="2025-12-26T12:05",
                                                              debounce=True, style={"width": 200})]),
        ], className="filtros"),
        html.Div(id="estado-web", className="estado"),
        html.Div("Checkout web", className="seccion"),
        html.Div(id="kpis-web", className="kpis"),
        html.Div([
            html.Div([html.H2("Intentos de checkout por minuto"),
                      html.Div("Por dispositivo, checkout_request con código HTTP válido", className="sub"),
                      dcc.Graph(id="intentos", config={"displayModeBar": False})], className="card c8"),
            html.Div([html.H2("Mezcla por dispositivo"),
                      html.Div("Participación en los intentos del intervalo", className="sub"),
                      html.Div(id="mix-dispositivo")], className="card c4"),
        ], className="g12"),
        html.Div([
            html.Div([html.H2("Tasa de error 5xx por minuto"),
                      html.Div("Errores ÷ intentos, sumados entre dispositivos antes de dividir", className="sub"),
                      dcc.Graph(id="tasa", config={"displayModeBar": False})], className="card c6"),
            html.Div([html.H2("Ventanas de checkout"),
                      html.Div("Gold si la ventana está cerrada, Silver si está abierta", className="sub"),
                      html.Div(id="tabla-web")], className="card c6"),
        ], className="g12"),
        html.Div(["Inventario", html.Span(id="estado-stock", className="sub")], className="seccion"),
        html.Div(id="kpis-stock", className="kpis"),
        html.Div([
            html.Div([html.H2("Saldo disponible vs umbral de reposición"),
                      html.Div("Por SKU · ubicación; el trazo marca el umbral", className="sub"),
                      dcc.Graph(id="grafico-stock", config={"displayModeBar": False})], className="card c5"),
            html.Div([html.H2("Stock disponible por SKU y ubicación"),
                      html.Div("Inicial + movimientos = saldo al corte", className="sub"),
                      html.Div(id="tabla-stock")], className="card c7"),
        ], className="g12"),
    ])


# ====================================================================== app
def create_app(cfg: Config | None = None) -> Dash:
    cfg = cfg or Config.from_env()
    app = Dash("tnr-dashboards", title="TNR 360 · Dashboards", suppress_callback_exceptions=True)
    app.index_string = app.index_string.replace("{%css%}", "{%css%}<style>" + CSS + "</style>")
    app.layout = html.Div([
        dcc.Location(id="url"),
        html.Header([html.Div("T", className="logo"), html.H1("TechNova Retail 360"),
                     html.Span(id="crumb", className="crumb")], className="topbar"),
        html.Main(id="pagina", className="wrap"),
        html.Nav(id="nav", className="pagetabs"),
    ])

    @app.callback(Output("pagina", "children"), Output("nav", "children"), Output("crumb", "children"),
                  Input("url", "pathname"))
    def router(path):
        operaciones = (path or "").startswith("/operaciones")
        nav = [dcc.Link("Comercial", href="/comercial", className="" if operaciones else "activo"),
               dcc.Link("Operaciones", href="/operaciones", className="activo" if operaciones else "")]
        crumb = "|  Operaciones · checkout en vivo e inventario" if operaciones else "|  Comercial · ventas al corte"
        return (pagina_operaciones(cfg) if operaciones else pagina_comercial(cfg)), nav, crumb

    # ---------------------------------------------------------------- comercial
    @app.callback(Output("kpis-comercial", "children"), Output("cascada", "figure"), Output("referencia", "children"),
                  Output("canal-modalidad", "figure"), Output("canal-tabla", "children"),
                  Output("cliente", "options"), Input("corte", "value"))
    def comercial(corte):
        k = q.kpis_comerciales(cfg, corte)
        pub = k["publicacion"] or {}
        kpis = [
            tile("Venta neta", mm(k["neto"]), f"Bruto {mm(k['bruto'])}"),
            tile("Ventas confirmadas", num(k["ventas"]), f"Corte {corte}"),
            tile("Notas de crédito aplicadas", mm(k["notas"]), clp(k["notas"])),
            tile("Ventas sin cliente vinculado", num(k["sin_cliente"]),
                 f"{k['neto_sin_cliente'] / k['neto']:.1%} del neto, incluidas en el total" if k["neto"] else ""),
            tile("Publicación", pub.get("version_reglas", "—"), pub.get("publish_id", "")),
        ]
        conc = q.conciliacion(cfg, corte)
        amp = conc[conc["escenario"] == "ampliado"].sort_values("orden")
        montos = amp["monto_clp"].tolist()
        etapas = [ETAPAS.get(e, e) for e in amp["etapa"]]
        y = [montos[0]] + [montos[i] - montos[i - 1] for i in (1, 2, 3)] + [montos[4], montos[5]]
        medidas = ["absolute", "relative", "relative", "relative", "relative", "total"]
        fig = go.Figure(go.Waterfall(
            x=etapas, y=[v / 1e6 for v in y], measure=medidas, cliponaxis=False, connector=dict(line=dict(color=AXIS, width=1)),
            decreasing=dict(marker=dict(color=ORANGE)), increasing=dict(marker=dict(color=BLUE)),
            totals=dict(marker=dict(color=BLUE)),
            text=[mm(v) for v in y], textposition="outside", textfont=dict(color=INK_2),
            customdata=amp[["filas", "descripcion"]].values,
            hovertemplate="<b>%{x}</b><br>%{text}<br>Filas: %{customdata[0]:,}<br>%{customdata[1]}<extra></extra>"))
        base_layout(fig, height=340, yformat=",.0f")
        fig.update_yaxes(range=[0, max(montos) / 1e6 * 1.12], ticksuffix=" M", separatethousands=True)
        fig.update_xaxes(tickangle=0)
        fig.update_layout(separators=",.")
        ref = conc[conc["escenario"] == "referencia_docente"].sort_values("orden")
        referencia = html.Div([
            html.Div("Referencia docente (separada del escenario ampliado)", className="sub",
                     style={"marginTop": 8}),
            tabla([("etapa", "Etapa", False), ("filas", "Filas", True), ("monto", "Monto CLP", True)],
                  [{"etapa": REF_ETAPAS.get(e, e), "filas": num(f), "monto": clp(m)}
                   for e, f, m in ref[["etapa", "filas", "monto_clp"]].values]),
        ])
        cm = q.ventas_canal_modalidad(cfg, corte)
        etiquetas = (cm["canal"] + " · " + cm["modalidad_entrega"].str.replace("_", " ")).tolist()
        bar = go.Figure(go.Bar(
            y=etiquetas, x=cm["neto_clp"] / 1e6, orientation="h", cliponaxis=False, marker=dict(color=BLUE, line=dict(color=SURFACE, width=2)),
            text=[mm(v) for v in cm["neto_clp"]], textposition="outside", textfont=dict(color=INK_2),
            customdata=cm["ventas"], hovertemplate="<b>%{y}</b><br>%{text}<br>%{customdata:,} ventas<extra></extra>"))
        base_layout(bar, height=260, yformat=None)
        bar.update_xaxes(tickformat=",.0f", ticksuffix=" M", gridcolor=GRID, showgrid=True,
                         range=[0, cm["neto_clp"].max() / 1e6 * 1.3])
        bar.update_layout(separators=",.")
        bar.update_yaxes(autorange="reversed", showgrid=False)
        canal_tabla = tabla([("seg", "Canal · modalidad", False), ("ventas", "Ventas", True), ("neto", "Neto CLP", True)],
                            [{"seg": e, "ventas": num(v), "neto": clp(n)}
                             for e, v, n in zip(etiquetas, cm["ventas"], cm["neto_clp"])])
        return kpis, fig, referencia, bar, canal_tabla, q.clientes(cfg, corte)

    @app.callback(Output("perfil", "children"), Input("cliente", "value"), Input("corte", "value"))
    def perfil(customer_id, corte):
        if not customer_id:
            return html.Div("Selecciona un cliente.", className="sub")
        p = q.perfil_cliente(cfg, corte, customer_id)
        if p is None:
            return html.Div("Sin datos para ese cliente en el corte.", className="sub")
        campos = [
            ("customer_id", p["customer_id"]), ("Estado de identidad", p["estado_identidad"]),
            ("Comuna", p["comuna"]), ("Alta", f"{p['fecha_alta']} · {p['canal_alta']}"),
            ("Consentimiento publicidad", p["consentimiento_publicidad"]),
            ("Frecuencia (compras confirmadas)", num(p["frecuencia_compras"])),
            ("Recencia", "—" if p["recencia_dias"] is None else f"{int(p['recencia_dias'])} días "
                                                               f"(última {p['fecha_ultima_compra']})"),
            ("Monto neto", clp(p["monto_neto_clp"])), ("Canal preferido", p["canal_preferido"] or "—"),
            ("Órdenes postventa", f"{num(p['n_ordenes_postventa'])} ({num(p['n_ordenes_abiertas'])} abiertas, "
                                  f"{num(p['n_ordenes_garantia'])} en garantía)"),
            ("Días de resolución promedio", "—" if p["dias_resolucion_promedio"] is None
             else f"{p['dias_resolucion_promedio']:.1f}"),
        ]
        return html.Dl([x for k, v in campos for x in (html.Dt(k), html.Dd(v))])

    # ---------------------------------------------------------------- operaciones
    @app.callback(Output("filtro-desde", "hidden"), Output("filtro-hasta", "hidden"), Input("modo-web", "value"))
    def filtros_historicos(modo):
        ocultar = modo != "historical"
        return ocultar, ocultar

    @app.callback(Output("estado-web", "children"), Output("kpis-web", "children"), Output("intentos", "figure"),
                  Output("tasa", "figure"), Output("tabla-web", "children"), Output("mix-dispositivo", "children"),
                  Input("tick", "n_intervals"), Input("modo-web", "value"), Input("desde", "value"), Input("hasta", "value"))
    def panel_checkout(_n, modo, desde, hasta):
        zone = ZoneInfo(cfg.tz)
        ahora = datetime.now(timezone.utc)
        en_vivo = modo == "live"
        if en_vivo:
            desde, hasta = rango_en_vivo(ahora)
        try:
            c = q.checkout(cfg, desde, hasta)
        except ValueError as exc:
            return str(exc), [], go.Figure(), go.Figure(), None, None
        f = c["filas"]
        estados = f.drop_duplicates("minuto_utc")["estado_ventana"].value_counts().to_dict() if len(f) else {}
        estado = [f"Consultado {ahora.astimezone(zone):%H:%M:%S} · cada {REFRESCO_MS // 1000} s"]
        if en_vivo:
            ultimo = datetime.fromisoformat(c["ultima_recepcion"].replace("Z", "+00:00")) if c["ultima_recepcion"] else None
            activo = ultimo is not None and (ahora - ultimo).total_seconds() <= TRAFICO_RECIENTE_SEG
            estado += [" · ", badge("activo" if activo else "inactivo")]
            if ultimo:
                estado.append(f" · Último checkout recibido {ultimo.astimezone(zone):%H:%M:%S}")
        if estados:
            estado += [" · Ventanas: "] + [x for e, n in estados.items() for x in (badge(e), f" {n}   ")]
        else:
            estado.append(" · Sin datos en el intervalo")
        periodo = "10 minutos, incluye el minuto actual" if en_vivo else f"{desde} → {hasta}"
        g = (f.groupby("minuto_local", as_index=False)[["errores_5xx", "intentos", "sesiones_afectadas",
                                                         "latencia_suma_ms", "latencia_n"]].sum()
             if len(f) else None)
        if g is not None:
            g["tasa"] = g["errores_5xx"] / g["intentos"]
            g["latencia"] = g["latencia_suma_ms"] / g["latencia_n"].where(g["latencia_n"] > 0)
        spark = (lambda col, color=BLUE: sparkline(g["minuto_local"], g[col].fillna(0), color=color)) \
            if g is not None and len(g) > 1 else (lambda *_a, **_k: None)
        tasa = c["tasa_error"]
        acento_tasa = (STATUS["critical"] if tasa is not None and tasa >= 0.10 else
                       STATUS["warning"] if tasa is not None and tasa >= 0.02 else STATUS["good"])
        kpis = [
            tile("Intentos de checkout", num(c["intentos"]), periodo, spark=spark("intentos")),
            tile("Tasa de error 5xx", "—" if tasa is None else f"{tasa:.2%}",
                 f"{num(c['errores_5xx'])} errores / {num(c['intentos'])} intentos", acento=acento_tasa,
                 spark=spark("tasa", acento_tasa)),
            tile("Sesiones afectadas", num(c["sesiones_afectadas"]), "Sesiones únicas con error 5xx",
                 acento=ORANGE, spark=spark("sesiones_afectadas", ORANGE)),
            tile("Latencia promedio", "—" if c["latencia_promedio_ms"] is None else f"{num(round(c['latencia_promedio_ms']))} ms",
                 "suma ÷ recuento de latencias", acento=MUTED, spark=spark("latencia", INK_2)),
        ]
        fig_i, fig_t = go.Figure(), go.Figure()
        filas_tabla, mix = [], html.Div("Sin datos en el intervalo.", className="sub")
        if len(f):
            devs = [d for d in SERIES if d in set(f["dispositivo"])]
            for dev in devs:
                d = f[f["dispositivo"] == dev]
                fig_i.add_bar(x=d["minuto_local"], y=d["intentos"], name=dev, width=45_000,
                              marker=dict(color=SERIES[dev], line=dict(color=SURFACE, width=2)),
                              customdata=d[["errores_5xx", "estado_ventana"]].values,
                              hovertemplate=f"<b>{dev}</b> · %{{x|%H:%M}}<br>%{{y}} intentos · %{{customdata[0]}} errores"
                                            "<br>%{customdata[1]}<extra></extra>")
            por_dev = f.groupby("dispositivo")[["intentos", "errores_5xx"]].sum()
            tot = int(por_dev["intentos"].sum()) or 1
            tasa_dev = {d: por_dev.at[d, "errores_5xx"] / por_dev.at[d, "intentos"] if por_dev.at[d, "intentos"] else 0
                        for d in devs}
            escala = max(tasa_dev.values()) or 1
            mix = html.Div([
                medidores([(d, SERIES[d], por_dev.at[d, "intentos"] / tot, f"{por_dev.at[d, 'intentos'] / tot:.0%}",
                            f"{num(por_dev.at[d, 'intentos'])} intentos") for d in devs]),
                html.H2("Tasa 5xx por dispositivo", style={"marginTop": 20}),
                html.Div("Barra relativa al dispositivo con más errores", className="sub"),
                medidores([(d, SERIES[d], tasa_dev[d] / escala, f"{tasa_dev[d]:.1%}",
                            f"{num(por_dev.at[d, 'errores_5xx'])} errores") for d in devs]),
            ])
            fig_t.add_scatter(x=g["minuto_local"], y=g["tasa"], mode="lines+markers", name="Tasa global",
                              line=dict(color=BLUE, width=2), fill="tozeroy", fillcolor=BLUE + "1f",
                              marker=dict(size=8, color=BLUE, line=dict(color=SURFACE, width=2)),
                              customdata=g[["errores_5xx", "intentos"]].values,
                              hovertemplate="%{x|%H:%M}<br><b>%{y:.2%}</b> · %{customdata[0]}/%{customdata[1]}"
                                            "<extra></extra>")
            max_int, max_tasa = f["intentos"].max() or 1, f["tasa_error"].max() or 1
            for r in f.sort_values("minuto_local", ascending=False).itertuples():
                filas_tabla.append({"min": r.minuto_local.strftime("%d-%m %H:%M"), "dev": r.dispositivo,
                                    "int": databar(num(r.intentos), r.intentos / max_int, SERIES.get(r.dispositivo, BLUE)),
                                    "err": num(r.errores_5xx),
                                    "tasa": databar(f"{r.tasa_error:.2%}", r.tasa_error / max_tasa, STATUS["serious"]),
                                    "ses": num(r.sesiones_afectadas),
                                    "lat": "—" if not r.latencia_n else num(round(r.latencia_suma_ms / r.latencia_n)),
                                    "estado": badge(r.estado_ventana),
                                    "ver": "—" if r.version != r.version or r.version is None else int(r.version),
                                    "fuente": r.fuente})
        rango = _rango_local(cfg, desde, hasta)
        base_layout(fig_i, height=280)
        fig_i.update_layout(barmode="stack", showlegend=True, legend_traceorder="normal")
        fig_i.update_xaxes(tickformat="%H:%M", range=rango, dtick=60_000)
        base_layout(fig_t, height=280, yformat=".0%")
        fig_t.update_layout(showlegend=False)
        fig_t.update_xaxes(tickformat="%H:%M", range=rango, dtick=60_000)
        fig_t.update_yaxes(rangemode="tozero")
        tabla_web = tabla([("min", "Minuto (local)", False), ("dev", "Dispositivo", False), ("int", "Intentos", True),
                           ("err", "Errores 5xx", True), ("tasa", "Tasa", True), ("ses", "Sesiones afect.", True),
                           ("lat", "Latencia ms", True), ("estado", "Ventana", False), ("ver", "Versión", True),
                           ("fuente", "Fuente", False)], filas_tabla)

        return estado, kpis, fig_i, fig_t, tabla_web, mix

    @app.callback(Output("estado-stock", "children"), Output("tabla-stock", "children"),
                  Output("kpis-stock", "children"), Output("grafico-stock", "figure"),
                  Input("tick", "n_intervals"), Input("corte-stock", "value"))
    def panel_stock(_n, corte_stock):
        try:
            s = q.stock(cfg, corte_stock)
        except ValueError as exc:
            return str(exc), None, [], go.Figure()
        registros = s["filas"].to_dict("records") if len(s["filas"]) else []
        claves = ["negativo" if r["incidencia_saldo_negativo"] else ("reposicion" if r["alerta_reposicion"] else "ok")
                  for r in registros]
        max_saldo = max([abs(r["saldo_disponible"]) for r in registros] or [1]) or 1
        filas_stock = []
        for r, clave in zip(registros, claves):
            color = ESTADOS[clave][2]
            filas_stock.append({"sku": r["id_producto"], "ub": r["id_ubicacion"], "ini": num(r["disponible_inicial"]),
                                "mov": f"{int(r['delta_movimientos']):+d}".replace("-", "−") + f" ({int(r['n_movimientos'])})",
                                "saldo": databar(num(r["saldo_disponible"]), abs(r["saldo_disponible"]) / max_saldo,
                                                 BLUE if clave == "ok" else color),
                                "umbral": num(r["umbral_reposicion"]), "estado": badge(clave)})
        estado_stock = [badge(s["estado"]),
                        f"  Corte {corte_stock}" + (f" · versión {s['version']}" if s["version"] else "")
                        + (f" · {len(s['pendientes'])} movimientos sin snapshot" if s["pendientes"] else "")]
        tabla_stock = tabla([("sku", "SKU", False), ("ub", "Ubicación", False), ("ini", "Disponible inicial", True),
                             ("mov", "Movimientos (n)", True), ("saldo", "Saldo disponible", True),
                             ("umbral", "Umbral", True), ("estado", "Estado", False)], filas_stock)
        total = len(registros)
        kpis = [tile("Posiciones SKU · ubicación", num(total),
                     f"{num(sum(r['saldo_disponible'] for r in registros))} unidades disponibles")]
        for clave, texto in (("ok", "Sobre umbral"), ("reposicion", "Bajo umbral de reposición"),
                             ("negativo", "Con saldo negativo")):
            n = claves.count(clave)
            icono, _etq, color = ESTADOS[clave]
            kpis.append(tile(f"{icono} {texto}", num(n), f"{n / total:.0%} de las posiciones" if total else "",
                             acento=color))
        fig = go.Figure()
        if registros:
            etiquetas = [f"{r['id_producto']} · {r['id_ubicacion']}" for r in registros]
            fig.add_bar(y=etiquetas, x=[r["saldo_disponible"] for r in registros], orientation="h", name="Saldo",
                        marker=dict(color=[BLUE if k == "ok" else ESTADOS[k][2] for k in claves],
                                    line=dict(color=SURFACE, width=2)),
                        customdata=[[r["umbral_reposicion"], ESTADOS[k][1]] for r, k in zip(registros, claves)],
                        hovertemplate="<b>%{y}</b><br>Saldo %{x:,}<br>Umbral %{customdata[0]:,}"
                                      "<br>%{customdata[1]}<extra></extra>")
            fig.add_scatter(y=etiquetas, x=[r["umbral_reposicion"] for r in registros], mode="markers",
                            name="Umbral", hoverinfo="skip",
                            marker=dict(symbol="line-ns", size=18, line=dict(color=INK, width=2)))
        base_layout(fig, height=max(220, 28 * len(registros) + 60))
        fig.update_layout(separators=",.", bargap=0.3)
        fig.update_xaxes(showgrid=True, gridcolor=GRID, zeroline=True, zerolinecolor=AXIS)
        fig.update_yaxes(autorange="reversed", showgrid=False, zeroline=False)
        return estado_stock, tabla_stock, kpis, fig

    return app


def serve(cfg: Config | None = None, host: str = "127.0.0.1", port: int = 8050) -> None:
    create_app(cfg).run(host=host, port=port, debug=False)
