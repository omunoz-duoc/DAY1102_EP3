"""Genera el proyecto PBIP reproducible de TechNova Retail Intelligence 360.

No abre Power BI ni modifica los Parquet. La salida es texto PBIP/TMDL/PBIR y puede regenerarse.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
from pathlib import Path


RAIZ = Path(__file__).resolve().parents[1]
ORIGEN_PREDETERMINADO = RAIZ / "simulador" / ".salidas" / "ci-f67" / "powerbi" / "vigente"
SALIDA_PREDETERMINADA = Path(__file__).resolve().parent / "TechNova360"
NOMBRE = "TechNova360"


TABLAS = {
    "fact_ventas": [
        ("id_venta", "string"), ("fecha_key", "int64"), ("producto_key", "string"),
        ("tienda_key", "string"), ("canal_modalidad_key", "string"), ("cliente_key", "string"),
        ("cantidad", "int64"), ("venta_bruta_clp", "int64"), ("notas_clp", "int64"),
        ("venta_neta_clp", "int64"), ("costo_clp", "int64"), ("margen_clp", "int64"),
        ("origen_datos", "string"), ("comparable_yoy", "int64"),
    ],
    "dim_fecha": [
        ("fecha_key", "int64"), ("fecha", "string"), ("anio", "int64"), ("mes", "int64"),
        ("dia", "int64"), ("dia_semana", "int64"), ("nombre_dia", "string"),
        ("semana_iso", "int64"), ("mes_dia", "string"), ("cobertura_datos", "string"),
        ("comparable_yoy", "int64"), ("evento_id", "string"), ("evento_familia", "string"),
        ("evento_tipo", "string"), ("evento_nombre", "string"),
    ],
    "dim_producto": [("producto_key", "string"), ("nombre_producto", "string"),
                     ("categoria", "string"), ("subcategoria", "string")],
    "dim_tienda": [("tienda_key", "string"), ("etiqueta", "string"), ("tipo", "string"),
                   ("comuna_candidata", "string"), ("cut_candidato", "string"),
                   ("region_candidata", "string"), ("estado_ubicacion", "string")],
    "dim_canal_modalidad": [("canal_modalidad_key", "string"), ("canal", "string"),
                            ("modalidad", "string")],
    "dim_cliente": [("cliente_key", "string"), ("es_anonimo", "int64"),
                    ("atributos_al_corte", "string"), ("origen_identidad", "string"),
                    ("calidad_identidad", "string"), ("elegible_rfm", "double"),
                    ("es_comprador", "double"), ("recurrente", "double"),
                    ("activo_12m", "double"), ("segmento", "string"), ("r_score", "double"),
                    ("f_score", "double"), ("m_score", "double"), ("fm_score", "double"),
                    ("consentimiento_publicidad", "string"), ("contactable", "double"),
                    ("cohorte_primera_compra", "string"), ("comuna", "string"),
                    ("region", "string"), ("digital_2025_eventos", "double")],
    "kpi": [("kpi", "string"), ("periodo", "string"), ("valor", "double"),
            ("unidad", "string"), ("aditiva", "int64"), ("formula", "string"),
            ("grano", "string"), ("filtros", "string"), ("ventana", "string"),
            ("denominador", "string"), ("exclusiones", "string")],
    "comparacion": [("tipo", "string"), ("clave", "string"), ("dias_2025", "int64"),
                    ("dias_2026", "int64"), ("ventas_2025", "int64"), ("ventas_2026", "int64"),
                    ("bruto_2025", "int64"), ("bruto_2026", "int64"), ("neto_2025", "int64"),
                    ("neto_2026", "int64"), ("clientes_2025", "int64"),
                    ("clientes_2026", "int64"), ("var_neto", "double")],
    "oportunidad": [("oportunidad_id", "string"), ("regla", "string"),
                    ("version_regla", "string"), ("tipo", "string"),
                    ("c360_publish_id", "string"), ("entidad_tipo", "string"),
                    ("entidad_id", "string"), ("evidencia", "string"),
                    ("accion_sugerida", "string"), ("prioridad", "string"),
                    ("prioridad_motivo", "string"), ("estado", "string"),
                    ("restricciones", "string"), ("consentimiento", "string"),
                    ("fecha_generacion", "string"),
                    ("evento_familia", "string"), ("categoria_evento", "string"),
                    ("indice_2025", "double"), ("indice_2026", "double"),
                    ("cobertura_2025", "int64"), ("cobertura_2026", "int64"),
                    ("umbral_evento", "double"), ("restriccion_breve", "string")],
}

MEDIDAS = {
    "Ventas confirmadas": ("DISTINCTCOUNT(fact_ventas[id_venta])", "#,0"),
    "Venta Neta": ("SUM(fact_ventas[venta_neta_clp])", "[$-es-CL]$ #,0"),
    "Venta Bruta": ("SUM(fact_ventas[venta_bruta_clp])", "[$-es-CL]$ #,0"),
    "Notas": ("SUM(fact_ventas[notas_clp])", "[$-es-CL]$ #,0"),
    "Costo": ("SUM(fact_ventas[costo_clp])", "[$-es-CL]$ #,0"),
    "Margen": ("SUM(fact_ventas[margen_clp])", "[$-es-CL]$ #,0"),
    "Margen %": ("DIVIDE([Margen], [Venta Neta])", "0.00%"),
    "Venta Neta MM": ("DIVIDE([Venta Neta], 1000000)", "[$-es-CL]$ #,0 \"MM CLP\""),
    "Venta Neta mil MM": ("DIVIDE([Venta Neta], 1000000000)", "[$-es-CL]$ #,0.0 \"mil MM CLP\""),
    "Ticket promedio": ("DIVIDE([Venta Neta], [Ventas confirmadas])", "[$-es-CL]$ #,0"),
    "Venta identificada": ("CALCULATE([Venta Neta], fact_ventas[cliente_key] <> \"ANONIMO\")", "[$-es-CL]$ #,0"),
    "Venta anónima": ("CALCULATE([Venta Neta], fact_ventas[cliente_key] = \"ANONIMO\")", "[$-es-CL]$ #,0"),
    "Cobertura de identidad %": ("DIVIDE([Venta identificada], [Venta Neta])", "0.00%"),
    "Neto Comparable": ("CALCULATE([Venta Neta], dim_fecha[comparable_yoy] = 1)", "[$-es-CL]$ #,0"),
    "Neto Comparable 2025": ("CALCULATE([Neto Comparable], dim_fecha[anio] = 2025)", "[$-es-CL]$ #,0"),
    "Neto Comparable 2026": ("CALCULATE([Neto Comparable], dim_fecha[anio] = 2026)", "[$-es-CL]$ #,0"),
    "Neto Comparable MM 2025": ("DIVIDE([Neto Comparable 2025], 1000000)", "[$-es-CL]$ #,0 \"MM CLP\""),
    "Neto Comparable MM 2026": ("DIVIDE([Neto Comparable 2026], 1000000)", "[$-es-CL]$ #,0 \"MM CLP\""),
    "Var. Interanual": ("DIVIDE([Neto Comparable 2026], [Neto Comparable 2025]) - 1", "0.00%"),
    "Identidades maestras": ("CALCULATE(DISTINCTCOUNT(dim_cliente[cliente_key]), dim_cliente[es_anonimo] = 0)", "#,0"),
    "Compradores": ("CALCULATE(COUNTROWS(dim_cliente), dim_cliente[es_comprador] = 1)", "#,0"),
    "Clientes activos 12m": ("CALCULATE(COUNTROWS(dim_cliente), dim_cliente[activo_12m] = 1, dim_cliente[es_anonimo] = 0)", "#,0"),
    "Clientes contactables": ("CALCULATE(COUNTROWS(dim_cliente), dim_cliente[contactable] = 1)", "#,0"),
    "Clientes recurrentes": ("CALCULATE(COUNTROWS(dim_cliente), dim_cliente[recurrente] = 1)", "#,0"),
    "Cobertura CRM %": ("DIVIDE(CALCULATE(COUNTROWS(dim_cliente), NOT ISBLANK(dim_cliente[consentimiento_publicidad])), [Identidades maestras])", "0.00%"),
    "Clientes con territorio": ("CALCULATE(COUNTROWS(dim_cliente), NOT ISBLANK(dim_cliente[comuna]), dim_cliente[es_anonimo] = 0)", "#,0"),
    "Clientes sin territorio": ("[Identidades maestras] - [Clientes con territorio]", "#,0"),
    "Comunas representadas": ("CALCULATE(DISTINCTCOUNT(dim_cliente[comuna]), dim_cliente[es_anonimo] = 0, NOT ISBLANK(dim_cliente[comuna]))", "#,0"),
    "Ubicaciones comerciales": ("CALCULATE(COUNTROWS(dim_tienda), dim_tienda[tipo] <> \"logistica\", dim_tienda[tienda_key] <> \"-1\")", "#,0"),
    "Clientes por segmento": ("CALCULATE(DISTINCTCOUNT(dim_cliente[cliente_key]), dim_cliente[es_anonimo] = 0)", "#,0"),
    "Clientes por recencia": ("CALCULATE(DISTINCTCOUNT(dim_cliente[cliente_key]), dim_cliente[es_anonimo] = 0, KEEPFILTERS(NOT ISBLANK(dim_cliente[r_score])))", "#,0"),
    "Clientes por consentimiento": ("CALCULATE(DISTINCTCOUNT(dim_cliente[cliente_key]), dim_cliente[es_anonimo] = 0)", "#,0"),
    "Clientes por comuna": ("CALCULATE(DISTINCTCOUNT(dim_cliente[cliente_key]), dim_cliente[es_anonimo] = 0, KEEPFILTERS(NOT ISBLANK(dim_cliente[comuna])))", "#,0"),
    "Oportunidades por regla": ("COUNTROWS(oportunidad)", "#,0"),
    "Oportunidades por estado": ("COUNTROWS(oportunidad)", "#,0"),
    "Oportunidades contactables": ("CALCULATE(DISTINCTCOUNT(oportunidad[entidad_id]), oportunidad[estado] = \"contactable\", oportunidad[entidad_tipo] = \"cliente\")", "#,0"),
    "Reactivación contactable": ("CALCULATE(COUNTROWS(oportunidad), oportunidad[regla] = \"A\", oportunidad[estado] = \"contactable\")", "#,0"),
    "Retención contactable": ("CALCULATE(COUNTROWS(oportunidad), oportunidad[regla] = \"B\", oportunidad[estado] = \"contactable\")", "#,0"),
    "Clientes análisis interno": ("CALCULATE(DISTINCTCOUNT(oportunidad[entidad_id]), oportunidad[regla] = \"B\", oportunidad[estado] = \"analisis_interno\", oportunidad[entidad_tipo] = \"cliente\")", "#,0"),
    "Combinaciones exploratorias": ("CALCULATE(COUNTROWS(oportunidad), oportunidad[regla] = \"D\", oportunidad[estado] = \"analisis_interno\", oportunidad[entidad_tipo] = \"categoria_evento\")", "#,0"),
    "Combinaciones evidencia insuficiente": ("CALCULATE(COUNTROWS(oportunidad), oportunidad[regla] = \"D\", oportunidad[estado] = \"evidencia_insuficiente\", oportunidad[entidad_tipo] = \"categoria_evento\")", "#,0"),
}

RELACIONES = [
    ("fecha_key", "dim_fecha", "fecha_key"), ("producto_key", "dim_producto", "producto_key"),
    ("tienda_key", "dim_tienda", "tienda_key"),
    ("canal_modalidad_key", "dim_canal_modalidad", "canal_modalidad_key"),
    ("cliente_key", "dim_cliente", "cliente_key"),
]

PAGINAS = [
    ("Resumen ejecutivo", ["Venta Neta mil MM", "Margen %", "Var. Interanual", "Clientes activos 12m"]),
    ("Cliente 360", ["Identidades maestras", "Compradores", "Clientes recurrentes", "Clientes contactables"]),
    ("Inteligencia territorial", ["Ubicaciones comerciales", "Clientes con territorio", "Clientes sin territorio", "Comunas representadas"]),
    ("Eventos y estacionalidad", ["Neto Comparable 2025", "Neto Comparable 2026", "Combinaciones exploratorias", "Combinaciones evidencia insuficiente"]),
    ("Centro de oportunidades", ["Oportunidades contactables", "Reactivación contactable", "Retención contactable", "Clientes análisis interno"]),
]

SUBTITULOS = {
    "Resumen ejecutivo": "Desempeño comercial y evolución del negocio",
    "Cliente 360": "Conocimiento, comportamiento y segmentación de clientes",
    "Inteligencia territorial": "Distribución comercial y cobertura geográfica",
    "Eventos y estacionalidad": "Patrones temporales y oportunidades de planificación comercial",
    "Centro de oportunidades": "Acciones comerciales basadas en evidencia y elegibilidad",
}

ETIQUETAS_TARJETA = {
    "Venta Neta mil MM": "Ventas netas",
    "Margen %": "Margen comercial",
    "Var. Interanual": "Crecimiento comparable",
    "Clientes activos 12m": "Clientes activos · 12 meses",
    "Neto Comparable 2025": "Venta comparable · 2025",
    "Neto Comparable 2026": "Venta comparable · 2026",
    "Combinaciones exploratorias": "Combinaciones exploratorias",
    "Combinaciones evidencia insuficiente": "Evidencia insuficiente",
    "Oportunidades contactables": "Clientes con oportunidad",
    "Reactivación contactable": "Reactivación contactable",
    "Retención contactable": "Retención contactable",
    "Clientes análisis interno": "Clientes · análisis interno",
}

NAVEGACION = [
    ("Resumen ejecutivo", "Resumen ejecutivo"),
    ("Cliente 360", "Cliente 360"),
    ("Territorio", "Inteligencia territorial"),
    ("Eventos", "Eventos y estacionalidad"),
    ("Oportunidades", "Centro de oportunidades"),
]


def escribir_json(ruta: Path, contenido: object) -> None:
    ruta.parent.mkdir(parents=True, exist_ok=True)
    ruta.write_text(json.dumps(contenido, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def id_estable(texto: str, largo: int = 20) -> str:
    return hashlib.sha256(texto.encode("utf-8")).hexdigest()[:largo]


def nombre_tmdl(nombre: str) -> str:
    return "'" + nombre.replace("'", "''") + "'"


def generar_tabla(nombre: str, columnas: list[tuple[str, str]]) -> str:
    lineas = [f"table {nombre_tmdl(nombre)}", "\tlineageTag: " + id_estable("tabla:" + nombre, 32)]
    if nombre == "fact_ventas":
        for medida, (dax, formato) in MEDIDAS.items():
            lineas += ["", f"\tmeasure {nombre_tmdl(medida)} = {dax}", f"\t\tformatString: {formato}",
                       "\t\tlineageTag: " + id_estable("medida:" + medida, 32)]
    for columna, tipo in columnas:
        agregacion = "none" if tipo == "string" or columna.endswith("_key") else "sum"
        lineas += ["", f"\tcolumn {nombre_tmdl(columna)}", f"\t\tdataType: {tipo}",
                   f"\t\tsummarizeBy: {agregacion}", f"\t\tsourceColumn: {columna}",
                   "\t\tlineageTag: " + id_estable(f"columna:{nombre}:{columna}", 32),
                   "", "\t\tannotation SummarizationSetBy = Automatic"]
    if nombre == "oportunidad":
        consulta = (
            "let\n"
            f'    Ruta = RutaParquet & "\\\\{nombre}.parquet",\n'
            "    Fuente = Parquet.Document(File.Contents(Ruta), [Compression=null, LegacyColumnNameEncoding=false, MaxDepth=null]),\n"
            "    ConJson = Table.AddColumn(Fuente, \"_evidencia_json\", each try Json.Document([evidencia]) otherwise null, type nullable record),\n"
            "    ConFamilia = Table.AddColumn(ConJson, \"evento_familia\", each try Text.From(Record.FieldOrDefault([_evidencia_json], \"familia\", null)) otherwise null, type nullable text),\n"
            "    ConCategoria = Table.AddColumn(ConFamilia, \"categoria_evento\", each try Text.From(Record.FieldOrDefault([_evidencia_json], \"categoria\", null)) otherwise null, type nullable text),\n"
            "    ConIndice2025 = Table.AddColumn(ConCategoria, \"indice_2025\", each try Number.From(Record.FieldOrDefault(Record.FieldOrDefault([_evidencia_json], \"2025\", []), \"indice\", null)) otherwise null, type nullable number),\n"
            "    ConIndice2026 = Table.AddColumn(ConIndice2025, \"indice_2026\", each try Number.From(Record.FieldOrDefault(Record.FieldOrDefault([_evidencia_json], \"2026\", []), \"indice\", null)) otherwise null, type nullable number),\n"
            "    ConCobertura2025 = Table.AddColumn(ConIndice2026, \"cobertura_2025\", each try Int64.From(Record.FieldOrDefault(Record.FieldOrDefault([_evidencia_json], \"2025\", []), \"dias_cubiertos\", null)) otherwise null, Int64.Type),\n"
            "    ConCobertura2026 = Table.AddColumn(ConCobertura2025, \"cobertura_2026\", each try Int64.From(Record.FieldOrDefault(Record.FieldOrDefault([_evidencia_json], \"2026\", []), \"dias_cubiertos\", null)) otherwise null, Int64.Type),\n"
            "    ConUmbral = Table.AddColumn(ConCobertura2026, \"umbral_evento\", each try Number.From(Record.FieldOrDefault([_evidencia_json], \"umbral\", null)) otherwise null, type nullable number),\n"
            "    ConRestriccion = Table.AddColumn(ConUmbral, \"restriccion_breve\", each if [restricciones] = null then null else Text.Start([restricciones], 92), type nullable text),\n"
            "    Resultado = Table.RemoveColumns(ConRestriccion, {\"_evidencia_json\"})\n"
            "in\n"
            "    Resultado"
        )
    else:
        consulta = (
            "let\n"
            f'    Ruta = RutaParquet & "\\\\{nombre}.parquet",\n'
            "    Fuente = Parquet.Document(File.Contents(Ruta), [Compression=null, LegacyColumnNameEncoding=false, MaxDepth=null])\n"
            "in\n"
            "    Fuente"
        )
    lineas += ["", f"\tpartition {nombre_tmdl(nombre)} = m", "\t\tmode: import", "\t\tsource =", *["\t\t\t" + l for l in consulta.splitlines()]]
    return "\n".join(lineas) + "\n"


def campo_medida(medida: str) -> dict:
    return {"Measure": {"Expression": {"SourceRef": {"Entity": "fact_ventas"}}, "Property": medida}}


def campo_columna(tabla: str, columna: str) -> dict:
    return {"Column": {"Expression": {"SourceRef": {"Entity": tabla}}, "Property": columna}}


def literal(valor: str) -> dict:
    return {"expr": {"Literal": {"Value": valor}}}


def color(hexadecimal: str) -> dict:
    return {"solid": {"color": literal(f"'{hexadecimal}'")}}


def contenedor(titulo: str | None = None, fondo: str = "#FFFFFF") -> dict:
    objetos = {
        "background": [{"properties": {"show": literal("true"), "color": color(fondo),
                                           "transparency": literal("0D")}}],
        "border": [{"properties": {"show": literal("true"), "color": color("#E7E3ED"),
                                       "radius": literal("12D"), "width": literal("1D")}}],
        "padding": [{"properties": {"top": literal("14D"), "bottom": literal("12D"),
                                        "left": literal("16D"), "right": literal("16D")}}],
        "visualHeader": [{"properties": {"show": literal("false")}}],
    }
    if titulo:
        objetos["title"] = [{"properties": {
            "show": literal("true"), "text": literal(f"'{titulo}'"),
            "fontSize": literal("14D"), "fontFamily": literal("'Segoe UI Semibold'"),
            "fontColor": color("#24212D"), "alignment": literal("'left'")
        }}]
    return objetos


def texto(nombre: str, contenido: str, x: int, y: int, w: int, h: int,
          tamano: int, color_texto: str = "#24212D", negrita: bool = False,
          z: int = 3000) -> dict:
    estilo = {"fontFamily": "Segoe UI Semibold" if negrita else "Segoe UI",
              "fontSize": f"{tamano}pt", "color": color_texto}
    if negrita:
        estilo["fontWeight"] = "bold"
    return {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.9.0/schema.json",
        "name": nombre,
        "position": {"x": x, "y": y, "z": z, "height": h, "width": w, "tabOrder": z},
        "visual": {"visualType": "textbox", "objects": {"general": [{"properties": {
            "paragraphs": [{"textRuns": [{"value": contenido, "textStyle": estilo}],
                            "horizontalTextAlignment": "left"}]
        }}]}, "visualContainerObjects": {
            "background": [{"properties": {"show": literal("false")}}],
            "border": [{"properties": {"show": literal("false")}}],
            "padding": [{"properties": {"top": literal("0D"), "bottom": literal("0D"),
                                            "left": literal("0D"), "right": literal("0D")}}]
        }}
    }


def forma(nombre: str, x: int, y: int, w: int, h: int, relleno: str,
          radio: int = 0, z: int = 10) -> dict:
    return {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.9.0/schema.json",
        "name": nombre,
        "position": {"x": x, "y": y, "z": z, "height": h, "width": w, "tabOrder": z},
        "visual": {"visualType": "shape", "objects": {
            "shape": [{"properties": {"tileShape": literal("'rectangleRounded'"),
                                          "roundEdge": literal(f"{radio}L")}}],
            "fill": [{"properties": {"fillColor": color(relleno), "transparency": literal("0D")},
                      "selector": {"id": "default"}}],
            "outline": [{"properties": {"show": literal("false")}, "selector": {"id": "default"}}]
        }, "visualContainerObjects": {
            "background": [{"properties": {"show": literal("false")}}],
            "border": [{"properties": {"show": literal("false")}}],
            "padding": [{"properties": {"top": literal("0D"), "bottom": literal("0D"),
                                            "left": literal("0D"), "right": literal("0D")}}]
        }}
    }


def boton_navegacion(nombre: str, etiqueta: str, pagina: str, activo: bool,
                     x: int, y: int, w: int = 174, h: int = 48) -> dict:
    relleno = "#EDE6FA" if activo else "#FFFFFF"
    texto_color = "#6945B5" if activo else "#777180"
    return {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.9.0/schema.json",
        "name": nombre,
        "position": {"x": x, "y": y, "z": 3200 + y, "height": h, "width": w,
                     "tabOrder": 3200 + y},
        "visual": {"visualType": "actionButton", "objects": {
            "text": [
                {"properties": {"show": literal("true")}},
                {"properties": {"text": literal(f"'{etiqueta}'"), "fontSize": literal("11D"),
                                  "fontColor": color(texto_color),
                                  "horizontalAlignment": literal("'left'")},
                 "selector": {"id": "default"}}
            ],
            "icon": [
                {"properties": {"show": literal("false")}},
                {"properties": {"shapeType": literal("'rightArrow'"),
                                  "placement": literal("'left'")}, "selector": {"id": "default"}}
            ],
            "fill": [
                {"properties": {"show": literal("true")}},
                {"properties": {"fillColor": color(relleno)}, "selector": {"id": "default"}}
            ],
            "outline": [{"properties": {"show": literal("false")}}],
            "shape": [
                {"properties": {"tileShape": literal("'rectangleRounded'"),
                                  "roundEdge": literal("10L")}},
                {"properties": {"tileShape": literal("'rectangleRounded'")},
                 "selector": {"id": "default"}}
            ]
        }, "visualContainerObjects": {
            "background": [{"properties": {"show": literal("false")}}],
            "border": [{"properties": {"show": literal("false")}}],
            "visualLink": [{"properties": {"show": literal("true"),
                                               "type": literal("'PageNavigation'"),
                                               "pageName": literal(f"'{pagina}'")}}]
        }, "drillFilterOtherVisuals": True},
        "howCreated": "InsertVisualButton"
    }


def visual(nombre: str, tipo: str, x: int, y: int, w: int, h: int,
           roles: dict[str, list[tuple]], titulo: str | None = None,
           ordenar_por: dict | None = None, leyenda: bool = True,
           filtros: list[tuple[str, str, str]] | None = None) -> dict:
    estado = {}
    for rol, campos in roles.items():
        proyecciones = []
        for especificacion in campos:
            campo, ref = especificacion[:2]
            alias = especificacion[2] if len(especificacion) > 2 else ref.split(".")[-1]
            proyecciones.append({"field": campo, "queryRef": ref, "nativeQueryRef": alias})
        estado[rol] = {"projections": proyecciones}
    consulta = {"queryState": estado}
    if ordenar_por is not None:
        consulta["sortDefinition"] = {"sort": [{"field": ordenar_por,
                                                  "direction": "Descending"}],
                                       "isDefaultSort": False}
    objetos = {
        "legend": [{"properties": {"show": literal("true" if leyenda else "false"),
                                       "position": literal("'Top'")}}],
        "categoryAxis": [{"properties": {"fontSize": literal("10D"),
                                             "labelColor": color("#777180"),
                                             "gridlineShow": literal("false")}}],
        "valueAxis": [{"properties": {"fontSize": literal("10D"),
                                          "labelColor": color("#777180"),
                                          "gridlineShow": literal("true"),
                                          "gridlineColor": color("#E7E3ED"),
                                          "gridlineStyle": literal("'dotted'")}}],
        "labels": [{"properties": {"show": literal("false"),
                                       "color": color("#24212D"),
                                       "fontSize": literal("10D")}}]
    }
    resultado = {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.9.0/schema.json",
        "name": nombre,
        "position": {"x": x, "y": y, "z": 1000 + y + x, "height": h, "width": w,
                     "tabOrder": 1000 + y + x},
        "visual": {"visualType": tipo, "query": consulta, "objects": objetos,
                   "visualContainerObjects": contenedor(titulo), "drillFilterOtherVisuals": True},
    }
    if filtros:
        definiciones = []
        for tabla, columna, valor in filtros:
            alias = id_estable(f"alias:{tabla}", 6)
            definiciones.append({
                "name": "Filter" + id_estable(f"{nombre}:{tabla}:{columna}:{valor}", 24),
                "field": campo_columna(tabla, columna),
                "type": "Categorical",
                "filter": {
                    "Version": 2,
                    "From": [{"Name": alias, "Entity": tabla, "Type": 0}],
                    "Where": [{"Condition": {"In": {
                        "Expressions": [{"Column": {
                            "Expression": {"SourceRef": {"Source": alias}},
                            "Property": columna
                        }}],
                        "Values": [[{"Literal": {"Value": f"'{valor}'"}}]]
                    }}}]
                },
                "howCreated": "User",
                "isHiddenInViewMode": True,
                "isLockedInViewMode": True
            })
        resultado["filterConfig"] = {"filters": definiciones}
    return resultado


def generar(args: argparse.Namespace) -> Path:
    origen = args.origen.resolve()
    salida = args.salida.resolve()
    faltantes = [f"{t}.parquet" for t in TABLAS if not (origen / f"{t}.parquet").is_file()]
    if faltantes:
        raise SystemExit("Faltan archivos de consumo: " + ", ".join(faltantes))
    if salida.exists():
        shutil.rmtree(salida)
    modelo = salida / f"{NOMBRE}.SemanticModel"
    informe = salida / f"{NOMBRE}.Report"

    escribir_json(salida / f"{NOMBRE}.pbip", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/pbip/pbipProperties/1.0.0/schema.json",
        "version": "1.0", "artifacts": [{"report": {"path": f"{NOMBRE}.Report"}}]
    })
    escribir_json(modelo / "definition.pbism", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/semanticModel/definitionProperties/1.0.0/schema.json",
        "version": "4.0", "settings": {}
    })
    definicion = modelo / "definition"
    (definicion / "tables").mkdir(parents=True, exist_ok=True)
    (definicion / "database.tmdl").write_text(
        "database TechNova360\n\tcompatibilityLevel: 1601\n", encoding="utf-8")
    (definicion / "model.tmdl").write_text(
        "model Model\n\tculture: es-CL\n\tdefaultPowerBIDataSourceVersion: powerBI_V3\n"
        "\tsourceQueryCulture: es-CL\n\tdataAccessOptions\n\t\tlegacyRedirects\n\t\treturnErrorValuesAsNull\n",
        encoding="utf-8")
    ruta_m = str(origen).replace('"', '""')
    (definicion / "expressions.tmdl").write_text(
        f'expression RutaParquet = "{ruta_m}" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]\n'
        "\tlineageTag: " + id_estable("parametro:ruta", 32) + "\n", encoding="utf-8")
    for tabla, columnas in TABLAS.items():
        (definicion / "tables" / f"{tabla}.tmdl").write_text(generar_tabla(tabla, columnas), encoding="utf-8")
    relaciones = []
    for columna_fact, tabla_dim, columna_dim in RELACIONES:
        rid = id_estable(f"rel:{columna_fact}:{tabla_dim}", 32)
        relaciones += [f"relationship {rid}", f"\tfromColumn: fact_ventas.{nombre_tmdl(columna_fact)}",
                       f"\ttoColumn: {tabla_dim}.{nombre_tmdl(columna_dim)}", ""]
    (definicion / "relationships.tmdl").write_text("\n".join(relaciones), encoding="utf-8")

    escribir_json(informe / "definition.pbir", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json",
        "version": "4.0", "datasetReference": {"byPath": {"path": f"../{NOMBRE}.SemanticModel"}}
    })
    repdef = informe / "definition"
    escribir_json(repdef / "version.json", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/versionMetadata/1.0.0/schema.json",
        "version": "2.0.0"
    })
    escribir_json(repdef / "report.json", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/3.3.0/schema.json",
        "themeCollection": {
            "baseTheme": {
                "name": "CY24SU10",
                "reportVersionAtImport": {"visual": "2.9.0", "page": "2.1.0", "report": "3.3.0"},
                "type": "SharedResources"
            },
            "customTheme": {
                "name": "TechNova_Theme.json",
                "reportVersionAtImport": {"visual": "2.9.0", "page": "2.1.0", "report": "3.3.0"},
                "type": "RegisteredResources"
            }
        },
        "resourcePackages": [{"name": "RegisteredResources", "type": "RegisteredResources",
                              "items": [{"name": "TechNova_Theme.json", "path": "TechNova_Theme.json",
                                         "type": "CustomTheme"}]}],
        "settings": {"useStylableVisualContainerHeader": True, "exportDataMode": "AllowSummarized"}
    })
    tema_destino = informe / "StaticResources" / "RegisteredResources" / "TechNova_Theme.json"
    tema_destino.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(Path(__file__).with_name("TechNova_Theme.json"), tema_destino)

    ids_pagina = {titulo: "ReportSection" + id_estable("pagina:" + titulo, 24)
                  for titulo, _ in PAGINAS}
    orden = [ids_pagina[titulo] for titulo, _ in PAGINAS]
    for indice, (titulo, tarjetas) in enumerate(PAGINAS, 1):
        pid = ids_pagina[titulo]
        pagina = repdef / "pages" / pid
        escribir_json(pagina / "page.json", {
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/2.1.0/schema.json",
            "name": pid, "displayName": titulo, "displayOption": "FitToPage", "height": 900, "width": 1600
        })

        def guardar(clave: str, contenido: dict) -> None:
            vid = contenido["name"]
            escribir_json(pagina / "visuals" / vid / "visual.json", contenido)

        guardar("fondo_lateral", forma(id_estable(f"{titulo}:fondo_lateral"), 0, 0, 210, 900,
                                        "#FFFFFF", z=5))
        guardar("marca", texto(id_estable(f"{titulo}:marca"), "technova.", 28, 34, 155, 34,
                                20, "#24212D", True))
        guardar("producto", texto(id_estable(f"{titulo}:producto"), "RETAIL INTELLIGENCE 360",
                                   28, 72, 160, 22, 8, "#8A8391", True))
        guardar("menu", texto(id_estable(f"{titulo}:menu"), "NAVEGACIÓN", 28, 122, 150, 18,
                               8, "#A09BAA", True))
        for n, (etiqueta, destino) in enumerate(NAVEGACION):
            guardar(f"nav_{n}", boton_navegacion(
                id_estable(f"{titulo}:nav:{destino}"), etiqueta, ids_pagina[destino],
                destino == titulo, 18, 148 + n * 58))
        guardar("nota_sintetica", texto(
            id_estable(f"{titulo}:nota_sintetica"),
            "DATOS COMERCIALES 2026\nSINTÉTICOS · GOLD",
            28, 795, 160, 42, 8, "#8A8391", True))
        guardar("titulo", texto(id_estable(f"{titulo}:titulo"), titulo, 238, 30, 920, 42,
                                27, "#24212D", True))
        guardar("subtitulo", texto(id_estable(f"{titulo}:subtitulo"), SUBTITULOS[titulo],
                                   238, 76, 980, 26, 12, "#777180"))
        guardar("sello", texto(id_estable(f"{titulo}:sello"), "MODELO GOLD · VISTA EJECUTIVA",
                               1270, 44, 300, 24, 9, "#6945B5", True))

        for i, medida in enumerate(tarjetas):
            vid = id_estable(f"{titulo}:tarjeta:{medida}")
            guardar(f"tarjeta_{i}", visual(
                vid, "card", 238 + i * 323, 126, 303, 128,
                {"Values": [(campo_medida(medida), f"fact_ventas.{medida}",
                              ETIQUETAS_TARJETA.get(medida, medida))]},
                ETIQUETAS_TARJETA.get(medida, medida), leyenda=False))

        if indice == 1:
            specs = [
                ("lineChart", 238, 282, 870, 278,
                 {"Category": [(campo_columna("dim_fecha", "mes"), "dim_fecha.mes", "Mes")],
                  "Y": [(campo_medida("Neto Comparable MM 2025"), "fact_ventas.Neto Comparable MM 2025", "2025"),
                        (campo_medida("Neto Comparable MM 2026"), "fact_ventas.Neto Comparable MM 2026", "2026")]},
                 "Evolución mensual comparable · MM CLP · 308 días por año", None, True, None),
                ("barChart", 1128, 282, 442, 278,
                 {"Category": [(campo_columna("dim_producto", "categoria"), "dim_producto.categoria", "Categoría")],
                  "Y": [(campo_medida("Venta Neta"), "fact_ventas.Venta Neta", "Venta neta")]},
                 "Ventas por categoría", campo_medida("Venta Neta"), False, None),
                ("donutChart", 238, 586, 420, 270,
                 {"Category": [(campo_columna("dim_canal_modalidad", "canal"), "dim_canal_modalidad.canal", "Canal")],
                  "Y": [(campo_medida("Venta Neta"), "fact_ventas.Venta Neta", "Venta neta")]},
                 "Mix de venta por canal", None, True, None),
                ("barChart", 678, 586, 892, 270,
                 {"Category": [(campo_columna("oportunidad", "estado"), "oportunidad.estado", "Elegibilidad")],
                  "Y": [(campo_medida("Oportunidades por estado"), "fact_ventas.Oportunidades por estado", "Oportunidades")]},
                 "Oportunidades por elegibilidad", campo_medida("Oportunidades por estado"), False, None),
            ]
        elif indice == 2:
            specs = [
                ("barChart", 238, 282, 650, 278,
                 {"Category": [(campo_columna("dim_cliente", "segmento"), "dim_cliente.segmento", "Segmento RFM")],
                  "Y": [(campo_medida("Clientes por segmento"), "fact_ventas.Clientes por segmento", "Clientes")]},
                 "Distribución de clientes por segmento RFM", campo_medida("Clientes por segmento"), False, None),
                ("donutChart", 908, 282, 662, 278,
                 {"Category": [(campo_columna("dim_cliente", "consentimiento_publicidad"), "dim_cliente.consentimiento_publicidad", "Consentimiento")],
                  "Y": [(campo_medida("Clientes por consentimiento"), "fact_ventas.Clientes por consentimiento", "Clientes")]},
                 "Consentimiento publicitario", None, True, None),
                ("barChart", 238, 586, 650, 270,
                 {"Category": [(campo_columna("dim_cliente", "r_score"), "dim_cliente.r_score", "Recencia")],
                  "Y": [(campo_medida("Clientes por recencia"), "fact_ventas.Clientes por recencia", "Clientes")]},
                 "Clientes por score de recencia", campo_columna("dim_cliente", "r_score"), False, None),
                ("barChart", 908, 586, 662, 270,
                 {"Category": [(campo_columna("dim_cliente", "origen_identidad"), "dim_cliente.origen_identidad", "Origen")],
                  "Y": [(campo_medida("Clientes por consentimiento"), "fact_ventas.Clientes por consentimiento", "Clientes")]},
                 "Cobertura por origen de identidad", campo_medida("Clientes por consentimiento"), False, None)
            ]
        elif indice == 3:
            specs = [
                ("barChart", 238, 282, 650, 574,
                 {"Category": [(campo_columna("dim_tienda", "etiqueta"), "dim_tienda.etiqueta", "Ubicación comercial")],
                  "Y": [(campo_medida("Venta Neta"), "fact_ventas.Venta Neta", "Venta neta")]},
                 "Ventas por ubicación comercial · T18 es e-commerce", campo_medida("Venta Neta"), False, None),
                ("barChart", 908, 282, 662, 278,
                 {"Category": [(campo_columna("dim_cliente", "comuna"), "dim_cliente.comuna", "Comuna declarada")],
                  "Y": [(campo_medida("Clientes por comuna"), "fact_ventas.Clientes por comuna", "Clientes")]},
                 "Clientes por comuna declarada", campo_medida("Clientes por comuna"), False, None),
                ("donutChart", 908, 586, 662, 270,
                 {"Category": [(campo_columna("dim_canal_modalidad", "modalidad"), "dim_canal_modalidad.modalidad", "Modalidad")],
                  "Y": [(campo_medida("Venta Neta"), "fact_ventas.Venta Neta", "Venta neta")]},
                 "Mix de venta por modalidad", None, True, None)
            ]
        elif indice == 4:
            specs = [
                ("lineChart", 238, 282, 870, 278,
                 {"Category": [(campo_columna("dim_fecha", "mes"), "dim_fecha.mes", "Mes")],
                  "Y": [(campo_medida("Neto Comparable MM 2025"), "fact_ventas.Neto Comparable MM 2025", "2025"),
                        (campo_medida("Neto Comparable MM 2026"), "fact_ventas.Neto Comparable MM 2026", "2026")]},
                 "Comparación mensual certificada · MM CLP · 308 días por año", None, True, None),
                ("barChart", 1128, 282, 442, 278,
                 {"Category": [(campo_columna("oportunidad", "estado"), "oportunidad.estado", "Estado")],
                  "Y": [(campo_medida("Oportunidades por estado"), "fact_ventas.Oportunidades por estado", "Combinaciones")]},
                 "Cobertura de combinaciones evento–categoría", campo_medida("Oportunidades por estado"), False,
                 [("oportunidad", "regla", "D")]),
                ("tableEx", 238, 586, 1332, 270,
                 {"Values": [
                     (campo_columna("oportunidad", "evento_familia"), "oportunidad.evento_familia", "Evento"),
                     (campo_columna("oportunidad", "categoria_evento"), "oportunidad.categoria_evento", "Categoría"),
                     (campo_columna("oportunidad", "indice_2025"), "oportunidad.indice_2025", "Índice 2025"),
                     (campo_columna("oportunidad", "indice_2026"), "oportunidad.indice_2026", "Índice 2026"),
                     (campo_columna("oportunidad", "cobertura_2025"), "oportunidad.cobertura_2025", "Cobertura 2025"),
                     (campo_columna("oportunidad", "cobertura_2026"), "oportunidad.cobertura_2026", "Cobertura 2026"),
                     (campo_columna("oportunidad", "estado"), "oportunidad.estado", "Estado")
                 ]},
                 "Evidencia de eventos · descriptiva, no causal", None, False,
                 [("oportunidad", "regla", "D")])
            ]
        else:
            specs = [
                ("barChart", 238, 282, 510, 278,
                 {"Category": [(campo_columna("oportunidad", "regla"), "oportunidad.regla", "Regla")],
                  "Y": [(campo_medida("Oportunidades por regla"), "fact_ventas.Oportunidades por regla", "Oportunidades")]},
                 "Oportunidades por regla comercial", campo_medida("Oportunidades por regla"), False, None),
                ("donutChart", 768, 282, 802, 278,
                 {"Category": [(campo_columna("oportunidad", "estado"), "oportunidad.estado", "Estado")],
                  "Y": [(campo_medida("Oportunidades por estado"), "fact_ventas.Oportunidades por estado", "Oportunidades")]},
                 "Distribución por elegibilidad", None, True, None),
                ("tableEx", 238, 586, 1332, 270,
                 {"Values": [
                     (campo_columna("oportunidad", "regla"), "oportunidad.regla", "Regla"),
                     (campo_columna("oportunidad", "entidad_id"), "oportunidad.entidad_id", "Cliente"),
                     (campo_columna("oportunidad", "accion_sugerida"), "oportunidad.accion_sugerida", "Acción sugerida"),
                     (campo_columna("oportunidad", "prioridad"), "oportunidad.prioridad", "Prioridad"),
                     (campo_columna("oportunidad", "estado"), "oportunidad.estado", "Estado"),
                     (campo_columna("oportunidad", "restriccion_breve"), "oportunidad.restriccion_breve", "Restricciones")
                 ]},
                 "Acciones comerciales priorizadas", None, False,
                 [("oportunidad", "entidad_tipo", "cliente")])
            ]
        for n, (tipo, x, y, w, h, roles, titulo_visual, ordenar_por, leyenda, filtros) in enumerate(specs):
            vid = id_estable(f"{titulo}:visual:{n}")
            guardar(f"visual_{n}", visual(vid, tipo, x, y, w, h, roles, titulo_visual,
                                          ordenar_por, leyenda, filtros))

    escribir_json(repdef / "pages" / "pages.json", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.1.0/schema.json",
        "pageOrder": orden, "activePageName": orden[0]
    })
    print(f"Proyecto generado: {salida / (NOMBRE + '.pbip')}")
    print(f"Origen Parquet: {origen}")
    print(f"Tablas: {len(TABLAS)} | relaciones: {len(RELACIONES)} | medidas: {len(MEDIDAS)} | páginas: {len(PAGINAS)}")
    return salida


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--origen", type=Path, default=ORIGEN_PREDETERMINADO)
    parser.add_argument("--salida", type=Path, default=SALIDA_PREDETERMINADA)
    generar(parser.parse_args())


if __name__ == "__main__":
    main()
