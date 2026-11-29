"""Fuentes oficiales. Adquisición, Bronze y publicación mediante run_batch."""
from __future__ import annotations

import json
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time as wall_time, timedelta, timezone
from math import isfinite
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

import requests
from sqlalchemy import text

from tnr.common.batch import Acquired, dedup_by_key, new_run_id, run_batch
from tnr.common.contracts import RawRecord, Rejection, SilverRecord
from tnr.common.db import get_engine, run_script
from tnr.common.tipos import strip_accents, utc_now_iso

MOP = ("https://rest-sit.mop.gob.cl/arcgis/rest/services/INTEROP/SERVICIO_DPA/MapServer/1/query?"
       + urlencode({"where": "1=1", "outFields": "CUT_COM,CUT_REG,CUT_PROV,COMUNA,REGION,PROVINCIA",
                    "returnGeometry": "false", "f": "json"}))
INE = "https://visualizador.ine.gob.cl/Datos_Procesados/indicadores_full.json"
LAW = "https://www.bcn.cl/leychile/Navegar?idLey=19973"
DT = "https://www.dt.gob.cl/portal/1628/w3-article-95017.html"
ARCHIVE = "https://archive-api.open-meteo.com/v1/archive"
AGES = ("0_5", "6_13", "14_17", "18_24", "25_44", "45_59", "60_mas")
CAMPAIGNS = (
    ("cyberday", "CyberDay", "2025-06-02", "2025-06-04", "2025-05-27",
     "https://www.ccs.cl/2025/05/27/casi-700-marcas-daran-vida-al-cyberday-2025-el-evento-online-mas-esperado-del-ano/"),
    ("cybermonday", "CyberMonday", "2025-10-06", "2025-10-08", "2025-09-30",
     "https://www.ccs.cl/2025/09/30/mas-de-650-marcas-daran-vida-al-cybermonday-2025-el-evento-online-mas-esperado-del-ano/"),
    ("blackfriday", "Black Friday", "2025-11-28", "2025-12-01", "2025-10-23",
     "https://www.ccs.cl/2025/10/23/ccs-anuncia-black-friday-oficial-descuentos-imperdibles/"),
    ("cyberday", "CyberDay", "2026-06-01", "2026-06-03", "2026-05-26",
     "https://www.ccs.cl/2026/05/26/cyberday-2026-incorporara-inteligencia-artificial-facilitar-experiencia-compra-online/"),
    ("cybermonday", "CyberMonday", "2026-10-05", "2026-10-07", "2026-09-29",
     "https://www.ccs.cl/2026/09/29/cybermonday-2026-marca-los-15-anos-de-la-industria-que-transformo-el-comercio-electronico-en-chile/"),
    ("blackfriday", "Black Friday", "2026-11-27", "2026-11-30", "2026-10-21",
     "https://www.ccs.cl/2026/10/21/black-friday-2026-se-realizara-del-27-al-30-de-noviembre-con-ofertas-online-y-presenciales/"),
)


class AcquisitionError(RuntimeError):
    pass


def _bytes(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def fetch(url):
    """Tres intentos como máximo, con límites de tiempo y tamaño."""
    for attempt in range(3):
        try:
            with requests.get(url, timeout=(5, 20), stream=True, headers={"User-Agent": "TNR-academic/1"}) as response:
                response.raise_for_status()
                if response.status_code != 200:
                    raise AcquisitionError(f"Respuesta HTTP incompleta en {url}")
                body = bytearray()
                for chunk in response.iter_content(65536):
                    body.extend(chunk)
                    if len(body) > 8_000_000:
                        raise AcquisitionError(f"Respuesta excede el límite en {url}")
                if not body:
                    raise AcquisitionError(f"Respuesta vacía en {url}")
                return bytes(body), {"url": url, "url_final": response.url, "http": response.status_code,
                                     "observado_at": utc_now_iso(), "intentos": attempt + 1,
                                     "etag": response.headers.get("ETag"),
                                     "last_modified": response.headers.get("Last-Modified"),
                                     "content_type": response.headers.get("Content-Type"), "bytes": len(body)}
        except (requests.Timeout, requests.ConnectionError, requests.HTTPError, requests.exceptions.ChunkedEncodingError) as exc:
            status = exc.response.status_code if getattr(exc, "response", None) is not None else None
            if attempt == 2 or status is not None and status not in (408, 429, 500, 502, 503, 504):
                raise AcquisitionError(f"Falló GET {url}: {exc}") from exc
            time.sleep(0.5 * (2 ** attempt))


def acquire_files(urls, generated=None, fingerprint=None):
    with ThreadPoolExecutor(max_workers=4) as pool:
        replies = list(pool.map(fetch, urls.values()))
    files = {key: body for key, (body, _) in zip(urls, replies)}
    files.update(generated or {})
    hashes = list(files) if fingerprint is None else fingerprint
    files["adquisicion.json"] = _bytes(dict(zip(urls, (meta for _, meta in replies))))
    return Acquired(files, next(iter(urls.values())), hashes)


def _name(value):
    return " ".join(strip_accents(value).casefold().split())


def _put(conn, table, rows):
    if rows:
        cols = list(rows[0])
        conn.execute(text(f"INSERT INTO {table} ({','.join(cols)}) VALUES ({','.join(':'+c for c in cols)})"), rows)


class CompleteSource:
    export_by_run = True
    verify_bronze = True
    expected = 345

    def deduplicate(self, raws):
        return dedup_by_key(raws)

    def normalize(self, record):
        try:
            if "_error" in record.data:
                raise ValueError(record.data["_error"])
            data = self.clean(record.data)
            return SilverRecord(record.ref, record.key, data)
        except (ValueError, TypeError, KeyError, AttributeError) as exc:
            return Rejection(record.ref, record.key, "CONTRATO_EXTERNO", str(exc))

    def validate_batch(self, raw, valid):
        if len(raw) != self.expected or len(valid) != self.expected:
            raise ValueError(f"Lote {self.fuente} incompleto: {len(valid)} válidos, {self.expected} esperados")

    def persist(self, conn, records, run_id):
        _put(conn, self.silver_table, [{"run_id": run_id, **r.data} for r in records])
        return len(records)


class Geography(CompleteSource):
    fuente, version_esquema, silver_table = "ext_geo", "geo.v1", "silver_ext_geo"

    def acquire(self, cfg):
        return acquire_files({"dpa.json": MOP})

    def extract(self, cfg, path):
        try:
            data = json.loads((path / "dpa.json").read_bytes())
            if data.get("exceededTransferLimit") or not isinstance(data["features"], list):
                raise ValueError("ArcGIS devolvió una transferencia parcial o inválida")
            for i, feature in enumerate(data["features"]):
                row = feature.get("attributes", {})
                yield RawRecord(f"dpa.json#features/{i}", row, row.get("CUT_COM"))
        except (ValueError, KeyError, TypeError, AttributeError) as exc:
            yield RawRecord("dpa.json", {"_error": str(exc)}, "documento")

    def clean(self, row):
        out = {target: row[source].strip() for target, source in (
            ("cut", "CUT_COM"), ("cut_region", "CUT_REG"), ("cut_provincia", "CUT_PROV"),
            ("comuna", "COMUNA"), ("provincia", "PROVINCIA"), ("region", "REGION"))}
        cut, reg, prov = out["cut"], out["cut_region"], out["cut_provincia"]
        if (not re.fullmatch(r"[0-9]{5}", cut) or not re.fullmatch(r"0[1-9]|1[0-6]", reg)
                or prov != cut[:3] or reg != cut[:2] or not all(out.values())):
            raise ValueError("CUT o jerarquía inválida")
        return {**out, "fuente": MOP, "edicion": "SUBDERE 2018 vía MOP"}

    def validate_batch(self, raw, valid):
        super().validate_batch(raw, valid)
        if len({r.data["cut_region"] for r in valid}) != 16:
            raise ValueError("El lote no contiene las 16 regiones")

    def persist(self, conn, records, run_id):
        count = super().persist(conn, records, run_id)
        cuts = {}
        for r in records:
            cuts.setdefault(_name(r.data["comuna"]), []).append(r.data["cut"])
        aliases = []

        def add(role, key, label):
            matches = cuts.get(_name(label), [])
            virtual = key == "T18" and role != "cliente"
            cut = matches[0] if len(matches) == 1 and not virtual and key != "CD01" else None
            aliases.append({"run_id": run_id, "rol": role, "llave": key, "etiqueta": label, "cut": cut,
                            "estado": ("virtual" if virtual else "declarada" if cut and role == "cliente"
                                       else "candidata" if cut else "pendiente"),
                            "metodo": ("coincidencia_nombre_normalizado" if cut else "sin_asignacion"),
                            "evidencia": ("silver_clientes.comuna + DPA" if role == "cliente"
                                         else "vw_int_ubicaciones.etiqueta + DPA; sin direccion validada")})

        for (label,) in conn.execute(text("SELECT DISTINCT trim(comuna) FROM silver_clientes "
                                            "WHERE comuna IS NOT NULL AND trim(comuna)<>'' ORDER BY 1")):
            add("cliente", label, label)
        for key, label in conn.execute(text("SELECT id_ubicacion,etiqueta FROM vw_int_ubicaciones ORDER BY 1")):
            if key != "CD01":
                add("comercial", key, label)
            if key != "T18":
                add("logistica", key, label)
        _put(conn, "silver_ext_alias_geo", aliases)
        return count


class Census(CompleteSource):
    fuente, version_esquema, silver_table = "ext_censo", "censo.v1", "silver_ext_censo"

    def acquire(self, cfg):
        return acquire_files({"ine.json": INE})

    def extract(self, cfg, path):
        try:
            data = json.loads((path / "ine.json").read_bytes())
            for key, row in data.items():
                if re.fullmatch(r"[0-9]{4,5}", key) and 1000 <= int(key) < 17000:
                    fields = ("n_per", "n_hog", *("n_edad_" + a for a in AGES))
                    yield RawRecord(f"ine.json#/{key}", {"cut": key.zfill(5), **{k: row.get(k) for k in fields}}, key.zfill(5))
        except (ValueError, TypeError, AttributeError) as exc:
            yield RawRecord("ine.json", {"_error": str(exc)}, "documento")

    def clean(self, row):
        pop, households = row["n_per"], row["n_hog"]
        ages = {"edad_" + a: row["n_edad_" + a] for a in AGES}
        if any(type(v) is not int or v < 0 for v in (pop, households, *ages.values())) or sum(ages.values()) != pop:
            raise ValueError("Total censal o distribución etaria incompletos")
        return {"cut": row["cut"], "edicion": 2024, "poblacion": pop, "hogares": households,
                **ages, "fuente": INE}

    def persist(self, conn, records, run_id):
        cuts = {r[0] for r in conn.execute(text("""SELECT g.cut FROM silver_ext_geo g WHERE g.run_id=(
            SELECT e.run_id FROM etl_runs e JOIN silver_ext_geo g2 USING(run_id)
            WHERE e.estado IN ('exitoso','reemplazado') ORDER BY e.ts_ingesta DESC,e.run_id DESC LIMIT 1)"""))}
        if cuts != {r.key for r in records}:
            raise ValueError("El conjunto censal no coincide con el catálogo geográfico válido")
        return super().persist(conn, records, run_id)


def _calendar():
    for key, name, start, end, published, url in CAMPAIGNS:
        yield dict(evento_id=key+"-"+start[:4], nombre=name, tipo="campania", inicio=start, fin=end,
                   publicado=published, fuente="CCS", evidencia=url, version="curado-v1")
    for year in (2025, 2026):
        for key, name, start, end in (
            ("ano-nuevo", "Año Nuevo", "01-01", "01-01"), ("trabajo", "Día del Trabajo", "05-01", "05-01"),
            ("fiestas-patrias", "Fiestas Patrias", "09-18", "09-19"), ("navidad", "Navidad", "12-25", "12-25"),
        ):
            yield dict(evento_id=f"{key}-{year}", nombre=name, tipo="feriado_comercio", inicio=f"{year}-{start}",
                       fin=f"{year}-{end}", publicado="2016-05-30", fuente="BCN/DT", evidencia=LAW,
                       version="curado-v1")


class Calendar(CompleteSource):
    fuente, version_esquema, silver_table = "ext_calendario", "calendario.v1", "silver_ext_calendario"
    expected = 14

    def acquire(self, cfg):
        urls = {f"ccs-{i}.html": entry[-1] for i, entry in enumerate(CAMPAIGNS, 1)}
        urls.update({"ley-19973.html": LAW, "dt.html": DT})
        return acquire_files(urls, {"calendario.json": _bytes(list(_calendar()))}, fingerprint=["calendario.json"])

    def extract(self, cfg, path):
        for i, item in enumerate(json.loads((path / "calendario.json").read_bytes())):
            yield RawRecord(f"calendario.json#/{i}", item, item.get("evento_id"))

    def clean(self, row):
        keys = ("evento_id", "nombre", "tipo", "inicio", "fin", "publicado", "fuente", "evidencia", "version")
        out = {k: row[k] for k in keys}
        start, end, announce = (date.fromisoformat(out[k]) for k in ("inicio", "fin", "publicado"))
        if start.year not in (2025, 2026) or not announce <= start <= end or out["tipo"] not in ("campania", "feriado_comercio"):
            raise ValueError("Intervalo comercial inválido")
        if not out["evidencia"].startswith(("https://www.ccs.cl/", "https://www.bcn.cl/")):
            raise ValueError("Evidencia fuera de fuentes oficiales")
        return out


ZONE = ZoneInfo("America/Santiago")
POINT = "santiago_punto_aproximado_v1"


class Weather(CompleteSource):
    fuente, version_esquema, silver_table = "ext_clima", "clima.v1", "silver_ext_clima"

    def __init__(self, hasta, *, desde=None, overlap=21):
        self.hasta, self.desde, self.overlap = hasta, desde, overlap
        if not 8 <= overlap <= 365:
            raise ValueError("El solape debe tener entre 8 y 365 días")

    def acquire(self, cfg):
        start = self.desde
        if start is None:
            with get_engine(cfg.warehouse_path).connect() as conn:
                last = conn.execute(text("""SELECT MAX(c.fecha) FROM silver_ext_clima c
                    JOIN etl_runs r USING(run_id) WHERE r.estado IN ('exitoso','reemplazado') AND c.punto=:point"""),
                                    {"point": POINT}).scalar()
            start = min(self.hasta, date.fromisoformat(last)) - timedelta(days=self.overlap-1) if last else date(2025, 1, 1)
            start = max(start, date(2025, 1, 1))
        if not date(2025, 1, 1) <= start <= self.hasta or (self.hasta-start).days > 730:
            raise ValueError("Ventana climática inválida")
        urls = {}
        # UTC se extiende un día al final para cerrar el último día chileno.
        cursor, end = start, self.hasta + timedelta(days=1)
        while cursor <= end:
            stop = min(end, date(cursor.year, 12, 31))
            urls[f"era5-{cursor.year}.json"] = ARCHIVE + "?" + urlencode({
                "latitude": -33.45, "longitude": -70.67, "timezone": "GMT", "models": "era5",
                "start_date": cursor.isoformat(), "end_date": stop.isoformat(),
                "hourly": "temperature_2m,precipitation",
            })
            cursor = stop + timedelta(days=1)
        window = _bytes({"desde": start.isoformat(), "hasta": self.hasta.isoformat()})
        acquired = acquire_files(urls, {"ventana.json": window}, fingerprint=[])
        acquired.fingerprint = ["ventana.json"]
        for name in urls:
            try:
                body = json.loads(acquired.files[name])
                body.pop("generationtime_ms", None)
                data = _bytes(body)
            except (ValueError, TypeError, AttributeError):
                data = acquired.files[name]
            fingerprint = "contenido-" + name
            acquired.files[fingerprint] = data
            acquired.fingerprint.append(fingerprint)
        return acquired

    def extract(self, cfg, path):
        window = json.loads((path / "ventana.json").read_bytes())
        first, end = (date.fromisoformat(window[k]) for k in ("desde", "hasta"))
        by_day = {}
        location = None
        try:
            for file in sorted(path.glob("era5-*.json")):
                d = json.loads(file.read_bytes())
                cell = d["latitude"], d["longitude"]
                if location is not None and cell != location:
                    raise ValueError("La celda meteorológica cambió entre páginas")
                location = cell
                series = d["hourly"]
                units = d["hourly_units"]
                if (d["utc_offset_seconds"] != 0 or units["temperature_2m"] != "°C" or units["precipitation"] != "mm"):
                    raise ValueError("Zona o unidades climáticas inesperadas")
                for raw, temp, rain in zip(series["time"], series["temperature_2m"], series["precipitation"], strict=True):
                    ts = datetime.fromisoformat(raw)
                    if ts.tzinfo is not None or ts.minute or ts.second or ts.microsecond:
                        raise ValueError("Marca UTC horaria inválida")
                    day = ts.replace(tzinfo=timezone.utc).astimezone(ZONE).date()
                    if first <= day <= end:
                        by_day.setdefault(day, []).append((raw, temp, rain))
        except (ValueError, KeyError, TypeError, AttributeError) as exc:
            yield RawRecord("era5-*.json", {"error": str(exc)}, "documento")
            return
        for i in range((end-first).days+1):
            day = first + timedelta(days=i)
            yield RawRecord(f"era5-*.json#dia_local={day}", {"fecha": day.isoformat(), "cell": location,
                            "horas": json.dumps(by_day.get(day, []))}, day.isoformat())

    def clean(self, row):
        if "error" in row:
            raise ValueError(row["error"])
        day = date.fromisoformat(row["fecha"])
        start = datetime.combine(day, wall_time.min, ZONE).astimezone(timezone.utc)
        stop = datetime.combine(day+timedelta(days=1), wall_time.min, ZONE).astimezone(timezone.utc)
        count = int((stop-start).total_seconds() // 3600)
        hours = json.loads(row["horas"])
        expected = [(start + timedelta(hours=i)).replace(tzinfo=None).isoformat(timespec="minutes") for i in range(count)]
        if sorted(x[0] for x in hours) != expected or any(
                not isinstance(t,(int,float)) or not isfinite(t) or not isinstance(r,(int,float))
                or not isfinite(r) or r < 0 for _, t, r in hours):
            raise ValueError("Día sin cobertura horaria completa o precipitación válida")
        lat, lon = row["cell"]
        return {"punto": POINT, "fecha": row["fecha"], "modelo": "era5",
                "lat_solicitada": -33.45, "lon_solicitada": -70.67, "lat_celda": lat, "lon_celda": lon,
                "horas": count, "temp_min_c": min(x[1] for x in hours), "temp_max_c": max(x[1] for x in hours),
                "precipitacion_mm": round(sum(x[2] for x in hours), 4), "fuente": ARCHIVE}

    def validate_batch(self, raw, valid):
        keys = [r.key for r in raw]
        retained = [r.key for r in valid]
        if not retained or retained != keys[:len(retained)] or len(keys)-len(retained) > 8:
            raise ValueError("ERA5 presenta huecos históricos o una cola incompleta mayor a 8 días")


SOURCES = {"geo": Geography, "censo": Census, "calendario": Calendar, "clima": Weather}


def ingest(cfg, source, *, reproceso=False, force=False):
    try:
        return run_batch(source, cfg, force=force, reproceso=reproceso).to_dict()
    except AcquisitionError as exc:
        with get_engine(cfg.warehouse_path).begin() as conn:
            conn.execute(text("""INSERT INTO etl_runs
               (run_id,fuente,version_esquema,ts_ingesta,ts_fin,estado,detalle)
               VALUES(:id,:f,:v,:ts,:ts,'fallido',:d)"""),
                         {"id": new_run_id(source.fuente), "f": source.fuente, "v": source.version_esquema,
                          "ts": utc_now_iso(), "d": str(exc)})
        raise


def init(cfg):
    engine = get_engine(cfg.warehouse_path)
    with engine.connect() as conn:
        if conn.execute(text("SELECT MAX(version) FROM int_migrations")).scalar_one() < 3:
            raise ValueError("Intelligence 3 debe estar inicializado")
    run_script(engine, "BEGIN;\n" + (cfg.sql_dir / "intelligence/004.sql").read_text(encoding="utf-8") + "\nCOMMIT;")


def verify(cfg, day):
    """Diagnóstico de joins a fecha de corte, sin materializar un mart."""
    cutoff = datetime.combine(day+timedelta(days=1), wall_time.min, ZONE).astimezone(timezone.utc)
    params = {"day": day.isoformat(), "cutoff": cutoff.isoformat(timespec="milliseconds").replace("+00:00", "Z")}
    with get_engine(cfg.warehouse_path).connect() as conn:
        for name in ("geo", "censo"):
            params[name] = conn.execute(text("""SELECT run_id FROM etl_runs WHERE fuente=:source
                AND estado IN ('exitoso','reemplazado') AND ts_ingesta<:cutoff ORDER BY ts_ingesta DESC,run_id DESC LIMIT 1"""),
                                        {**params, "source": "ext_"+name}).scalar()
        calendar_versions = """
          SELECT e.*, ROW_NUMBER() OVER(PARTITION BY evento_id ORDER BY r.ts_ingesta DESC,e.run_id DESC) AS rn
          FROM silver_ext_calendario e JOIN etl_runs r USING(run_id)
          WHERE r.estado IN ('exitoso','reemplazado') AND e.publicado<=:day
        """
        # ERA5 se versiona por solape: última observación conocida al corte por día local.
        # Un día sin observación queda NULL; nunca se rellena con cero.
        common = f"""
        WITH eventos AS ({calendar_versions}), clima AS MATERIALIZED (
          SELECT c.fecha,c.temp_min_c,c.temp_max_c,c.precipitacion_mm,ROW_NUMBER() OVER(
            PARTITION BY c.punto,c.fecha,c.modelo ORDER BY r.ts_ingesta DESC,c.run_id DESC) AS rn
          FROM silver_ext_clima c JOIN etl_runs r USING(run_id)
          WHERE r.estado IN ('exitoso','reemplazado') AND r.ts_ingesta<:cutoff
            AND c.punto=:point AND c.modelo='era5' AND c.fecha<=:day
        ), ventas AS MATERIALIZED (
          SELECT * FROM vw_int_ventas WHERE fecha<=:day
        ), fecha_venta AS (
          SELECT DISTINCT fecha FROM ventas
        ), calendario_dia AS (
          SELECT d.fecha,COUNT(*) AS eventos
          FROM fecha_venta d JOIN eventos e ON e.rn=1 AND d.fecha BETWEEN e.inicio AND e.fin
          GROUP BY d.fecha
        ), despacho AS MATERIALIZED (
          SELECT id_pedido_omnicanal,id_ubicacion_despacho,ROW_NUMBER() OVER (
            PARTITION BY id_pedido_omnicanal ORDER BY fecha_despacho,id_despacho) AS rn
          FROM vw_int_despachos WHERE fecha_despacho<=:day
        ), base AS MATERIALIZED (
          SELECT v.*,v.cantidad*v.precio_unitario_clp AS bruto,v.cantidad*v.costo_unitario_clp AS costo,
                 c.comuna,COALESCE(d.id_ubicacion_despacho,l.id_ubicacion_despacho) AS ubicacion_logistica
          FROM ventas v
          LEFT JOIN silver_clientes c USING(customer_id)
          LEFT JOIN despacho d ON d.id_pedido_omnicanal=v.id_pedido_omnicanal AND d.rn=1
          LEFT JOIN silver_ventas l ON l.id_venta=v.id_venta AND v.origen_datos='historico_2025'
          WHERE v.fecha<=:day
        ), enriquecida AS MATERIALIZED (
          SELECT b.*,a.cut AS cut_cliente, t.estado AS estado_tienda, l.estado AS estado_logistica,
                 n.poblacion,COALESCE(cal.eventos,0) AS eventos_conocidos,
                 cl.temp_max_c,cl.precipitacion_mm
          FROM base b
          LEFT JOIN silver_ext_alias_geo a ON a.run_id=:geo AND a.rol='cliente' AND a.llave=trim(b.comuna)
          LEFT JOIN silver_ext_alias_geo t ON t.run_id=:geo AND t.rol='comercial' AND t.llave=b.id_tienda
          LEFT JOIN silver_ext_alias_geo l ON l.run_id=:geo AND l.rol='logistica' AND l.llave=b.ubicacion_logistica
          LEFT JOIN silver_ext_censo n ON n.run_id=:censo AND n.cut=a.cut
          LEFT JOIN calendario_dia cal ON cal.fecha=b.fecha
          LEFT JOIN clima cl ON cl.rn=1 AND cl.fecha=b.fecha
        )
        """
        params["point"] = POINT
        # La referencia es la vista de ventas sin cruces; base y enriquecida deben reproducirla.
        measures = ("origen_datos, COUNT(*) AS filas, COUNT(DISTINCT id_venta) AS ids, "
                    "SUM(estado_venta='confirmada') AS confirmadas, SUM(cantidad) AS unidades, "
                    "SUM(cantidad*precio_unitario_clp) AS bruto_clp, SUM(cantidad*costo_unitario_clp) AS costo_clp")
        reference = conn.execute(text(common + f"SELECT {measures} FROM ventas GROUP BY 1 ORDER BY 1"), params).fetchall()
        for stage in ("base", "enriquecida"):
            rows = conn.execute(text(common + f"SELECT {measures} FROM {stage} GROUP BY 1 ORDER BY 1"), params).fetchall()
            if rows != reference or any(r.filas != r.ids for r in rows):
                raise ValueError(f"El cruce {stage} cambió el grano o los importes")
        after = rows
        fingerprint = "id_venta,origen_datos,estado_venta,cantidad,precio_unitario_clp,costo_unitario_clp"
        if conn.execute(text(common + f"SELECT {fingerprint} FROM ventas "
                             f"EXCEPT SELECT {fingerprint} FROM enriquecida LIMIT 1"), params).first():
            raise ValueError("El enriquecimiento modificó una venta")
        matches = conn.execute(text(common + """
          SELECT origen_datos,COUNT(cut_cliente) AS cliente_cut,COUNT(poblacion) AS cliente_censo,
                 SUM(estado_tienda='candidata') AS tienda_candidata,SUM(estado_logistica='pendiente') AS logistica_pendiente,
                 SUM(eventos_conocidos>0) AS ventas_en_dia_evento,COUNT(temp_max_c) AS ventas_con_clima,
                 COUNT(DISTINCT CASE WHEN temp_max_c IS NULL THEN fecha END) AS dias_venta_sin_clima
          FROM enriquecida GROUP BY 1 ORDER BY 1"""), params).mappings().all()
        observed = set(conn.execute(text(common + """
          SELECT origen_datos,fecha FROM base GROUP BY origen_datos,fecha
        """), params))
        events = []
        for row in conn.execute(text(f"""
          WITH versiones AS ({calendar_versions})
          SELECT evento_id,inicio,fin,publicado FROM versiones WHERE rn=1 ORDER BY inicio,evento_id
        """), params).mappings():
            start, end = date.fromisoformat(row["inicio"]), date.fromisoformat(row["fin"])
            days = (end - start).days + 1
            origin = "historico_2025" if start.year == 2025 else "sintetico_2026"
            count = sum((origin, (start + timedelta(days=i)).isoformat()) in observed for i in range(days))
            events.append({**row, "dias_evento": days, "dias_observados": count,
                           "cobertura": "inexistente" if not count else "completa" if count == days else "parcial"})
    return {"corte": day.isoformat(), "conservacion": [dict(r._mapping) for r in after],
            "cobertura_geo": [dict(r) for r in matches],
            "eventos": events}
