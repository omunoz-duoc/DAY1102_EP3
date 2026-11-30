"""HubSpot CRM (fase 5.1): contactos sintéticos del piloto, sobre run_batch.

Credenciales: solo variables de entorno (TNR_HUBSPOT_INGEST_TOKEN para leer, TNR_HUBSPOT_SEED_TOKEN para
la siembra). Nunca se pasan por argumentos, no se escriben en Bronze/Silver/Parquet y los mensajes de error
se enmascaran. Minimización: no se solicitan nombre, email ni teléfono a la API de lectura.
"""
from __future__ import annotations

import hashlib
import json
import os
import random
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from sqlalchemy import text

from tnr.common.batch import Acquired
from tnr.common.contracts import DedupResult, Exclusion, QualityAlert, RawRecord, Rejection, Review, SilverRecord
from tnr.common.db import get_engine, run_script
from tnr.common.tipos import utc_now_iso
from tnr.ingest.external import AcquisitionError, ingest as _ingest

DATASET = "tnr-hubspot-piloto-v1"
DEFAULT_BASE = "https://api.hubapi.com"
DEFAULT_VERSION = "2026-09"
TOKEN_VARS = {"lectura": "TNR_HUBSPOT_INGEST_TOKEN", "escritura": "TNR_HUBSPOT_SEED_TOKEN"}
COHORTES = ("existente_activo", "existente_inactivo", "nuevo_comprador", "nuevo_sin_compra", "prospecto")
CONSENTIMIENTOS = ("si", "no", "sin_registro")
CONTACT_KEY = re.compile(r"TNRSYN-[0-9a-f]{16}")
# Formatos de la maestra: CUS-NNNNNN (identidades 2025) e INT-<32 hex> (altas 2026 asignadas por intelligence).
# La condición decisiva es la pertenencia a vw_int_clientes; el formato solo clasifica el motivo de cuarentena.
CUSTOMER_ID = re.compile(r"CUS-[0-9]{6}|INT-[0-9a-f]{32}")
# Propiedades solicitadas a la API de lectura (sin datos de contacto personales).
READ_PROPERTIES = ("tnr_contact_key", "tnr_customer_id", "tnr_cohorte", "tnr_consentimiento_publicidad",
                   "tnr_comuna", "tnr_dataset", "lifecyclestage", "createdate", "lastmodifieddate",
                   "hs_object_id", "hs_merged_object_ids")
SEARCH_CAP = 10_000
PAGE_SIZE = 200
RETRY_STATUS = {429, 500, 502, 503, 504}
RATE_HEADERS = ("x-hubspot-ratelimit-daily", "x-hubspot-ratelimit-daily-remaining", "x-hubspot-ratelimit-max",
                "x-hubspot-ratelimit-remaining", "x-hubspot-ratelimit-interval-milliseconds",
                "x-hubspot-ratelimit-secondly", "x-hubspot-ratelimit-secondly-remaining", "retry-after")


class HubSpotError(AcquisitionError):
    """Fallo de adquisición. El mensaje nunca contiene credenciales."""


# ------------------------------------------------------------------ credenciales

def load_env_file(path: Path) -> list[str]:
    """Carga KEY=VALUE en os.environ sin sobrescribir variables existentes. Devuelve solo nombres."""
    loaded = []
    if not path.is_file():
        return loaded
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        m = re.match(r"\s*(?:export\s+)?([A-Z][A-Z0-9_]*)\s*=\s*(.*)$", line)
        if m and m.group(1) not in os.environ:
            os.environ[m.group(1)] = m.group(2).strip().strip('"').strip("'")
            loaded.append(m.group(1))
    return loaded


def token(role: str) -> str:
    name = TOKEN_VARS[role]
    value = os.environ.get(name, "").strip()
    if not value:
        raise HubSpotError(f"Falta la variable de entorno {name}")
    return value


def api_version() -> str:
    version = os.environ.get("TNR_HUBSPOT_API_VERSION", DEFAULT_VERSION)
    if not re.fullmatch(r"20[0-9]{2}-(03|09)|v3", version):
        raise ValueError(f"Versión de API HubSpot no admitida: {version}")
    return version


# ------------------------------------------------------------------ transporte y cliente

def requests_transport(method, url, headers, body, timeout):
    response = requests.request(method, url, headers=headers, data=body, timeout=timeout)
    return response.status_code, {k.lower(): v for k, v in response.headers.items()}, response.content


class HubSpotClient:
    """Throttling local, reintentos con backoff exponencial y jitter, y fallo rápido en 4xx no transitorios."""

    def __init__(self, secret: str, *, base: str | None = None, version: str | None = None, transport=None,
                 sleep=time.sleep, monotonic=time.monotonic, jitter=random.random, max_attempts: int = 5,
                 burst_interval: float = 0.125, search_interval: float = 0.25, daily_floor: int = 1000):
        self._secret = secret
        self.base = (base or os.environ.get("TNR_HUBSPOT_BASE_URL") or DEFAULT_BASE).rstrip("/")
        self.version = version or api_version()
        self._transport = transport or requests_transport
        self._sleep, self._now, self._jitter = sleep, monotonic, jitter
        self.max_attempts, self.daily_floor = max_attempts, daily_floor
        self._intervals = {"general": burst_interval, "search": search_interval}
        self._last: dict[str, float] = {}
        self.calls: list[dict] = []

    def __repr__(self):
        return f"HubSpotClient(base={self.base!r}, version={self.version!r}, token=***)"

    def _mask(self, value) -> str:
        return str(value).replace(self._secret, "***") if self._secret else str(value)

    def _throttle(self, bucket):
        wait = self._intervals[bucket] - (self._now() - self._last.get(bucket, float("-inf")))
        if wait > 0:
            self._sleep(wait)
        self._last[bucket] = self._now()

    def request(self, method: str, path: str, body: dict | None = None, *, bucket: str = "general"):
        payload = None if body is None else json.dumps(body, separators=(",", ":")).encode()
        headers = {"Authorization": f"Bearer {self._secret}", "Accept": "application/json",
                   "User-Agent": "TNR-academic/1"}
        if payload is not None:
            headers["Content-Type"] = "application/json"
        for attempt in range(1, self.max_attempts + 1):
            self._throttle(bucket)
            started = self._now()
            try:
                status, resp_headers, content = self._transport(method, self.base + path, headers, payload, (5, 30))
            except (requests.Timeout, requests.ConnectionError, requests.exceptions.ChunkedEncodingError) as exc:
                status, resp_headers, content, failure = None, {}, b"", type(exc).__name__
            else:
                failure = None
            meta = {"metodo": method, "ruta": path, "http": status, "intento": attempt,
                    "ms": round((self._now() - started) * 1000), "observado_at": utc_now_iso(),
                    "rate_limit": {h: resp_headers[h] for h in RATE_HEADERS if h in resp_headers}}
            if failure:
                meta["error"] = failure
            self.calls.append(meta)
            if status in (200, 201, 207):   # 207: batch con resultados individuales (validar errores)
                try:
                    data = json.loads(content) if content else {}
                except ValueError as exc:
                    raise HubSpotError(f"Respuesta no JSON en {path}") from None
                remaining = resp_headers.get("x-hubspot-ratelimit-daily-remaining")
                if remaining is not None and int(remaining) < self.daily_floor:
                    raise HubSpotError(f"Cupo diario bajo el umbral ({remaining}); se detiene sin publicar")
                return data, content, meta
            if status == 423:
                delay = 2.0
            elif status is None or status in RETRY_STATUS:
                delay = min(30.0, 2 ** (attempt - 1)) + self._jitter() * 0.5
                retry_after = resp_headers.get("retry-after")
                if retry_after and retry_after.isdigit():
                    delay = max(delay, float(retry_after))
            else:
                raise HubSpotError(self._describe(status, content, path))
            if attempt == self.max_attempts:
                break
            self._sleep(delay)
        raise HubSpotError(f"Agotados {self.max_attempts} intentos en {method} {path} (último HTTP {status})")

    def _describe(self, status, content, path):
        detail = ""
        try:
            body = json.loads(content)
            detail = " ".join(str(body.get(k, "")) for k in ("category", "message"))[:300]
        except (ValueError, AttributeError):
            pass
        hint = " (revisar scopes de la Service Key)" if status in (401, 403) else ""
        return self._mask(f"HTTP {status} en {path}{hint}: {detail}".strip())


def client(role: str, **kw) -> HubSpotClient:
    return HubSpotClient(token(role), **kw)


# ------------------------------------------------------------------ utilidades

def _canonical(obj) -> bytes:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def _iso(value) -> str:
    """Normaliza a ISO UTC con milisegundos; lanza ValueError si no es interpretable."""
    dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("Marca sin zona horaria")
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _ms(iso: str) -> int:
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000)


def _from_ms(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _blank(value):
    return value is None or str(value).strip() == ""


# ------------------------------------------------------------------ adquisición

def _search_body(lower_ms: int, upper_ms: int, after: str | None) -> dict:
    body = {"filterGroups": [{"filters": [
                {"propertyName": "tnr_dataset", "operator": "EQ", "value": DATASET},
                {"propertyName": "lastmodifieddate", "operator": "GTE", "value": str(lower_ms)},
                {"propertyName": "lastmodifieddate", "operator": "LTE", "value": str(upper_ms)}]}],
            "sorts": [{"propertyName": "lastmodifieddate", "direction": "ASCENDING"}],
            "properties": list(READ_PROPERTIES), "limit": PAGE_SIZE}
    if after:
        body["after"] = after
    return body


def collect_window(api: HubSpotClient, lower_ms: int, upper_ms: int, pages: list, windows: list):
    """Pagina una ventana filtrada en origen; divide en mitades si supera el tope de search."""
    path = f"/crm/objects/{api.version}/contacts/search"
    after, first, received = None, True, 0
    while True:
        body = _search_body(lower_ms, upper_ms, after)
        data, raw, meta = api.request("POST", path, body, bucket="search")
        total = int(data.get("total", 0))
        if first and total > SEARCH_CAP:
            if upper_ms <= lower_ms:
                raise HubSpotError("Más de 10.000 contactos con la misma marca de modificación")
            mid = (lower_ms + upper_ms) // 2
            windows.append({"desde_ms": lower_ms, "hasta_ms": upper_ms, "total": total, "accion": "dividida"})
            collect_window(api, lower_ms, mid, pages, windows)
            collect_window(api, mid + 1, upper_ms, pages, windows)
            return
        first = False
        results = data.get("results")
        if not isinstance(results, list):
            raise HubSpotError("Respuesta de search sin lista de resultados")
        received += len(results)
        pages.append((raw, {**meta, "cuerpo": body}))
        after = ((data.get("paging") or {}).get("next") or {}).get("after")
        if not after:
            windows.append({"desde_ms": lower_ms, "hasta_ms": upper_ms, "total": total, "recibidos": received,
                            "accion": "completa"})
            return


class HubSpotContacts:
    """BatchSource de contactos del piloto. modo='full' o 'incremental'."""
    fuente, version_esquema, silver_table = "ext_hubspot", "hubspot.v1", "silver_hs_contacto"
    export_by_run = True
    verify_bronze = True
    flujo = "contacts"

    def __init__(self, modo: str, *, solape_min: int = 15, retraso_min: int = 5, api: HubSpotClient | None = None,
                 now=None):
        if modo not in ("full", "incremental"):
            raise ValueError("modo debe ser full o incremental")
        if not 1 <= solape_min <= 1440 or not 0 <= retraso_min <= 60:
            raise ValueError("Solape (1–1440 min) o retraso (0–60 min) fuera de rango")
        self.modo, self.solape, self.retraso = modo, timedelta(minutes=solape_min), timedelta(minutes=retraso_min)
        self._api, self._now = api, now or (lambda: datetime.now(timezone.utc))
        self.window: dict = {}

    def acquire(self, cfg) -> Acquired:
        api = self._api or client("lectura")
        upper = self._now() - self.retraso
        with get_engine(cfg.warehouse_path).connect() as conn:
            wm = conn.execute(text("SELECT lastmodifieddate FROM hs_watermark WHERE dataset=:d AND flujo=:f"),
                              {"d": DATASET, "f": self.flujo}).scalar()
        if self.modo == "incremental":
            if wm is None:
                raise HubSpotError("El incremental requiere una carga full previa")
            lower_ms = _ms(wm) - int(self.solape.total_seconds() * 1000)
        else:
            lower_ms = 0
        upper_ms = int(upper.timestamp() * 1000)
        pages, windows = [], []
        if lower_ms <= upper_ms:
            collect_window(api, lower_ms, upper_ms, pages, windows)
        files, contents = {}, []
        for i, (raw, meta) in enumerate(pages, 1):
            files[f"pagina-{i:04d}.json"] = raw
            files[f"solicitud-{i:04d}.json"] = _canonical(meta)
            contents += [{"id": r.get("id"), "archived": r.get("archived", False), "properties": r.get("properties")}
                         for r in json.loads(raw).get("results", [])]
        files["ventana.json"] = _canonical({
            "modo": self.modo, "dataset": DATASET, "version_api": api.version, "desde": _from_ms(lower_ms),
            "hasta": _from_ms(upper_ms), "watermark_previo": wm, "solape_min": self.solape.total_seconds() / 60,
            "retraso_min": self.retraso.total_seconds() / 60, "paginas": len(pages), "subventanas": windows})
        # Huella: solo el contenido de negocio (ventana y metadatos HTTP cambian en cada corrida).
        files["contenido.json"] = _canonical(sorted(contents, key=lambda c: (str(c["id"]), _canonical(c))))
        return Acquired(files, f"hubspot:{api.version}:contacts/search[{DATASET}]", ["contenido.json"])

    def extract(self, cfg, path: Path):
        self.window = json.loads((path / "ventana.json").read_bytes())
        for page in sorted(path.glob("pagina-*.json")):
            for i, row in enumerate(json.loads(page.read_bytes()).get("results", [])):
                yield RawRecord(f"{page.name}#results/{i}", row, str(row.get("id")))

    def deduplicate(self, raws):
        """Un contacto puede repetirse entre subventanas o páginas: se conserva la marca más reciente."""
        groups: dict[str, list[RawRecord]] = {}
        for r in raws:
            groups.setdefault(r.key, []).append(r)
        result = DedupResult(kept=[])
        for key, group in groups.items():
            group.sort(key=lambda r: str((r.data.get("properties") or {}).get("lastmodifieddate")), reverse=True)
            result.kept.append(group[0])
            for other in group[1:]:
                same = _canonical(other.data) == _canonical(group[0].data)
                if same:
                    result.exclusions.append(Exclusion(other.ref, key, "DUPLICADO_EXACTO", group[0].ref))
                elif (other.data.get("properties") or {}).get("lastmodifieddate") == \
                        (group[0].data.get("properties") or {}).get("lastmodifieddate"):
                    result.reviews.append(Review(key, "MISMA_MARCA_CONTENIDO_DISTINTO",
                                                 [other.ref, group[0].ref]))
                else:
                    result.exclusions.append(Exclusion(other.ref, key, "REVISION_SUPERADA", group[0].ref))
        return result

    def normalize(self, record: RawRecord):
        p = record.data.get("properties") or {}
        hs_id = str(record.data.get("id") or p.get("hs_object_id") or "")
        try:
            if not hs_id.isdigit():
                raise ValueError("hs_object_id ausente o no numérico")
            if p.get("tnr_dataset") != DATASET:
                return Rejection(record.ref, hs_id, "FUERA_DE_DATASET", "Filtro en origen no respetado")
            key = (p.get("tnr_contact_key") or "").strip()
            if not CONTACT_KEY.fullmatch(key):
                raise ValueError("tnr_contact_key ausente o con formato inválido")
            modified = _iso(p.get("lastmodifieddate"))
            created = _iso(p["createdate"]) if not _blank(p.get("createdate")) else None
        except (ValueError, TypeError, KeyError) as exc:
            return Rejection(record.ref, hs_id or None, "CONTRATO_HUBSPOT", str(exc))
        alerts = []
        cohorte = p.get("tnr_cohorte")
        if cohorte not in COHORTES:
            alerts.append(QualityAlert("tnr_cohorte", "ATRIBUTO_FALTANTE" if _blank(cohorte) else "VALOR_INVALIDO", cohorte))
            cohorte = None
        consent = p.get("tnr_consentimiento_publicidad")
        if consent not in CONSENTIMIENTOS:
            alerts.append(QualityAlert("tnr_consentimiento_publicidad",
                                       "ATRIBUTO_FALTANTE" if _blank(consent) else "VALOR_INVALIDO", consent))
            consent = "sin_registro"   # nunca se presume consentimiento
        comuna = None if _blank(p.get("tnr_comuna")) else " ".join(str(p["tnr_comuna"]).split())
        if comuna is None:
            alerts.append(QualityAlert("tnr_comuna", "ATRIBUTO_FALTANTE"))
        data = {"hs_object_id": hs_id, "tnr_contact_key": key, "tnr_dataset": DATASET,
                "customer_id_declarado": None if _blank(p.get("tnr_customer_id")) else str(p["tnr_customer_id"]).strip(),
                "cohorte": cohorte, "consentimiento": consent, "comuna": comuna,
                "lifecyclestage": None if _blank(p.get("lifecyclestage")) else p["lifecyclestage"],
                "createdate": created, "lastmodifieddate": modified,
                "archivado": int(bool(record.data.get("archived")))}
        business = {k: v for k, v in data.items() if k not in ("lastmodifieddate", "createdate")}
        data["sha"] = hashlib.sha256(_canonical(business)).hexdigest()
        merged = [m for m in str(p.get("hs_merged_object_ids") or "").split(";") if m.strip() and m.strip() != hs_id]
        return SilverRecord(record.ref, hs_id, data, alerts, restricted={"fusionados": merged} if merged else None)

    def validate_batch(self, raw, valid):
        if not self.window:
            raise ValueError("Bronze sin ventana de adquisición")

    def persist(self, conn, records, run_id):
        master = {r[0] for r in conn.execute(text("SELECT customer_id FROM vw_int_clientes WHERE customer_id IS NOT NULL"))}
        published, observed = 0, []
        for rec in sorted(records, key=lambda r: (r.data["lastmodifieddate"], r.key)):
            d = rec.data
            observed.append(d["lastmodifieddate"])
            payload = json.dumps(d, ensure_ascii=False, sort_keys=True)
            clash = conn.execute(text("SELECT hs_object_id FROM silver_hs_contacto WHERE tnr_contact_key=:k "
                                      "AND hs_object_id<>:id"), {"k": d["tnr_contact_key"], "id": d["hs_object_id"]}).scalar()
            if clash:
                _quarantine(conn, run_id, d["hs_object_id"], "CONTACT_KEY_DUPLICADA", f"ya usada por {clash}", rec.ref)
                continue
            current = conn.execute(text("SELECT lastmodifieddate, sha, estado_vinculo FROM silver_hs_contacto "
                                        "WHERE hs_object_id=:id"), {"id": d["hs_object_id"]}).first()
            if current is None:
                outcome = "insertado"
            elif d["sha"] == current.sha:
                # Repetición por solape, o recálculo interno de HubSpot sin cambio de negocio:
                # solo avanza la marca observada; no es una actualización efectiva.
                if d["lastmodifieddate"] > current.lastmodifieddate:
                    conn.execute(text("UPDATE silver_hs_contacto SET lastmodifieddate=:m WHERE hs_object_id=:id"),
                                 {"m": d["lastmodifieddate"], "id": d["hs_object_id"]})
                if current.estado_vinculo == "cuarentena":
                    # La cuarentena se reevalúa cada vez que se observa el contacto (maestra o reglas pueden cambiar).
                    estado = _resolve(conn, run_id, d, rec.ref, master)
                    if estado != "cuarentena":
                        conn.execute(text("UPDATE silver_hs_contacto SET estado_vinculo=:e, run_id=:r WHERE hs_object_id=:id"),
                                     {"e": estado, "r": run_id, "id": d["hs_object_id"]})
                        published += 1
                continue
            elif d["lastmodifieddate"] > current.lastmodifieddate:
                outcome = "actualizado"
            else:
                outcome = "conflicto_marca" if d["lastmodifieddate"] == current.lastmodifieddate else "tardio"
            conn.execute(text("INSERT OR IGNORE INTO silver_hs_revision VALUES (:id,:m,:s,:o,:p,:ref,:run)"),
                         {"id": d["hs_object_id"], "m": d["lastmodifieddate"], "s": d["sha"], "o": outcome,
                          "p": payload, "ref": rec.ref, "run": run_id})
            if outcome in ("tardio", "conflicto_marca"):
                if outcome == "conflicto_marca":
                    _review(conn, run_id, d["hs_object_id"], "MISMA_MARCA_CONTENIDO_DISTINTO", {"ref": rec.ref})
                continue
            estado = _resolve(conn, run_id, d, rec.ref, master)
            conn.execute(text("""
                INSERT INTO silver_hs_contacto VALUES (:hs_object_id,:tnr_contact_key,:tnr_dataset,:customer_id_declarado,
                    :cohorte,:consentimiento,:comuna,:lifecyclestage,:createdate,:lastmodifieddate,:archivado,:estado,
                    :sha,:ref,:run)
                ON CONFLICT(hs_object_id) DO UPDATE SET tnr_contact_key=excluded.tnr_contact_key,
                    customer_id_declarado=excluded.customer_id_declarado, cohorte=excluded.cohorte,
                    consentimiento=excluded.consentimiento, comuna=excluded.comuna, lifecyclestage=excluded.lifecyclestage,
                    createdate=excluded.createdate, lastmodifieddate=excluded.lastmodifieddate,
                    archivado=excluded.archivado, estado_vinculo=excluded.estado_vinculo, sha=excluded.sha,
                    ref_bronze=excluded.ref_bronze, run_id=excluded.run_id"""),
                         {**d, "estado": estado, "ref": rec.ref, "run": run_id})
            for merged in (rec.restricted or {}).get("fusionados", []):
                _review(conn, run_id, d["hs_object_id"], "FUSION_HUBSPOT", {"id_fusionado": merged})
            published += 1
        previous = conn.execute(text("SELECT lastmodifieddate FROM hs_watermark WHERE dataset=:d AND flujo=:f"),
                                {"d": DATASET, "f": self.flujo}).scalar()
        mark = max([m for m in (previous, *observed) if m], default=None)
        if mark is None:
            mark = self.window["hasta"] if self.modo == "full" else previous
        if mark is not None:
            conn.execute(text("""INSERT INTO hs_watermark VALUES (:d,:f,:m,:h,:r)
                ON CONFLICT(dataset,flujo) DO UPDATE SET lastmodifieddate=excluded.lastmodifieddate,
                    ventana_hasta=excluded.ventana_hasta, run_id=excluded.run_id"""),
                         {"d": DATASET, "f": self.flujo, "m": mark, "h": self.window["hasta"], "r": run_id})
        return published


def _review(conn, run_id, key, motivo, evidencia):
    conn.execute(text("INSERT INTO etl_revision(run_id,fuente,id_registro,motivo,evidencia) VALUES (:r,'ext_hubspot',:k,:m,:e)"),
                 {"r": run_id, "k": key, "m": motivo, "e": json.dumps(evidencia, ensure_ascii=False)})


def _quarantine(conn, run_id, hs_id, motivo, detalle, ref):
    pending = conn.execute(text("SELECT 1 FROM hs_cuarentena WHERE hs_object_id=:h AND motivo=:m AND detalle IS :d "
                                "AND estado='pendiente'"), {"h": hs_id, "m": motivo, "d": detalle}).first()
    if pending is None:   # una sola entrada pendiente por causa: la reevaluación no duplica cuarentenas
        conn.execute(text("INSERT INTO hs_cuarentena(run_id,hs_object_id,motivo,detalle,ref_bronze) VALUES (:r,:h,:m,:d,:ref)"),
                     {"r": run_id, "h": hs_id, "m": motivo, "d": detalle, "ref": ref})


def _resolve(conn, run_id, d, ref, master) -> str:
    """Vinculación determinista por tnr_customer_id. HubSpot nunca crea ni reasigna customer_id."""
    hs_id, declared = d["hs_object_id"], d["customer_id_declarado"]
    linked = conn.execute(text("SELECT customer_id FROM ident_hubspot_customer WHERE hs_object_id=:h"), {"h": hs_id}).scalar()
    if linked is not None:
        if declared == linked:
            return "determinista"
        _review(conn, run_id, hs_id, "VINCULO_SIN_DECLARACION" if declared is None else "VINCULO_DIFERENTE",
                {"vinculado": linked, "declarado": declared})
        return "conflicto"
    if declared is None:
        return "prospecto_sin_identidad"
    if not CUSTOMER_ID.fullmatch(declared) or declared not in master:
        _quarantine(conn, run_id, hs_id, "CUSTOMER_ID_FORMATO" if not CUSTOMER_ID.fullmatch(declared)
                    else "CUSTOMER_ID_DESCONOCIDO", declared, ref)
        return "cuarentena"
    owner = conn.execute(text("SELECT hs_object_id FROM ident_hubspot_customer WHERE customer_id=:c"), {"c": declared}).scalar()
    if owner is not None:
        _review(conn, run_id, hs_id, "CUSTOMER_ID_COMPARTIDO", {"customer_id": declared, "vinculado_a": owner})
        return "conflicto"
    conn.execute(text("INSERT INTO ident_hubspot_customer VALUES (:h,:c,'tnr_customer_id',:r,:t)"),
                 {"h": hs_id, "c": declared, "r": run_id, "t": utc_now_iso()})
    conn.execute(text("UPDATE hs_cuarentena SET estado='resuelta' WHERE hs_object_id=:h AND estado='pendiente'"), {"h": hs_id})
    return "determinista"


# ------------------------------------------------------------------ operación

def init(cfg):
    engine = get_engine(cfg.warehouse_path)
    with engine.connect() as conn:
        if conn.execute(text("SELECT MAX(version) FROM int_migrations")).scalar_one() < 4:
            raise ValueError("Intelligence 4 debe estar inicializado")
    run_script(engine, "BEGIN;\n" + (cfg.sql_dir / "intelligence/005.sql").read_text(encoding="utf-8") + "\nCOMMIT;")


def ingest(cfg, modo: str, *, solape_min: int = 15, retraso_min: int = 5, api=None, now=None, reproceso=False):
    source = HubSpotContacts(modo, solape_min=solape_min, retraso_min=retraso_min, api=api, now=now)
    return _ingest(cfg, source, reproceso=reproceso)


def status(cfg) -> dict:
    with get_engine(cfg.warehouse_path).connect() as conn:
        q = lambda sql: [dict(r._mapping) for r in conn.execute(text(sql))]
        return {
            "contactos": q("SELECT cohorte, estado_vinculo, COUNT(*) AS n FROM silver_hs_contacto GROUP BY 1,2 ORDER BY 1,2"),
            "vinculos": conn.execute(text("SELECT COUNT(*) FROM ident_hubspot_customer")).scalar(),
            "customer_id_duplicados": conn.execute(text(
                "SELECT COUNT(*) FROM (SELECT customer_id FROM ident_hubspot_customer GROUP BY 1 HAVING COUNT(*)>1)")).scalar(),
            "cuarentena": q("SELECT motivo, estado, COUNT(*) AS n FROM hs_cuarentena GROUP BY 1,2"),
            "revision": q("SELECT motivo, COUNT(*) AS n FROM etl_revision WHERE fuente='ext_hubspot' GROUP BY 1"),
            "watermark": q("SELECT * FROM hs_watermark"),
            "identidades_maestras": conn.execute(text("SELECT COUNT(*) FROM vw_int_clientes")).scalar(),
        }


# ------------------------------------------------------------------ piloto (plan y siembra)

PROPERTY_GROUP = {"name": "technova", "label": "TechNova (sintético)", "displayOrder": -1}


def _enum(values):
    return [{"label": v, "value": v, "displayOrder": i, "hidden": False} for i, v in enumerate(values)]


PROPERTIES = [
    {"name": "tnr_contact_key", "label": "TNR llave sintética", "type": "string", "fieldType": "text",
     "groupName": "technova", "hasUniqueValue": True},
    {"name": "tnr_customer_id", "label": "TNR customer_id", "type": "string", "fieldType": "text",
     "groupName": "technova", "hasUniqueValue": False},
    {"name": "tnr_cohorte", "label": "TNR cohorte piloto", "type": "enumeration", "fieldType": "select",
     "groupName": "technova", "options": _enum(COHORTES)},
    {"name": "tnr_consentimiento_publicidad", "label": "TNR consentimiento publicidad", "type": "enumeration",
     "fieldType": "select", "groupName": "technova", "options": _enum(CONSENTIMIENTOS)},
    {"name": "tnr_comuna", "label": "TNR comuna", "type": "string", "fieldType": "text", "groupName": "technova"},
    {"name": "tnr_dataset", "label": "TNR dataset sintético", "type": "string", "fieldType": "text", "groupName": "technova"},
]
PILOT_SIZES = {"existente_activo": 80, "existente_inactivo": 50, "nuevo_comprador": 30, "nuevo_sin_compra": 20, "prospecto": 20}
FORBIDDEN = {"email", "phone", "mobilephone", "hs_additional_emails", "rut", "address", "date_of_birth"}


def _rank(seed: str, value: str) -> str:
    return hashlib.sha256(f"{seed}|{value}".encode()).hexdigest()


def build_pilot(cfg, *, seed: str = DATASET, corte: str = "2026-11-28", version: str | None = None) -> dict:
    """Plan determinista de 200 contactos sintéticos. No realiza llamadas de red."""
    version = version or api_version()
    with get_engine(cfg.warehouse_path).connect() as conn:
        existing = {r.customer_id: r for r in conn.execute(text(
            "SELECT customer_id, comuna, consentimiento_publicidad FROM silver_clientes WHERE estado_identidad='resuelto'"))}
        new = {r[0] for r in conn.execute(text(
            "SELECT customer_id FROM vw_int_clientes WHERE origen_datos='sintetico_2026' AND customer_id IS NOT NULL"))}
        buyers = {r[0] for r in conn.execute(text(
            "SELECT DISTINCT customer_id FROM vw_int_ventas WHERE origen_datos='sintetico_2026' "
            "AND estado_venta='confirmada' AND fecha<=:c AND customer_id IS NOT NULL"), {"c": corte})}
    pools = {"existente_activo": set(existing) & buyers, "existente_inactivo": set(existing) - buyers,
             "nuevo_comprador": new & buyers, "nuevo_sin_compra": new - buyers}
    contacts, n = [], 0
    for cohort, size in PILOT_SIZES.items():
        if cohort == "prospecto":
            picks = [None] * size
        else:
            pool = sorted(pools[cohort], key=lambda c: _rank(seed, c))
            if len(pool) < size:
                raise ValueError(f"Cohorte {cohort} insuficiente: {len(pool)} < {size}")
            picks = pool[:size]
        for i, cid in enumerate(picks):
            n += 1
            key = "TNRSYN-" + _rank(seed, f"{cohort}|{cid or i}")[:16]
            master = existing.get(cid)
            omit = cohort.startswith("existente") and i < 5      # 10 comunas omitidas a propósito
            props = {"tnr_contact_key": key, "tnr_dataset": DATASET, "tnr_cohorte": cohort,
                     "tnr_customer_id": cid or "",
                     "tnr_consentimiento_publicidad": master.consentimiento_publicidad if master else "sin_registro",
                     "tnr_comuna": "" if omit or not master or not master.comuna else master.comuna,
                     "firstname": "Contacto", "lastname": f"Sintético {n:03d}",
                     "lifecyclestage": "customer" if cohort in ("existente_activo", "existente_inactivo",
                                                                "nuevo_comprador") else "lead"}
            contacts.append({"properties": props, "prueba_atributo_omitido": omit})
    batches = [{"metodo": "POST", "ruta": f"/crm/objects/{version}/contacts/batch/upsert",
                "cuerpo": {"inputs": [{"idProperty": "tnr_contact_key", "id": c["properties"]["tnr_contact_key"],
                                       "properties": c["properties"]} for c in contacts[i:i + 100]]}}
               for i in range(0, len(contacts), 100)]
    requests_plan = [{"metodo": "POST", "ruta": f"/crm/properties/{version}/contacts/groups", "cuerpo": PROPERTY_GROUP}]
    requests_plan += [{"metodo": "POST", "ruta": f"/crm/properties/{version}/contacts", "cuerpo": p} for p in PROPERTIES]
    plan = {"dataset": DATASET, "semilla": seed, "corte_actividad": corte, "version_api": version,
            "contactos": contacts, "solicitudes": requests_plan + batches}
    plan["sha256"] = hashlib.sha256(_canonical({k: v for k, v in plan.items() if k != "sha256"})).hexdigest()
    return plan


def validate_plan(plan: dict, master: set[str] | None = None) -> dict:
    props = [c["properties"] for c in plan["contactos"]]
    counts = {c: sum(p["tnr_cohorte"] == c for p in props) for c in COHORTES}
    keys = [p["tnr_contact_key"] for p in props]
    ids = [p["tnr_customer_id"] for p in props if p["tnr_customer_id"]]
    checks = {
        "total_200": len(props) == 200,
        "cohortes": counts == PILOT_SIZES,
        "contact_key_unica_y_valida": len(set(keys)) == len(keys) and all(CONTACT_KEY.fullmatch(k) for k in keys),
        "customer_id_unico": len(set(ids)) == len(ids) == 180,
        "prospectos_sin_customer_id": all(not p["tnr_customer_id"] for p in props if p["tnr_cohorte"] == "prospecto"),
        "sin_campos_personales": not any(FORBIDDEN & set(p) for p in props),
        "dataset": all(p["tnr_dataset"] == DATASET for p in props),
        "consentimiento_valido": all(p["tnr_consentimiento_publicidad"] in CONSENTIMIENTOS for p in props),
        "lotes_max_100": all(len(r["cuerpo"].get("inputs", [])) <= 100 for r in plan["solicitudes"]),
        "propiedades_6_y_una_unica": [p["cuerpo"]["name"] for p in plan["solicitudes"]
                                      if p["ruta"].endswith("/contacts") and "name" in p["cuerpo"]] ==
                                     [p["name"] for p in PROPERTIES]
                                     and [p["name"] for p in PROPERTIES if p.get("hasUniqueValue")] == ["tnr_contact_key"],
    }
    if master is not None:
        checks["customer_id_en_maestra"] = set(ids) <= master
    return {"valido": all(checks.values()), "controles": checks, "cohortes": counts,
            "comunas_omitidas": sum(c["prueba_atributo_omitido"] for c in plan["contactos"]),
            "solicitudes": len(plan["solicitudes"])}


def _property_matches(expected: dict, actual: dict) -> list[str]:
    diffs = [k for k in ("type", "fieldType", "groupName") if actual.get(k) != expected.get(k)]
    if bool(actual.get("hasUniqueValue")) != bool(expected.get("hasUniqueValue")):
        diffs.append("hasUniqueValue")
    if "options" in expected and sorted(o["value"] for o in expected["options"]) != \
            sorted(o.get("value") for o in actual.get("options", [])):
        diffs.append("options")
    return diffs


def _verify_existing(api: HubSpotClient, request: dict) -> dict:
    """Ante un 409, lee el recurso existente y exige que cumpla el contrato."""
    body = request["cuerpo"]
    actual, _, _ = api.request("GET", f"{request['ruta']}/{body['name']}")
    if request["ruta"].endswith("/groups"):
        diffs = [] if actual.get("name") == body["name"] else ["name"]
    else:
        diffs = _property_matches(body, actual)
    if diffs:
        raise HubSpotError(f"El recurso existente {body['name']} no coincide con el contrato: {diffs}")
    return {"recurso": body["name"], "http": 409, "verificado": True}


def _check_batch(request: dict, data: dict, meta: dict) -> dict:
    """Valida cada resultado individual del upsert: un HTTP 200/207 no garantiza el éxito de todos."""
    sent = [i["id"] for i in request["cuerpo"]["inputs"]]
    by_key = {(r.get("properties") or {}).get("tnr_contact_key"): r for r in data.get("results") or []}
    errors = [{"categoria": e.get("category"), "mensaje": str(e.get("message", ""))[:200],
               "contexto": e.get("context")} for e in data.get("errors") or []]
    missing = [k for k in sent if k not in by_key or not str(by_key[k].get("id", "")).isdigit()]
    return {"ruta": request["ruta"], "http": meta["http"], "estado": data.get("status"), "enviados": len(sent),
            "confirmados": len(sent) - len(missing),
            "nuevos": sum(bool(by_key[k].get("new")) for k in sent if k in by_key),
            "sin_confirmar": missing, "errores": errors, "ms": meta["ms"],
            "ids": {k: str(by_key[k]["id"]) for k in sent if k in by_key}}


def seed(plan: dict, *, ejecutar: bool = False, api: HubSpotClient | None = None) -> dict:
    """Dry-run por defecto: no hay red. ejecutar=True requiere autorización explícita y la clave de escritura.
    Reejecutable: grupo y propiedades se verifican ante 409 y el upsert por tnr_contact_key no duplica."""
    report = validate_plan(plan)
    if not report["valido"]:
        raise ValueError(f"Plan inválido: {report['controles']}")
    if plan["sha256"] != hashlib.sha256(_canonical({k: v for k, v in plan.items() if k != "sha256"})).hexdigest():
        raise ValueError("La huella del plan no coincide con su contenido")
    if not ejecutar:
        return {"modo": "dry-run", "plan_sha256": plan["sha256"], **report,
                "solicitudes_previstas": [f"{r['metodo']} {r['ruta']}" for r in plan["solicitudes"]]}
    api = api or client("escritura")
    esquema, lotes = [], []
    for r in plan["solicitudes"]:
        if r["ruta"].endswith("/batch/upsert"):
            data, _, meta = api.request(r["metodo"], r["ruta"], r["cuerpo"])
            lotes.append(_check_batch(r, data, meta))
            continue
        try:
            _, _, meta = api.request(r["metodo"], r["ruta"], r["cuerpo"])
            esquema.append({"recurso": r["cuerpo"]["name"], "http": meta["http"], "verificado": True})
        except HubSpotError as exc:
            if "HTTP 409" not in str(exc):
                raise
            esquema.append(_verify_existing(api, r))
    total = sum(b["confirmados"] for b in lotes)
    return {"modo": "ejecutado", "plan_sha256": plan["sha256"], "esquema": esquema, "lotes": lotes,
            "contactos_confirmados": total, "contactos_esperados": len(plan["contactos"]),
            "completo": total == len(plan["contactos"]) and not any(b["errores"] for b in lotes)}


PROTECTED = {"tnr_customer_id", "tnr_dataset", "tnr_cohorte", "hs_object_id"}
CHANGEABLE = {"tnr_consentimiento_publicidad", "tnr_comuna", "lifecyclestage"}


def update_pilot_contacts(api: HubSpotClient, changes: list[dict]) -> dict:
    """Modificación controlada con la clave de escritura: solo consentimiento, comuna y lifecycle."""
    for c in changes:
        props = set(c["properties"])
        if not CONTACT_KEY.fullmatch(c["tnr_contact_key"]) or props - CHANGEABLE or props & PROTECTED:
            raise ValueError(f"Cambio no permitido para {c['tnr_contact_key']}: {sorted(props)}")
    request = {"metodo": "POST", "ruta": f"/crm/objects/{api.version}/contacts/batch/upsert",
               "cuerpo": {"inputs": [{"idProperty": "tnr_contact_key", "id": c["tnr_contact_key"],
                                      "properties": {**c["properties"], "tnr_contact_key": c["tnr_contact_key"]}}
                                     for c in changes]}}
    data, _, meta = api.request(request["metodo"], request["ruta"], request["cuerpo"])
    return _check_batch(request, data, meta)


def reconcile_archived(cfg, api: HubSpotClient | None = None) -> dict:
    """Conciliación de archivados por IDs conocidos (search no devuelve archivados).
    Lee GET contacts?archived=true solo con propiedades tnr_*; los IDs ajenos al piloto se descartan sin guardarse."""
    api = api or client("lectura")
    with get_engine(cfg.warehouse_path).connect() as conn:
        known = {r[0]: r[1] for r in conn.execute(text("SELECT hs_object_id, archivado FROM silver_hs_contacto"))}
    archived, after, pages = set(), None, 0
    while True:
        path = (f"/crm/objects/{api.version}/contacts?archived=true&limit=100&properties=tnr_contact_key,tnr_dataset"
                + (f"&after={after}" if after else ""))
        data, _, _ = api.request("GET", path)
        pages += 1
        archived |= {str(r.get("id")) for r in data.get("results", []) if str(r.get("id")) in known}
        after = ((data.get("paging") or {}).get("next") or {}).get("after")
        if not after:
            break
    newly = sorted(i for i in archived if not known[i])
    run_id = f"ext_hubspot_archivados-{datetime.now(timezone.utc):%Y%m%dT%H%M%S%f}"
    ts = utc_now_iso()
    with get_engine(cfg.warehouse_path).begin() as conn:
        conn.execute(text("INSERT INTO etl_runs(run_id,fuente,version_esquema,ts_ingesta,ts_fin,estado,n_recibidos,"
                          "n_publicados,detalle) VALUES (:r,'ext_hubspot_archivados','hubspot.v1',:t,:t,'exitoso',:n,:p,:d)"),
                     {"r": run_id, "t": ts, "n": len(archived), "p": len(newly),
                      "d": json.dumps({"paginas": pages, "ids_conocidos": len(known)})})
        for hs_id in newly:
            conn.execute(text("UPDATE silver_hs_contacto SET archivado=1, run_id=:r WHERE hs_object_id=:h"),
                         {"r": run_id, "h": hs_id})
            conn.execute(text("INSERT INTO etl_revision(run_id,fuente,id_registro,motivo,evidencia) "
                              "VALUES (:r,'ext_hubspot',:h,'ARCHIVADO_HUBSPOT',:e)"),
                         {"r": run_id, "h": hs_id, "e": json.dumps({"origen": "contacts?archived=true"})})
    return {"run_id": run_id, "paginas": pages, "ids_conocidos": len(known),
            "archivados_conocidos": len(archived), "nuevos_archivados": newly}
