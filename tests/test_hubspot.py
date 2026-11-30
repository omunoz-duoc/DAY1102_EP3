"""Fase 5.1 · HubSpot CRM offline: conector, full, incremental, identidad, errores y piloto dry-run."""
import json
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from tests.conftest import make_cfg
from tnr import cli, tasks
from tnr.common.db import get_engine, run_script
from tnr.ingest import hubspot as hs

SECRET = "pat-na1-TEST-SECRET-0000-ffff"
NOW = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
T0 = NOW - timedelta(days=1)


def iso(dt):
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def key(i):
    return f"TNRSYN-{i:016x}"


class FakeHubSpot:
    """Transporte simulado con la semántica de contacts/search usada por el conector."""

    def __init__(self):
        self.contacts, self.script, self.seen = {}, [], []
        self.schema, self.fail_keys, self.archived = {}, set(), set()
        self.clock = T0 + timedelta(hours=1)

    def _tick(self):
        self.clock += timedelta(seconds=1)
        return iso(self.clock)

    def _upsert(self, req):
        results, errors = [], []
        for item in req["inputs"]:
            if item["id"] in self.fail_keys:
                errors.append({"status": "error", "category": "VALIDATION_ERROR", "message": "fallo simulado",
                               "context": {"id": [item["id"]]}})
                continue
            found = next((c for c in self.contacts.values() if c.get("tnr_contact_key") == item["id"]), None)
            created = found is None
            if created:
                hs_id = str(5000 + len(self.contacts))
                found = {"hs_object_id": hs_id, "createdate": self._tick()}
                self.contacts[hs_id] = found
            found.update(item["properties"], tnr_contact_key=item["id"], lastmodifieddate=self._tick())
            results.append({"id": found["hs_object_id"], "new": created,
                            "properties": {k: v for k, v in found.items() if k.startswith("tnr_")}})
        status = 207 if errors else 200
        return status, {}, json.dumps({"status": "COMPLETE", "results": results, "errors": errors}).encode()

    def _schema(self, method, url, req):
        name = url.rstrip("/").rsplit("/", 1)[-1]
        if method == "GET":
            return (200, {}, json.dumps(self.schema[name]).encode()) if name in self.schema else (404, {}, b"{}")
        if req["name"] in self.schema:
            return 409, {}, json.dumps({"category": "OBJECT_ALREADY_EXISTS", "message": "existe"}).encode()
        self.schema[req["name"]] = req
        return 201, {}, json.dumps(req).encode()

    def put(self, i, cid=None, minutes=0, dataset=hs.DATASET, **props):
        base = {"tnr_contact_key": key(i), "tnr_customer_id": cid or "", "tnr_dataset": dataset,
                "tnr_cohorte": "existente_activo", "tnr_consentimiento_publicidad": "si", "tnr_comuna": "Santiago",
                "lifecyclestage": "customer", "createdate": iso(T0), "lastmodifieddate": iso(T0 + timedelta(minutes=minutes)),
                "hs_object_id": str(1000 + i), "email": "nunca-solicitado@example.invalid"}
        base.update(props)
        self.contacts[str(1000 + i)] = base

    def __call__(self, method, url, headers, body, timeout):
        self.seen.append({"metodo": method, "url": url, "auth": headers.get("Authorization"),
                          "cuerpo": json.loads(body) if body else None})
        if self.script:
            status, hdrs, payload = self.script.pop(0)
            return status, hdrs, json.dumps(payload).encode()
        req = json.loads(body) if body else {}
        if url.endswith("/contacts/search"):
            filters = req["filterGroups"][0]["filters"]
            ds = next(f["value"] for f in filters if f["propertyName"] == "tnr_dataset")
            lo = int(next(f["value"] for f in filters if f["operator"] == "GTE"))
            hi = int(next(f["value"] for f in filters if f["operator"] == "LTE"))
            rows = sorted((c for c in self.contacts.values() if c["tnr_dataset"] == ds
                           and lo <= hs._ms(c["lastmodifieddate"]) <= hi),
                          key=lambda c: (c["lastmodifieddate"], c["hs_object_id"]))
            start, size = int(req.get("after", 0)), req["limit"]
            page = [{"id": c["hs_object_id"], "archived": False,
                     "properties": {p: c.get(p) for p in req["properties"] if p in c}} for c in rows[start:start + size]]
            out = {"total": len(rows), "results": page}
            if start + size < len(rows):
                out["paging"] = {"next": {"after": str(start + size)}}
            return 200, {"x-hubspot-ratelimit-daily-remaining": "249000"}, json.dumps(out).encode()
        if url.endswith("/contacts/batch/upsert"):
            return self._upsert(req)
        if "/crm/properties/" in url:
            return self._schema(method, url, req)
        if method == "GET" and "archived=true" in url:
            rows = [{"id": i, "archived": True, "properties": {}} for i in sorted(self.archived)]
            return 200, {}, json.dumps({"results": rows}).encode()
        return 201, {}, b"{}"


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("TNR_HUBSPOT_INGEST_TOKEN", SECRET)
    monkeypatch.setenv("TNR_HUBSPOT_SEED_TOKEN", SECRET + "-seed")
    monkeypatch.delenv("TNR_HUBSPOT_API_VERSION", raising=False)
    cfg = make_cfg(tmp_path)
    tasks.init(cfg)
    engine = get_engine(cfg.warehouse_path)
    for file in sorted((cfg.sql_dir / "intelligence").glob("*.sql")):
        run_script(engine, file.read_text(encoding="utf-8"))
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO etl_runs(run_id,fuente,version_esquema,ts_ingesta,estado) "
                          "VALUES('base','fixture','1','2025-01-01','exitoso')"))
        conn.execute(text("INSERT INTO silver_clientes VALUES (:c,'Santiago','web','2025-01-01',:k,'resuelto',1,'base')"),
                     [{"c": f"CUS-{i:06d}", "k": ("si", "no", "sin_registro")[i % 3]} for i in range(1, 11)])
    fake = FakeHubSpot()
    api = hs.HubSpotClient(SECRET, transport=fake, sleep=lambda s: None)
    return cfg, fake, api


def q(cfg, sql):
    with get_engine(cfg.warehouse_path).connect() as conn:
        return conn.execute(text(sql)).fetchall()


def run(cfg, api, modo="full", now=NOW, **kw):
    return hs.ingest(cfg, modo, api=api, now=lambda: now, **kw)


def scan_for_secret(cfg):
    hits = []
    for path in cfg.warehouse_path.parent.rglob("*"):
        if path.is_file() and SECRET.encode() in path.read_bytes():
            hits.append(path.name)
    return hits


def test_full_filtra_en_origen_vincula_y_es_idempotente(env):
    cfg, fake, api = env
    fake.put(1, "CUS-000001"); fake.put(2, "CUS-000002", minutes=1)
    fake.put(3, None, minutes=2, tnr_cohorte="prospecto", lifecyclestage="lead")
    fake.put(4, "CUS-999999", minutes=3)                 # inexistente en la maestra
    fake.put(5, "cliente-5", minutes=4)                  # formato inválido
    fake.put(6, "CUS-000002", minutes=5)                 # comparte customer_id con 2
    fake.put(7, "CUS-000003", minutes=6, dataset="otro")  # contacto preexistente fuera del piloto
    before = q(cfg, "SELECT COUNT(*) FROM vw_int_clientes")
    result = run(cfg, api)
    assert result["estado"] == "exitoso" and result["publicados"] == 6
    body = fake.seen[0]["cuerpo"]
    assert {"propertyName": "tnr_dataset", "operator": "EQ", "value": hs.DATASET} in body["filterGroups"][0]["filters"]
    assert "email" not in body["properties"] and "firstname" not in body["properties"]
    assert q(cfg, "SELECT hs_object_id, estado_vinculo FROM silver_hs_contacto ORDER BY 1") == [
        ("1001", "determinista"), ("1002", "determinista"), ("1003", "prospecto_sin_identidad"),
        ("1004", "cuarentena"), ("1005", "cuarentena"), ("1006", "conflicto")]
    assert q(cfg, "SELECT hs_object_id, customer_id FROM ident_hubspot_customer ORDER BY 1") == [
        ("1001", "CUS-000001"), ("1002", "CUS-000002")]
    assert q(cfg, "SELECT motivo FROM hs_cuarentena ORDER BY hs_object_id") == [
        ("CUSTOMER_ID_DESCONOCIDO",), ("CUSTOMER_ID_FORMATO",)]
    assert q(cfg, "SELECT motivo FROM etl_revision WHERE fuente='ext_hubspot'") == [("CUSTOMER_ID_COMPARTIDO",)]
    assert q(cfg, "SELECT COUNT(*) FROM vw_int_clientes") == before
    assert q(cfg, "SELECT lastmodifieddate FROM hs_watermark") == [(iso(T0 + timedelta(minutes=5)),)]
    assert run(cfg, api)["estado"] == "omitido"
    assert q(cfg, "SELECT COUNT(*) FROM silver_hs_revision") == [(6,)]
    assert q(cfg, "SELECT COUNT(*) FROM etl_runs WHERE fuente='ext_hubspot' AND parquet_path IS NOT NULL") == [(1,)]


def test_paginacion_y_division_de_ventana_sin_duplicar(env, monkeypatch):
    cfg, fake, api = env
    monkeypatch.setattr(hs, "PAGE_SIZE", 2)
    monkeypatch.setattr(hs, "SEARCH_CAP", 3)
    for i in range(1, 10):
        fake.put(i, f"CUS-{i:06d}", minutes=i * 7)
    assert run(cfg, api)["publicados"] == 9
    window = json.loads(next(cfg.bronze_dir.rglob("ventana.json")).read_bytes())
    assert any(w["accion"] == "dividida" for w in window["subventanas"])
    assert sum(w.get("recibidos", 0) for w in window["subventanas"]) == 9
    assert q(cfg, "SELECT COUNT(*), COUNT(DISTINCT hs_object_id) FROM silver_hs_contacto") == [(9, 9)]
    assert q(cfg, "SELECT COUNT(*) FROM ident_hubspot_customer") == [(9,)]


def test_incremental_solape_tardio_conflicto_y_cuarentena_resuelta(env):
    cfg, fake, api = env
    fake.put(1, "CUS-000001", minutes=0); fake.put(2, "CUS-000009", minutes=10); fake.put(3, "CUS-888888", minutes=20)
    run(cfg, api)
    # Cambios: 1 cambia de customer (conflicto), 2 llega con marca anterior (tardío),
    # 3 corrige su customer_id (cuarentena resuelta), 4 es nuevo.
    fake.put(1, "CUS-000004", minutes=30)
    fake.put(2, "CUS-000009", minutes=9, tnr_comuna="Temuco")
    fake.put(3, "CUS-000003", minutes=40)
    fake.put(4, None, minutes=41, tnr_cohorte="prospecto", tnr_consentimiento_publicidad="")
    result = run(cfg, api, "incremental", now=NOW + timedelta(hours=1))
    assert (result["estado"], result["publicados"]) == ("exitoso", 3)
    rows = dict(q(cfg, "SELECT hs_object_id, estado_vinculo FROM silver_hs_contacto"))
    assert rows == {"1001": "conflicto", "1002": "determinista", "1003": "determinista", "1004": "prospecto_sin_identidad"}
    assert q(cfg, "SELECT customer_id FROM ident_hubspot_customer WHERE hs_object_id='1001'") == [("CUS-000001",)]
    assert q(cfg, "SELECT comuna FROM silver_hs_contacto WHERE hs_object_id='1002'") == [("Santiago",)]
    assert q(cfg, "SELECT resultado FROM silver_hs_revision WHERE hs_object_id='1002' ORDER BY lastmodifieddate") == [
        ("tardio",), ("insertado",)]
    assert q(cfg, "SELECT estado FROM hs_cuarentena WHERE hs_object_id='1003'") == [("resuelta",)]
    assert q(cfg, "SELECT consentimiento FROM silver_hs_contacto WHERE hs_object_id='1004'") == [("sin_registro",)]
    assert q(cfg, "SELECT COUNT(*) FROM etl_alertas_calidad WHERE fuente='ext_hubspot' AND id_registro='1004' "
                  "AND campo='tnr_consentimiento_publicidad'") == [(1,)]
    assert q(cfg, "SELECT lastmodifieddate FROM hs_watermark") == [(iso(T0 + timedelta(minutes=41)),)]
    # Repetir el incremental: el solape vuelve a traer contactos ya publicados y no genera efectos.
    revisions = q(cfg, "SELECT COUNT(*) FROM silver_hs_revision")
    again = run(cfg, api, "incremental", now=NOW + timedelta(hours=2))
    assert (again["estado"], again["publicados"]) == ("exitoso", 0)
    assert q(cfg, "SELECT COUNT(*) FROM silver_hs_revision") == revisions
    filters = fake.seen[-1]["cuerpo"]["filterGroups"][0]["filters"]
    lower = int(next(f["value"] for f in filters if f["operator"] == "GTE"))
    assert lower == hs._ms(iso(T0 + timedelta(minutes=41))) - 15 * 60_000


def test_incremental_sin_full_falla_sin_publicar(env):
    cfg, fake, api = env
    with pytest.raises(hs.HubSpotError, match="full"):
        run(cfg, api, "incremental")
    assert q(cfg, "SELECT estado FROM etl_runs WHERE fuente='ext_hubspot'") == [("fallido",)]
    assert fake.seen == []


def test_reintentos_429_y_5xx_respetan_retry_after(env):
    cfg, fake, _ = env
    sleeps = []
    api = hs.HubSpotClient(SECRET, transport=fake, sleep=sleeps.append, jitter=lambda: 0.0, monotonic=lambda: 0.0)
    fake.put(1, "CUS-000001")
    fake.script = [(429, {"retry-after": "3"}, {"errorType": "RATE_LIMIT"}), (503, {}, {}), (502, {}, {})]
    assert run(cfg, api)["publicados"] == 1
    assert 3.0 in sleeps and 2.0 in sleeps and 4.0 in sleeps      # Retry-After, backoff 2^1, 2^2
    assert [c["http"] for c in api.calls] == [429, 503, 502, 200]
    assert sleeps.count(0.25) >= 3                                   # throttling de search


@pytest.mark.parametrize("status", [400, 401, 403, 404])
def test_errores_no_transitorios_fallan_sin_reintento_ni_fuga(env, status):
    cfg, fake, api = env
    fake.put(1, "CUS-000001")
    run(cfg, api)
    fake.put(1, "CUS-000001", minutes=50, tnr_comuna="Otra")
    fake.script = [(status, {}, {"category": "X", "message": f"token {SECRET} rechazado"})]
    with pytest.raises(hs.HubSpotError) as exc:
        run(cfg, api, "incremental", now=NOW + timedelta(hours=1))
    assert SECRET not in str(exc.value) and "***" in str(exc.value)
    assert len([c for c in api.calls if c["http"] == status]) == 1
    assert q(cfg, "SELECT comuna FROM silver_hs_contacto") == [("Santiago",)]
    assert q(cfg, "SELECT lastmodifieddate FROM hs_watermark") == [(iso(T0),)]
    assert q(cfg, "SELECT estado FROM etl_runs WHERE fuente='ext_hubspot' ORDER BY ts_ingesta DESC LIMIT 1") == [("fallido",)]
    assert scan_for_secret(cfg) == []


def test_fallo_a_mitad_de_paginacion_no_publica(env, monkeypatch):
    cfg, fake, _ = env
    monkeypatch.setattr(hs, "PAGE_SIZE", 2)
    api = hs.HubSpotClient(SECRET, transport=fake, sleep=lambda s: None, max_attempts=2)
    for i in range(1, 6):
        fake.put(i, f"CUS-{i:06d}", minutes=i)
    original = fake.__call__

    def flaky(method, url, headers, body, timeout, calls=[0]):
        calls[0] += 1
        if calls[0] >= 2:
            return 500, {}, b"{}"
        return original(method, url, headers, body, timeout)

    api._transport = flaky
    with pytest.raises(hs.HubSpotError, match="Agotados"):
        run(cfg, api)
    assert q(cfg, "SELECT COUNT(*) FROM silver_hs_contacto") == [(0,)]
    assert q(cfg, "SELECT COUNT(*) FROM hs_watermark") == [(0,)]
    assert not list(cfg.bronze_dir.rglob("pagina-*.json"))


def test_contrato_rechaza_y_alerta_atributos(env):
    cfg, fake, api = env
    fake.put(1, "CUS-000001", tnr_comuna="", tnr_cohorte="desconocida")
    fake.put(2, "CUS-000002", minutes=1, tnr_contact_key="sin-formato")
    fake.put(3, "CUS-000003", minutes=2)
    fake.contacts["1003"]["lastmodifieddate"] = iso(T0 + timedelta(minutes=2))
    result = run(cfg, api)
    assert (result["publicados"], result["rechazados"]) == (2, 1)
    assert q(cfg, "SELECT motivo FROM etl_rechazos WHERE fuente='ext_hubspot'") == [("CONTRATO_HUBSPOT",)]
    assert set(q(cfg, "SELECT campo, codigo FROM etl_alertas_calidad WHERE id_registro='1001'")) == {
        ("tnr_comuna", "ATRIBUTO_FALTANTE"), ("tnr_cohorte", "VALOR_INVALIDO")}
    assert q(cfg, "SELECT comuna, cohorte FROM silver_hs_contacto WHERE hs_object_id='1001'") == [(None, None)]


def test_tokens_solo_por_entorno_y_nunca_en_artefactos(env, monkeypatch, tmp_path, capsys):
    cfg, fake, _ = env
    monkeypatch.setattr(hs, "requests_transport", fake)
    fake.put(1, "CUS-000001")
    assert hs.ingest(cfg, "full", now=lambda: NOW)["publicados"] == 1
    assert fake.seen[-1]["auth"] == f"Bearer {SECRET}"            # clave de lectura para la ingesta
    assert SECRET not in repr(hs.client("lectura"))
    assert scan_for_secret(cfg) == []
    assert SECRET not in capsys.readouterr().out
    monkeypatch.delenv("TNR_HUBSPOT_INGEST_TOKEN")
    with pytest.raises(hs.HubSpotError, match="TNR_HUBSPOT_INGEST_TOKEN"):
        hs.token("lectura")
    dotenv = tmp_path / "x.env"
    dotenv.write_text("TNR_HUBSPOT_INGEST_TOKEN=desde-archivo\nTNR_HUBSPOT_SEED_TOKEN=no-sobrescribe\n", encoding="utf-8")
    assert hs.load_env_file(dotenv) == ["TNR_HUBSPOT_INGEST_TOKEN"]
    assert hs.token("escritura") == SECRET + "-seed"
    monkeypatch.setenv("TNR_HUBSPOT_API_VERSION", "2027-01")
    with pytest.raises(ValueError, match="Versión"):
        hs.api_version()


# ---------------------------------------------------------------- piloto (dry-run)

@pytest.fixture
def pilot_cfg(env):
    """Maestra mínima: 140 existentes (80 compran en 2026) y 60 altas 2026 (35 compran)."""
    cfg, fake, _ = env
    with get_engine(cfg.warehouse_path).begin() as conn:
        conn.execute(text("DELETE FROM silver_clientes"))
        conn.execute(text("INSERT INTO silver_clientes VALUES (:c,:m,'web','2025-01-01','si','resuelto',1,'base')"),
                     [{"c": f"CUS-{i:06d}", "m": "Providencia"} for i in range(1, 141)])
        ident, estado = [], []
        for i in range(1, 201):
            cid = f"CUS-{i:06d}" if i <= 140 else f"INT-{i:032x}"     # formato real de las altas 2026
            source = f"CO-{i:032x}"
            ident.append({"k": source, "c": cid})
            if i > 140:
                estado.append({"e": "clientes", "k": source, "p": json.dumps({"tipo_cohorte": "nuevo", "fecha_alta": "2026-02-01"})})
            if i <= 80 or 141 <= i <= 175:
                estado.append({"e": "ventas", "k": f"V{i:06d}", "p": json.dumps(
                    {"fecha": "2026-03-01", "estado_venta": "confirmada", "id_pedido_omnicanal": f"PED-V{i:06d}",
                     "id_producto": "P001", "id_tienda": "T01", "cantidad": 1, "precio_unitario_clp": 1000,
                     "costo_unitario_clp": 500})})
                estado.append({"e": "pedidos", "k": f"PED-V{i:06d}", "p": json.dumps(
                    {"customer_source_id": source, "canal": "Online", "modalidad_entrega": "despacho"})})
        conn.execute(text("INSERT INTO int_identidad VALUES (:k,:c)"), ident)
        conn.execute(text("INSERT INTO silver_int_estado VALUES (:e,:k,'d',1,1,'x',:p)"), estado)
    return cfg, fake


def test_plan_piloto_determinista_valido_y_sin_red(pilot_cfg, tmp_path):
    cfg, fake = pilot_cfg
    first, second = hs.build_pilot(cfg), hs.build_pilot(cfg)
    assert first["sha256"] == second["sha256"]
    report = hs.validate_plan(first, {f"CUS-{i:06d}" for i in range(1, 141)} | {f"INT-{i:032x}" for i in range(141, 201)})
    assert report["valido"], report["controles"]
    assert report["cohortes"] == hs.PILOT_SIZES and report["comunas_omitidas"] == 10
    assert report["solicitudes"] == 1 + 6 + 2
    props = [c["properties"] for c in first["contactos"]]
    new = [p for p in props if p["tnr_cohorte"].startswith("nuevo")]
    assert all(p["tnr_consentimiento_publicidad"] == "sin_registro" and p["tnr_comuna"] == "" for p in new)
    assert [p["name"] for p in hs.PROPERTIES if p.get("hasUniqueValue")] == ["tnr_contact_key"]
    dry = hs.seed(first)
    assert dry["modo"] == "dry-run" and fake.seen == []
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(first), encoding="utf-8")
    assert cli.main(["hubspot", "seed", "--plan", str(path)]) == 0
    assert fake.seen == []


def seed_client():
    return hs.client("escritura", sleep=lambda s: None)


def test_siembra_valida_contrato_lotes_y_reejecucion_idempotente(pilot_cfg, monkeypatch):
    cfg, fake = pilot_cfg
    plan = hs.build_pilot(cfg)
    monkeypatch.setattr(hs, "requests_transport", fake)
    fake.schema["technova"] = dict(hs.PROPERTY_GROUP)            # el grupo ya existe y cumple el contrato
    fake.fail_keys = {plan["contactos"][i]["properties"]["tnr_contact_key"] for i in (3, 104, 150)}
    first = hs.seed(plan, ejecutar=True, api=seed_client())
    assert first["esquema"][0] == {"recurso": "technova", "http": 409, "verificado": True}
    assert [b["http"] for b in first["lotes"]] == [207, 207]
    assert (first["contactos_confirmados"], first["completo"]) == (197, False)
    assert sorted(k for b in first["lotes"] for k in b["sin_confirmar"]) == sorted(fake.fail_keys)
    assert {s["auth"] for s in fake.seen} == {f"Bearer {SECRET}-seed"}
    # Reejecución tras corregir la causa: propiedades verificadas por 409, contactos sin duplicar.
    fake.fail_keys = set()
    second = hs.seed(plan, ejecutar=True, api=seed_client())
    assert second["completo"] and second["contactos_confirmados"] == 200
    assert all(e["http"] == 409 and e["verificado"] for e in second["esquema"])
    assert sum(b["nuevos"] for b in second["lotes"]) == 3
    assert len(fake.contacts) == 200
    assert fake.schema["tnr_contact_key"]["hasUniqueValue"] is True
    assert not fake.schema["tnr_customer_id"]["hasUniqueValue"]


def test_siembra_se_detiene_si_el_recurso_existente_no_cumple_contrato(pilot_cfg, monkeypatch):
    cfg, fake = pilot_cfg
    monkeypatch.setattr(hs, "requests_transport", fake)
    fake.schema["tnr_customer_id"] = {**hs.PROPERTIES[1], "hasUniqueValue": True}
    with pytest.raises(hs.HubSpotError, match="tnr_customer_id.*hasUniqueValue"):
        hs.seed(hs.build_pilot(cfg), ejecutar=True, api=seed_client())
    assert not [s for s in fake.seen if s["url"].endswith("/batch/upsert")]


def test_extremo_a_extremo_siembra_full_cambios_e_incremental(pilot_cfg, monkeypatch):
    cfg, fake = pilot_cfg
    plan = hs.build_pilot(cfg)
    monkeypatch.setattr(hs, "requests_transport", fake)
    fake.put(900, None, dataset="otro")                              # contacto preexistente ajeno
    assert hs.seed(plan, ejecutar=True, api=seed_client())["completo"]
    api = hs.HubSpotClient(SECRET, transport=fake, sleep=lambda s: None)
    later = fake.clock + timedelta(hours=1)
    full = run(cfg, api, now=later)
    assert full["publicados"] == 200
    st = hs.status(cfg)
    assert st["vinculos"] == 180 and st["customer_id_duplicados"] == 0
    assert sum(r["n"] for r in st["contactos"] if r["estado_vinculo"] == "prospecto_sin_identidad") == 20
    assert q(cfg, "SELECT COUNT(*) FROM silver_hs_contacto WHERE tnr_dataset<>'tnr-hubspot-piloto-v1'") == [(0,)]
    assert q(cfg, "SELECT COUNT(*) FROM silver_hs_contacto WHERE comuna IS NULL AND cohorte LIKE 'existente%'") == [(10,)]
    # Recalculo interno de HubSpot: nueva marca sin cambio de negocio → sin actualización efectiva.
    touched = next(iter(c for c in fake.contacts.values() if c.get("tnr_dataset") == hs.DATASET))
    touched["lastmodifieddate"] = fake._tick()
    quiet = run(cfg, api, "incremental", now=fake.clock + timedelta(minutes=10))
    assert quiet["publicados"] == 0
    assert q(cfg, f"SELECT lastmodifieddate FROM silver_hs_contacto WHERE hs_object_id='{touched['hs_object_id']}'") == [
        (touched["lastmodifieddate"],)]
    props = [c["properties"] for c in plan["contactos"]]
    keys = [p["tnr_contact_key"] for p in props]
    other = lambda value, options: next(o for o in options if o != value)   # siempre distinto del vigente
    changes = [{"tnr_contact_key": keys[0], "properties": {"tnr_consentimiento_publicidad":
                                                            other(props[0]["tnr_consentimiento_publicidad"], hs.CONSENTIMIENTOS)}},
               {"tnr_contact_key": keys[1], "properties": {"tnr_consentimiento_publicidad":
                                                            other(props[1]["tnr_consentimiento_publicidad"], hs.CONSENTIMIENTOS)}},
               {"tnr_contact_key": keys[2], "properties": {"tnr_comuna": other(props[2]["tnr_comuna"], ("Temuco", "Arica"))}},
               {"tnr_contact_key": keys[3], "properties": {"tnr_comuna": other(props[3]["tnr_comuna"], ("La Serena", "Arica"))}},
               {"tnr_contact_key": keys[190], "properties": {"lifecyclestage": "marketingqualifiedlead"}}]
    with pytest.raises(ValueError, match="no permitido"):
        hs.update_pilot_contacts(seed_client(), [{"tnr_contact_key": keys[0], "properties": {"tnr_customer_id": "X"}}])
    assert hs.update_pilot_contacts(seed_client(), changes)["confirmados"] == 5
    revisions = q(cfg, "SELECT COUNT(*) FROM silver_hs_revision")[0][0]
    inc = run(cfg, api, "incremental", now=fake.clock + timedelta(minutes=10))
    assert inc["publicados"] == 5
    assert q(cfg, "SELECT COUNT(*) FROM silver_hs_revision")[0][0] == revisions + 5
    assert hs.status(cfg)["vinculos"] == 180
    assert q(cfg, "SELECT lastmodifieddate FROM hs_watermark") == [(fake.clock.isoformat(timespec="milliseconds")
                                                                   .replace("+00:00", "Z"),)]
    again = run(cfg, api, "incremental", now=fake.clock + timedelta(minutes=20))
    assert again["publicados"] == 0


def test_conciliacion_de_archivados_por_ids_conocidos(env):
    cfg, fake, api = env
    fake.put(1, "CUS-000001"); fake.put(2, "CUS-000002", minutes=1)
    run(cfg, api)
    fake.archived = {"1001", "777777"}                               # 777777 es ajeno al piloto
    out = hs.reconcile_archived(cfg, api)
    assert (out["archivados_conocidos"], out["nuevos_archivados"]) == (1, ["1001"])
    assert q(cfg, "SELECT hs_object_id, archivado FROM silver_hs_contacto ORDER BY 1") == [("1001", 1), ("1002", 0)]
    assert q(cfg, "SELECT motivo FROM etl_revision WHERE motivo='ARCHIVADO_HUBSPOT'") == [("ARCHIVADO_HUBSPOT",)]
    assert hs.reconcile_archived(cfg, api)["nuevos_archivados"] == []
    assert q(cfg, "SELECT COUNT(*) FROM ident_hubspot_customer") == [(2,)]          # el vínculo se conserva


def test_cuarentena_se_reevalua_por_reproceso_sin_duplicarse(env):
    cfg, fake, api = env
    fake.put(1, "CUS-000099")                                         # aún no existe en la maestra
    fake.put(2, "INT-" + "a" * 32, minutes=1)                         # formato 2026 válido, desconocido
    run(cfg, api)
    assert q(cfg, "SELECT motivo FROM hs_cuarentena ORDER BY hs_object_id") == [
        ("CUSTOMER_ID_DESCONOCIDO",), ("CUSTOMER_ID_DESCONOCIDO",)]
    hs.ingest(cfg, "full", api=api, now=lambda: NOW, reproceso=True)  # sin cambios en la maestra
    assert q(cfg, "SELECT COUNT(*) FROM hs_cuarentena") == [(2,)]      # no duplica entradas pendientes
    with get_engine(cfg.warehouse_path).begin() as conn:
        conn.execute(text("INSERT INTO silver_clientes VALUES ('CUS-000099','Santiago','web','2025-01-01','si','resuelto',1,'base')"))
    result = hs.ingest(cfg, "full", api=api, now=lambda: NOW, reproceso=True)
    assert result["publicados"] == 1
    assert q(cfg, "SELECT hs_object_id, estado_vinculo FROM silver_hs_contacto ORDER BY 1") == [
        ("1001", "determinista"), ("1002", "cuarentena")]
    assert q(cfg, "SELECT hs_object_id, estado FROM hs_cuarentena ORDER BY 1") == [("1001", "resuelta"), ("1002", "pendiente")]
    assert len([c for c in fake.seen]) == 1                            # el reproceso no vuelve a descargar
