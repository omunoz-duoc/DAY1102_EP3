import json
from datetime import date, datetime, time, timedelta, timezone

import pytest
from sqlalchemy import text

from tests.conftest import make_cfg
from tnr import tasks
from tnr.common.batch import Acquired
from tnr.common.contracts import RawRecord, Rejection
from tnr.common.db import get_engine, run_script
from tnr.ingest import external as ext


@pytest.fixture
def cfg(tmp_path):
    result = make_cfg(tmp_path)
    tasks.init(result)
    engine = get_engine(result.warehouse_path)
    for file in sorted((result.sql_dir / "intelligence").glob("*.sql")):
        run_script(engine, file.read_text(encoding="utf-8"))
    return result


def query(cfg, sql):
    with get_engine(cfg.warehouse_path).connect() as conn:
        return conn.execute(text(sql)).fetchall()


def geo():
    return [
        {"attributes": {"CUT_COM": f"{i%16+1:02}1{i//16+1:02}", "CUT_REG": f"{i%16+1:02}",
                        "CUT_PROV": f"{i%16+1:02}1", "COMUNA": f"Comuna {i}", "REGION": "Región", "PROVINCIA": "Provincia"}}
        for i in range(345)
    ]


def capture(adapter, name, obj):
    adapter.acquire = lambda _: Acquired({name: ext._bytes(obj)}, "fixture")
    return adapter


def test_geometry_cut_idempotence_revision_and_incomplete(cfg):
    rows = geo()
    adapter = capture(ext.Geography(), "dpa.json", {"features": rows})
    first = ext.ingest(cfg, adapter)
    assert first["publicados"] == 345
    assert ext.ingest(cfg, adapter)["estado"] == "omitido"
    assert query(cfg, "SELECT cut,typeof(cut) FROM silver_ext_geo WHERE cut='01101'") == [("01101", "text")]
    rows[0]["attributes"]["COMUNA"] = "Corrección oficial"
    second = ext.ingest(cfg, adapter)
    assert second["run_id"] != first["run_id"]
    assert query(cfg, "SELECT COUNT(*) FROM silver_ext_geo") == [(690,)]
    assert query(cfg, "SELECT COUNT(*) FROM silver_ext_geo GROUP BY run_id") == [(345,), (345,)]
    rows[-1]["attributes"]["CUT_PROV"] = "000"
    with pytest.raises(ValueError, match="incompleto"):
        ext.ingest(cfg, adapter)
    assert query(cfg, "SELECT COUNT(*) FROM silver_ext_geo") == [(690,)]
    assert query(cfg, "SELECT COUNT(*) FROM etl_rechazos WHERE fuente='ext_geo'") == [(1,)]
    assert ext.ingest(cfg, ext.Geography(), reproceso=True)["publicados"] == 345


def test_census_matches_geography_cut_and_calendar_is_point_in_time(cfg):
    rows = geo()
    ext.ingest(cfg, capture(ext.Geography(), "dpa.json", {"features": rows}))
    census = {str(int(r["attributes"]["CUT_COM"])): {
        "n_per": 7, "n_hog": 2, **{"n_edad_"+a: 1 for a in ext.AGES}} for r in rows}
    source = capture(ext.Census(), "ine.json", census)
    assert ext.ingest(cfg, source)["publicados"] == 345
    assert ext.ingest(cfg, source)["estado"] == "omitido"
    assert query(cfg, "SELECT COUNT(*) FROM silver_ext_censo WHERE typeof(cut)='text'") == [(345,)]
    events = list(ext._calendar())
    adapter = capture(ext.Calendar(), "calendario.json", events)
    assert ext.ingest(cfg, adapter)["publicados"] == 14
    assert ext.ingest(cfg, adapter)["estado"] == "omitido"
    july = ext.verify(cfg, date(2025, 7, 1))
    assert "cyberday-2025" in {e["evento_id"] for e in july["eventos"]}
    assert not any(e["evento_id"].startswith("blackfriday") for e in july["eventos"])
    assert all(e["cobertura"] == "inexistente" for e in july["eventos"])


def test_network_errors_leave_last_snapshot_intact(cfg, monkeypatch):
    ext.ingest(cfg, capture(ext.Geography(), "dpa.json", {"features": geo()}))

    def timeout(*args, **kw):
        raise ext.requests.Timeout("prueba")

    with monkeypatch.context() as m:
        m.setattr(ext.requests, "get", timeout)
        delays = []
        m.setattr(ext.time, "sleep", delays.append)
        with pytest.raises(ext.AcquisitionError):
            ext.ingest(cfg, ext.Geography())
    assert delays == [0.5, 1.0]
    assert query(cfg, "SELECT COUNT(*) FROM silver_ext_geo") == [(345,)]
    assert query(cfg, "SELECT COUNT(*) FROM etl_runs WHERE fuente='ext_geo' AND estado='fallido'") == [(1,)]


@pytest.mark.parametrize(("value", "hours"), [("2025-04-05", 25), ("2026-09-06", 23)])
def test_era5_dst_y_precipitacion_nula(value, hours):
    day = date.fromisoformat(value)
    start = datetime.combine(day, time.min, ext.ZONE).astimezone(timezone.utc)
    points = [[(start+timedelta(hours=i)).replace(tzinfo=None).isoformat(timespec="minutes"), 15.0, 0.0]
              for i in range(hours)]
    adapter = ext.Weather(day)
    row = {"fecha": value, "cell": [-33.5,-70.75], "horas": json.dumps(points)}
    assert adapter.clean(row)["horas"] == hours
    points[-1][-1] = None
    row["horas"] = json.dumps(points)
    assert isinstance(adapter.normalize(RawRecord("fixture", row, value)), Rejection)


def test_solapamiento_de_eventos_no_multiplica_ventas(cfg):
    with get_engine(cfg.warehouse_path).begin() as conn:
        conn.execute(text("""INSERT INTO etl_runs(run_id,fuente,version_esquema,ts_ingesta,estado)
            VALUES('base','fixture','1','2025-06-01','exitoso')"""))
        conn.execute(text("""
            INSERT INTO silver_ventas (id_venta,fecha,cantidad,precio_unitario_clp,costo_unitario_clp,
                canal,estado_venta,id_producto,id_tienda,ciudad_tienda,id_pedido_omnicanal,
                estado_vinculo_cliente,fila_origen,run_id)
            VALUES ('V000001','2025-06-03',2,101,42,'Online','confirmada','P001','T01',
                'Santiago','PED-V000001','pendiente',1,'base')
        """))
        # Dos versiones ERA5 del mismo día (solape) y una posterior al corte.
        for run, ts, temp in (("c1", "2025-06-01", 10.0), ("c2", "2025-06-02", 11.0), ("c3", "2025-07-01", 99.0)):
            conn.execute(text("""INSERT INTO etl_runs(run_id,fuente,version_esquema,ts_ingesta,estado)
                VALUES(:r,'ext_clima','clima.v1',:ts,'exitoso')"""), {"r": run, "ts": ts})
            conn.execute(text("""INSERT INTO silver_ext_clima VALUES(:r,:p,'2025-06-03','era5',
                -33.45,-70.67,-33.5,-70.75,24,1.0,:t,0.0,'fixture')"""), {"r": run, "p": ext.POINT, "t": temp})
    events = list(ext._calendar())
    events.append({**events[0], "evento_id": "otra-campania-2025"})
    adapter = capture(ext.Calendar(), "calendario.json", events)
    adapter.expected = 15
    ext.ingest(cfg, adapter)
    result = ext.verify(cfg, date(2025, 6, 4))
    assert result["conservacion"] == [dict(origen_datos="historico_2025",filas=1,ids=1,confirmadas=1,unidades=2,
                                            bruto_clp=202,costo_clp=84)]
    assert result["cobertura_geo"][0]["ventas_en_dia_evento"] == 1
    assert result["cobertura_geo"][0]["ventas_con_clima"] == 1
    with get_engine(cfg.warehouse_path).begin() as conn:
        # Solo queda la versión ingerida después del corte: no está disponible.
        conn.execute(text("DELETE FROM silver_ext_clima WHERE run_id IN ('c1','c2')"))
    missing = ext.verify(cfg, date(2025, 6, 4))["cobertura_geo"][0]
    assert (missing["ventas_con_clima"], missing["dias_venta_sin_clima"]) == (0, 1)
    assert {e["cobertura"] for e in result["eventos"] if e["evento_id"] in
            {"cyberday-2025","otra-campania-2025"}} == {"parcial"}
