import json

import pytest

from tnr import tasks
from tnr.ingest import intelligence as pipeline
from tnr.ingest.intelligence_source import canonical, digest, file_hash
from tests.conftest import make_cfg

DAY = "2026-03-01"
TS = DAY + "T15:00:00.000Z"
LATE = "2026-03-03T15:00:00.000Z"
DATASET = "fixture-2026"
GEN = "a" * 64


@pytest.fixture
def config(tmp_path):
    reference = make_cfg(tmp_path / "baseline")
    tasks.init(reference)
    with pipeline.connection(reference) as conn:
        conn.execute("INSERT INTO etl_runs(run_id,fuente,version_esquema,ts_ingesta,estado)"
                     " VALUES('legacy','fixture','1',?,'exitoso')", (TS,))
        conn.executemany("""INSERT INTO silver_clientes
            (customer_id,consentimiento_publicidad,estado_identidad,n_fichas_crm,run_id)
            VALUES(?,'sin_registro',?,1,'legacy')""",
            [(f"CUS-{i:06}", "revision" if i == 2501 else "resuelto") for i in range(1,2502)])
        conn.commit()
    cfg = make_cfg(tmp_path / "destino")
    pipeline.initialize(cfg, reference.warehouse_path)
    return cfg


def row(seq, entity, key, values, revision=1, ts=TS):
    payload = dict(values, **{pipeline.KEYS[entity][0]: key}, dataset_id=DATASET, origen_datos="sintetico_2026",
                   revision=revision, created_at=TS, updated_at=ts)
    return dict(dataset_id=DATASET, stream_id="base", change_seq=seq, entity_type=entity, entity_key=key,
                revision=revision, op="UPSERT", created_at=TS, updated_at=ts, published_at=ts,
                payload=canonical(payload), payload_sha256=digest(payload))


def product(seq, revision=1, cost=100):
    return row(seq,"productos","P001",{"categoria":"Audio","costo_referencia_clp":cost},revision)


def delivery(cfg, lower, upper, rows, generation=GEN, bridge=None, **header_options):
    header = dict(dataset=DATASET, flujo="base", generacion=generation, desde=lower, hasta=upper,
                  version="1.0.0", corte="2026-11-29T03:00:00.000Z", **header_options)
    key = digest(header)
    path = cfg.bronze_dir / pipeline.SOURCE / key
    path.mkdir(parents=True,exist_ok=True)
    (path / "identidad.json").write_text(canonical(bridge or {}),encoding="utf-8")
    page = path / "pagina-000001.jsonl"
    page.write_text("".join(canonical(r)+"\n" for r in rows),encoding="utf-8")
    (path / "manifiesto.json").write_text(canonical(dict(header,id=key,total=len(rows),
        identidad_sha256=file_hash(path/"identidad.json"),
        paginas=[dict(archivo=page.name,sha256=file_hash(page),filas=len(rows))])),encoding="utf-8")
    return path


def query(cfg, sql):
    with pipeline.connection(cfg) as conn:
        return conn.execute(sql).fetchall()


def test_revisiones_duplicadas_obsoletas_y_conflictos(config):
    pipeline.publish(config,delivery(config,0,1,[product(1,2)]),"full")
    result = pipeline.publish(config,delivery(config,1,6,[
        product(2,1),product(3,2),product(4,2,200),product(5,3,300),product(6,4,-1),
    ]),"incremental")
    assert [result[k] for k in ("obsoletos","duplicados","conflictos","actualizados","rechazados")] == [1]*5
    assert query(config,"SELECT revision FROM silver_int_estado")==[(3,)]
    assert query(config,"SELECT COUNT(*) FROM etl_rechazos WHERE fuente='intelligence'")==[(1,)]
    assert query(config,"SELECT COUNT(*) FROM etl_revision WHERE fuente='intelligence'")==[(1,)]


def test_rollback_recuperacion_y_cursor_concurrente(config, monkeypatch):
    pipeline.publish(config,delivery(config,0,1,[product(1)]),"full")
    path = delivery(config,1,2,[product(2,2)])
    competing = delivery(config,1,3,[product(2,2),product(3,3)])
    with monkeypatch.context() as m:
        def fail(*args):
            raise RuntimeError("antes del commit")
        m.setattr(pipeline,"_resolve_pending",fail)
        with pytest.raises(RuntimeError,match="antes del commit"):
            pipeline.publish(config,path,"incremental")
    assert query(config,"SELECT seq FROM int_watermark")==[(1,)]
    assert query(config,"SELECT COUNT(*) FROM int_disposiciones")==[(1,)]
    result = pipeline.publish(config,path,"incremental")
    retry = pipeline.publish(config,path,"incremental")
    assert retry["omitido"] and retry["run_id"]==result["run_id"]
    with pytest.raises(ValueError,match="cursor"):
        pipeline.publish(config,competing,"incremental")
    foreign = delivery(config,2,3,[product(3,3)],generation="b"*64)
    with pytest.raises(ValueError,match="generación"):
        pipeline.publish(config,foreign,"incremental")


def test_tardio_y_dependencia_persistente(config):
    location = row(2,"ubicaciones","T01",{"tipo":"tienda","etiqueta":"Tienda"})
    pipeline.publish(config,delivery(config,0,2,[product(1),location]),"full")
    sale = row(3,"ventas","V100000",{"id_pedido_omnicanal":"PED-V100000","id_producto":"P001",
        "id_tienda":"T01","fecha":DAY,"estado_venta":"confirmada","cantidad":1,
        "precio_unitario_clp":500,"costo_unitario_clp":200,"ts_confirmacion_utc":TS},ts=LATE)
    first = pipeline.publish(config,delivery(config,2,3,[sale]),"incremental")
    assert first["tardios"]==first["pendientes_vigentes"]==1
    order = row(4,"pedidos","PED-V100000",{"customer_source_id":None,"ts_pedido_utc":TS,
        "canal":"Tienda","modalidad_entrega":"entrega_en_tienda"},ts=LATE)
    second = pipeline.publish(config,delivery(config,3,4,[order]),"incremental")
    assert second["pendientes_resueltos"]==1 and second["pendientes_vigentes"]==0
    assert query(config,"SELECT clave FROM silver_int_estado WHERE entidad='ventas'")==[("V100000",)]
    assert query(config,"SELECT estado_identidad,COUNT(*) FROM silver_clientes GROUP BY 1")==[
        ("resuelto",2500),("revision",1)]


def test_outbox_reintenta_la_version_anterior(config, monkeypatch):
    from pathlib import Path
    from pyarrow.parquet import read_table

    first = pipeline.publish(config,delivery(config,0,1,[product(1)]),"full")
    with monkeypatch.context() as m:
        def fail(*args, **kwargs):
            raise OSError("fallo de escritura parquet")
        m.setattr(pipeline,"export_parquet",fail)
        failure = pipeline.export_pending(config, run_id=first["run_id"])
        assert failure["exportaciones"][0]["estado"]=="fallido"
    assert query(config,"SELECT seq FROM int_watermark")==[(1,)]
    pipeline.publish(config,delivery(config,1,2,[product(2,2,200)]),"incremental")
    retry = pipeline.export_pending(config,run_id=first["run_id"])
    publication = retry["exportaciones"][0]
    exported = read_table(Path(publication["ruta"])).to_pylist()
    assert publication["estado"] == "publicado" and len(exported) == 1
    assert exported[0]["revision"] == 1 and json.loads(exported[0]["payload"])["costo_referencia_clp"] == 100
    assert query(config,"SELECT seq FROM int_watermark")==[(2,)]
    assert pipeline.export_pending(config,run_id=first["run_id"])["exportaciones"] == []


def test_backfill_y_replay_conservan_cursor(config):
    location = row(2,"ubicaciones","T01",{"tipo":"tienda","etiqueta":"Tienda"})
    order = row(3,"pedidos","PED-V100000",{"customer_source_id":None,"ts_pedido_utc":TS,
        "canal":"Tienda","modalidad_entrega":"entrega_en_tienda"})
    sale = row(4,"ventas","V100000",{"id_pedido_omnicanal":"PED-V100000","id_producto":"P001",
        "id_tienda":"T01","fecha":DAY,"estado_venta":"confirmada","cantidad":1,
        "precio_unitario_clp":500,"costo_unitario_clp":200,"ts_confirmacion_utc":TS})
    rows = [product(1),location,order,sale]
    load = pipeline.publish(config,delivery(config,0,4,rows),"full")
    state = query(config,"SELECT * FROM silver_int_estado ORDER BY 1,2")
    assert pipeline.replay(config,load["entrega_id"])["omitido"]
    path = delivery(config,0,4,rows,ventana=[DAY,DAY])
    backfill = pipeline.publish(config,path,"backfill")
    assert backfill["watermark_inicial"]==backfill["watermark_final"]==4
    assert backfill["duplicados"]==backfill["fuera_ventana"]==2
    assert state == query(config,"SELECT * FROM silver_int_estado ORDER BY 1,2")
    assert query(config,"SELECT id_venta,origen_datos FROM vw_int_ventas")==[("V100000","sintetico_2026")]
    assert query(config,"SELECT COUNT(*) FROM vw_int_clientes")==[(2501,)]


def test_competencia_real_entre_escritores(config):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    pipeline.publish(config,delivery(config,0,1,[product(1)]),"full")
    paths = [delivery(config,1,2,[product(2,2)]),
             delivery(config,1,3,[product(2,2),product(3,3)])]
    gate = Barrier(2)

    def apply(path):
        gate.wait(timeout=10)
        try:
            pipeline.publish(config,path,"incremental")
        except ValueError as exc:
            assert "cursor" in str(exc)
            return "conflicto"
        return "confirmado"

    with ThreadPoolExecutor(max_workers=2) as executor:
        assert sorted(executor.map(apply, paths)) == ["confirmado","conflicto"]
    assert query(config,"SELECT COUNT(*) FROM int_entregas")==[(2,)]


def test_full_e_incremental_desde_sqlite_con_huecos(config, tmp_path):
    import sqlite3
    from contextlib import closing

    source = tmp_path / "origen.sqlite"
    manifest = tmp_path / "manifiesto.json"
    rows = [product(1),product(3,2),product(7,3),product(10,4)]
    meta = dict(dataset_id=DATASET,stream_id="base",entrega_id="fixture",
                contract_version="1.0.0",estado_sha256_logico="fixture",
                calendar={"availability_end_exclusive_utc":"2026-11-29T03:00:00.000Z"},
                change_seq_hasta_inclusivo=10,conteos={"change_log":len(rows)})
    with closing(sqlite3.connect(source)) as conn:
        conn.execute("CREATE TABLE metadatos(clave TEXT PRIMARY KEY, valor TEXT)")
        conn.execute("CREATE TABLE identidad_cliente(customer_source_id TEXT PRIMARY KEY,customer_id_2025 TEXT)")
        columns = list(rows[0])
        conn.execute("CREATE TABLE change_log (" + ",".join(columns) + ", PRIMARY KEY(change_seq))")
        conn.executemany("INSERT INTO change_log VALUES (" + ",".join("?" for _ in columns) + ")",
                         [tuple(r[c] for c in columns) for r in rows])
        conn.executemany("INSERT INTO metadatos VALUES(?,?)", [(k,canonical(v)) for k,v in meta.items()])
        conn.commit()
    manifest.write_text(canonical(dict(meta,manifest_version="1.0.0",origen_datos="sintetico_2026",
                         modo="full",change_seq_desde_exclusivo=0,archivos=[
                             dict(ruta=source.name,formato="sqlite",bytes=source.stat().st_size,sha256=file_hash(source))
                         ])),encoding="utf-8")
    other = make_cfg(tmp_path / "incremental")
    pipeline.initialize(other,config.warehouse_path)
    a = pipeline.full(config,source,manifest,page_size=1)
    first = pipeline.full(other,source,manifest,until=3,page_size=2)
    b = pipeline.incremental(other,source,manifest,page_size=3)
    assert a["paginas"]==[1,1,1,1] and first["paginas"]==b["paginas"]==[2]
    assert b["watermark_final"]==a["watermark_final"]==10
    assert pipeline.incremental(other,source,manifest)["omitido"]
    sql = "SELECT * FROM silver_int_estado ORDER BY 1,2"
    assert query(config,sql)==query(other,sql)
