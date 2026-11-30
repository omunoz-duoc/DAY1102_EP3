"""Tareas invocables (CLI y orquestador). Cada una es idempotente y devuelve un dict serializable a JSON,
apto para XCom de Airflow (PythonOperator) o para `python -m tnr ...` (BashOperator)."""
from __future__ import annotations

from pathlib import Path
from typing import Any

from tnr.common.batch import run_batch
from tnr.common.db import get_engine, run_script
from tnr.config import Config

FUENTES = ("ventas", "productos", "clientes", "despachos", "notas_credito", "postventa", "inventario",
           "movimientos_inventario", "web_historico", "web_stream")


def init(cfg: Config | None = None) -> dict[str, Any]:
    cfg = cfg or Config.from_env()
    for d in (cfg.bronze_dir, cfg.parquet_dir):
        d.mkdir(parents=True, exist_ok=True)
    engine = get_engine(cfg.warehouse_path)
    for sql in sorted(Path(cfg.sql_dir).glob("schema*.sql")):
        run_script(engine, sql.read_text(encoding="utf-8"))
    return {"warehouse": str(cfg.warehouse_path), "bronze": str(cfg.bronze_dir), "parquet": str(cfg.parquet_dir)}


def _source(fuente: str, **opts):
    if fuente == "ventas":
        from tnr.ingest.ventas import VentasSource
        return VentasSource(opts.get("input_kind") or "sql")
    if fuente == "productos":
        from tnr.ingest.productos import ProductosSource
        return ProductosSource()
    if fuente == "clientes":
        from tnr.ingest.clientes import ClientesSource
        return ClientesSource()
    if fuente == "despachos":
        from tnr.ingest.despachos import DespachosSource
        return DespachosSource()
    if fuente == "notas_credito":
        from tnr.ingest.notas_credito import NotasCreditoSource
        return NotasCreditoSource()
    if fuente == "postventa":
        from tnr.ingest.postventa import PostventaSource
        return PostventaSource()
    if fuente == "inventario":
        from tnr.ingest.inventario import InventarioSource
        return InventarioSource()
    if fuente == "web_historico":
        from tnr.ingest.web_historico import WebHistoricoSource
        return WebHistoricoSource()
    if fuente in FUENTES:
        raise NotImplementedError(f"La ingesta '{fuente}' se implementa en una fase posterior")
    raise ValueError(f"Fuente desconocida: {fuente}")


def ingest(fuente: str, *, input_kind: str | None = None, force: bool = False, reproceso: bool = False,
           file: str | None = None, cfg: Config | None = None) -> dict[str, Any]:
    cfg = cfg or Config.from_env()
    if fuente == "web_stream":      # carga continua: recuperar recepciones de Bronze sin confirmar
        return recover_web(cfg)
    if fuente == "movimientos_inventario":   # recuperar pendientes y consumir el archivo completo
        return consume_movimientos(file or "movimientos_inventario.jsonl", cfg=cfg, recuperar=True)
    return run_batch(_source(fuente, input_kind=input_kind), cfg, force=force, reproceso=reproceso).to_dict()


def publish_comercial(corte: str | None = None, cfg: Config | None = None) -> dict[str, Any]:
    from tnr.gold.comercial import publish_comercial as _publish
    cfg = cfg or Config.from_env()
    return _publish(cfg, corte or cfg.corte)


def intelligence(action: str, warehouse: Path, *, source: Path | None = None,
                 manifest: Path | None = None, reference: Path | None = None,
                 through_seq: int | None = None, page_size: int = 1000,
                 start: str | None = None, end: str | None = None,
                 delivery_id: str | None = None, run_id: str | None = None,
                 cfg: Config | None = None) -> dict[str, Any]:
    from dataclasses import replace
    from tnr.ingest import intelligence as pipeline

    warehouse = warehouse.resolve()
    base = cfg or Config.from_env()
    if warehouse == base.warehouse_path.resolve():
        raise ValueError("Intelligence requiere un destino explícito distinto del warehouse activo")
    isolated = replace(base, warehouse_path=warehouse, bronze_dir=warehouse.parent / "bronze",
                       parquet_dir=warehouse.parent / "parquet")
    if action == "init":
        return pipeline.initialize(isolated, reference)
    if action == "replay":
        return pipeline.replay(isolated, delivery_id)
    if action == "export":
        return pipeline.export_pending(isolated, run_id=run_id)
    options = {"until": through_seq, "page_size": page_size}
    if action == "backfill":
        options.update(start=start, end=end)
    loaders = {"full": pipeline.full, "incremental": pipeline.incremental, "backfill": pipeline.backfill}
    return loaders[action](isolated, source, manifest or source.with_name("manifiesto.json"), **options)


def external(action: str, warehouse: Path, *, source: str | None = None, corte: str | None = None,
             desde: str | None = None, solape: int = 21, reproceso: bool = False,
             cfg: Config | None = None) -> dict[str, Any]:
    from dataclasses import replace
    from datetime import date
    from pathlib import Path
    from tnr.ingest import external as pipeline

    warehouse = Path(warehouse).resolve(strict=True)
    base = cfg or Config.from_env()
    isolated = replace(base, warehouse_path=warehouse, bronze_dir=warehouse.parent / "bronze",
                       parquet_dir=warehouse.parent / "parquet")
    if action == "init":
        pipeline.init(isolated)
        return {"warehouse": str(warehouse), "migracion": 4}
    if action == "verify":
        return pipeline.verify(isolated, date.fromisoformat(corte))
    adapter = pipeline.SOURCES[source]
    if source == "clima":
        if corte is None and not reproceso:
            raise ValueError("Clima requiere --corte para fijar el límite de adquisición")
        instance = adapter(date.fromisoformat(corte) if corte else None,
                           desde=date.fromisoformat(desde) if desde else None, overlap=solape)
    else:
        if corte or desde:
            raise ValueError("--corte y --desde solo aplican a clima")
        instance = adapter()
    return pipeline.ingest(isolated, instance, reproceso=reproceso)


def ci(action: str, warehouse: Path, *, corte: str = "2026-11-28", cfg: Config | None = None) -> dict[str, Any]:
    """Fases 6 + 7: modelo dimensional, KPIs certificados, comparación temporal y oportunidades."""
    from dataclasses import replace
    from pathlib import Path
    from tnr.gold import inteligencia as pipeline

    warehouse = Path(warehouse).resolve(strict=True)
    base = cfg or Config.from_env()
    isolated = replace(base, warehouse_path=warehouse, bronze_dir=warehouse.parent / "bronze",
                       parquet_dir=warehouse.parent / "parquet")
    if action == "init":
        pipeline.init(isolated)
        return {"warehouse": str(warehouse), "migracion": 8}
    if action == "publish":
        return pipeline.publish(isolated, corte)
    return pipeline.status(isolated)


def c360(action: str, warehouse: Path, *, corte: str | None = None, modalidad: str = "retrospectiva",
         cfg: Config | None = None) -> dict[str, Any]:
    """Fases 5.3 + 5.4: Gold Cliente 360 y RFM sobre un warehouse explícito."""
    from dataclasses import replace
    from pathlib import Path
    from tnr.gold import cliente360 as pipeline

    warehouse = Path(warehouse).resolve(strict=True)
    base = cfg or Config.from_env()
    isolated = replace(base, warehouse_path=warehouse, bronze_dir=warehouse.parent / "bronze",
                       parquet_dir=warehouse.parent / "parquet")
    if action == "init":
        pipeline.init(isolated)
        return {"warehouse": str(warehouse), "migracion": 7}
    if action == "publish":
        result = pipeline.publish(isolated, corte, modalidad)
        return {k: v for k, v in result.items() if k != "conciliacion"} | {"conciliacion_diferencias": {
            k: v for k, v in result.get("conciliacion", {}).items() if k.startswith("diferencia")}}
    return pipeline.status(isolated)


def speed(action: str, warehouse: Path, *, corte: str | None = None, output: Path | None = None,
          cfg: Config | None = None) -> dict[str, Any]:
    """Fase 5.2: manifiesto de compras Online 2026 y conciliación de compras web (lectura de Speed)."""
    from dataclasses import replace
    from pathlib import Path
    from tnr.ingest import speed as pipeline

    warehouse = Path(warehouse).resolve(strict=True)
    base = cfg or Config.from_env()
    isolated = replace(base, warehouse_path=warehouse, bronze_dir=warehouse.parent / "bronze",
                       parquet_dir=warehouse.parent / "parquet")
    if action == "init":
        pipeline.init(isolated)
        return {"warehouse": str(warehouse), "migracion": 6}
    if action == "manifest":
        return pipeline.build_manifest(isolated, corte, Path(output))
    if action == "conciliar":
        return pipeline.conciliar(isolated)
    return pipeline.status(isolated)


def hubspot(action: str, warehouse: Path, *, modo: str | None = None, solape_min: int = 15,
            retraso_min: int = 5, output: Path | None = None, plan: Path | None = None, ejecutar: bool = False,
            reproceso: bool = False, cfg: Config | None = None) -> dict[str, Any]:
    """Fase 5.1. Las credenciales solo se leen del entorno (o de .env en la raíz, sin sobrescribir)."""
    import json
    from dataclasses import replace
    from pathlib import Path
    from sqlalchemy import text
    from tnr.ingest import hubspot as pipeline

    base = cfg or Config.from_env()
    pipeline.load_env_file(base.root / ".env")
    if action == "seed":
        document = json.loads(Path(plan).read_text(encoding="utf-8"))
        return pipeline.seed(document, ejecutar=ejecutar)
    warehouse = Path(warehouse).resolve(strict=True)
    isolated = replace(base, warehouse_path=warehouse, bronze_dir=warehouse.parent / "bronze",
                       parquet_dir=warehouse.parent / "parquet")
    if action == "init":
        pipeline.init(isolated)
        return {"warehouse": str(warehouse), "migracion": 5}
    if action == "status":
        return pipeline.status(isolated)
    if action == "plan":
        document = pipeline.build_pilot(isolated)
        with get_engine(isolated.warehouse_path).connect() as conn:
            master = {r[0] for r in conn.execute(text("SELECT customer_id FROM vw_int_clientes"))}
        report = pipeline.validate_plan(document, master)
        target = Path(output)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(document, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        return {"plan": str(target), "sha256": document["sha256"], **report}
    return pipeline.ingest(isolated, modo, solape_min=solape_min, retraso_min=retraso_min, reproceso=reproceso)


def recover_web(cfg: Config | None = None) -> dict[str, Any]:
    from tnr.ingest.web_stream import WebStreamReceiver
    receiver = WebStreamReceiver(cfg or Config.from_env())
    try:
        return receiver.recover()
    finally:
        receiver.close()


def close_web(minuto: str, corte_ingesta: str | None = None, cfg: Config | None = None) -> dict[str, Any]:
    from tnr.gold.web import close_minute
    return close_minute(cfg or Config.from_env(), minuto, corte_ingesta)


def serving_web(desde: str, hasta: str, cfg: Config | None = None) -> dict[str, Any]:
    from tnr.gold.web import leer_serving
    return leer_serving(cfg or Config.from_env(), desde, hasta)


def _resolve_input(path: str, cfg: Config) -> Path:
    p = Path(path)
    return p if p.exists() else cfg.input_dir / path


def consume_movimientos(file: str, *, desde: int = 1, hasta: int | None = None, recuperar: bool = False,
                        cfg: Config | None = None) -> dict[str, Any]:
    from tnr.ingest.movimientos_inventario import MovimientosConsumer
    cfg = cfg or Config.from_env()
    consumer = MovimientosConsumer(cfg)
    try:
        recuperadas = consumer.recover() if recuperar else None
        res = consumer.consume_file(_resolve_input(file, cfg), desde=desde, hasta=hasta)
    finally:
        consumer.close()
    estados: dict[str, int] = {}
    for r in res:
        estados[r["estado"]] = estados.get(r["estado"], 0) + 1
    return {"run_id": consumer.run_id, "recepciones": len(res), "estados": estados, "recuperacion": recuperadas,
            "detalle": res}


def close_stock(corte: str, corte_ingesta: str | None = None, cfg: Config | None = None) -> dict[str, Any]:
    from tnr.gold.stock import close_stock as _close
    return _close(cfg or Config.from_env(), corte, corte_ingesta)


def stock_provisional(corte: str, cfg: Config | None = None) -> dict[str, Any]:
    from tnr.gold.stock import stock_provisional as _prov
    return _prov(cfg or Config.from_env(), corte)
