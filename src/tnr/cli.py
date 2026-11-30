"""CLI: python -m tnr <comando>."""
from __future__ import annotations

import argparse
import json
import math
import os
import sys
from pathlib import Path

from tnr import tasks


def _print(obj) -> None:
    print(json.dumps(obj, indent=2, ensure_ascii=False, default=str))


def _segundos_positivos(value: str) -> float:
    try:
        seconds = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("se requieren segundos (> 0)") from exc
    if not math.isfinite(seconds) or seconds <= 0:
        raise argparse.ArgumentTypeError("se requieren segundos finitos (> 0)")
    return seconds


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="tnr", description="TechNova Retail 360 · pipelines de datos")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init", help="Crear directorios y esquema SQL")

    ci = sub.add_parser("ci", help="Inteligencia comercial: modelo dimensional, KPIs, comparación y oportunidades")
    ci_actions = ci.add_subparsers(dest="action", required=True)
    for action in ("init", "publish", "status"):
        command = ci_actions.add_parser(action)
        command.add_argument("--warehouse", type=Path, required=True)
        if action == "publish":
            command.add_argument("--corte", default="2026-11-28")

    c360 = sub.add_parser("c360", help="Gold Cliente 360 y segmentación RFM (publicación versionada por corte)")
    c360_actions = c360.add_subparsers(dest="action", required=True)
    for action in ("init", "publish", "status"):
        command = c360_actions.add_parser(action)
        command.add_argument("--warehouse", type=Path, required=True)
        if action == "publish":
            command.add_argument("--corte", required=True, help="Fecha de corte de negocio (AAAA-MM-DD)")
            command.add_argument("--modalidad", choices=("retrospectiva", "pit"), default="retrospectiva")

    spd = sub.add_parser("speed", help="Integración digital con Speed: manifiesto y conciliación de compras web")
    spd_actions = spd.add_subparsers(dest="action", required=True)
    for action in ("init", "manifest", "conciliar", "status"):
        command = spd_actions.add_parser(action)
        command.add_argument("--warehouse", type=Path, required=True)
        if action == "manifest":
            command.add_argument("--corte", required=True, help="Fecha de negocio máxima incluida (AAAA-MM-DD)")
            command.add_argument("--output", type=Path, required=True, help="Directorio de intercambio")

    ext = sub.add_parser("external", help="Snapshots oficiales y validación comercial")
    ext_actions = ext.add_subparsers(dest="action", required=True)
    for action in ("init", "ingest", "verify"):
        command = ext_actions.add_parser(action)
        command.add_argument("--warehouse", type=Path, required=True)
        if action == "ingest":
            command.add_argument("source", choices=("geo", "censo", "calendario", "clima"))
            command.add_argument("--corte")
            command.add_argument("--desde")
            command.add_argument("--solape", type=int, default=21)
            command.add_argument("--reproceso", action="store_true")
        elif action == "verify":
            command.add_argument("--corte", required=True)

    hs = sub.add_parser("hubspot", help="HubSpot CRM: piloto sintético (tokens solo por entorno)")
    hs_actions = hs.add_subparsers(dest="action", required=True)
    for action in ("init", "ingest", "status", "plan", "seed"):
        command = hs_actions.add_parser(action)
        if action != "seed":
            command.add_argument("--warehouse", type=Path, required=True)
        if action == "ingest":
            command.add_argument("modo", choices=("full", "incremental"))
            command.add_argument("--solape-min", type=int, default=15)
            command.add_argument("--retraso-min", type=int, default=5)
            command.add_argument("--reproceso", action="store_true")
        elif action == "plan":
            command.add_argument("--output", type=Path, required=True)
        elif action == "seed":
            command.add_argument("--plan", type=Path, required=True)
            command.add_argument("--ejecutar", action="store_true",
                                 help="Escritura remota real. Sin esta bandera es dry-run, sin red.")

    intelligence = sub.add_parser("intelligence", help="Adquisición comercial desde el simulador")
    actions = intelligence.add_subparsers(dest="action", required=True)
    for action in ("init", "full", "incremental", "backfill", "replay", "export"):
        command = actions.add_parser(action)
        command.add_argument("--warehouse", required=True, type=Path)
        if action == "init":
            command.add_argument("--reference", required=True, type=Path)
        elif action == "replay":
            command.add_argument("--entrega", dest="delivery_id", required=True)
        elif action == "export":
            command.add_argument("--retry", action="store_true", help="Exportar trabajos pendientes o fallidos")
            command.add_argument("--run-id")
        else:
            command.add_argument("--source", required=True, type=Path)
            command.add_argument("--manifest", type=Path)
            command.add_argument("--through-seq", type=int)
            command.add_argument("--page-size", type=int, default=1000)
            if action == "backfill":
                command.add_argument("--from", dest="start", required=True)
                command.add_argument("--to", dest="end", required=True)

    ing = sub.add_parser("ingest", help="Ingerir una fuente a Bronze y Silver")
    ing.add_argument("fuente", choices=tasks.FUENTES)
    ing.add_argument("--input", dest="input_kind", choices=["sql", "csv"], help="Entrada de ventas (default sql)")
    ing.add_argument("--force", action="store_true", help="Republicar aunque la huella ya tenga un lote exitoso")
    ing.add_argument("--reproceso", action="store_true", help="Reconstruir desde el último Bronze exitoso")
    ing.add_argument("--file", help="Archivo JSONL para movimientos_inventario")

    pub = sub.add_parser("publish", help="Publicar marts Gold")
    pub.add_argument("dominio", choices=["comercial"])
    pub.add_argument("--corte", help="Fecha de corte YYYY-MM-DD (default TNR_CORTE)")
    srv = sub.add_parser("serve", help="Levantar el receptor HTTP")
    srv.add_argument("app", choices=["web", "dashboard"])
    srv.add_argument("--host", default="127.0.0.1")
    srv.add_argument("--port", type=int, help="default 8765 (web) / 8050 (dashboard)")

    rep = sub.add_parser("replay", help="Reenviar un JSONL al receptor (productor mínimo)")
    rep.add_argument("app", choices=["web", "movimientos"])
    rep.add_argument("--file", required=True, help="Ruta al JSONL (relativa a INPUT_DIR si no existe)")
    rep.add_argument("--url", default=os.environ.get("TNR_WEB_URL", "http://127.0.0.1:8765/eventos"))
    rep.add_argument("--desde", type=int, default=1, help="Primera línea (1-based)")
    rep.add_argument("--hasta", type=int, help="Última línea incluida")
    rep.add_argument("--delay", type=float, default=0.0, help="Segundos entre envíos")

    from tnr.apps.simulador import ESCENARIOS
    sim = sub.add_parser("simulate", help="Generar tráfico sintético de checkout en vivo")
    sim.add_argument("app", choices=["web"])
    sim.add_argument("--url", default=os.environ.get("TNR_WEB_URL", "http://127.0.0.1:8765/eventos"))
    sim.add_argument("--interval", type=_segundos_positivos, default=1.0, help="Segundos entre eventos (default 1)")
    sim.add_argument("--duration", type=_segundos_positivos, help="Segundos de simulación (default hasta Ctrl+C)")
    sim.add_argument("--scenario", choices=ESCENARIOS, default="auto", help="Fase fija o ciclo automático (default auto)")
    sim.add_argument("--phase-seconds", type=_segundos_positivos, default=60.0,
                     help="Segundos por fase automática (default 60)")
    sim.add_argument("--seed", type=int, help="Semilla para los atributos aleatorios")

    clo = sub.add_parser("close", help="Cerrar una ventana desde Bronze")
    clo.add_argument("app", choices=["web", "inventario"])
    clo.add_argument("--minuto", help="web: inicio del minuto, ej. 2025-12-26T13:00:00-03:00")
    clo.add_argument("--corte", help="inventario: corte consultado, ej. 2025-12-26T12:05:00-03:00")
    clo.add_argument("--corte-ingesta", help="Corte de ingesta (default: ahora)")

    ser = sub.add_parser("serving", help="Consultar Serving para un intervalo")
    ser.add_argument("app", choices=["web", "inventario"])
    ser.add_argument("--desde", help="web")
    ser.add_argument("--hasta", help="web")
    ser.add_argument("--corte", help="inventario")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.cmd == "external":
        from sqlalchemy.exc import SQLAlchemyError
        from tnr.ingest.external import AcquisitionError

        try:
            _print(tasks.external(**{k: v for k, v in vars(args).items() if k != "cmd"}))
        except (OSError, ValueError, KeyError, AcquisitionError, SQLAlchemyError) as exc:
            print(f"External: {exc}", file=sys.stderr)
            return 1
        return 0
    if args.cmd == "ci":
        from sqlalchemy.exc import SQLAlchemyError

        try:
            _print(tasks.ci(**{k: v for k, v in vars(args).items() if k != "cmd"}))
        except (OSError, ValueError, KeyError, SQLAlchemyError) as exc:
            print(f"CI: {exc}", file=sys.stderr)
            return 1
        return 0
    if args.cmd == "c360":
        from sqlalchemy.exc import SQLAlchemyError

        try:
            _print(tasks.c360(**{k: v for k, v in vars(args).items() if k != "cmd"}))
        except (OSError, ValueError, KeyError, SQLAlchemyError) as exc:
            print(f"C360: {exc}", file=sys.stderr)
            return 1
        return 0
    if args.cmd == "speed":
        from sqlalchemy.exc import SQLAlchemyError

        try:
            _print(tasks.speed(**{k: v for k, v in vars(args).items() if k != "cmd"}))
        except (OSError, ValueError, KeyError, SQLAlchemyError) as exc:
            print(f"Speed: {exc}", file=sys.stderr)
            return 1
        return 0
    if args.cmd == "hubspot":
        from sqlalchemy.exc import SQLAlchemyError
        from tnr.ingest.external import AcquisitionError

        arguments = {k: v for k, v in vars(args).items() if k != "cmd"}
        arguments.setdefault("warehouse", None)
        try:
            _print(tasks.hubspot(**arguments))
        except (OSError, ValueError, KeyError, AcquisitionError, SQLAlchemyError) as exc:
            print(f"HubSpot: {exc}", file=sys.stderr)
            return 1
        return 0
    if args.cmd == "intelligence":
        from sqlite3 import Error

        arguments = {k: v for k, v in vars(args).items() if k not in ("cmd", "retry")}
        try:
            result = tasks.intelligence(**arguments)
        except (OSError, ValueError, KeyError, Error) as exc:
            print(f"Intelligence: {exc}", file=sys.stderr)
            return 1
        _print(result)
        return int(any(item["estado"] == "fallido" for item in result.get("exportaciones", ())))
    try:
        if args.cmd == "init":
            _print(tasks.init())
        elif args.cmd == "ingest":
            _print(tasks.ingest(args.fuente, input_kind=args.input_kind, force=args.force, reproceso=args.reproceso,
                                file=args.file))
        elif args.cmd == "publish":
            _print(tasks.publish_comercial(args.corte))
        elif args.cmd == "serve" and args.app == "web":
            from tnr.apps.receptor import serve
            serve(host=args.host, port=args.port or 8765)
        elif args.cmd == "serve":
            from tnr.apps.dashboard import serve
            serve(host=args.host, port=args.port or 8050)
        elif args.cmd == "replay" and args.app == "movimientos":
            res = tasks.consume_movimientos(args.file, desde=args.desde, hasta=args.hasta)
            for r in res.pop("detalle"):
                print(f"{r['linea']:>4} {r['estado']:<10} {r['id_evento']} {r['id_recepcion']}")
            _print(res)
        elif args.cmd == "replay":
            from pathlib import Path
            from tnr.apps.productor import http_post, replay
            from tnr.config import Config
            path = Path(args.file)
            if not path.exists():
                path = Config.from_env().input_dir / args.file
            replay(path, http_post(args.url), desde=args.desde, hasta=args.hasta, delay=args.delay,
                   on_response=lambda n, st, b: print(f"{n:>4} {st} {b.get('estado', b.get('error'))}"
                                                      f" {b.get('id_recepcion')}", flush=True))
        elif args.cmd == "simulate":
            from tnr.apps.productor import http_post
            from tnr.apps.simulador import simular
            res = simular(http_post(args.url, timeout=2.0), intervalo=args.interval, duracion=args.duration,
                          escenario=args.scenario, segundos_por_fase=args.phase_seconds, seed=args.seed,
                          informar=lambda msg: print(msg, file=sys.stderr, flush=True))
            _print(res)
            return int(res["fallidos"] > 0)
        elif args.cmd == "close" and args.app == "inventario":
            _print(tasks.close_stock(args.corte, args.corte_ingesta))
        elif args.cmd == "close":
            _print(tasks.close_web(args.minuto, args.corte_ingesta))
        elif args.cmd == "serving" and args.app == "inventario":
            _print(tasks.stock_provisional(args.corte))
        elif args.cmd == "serving":
            _print(tasks.serving_web(args.desde, args.hasta))
    except NotImplementedError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    return 0
