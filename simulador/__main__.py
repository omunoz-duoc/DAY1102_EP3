"""CLI local independiente. Ejecutar con python -m simulador."""

import argparse
import json
import sqlite3
from pathlib import Path
from zoneinfo import ZoneInfoNotFoundError

from .storage import run

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent


def _merge(base, changes):
    if not isinstance(base, dict) or not isinstance(changes, dict):
        return changes
    return {**base, **{key: _merge(base.get(key), value) for key, value in changes.items()}}


def load_config(path, scenarios_path, scenario, smoke):
    config = json.loads(path.read_text(encoding="utf-8"))
    if config["config_version"] != "1.0.0" or config["contract_version"] != "1.0.0":
        raise ValueError("Versión de contrato o configuración sin soporte")
    if (config["origen_datos"] != "sintetico_2026" or config["allocation_mode"] != "isolated_warehouse"
            or config["delivery"]["watermark_field"] != "change_seq"):
        raise ValueError("Procedencia, modo de aislamiento o watermark incompatibles")
    if scenario != "base":
        profile = json.loads(scenarios_path.read_text(encoding="utf-8"))["scenarios"][scenario]
        if profile["layer"] != "canonical":
            raise ValueError("Los perfiles de anomalías de entrega quedan para una fase posterior")
        config = _merge(config, profile["overrides"])
        config["dataset_id"] += "-" + scenario
        config["scenario_id"] = scenario
    if any(config["delivery"][name]["enabled"] for name in ("late", "duplicates", "quality", "recovery")):
        raise ValueError("La fase canónica no aplica anomalías de entrega")
    if smoke:
        if scenario != "base":
            raise ValueError("El piloto se ejecuta sobre el escenario base")
        config["dataset_id"] += "-piloto"
        config["scenario_id"] = "piloto"
        config["canonical"]["sales"].update(
            confirmed_target=720, confirmed_band_inclusive=[720, 720], pending_target=4, cancelled_target=4,
        )
        config["canonical"]["customers"].update(new_target=20, new_band_inclusive=[20, 20])
    return config


def output_path(argument):
    output = argument.resolve()
    ignored = HERE / ".salidas"
    if output.is_relative_to(ROOT) and (not output.is_relative_to(ignored) or output == ignored):
        raise ValueError("Dentro del repo la salida debe ser un directorio nuevo bajo simulador/.salidas/")
    return output


def main(argv=None):
    parser = argparse.ArgumentParser(description="Genera el sistema de origen canónico de TNR 2026")
    parser.add_argument("--baseline-db", type=Path, required=True, help="Warehouse 2025 cerrado, leído sin escritura")
    parser.add_argument("--output", type=Path, required=True, help="Directorio nuevo, aislado, para SQLite y manifiesto")
    parser.add_argument("--config", type=Path, default=HERE / "config" / "base.json")
    parser.add_argument("--scenario-config", type=Path, default=HERE / "config" / "escenarios.json")
    parser.add_argument("--scenario", default="base")
    parser.add_argument("--smoke", action="store_true", help="Piloto aislado de 720 ventas confirmadas")
    args = parser.parse_args(argv)
    try:
        config = load_config(args.config, args.scenario_config, args.scenario, args.smoke)
        output = output_path(args.output)
        manifest = run(config, ROOT / "data", args.baseline_db, output, smoke=args.smoke)
    except (OSError, ValueError, KeyError, sqlite3.Error, ZoneInfoNotFoundError) as error:
        parser.exit(1, f"Error de simulación: {error}\n")
    print(json.dumps({
        "salida": str(output), "dataset_id": manifest["dataset_id"], "conteos": manifest["conteos"],
        "metricas": manifest["metricas"], "estado_sha256_logico": manifest["estado_sha256_logico"],
        "segundos": manifest["segundos"],
    }, ensure_ascii=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
