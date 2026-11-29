"""Publicación atómica del SQLite, su manifiesto y sus controles canónicos."""

import hashlib
import json
import platform
import sqlite3
import sys
from contextlib import closing
from importlib.resources import files
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from zoneinfo import TZPATH

from . import __version__
from .generation import calendar_days, generate, preflight
from .reference import canonical, digest, file_hash, input_hashes, read_reference
from .validation import validate

KEYS = {
    "productos": "id_producto", "ubicaciones": "id_ubicacion", "clientes": "customer_source_id",
    "pedidos": "id_pedido_omnicanal", "ventas": "id_venta", "despachos": "id_despacho",
    "notas_credito": "id_nota", "postventa": "id_orden",
}


def _hash_rows(rows):
    result = hashlib.sha256()
    for row in rows:
        result.update((canonical(row) + "\n").encode("utf-8"))
    return result.hexdigest()


def _timezone_hash(name):
    for root in TZPATH:
        path = Path(root) / name
        if path.is_file():
            return file_hash(path)
    content = files("tzdata.zoneinfo").joinpath(*name.split("/")).read_bytes()
    return hashlib.sha256(content).hexdigest()


def _insert_state(conn, ds, days, identities):
    bounds = ds.config["calendar"]["comparison"]
    conn.executemany("INSERT INTO calendario VALUES (?, ?)", (
        (day.isoformat(), day.month in bounds["months"] and
         bounds["first_day_of_month"] <= day.day <= bounds["last_day_of_month"])
        for day in days
    ))
    for table in KEYS:
        columns = [row[1] for row in conn.execute(f"PRAGMA table_info({table})")]
        placeholders = ", ".join("?" for _ in columns)
        conn.executemany(f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})", (
            tuple(row[key] for key in columns) for _, row in sorted(ds.current[table].items())
        ))
    conn.executemany("INSERT INTO identidad_cliente VALUES (?, ?)", sorted(identities))
    # El orden de tablas también desempata altas simultáneas de maestros.
    priority = {table: i for i, table in enumerate(KEYS)}
    ordered = sorted(ds.changes, key=lambda c: (c[0], priority[c[1]], c[2], c[3]["revision"]))
    dataset_id, stream_id = ds.config["dataset_id"], ds.config["delivery"]["stream_id"]
    conn.executemany("INSERT INTO change_log VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (
        (dataset_id, stream_id, seq, entity, key, row["revision"], "UPSERT", row["created_at"],
         row["updated_at"], published, canonical(row), digest(row))
        for seq, (published, entity, key, row) in enumerate(ordered, 1)
    ))


def _summaries(conn):
    tables = {}
    counts = {}
    for table, key in {"calendario": "fecha", **KEYS, "identidad_cliente": "customer_source_id"}.items():
        tables[table] = _hash_rows(conn.execute(f"SELECT * FROM {table} ORDER BY {key}"))
        counts[table] = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    tables["estado_canonico"] = _hash_rows(conn.execute(
        "SELECT entity_type,entity_key,revision,payload_sha256 FROM estado_canonico ORDER BY 1,2"
    ))
    tables["change_log"] = _hash_rows(conn.execute("SELECT * FROM change_log ORDER BY change_seq"))
    changes, last = conn.execute("SELECT COUNT(*),MAX(change_seq) FROM change_log").fetchone()
    counts["change_log"] = changes
    counts["compras_online_speed"] = conn.execute("SELECT COUNT(*) FROM compras_online_speed").fetchone()[0]
    return counts, tables, last


def run(config, data, warehouse, output, *, smoke=False):
    """Genera un directorio nuevo. Una ejecución fallida no publica artefactos."""
    started = perf_counter()
    if output.exists():
        raise FileExistsError(f"El directorio de salida ya existe: {output}")
    original = input_hashes(data)
    ref = read_reference(data, warehouse, config["calibration_reference"])
    calendar_days(config)
    capacity = preflight(config, ref)
    prepared = perf_counter()
    dataset, days, identities = generate(config, ref, smoke)
    generated = perf_counter()
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".tnr-preparacion-", dir=output.parent) as staging:
        staged = Path(staging)
        db = staged / "origen.sqlite"
        schema = Path(__file__).with_name("schema.sql").read_text(encoding="utf-8")
        with closing(sqlite3.connect(db)) as conn:
            conn.execute("PRAGMA foreign_keys=ON")
            # DDL, datos, log, validación y metadatos comparten la transacción.
            try:
                conn.executescript("BEGIN;\n" + schema)
                _insert_state(conn, dataset, days, identities)
                metrics = validate(conn, config, ref, identities)
                counts, hashes, last = _summaries(conn)
                manifest = {
                    "manifest_version": "1.0.0", "contract_version": config["contract_version"],
                    "simulator_version": __version__, "dataset_id": config["dataset_id"],
                    "scenario_id": config["scenario_id"], "origen_datos": config["origen_datos"],
                    "stream_id": config["delivery"]["stream_id"], "modo": "full", "seed": config["seed"],
                    "python": platform.python_version(), "sqlite": sqlite3.sqlite_version,
                    "timezone_sha256": _timezone_hash(config["calendar"]["timezone"]),
                    "config_sha256": digest(config), "profile_sha256": ref.profile_sha256,
                    "identity_sha256": hashes["identidad_cliente"],
                    "masters_sha256": digest([hashes["productos"], hashes["ubicaciones"]]),
                    "calendar": config["calendar"], "historico_2025_sha256": original,
                    "change_seq_desde_exclusivo": 0, "change_seq_hasta_inclusivo": last,
                    "conteos": counts, "metricas": metrics, "capacidad_reservada": capacity,
                    "tablas_sha256_logico": hashes, "estado_sha256_logico": digest(hashes),
                    "validacion": {"integridad": "ok", "colisiones": 0, "huerfanos": 0, "bandas": "ok"},
                }
                manifest["entrega_id"] = digest([config["dataset_id"], config["delivery"]["stream_id"],
                                                 manifest["config_sha256"], manifest["estado_sha256_logico"]])
                conn.executemany("INSERT INTO metadatos VALUES (?, ?)", (
                    (key, canonical(value)) for key, value in sorted(manifest.items())
                ))
                if input_hashes(data) != original:
                    raise RuntimeError("Cambió un archivo de 2025 durante la corrida")
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        manifest["archivos"] = [{
            "ruta": db.name, "formato": "sqlite", "bytes": db.stat().st_size,
            "sha256": file_hash(db), "registros": counts,
        }]
        complete = perf_counter()
        manifest["segundos"] = {
            "referencia_y_preflight": round(prepared - started, 3),
            "generacion": round(generated - prepared, 3),
            "persistencia_y_validaciones": round(complete - generated, 3),
            "total": round(complete - started, 3),
        }
        (staged / "manifiesto.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
                                                encoding="utf-8")
        if output.exists():
            raise FileExistsError(f"El directorio de salida ya existe: {output}")
        staged.rename(output)
    return manifest
