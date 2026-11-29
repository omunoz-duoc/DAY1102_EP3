"""Adquisición de publicaciones SQLite cerradas del simulador."""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unicodedata import normalize


def canonical(value):
    return normalize("NFC", json.dumps(value, ensure_ascii=False, sort_keys=True,
                                       separators=(",", ":"), allow_nan=False))


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def file_hash(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _write(path, data):
    with path.open("xb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def inspect_manifest(source, manifest_path):
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if (manifest["manifest_version"], manifest["contract_version"], manifest["origen_datos"],
        manifest["modo"], manifest["change_seq_desde_exclusivo"]) != ("1.0.0", "1.0.0", "sintetico_2026", "full", 0):
        raise ValueError("Contrato de origen incompatible")
    files = [item for item in manifest["archivos"] if item["ruta"] == source.name and item["formato"] == "sqlite"]
    if len(files) != 1 or source.stat().st_size != files[0]["bytes"] or file_hash(source) != files[0]["sha256"]:
        raise ValueError("El SQLite no coincide con su manifiesto")
    for suffix in ("-wal", "-journal"):
        sidecar = Path(str(source) + suffix)
        if sidecar.exists() and sidecar.stat().st_size:
            raise ValueError("El origen debe ser una publicación cerrada")
    return manifest, files[0]["sha256"]


def acquire(source, manifest_path, root, lower, upper, page_size, *, expected_generation=None, window=None):
    if not 1 <= page_size <= 100_000:
        raise ValueError("Tamaño de página fuera de rango")
    source = source.resolve(strict=True)
    manifest, generation = inspect_manifest(source, manifest_path)
    if expected_generation is not None and generation != expected_generation:
        raise ValueError("Generación de origen incompatible con el cursor")
    dataset, flow = manifest["dataset_id"], manifest["stream_id"]
    root.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(source.as_uri() + "?mode=ro&immutable=1", uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN")
        meta = {row["clave"]: json.loads(row["valor"]) for row in conn.execute("SELECT * FROM metadatos")}
        for key in ("dataset_id", "stream_id", "entrega_id", "contract_version", "estado_sha256_logico",
                    "calendar", "change_seq_hasta_inclusivo", "conteos"):
            if meta[key] != manifest[key]:
                raise ValueError(f"El manifiesto difiere de metadatos: {key}")
        available, n = conn.execute("SELECT MAX(change_seq),COUNT(*) FROM change_log WHERE dataset_id=? AND stream_id=?",
                                    (dataset, flow)).fetchone()
        if (available, n) != (manifest["change_seq_hasta_inclusivo"], manifest["conteos"]["change_log"]):
            raise ValueError("El límite o conteo declarado no coincide con el log")
        stop = available if upper is None else upper
        if not 0 <= lower <= stop <= available:
            raise ValueError("Rango de adquisición inválido")
        header = {"dataset": dataset, "flujo": flow, "generacion": generation,
                  "desde": lower, "hasta": stop, "version": manifest["contract_version"],
                  "corte": manifest["calendar"]["availability_end_exclusive_utc"]}
        if window is not None:
            header["ventana"] = list(window)
        key = digest(header)
        target = root / key
        if target.is_dir():
            return target
        with TemporaryDirectory(prefix=".int-", dir=root) as tmp:
            stage = Path(tmp)
            bridge = dict(conn.execute("SELECT customer_source_id,customer_id_2025 FROM identidad_cliente"))
            _write(stage / "identidad.json", canonical(bridge).encode())
            files, last, total = [], lower, 0
            while last < stop:
                rows = conn.execute(
                    "SELECT * FROM change_log WHERE dataset_id=? AND stream_id=? "
                    "AND change_seq>? AND change_seq<=? ORDER BY change_seq LIMIT ?",
                    (dataset, flow, last, stop, page_size),
                ).fetchall()
                if not rows:
                    break
                filename = f"pagina-{len(files)+1:06}.jsonl"
                _write(stage / filename, "".join(canonical(dict(row)) + "\n" for row in rows).encode())
                files.append({"archivo": filename, "sha256": file_hash(stage / filename), "filas": len(rows)})
                total += len(rows)
                last = rows[-1]["change_seq"]
            expected = conn.execute(
                "SELECT COUNT(*) FROM change_log WHERE dataset_id=? AND stream_id=? AND change_seq>? AND change_seq<=?",
                (dataset, flow, lower, stop),
            ).fetchone()[0]
            if total != expected or file_hash(source) != generation:
                raise ValueError("El origen cambió durante la adquisición")
            _write(stage / "manifiesto.json", canonical({
                **header, "id": key, "total": total, "paginas": files,
                "identidad_sha256": file_hash(stage / "identidad.json"),
            }).encode())
            try:
                stage.rename(target)
            except OSError:
                if not target.is_dir():
                    raise
        return target


def read_delivery(path):
    header = json.loads((path / "manifiesto.json").read_text(encoding="utf-8"))
    keys = ("dataset", "flujo", "generacion", "desde", "hasta", "version", "corte")
    if "ventana" in header:
        keys += ("ventana",)
    if digest({key: header[key] for key in keys}) != header["id"] or path.name != header["id"]:
        raise ValueError("Identidad Bronze inválida")
    if file_hash(path / "identidad.json") != header["identidad_sha256"]:
        raise ValueError("Huella del puente de identidad inválida")
    return header, json.loads((path / "identidad.json").read_text(encoding="utf-8"))


def rows_from(path, header):
    last, total = header["desde"], 0
    for index, item in enumerate(header["paginas"], 1):
        if item["archivo"] != f"pagina-{index:06}.jsonl":
            raise ValueError("Nombre de página Bronze inválido")
        page = path / item["archivo"]
        if file_hash(page) != item["sha256"]:
            raise ValueError("Huella de página Bronze inválida")
        count = 0
        with page.open(encoding="utf-8") as stream:
            for line in stream:
                row = json.loads(line)
                seq = row["change_seq"]
                if (row["dataset_id"], row["stream_id"]) != (header["dataset"], header["flujo"]) or not last < seq <= header["hasta"]:
                    raise ValueError("Secuencia o flujo Bronze inválido")
                last = seq
                count += 1
                yield row
        if count != item["filas"]:
            raise ValueError("Conteo de página Bronze inválido")
        total += count
    if total != header["total"]:
        raise ValueError("Conteo de entrega Bronze inválido")
