import json
import sqlite3
import unittest
from collections import Counter
from contextlib import closing
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from simulador.__main__ import HERE, ROOT, load_config, output_path
from simulador.generation import preflight
from simulador.reference import Reference, digest, file_hash
from simulador.storage import KEYS, run


def _config():
    return load_config(HERE / "config" / "base.json", HERE / "config" / "escenarios.json", "base", True)


def _reference():
    categories = sorted(_config()["canonical"]["sales"]["category_target_bps"])
    products = [
        dict(id_producto=f"P{i:03}", categoria=category, subcategoria=None, marca=None, costo_referencia_clp=200)
        for i, category in enumerate(categories, 1)
    ]
    sku = {(channel, p["categoria"]): Counter({p["id_producto"]: 1})
           for channel in ("Online", "Tienda") for p in products}
    stores = {(channel, category): Counter({"T01" if channel == "Tienda" else "T18": 1})
              for channel, category in sku}
    return Reference(
        products, [dict(customer_id=f"CUS-{i:06}", fecha_alta="2023-01-01") for i in range(1, 81)],
        {"T01": "Tienda", "T18": "E-commerce"},
        {"sales": {"V036988", "V999999"}, "orders": {"PED-V036988"}}, sku, stores,
        {p["id_producto"]: [(1, 377, 200), (2, 319, 230)] for p in products},
        {("Tienda", "T01"): {"entrega_en_tienda": 1}, ("Online", "T18"): {"despacho": 1}},
        dict.fromkeys(range(7), 1), digest("perfil de prueba"),
    )


class SimulatorTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = TemporaryDirectory()
        cls.addClassCleanup(cls.temp.cleanup)
        cls.root = Path(cls.temp.name)
        cls.config = _config()
        cls.ref = _reference()
        cls.input_digests = {"input-2025": digest("entrada intacta")}
        cls.first = cls.execute(cls.root / "first")

    @classmethod
    def execute(cls, output, config=None):
        with patch("simulador.storage.input_hashes", return_value=cls.input_digests), \
                patch("simulador.storage.read_reference", return_value=cls.ref):
            return run(config or cls.config, cls.root, cls.root / "reference.sqlite", output, smoke=True)

    def connect(self):
        db = self.root / "first" / "origen.sqlite"
        return sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)

    def test_reproduccion_logica_y_manifiesto(self):
        other = self.execute(self.root / "repeat")
        for key in ("entrega_id", "estado_sha256_logico", "tablas_sha256_logico", "historico_2025_sha256"):
            self.assertEqual(self.first[key], other[key], key)
        on_disk = json.loads((self.root / "first" / "manifiesto.json").read_text(encoding="utf-8"))
        self.assertEqual(on_disk, self.first)
        self.assertEqual(on_disk["archivos"][0]["sha256"], file_hash(self.root / "first" / "origen.sqlite"))

    def test_otra_semilla_no_remapea_clientes_conocidos(self):
        changed = deepcopy(self.config)
        changed["seed"] += 1
        result = self.execute(self.root / "other-seed", changed)
        self.assertNotEqual(self.first["estado_sha256_logico"], result["estado_sha256_logico"])
        with closing(self.connect()) as original, closing(sqlite3.connect(self.root / "other-seed" / "origen.sqlite")) as other:
            query = "SELECT * FROM identidad_cliente WHERE customer_id_2025 IS NOT NULL ORDER BY customer_id_2025"
            self.assertEqual(original.execute(query).fetchall(), other.execute(query).fetchall())
            self.assertEqual(other.execute("SELECT COUNT(*) FROM identidad_cliente WHERE customer_id_2025 IS NULL").fetchone()[0], 20)

    def test_calendario_integridad_y_vista_para_speed(self):
        with closing(self.connect()) as conn:
            self.assertEqual(conn.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.assertEqual(conn.execute("SELECT MIN(fecha),MAX(fecha),COUNT(*),SUM(comparable) FROM calendario").fetchone(),
                             ("2026-01-01", "2026-11-28", 332, 308))
            self.assertEqual(conn.execute("SELECT COUNT(DISTINCT fecha) FROM ventas WHERE estado_venta='confirmada'").fetchone()[0], 332)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM compras_online_speed").fetchone()[0], 252)
            self.assertEqual(self.first["metricas"]["confirmadas"], 720)

    def test_replay_del_log_y_hashes_de_payload(self):
        current = {}
        with closing(self.connect()) as conn:
            for seq, row in enumerate(conn.execute(
                "SELECT change_seq, entity_type, entity_key, revision, created_at, updated_at, "
                "published_at, payload, payload_sha256 FROM change_log ORDER BY change_seq"
            ), 1):
                n, table, key, revision, created, updated, published, payload, checksum = row
                previous = current.get((table, key))
                data = json.loads(payload)
                self.assertEqual(n, seq)
                self.assertEqual(digest(data), checksum)
                self.assertEqual(data[KEYS[table]], key)
                self.assertEqual(data["origen_datos"], "sintetico_2026")
                self.assertLessEqual(created, updated)
                self.assertLessEqual(updated, published)
                if previous:
                    self.assertEqual(previous["created_at"], created)
                    self.assertEqual(previous["revision"] + 1, revision)
                current[table, key] = data
            self.assertEqual(seq, self.first["change_seq_hasta_inclusivo"])
            for table, key in KEYS.items():
                rows = conn.execute(f"SELECT * FROM {table}")
                fields = [col[0] for col in rows.description]
                for row in rows:
                    values = dict(zip(fields, row))
                    recovered = current.pop((table, values[key]))
                    self.assertEqual(values, {col: recovered[col] for col in fields})
            self.assertEqual(current, {})

    def test_preflight_falla_con_colision_o_cupo_insuficiente(self):
        ref = deepcopy(self.ref)
        ref.domains["orders"].add("PED-V100001")
        with self.assertRaisesRegex(ValueError, "Colisión"):
            preflight(self.config, ref)
        config = deepcopy(self.config)
        config["reservations"]["sales"]["last"] = 100010
        with self.assertRaisesRegex(ValueError, "Reserva insuficiente"):
            preflight(config, self.ref)

    def test_salida_existente_se_conserva(self):
        path = self.root / "first"
        checksum = file_hash(path / "origen.sqlite")
        with self.assertRaises(FileExistsError):
            self.execute(path)
        self.assertEqual(checksum, file_hash(path / "origen.sqlite"))
        with self.assertRaisesRegex(ValueError, "salida"):
            output_path(ROOT / "data" / "nueva-salida")

    def test_fallo_transaccional_no_publica(self):
        output = self.root / "validation-failure"
        with patch("simulador.storage.validate", side_effect=ValueError("fallo de prueba")):
            with self.assertRaisesRegex(ValueError, "fallo de prueba"):
                self.execute(output)
        self.assertFalse(output.exists())
        self.assertEqual(list(self.root.glob(".tnr-preparacion-*")), [])

    def test_anomalias_de_entrega_fuera_del_generador_canonico(self):
        with self.assertRaisesRegex(ValueError, "fase posterior"):
            load_config(HERE / "config" / "base.json", HERE / "config" / "escenarios.json", "tardios", False)


if __name__ == "__main__":
    unittest.main()
