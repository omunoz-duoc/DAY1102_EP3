"""Prepare the dashboard demo on a newly provisioned data volume."""
from dataclasses import replace
from http.server import ThreadingHTTPServer
from threading import Thread

from data.postventa_mock import PostventaHandler
from tnr import tasks
from tnr.config import Config


def main() -> None:
    cfg = Config.from_env()
    tasks.init(cfg)
    marker = cfg.warehouse_path.with_suffix(".seeded")
    if marker.exists():
        print("Demo data already available")
        return

    for fuente in ("ventas", "productos", "clientes", "despachos", "notas_credito", "web_historico", "inventario"):
        print(f"Loading {fuente}")
        tasks.ingest(fuente, cfg=cfg)

    # Use the same HTTP pipeline as the standalone Postventa mock.
    with ThreadingHTTPServer(("127.0.0.1", 0), PostventaHandler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            url = f"http://127.0.0.1:{server.server_port}/ordenes"
            tasks.ingest("postventa", cfg=replace(cfg, postventa_url=url))
        finally:
            server.shutdown()
            thread.join()

    comercial = tasks.publish_comercial(cfg=cfg)
    tasks.ingest("movimientos_inventario", cfg=cfg)
    tasks.close_stock("2025-12-26T12:05:00-03:00", cfg=cfg)
    marker.write_text(comercial["publish_id"] + "\n", encoding="utf-8")
    print(f"Demo data ready. Commercial publication: {comercial['publish_id']}")


if __name__ == "__main__":
    main()
