"""Aceptación del simulador y de la ventana que usa el dashboard en vivo."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from requests import Timeout

from tnr import tasks
from tnr.apps import dashboard, simulador
from tnr.apps.receptor import create_app
from tests.conftest import make_cfg, query
from tests.dash_client import call


def test_simulacion_publica_y_dashboard_avanza(tmp_path, monkeypatch):
    cfg = make_cfg(tmp_path)
    tasks.init(cfg)
    receiver_app = create_app(cfg)
    receiver = receiver_app.test_client()
    app = dashboard.create_app(cfg)
    ahora = datetime.now(timezone.utc)

    class Reloj(datetime):
        @classmethod
        def now(cls, tz):
            return ahora.astimezone(tz)

    monkeypatch.setattr(dashboard, "datetime", Reloj)

    def refrescar(tick):
        respuesta = call(app, [("estado-web", "children"), ("kpis-web", "children"), ("intentos", "figure"),
                               ("tasa", "figure"), ("tabla-web", "children"), ("mix-dispositivo", "children")],
                         [("tick", "n_intervals", tick), ("modo-web", "value", "live"),
                          ("desde", "value", "2025-12-26T13:00"), ("hasta", "value", "2025-12-26T13:01")])
        return respuesta, respuesta["kpis-web"]["children"][0]["props"]["children"][1]["props"]["children"]

    assert refrescar(0)[1] == "0"
    cuerpos = []

    def post(body):
        cuerpos.append(body)
        respuesta = receiver.post("/eventos", data=body, content_type="application/json")
        if len(cuerpos) == 1:
            raise Timeout("se perdió el primer acuse")
        return respuesta.status_code, respuesta.get_json()

    # Reloj controlado para ejecutar un ciclo completo sin esperas reales.
    transcurrido = 0.0

    def dormir(segundos):
        nonlocal transcurrido
        transcurrido += segundos

    monkeypatch.setattr(simulador, "time", SimpleNamespace(monotonic=lambda: transcurrido, sleep=dormir))
    etapas = []
    resumen = simulador.simular(post, intervalo=1, duracion=3, escenario="auto", segundos_por_fase=1, seed=42,
                               informar=etapas.append)
    assert resumen == {"enviados": 3, "fallidos": 0, "interrumpido": False}
    assert etapas == ["Escenario: normal", "Escenario: mobile-outage", "Escenario: recovery"]
    assert cuerpos[0] == cuerpos[1]
    assert query(cfg, "SELECT estado, COUNT(*) FROM stream_recepciones GROUP BY estado") == [
        ("duplicada", 1), ("insertada", 3)]

    ahora = datetime.now(timezone.utc)
    actual, intentos = refrescar(1)
    assert intentos == "3"
    assert actual["intentos"]["figure"]["data"]
    assert "Último checkout recibido" in str(actual["estado-web"]["children"])
    ahora += timedelta(minutes=10)
    siguiente, intentos = refrescar(2)
    assert intentos == "0"
    assert siguiente["intentos"]["figure"]["layout"]["xaxis"]["range"] != actual["intentos"]["figure"]["layout"]["xaxis"]["range"]
    receiver_app.config["RECEIVER"].close()
