"""Genera intentos de checkout con el reloj actual y los envía al receptor web."""
from __future__ import annotations

import json
import math
import random
import time
from collections.abc import Callable
from uuid import uuid4

from requests import RequestException

from tnr.apps.productor import Post
from tnr.common.tipos import utc_now_iso

FASES = ("normal", "mobile-outage", "recovery")
ESCENARIOS = ("auto", *FASES)


def fase_actual(escenario: str, transcurrido: float, segundos_por_fase: float) -> str:
    if escenario != "auto":
        return escenario
    return FASES[int(transcurrido // segundos_por_fase) % len(FASES)]


class GeneradorCheckout:
    def __init__(self, seed: int | None = None):
        self.rng = random.Random(seed)
        # Aísla IDs entre ejecuciones incluso al usar la misma semilla.
        self.ejecucion = uuid4().hex
        self.n = 0

    def generar(self, fase: str) -> bytes:
        self.n += 1
        dispositivo = self.rng.choices(("mobile", "desktop", "tablet"), weights=(65, 30, 5))[0]
        falla_mobile = dispositivo == "mobile" and fase == "mobile-outage"
        if falla_mobile:
            probabilidad_error, latencia_min, latencia_max = 0.8, 700, 1500
        elif dispositivo == "mobile" and fase == "recovery":
            probabilidad_error, latencia_min, latencia_max = 0.05, 150, 400
        else:
            probabilidad_error, latencia_min, latencia_max = 0.02, 90, 280
        codigo = self.rng.choice((500, 502, 503)) if self.rng.random() < probabilidad_error else 200
        # Distintos intentos pueden pertenecer a la misma sesión.
        sesion = self.rng.randint(max(1, self.n - 12), self.n)
        return json.dumps({
            "id_evento": f"LIVE-{self.ejecucion}-{self.n}",
            "id_sesion": f"LIVE-SES-{self.ejecucion}-{sesion}",
            "timestamp": utc_now_iso(),
            "evento": {"tipo": "checkout_request", "pagina": "/checkout", "codigo_http": codigo,
                       "latencia_ms": self.rng.randint(latencia_min, latencia_max)},
            "usuario": {"dispositivo": dispositivo},
        }).encode()


def enviar(post: Post, body: bytes, *, reintentos: int = 2) -> tuple[bool, str]:
    """Reintenta el mismo cuerpo ante errores de transporte o respuestas transitorias."""
    for intento in range(reintentos + 1):
        try:
            status, respuesta = post(body)
        except RequestException as exc:
            resultado = f"{type(exc).__name__}: {exc}"
        else:
            estado = respuesta.get("estado")
            resultado = f"HTTP {status} · {estado or respuesta.get('error') or 'sin estado'}"
            if status == 202 and estado in ("insertada", "duplicada"):
                return True, resultado
            if status not in (408, 429) and not 500 <= status <= 599 and estado != "pendiente_silver":
                break
        if intento < reintentos:
            time.sleep(0.25 * 2 ** intento)
    return False, resultado


def simular(post: Post, *, intervalo: float, duracion: float | None, escenario: str,
            segundos_por_fase: float, seed: int | None, informar: Callable[[str], None]) -> dict:
    generador = GeneradorCheckout(seed)
    inicio = time.monotonic()
    fin = inicio + duracion if duracion is not None else math.inf
    siguiente = inicio
    fase_anterior = None
    enviados = fallidos = 0
    interrumpido = False
    try:
        while siguiente < fin:
            pausa = siguiente - time.monotonic()
            if pausa > 0:
                time.sleep(pausa)
            ahora = time.monotonic()
            if ahora >= fin:
                break
            fase = fase_actual(escenario, ahora - inicio, segundos_por_fase)
            if fase != fase_anterior:
                informar(f"Escenario: {fase}")
                fase_anterior = fase
            ok, resultado = enviar(post, generador.generar(fase))
            if ok:
                enviados += 1
            else:
                fallidos += 1
                informar(f"Evento {generador.n}: {resultado}")
            # Mantiene la cadencia sin enviar una ráfaga después de una demora.
            siguiente = max(siguiente + intervalo, time.monotonic())
    except KeyboardInterrupt:
        interrumpido = True
    return {"enviados": enviados, "fallidos": fallidos, "interrumpido": interrumpido}
