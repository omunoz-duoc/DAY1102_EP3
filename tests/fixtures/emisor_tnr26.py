"""Emisor DETERMINISTA de demostración (fase 5.2). Solo para pruebas y copias aisladas del warehouse.

Genera sesiones sintéticas a partir del manifiesto de ventas Online 2026 y las envía al receptor de Speed
reutilizando su cliente (tnr.apps.simulador.enviar). Los eventos son SINTÉTICOS: no son evidencia de
conversión, comportamiento ni atribución comercial. Nunca emite checkout_request.
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from sqlalchemy import text

from tnr.apps.simulador import enviar
from tnr.common.db import get_engine

ZONE = ZoneInfo("America/Santiago")
TIPOS_PERMITIDOS = {"page_view", "add_to_cart", "purchase"}


def _h(*parts) -> str:
    return hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest()[:16]


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def sample(rows: list[dict], seed: str, per_month: int = 20) -> tuple[list[dict], dict]:
    """Muestra estratificada por mes (per_month por mes) + la venta mejor rankeada de cada SKU no cubierto."""
    rank = lambda r: _h(seed, r["id_venta"])
    by_month: dict[str, list[dict]] = {}
    for r in rows:
        by_month.setdefault(r["fecha_negocio"][:7], []).append(r)
    chosen = {r["id_venta"]: r for month in by_month.values() for r in sorted(month, key=rank)[:per_month]}
    skus = {r["id_producto"] for r in chosen.values()}
    for r in sorted(rows, key=rank):
        if r["id_producto"] not in skus:
            chosen[r["id_venta"]] = r
            skus.add(r["id_producto"])
    picked = sorted(chosen.values(), key=lambda r: r["id_venta"])
    coverage = {"universo": len(rows), "muestra": len(picked), "fraccion": round(len(picked) / len(rows), 4) if rows else 0,
                "meses": f"{len({r['fecha_negocio'][:7] for r in picked})}/{len(by_month)}",
                "skus": f"{len({r['id_producto'] for r in picked})}/{len({r['id_producto'] for r in rows})}",
                "tiendas": f"{len({r['id_tienda'] for r in picked})}/{len({r['id_tienda'] for r in rows})}",
                "por_mes": {m: sum(r["fecha_negocio"][:7] == m for r in picked) for m in sorted(by_month)}}
    return picked, coverage


class Emisor:
    def __init__(self, seed: str = "tnr26-demo-v1", prefix: str = "TNR26-"):
        self.seed, self.prefix = seed, prefix
        self.payloads: list[dict] = []
        self.casos: dict[str, list[str]] = {}

    def _event(self, tag, step, session, ts, tipo, pagina, id_venta=None):
        assert tipo in TIPOS_PERMITIDOS
        evento = {"tipo": tipo, "pagina": pagina}
        if id_venta is not None:
            evento["id_venta"] = id_venta
        payload = {"id_evento": f"{self.prefix}DEMO-EVT-{_h(self.seed, tag, step)}", "id_sesion": session,
                   "timestamp": _iso(ts), "evento": evento,
                   "usuario": {"dispositivo": ("mobile", "desktop", "tablet")[int(_h(self.seed, tag), 16) % 3],
                               "navegador": "demo-sintetico"}}
        self.payloads.append(payload)
        return payload

    def session(self, tag: str, *, sku_view: str | None, purchase_ts: datetime, id_venta: str | None,
                caso: str = "normal") -> dict:
        session = f"{self.prefix}DEMO-SES-{_h(self.seed, tag)}"
        if sku_view:
            self._event(tag, 1, session, purchase_ts - timedelta(minutes=9), "page_view", f"/producto/{sku_view}")
            self._event(tag, 2, session, purchase_ts - timedelta(minutes=5), "add_to_cart", "/carro")
        purchase = self._event(tag, 3, session, purchase_ts, "purchase", "/checkout/confirmacion", id_venta)
        self.casos.setdefault(caso, []).append(purchase["id_evento"])
        return purchase

    # ---- escenarios
    def normal(self, sale: dict) -> dict:
        ts = _utc(sale["ts_confirmacion_utc"]) - timedelta(seconds=30)
        return self.session(sale["id_venta"], sku_view=sale["id_producto"], purchase_ts=ts, id_venta=sale["id_venta"])

    def duplicada(self, sale: dict) -> dict:
        ts = _utc(sale["ts_confirmacion_utc"]) + timedelta(minutes=2)
        return self.session(f"dup|{sale['id_venta']}", sku_view=None, purchase_ts=ts, id_venta=sale["id_venta"],
                            caso="duplicada")

    def sin_referencia(self, tag: str, ts: datetime, sku: str) -> dict:
        return self.session(f"sinref|{tag}", sku_view=sku, purchase_ts=ts, id_venta=None, caso="sin_referencia")

    def venta_no_valida(self, id_venta: str, fecha: str, sku: str, caso: str) -> dict:
        ts = datetime.fromisoformat(fecha + "T12:00:00").replace(tzinfo=ZONE)
        return self.session(f"{caso}|{id_venta}", sku_view=sku, purchase_ts=ts, id_venta=id_venta, caso=caso)

    def sku_discrepante(self, sale: dict, other_sku: str) -> dict:
        ts = _utc(sale["ts_confirmacion_utc"]) - timedelta(seconds=30)
        return self.session(f"sku|{sale['id_venta']}", sku_view=other_sku, purchase_ts=ts, id_venta=sale["id_venta"],
                            caso="sku_discrepante")

    def fecha_discrepante(self, sale: dict) -> dict:
        """Compra al inicio del día local siguiente: fecha distinta, dentro de la tolerancia temporal."""
        local = _utc(sale["ts_confirmacion_utc"]).astimezone(ZONE)
        ts = datetime.combine(local.date() + timedelta(days=1), datetime.min.time(), ZONE) + timedelta(minutes=5)
        return self.session(f"fecha|{sale['id_venta']}", sku_view=sale["id_producto"], purchase_ts=ts,
                            id_venta=sale["id_venta"], caso="fecha_discrepante")

    def tardia(self, id_venta: str, ts: datetime, sku: str) -> dict:
        return self.session(f"tardia|{id_venta}", sku_view=sku, purchase_ts=ts, id_venta=id_venta, caso="tardia")


def closed_minutes(cfg, payloads: list[dict]) -> list[str]:
    """Minutos de los eventos que coinciden con ventanas de checkout ya cerradas por Speed."""
    minutes = sorted({p["timestamp"][:16] + ":00Z" for p in payloads})
    with get_engine(cfg.warehouse_path).connect() as conn:
        closed = {r[0] for r in conn.execute(text("SELECT minuto_utc FROM ctl_ventanas_web"))}
    return [m for m in minutes if m in closed]


def emit(cfg, post, payloads: list[dict], *, reenviar: list[dict] = ()) -> dict:
    """Envía por el receptor de Speed. Se detiene si algún minuto coincide con una ventana cerrada
    (el receptor de Speed marcaría la ventana para reproceso con cualquier evento nuevo)."""
    if any(p["evento"]["tipo"] not in TIPOS_PERMITIDOS for p in payloads):
        raise ValueError("El emisor de demostración no emite checkout_request")
    blocked = closed_minutes(cfg, payloads)
    if blocked:
        raise ValueError(f"Eventos en {len(blocked)} minutos con ventana de checkout cerrada: emisión cancelada")
    result = {"enviados": 0, "fallidos": 0, "reenvios": 0}
    for p in [*payloads, *reenviar]:
        ok, _ = enviar(post, json.dumps(p, sort_keys=True).encode())
        result["enviados" if ok else "fallidos"] += 1
    result["reenvios"] = len(reenviar)
    return result
