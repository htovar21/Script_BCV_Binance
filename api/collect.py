"""Endpoint serverless de recolección cada 10–15 min hacia Neon Postgres + alertas/metas Telegram."""

from __future__ import annotations

import datetime
import hashlib
import hmac
import json
import os
import sys
import tempfile
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import parse_qs, urlparse

if os.getenv("VERCEL") or os.getenv("AWS_LAMBDA_FUNCTION_NAME"):
    os.environ.setdefault("MPLCONFIGDIR", os.path.join(tempfile.gettempdir(), "matplotlib"))

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app as bot_app
from analytics import (
    evaluar_metas_y_ganancia,
    evaluar_senal_actual,
    verificar_y_registrar_alerta,
)
from collector import (
    UTC_TZ,
    asegurar_seed_nube,
    guardar_estado_bot,
    init_db,
    leer_estado_bot,
    motor_db_actual,
    now_vet,
    recolectar_muestra,
)


def _hmac16(token: str) -> str:
    return hmac.new(token.encode("utf-8"), b"tg-webhook-bdv-v1", hashlib.sha256).hexdigest()[:16]


def _autorizado(headers: dict, qs: dict) -> bool:
    # 1. Autorización nativa Vercel Schedules (CRON_SECRET)
    cron_secret = (os.getenv("CRON_SECRET") or "").strip()
    auth = (headers.get("Authorization") or "").strip()
    if cron_secret and auth.startswith("Bearer "):
        if hmac.compare_digest(auth[7:].strip(), cron_secret):
            return True
    # 2. Autorización opcional cron-job.org (?key=...)
    key = (qs.get("key", [""])[0] or "").strip()
    if bot_app.TOKEN and key and hmac.compare_digest(key, _hmac16(bot_app.TOKEN)):
        return True
    return False


def _minutos_desde(iso_utc: str) -> float:
    if not iso_utc:
        return 99999.0
    try:
        dt = datetime.datetime.fromisoformat(iso_utc.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC_TZ)
        return (datetime.datetime.now(UTC_TZ) - dt).total_seconds() / 60.0
    except ValueError:
        return 99999.0


class handler(BaseHTTPRequestHandler):
    def _send_json(self, code: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        qs = parse_qs(urlparse(self.path).query)
        if not _autorizado(self.headers, qs):
            self._send_json(401, {"ok": False, "error": "unauthorized"})
            return

        dry = qs.get("dry", ["0"])[0] in ("1", "true", "si")
        try:
            init_db()
            seed_info = asegurar_seed_nube()
            muestras = recolectar_muestra(actualizar_archivos_git=False, incluir_pagomovil=True)
            if not muestras:
                self._send_json(500, {"ok": False, "error": "sin_muestras"})
                return

            senal = evaluar_senal_actual(muestras_actuales=muestras)
            prim = senal.get("primary") or {}
            extras = evaluar_metas_y_ganancia(prim, marcar_cumplidas=not dry)

            envios = {"metas": 0, "alerta": False, "reporte": False}
            if not dry and bot_app.bot is not None and bot_app.CHAT_ID_AUTORIZADO:
                chat_id = bot_app.CHAT_ID_AUTORIZADO
                for am in extras["alertas_metas"]:
                    bot_app.bot.send_message(chat_id, am)
                    envios["metas"] += 1

                alerta = verificar_y_registrar_alerta(senal, registrar=True)
                now_u_str = datetime.datetime.now(UTC_TZ).strftime("%Y-%m-%dT%H:%M:%S+00:00")
                if alerta:
                    bot_app.bot.send_message(chat_id, alerta)
                    guardar_estado_bot({"ultimo_reporte_utc": now_u_str})
                    envios["alerta"] = True
                else:
                    estado = leer_estado_bot()
                    ahora_v = now_vet()
                    mins = _minutos_desde(estado.get("ultimo_reporte_utc", ""))
                    if 6 <= ahora_v.hour <= 23 and mins >= 50.0:
                        bot_app.bot.send_message(chat_id, bot_app._fmt_senal_html(senal))
                        guardar_estado_bot({"ultimo_reporte_utc": now_u_str})
                        envios["reporte"] = True

            self._send_json(
                200,
                {
                    "ok": True,
                    "db": motor_db_actual(),
                    "dry": dry,
                    "seed": seed_info,
                    "ts_vet": prim.get("ts_vet"),
                    "bcv": prim.get("bcv"),
                    "p2p_buy_exec": prim.get("p2p_buy_exec"),
                    "p2p_sell_exec": prim.get("p2p_sell_exec"),
                    "pagomovil_buy": prim.get("pagomovil_buy"),
                    "pagomovil_sell": prim.get("pagomovil_sell"),
                    "envios": envios,
                },
            )
        except Exception as e:
            print(f"[!] Error en /api/collect: {e}")
            self._send_json(500, {"ok": False, "error": str(e)})
