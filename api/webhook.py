"""Webhook serverless para Vercel (respuesta instantánea en Telegram con la PC apagada)."""

from __future__ import annotations

import hashlib
import hmac
import html
import json
import os
import sys
import tempfile
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import parse_qs, urlparse

# Asegurar MPLCONFIGDIR escribible antes de importar matplotlib/analytics
if os.getenv("VERCEL") or os.getenv("AWS_LAMBDA_FUNCTION_NAME"):
    os.environ.setdefault("MPLCONFIGDIR", os.path.join(tempfile.gettempdir(), "matplotlib"))

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import telebot

import app as bot_app
from analytics import evaluar_senal_actual
from collector import recolectar_muestra, sincronizar_rapido_serverless


def get_webhook_secret(token: str) -> str:
    """Secret determinista derivado del token para no exigir variables extra en Vercel."""
    return hmac.new(token.encode("utf-8"), b"tg-webhook-bdv-v1", hashlib.sha256).hexdigest()[:32]


def _html_page(titulo: str, cuerpo_html: str) -> bytes:
    page = f"""<!doctype html>
<html lang="es">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>{html.escape(titulo)}</title>
  <style>
    body{{font-family:system-ui,-apple-system,sans-serif;background:#0f172a;color:#f8fafc;display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0;padding:20px}}
    .card{{max-width:460px;width:100%;background:#1e293b;border-radius:16px;padding:28px;box-shadow:0 20px 50px rgba(0,0,0,.35);text-align:center}}
    h1{{font-size:1.35rem;margin:0 0 12px}}
    p{{color:#cbd5e1;line-height:1.5;font-size:.95rem}}
    a.btn{{display:inline-block;margin-top:18px;background:#16a34a;color:#fff;text-decoration:none;font-weight:700;padding:13px 22px;border-radius:10px}}
    a.btn:hover{{background:#15803d}}
    .ok{{color:#4ade80;font-weight:600}}
    .warn{{color:#fbbf24;font-weight:600}}
    code{{background:#0f172a;padding:2px 6px;border-radius:5px;font-size:.88em}}
  </style>
</head>
<body>
  <div class="card">
    {cuerpo_html}
  </div>
</body>
</html>"""
    return page.encode("utf-8")


class handler(BaseHTTPRequestHandler):
    def _send(self, code: int, content_type: str, body: bytes) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, code: int, payload: dict) -> None:
        self._send(code, "application/json; charset=utf-8", json.dumps(payload).encode("utf-8"))

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        qs = parse_qs(parsed.query)

        faltan = []
        if not bot_app.TOKEN:
            faltan.append("TELEGRAM_TOKEN")
        if not bot_app.CHAT_ID_AUTORIZADO:
            faltan.append("TELEGRAM_CHAT_ID")
        if faltan or bot_app.bot is None:
            lista = ", ".join(f"<code>{v}</code>" for v in faltan)
            self._send(
                200,
                "text/html; charset=utf-8",
                _html_page(
                    "Faltan variables",
                    f"<h1>⚠️ Faltan variables en Vercel</h1>"
                    f"<p>Agrega {lista} en <b>Vercel → Settings → Environment Variables</b> y haz Redeploy.</p>",
                ),
            )
            return

        secret = get_webhook_secret(bot_app.TOKEN)

        if qs.get("cron") == ["1"]:
            key = qs.get("key", [""])[0]
            if not hmac.compare_digest(key, secret[:16]):
                self._send_json(403, {"ok": False, "error": "forbidden"})
                return
            try:
                sincronizar_rapido_serverless()
                muestras = recolectar_muestra(actualizar_archivos_git=False)
                if muestras:
                    senal = evaluar_senal_actual(muestras_actuales=muestras)
                    bot_app.bot.send_message(bot_app.CHAT_ID_AUTORIZADO, bot_app._fmt_senal_html(senal))
                    self._send_json(200, {"ok": True})
                    return
                self._send_json(500, {"ok": False, "error": "sin_muestras"})
            except Exception as e:
                print(f"[!] Error en cron webhook: {e}")
                self._send_json(500, {"ok": False, "error": str(e)})
            return

        if qs.get("setup") == ["1"]:
            host = self.headers.get("x-forwarded-host") or self.headers.get("Host") or ""
            target_url = f"https://{host}/api/webhook"
            try:
                info = bot_app.bot.get_webhook_info()
                ya_estaba = info.url == target_url
                if not ya_estaba:
                    bot_app.bot.set_webhook(url=target_url, secret_token=secret)
                    bot_app.bot.send_message(
                        bot_app.CHAT_ID_AUTORIZADO,
                        "⚡ <b>¡Bot conectado en tiempo real!</b>\n"
                        "Ya puedes tocar cualquier botón abajo y te responderé al instante.",
                        reply_markup=bot_app._menu_markup(),
                    )
                self._send(
                    200,
                    "text/html; charset=utf-8",
                    _html_page(
                        "Bot conectado",
                        "<h1>✅ ¡Listo! Webhook conectado</h1>"
                        f"<p class='ok'>URL activa: <code>{html.escape(target_url)}</code></p>"
                        "<p>Ya puedes abrir tu chat de Telegram y probar los botones.</p>",
                    ),
                )
            except Exception as e:
                self._send(
                    500,
                    "text/html; charset=utf-8",
                    _html_page(
                        "Error conectando webhook",
                        f"<h1>❌ No se pudo conectar</h1><p class='warn'>{html.escape(str(e))}</p>",
                    ),
                )
            return

        self._send(
            200,
            "text/html; charset=utf-8",
            _html_page(
                "Monitor USDT/VES",
                "<h1>🤖 Monitor USDT / Bs en línea</h1>"
                "<p>Bot listo para responder al instante en Telegram con tasas reales de BCV y Banco de Venezuela (500$ / 50$).</p>"
                "<a class='btn' href='/api/webhook?setup=1'>⚡ Activar Respuesta Instantánea en Telegram</a>",
            ),
        )

    def do_POST(self) -> None:
        if bot_app.bot is None or not bot_app.TOKEN:
            self._send_json(500, {"ok": False, "error": "missing_token"})
            return

        secret = get_webhook_secret(bot_app.TOKEN)
        header_secret = self.headers.get("X-Telegram-Bot-Api-Secret-Token", "")
        if not hmac.compare_digest(header_secret, secret):
            self._send_json(403, {"ok": False, "error": "invalid_secret"})
            return

        length = int(self.headers.get("Content-Length", "0") or 0)
        body_bytes = self.rfile.read(length)
        body_str = body_bytes.decode("utf-8", errors="replace")

        try:
            sincronizar_rapido_serverless()
            update = telebot.types.Update.de_json(body_str)
            if update is not None:
                bot_app.bot.process_new_updates([update])
        except Exception as e:
            print(f"[!] Error procesando webhook POST: {e}")

        self._send_json(200, {"ok": True})
