"""Bot de Telegram con mensajes minimalistas y exportación Excel estadística."""

from __future__ import annotations

import threading
import time
from typing import Any

import telebot
from telebot import types

from analytics import (
    calcular_perfil_dia_semana,
    calcular_perfil_horario,
    calcular_perfil_mensual,
    evaluar_senal_actual,
    generar_dashboard_temporal,
    generar_excel_estadistico,
    generar_grafica_pronostico,
    verificar_y_registrar_alerta,
)
from collector import (
    IS_SERVERLESS,
    get_alertas_activas,
    get_env_config,
    get_resumen_db,
    init_db,
    migrar_csv_legacy,
    recolectar_muestra,
    seed_historico,
    set_alertas_activas,
)

# 4 botones principales simples (cuadrícula 2x2)
BTN_PRECIO = "💵 Precio Ahora"
BTN_PRONOSTICO = "🔮 Pronóstico"
BTN_CUANDO = "📅 Cuándo Cambiar"
BTN_EXCEL = "📥 Descargar Excel"

# Aliases de botones antiguos (por si el usuario tiene el teclado anterior cacheado)
ALIAS_PRECIO = {BTN_PRECIO, "📊 Tasa y Señal (500$ / 50$)"}
ALIAS_PRONOSTICO = {BTN_PRONOSTICO}
ALIAS_CUANDO = {
    BTN_CUANDO,
    "📅 Cuándo Comprar / Vender",
    "⏰ Mejor Hora / Día / Mes",
    "📈 Tendencia y Bandas",
    "🔬 Estadística Detallada",
}
ALIAS_EXCEL = {BTN_EXCEL, "📥 Exportar Paquete CSV/ZIP"}
ALIAS_ESTADO = {"🔔 Estado y Alertas"}

CFG = get_env_config()
TOKEN = CFG["telegram_token"]
CHAT_ID_AUTORIZADO = CFG["telegram_chat_id"]

bot = telebot.TeleBot(TOKEN, parse_mode="HTML", threaded=not IS_SERVERLESS) if TOKEN else None


def es_usuario_autorizado(chat_id: int | str) -> bool:
    """Comprueba si el ID de quien escribe coincide con el dueño autorizado."""
    return bool(CHAT_ID_AUTORIZADO) and str(chat_id) == str(CHAT_ID_AUTORIZADO)


def _menu_markup() -> types.ReplyKeyboardMarkup:
    markup = types.ReplyKeyboardMarkup(resize_keyboard=True)
    markup.row(types.KeyboardButton(BTN_PRECIO), types.KeyboardButton(BTN_PRONOSTICO))
    markup.row(types.KeyboardButton(BTN_CUANDO), types.KeyboardButton(BTN_EXCEL))
    return markup


def _fmt_senal_html(senal: dict[str, Any]) -> str:
    """Formato ultra-minimalista entendible en 3 segundos por cualquier persona."""
    if not senal.get("ok"):
        return "❌ No hay datos disponibles en este momento."

    accion = senal.get("accion", "neutral")
    if accion == "compra":
        encabezado = (
            "🟢 <b>SEÑAL: BUEN MOMENTO PARA COMPRAR USDT</b>\n"
            "<i>Está más barato que el promedio reciente.</i>"
        )
    elif accion == "venta":
        encabezado = (
            "🟠 <b>SEÑAL: BUEN MOMENTO PARA VENDER USDT</b>\n"
            "<i>Están pagando más que el promedio reciente.</i>"
        )
    else:
        encabezado = (
            "⚪ <b>SEÑAL: PRECIO NORMAL (SIN PRISA)</b>\n"
            "<i>Se mantiene dentro del rango habitual.</i>"
        )

    prim = senal["primary"]
    sec = senal.get("secondary")
    eq_p = senal.get("eq_primary") or {}
    bcv = float(senal["bcv"])
    buy_m = prim.get("p2p_buy_median")
    sell_m = prim.get("p2p_sell_median")
    brecha = prim.get("brecha_sell_pct") if prim.get("brecha_sell_pct") is not None else prim.get("brecha_buy_pct")
    factor = prim.get("factor_sell") if prim.get("factor_sell") is not None else prim.get("factor_buy")

    lineas = [
        encabezado,
        "",
        f"🏛 BCV: <b>{bcv:,.2f} Bs</b>",
    ]
    if buy_m is not None:
        lineas.append(f"💵 Comprar USDT: <b>{buy_m:,.2f} Bs</b>")
    if sell_m is not None:
        lineas.append(f"💰 Vender USDT: <b>{sell_m:,.2f} Bs</b>")
    if brecha is not None and factor is not None:
        lineas.append(f"📊 Brecha: <b>{brecha:.1f}%</b> | Factor: <b>{factor:.4f}</b>")

    if eq_p.get("usdt_vender_para_cubrir") is not None:
        lineas += [
            "",
            f"💡 <b>{eq_p['tier_usd']:.0f}$ a BCV</b> ({eq_p['ves_a_bcv']:,.0f} Bs) = vendes "
            f"<b>{eq_p['usdt_vender_para_cubrir']:.2f} USDT</b> (ahorras <b>{eq_p['ahorro_usdt_cubrir']:.2f}$</b>)",
        ]

    if sec and sec.get("p2p_buy_median") is not None and sec.get("p2p_sell_median") is not None:
        lineas.append(
            f"<i>(En montos de {sec['tier_usd']:.0f}$: Compra {sec['p2p_buy_median']:,.2f} Bs | "
            f"Venta {sec['p2p_sell_median']:,.2f} Bs)</i>"
        )

    pron = senal.get("pronostico") or {}
    if pron.get("ok"):
        c = pron["corto"]
        h24 = pron["h24"]
        lineas += [
            "",
            "🔮 <b>Pronóstico:</b>",
            f"• {c['ventana']}: <b>{c['texto']}</b> (~{c['precio_bs']:,.0f} Bs)",
            f"• Próximas 24–48h: <b>{h24['texto']}</b> (~{h24['p25_bs']:,.0f} – {h24['p75_bs']:,.0f} Bs)",
            f"👉 {senal.get('consejo_simple') or pron.get('consejo_simple', '')}",
        ]
    else:
        lineas += [
            "",
            "⏰ Mejor hora habitual: <b>Comprar 8–11 AM</b> | <b>Vender 3–6 PM</b>",
        ]
    return "\n".join(lineas)


def _fmt_pronostico_html(senal: dict[str, Any]) -> str:
    """Resumen corto y entendible del pronóstico para el botón 🔮 Pronóstico / /pronostico."""
    pron = senal.get("pronostico") or {}
    if not pron.get("ok"):
        return "❌ No hay datos suficientes para generar el pronóstico ahora."

    c = pron["corto"]
    h24 = pron["h24"]
    h48 = pron["h48"]
    motivos = pron.get("motivos_simples") or []
    consejo = senal.get("consejo_simple") or pron.get("consejo_simple", "")

    lineas = [
        "<b>🔮 Pronóstico USDT / Bs</b>",
        f"Precio actual compra: <b>{pron['precio_base_bs']:,.2f} Bs</b>",
        "",
        f"• <b>{c['ventana']}:</b> {c['texto']} (~{c['precio_bs']:,.0f} Bs)",
        f"• <b>Mañana (24h):</b> {h24['texto']} (~{h24['p25_bs']:,.0f} – {h24['p75_bs']:,.0f} Bs)",
        f"• <b>Pasado mañana (48h):</b> {h48['texto']} (~{h48['p25_bs']:,.0f} – {h48['p75_bs']:,.0f} Bs)",
    ]
    if motivos:
        lineas += ["", "<b>¿Por qué?</b>"]
        for m in motivos:
            lineas.append(f"• {m}")
    lineas += [
        "",
        f"👉 <b>Consejo:</b> {consejo}",
        f"<i>Acierto histórico: ~{h24['hit_rate_pct']:.0f}% (referencia orientativa).</i>",
    ]
    return "\n".join(lineas)


def _fmt_guia_cuando_html(tier: float) -> str:
    """Resumen en lenguaje cotidiano de mejores horas, días y fechas."""
    pdow = calcular_perfil_dia_semana(tier_usd=tier)
    _, pdom = calcular_perfil_mensual(tier_usd=tier)
    ph = calcular_perfil_horario(tier_usd=tier)

    horas_c = "8:00 a 11:00 AM"
    horas_v = "3:00 a 6:00 PM"
    if not ph.empty and ph["buy_delta_media"].notna().any():
        hc = sorted(int(h) for h in ph.sort_values("buy_delta_media").head(3)["hora"].tolist())
        hv = sorted(int(h) for h in ph.sort_values("sell_delta_media", ascending=False).head(3)["hora"].tolist())
        horas_c = f"{hc[0]:02d}:00 a {hc[-1]:02d}:59 VET"
        horas_v = f"{hv[0]:02d}:00 a {hv[-1]:02d}:59 VET"

    dias_c = "Viernes, Domingo y Lunes"
    dias_v = "Martes, Miércoles y Jueves"
    if not pdow.empty and pdow["brecha_rel_media"].notna().any():
        dias_c = ", ".join(pdow.sort_values("brecha_rel_media").head(3)["dia_nombre"].tolist())
        dias_v = ", ".join(pdow.sort_values("brecha_rel_media", ascending=False).head(3)["dia_nombre"].tolist())

    fechas_c = "1 al 5, 14 al 17 y 30–31"
    fechas_v = "10 al 12 y 25 al 28"
    if not pdom.empty:
        fc = sorted(int(d) for d in pdom.sort_values("brecha_rel_media").head(4)["dia_mes"].tolist())
        fv = sorted(int(d) for d in pdom.sort_values("brecha_rel_media", ascending=False).head(4)["dia_mes"].tolist())
        fechas_c = "Días " + ", ".join(str(d) for d in fc)
        fechas_v = "Días " + ", ".join(str(d) for d in fv)

    return (
        "<b>📅 Guía Rápida: ¿Cuándo conviene cambiar?</b>\n\n"
        "<b>🟢 Para COMPRAR USDT (más barato):</b>\n"
        f"• Hora ideal: <b>{horas_c}</b>\n"
        f"• Mejores días: <b>{dias_c}</b>\n"
        f"• Mejores fechas del mes: <b>{fechas_c}</b>\n\n"
        "<b>🟠 Para VENDER USDT (pagan mejor):</b>\n"
        f"• Hora ideal: <b>{horas_v}</b>\n"
        f"• Mejores días: <b>{dias_v}</b>\n"
        f"• Mejores fechas del mes: <b>{fechas_v}</b>\n\n"
        "<i>Evita vender en la madrugada (1–5 AM) porque pagan menos.</i>"
    )


def _registrar_handlers(b: telebot.TeleBot) -> None:
    @b.message_handler(commands=["start", "menu"])
    def cmd_start(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            b.reply_to(message, "🚫 Acceso denegado. Este bot es de uso privado.")
            return
        b.reply_to(
            message,
            (
                "👋 <b>Monitor USDT / Bs listo</b>\n"
                "Los reportes y alertas de oportunidad te llegarán solos.\n"
                "Usa /alertas para activar o pausar avisos."
            ),
            reply_markup=_menu_markup(),
        )

    @b.message_handler(commands=["alertas"])
    def cmd_alertas(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            return
        nuevo = not get_alertas_activas()
        set_alertas_activas(nuevo)
        estado = "ACTIVADAS 🔔" if nuevo else "PAUSADAS 🔕"
        b.reply_to(message, f"Alertas automáticas: <b>{estado}</b>", reply_markup=_menu_markup())

    @b.message_handler(commands=["pronostico"])
    @b.message_handler(func=lambda m: (m.text or "") in ALIAS_PRONOSTICO)
    def handle_pronostico(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            return
        muestras = recolectar_muestra()
        if not muestras:
            b.send_message(message.chat.id, "❌ No se pudo consultar la tasa ahora.", reply_markup=_menu_markup())
            return
        senal = evaluar_senal_actual(muestras_actuales=muestras)
        cfg = get_env_config()
        buf = generar_grafica_pronostico(tier_usd=cfg["primary_usd"], muestra_primaria=senal.get("primary"))
        b.send_photo(message.chat.id, buf, caption="🔮 Pronóstico USDT / Bs (próximas 24 a 48 horas)")
        b.send_message(message.chat.id, _fmt_pronostico_html(senal), reply_markup=_menu_markup())

    @b.message_handler(func=lambda m: (m.text or "") in ALIAS_PRECIO)
    def handle_precio(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            return
        muestras = recolectar_muestra()
        if not muestras:
            b.send_message(message.chat.id, "❌ No se pudo consultar la tasa ahora.", reply_markup=_menu_markup())
            return
        senal = evaluar_senal_actual(muestras_actuales=muestras)
        b.send_message(message.chat.id, _fmt_senal_html(senal), reply_markup=_menu_markup())

    @b.message_handler(func=lambda m: (m.text or "") in ALIAS_CUANDO)
    def handle_cuando(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            return
        cfg = get_env_config()
        buf = generar_dashboard_temporal(tier_usd=cfg["primary_usd"])
        b.send_photo(message.chat.id, buf, caption="📅 Guía visual: ¿Cuándo conviene comprar o vender?")
        b.send_message(message.chat.id, _fmt_guia_cuando_html(cfg["primary_usd"]), reply_markup=_menu_markup())

    @b.message_handler(func=lambda m: (m.text or "") in ALIAS_EXCEL)
    def handle_excel(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            return
        buf = generar_excel_estadistico()
        buf.name = "analisis_estadistico_usdt_ves.xlsx"
        b.send_document(
            message.chat.id,
            buf,
            caption="📥 Excel con todos los datos guardados y las 8 hojas estadísticas.",
            reply_markup=_menu_markup(),
        )

    @b.message_handler(func=lambda m: (m.text or "") in ALIAS_ESTADO)
    def handle_estado(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            return
        res = get_resumen_db()
        estado = "ACTIVADAS 🔔" if res["alertas_activas"] else "PAUSADAS 🔕"
        b.send_message(
            message.chat.id,
            (
                f"Alertas automáticas: <b>{estado}</b>\n"
                f"Datos guardados: <b>{res['total']:,}</b> registros.\n"
                "Usa /alertas para activar o pausar avisos."
            ),
            reply_markup=_menu_markup(),
        )


if bot is not None:
    _registrar_handlers(bot)


def iniciar_recolector_background(bot_instance: telebot.TeleBot | None) -> threading.Thread:
    """Inicia hilo daemon que captura muestras cada SAMPLE_INTERVAL_MIN y evalúa alertas."""
    cfg = get_env_config()
    interval_sec = cfg["sample_interval_min"] * 60

    def _loop() -> None:
        print(f"[*] Recolector automático iniciado (cada {cfg['sample_interval_min']} min | {cfg['pay_types']} | {cfg['tiers_usd']}).")
        while True:
            try:
                muestras = recolectar_muestra()
                if muestras:
                    senal = evaluar_senal_actual(muestras_actuales=muestras)
                    alerta = verificar_y_registrar_alerta(senal, registrar=True)
                    if alerta and bot_instance and CHAT_ID_AUTORIZADO:
                        try:
                            bot_instance.send_message(CHAT_ID_AUTORIZADO, alerta)
                            print("[+] Alerta enviada por Telegram.")
                        except Exception as e:
                            print(f"[!] Error enviando alerta Telegram: {e}")
                    prim = senal.get("primary") or {}
                    print(
                        f"[+] Muestra guardada ({len(muestras)} tickets) | BCV={prim.get('bcv', 0):.2f} | "
                        f"Buy={prim.get('p2p_buy_median', 0):.2f} | Sell={prim.get('p2p_sell_median', 0):.2f}"
                    )
            except Exception as e:
                print(f"[!] Error en ciclo recolector: {e}")
            time.sleep(interval_sec)

    hilo = threading.Thread(target=_loop, daemon=True, name="recolector_usdt_ves")
    hilo.start()
    return hilo


def main() -> None:
    if bot is None:
        raise RuntimeError("Falta TELEGRAM_TOKEN en .env")
    init_db()
    migrar_csv_legacy()
    res = get_resumen_db()
    if res["total"] < 20:
        print("[*] Base con pocos datos; ejecutando carga histórica inicial...")
        seed_historico()

    iniciar_recolector_background(bot)
    print("Bot encendido en MODO SEGURO + Recolector 24/7...")
    bot.infinity_polling(timeout=30, long_polling_timeout=30)


if __name__ == "__main__":
    main()
