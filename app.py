"""Bot de Telegram minimalista con evaluador anti-trampa, rangos horarios, pronóstico y metas."""

from __future__ import annotations

import html
import re
import threading
import time
from typing import Any

import telebot
from telebot import types

from analytics import (
    calcular_perfil_dia_semana,
    calcular_perfil_horario,
    calcular_perfil_mensual,
    calcular_rangos_horarios_bs,
    evaluar_metas_y_ganancia,
    evaluar_senal_actual,
    evaluar_tasa_usuario,
    generar_dashboard_temporal,
    generar_excel_estadistico,
    generar_grafica_pronostico,
    verificar_y_registrar_alerta,
)
from collector import (
    IS_SERVERLESS,
    borrar_compra_activa,
    borrar_metas,
    crear_meta_precio,
    get_alertas_activas,
    get_env_config,
    get_resumen_db,
    guardar_operacion_usuario,
    init_db,
    listar_metas_activas,
    migrar_csv_legacy,
    recolectar_muestra,
    seed_historico,
    set_alertas_activas,
)

# 5 botones principales simples
BTN_PRECIO = "💵 Precio Ahora"
BTN_RANGOS = "📊 Rangos por Hora"
BTN_PRONOSTICO = "🔮 Pronóstico"
BTN_CUANDO = "📅 Cuándo Cambiar"
BTN_EXCEL = "📥 Descargar Excel"

ALIAS_PRECIO = {BTN_PRECIO, "📊 Tasa y Señal (500$ / 50$)"}
ALIAS_RANGOS = {BTN_RANGOS}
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
    markup.row(types.KeyboardButton(BTN_PRECIO), types.KeyboardButton(BTN_RANGOS))
    markup.row(types.KeyboardButton(BTN_PRONOSTICO), types.KeyboardButton(BTN_CUANDO))
    markup.row(types.KeyboardButton(BTN_EXCEL))
    return markup


def _fmt_senal_html(senal: dict[str, Any]) -> str:
    """Formato ultra-minimalista con tasa justa anti-carnada, rango de hoy, Pago Móvil, ganancia y pronóstico."""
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
    buy_exec = float(prim.get("p2p_buy_exec") or prim.get("p2p_buy_median") or bcv)
    sell_exec = float(prim.get("p2p_sell_exec") or prim.get("p2p_sell_median") or buy_exec)
    brecha = prim.get("brecha_sell_pct") if prim.get("brecha_sell_pct") is not None else prim.get("brecha_buy_pct")
    factor = prim.get("factor_sell") if prim.get("factor_sell") is not None else prim.get("factor_buy")

    rangos = calcular_rangos_horarios_bs(tier_usd=float(prim["tier_usd"]), muestra_actual=prim)
    hr = rangos.get("hoy_resumen", {}) if rangos.get("ok") else {}
    extras = evaluar_metas_y_ganancia(prim, marcar_cumplidas=False)

    lineas = [
        encabezado,
        "",
        f"🏛 BCV: <b>{bcv:,.2f} Bs</b> | Brecha: <b>{(brecha or 0):.1f}%</b> | Factor: <b>{(factor or 0):.4f}</b>",
        "",
        f"🎯 <b>Tasa adecuada ahora (BDV {prim['tier_usd']:.0f}$):</b>",
        f"• Comprar: <b>{buy_exec:,.2f} Bs</b> <i>(no pagues más de {buy_exec * 1.003:,.2f} Bs)</i>",
        f"• Vender: <b>{sell_exec:,.2f} Bs</b> <i>(no vendas bajo {sell_exec * 0.997:,.2f} Bs)</i>",
    ]
    if sec and (sec.get("p2p_buy_exec") or sec.get("p2p_buy_median")):
        sb = float(sec.get("p2p_buy_exec") or sec.get("p2p_buy_median"))
        ss = float(sec.get("p2p_sell_exec") or sec.get("p2p_sell_median") or sb)
        lineas.append(f"<i>(En {sec['tier_usd']:.0f}$: Compra {sb:,.2f} | Venta {ss:,.2f} Bs)</i>")

    bait_c = int(prim.get("buy_bait_skipped") or 0)
    bait_v = int(prim.get("sell_bait_skipped") or 0)
    if bait_c > 0 or bait_v > 0:
        lineas.append("<i>🛡 Se filtraron anuncios con poco saldo que no cubren 500$.</i>")

    if hr:
        lineas += [
            "",
            f"📊 <b>Hoy:</b> Mín <b>{hr['real_min_bs']:,.2f}</b> | Máx <b>{hr['real_max_bs']:,.2f} Bs</b> "
            f"<i>(rango hora: {hr['hora_min_bs']:,.0f}–{hr['hora_max_bs']:,.0f})</i>",
        ]

    if eq_p.get("usdt_vender_para_cubrir") is not None:
        lineas.append(
            f"💡 <b>{eq_p['tier_usd']:.0f}$ BCV</b> ({eq_p['ves_a_bcv']:,.0f} Bs) = vendes "
            f"<b>{eq_p['usdt_vender_para_cubrir']:.2f} USDT</b> (ahorras <b>{eq_p['ahorro_usdt_cubrir']:.2f}$</b>)"
        )

    if extras.get("pagomovil_aviso"):
        lineas.append(extras["pagomovil_aviso"])
    if extras.get("ganancia_linea"):
        lineas.append(extras["ganancia_linea"])

    pron = senal.get("pronostico") or {}
    if pron.get("ok"):
        c = pron["corto"]
        h24 = pron["h24"]
        lineas += [
            "",
            "🔮 <b>Pronóstico:</b>",
            f"• {c['ventana']}: <b>{c['texto']}</b> (~{c['precio_bs']:,.0f} Bs)",
            f"• 24–48h: <b>{h24['texto']}</b> (~{h24['p25_bs']:,.0f} – {h24['p75_bs']:,.0f} Bs)",
            f"👉 {senal.get('consejo_simple') or pron.get('consejo_simple', '')}",
        ]

    lineas += ["", "<i>💡 Escribe cualquier tasa (ej: 1128) para saber si es buena o mala.</i>"]
    return "\n".join(lineas)


def _fmt_rangos_hora_html(tier: float, muestra: dict[str, Any] | None = None) -> str:
    rangos = calcular_rangos_horarios_bs(tier_usd=tier, muestra_actual=muestra)
    if not rangos.get("ok"):
        return "❌ Aún no hay suficientes datos para armar los rangos por hora."

    df = rangos["df_hoy_24h"]
    hr = rangos["hoy_resumen"]
    horas_vista = [8, 10, 12, 14, 16, 18, 20, 22]
    sub = df[df["hora"].isin(horas_vista)]
    tabla = "Hora |   Mín   | Compra  | Venta   |   Máx\n"
    tabla += "-----+---------+---------+---------+--------\n"
    for r in sub.itertuples(index=False):
        marca = "◄" if int(r.hora) == int(hr["hora_actual"]) else " "
        tabla += (
            f"{int(r.hora):02d}h{marca}| {r.minima_bs:7.1f} | {r.adecuada_compra_bs:7.1f} | "
            f"{r.adecuada_venta_bs:7.1f} | {r.maxima_bs:7.1f}\n"
        )

    return (
        f"<b>📊 Tasas estimadas por hora hoy (BDV {tier:.0f}$)</b>\n"
        f"<pre>{html.escape(tabla)}</pre>\n"
        f"Hoy real visto: Mín <b>{hr['real_min_bs']:,.2f} Bs</b> | Máx <b>{hr['real_max_bs']:,.2f} Bs</b>\n"
        "<i>(Tabla completa de lunes a domingo en la hoja 11 del Excel.)</i>"
    )


def _fmt_pronostico_html(senal: dict[str, Any]) -> str:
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
    pdow = calcular_perfil_dia_semana(tier_usd=tier)
    _, pdom = calcular_perfil_mensual(tier_usd=tier)
    ph = calcular_perfil_horario(tier_usd=tier)

    horas_c, horas_v = "8:00 a 11:00 AM", "3:00 a 6:00 PM"
    if not ph.empty and ph["buy_delta_media"].notna().any():
        hc = sorted(int(h) for h in ph.sort_values("buy_delta_media").head(3)["hora"].tolist())
        hv = sorted(int(h) for h in ph.sort_values("sell_delta_media", ascending=False).head(3)["hora"].tolist())
        horas_c = f"{hc[0]:02d}:00 a {hc[-1]:02d}:59 VET"
        horas_v = f"{hv[0]:02d}:00 a {hv[-1]:02d}:59 VET"

    dias_c, dias_v = "Viernes, Domingo y Lunes", "Martes, Miércoles y Jueves"
    if not pdow.empty and pdow["brecha_rel_media"].notna().any():
        dias_c = ", ".join(pdow.sort_values("brecha_rel_media").head(3)["dia_nombre"].tolist())
        dias_v = ", ".join(pdow.sort_values("brecha_rel_media", ascending=False).head(3)["dia_nombre"].tolist())

    fechas_c, fechas_v = "1 al 5, 14 al 17 y 30–31", "10 al 12 y 25 al 28"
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


def _ayuda_html() -> str:
    return (
        "👋 <b>Monitor USDT / Bs listo</b>\n\n"
        "<b>Trucos rápidos (solo escríbelos):</b>\n"
        "• <code>1128</code> o <code>c 1128</code> / <code>v 1118</code> → te digo si esa tasa es buena o mala\n"
        "• <code>meta compra 1118</code> / <code>meta venta 1135</code> → te aviso apenas llegue\n"
        "• <code>compre 1118</code> → calcula tu ganancia real en cada reporte\n"
        "• <code>metas</code> · <code>borrar metas</code> · <code>borrar compra</code> · /alertas"
    )


def _parse_num(s: str) -> float | None:
    try:
        return float(s.replace(",", "."))
    except ValueError:
        return None


def _procesar_texto_libre(text: str, chat_id: int | str) -> str | None:
    """Interpreta comandos naturales (tasa, meta compra/venta, compré X)."""
    raw = text.strip()
    low = raw.lower()

    if low in ("metas", "mis metas", "/metas"):
        metas = listar_metas_activas()
        if not metas:
            return "No tienes metas activas.\nEjemplo: <code>meta compra 1118</code> o <code>meta venta 1135</code>"
        lines = ["<b>🎯 Tus metas activas:</b>"]
        for m in metas:
            lines.append(f"• {m['tipo']}: <b>{float(m['precio_meta']):,.2f} Bs</b> (BDV {float(m['tier_usd']):.0f}$)")
        lines.append("\nEscribe <code>borrar metas</code> para limpiarlas.")
        return "\n".join(lines)

    if low in ("borrar metas", "limpiar metas"):
        n = borrar_metas()
        return f"🗑 Listo, se borraron <b>{n}</b> metas activas."

    if low in ("borrar compra", "limpiar compra"):
        n = borrar_compra_activa()
        return "🗑 Compra registrada eliminada." if n > 0 else "No había ninguna compra registrada."

    # meta compra 1118 | meta venta 1135
    m_meta = re.match(r"^meta\s+(compra|venta)\s+(\d+(?:[.,]\d+)?)$", low)
    if m_meta:
        lado = m_meta.group(1).upper()
        precio = _parse_num(m_meta.group(2))
        if precio and precio > 0:
            crear_meta_precio(lado, precio, tier_usd=get_env_config()["primary_usd"])
            return (
                f"🎯 <b>Meta guardada:</b> te avisaré en cuanto puedas "
                f"{'COMPRAR' if lado == 'COMPRA' else 'VENDER'} USDT a <b>{precio:,.2f} Bs</b> o mejor en BDV."
            )

    # compre 1118 [500]
    m_comp = re.match(r"^compr[eé]\s+(\d+(?:[.,]\d+)?)(?:\s+(\d+(?:[.,]\d+)?))?$", low)
    if m_comp:
        tasa = _parse_num(m_comp.group(1))
        monto = _parse_num(m_comp.group(2)) if m_comp.group(2) else float(get_env_config()["primary_usd"])
        if tasa and tasa > 0 and monto and monto > 0:
            guardar_operacion_usuario("COMPRA", tasa, monto_usd=monto)
            return (
                f"✅ Guardada tu compra de <b>{monto:.0f}$ a {tasa:,.2f} Bs</b>.\n"
                f"Para ganar <b>+1%</b> vende sobre <b>{tasa * 1.01:,.2f} Bs</b> · "
                f"para <b>+2%</b> sobre <b>{tasa * 1.02:,.2f} Bs</b>.\n"
                "<i>En cada reporte te mostraré cómo va tu ganancia.</i>"
            )

    # Evaluador instantáneo: 1129 | c 1129 | compra 1129 | v 1118 | venta 1118 [50/500]
    m_eval = re.match(r"^(?:(c|compra|comprar|v|venta|vender)\s+)?(\d{2,6}(?:[.,]\d{1,4})?)(?:\s+(\d{2,5}))?$", low)
    if m_eval:
        pref = m_eval.group(1) or ""
        tasa = _parse_num(m_eval.group(2))
        monto = float(m_eval.group(3)) if m_eval.group(3) else float(get_env_config()["primary_usd"])
        if tasa and 10.0 <= tasa <= 1000000.0:
            lado = "compra" if pref.startswith("c") else ("venta" if pref.startswith("v") else "ambos")
            res = evaluar_tasa_usuario(tasa, lado=lado, monto_usd=monto)
            return res["texto_html"] if res.get("ok") else "❌ No se pudo consultar Binance en este momento."

    return None


def _registrar_handlers(b: telebot.TeleBot) -> None:
    @b.message_handler(commands=["start", "menu", "ayuda", "help"])
    def cmd_start(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            b.reply_to(message, "🚫 Acceso denegado. Este bot es de uso privado.")
            return
        b.reply_to(message, _ayuda_html(), reply_markup=_menu_markup())

    @b.message_handler(commands=["alertas"])
    def cmd_alertas(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            return
        nuevo = not get_alertas_activas()
        set_alertas_activas(nuevo)
        estado = "ACTIVADAS 🔔" if nuevo else "PAUSADAS 🔕"
        b.reply_to(message, f"Alertas automáticas: <b>{estado}</b>", reply_markup=_menu_markup())

    @b.message_handler(commands=["rangos"])
    @b.message_handler(func=lambda m: (m.text or "") in ALIAS_RANGOS)
    def handle_rangos(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            return
        cfg = get_env_config()
        muestras = recolectar_muestra()
        prim = next((m for m in muestras if abs(float(m["tier_usd"]) - cfg["primary_usd"]) < 1e-6), muestras[0] if muestras else None)
        b.send_message(message.chat.id, _fmt_rangos_hora_html(cfg["primary_usd"], muestra=prim), reply_markup=_menu_markup())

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
            caption="📥 Excel con todos los datos guardados y las 11 hojas estadísticas.",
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
                f"Base de datos: <b>{res['motor']}</b> ({res['total']:,} registros)\n"
                "Usa /alertas para activar o pausar avisos."
            ),
            reply_markup=_menu_markup(),
        )

    @b.message_handler(func=lambda m: bool(m.text))
    def handle_texto_libre(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            return
        resp = _procesar_texto_libre(message.text or "", message.chat.id)
        if resp:
            b.send_message(message.chat.id, resp, reply_markup=_menu_markup())


if bot is not None:
    _registrar_handlers(bot)


def iniciar_recolector_background(bot_instance: telebot.TeleBot | None) -> threading.Thread:
    """Inicia hilo daemon local que captura muestras cada SAMPLE_INTERVAL_MIN y evalúa alertas/metas."""
    cfg = get_env_config()
    interval_sec = cfg["sample_interval_min"] * 60

    def _loop() -> None:
        print(f"[*] Recolector automático iniciado (cada {cfg['sample_interval_min']} min | {cfg['pay_types']} | {cfg['tiers_usd']}).")
        while True:
            try:
                muestras = recolectar_muestra()
                if muestras:
                    senal = evaluar_senal_actual(muestras_actuales=muestras)
                    extras = evaluar_metas_y_ganancia(senal.get("primary"), marcar_cumplidas=True)
                    if bot_instance and CHAT_ID_AUTORIZADO:
                        for am in extras["alertas_metas"]:
                            bot_instance.send_message(CHAT_ID_AUTORIZADO, am)
                    alerta = verificar_y_registrar_alerta(senal, registrar=True)
                    if alerta and bot_instance and CHAT_ID_AUTORIZADO:
                        bot_instance.send_message(CHAT_ID_AUTORIZADO, alerta)
                    prim = senal.get("primary") or {}
                    print(
                        f"[+] Muestra ({len(muestras)}) | BCV={prim.get('bcv', 0):.2f} | "
                        f"Buy={prim.get('p2p_buy_exec', 0):.2f} | Sell={prim.get('p2p_sell_exec', 0):.2f}"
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
