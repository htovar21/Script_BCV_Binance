"""Bot de Telegram 24/7 con recolector automático en segundo plano y alertas estadísticas USDT/VES."""

from __future__ import annotations

import html
import threading
import time
from typing import Any

import pandas as pd
import telebot
from telebot import types

from analytics import (
    calcular_comparativa_tiers,
    calcular_matriz_dia_hora,
    calcular_perfil_dia_semana,
    calcular_perfil_horario,
    calcular_perfil_mensual,
    evaluar_senal_actual,
    generar_dashboard_temporal,
    generar_dashboard_tendencia,
    generar_paquete_exportacion_zip,
    verificar_y_registrar_alerta,
)
from collector import (
    get_alertas_activas,
    get_env_config,
    get_resumen_db,
    init_db,
    migrar_csv_legacy,
    recolectar_muestra,
    seed_historico,
    set_alertas_activas,
)

BTN_TASA = "📊 Tasa y Señal (500$ / 50$)"
BTN_TEMPORAL = "⏰ Mejor Hora / Día / Mes"
BTN_TENDENCIA = "📈 Tendencia y Bandas"
BTN_DETALLE = "🔬 Estadística Detallada"
BTN_EXPORTAR = "📥 Exportar Paquete CSV/ZIP"
BTN_ESTADO = "🔔 Estado y Alertas"

CFG = get_env_config()
TOKEN = CFG["telegram_token"]
CHAT_ID_AUTORIZADO = CFG["telegram_chat_id"]

bot = telebot.TeleBot(TOKEN, parse_mode="HTML") if TOKEN else None


def es_usuario_autorizado(chat_id: int | str) -> bool:
    """Comprueba si el ID de quien escribe coincide con el dueño autorizado."""
    return bool(CHAT_ID_AUTORIZADO) and str(chat_id) == str(CHAT_ID_AUTORIZADO)


def _menu_markup() -> types.ReplyKeyboardMarkup:
    markup = types.ReplyKeyboardMarkup(resize_keyboard=True)
    markup.row(types.KeyboardButton(BTN_TASA), types.KeyboardButton(BTN_TEMPORAL))
    markup.row(types.KeyboardButton(BTN_TENDENCIA), types.KeyboardButton(BTN_DETALLE))
    markup.row(types.KeyboardButton(BTN_EXPORTAR), types.KeyboardButton(BTN_ESTADO))
    return markup


def _fmt_ticket_html(m: dict[str, Any], eq: dict[str, Any] | None) -> str:
    tier = float(m["tier_usd"])
    buy_m = m.get("p2p_buy_median")
    sell_m = m.get("p2p_sell_median")
    buy_v = m.get("p2p_buy_vwap")
    sell_v = m.get("p2p_sell_vwap")
    sp = m.get("spread_pct")
    bb = m.get("brecha_buy_pct")
    bs = m.get("brecha_sell_pct")
    lb = m.get("p2p_buy_liq10_usdt")
    ls = m.get("p2p_sell_liq10_usdt")
    ab = m.get("p2p_buy_ads_total")
    as_ = m.get("p2p_sell_ads_total")

    lines = [f"<b>💵 Ticket {tier:.0f}$ BCV</b> ({m['monto_ves_filtro']:,.0f} VES)"]
    if buy_m is not None:
        vwap_txt = f" | VWAP {buy_v:,.2f}" if buy_v is not None else ""
        lines.append(f"• Compra USDT: <b>{buy_m:,.2f}</b>{vwap_txt} (brecha {bb:.2f}%)")
    if sell_m is not None:
        vwap_txt = f" | VWAP {sell_v:,.2f}" if sell_v is not None else ""
        lines.append(f"• Venta USDT: <b>{sell_m:,.2f}</b>{vwap_txt} (brecha {bs:.2f}%)")
    if sp is not None:
        lines.append(f"• Spread: <b>{sp:.2f}%</b> | Liquidez Top10: C {lb or 0:,.0f} / V {ls or 0:,.0f} USDT ({ab or 0}/{as_ or 0} ads)")
    if eq and eq.get("usdt_vender_para_cubrir") is not None:
        lines.append(
            f"• Cubrir {tier:.0f}$ BCV vendiendo: <b>{eq['usdt_vender_para_cubrir']:.2f} USDT</b> "
            f"(ahorro <b>{eq['ahorro_usdt_cubrir']:.2f} USDT / {eq['ahorro_pct_cubrir']:.1f}%</b>)"
        )
    if eq and eq.get("usdt_comprar_con_ves") is not None:
        lines.append(f"• Con {eq['ves_a_bcv']:,.0f} VES compras: <b>{eq['usdt_comprar_con_ves']:.2f} USDT</b>")
    return "\n".join(lines)


def _fmt_senal_html(senal: dict[str, Any]) -> str:
    if not senal.get("ok"):
        return f"❌ {html.escape(str(senal.get('error', 'Error evaluando señal.')))}"

    s15 = senal["stats_ventanas"].get("15d")
    s30 = senal["stats_ventanas"].get("30d")
    prim = senal["primary"]
    sec = senal["secondary"]

    partes = [
        f"<b>{senal['clasificacion']}</b>",
        f"📅 <code>{senal['ts_vet'][:16].replace('T', ' ')} VET</code> ({senal['dia_nombre']}, día {senal['dia_mes']})",
        f"🏦 Método: <b>{html.escape(str(senal['pay_type']))}</b>",
        f"🔹 BCV ({senal['bcv_fuente']}): <b>{senal['bcv']:,.4f} VES</b>",
        "",
        _fmt_ticket_html(prim, senal.get("eq_primary")),
    ]
    if sec:
        partes += ["", _fmt_ticket_html(sec, senal.get("eq_secondary"))]
        ab_c = senal.get("ahorro_bloque_compra_ves")
        ab_v = senal.get("ahorro_bloque_venta_ves")
        if ab_c is not None or ab_v is not None:
            partes.append(
                f"\n⚖️ <b>Diferencial {prim['tier_usd']:.0f}$ vs {sec['tier_usd']:.0f}$:</b> "
                f"Compra <code>{ab_c:+.2f} VES</code> | Venta <code>{ab_v:+.2f} VES</code>"
            )

    partes += [
        "",
        "<b>📐 Contexto Estadístico</b>",
        f"• Score Compra: <b>{senal['score_compra']:.0f}/100</b> | Score Venta: <b>{senal['score_venta']:.0f}/100</b>",
    ]
    if s15:
        partes.append(
            f"• Ventana 15d: P_buy <b>P{s15['pct_buy']:.0f}</b> (Z {s15['z_buy']:+.2f}) | "
            f"P_sell <b>P{s15['pct_sell']:.0f}</b> (Z {s15['z_sell']:+.2f}) | μ={s15['media']:.2f}%"
        )
    if s30:
        partes.append(f"• Ventana 30d: μ={s30['media']:.2f}% | P15={s30['p15']:.2f}% | P85={s30['p85']:.2f}%")
    partes += [
        f"• Hora actual ({senal['hora_vet']:02d}:00 VET): ΔC <code>{senal['ventaja_hora_buy_pct']:+.2f}%</code> | ΔV <code>{senal['ventaja_hora_sell_pct']:+.2f}%</code>",
        f"• Próxima compra óptima: {html.escape(senal['prox_compra'])}",
        f"• Próxima venta óptima: {html.escape(senal['prox_venta'])}",
    ]
    return "\n".join(partes)


def _registrar_handlers(b: telebot.TeleBot) -> None:
    @b.message_handler(commands=["start", "menu"])
    def cmd_start(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            b.reply_to(message, "🚫 Acceso denegado. Este bot es de uso privado.")
            print(f"[!] Intento no autorizado de chat_id={message.chat.id}")
            return
        cfg = get_env_config()
        b.reply_to(
            message,
            (
                "🔐 <b>Monitor Estadístico USDT/VES Activo</b>\n"
                f"🏦 Método: <b>{', '.join(cfg['pay_types'])}</b>\n"
                f"💵 Tickets: <b>{'$ / '.join(f'{t:.0f}' for t in cfg['tiers_usd'])}$ BCV</b>\n"
                f"⏱️ Recolección automática: cada <b>{cfg['sample_interval_min']} min</b>\n\n"
                "Selecciona una opción del menú:"
            ),
            reply_markup=_menu_markup(),
        )

    @b.message_handler(commands=["alertas"])
    def cmd_alertas(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            return
        nuevo = not get_alertas_activas()
        set_alertas_activas(nuevo)
        estado = "ACTIVADAS 🔔" if nuevo else "DESACTIVADAS 🔕"
        b.reply_to(message, f"Alertas estadísticas automáticas: <b>{estado}</b>")

    @b.message_handler(func=lambda m: m.text == BTN_TASA)
    def handle_tasa(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            return
        b.send_message(message.chat.id, "🔍 Consultando BCV y libro Banco de Venezuela (500$ / 50$)...")
        muestras = recolectar_muestra()
        if not muestras:
            b.send_message(message.chat.id, "❌ No se pudo obtener cotización en este momento.")
            return
        senal = evaluar_senal_actual(muestras_actuales=muestras)
        b.send_message(message.chat.id, _fmt_senal_html(senal))

    @b.message_handler(func=lambda m: m.text == BTN_TEMPORAL)
    def handle_temporal(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            return
        b.send_message(message.chat.id, "⏰ Generando mapa temporal (Hora, Día, Mes y Matriz 7×24)...")
        cfg = get_env_config()
        tier = cfg["primary_usd"]
        buf = generar_dashboard_temporal(tier_usd=tier)
        b.send_photo(message.chat.id, buf, caption="⏰ Mapa estadístico desestacionalizado USDT/VES (VET)")

        ph = calcular_perfil_horario(tier_usd=tier)
        pdow = calcular_perfil_dia_semana(tier_usd=tier)
        _, pdom = calcular_perfil_mensual(tier_usd=tier)
        mat = calcular_matriz_dia_hora(tier_usd=tier)

        lines = ["<b>📌 Resumen Ejecutivo de Ventanas Óptimas</b>"]
        if not ph.empty and ph["buy_delta_media"].notna().any():
            bc = ph.sort_values("buy_delta_media").head(3)
            bv = ph.sort_values("sell_delta_media", ascending=False).head(3)
            lines.append("\n<b>🟢 Top 3 Horas COMPRA USDT:</b>")
            for r in bc.itertuples(index=False):
                lines.append(f"• {int(r.hora):02d}:00 VET: <code>{r.buy_delta_media:+.2f}%</code> (WR {r.win_rate_compra_pct:.0f}%)")
            lines.append("\n<b>🟠 Top 3 Horas VENTA USDT:</b>")
            for r in bv.itertuples(index=False):
                lines.append(f"• {int(r.hora):02d}:00 VET: <code>{r.sell_delta_media:+.2f}%</code> (WR {r.win_rate_venta_pct:.0f}%)")

        if not pdow.empty and pdow["brecha_rel_media"].notna().any():
            dc = pdow.sort_values("brecha_rel_media").head(3)
            dv = pdow.sort_values("brecha_rel_media", ascending=False).head(3)
            lines.append("\n<b>📅 Días de la Semana:</b>")
            lines.append("• Compra: " + ", ".join(f"{r.dia_nombre} ({r.brecha_rel_media:+.2f}pp)" for r in dc.itertuples(index=False)))
            lines.append("• Venta: " + ", ".join(f"{r.dia_nombre} ({r.brecha_rel_media:+.2f}pp)" for r in dv.itertuples(index=False)))

        if not pdom.empty:
            mc = pdom.sort_values("brecha_rel_media").head(4)
            mv = pdom.sort_values("brecha_rel_media", ascending=False).head(4)
            lines.append("\n<b>🗓️ Fechas del Mes (1–31):</b>")
            lines.append("• Compra: " + ", ".join(f"Día {int(r.dia_mes)} ({r.brecha_rel_media:+.2f}pp)" for r in mc.itertuples(index=False)))
            lines.append("• Venta: " + ", ".join(f"Día {int(r.dia_mes)} ({r.brecha_rel_media:+.2f}pp)" for r in mv.itertuples(index=False)))

        tc = mat.get("top_compra", pd.DataFrame())
        tv = mat.get("top_venta", pd.DataFrame())
        if not tc.empty:
            lines.append("\n<b>🎯 Top 3 Bloques Día × Hora:</b>")
            lines.append("• Compra: " + " | ".join(f"{r.dia_nombre[:3]} {int(r.hora):02d}h ({r.score_buy_pct:+.2f}%)" for r in tc.head(3).itertuples(index=False)))
            lines.append("• Venta: " + " | ".join(f"{r.dia_nombre[:3]} {int(r.hora):02d}h ({r.score_sell_pct:+.2f}%)" for r in tv.head(3).itertuples(index=False)))

        b.send_message(message.chat.id, "\n".join(lines))

    @b.message_handler(func=lambda m: m.text == BTN_TENDENCIA)
    def handle_tendencia(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            return
        cfg = get_env_config()
        b.send_message(message.chat.id, "📈 Procesando tendencia y bandas P15/P85...")
        buf = generar_dashboard_tendencia(dias=45, tier_usd=cfg["primary_usd"], tier_secondary=cfg["secondary_usd"])
        b.send_photo(message.chat.id, buf, caption="📈 Tendencia 45d y Bandas de Brecha (15d)")

        senal = evaluar_senal_actual()
        if senal.get("ok"):
            lines = ["<b>📊 Bandas de Brecha Cambiaria</b>"]
            for k in ("15d", "30d"):
                s = senal["stats_ventanas"].get(k)
                if s:
                    lines.append(
                        f"• <b>{k}</b> (n={s['n']}d): μ={s['media']:.2f}% | Med={s['mediana']:.2f}% | "
                        f"σ={s['std']:.2f} | P15={s['p15']:.2f}% | P85={s['p85']:.2f}% | "
                        f"Rango [{s['min']:.1f}%–{s['max']:.1f}%]"
                    )
            b.send_message(message.chat.id, "\n".join(lines))

    @b.message_handler(func=lambda m: m.text == BTN_DETALLE)
    def handle_detalle(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            return
        cfg = get_env_config()
        ph = calcular_perfil_horario(tier_usd=cfg["primary_usd"])
        ciclos, _ = calcular_perfil_mensual(tier_usd=cfg["primary_usd"])
        comp = calcular_comparativa_tiers(tier_a=cfg["primary_usd"], tier_b=cfg["secondary_usd"])

        bloques = ["<b>🔬 Estadística Detallada</b>"]
        if not ph.empty:
            horas_clave = [0, 4, 8, 9, 12, 15, 16, 17, 20, 23]
            sub = ph[ph["hora"].isin(horas_clave)]
            txt = "Hora |  ΔBuy% | WRC% | ΔSell% | WRV%\n"
            txt += "-----+--------+------+--------+-----\n"
            for r in sub.itertuples(index=False):
                if pd.notna(r.buy_delta_media):
                    txt += f" {int(r.hora):02d}h | {r.buy_delta_media:+5.2f}% | {r.win_rate_compra_pct:3.0f}% | {r.sell_delta_media:+5.2f}% | {r.win_rate_venta_pct:3.0f}%\n"
            bloques.append(f"<b>Horas clave (VET):</b>\n<pre>{html.escape(txt)}</pre>")

        if not ciclos.empty:
            txt_c = "Tramo               | n  |  Rel  | WRC%\n"
            txt_c += "--------------------+----+-------+-----\n"
            for r in ciclos.itertuples(index=False):
                txt_c += f"{str(r.tramo)[:19]:<19} | {int(r.n_dias):2d} | {r.brecha_rel_media:+5.2f} | {r.win_rate_compra_pct:3.0f}%\n"
            bloques.append(f"<b>Ciclos quincenales:</b>\n<pre>{html.escape(txt_c)}</pre>")

        if comp.get("n_pares", 0) > 0:
            bloques.append(
                f"<b>Banco de Venezuela ({cfg['primary_usd']:.0f}$ vs {cfg['secondary_usd']:.0f}$, n={comp['n_pares']} pares):</b>\n"
                f"• Ahorro Compra 500$: <code>{comp['ahorro_compra_ves_media']:+.2f} VES/USDT</code> ({comp['ahorro_compra_pct_media']:+.2f}%)\n"
                f"• Ventaja Venta 500$: <code>{comp['ventaja_venta_ves_media']:+.2f} VES/USDT</code> ({comp['ventaja_venta_pct_media']:+.2f}%)\n"
                f"• Spread: {cfg['primary_usd']:.0f}$ <b>{comp['spread_a_medio']:.2f}%</b> vs {cfg['secondary_usd']:.0f}$ <b>{comp['spread_b_medio']:.2f}%</b>\n"
                f"• Liquidez Top10 Compra: {comp['liq_buy_a_media']:,.0f} vs {comp['liq_buy_b_media']:,.0f} USDT"
            )
        else:
            bloques.append("ℹ️ La comparativa 500$ vs 50$ se irá completando con tus muestras propias.")

        b.send_message(message.chat.id, "\n\n".join(bloques))

    @b.message_handler(func=lambda m: m.text == BTN_EXPORTAR)
    def handle_exportar(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            return
        b.send_message(message.chat.id, "📦 Generando paquete ZIP con 7 CSVs + informe Markdown...")
        buf = generar_paquete_exportacion_zip()
        buf.name = "reporte_estadistico_usdt_ves.zip"
        b.send_document(
            message.chat.id,
            buf,
            caption="📦 Paquete estadístico completo (muestras BDV, perfiles hora/día/mes, matriz 7×24 y comparativa 500$ vs 50$).",
        )

    @b.message_handler(func=lambda m: m.text == BTN_ESTADO)
    def handle_estado(message: Any) -> None:
        if not es_usuario_autorizado(message.chat.id):
            return
        cfg = get_env_config()
        res = get_resumen_db()
        lines = [
            "<b>🔔 Estado del Monitor y Alertas</b>",
            f"• Alertas automáticas: <b>{'ACTIVADAS ✅' if res['alertas_activas'] else 'PAUSADAS ⏸️'}</b> (usa /alertas para alternar)",
            f"• Umbrales alerta: Compra ≤ <b>P{cfg['alert_buy_percentile']:.0f}</b> | Venta ≥ <b>P{cfg['alert_sell_percentile']:.0f}</b> | Cooldown <b>{cfg['alert_cooldown_hours']:.0f}h</b>",
            f"• Recolección: cada <b>{cfg['sample_interval_min']} min</b> | Método: <b>{', '.join(cfg['pay_types'])}</b>",
            f"• Total registros SQLite: <b>{res['total']:,}</b>",
            "",
            "<b>Desglose por origen:</b>",
        ]
        for orig, info in res["por_origen"].items():
            min_f = (info["min_ts"] or "")[:10]
            max_f = (info["max_ts"] or "")[:10]
            lines.append(f"• <code>{orig}</code>: <b>{info['n']:,}</b> ({min_f} → {max_f})")
        if res["tiers_propio"]:
            lines.append("\n<b>Tickets propios capturados:</b>")
            for t in res["tiers_propio"]:
                lines.append(f"• {float(t['tier_usd']):.0f}$ BCV: <b>{t['n']}</b> muestras (última {(t['max_ts'] or '')[:16].replace('T', ' ')})")
        ua = res["ultima_alerta"]
        if ua:
            lines.append(
                f"\n<b>Última alerta:</b> {ua['tipo']} el {(ua['ts_vet'] or '')[:16].replace('T', ' ')} VET "
                f"(brecha {ua['brecha_pct']:.2f}%, P{ua['percentil']:.0f})"
            )
        else:
            lines.append("\n<i>Aún no se han disparado alertas automáticas.</i>")
        b.send_message(message.chat.id, "\n".join(lines))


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
                            print("[+] Alerta estadística enviada por Telegram.")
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
