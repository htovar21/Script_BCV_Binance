"""CLI unificada para captura en vivo, backfill histórico, análisis estadístico y exportación ZIP."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd

# Evitar UnicodeEncodeError en consola Windows cp1252
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

from analytics import (
    calcular_comparativa_tiers,
    calcular_matriz_dia_hora,
    calcular_perfil_dia_semana,
    calcular_perfil_horario,
    calcular_perfil_mensual,
    evaluar_senal_actual,
    generar_excel_estadistico,
    generar_paquete_exportacion_zip,
)
from collector import (
    get_env_config,
    get_resumen_db,
    init_db,
    recolectar_muestra,
    seed_historico,
)


def imprimir_analisis(tier_primary: float, tier_secondary: float) -> None:
    res = get_resumen_db()
    print("\n" + "=" * 78)
    print(f"RESUMEN DE BASE DE DATOS (total={res['total']:,} registros)")
    print("=" * 78)
    for orig, info in res["por_origen"].items():
        print(f"  - {orig:<15}: {info['n']:>7,} | {(info['min_ts'] or '')[:10]} -> {(info['max_ts'] or '')[:10]}")

    ph = calcular_perfil_horario(tier_usd=tier_primary)
    print("\n" + "=" * 78)
    print("1. PERFIL HORARIO INTRADIARIO (00-23 VET | Solo datos intradía, sin seed_diario)")
    print("=" * 78)
    if ph.empty:
        print("  Sin datos intradía suficientes.")
    else:
        print(f"{'Hora':>4} | {'n_d':>4} | {'n_m':>5} | {'ΔBuy%':>7} | {'P25/P75 Buy':>15} | {'WRC%':>5} | {'ΔSell%':>7} | {'WRV%':>5} | {'Spr%':>6}")
        print("-" * 78)
        for r in ph.itertuples(index=False):
            if int(r.n_dias) == 0:
                continue
            iqr = f"{r.buy_p25:+.2f}/{r.buy_p75:+.2f}"
            print(
                f"{int(r.hora):02d}:00| {int(r.n_dias):>4} | {int(r.n_muestras):>5} | "
                f"{r.buy_delta_media:+6.3f}% | {iqr:>15} | {r.win_rate_compra_pct:4.1f}% | "
                f"{r.sell_delta_media:+6.3f}% | {r.win_rate_venta_pct:4.1f}% | {r.spread_medio_pct:+5.2f}%"
            )

    pdow = calcular_perfil_dia_semana(tier_usd=tier_primary)
    print("\n" + "=" * 78)
    print("2. PERFIL POR DÍA DE LA SEMANA (1 promedio por fecha calendario | vs MA15)")
    print("=" * 78)
    if not pdow.empty:
        print(f"{'Día':<10} | {'n':>3} | {'Brecha%':>7} | {'Rel(pp)':>8} | {'Mediana':>8} | {'P25/P75':>13} | {'WRC%':>5} | {'WRV%':>5}")
        print("-" * 78)
        for r in pdow.itertuples(index=False):
            iqr = f"{r.p25:+.2f}/{r.p75:+.2f}" if pd.notna(r.p25) else "n/a"
            print(
                f"{r.dia_nombre:<10} | {int(r.n_dias):>3} | {r.brecha_buy_media:6.2f}% | "
                f"{r.brecha_rel_media:+7.3f} | {r.brecha_rel_mediana:+7.3f} | {iqr:>13} | "
                f"{r.win_rate_compra_pct:4.1f}% | {r.win_rate_venta_pct:4.1f}%"
            )

    ciclos, pdom = calcular_perfil_mensual(tier_usd=tier_primary)
    print("\n" + "=" * 78)
    print("3. CICLOS QUINCENALES DEL MES (desestacionalizado vs MA15)")
    print("=" * 78)
    if not ciclos.empty:
        print(f"{'Tramo':<22} | {'n':>3} | {'Rel(pp)':>8} | {'Mediana':>8} | {'Std':>6} | {'WRC%':>5} | {'WRV%':>5}")
        print("-" * 78)
        for r in ciclos.itertuples(index=False):
            print(
                f"{str(r.tramo):<22} | {int(r.n_dias):>3} | {r.brecha_rel_media:+7.3f} | "
                f"{r.brecha_rel_mediana:+7.3f} | {r.std:5.2f} | {r.win_rate_compra_pct:4.1f}% | {r.win_rate_venta_pct:4.1f}%"
            )

    if not pdom.empty:
        print("\n--- TOP 5 FECHAS DEL MES (1-31) ---")
        bc = pdom.sort_values("brecha_rel_media", ascending=True).head(5)
        bv = pdom.sort_values("brecha_rel_media", ascending=False).head(5)
        print("  🟢 Mejor COMPRA: " + ", ".join(f"Día {int(r.dia_mes)} ({r.brecha_rel_media:+.2f}pp, WR {r.win_rate_compra_pct:.0f}%, n={int(r.n_dias)})" for r in bc.itertuples(index=False)))
        print("  🟠 Mejor VENTA : " + ", ".join(f"Día {int(r.dia_mes)} ({r.brecha_rel_media:+.2f}pp, WR {r.win_rate_venta_pct:.0f}%, n={int(r.n_dias)})" for r in bv.itertuples(index=False)))

    mat = calcular_matriz_dia_hora(tier_usd=tier_primary)
    tc = mat.get("top_compra", pd.DataFrame())
    tv = mat.get("top_venta", pd.DataFrame())
    if not tc.empty:
        print("\n" + "=" * 78)
        print("4. TOP 5 COMBINACIONES DÍA × HORA (efecto semanal + intradía)")
        print("=" * 78)
        print("  🟢 COMPRA:")
        for r in tc.itertuples(index=False):
            print(f"     {r.dia_nombre:<10} {int(r.hora):02d}:00 VET | score={r.score_buy_pct:+.3f}% (dia={r.dia_efecto_pct:+.2f}%, hora={r.buy_delta:+.2f}%)")
        print("  🟠 VENTA:")
        for r in tv.itertuples(index=False):
            print(f"     {r.dia_nombre:<10} {int(r.hora):02d}:00 VET | score={r.score_sell_pct:+.3f}% (dia={r.dia_efecto_pct:+.2f}%, hora={r.sell_delta:+.2f}%)")

    comp = calcular_comparativa_tiers(tier_a=tier_primary, tier_b=tier_secondary)
    print("\n" + "=" * 78)
    print(f"5. COMPARATIVA REAL BANCO DE VENEZUELA: {tier_primary:.0f}$ vs {tier_secondary:.0f}$")
    print("=" * 78)
    if comp.get("n_pares", 0) > 0:
        print(f"  Pares capturados: {comp['n_pares']}")
        print(f"  Ahorro compra {tier_primary:.0f}$ vs {tier_secondary:.0f}$: {comp['ahorro_compra_ves_media']:+.3f} VES/USDT ({comp['ahorro_compra_pct_media']:+.3f}%)")
        print(f"  Ventaja venta {tier_primary:.0f}$ vs {tier_secondary:.0f}$: {comp['ventaja_venta_ves_media']:+.3f} VES/USDT ({comp['ventaja_venta_pct_media']:+.3f}%)")
        print(f"  Spread medio: {tier_primary:.0f}$={comp['spread_a_medio']:.3f}% | {tier_secondary:.0f}$={comp['spread_b_medio']:.3f}%")
        print(f"  Liquidez Top10 compra: {comp['liq_buy_a_media']:,.0f} vs {comp['liq_buy_b_media']:,.0f} USDT")
    else:
        print("  Aún sin pares propios capturados. Ejecuta sin flags o con --once.")

    senal = evaluar_senal_actual(tier_primary=tier_primary, tier_secondary=tier_secondary)
    pron = senal.get("pronostico") or {}
    if pron.get("ok"):
        print("\n" + "=" * 78)
        print("6. PRONÓSTICO ESTADÍSTICO (WALK-FORWARD RIDGE)")
        print("=" * 78)
        c, h24, h48 = pron["corto"], pron["h24"], pron["h48"]
        print(f"  Corto ({c['ventana']}): {c['texto']} ({c['cambio_pct']:+.3f}% -> ~{c['precio_bs']:,.2f} Bs)")
        print(f"  24h (+1d): {h24['texto']} | pred={h24['pred_pct']:+.3f}% (~{h24['precio_bs']:,.2f} Bs) | IQR={h24['p25_bs']:,.0f}-{h24['p75_bs']:,.0f} | Prob↑={h24['prob_subida_pct']:.1f}% | HR OOS={h24['hit_rate_pct']:.1f}% | MAE={h24['mae_pct']:.2f}%")
        print(f"  48h (+2d): {h48['texto']} | pred={h48['pred_pct']:+.3f}% (~{h48['precio_bs']:,.2f} Bs) | IQR={h48['p25_bs']:,.0f}-{h48['p75_bs']:,.0f} | Prob↑={h48['prob_subida_pct']:.1f}% | HR OOS={h48['hit_rate_pct']:.1f}% | MAE={h48['mae_pct']:.2f}%")
        print(f"  Consejo: {senal.get('consejo_simple', '')}")


def imprimir_panel_vivo(muestras: list[dict], cfg: dict) -> None:
    senal = evaluar_senal_actual(muestras_actuales=muestras)
    if not senal.get("ok"):
        print(f"[!] {senal.get('error')}")
        return

    print("\n" + "+" + "-" * 68 + "+")
    print(f"| CONSULTA: {senal['ts_vet'][:19].replace('T', ' ')} VET ({senal['dia_nombre']})".ljust(69) + "|")
    print(f"| MÉTODO  : {senal['pay_type']} | BCV ({senal['bcv_fuente']}): {senal['bcv']:,.4f} VES".ljust(69) + "|")
    print("+" + "-" * 68 + "+")
    for m in muestras:
        tier = float(m["tier_usd"])
        eq_ves = m["bcv"] * tier
        print(
            f"| [{tier:>3.0f}$ = {eq_ves:>10,.0f} VES] "
            f"BUY med={m['p2p_buy_median']:,.2f} (vwap {m['p2p_buy_vwap']:,.2f}) | "
            f"SELL med={m['p2p_sell_median']:,.2f} | spr={m['spread_pct']:.2f}%"
        )
        print(
            f"|   Brecha C/V: {m['brecha_buy_pct']:.2f}% / {m['brecha_sell_pct']:.2f}% | "
            f"Liq10 C/V: {m['p2p_buy_liq10_usdt']:,.0f} / {m['p2p_sell_liq10_usdt']:,.0f} USDT "
            f"({m['p2p_buy_ads_total']}/{m['p2p_sell_ads_total']} ads)"
        )
    print("+" + "-" * 68 + "+")
    eq_p = senal.get("eq_primary")
    if eq_p and eq_p.get("usdt_vender_para_cubrir"):
        print(
            f"| EQUIV {eq_p['tier_usd']:.0f}$ BCV: vender {eq_p['usdt_vender_para_cubrir']:.2f} USDT "
            f"(ahorro {eq_p['ahorro_usdt_cubrir']:.2f} USDT / {eq_p['ahorro_pct_cubrir']:.1f}%)"
        )
    print(f"| SEÑAL: {senal['clasificacion']} (Compra {senal['score_compra']:.0f}/100 | Venta {senal['score_venta']:.0f}/100)")
    pron = senal.get("pronostico") or {}
    if pron.get("ok"):
        c = pron["corto"]
        h24 = pron["h24"]
        h48 = pron["h48"]
        print(f"| PRONÓSTICO {c['ventana']}: {c['texto']} ({c['cambio_pct']:+.2f}% -> ~{c['precio_bs']:,.0f} Bs)")
        print(f"| PRONÓSTICO 24h: {h24['texto']} (~{h24['p25_bs']:,.0f}-{h24['p75_bs']:,.0f} Bs | prob {h24['prob_subida_pct']:.0f}% | HR {h24['hit_rate_pct']:.1f}%)")
        print(f"| PRONÓSTICO 48h: {h48['texto']} (~{h48['p25_bs']:,.0f}-{h48['p75_bs']:,.0f} Bs | prob {h48['prob_subida_pct']:.0f}% | HR {h48['hit_rate_pct']:.1f}%)")
        print(f"| CONSEJO: {senal.get('consejo_simple', '')}")
    print(f"| Próx. compra: {senal['prox_compra']}")
    print(f"| Próx. venta : {senal['prox_venta']}")
    print("+" + "-" * 68 + "+")


def main() -> None:
    parser = argparse.ArgumentParser(description="Monitor Estadístico USDT/VES (BCV + Binance P2P BDV)")
    parser.add_argument("--once", action="store_true", help="Captura 1 muestra (500$ y 50$), imprime línea resumen y sale.")
    parser.add_argument("--seed", action="store_true", help="Migra historial.csv y descarga datasets históricos abiertos.")
    parser.add_argument("--analisis", action="store_true", help="Imprime tablas estadísticas completas.")
    parser.add_argument(
        "--export",
        nargs="?",
        const="analisis_estadistico_usdt_ves.xlsx",
        default=None,
        help="Exporta Excel multi-pestaña (.xlsx) o paquete CSV (.zip si termina en .zip).",
    )
    parser.add_argument(
        "--webhook",
        default=None,
        help="Configura webhook de Telegram (URL https://...) o 'off' para desactivarlo.",
    )
    args = parser.parse_args()

    init_db()
    cfg = get_env_config()

    if args.webhook is not None:
        import telebot
        if not cfg["telegram_token"]:
            print("[!] Falta TELEGRAM_TOKEN en .env")
            sys.exit(1)
        tb = telebot.TeleBot(cfg["telegram_token"], parse_mode="HTML")
        if args.webhook.strip().lower() in ("off", "delete", "none", ""):
            tb.remove_webhook()
            print("[+] Webhook eliminado. Ya puedes usar app.py local en polling.")
        else:
            import hashlib, hmac
            url = args.webhook.strip().rstrip("/")
            if not url.endswith("/api/webhook"):
                url += "/api/webhook"
            secret = hmac.new(cfg["telegram_token"].encode("utf-8"), b"tg-webhook-bdv-v1", hashlib.sha256).hexdigest()[:32]
            tb.set_webhook(url=url, secret_token=secret)
            print(f"[+] Webhook configurado en: {url}")
        return

    if args.seed:
        res = seed_historico()
        print("[+] Seed completado:")
        for k, v in res["insertados"].items():
            print(f"    - Insertados {k}: {v:,}")
        if res["errores"]:
            print(f"    - Errores: {res['errores']}")
        print(f"    - Total registros en monitor.db: {res['resumen']['total']:,}")
        for orig, info in res["resumen"]["por_origen"].items():
            print(f"      * {orig}: {info['n']:,} ({(info['min_ts'] or '')[:10]} -> {(info['max_ts'] or '')[:10]})")
        return

    if args.analisis:
        imprimir_analisis(cfg["primary_usd"], cfg["secondary_usd"])
        return

    if args.export is not None:
        out_path = Path(args.export)
        if out_path.suffix.lower() == ".zip":
            buf = generar_paquete_exportacion_zip(tier_usd=cfg["primary_usd"], tier_secondary=cfg["secondary_usd"])
        else:
            buf = generar_excel_estadistico(tier_usd=cfg["primary_usd"], tier_secondary=cfg["secondary_usd"])
        out_path.write_bytes(buf.getvalue())
        print(f"[+] Exportado archivo estadístico en: {out_path.resolve()} ({out_path.stat().st_size:,} bytes)")
        return

    muestras = recolectar_muestra()
    if not muestras:
        print("[!] No se pudo capturar muestra en vivo.")
        sys.exit(1)

    if args.once:
        resumen = " | ".join(
            f"{m['tier_usd']:.0f}$: B={m['p2p_buy_median']:.2f} S={m['p2p_sell_median']:.2f} "
            f"spr={m['spread_pct']:.2f}% br={m['brecha_buy_pct']:.2f}% liq={m['p2p_buy_liq10_usdt']:.0f}"
            for m in muestras
        )
        bcv = muestras[0]["bcv"]
        bf = muestras[0]["bcv_fuente"]
        print(f"[{muestras[0]['ts_vet'][:19]} VET] BCV={bcv:.4f} ({bf}) | {muestras[0]['pay_type']} | {resumen}")
        return

    imprimir_panel_vivo(muestras, cfg)
    if sys.stdin.isatty():
        input("\nPresiona ENTER para salir...")


if __name__ == "__main__":
    main()
