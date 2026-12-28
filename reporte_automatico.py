"""Runner serverless para GitHub Actions: sincronización, comandos pendientes, captura P2P BDV, alertas y reporte."""

from __future__ import annotations

import argparse
import datetime
import os
import sys

# Salida UTF-8 segura en consolas Windows
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

import app as bot_app
from analytics import (
    evaluar_senal_actual,
    generar_dashboard_temporal,
    guardar_perfiles_precalculados,
    verificar_y_registrar_alerta,
)
from collector import (
    UTC_TZ,
    VET_TZ,
    _seed_dolarapi,
    get_conn,
    get_env_config,
    guardar_estado_bot,
    init_db,
    leer_estado_bot,
    now_vet,
    recolectar_muestra,
    registrar_pronostico_csv,
    seed_historico,
    sincronizar_archivos_y_db,
)


def preparar_datos() -> None:
    """Inicializa SQLite, sincroniza CSVs versionados y carga/refresca semillas históricas si faltan."""
    init_db()
    sync = sincronizar_archivos_y_db()
    print(f"[*] Sync archivos<->DB: {sync}")

    with get_conn() as conn:
        n_intra = conn.execute("SELECT COUNT(*) FROM cotizaciones WHERE origen = 'seed_intradia'").fetchone()[0]
        row_d = conn.execute(
            "SELECT COUNT(*), MAX(ts_vet) FROM cotizaciones WHERE origen = 'seed_diario'"
        ).fetchone()
        n_diario = int(row_d[0] or 0)
        max_diario = row_d[1] or ""

    if n_intra == 0:
        print("[*] Sin seed_intradia en caché; ejecutando seed_historico() completo...")
        res = seed_historico()
        print(f"[+] Seed listo: {res['insertados']} | total={res['resumen']['total']:,}")
    else:
        hoy = now_vet().date()
        necesita_diario = n_diario == 0
        if max_diario:
            try:
                ult_fecha = datetime.date.fromisoformat(max_diario[:10])
                if (hoy - ult_fecha).days > 2:
                    necesita_diario = True
            except ValueError:
                necesita_diario = True

        if necesita_diario:
            try:
                ins = _seed_dolarapi()
                print(f"[+] Refresco rápido seed_diario (DolarApi): +{ins} filas")
            except Exception as e:
                print(f"[!] No se pudo refrescar seed_diario: {e}")

    try:
        cfg = get_env_config()
        p_cache = guardar_perfiles_precalculados(tier_usd=cfg["primary_usd"])
        print(f"[+] Perfiles precalculados actualizados: {p_cache.name} ({p_cache.stat().st_size:,} bytes)")
    except Exception as e:
        print(f"[!] Error generando perfiles_precalculados.json: {e}")


def procesar_updates_pendientes(bot_instance) -> int:
    """Responde comandos/botones pendientes en Telegram evitando 409 Conflict si app.py local está abierto."""
    if bot_instance is None or not bot_app.CHAT_ID_AUTORIZADO:
        return 0

    estado = leer_estado_bot()
    last_id = int(estado.get("last_update_id") or 0)
    try:
        updates = bot_instance.get_updates(offset=last_id + 1, timeout=2)
    except Exception as e:
        msg = str(e)
        if "409" in msg or "Conflict" in msg:
            print("[i] Webhook en tiempo real activo; los comandos se atienden vía Vercel.")
        else:
            print(f"[!] Error leyendo updates de Telegram: {e}")
        return 0

    if not updates:
        return 0

    max_id = max(u.update_id for u in updates)
    # Deduplicar comandos repetidos manteniendo el más reciente del usuario autorizado
    unicos: dict[str, object] = {}
    orden: list[str] = []
    for u in updates:
        msg_obj = getattr(u, "message", None)
        if msg_obj is None:
            continue
        if not bot_app.es_usuario_autorizado(msg_obj.chat.id):
            continue
        clave = (getattr(msg_obj, "text", None) or f"upd_{u.update_id}").strip()
        if clave in unicos:
            orden.remove(clave)
        unicos[clave] = u
        orden.append(clave)

    a_procesar = [unicos[k] for k in orden]
    if a_procesar:
        try:
            bot_instance.process_new_updates(a_procesar)
            print(f"[+] Procesados {len(a_procesar)} comandos/botones pendientes en Telegram.")
        except Exception as e:
            print(f"[!] Error procesando comandos pendientes: {e}")

    guardar_estado_bot({"last_update_id": max_id})
    return len(a_procesar)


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


def main() -> None:
    parser = argparse.ArgumentParser(description="Runner serverless BCV + Binance P2P (BDV 500$/50$)")
    parser.add_argument("--dry-run", action="store_true", help="Actualiza DB y CSVs sin enviar mensajes a Telegram.")
    parser.add_argument("--forzar-reporte", action="store_true", help="Fuerza envío del reporte actual a Telegram.")
    args = parser.parse_args()

    cfg = get_env_config()
    bot_instance = bot_app.bot
    chat_id = bot_app.CHAT_ID_AUTORIZADO

    preparar_datos()

    if not args.dry_run:
        procesar_updates_pendientes(bot_instance)

    muestras = recolectar_muestra(actualizar_archivos_git=True)
    if not muestras:
        print("[!] No se pudo capturar muestra en vivo.")
        sys.exit(1)

    senal = evaluar_senal_actual(muestras_actuales=muestras)
    registrar_pronostico_csv(senal.get("pronostico") or {})
    prim = senal.get("primary") or {}
    print(
        f"[+] Captura BDV ({len(muestras)} tickets) | {prim.get('ts_vet')} | "
        f"BCV={prim.get('bcv', 0):.4f} ({prim.get('bcv_fuente')}) | "
        f"Buy={prim.get('p2p_buy_median', 0):.2f} | Sell={prim.get('p2p_sell_median', 0):.2f} | "
        f"Señal={senal.get('clasificacion')}"
    )

    if args.dry_run:
        alerta_preview = verificar_y_registrar_alerta(senal, registrar=False)
        print(f"[dry-run] Alerta evaluada: {'SI' if alerta_preview else 'NO'}")
        return

    if bot_instance is None or not chat_id:
        print("[!] TELEGRAM_TOKEN o TELEGRAM_CHAT_ID no configurados; solo se guardaron datos.")
        return

    # 1. Alerta proactiva 24/7 (con cooldown de 4h persistido en estado_bot.json)
    alerta = verificar_y_registrar_alerta(senal, registrar=True)
    alerta_enviada = False
    if alerta:
        try:
            bot_instance.send_message(chat_id, alerta)
            alerta_enviada = True
            print("[+] Alerta enviada por Telegram.")
        except Exception as e:
            print(f"[!] Error enviando alerta por Telegram: {e}")

    # 2. Reporte periódico minimalista (sin duplicar si ya salió alerta en este ciclo)
    estado = leer_estado_bot()
    ahora_v = now_vet()
    now_u_str = datetime.datetime.now(UTC_TZ).strftime("%Y-%m-%dT%H:%M:%S+00:00")
    event_name = os.getenv("GITHUB_EVENT_NAME", "")
    input_dash = os.getenv("INPUT_ENVIAR_DASHBOARD", "false").strip().lower() in ("1", "true", "si", "yes")
    es_manual = args.forzar_reporte or event_name == "workflow_dispatch"
    mins_ult = _minutos_desde(estado.get("ultimo_reporte_utc", ""))

    if alerta_enviada and not es_manual:
        guardar_estado_bot({"ultimo_reporte_utc": now_u_str})
        print("[i] Alerta enviada; se omite reporte adicional para no duplicar.")
    elif es_manual or (6 <= ahora_v.hour <= 23 and mins_ult >= 50.0):
        try:
            bot_instance.send_message(chat_id, bot_app._fmt_senal_html(senal))
            guardar_estado_bot({"ultimo_reporte_utc": now_u_str})
            print("[+] Reporte minimalista enviado por Telegram.")
        except Exception as e:
            print(f"[!] Error enviando reporte por Telegram: {e}")
    else:
        print(f"[i] Datos guardados en silencio (hora VET={ahora_v.strftime('%H:%M')}, hace {mins_ult:.0f} min del último reporte).")

    # 3. Dashboard visual solo cuando se solicita explícitamente (mantiene el chat diario limpio)
    if es_manual and input_dash:
        fecha_hoy = ahora_v.strftime("%Y-%m-%d")
        try:
            buf = generar_dashboard_temporal(tier_usd=cfg["primary_usd"])
            bot_instance.send_photo(
                chat_id,
                buf,
                caption=f"📅 Guía visual: ¿Cuándo conviene comprar o vender? ({fecha_hoy})",
            )
            guardar_estado_bot({"ultimo_dashboard_fecha": fecha_hoy})
            print("[+] Guía visual enviada por Telegram.")
        except Exception as e:
            print(f"[!] Error enviando guía visual: {e}")


if __name__ == "__main__":
    main()
