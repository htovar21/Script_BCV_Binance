"""Recolección resiliente de BCV y Binance P2P (VES), almacenamiento SQLite WAL y backfill histórico."""

from __future__ import annotations

import csv
import datetime
import io
import json
import os
import sqlite3
import statistics
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd
import requests
import urllib3
from bs4 import BeautifulSoup
from dotenv import load_dotenv

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

DB_PATH = str(BASE_DIR / "monitor.db")
LEGACY_CSV_PATH = str(BASE_DIR / "historial.csv")
DATOS_DIR = BASE_DIR / "datos"
PROPIO_CSV_PATH = DATOS_DIR / "cotizaciones_bdv.csv"
PRONOSTICOS_CSV_PATH = DATOS_DIR / "pronosticos_log.csv"
BUNDLED_ESTADO_JSON_PATH = DATOS_DIR / "estado_bot.json"
ESTADO_JSON_PATH = BUNDLED_ESTADO_JSON_PATH
RAW_BDV_CSV_URL = "https://raw.githubusercontent.com/htovar21/Script_BCV_Binance/main/datos/cotizaciones_bdv.csv"

IS_SERVERLESS = bool(
    os.getenv("VERCEL")
    or os.getenv("AWS_LAMBDA_FUNCTION_NAME")
    or not os.access(BASE_DIR, os.W_OK)
)
RUNTIME_DIR = Path(tempfile.gettempdir()) / "binance_monitor" if IS_SERVERLESS else BASE_DIR
SYNC_STAMP_PATH = RUNTIME_DIR / ".sync_ts"
if IS_SERVERLESS:
    RUNTIME_DIR.mkdir(parents=True, exist_ok=True)
    DB_PATH = str(RUNTIME_DIR / "monitor.db")
    ESTADO_JSON_PATH = RUNTIME_DIR / "estado_bot.json"

COT_COLUMNS = [
    "ts_utc", "ts_vet", "tier_usd", "pay_type", "monto_ves_filtro",
    "bcv", "bcv_fuente",
    "p2p_buy_best", "p2p_buy_median", "p2p_buy_vwap", "p2p_buy_min5",
    "p2p_buy_max5", "p2p_buy_std5", "p2p_buy_liq10_usdt", "p2p_buy_ads_total",
    "p2p_sell_best", "p2p_sell_median", "p2p_sell_vwap", "p2p_sell_min5",
    "p2p_sell_max5", "p2p_sell_std5", "p2p_sell_liq10_usdt", "p2p_sell_ads_total",
    "spread_ves", "spread_pct", "brecha_buy_pct", "brecha_sell_pct",
    "factor_buy", "factor_sell", "origen",
]

try:
    VET_TZ: datetime.tzinfo = ZoneInfo("America/Caracas")
except Exception:
    VET_TZ = datetime.timezone(datetime.timedelta(hours=-4))

UTC_TZ = datetime.timezone.utc

BCV_URL = "https://www.bcv.org.ve/"
DOLARAPI_OFICIAL_URL = "https://ve.dolarapi.com/v1/dolares/oficial"
BINANCE_P2P_URL = "https://p2p.binance.com/bapi/c2c/v2/friendly/c2c/adv/search"
USDT_VE_CSV_URL = "https://usdt.com.ve/data/usdt-ves-historical.csv"
DOLARAPI_HIST_URL = "https://ve.dolarapi.com/v1/historicos/dolares"

HTTP_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "*/*",
}


def get_env_config() -> dict[str, Any]:
    """Lee la configuración operativa desde variables de entorno (.env)."""
    load_dotenv(BASE_DIR / ".env", override=False)
    pay_types_raw = os.getenv("P2P_PAY_TYPES", "BancoDeVenezuela")
    pay_types = [p.strip() for p in pay_types_raw.split(",") if p.strip()] or ["BancoDeVenezuela"]

    tiers_raw = os.getenv("P2P_TIERS_USD", "500,50")
    tiers: list[float] = []
    for item in tiers_raw.split(","):
        item = item.strip()
        if item:
            try:
                tiers.append(float(item))
            except ValueError:
                pass
    if not tiers:
        tiers = [500.0, 50.0]

    primary_usd = float(os.getenv("P2P_PRIMARY_USD", str(tiers[0])))
    secondary_usd = next((t for t in tiers if abs(t - primary_usd) > 1e-6), tiers[-1])

    return {
        "telegram_token": os.getenv("TELEGRAM_TOKEN", ""),
        "telegram_chat_id": os.getenv("TELEGRAM_CHAT_ID", ""),
        "pay_types": pay_types,
        "tiers_usd": tiers,
        "primary_usd": primary_usd,
        "secondary_usd": secondary_usd,
        "sample_interval_min": max(1, int(float(os.getenv("SAMPLE_INTERVAL_MIN", "15")))),
        "alertas_activas_default": os.getenv("ALERTAS_ACTIVAS", "true").strip().lower() in ("1", "true", "si", "yes", "on"),
        "alert_cooldown_hours": float(os.getenv("ALERT_COOLDOWN_HOURS", "4")),
        "alert_buy_percentile": float(os.getenv("ALERT_BUY_PERCENTILE", "15")),
        "alert_sell_percentile": float(os.getenv("ALERT_SELL_PERCENTILE", "85")),
    }


def now_vet() -> datetime.datetime:
    """Devuelve la fecha/hora actual en zona horaria Venezuela (UTC-4)."""
    return datetime.datetime.now(UTC_TZ).astimezone(VET_TZ)


def get_conn(db_path: str = DB_PATH) -> sqlite3.Connection:
    """Abre una conexión SQLite configurada en modo WAL segura para concurrencia."""
    conn = sqlite3.connect(db_path, timeout=15)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn


def init_db(db_path: str = DB_PATH) -> None:
    """Crea tablas e índices necesarios si no existen."""
    with get_conn(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS cotizaciones (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts_utc TEXT NOT NULL,
                ts_vet TEXT NOT NULL,
                tier_usd REAL NOT NULL,
                pay_type TEXT NOT NULL,
                monto_ves_filtro REAL,
                bcv REAL NOT NULL,
                bcv_fuente TEXT NOT NULL,
                p2p_buy_best REAL,
                p2p_buy_median REAL,
                p2p_buy_vwap REAL,
                p2p_buy_min5 REAL,
                p2p_buy_max5 REAL,
                p2p_buy_std5 REAL,
                p2p_buy_liq10_usdt REAL,
                p2p_buy_ads_total INTEGER,
                p2p_sell_best REAL,
                p2p_sell_median REAL,
                p2p_sell_vwap REAL,
                p2p_sell_min5 REAL,
                p2p_sell_max5 REAL,
                p2p_sell_std5 REAL,
                p2p_sell_liq10_usdt REAL,
                p2p_sell_ads_total INTEGER,
                spread_ves REAL,
                spread_pct REAL,
                brecha_buy_pct REAL,
                brecha_sell_pct REAL,
                factor_buy REAL,
                factor_sell REAL,
                origen TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_cot_uniq
            ON cotizaciones(ts_utc, tier_usd, pay_type, origen)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_cot_origen_ts
            ON cotizaciones(origen, tier_usd, ts_vet)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS alertas_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts_utc TEXT NOT NULL,
                ts_vet TEXT NOT NULL,
                tipo TEXT NOT NULL,
                tier_usd REAL,
                precio REAL,
                bcv REAL,
                brecha_pct REAL,
                zscore REAL,
                percentil REAL,
                mensaje TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS config_estado (
                clave TEXT PRIMARY KEY,
                valor TEXT
            )
            """
        )
        conn.commit()


def get_config_valor(clave: str, default: str | None = None, db_path: str = DB_PATH) -> str | None:
    init_db(db_path)
    with get_conn(db_path) as conn:
        row = conn.execute("SELECT valor FROM config_estado WHERE clave = ?", (clave,)).fetchone()
        return row["valor"] if row else default


def set_config_valor(clave: str, valor: str, db_path: str = DB_PATH) -> None:
    init_db(db_path)
    with get_conn(db_path) as conn:
        conn.execute(
            "INSERT INTO config_estado (clave, valor) VALUES (?, ?) "
            "ON CONFLICT(clave) DO UPDATE SET valor = excluded.valor",
            (clave, str(valor)),
        )
        conn.commit()


def leer_estado_bot() -> dict[str, Any]:
    """Lee estado anónimo persistente en datos/estado_bot.json (sin tokens ni chat_id)."""
    default: dict[str, Any] = {
        "alertas_activas": get_env_config()["alertas_activas_default"],
        "last_update_id": 0,
        "ultimas_alertas_utc": {},
        "ultimo_reporte_utc": "",
        "ultimo_dashboard_fecha": "",
    }
    origen_json = ESTADO_JSON_PATH if ESTADO_JSON_PATH.exists() else BUNDLED_ESTADO_JSON_PATH
    if not origen_json.exists():
        return default
    try:
        data = json.loads(origen_json.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            for k in default:
                if k in data:
                    default[k] = data[k]
    except Exception as e:
        print(f"[!] Error leyendo estado_bot.json: {e}")
    return default


def guardar_estado_bot(updates: dict[str, Any]) -> dict[str, Any]:
    """Actualiza y persiste estado anónimo en datos/estado_bot.json (o /tmp en serverless)."""
    allowed_keys = {
        "alertas_activas",
        "last_update_id",
        "ultimas_alertas_utc",
        "ultimo_reporte_utc",
        "ultimo_dashboard_fecha",
    }
    estado = leer_estado_bot()
    for k, v in updates.items():
        if k in allowed_keys:
            estado[k] = v
    ESTADO_JSON_PATH.parent.mkdir(parents=True, exist_ok=True)
    ESTADO_JSON_PATH.write_text(
        json.dumps(estado, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    return estado


def get_alertas_activas(db_path: str = DB_PATH) -> bool:
    estado = leer_estado_bot()
    if ESTADO_JSON_PATH.exists() and "alertas_activas" in estado:
        return bool(estado["alertas_activas"])
    default = "true" if get_env_config()["alertas_activas_default"] else "false"
    val = get_config_valor("alertas_activas", default=default, db_path=db_path)
    return str(val).strip().lower() in ("1", "true", "si", "yes", "on")


def set_alertas_activas(activo: bool, db_path: str = DB_PATH) -> bool:
    flag = bool(activo)
    set_config_valor("alertas_activas", "true" if flag else "false", db_path=db_path)
    guardar_estado_bot({"alertas_activas": flag})
    return flag


def fetch_bcv_rate(db_path: str = DB_PATH) -> tuple[float | None, str]:
    """Obtiene tasa oficial BCV con cadena de 3 niveles: bcv.org.ve -> dolarapi -> caché SQLite."""
    # Nivel 1: scraping directo BCV
    try:
        res = requests.get(BCV_URL, headers=HTTP_HEADERS, verify=False, timeout=8)
        res.raise_for_status()
        soup = BeautifulSoup(res.content, "html.parser")
        rate_el = soup.find("div", id="dolar")
        if rate_el:
            strong = rate_el.find("strong")
            if strong:
                val = float(strong.text.strip().replace(".", "").replace(",", "."))
                if val > 0:
                    return val, "live"
    except Exception as e:
        print(f"[!] Error BCV live: {e}")

    # Nivel 2: fallback CDN en vivo (DolarApi)
    try:
        res = requests.get(DOLARAPI_OFICIAL_URL, headers=HTTP_HEADERS, timeout=8)
        res.raise_for_status()
        data = res.json()
        val = float(data["promedio"])
        if val > 0:
            return val, "dolarapi"
    except Exception as e:
        print(f"[!] Error BCV dolarapi: {e}")

    # Nivel 3: último BCV válido en base de datos
    try:
        init_db(db_path)
        with get_conn(db_path) as conn:
            row = conn.execute(
                """
                SELECT bcv FROM cotizaciones
                WHERE bcv > 0
                ORDER BY
                    CASE WHEN origen = 'propio' AND bcv_fuente IN ('live', 'dolarapi') THEN 0 ELSE 1 END,
                    ts_utc DESC
                LIMIT 1
                """
            ).fetchone()
            if row and row["bcv"]:
                return float(row["bcv"]), "cache"
    except Exception as e:
        print(f"[!] Error BCV cache: {e}")

    return None, "error"


def _summarize_orderbook(rows: list[dict[str, Any]], total_reported: int | None) -> dict[str, Any] | None:
    prices: list[float] = []
    vols: list[float] = []
    for item in rows:
        adv = item.get("adv") or {}
        try:
            p = float(adv["price"])
            v = float(adv.get("tradableQuantity", 0.0))
        except (KeyError, TypeError, ValueError):
            continue
        if p > 0:
            prices.append(p)
            vols.append(max(0.0, v))

    if not prices:
        return None

    p5 = prices[:5]
    v5 = vols[:5]
    med = float(statistics.median(p5))
    sum_v5 = sum(v5)
    vwap = float(sum(p * v for p, v in zip(p5, v5)) / sum_v5) if sum_v5 > 0 else med
    std5 = float(statistics.pstdev(p5)) if len(p5) > 1 else 0.0

    return {
        "best": float(p5[0]),
        "median": med,
        "vwap": vwap,
        "min5": float(min(p5)),
        "max5": float(max(p5)),
        "std5": std5,
        "liq10_usdt": float(sum(vols)),
        "ads_total": int(total_reported if total_reported is not None else len(rows)),
    }


def fetch_binance_orderbook(
    trade_type: str,
    amount_ves: float,
    pay_types: list[str] | None = None,
) -> dict[str, Any] | None:
    """Consulta el libro de órdenes Binance P2P USDT/VES (Top 10, métricas Top 5)."""
    cfg = get_env_config()
    pay_types = pay_types or cfg["pay_types"]
    headers = {**HTTP_HEADERS, "Content-Type": "application/json"}
    trans_amount = str(max(1, int(round(amount_ves))))

    intentos = [
        {"merchantCheck": True, "publisherType": "merchant"},
        {"merchantCheck": False, "publisherType": None},
    ]

    for filtro in intentos:
        payload: dict[str, Any] = {
            "asset": "USDT",
            "fiat": "VES",
            "merchantCheck": filtro["merchantCheck"],
            "page": 1,
            "payTypes": pay_types,
            "publisherType": filtro["publisherType"],
            "rows": 10,
            "tradeType": trade_type,
            "transAmount": trans_amount,
        }
        try:
            res = requests.post(BINANCE_P2P_URL, json=payload, headers=headers, timeout=15)
            data = res.json()
            rows = data.get("data") or []
            if data.get("success") and rows:
                summary = _summarize_orderbook(rows, data.get("total"))
                if summary:
                    summary["usados_solo_verificados"] = bool(filtro["merchantCheck"])
                    return summary
        except Exception as e:
            print(f"[!] Error Binance P2P ({trade_type}, {trans_amount} VES): {e}")
            break

    return None


def _calc_derivados(
    bcv: float | None,
    buy_med: float | None,
    sell_med: float | None,
) -> dict[str, float | None]:
    spread_ves = (buy_med - sell_med) if (buy_med is not None and sell_med is not None) else None
    spread_pct = (
        ((buy_med - sell_med) / sell_med) * 100.0
        if (buy_med is not None and sell_med is not None and sell_med > 0)
        else None
    )
    brecha_buy_pct = (
        ((buy_med - bcv) / bcv) * 100.0
        if (buy_med is not None and bcv is not None and bcv > 0)
        else None
    )
    brecha_sell_pct = (
        ((sell_med - bcv) / bcv) * 100.0
        if (sell_med is not None and bcv is not None and bcv > 0)
        else None
    )
    factor_buy = (bcv / buy_med) if (buy_med is not None and bcv is not None and buy_med > 0) else None
    factor_sell = (bcv / sell_med) if (sell_med is not None and bcv is not None and sell_med > 0) else None
    return {
        "spread_ves": spread_ves,
        "spread_pct": spread_pct,
        "brecha_buy_pct": brecha_buy_pct,
        "brecha_sell_pct": brecha_sell_pct,
        "factor_buy": factor_buy,
        "factor_sell": factor_sell,
    }


INSERT_COT_SQL = """
INSERT OR IGNORE INTO cotizaciones (
    ts_utc, ts_vet, tier_usd, pay_type, monto_ves_filtro, bcv, bcv_fuente,
    p2p_buy_best, p2p_buy_median, p2p_buy_vwap, p2p_buy_min5, p2p_buy_max5, p2p_buy_std5,
    p2p_buy_liq10_usdt, p2p_buy_ads_total,
    p2p_sell_best, p2p_sell_median, p2p_sell_vwap, p2p_sell_min5, p2p_sell_max5, p2p_sell_std5,
    p2p_sell_liq10_usdt, p2p_sell_ads_total,
    spread_ves, spread_pct, brecha_buy_pct, brecha_sell_pct, factor_buy, factor_sell, origen
) VALUES (
    ?, ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?, ?
)
"""


def _row_tuple(d: dict[str, Any]) -> tuple[Any, ...]:
    return (
        d["ts_utc"], d["ts_vet"], d["tier_usd"], d["pay_type"], d.get("monto_ves_filtro"),
        d["bcv"], d["bcv_fuente"],
        d.get("p2p_buy_best"), d.get("p2p_buy_median"), d.get("p2p_buy_vwap"),
        d.get("p2p_buy_min5"), d.get("p2p_buy_max5"), d.get("p2p_buy_std5"),
        d.get("p2p_buy_liq10_usdt"), d.get("p2p_buy_ads_total"),
        d.get("p2p_sell_best"), d.get("p2p_sell_median"), d.get("p2p_sell_vwap"),
        d.get("p2p_sell_min5"), d.get("p2p_sell_max5"), d.get("p2p_sell_std5"),
        d.get("p2p_sell_liq10_usdt"), d.get("p2p_sell_ads_total"),
        d.get("spread_ves"), d.get("spread_pct"), d.get("brecha_buy_pct"),
        d.get("brecha_sell_pct"), d.get("factor_buy"), d.get("factor_sell"),
        d["origen"],
    )


def _append_propio_csv(rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    DATOS_DIR.mkdir(parents=True, exist_ok=True)
    file_exists = PROPIO_CSV_PATH.exists() and PROPIO_CSV_PATH.stat().st_size > 0
    with PROPIO_CSV_PATH.open("a", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=COT_COLUMNS, extrasaction="ignore")
        if not file_exists:
            writer.writeheader()
        for r in rows:
            writer.writerow(r)


def _append_historial_csv(muestra: dict[str, Any], dt_vet: datetime.datetime) -> None:
    price_ref = muestra.get("p2p_sell_median")
    if price_ref is None:
        return
    bcv = float(muestra["bcv"])
    brecha = float(muestra.get("brecha_sell_pct") or ((price_ref - bcv) / bcv * 100.0))
    factor = float(muestra.get("factor_sell") or (bcv / price_ref))
    fecha_txt = dt_vet.strftime("%d/%m/%Y %I:%M %p")
    p = Path(LEGACY_CSV_PATH)
    existe = p.exists() and p.stat().st_size > 0
    with p.open("a", encoding="utf-8", newline="\n") as f:
        if not existe:
            f.write("Fecha,BCV,Binance,Brecha_Porcentaje,Factor\n")
        f.write(f"{fecha_txt},{bcv},{price_ref},{brecha:.2f},{factor:.4f}\n")


def registrar_pronostico_csv(pron: dict[str, Any]) -> bool:
    """Guarda 1 fila por hora en datos/pronosticos_log.csv para auditar precisión real (no-op en Vercel)."""
    if IS_SERVERLESS or not pron or not pron.get("ok"):
        return False
    ts_vet = str(pron.get("ts_vet") or "")
    hora_key = ts_vet[:13]
    if PRONOSTICOS_CSV_PATH.exists():
        try:
            lines = [ln for ln in PRONOSTICOS_CSV_PATH.read_text(encoding="utf-8").splitlines() if ln.strip()]
            if len(lines) > 1 and lines[-1].startswith(hora_key):
                return False
        except Exception:
            pass

    c = pron["corto"]
    h24 = pron["h24"]
    h48 = pron["h48"]
    cols = [
        "ts_vet", "bcv", "precio_compra_bs", "precio_venta_bs",
        "corto_ventana", "corto_cambio_pct", "corto_bs",
        "pred_24h_pct", "pred_24h_bs", "rango_24h_p25_bs", "rango_24h_p75_bs",
        "prob_subida_24h_pct", "direccion_24h",
        "pred_48h_pct", "pred_48h_bs", "prob_subida_48h_pct", "hit_rate_24h_pct",
    ]
    row = {
        "ts_vet": ts_vet,
        "bcv": round(float(pron["bcv"]), 4),
        "precio_compra_bs": round(float(pron["precio_base_bs"]), 2),
        "precio_venta_bs": round(float(pron["precio_venta_bs"]), 2),
        "corto_ventana": c["ventana"],
        "corto_cambio_pct": round(float(c["cambio_pct"]), 3),
        "corto_bs": round(float(c["precio_bs"]), 2),
        "pred_24h_pct": round(float(h24["pred_pct"]), 3),
        "pred_24h_bs": round(float(h24["precio_bs"]), 2),
        "rango_24h_p25_bs": round(float(h24["p25_bs"]), 2),
        "rango_24h_p75_bs": round(float(h24["p75_bs"]), 2),
        "prob_subida_24h_pct": round(float(h24["prob_subida_pct"]), 1),
        "direccion_24h": h24["dir"],
        "pred_48h_pct": round(float(h48["pred_pct"]), 3),
        "pred_48h_bs": round(float(h48["precio_bs"]), 2),
        "prob_subida_48h_pct": round(float(h48["prob_subida_pct"]), 1),
        "hit_rate_24h_pct": round(float(h24["hit_rate_pct"]), 1),
    }
    DATOS_DIR.mkdir(parents=True, exist_ok=True)
    existe = PRONOSTICOS_CSV_PATH.exists() and PRONOSTICOS_CSV_PATH.stat().st_size > 0
    with PRONOSTICOS_CSV_PATH.open("a", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        if not existe:
            w.writeheader()
        w.writerow(row)
    return True


def recolectar_muestra(
    tiers_usd: list[float] | None = None,
    pay_types: list[str] | None = None,
    db_path: str = DB_PATH,
    actualizar_archivos_git: bool = True,
) -> list[dict[str, Any]]:
    """Captura BCV + libro P2P BUY/SELL para todos los tickets configurados y los persiste en SQLite (y CSVs)."""
    init_db(db_path)
    cfg = get_env_config()
    tiers_usd = tiers_usd if tiers_usd is not None else cfg["tiers_usd"]
    pay_types = pay_types if pay_types is not None else cfg["pay_types"]
    pay_type_str = ",".join(pay_types)
    if IS_SERVERLESS:
        actualizar_archivos_git = False

    bcv, bcv_fuente = fetch_bcv_rate(db_path=db_path)
    if bcv is None:
        print("[!] Sin tasa BCV (ni live, ni dolarapi, ni caché); se omite ciclo.")
        return []

    now_u = datetime.datetime.now(UTC_TZ)
    now_v = now_u.astimezone(VET_TZ)
    ts_utc = now_u.strftime("%Y-%m-%dT%H:%M:%S+00:00")
    ts_vet = now_v.strftime("%Y-%m-%dT%H:%M:%S-04:00")

    resultados: list[dict[str, Any]] = []
    tuplas: list[tuple[Any, ...]] = []

    # Consultar en paralelo BUY/SELL para todos los tickets (baja latencia ~3.5s -> ~0.8s)
    obs: dict[tuple[int, str], dict[str, Any] | None] = {}
    with ThreadPoolExecutor(max_workers=max(2, min(4, len(tiers_usd) * 2))) as ex:
        futuros = {}
        for idx, tier in enumerate(tiers_usd):
            monto_ves = round(bcv * float(tier), 2)
            for tt in ("BUY", "SELL"):
                futuros[(idx, tt)] = ex.submit(fetch_binance_orderbook, tt, monto_ves, pay_types)
        for key, fut in futuros.items():
            try:
                obs[key] = fut.result()
            except Exception as e:
                print(f"[!] Error futuro Binance P2P {key}: {e}")
                obs[key] = None

    for idx, tier in enumerate(tiers_usd):
        tier_f = float(tier)
        monto_ves = round(bcv * tier_f, 2)
        buy_ob = obs.get((idx, "BUY"))
        sell_ob = obs.get((idx, "SELL"))

        if buy_ob is None and sell_ob is None:
            print(f"[!] Sin datos Binance P2P para tier {tier_f:.0f} USD ({monto_ves:.0f} VES).")
            continue

        buy_med = buy_ob["median"] if buy_ob else None
        sell_med = sell_ob["median"] if sell_ob else None
        deriv = _calc_derivados(bcv, buy_med, sell_med)

        rec: dict[str, Any] = {
            "ts_utc": ts_utc,
            "ts_vet": ts_vet,
            "tier_usd": tier_f,
            "pay_type": pay_type_str,
            "monto_ves_filtro": monto_ves,
            "bcv": float(bcv),
            "bcv_fuente": bcv_fuente,
            "p2p_buy_best": buy_ob["best"] if buy_ob else None,
            "p2p_buy_median": buy_med,
            "p2p_buy_vwap": buy_ob["vwap"] if buy_ob else None,
            "p2p_buy_min5": buy_ob["min5"] if buy_ob else None,
            "p2p_buy_max5": buy_ob["max5"] if buy_ob else None,
            "p2p_buy_std5": buy_ob["std5"] if buy_ob else None,
            "p2p_buy_liq10_usdt": buy_ob["liq10_usdt"] if buy_ob else None,
            "p2p_buy_ads_total": buy_ob["ads_total"] if buy_ob else None,
            "p2p_sell_best": sell_ob["best"] if sell_ob else None,
            "p2p_sell_median": sell_med,
            "p2p_sell_vwap": sell_ob["vwap"] if sell_ob else None,
            "p2p_sell_min5": sell_ob["min5"] if sell_ob else None,
            "p2p_sell_max5": sell_ob["max5"] if sell_ob else None,
            "p2p_sell_std5": sell_ob["std5"] if sell_ob else None,
            "p2p_sell_liq10_usdt": sell_ob["liq10_usdt"] if sell_ob else None,
            "p2p_sell_ads_total": sell_ob["ads_total"] if sell_ob else None,
            **deriv,
            "origen": "propio",
        }
        resultados.append(rec)
        tuplas.append(_row_tuple(rec))

    if tuplas:
        with get_conn(db_path) as conn:
            conn.executemany(INSERT_COT_SQL, tuplas)
            conn.commit()
        if actualizar_archivos_git:
            _append_propio_csv(resultados)
            prim_row = next(
                (r for r in resultados if abs(float(r["tier_usd"]) - cfg["primary_usd"]) < 1e-6),
                resultados[0],
            )
            _append_historial_csv(prim_row, now_v)

    return resultados


def _parse_float_opt(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _parse_int_opt(val: Any) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return None


def _importar_propio_csv_texto(text: str, db_path: str = DB_PATH) -> int:
    rows_to_insert: list[tuple[Any, ...]] = []
    reader = csv.DictReader(io.StringIO(text))
    for raw in reader:
        if not raw.get("ts_utc") or not raw.get("bcv"):
            continue
        rec = {
            "ts_utc": raw["ts_utc"],
            "ts_vet": raw["ts_vet"],
            "tier_usd": float(raw["tier_usd"]),
            "pay_type": raw.get("pay_type") or "BancoDeVenezuela",
            "monto_ves_filtro": _parse_float_opt(raw.get("monto_ves_filtro")),
            "bcv": float(raw["bcv"]),
            "bcv_fuente": raw.get("bcv_fuente") or "live",
            "p2p_buy_best": _parse_float_opt(raw.get("p2p_buy_best")),
            "p2p_buy_median": _parse_float_opt(raw.get("p2p_buy_median")),
            "p2p_buy_vwap": _parse_float_opt(raw.get("p2p_buy_vwap")),
            "p2p_buy_min5": _parse_float_opt(raw.get("p2p_buy_min5")),
            "p2p_buy_max5": _parse_float_opt(raw.get("p2p_buy_max5")),
            "p2p_buy_std5": _parse_float_opt(raw.get("p2p_buy_std5")),
            "p2p_buy_liq10_usdt": _parse_float_opt(raw.get("p2p_buy_liq10_usdt")),
            "p2p_buy_ads_total": _parse_int_opt(raw.get("p2p_buy_ads_total")),
            "p2p_sell_best": _parse_float_opt(raw.get("p2p_sell_best")),
            "p2p_sell_median": _parse_float_opt(raw.get("p2p_sell_median")),
            "p2p_sell_vwap": _parse_float_opt(raw.get("p2p_sell_vwap")),
            "p2p_sell_min5": _parse_float_opt(raw.get("p2p_sell_min5")),
            "p2p_sell_max5": _parse_float_opt(raw.get("p2p_sell_max5")),
            "p2p_sell_std5": _parse_float_opt(raw.get("p2p_sell_std5")),
            "p2p_sell_liq10_usdt": _parse_float_opt(raw.get("p2p_sell_liq10_usdt")),
            "p2p_sell_ads_total": _parse_int_opt(raw.get("p2p_sell_ads_total")),
            "spread_ves": _parse_float_opt(raw.get("spread_ves")),
            "spread_pct": _parse_float_opt(raw.get("spread_pct")),
            "brecha_buy_pct": _parse_float_opt(raw.get("brecha_buy_pct")),
            "brecha_sell_pct": _parse_float_opt(raw.get("brecha_sell_pct")),
            "factor_buy": _parse_float_opt(raw.get("factor_buy")),
            "factor_sell": _parse_float_opt(raw.get("factor_sell")),
            "origen": raw.get("origen") or "propio",
        }
        rows_to_insert.append(_row_tuple(rec))
    if not rows_to_insert:
        return 0
    with get_conn(db_path) as conn:
        before = conn.execute("SELECT COUNT(*) FROM cotizaciones WHERE origen = 'propio'").fetchone()[0]
        conn.executemany(INSERT_COT_SQL, rows_to_insert)
        conn.commit()
        after = conn.execute("SELECT COUNT(*) FROM cotizaciones WHERE origen = 'propio'").fetchone()[0]
    return int(after - before)


def sincronizar_archivos_y_db(db_path: str = DB_PATH) -> dict[str, int]:
    """Sincroniza bidireccionalmente historial.csv, datos/cotizaciones_bdv.csv y monitor.db."""
    init_db(db_path)
    legacy_new = migrar_csv_legacy(db_path=db_path)
    importados_bdv = 0

    if PROPIO_CSV_PATH.exists():
        importados_bdv = _importar_propio_csv_texto(
            PROPIO_CSV_PATH.read_text(encoding="utf-8-sig"),
            db_path=db_path,
        )

    if IS_SERVERLESS:
        return {
            "legacy_importados": legacy_new,
            "bdv_importados": importados_bdv,
            "bdv_exportados": 0,
        }

    # Exportar filas 'propio' de SQLite a datos/cotizaciones_bdv.csv si faltan
    existing_keys: set[tuple[str, float, str]] = set()
    if PROPIO_CSV_PATH.exists():
        with PROPIO_CSV_PATH.open("r", encoding="utf-8-sig", newline="") as f:
            for raw in csv.DictReader(f):
                try:
                    existing_keys.add((raw["ts_utc"], float(raw["tier_usd"]), raw.get("pay_type") or ""))
                except Exception:
                    continue

    with get_conn(db_path) as conn:
        db_rows = [
            dict(r)
            for r in conn.execute(
                f"SELECT {', '.join(COT_COLUMNS)} FROM cotizaciones WHERE origen = 'propio' ORDER BY ts_utc ASC, tier_usd DESC"
            ).fetchall()
        ]
    missing_rows = [
        r for r in db_rows if (r["ts_utc"], float(r["tier_usd"]), r["pay_type"]) not in existing_keys
    ]
    if missing_rows:
        DATOS_DIR.mkdir(parents=True, exist_ok=True)
        with PROPIO_CSV_PATH.open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=COT_COLUMNS, extrasaction="ignore")
            writer.writeheader()
            for r in db_rows:
                writer.writerow(r)

    return {
        "legacy_importados": legacy_new,
        "bdv_importados": importados_bdv,
        "bdv_exportados": len(missing_rows),
    }


def sincronizar_rapido_serverless(db_path: str = DB_PATH, ttl_sec: int = 600) -> None:
    """Sincroniza /tmp SQLite en modo serverless (empaquetados + último BDV CSV de GitHub, TTL 10 min)."""
    init_db(db_path)
    if SYNC_STAMP_PATH.exists():
        try:
            age = time.time() - float(SYNC_STAMP_PATH.read_text(encoding="utf-8").strip())
            if age < ttl_sec:
                with get_conn(db_path) as conn:
                    has_rows = conn.execute("SELECT 1 FROM cotizaciones LIMIT 1").fetchone()
                if has_rows:
                    return
        except Exception:
            pass

    sincronizar_archivos_y_db(db_path=db_path)
    try:
        res = requests.get(RAW_BDV_CSV_URL, headers=HTTP_HEADERS, timeout=2.5)
        if res.status_code == 200 and res.text.startswith("ts_utc,"):
            _importar_propio_csv_texto(res.text, db_path=db_path)
    except Exception as e:
        print(f"[!] Sync raw BDV CSV omitido: {e}")

    try:
        SYNC_STAMP_PATH.parent.mkdir(parents=True, exist_ok=True)
        SYNC_STAMP_PATH.write_text(str(time.time()), encoding="utf-8")
    except Exception:
        pass


def migrar_csv_legacy(csv_path: str = LEGACY_CSV_PATH, db_path: str = DB_PATH) -> int:
    """Importa historial.csv (4 o 5 columnas) con origen='csv_legacy' (idempotente)."""
    init_db(db_path)
    p = Path(csv_path)
    if not p.exists():
        return 0

    rows_to_insert: list[tuple[Any, ...]] = []
    with p.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for raw in reader:
            row = {k.strip(): (v.strip() if isinstance(v, str) else v) for k, v in raw.items() if k}
            fecha_str = row.get("Fecha")
            if not fecha_str:
                continue
            try:
                dt_naive = datetime.datetime.strptime(fecha_str, "%d/%m/%Y %I:%M %p")
                dt_vet = dt_naive.replace(tzinfo=VET_TZ)
                dt_utc = dt_vet.astimezone(UTC_TZ)
                bcv = float(row["BCV"])
                binance_sell = float(row["Binance"])
                brecha = float(row.get("Brecha_Porcentaje") or ((binance_sell - bcv) / bcv * 100.0))
                factor_raw = row.get("Factor")
                factor = float(factor_raw) if factor_raw else (bcv / binance_sell if binance_sell > 0 else None)
            except (KeyError, ValueError, ZeroDivisionError):
                continue

            rec = {
                "ts_utc": dt_utc.strftime("%Y-%m-%dT%H:%M:%S+00:00"),
                "ts_vet": dt_vet.strftime("%Y-%m-%dT%H:%M:%S-04:00"),
                "tier_usd": 10.0,
                "pay_type": "PagoMovil",
                "monto_ves_filtro": round(bcv * 10.0, 2),
                "bcv": bcv,
                "bcv_fuente": "legacy",
                "p2p_sell_best": binance_sell,
                "p2p_sell_median": binance_sell,
                "brecha_sell_pct": brecha,
                "factor_sell": factor,
                "origen": "csv_legacy",
            }
            rows_to_insert.append(_row_tuple(rec))

    if not rows_to_insert:
        return 0

    with get_conn(db_path) as conn:
        before = conn.execute("SELECT COUNT(*) FROM cotizaciones WHERE origen = 'csv_legacy'").fetchone()[0]
        conn.executemany(INSERT_COT_SQL, rows_to_insert)
        conn.commit()
        after = conn.execute("SELECT COUNT(*) FROM cotizaciones WHERE origen = 'csv_legacy'").fetchone()[0]
    return int(after - before)


def _seed_usdt_com_ve(db_path: str = DB_PATH) -> int:
    """Descarga dataset intradía de 5 min (CC-BY-4.0) de usdt.com.ve y lo inserta como seed_intradia."""
    print("[*] Descargando histórico intradía de usdt.com.ve...")
    res = requests.get(USDT_VE_CSV_URL, headers=HTTP_HEADERS, timeout=35)
    res.raise_for_status()

    df = pd.read_csv(io.StringIO(res.text), comment="#")
    if df.empty or "source" not in df.columns:
        return 0

    df["ts_utc_dt"] = pd.to_datetime(df["captured_at"], utc=True, format="ISO8601")
    b = df[df["source"] == "binance"][["ts_utc_dt", "buy_rate", "sell_rate"]].copy()
    bcv = df[df["source"] == "bcv"][["ts_utc_dt", "buy_rate"]].rename(columns={"buy_rate": "bcv_rate"}).copy()

    b = b.dropna(subset=["buy_rate", "sell_rate"]).sort_values("ts_utc_dt")
    bcv = bcv.dropna(subset=["bcv_rate"]).sort_values("ts_utc_dt")
    if b.empty or bcv.empty:
        return 0

    m = pd.merge_asof(b, bcv, on="ts_utc_dt", direction="backward")
    m["bcv_rate"] = m["bcv_rate"].bfill()
    m = m.dropna(subset=["bcv_rate"])

    m["ts_vet_dt"] = m["ts_utc_dt"].dt.tz_convert(VET_TZ)
    m["ts_utc"] = m["ts_utc_dt"].dt.strftime("%Y-%m-%dT%H:%M:%S+00:00")
    m["ts_vet"] = m["ts_vet_dt"].dt.strftime("%Y-%m-%dT%H:%M:%S-04:00")
    m["spread_ves"] = m["buy_rate"] - m["sell_rate"]
    m["spread_pct"] = (m["buy_rate"] - m["sell_rate"]) / m["sell_rate"] * 100.0
    m["brecha_buy_pct"] = (m["buy_rate"] - m["bcv_rate"]) / m["bcv_rate"] * 100.0
    m["brecha_sell_pct"] = (m["sell_rate"] - m["bcv_rate"]) / m["bcv_rate"] * 100.0
    m["factor_buy"] = m["bcv_rate"] / m["buy_rate"]
    m["factor_sell"] = m["bcv_rate"] / m["sell_rate"]

    rows = [
        (
            r.ts_utc, r.ts_vet, 0.0, "general", None,
            float(r.bcv_rate), "seed",
            float(r.buy_rate), float(r.buy_rate), None, None, None, None, None, None,
            float(r.sell_rate), float(r.sell_rate), None, None, None, None, None, None,
            float(r.spread_ves), float(r.spread_pct),
            float(r.brecha_buy_pct), float(r.brecha_sell_pct),
            float(r.factor_buy), float(r.factor_sell),
            "seed_intradia",
        )
        for r in m.itertuples(index=False)
    ]

    with get_conn(db_path) as conn:
        before = conn.execute("SELECT COUNT(*) FROM cotizaciones WHERE origen = 'seed_intradia'").fetchone()[0]
        conn.executemany(INSERT_COT_SQL, rows)
        conn.commit()
        after = conn.execute("SELECT COUNT(*) FROM cotizaciones WHERE origen = 'seed_intradia'").fetchone()[0]
    return int(after - before)


def _seed_dolarapi(db_path: str = DB_PATH) -> int:
    """Descarga serie diaria 2024+ de ve.dolarapi.com (oficial + paralelo) como seed_diario."""
    print("[*] Descargando histórico diario de ve.dolarapi.com...")
    res = requests.get(DOLARAPI_HIST_URL, headers=HTTP_HEADERS, timeout=20)
    res.raise_for_status()
    data = res.json()
    if not data:
        return 0

    df = pd.DataFrame(data)
    p = df.pivot_table(index="fecha", columns="fuente", values="promedio", aggfunc="last").sort_index()
    p.index = pd.to_datetime(p.index)
    full_idx = pd.date_range(p.index.min(), p.index.max(), freq="D")
    p = p.reindex(full_idx)
    if "oficial" in p.columns:
        p["oficial"] = p["oficial"].ffill()  # Tasa BCV del viernes rige sábado y domingo
    p = p.dropna(subset=[c for c in ("oficial", "paralelo") if c in p.columns])
    p = p[p.index >= "2024-01-01"].copy()
    if p.empty or "oficial" not in p.columns or "paralelo" not in p.columns:
        return 0

    rows = []
    for dt_idx, r in p.iterrows():
        fecha = dt_idx.strftime("%Y-%m-%d")
        ts_vet = f"{fecha}T12:00:00-04:00"
        ts_utc = f"{fecha}T16:00:00+00:00"
        bcv = float(r["oficial"])
        par = float(r["paralelo"])
        if bcv <= 0 or par <= 0:
            continue
        brecha = (par - bcv) / bcv * 100.0
        factor = bcv / par
        rows.append(
            (
                ts_utc, ts_vet, 0.0, "general", None,
                bcv, "seed",
                par, par, None, None, None, None, None, None,
                par, par, None, None, None, None, None, None,
                0.0, 0.0, brecha, brecha, factor, factor,
                "seed_diario",
            )
        )

    with get_conn(db_path) as conn:
        before = conn.execute("SELECT COUNT(*) FROM cotizaciones WHERE origen = 'seed_diario'").fetchone()[0]
        conn.executemany(INSERT_COT_SQL, rows)
        conn.commit()
        after = conn.execute("SELECT COUNT(*) FROM cotizaciones WHERE origen = 'seed_diario'").fetchone()[0]
    return int(after - before)


def seed_historico(db_path: str = DB_PATH) -> dict[str, Any]:
    """Ejecuta migración legacy + backfill histórico abierto de forma idempotente."""
    init_db(db_path)
    legacy_new = migrar_csv_legacy(db_path=db_path)
    intradia_new = 0
    diario_new = 0
    errores: list[str] = []

    try:
        intradia_new = _seed_usdt_com_ve(db_path=db_path)
    except Exception as e:
        errores.append(f"usdt.com.ve: {e}")
        print(f"[!] Error seed usdt.com.ve: {e}")

    try:
        diario_new = _seed_dolarapi(db_path=db_path)
    except Exception as e:
        errores.append(f"ve.dolarapi.com: {e}")
        print(f"[!] Error seed ve.dolarapi.com: {e}")

    resumen = get_resumen_db(db_path=db_path)
    return {
        "insertados": {
            "csv_legacy": legacy_new,
            "seed_intradia": intradia_new,
            "seed_diario": diario_new,
        },
        "errores": errores,
        "resumen": resumen,
    }


def get_resumen_db(db_path: str = DB_PATH) -> dict[str, Any]:
    """Devuelve conteos por origen, rango de fechas y última alerta enviada."""
    init_db(db_path)
    with get_conn(db_path) as conn:
        rows = conn.execute(
            """
            SELECT origen, COUNT(*) AS n, MIN(ts_vet) AS min_ts, MAX(ts_vet) AS max_ts
            FROM cotizaciones
            GROUP BY origen
            ORDER BY origen
            """
        ).fetchall()
        por_origen = {
            r["origen"]: {"n": int(r["n"]), "min_ts": r["min_ts"], "max_ts": r["max_ts"]}
            for r in rows
        }
        tiers_propio = conn.execute(
            """
            SELECT tier_usd, COUNT(*) AS n, MAX(ts_vet) AS max_ts
            FROM cotizaciones
            WHERE origen = 'propio'
            GROUP BY tier_usd
            ORDER BY tier_usd DESC
            """
        ).fetchall()
        ultima_alerta = conn.execute(
            "SELECT * FROM alertas_log ORDER BY id DESC LIMIT 1"
        ).fetchone()

    return {
        "total": sum(v["n"] for v in por_origen.values()),
        "por_origen": por_origen,
        "tiers_propio": [dict(r) for r in tiers_propio],
        "ultima_alerta": dict(ultima_alerta) if ultima_alerta else None,
        "alertas_activas": get_alertas_activas(db_path=db_path),
    }


def get_ultimas_muestras_propias(db_path: str = DB_PATH) -> dict[float, dict[str, Any]]:
    """Devuelve la última muestra 'propio' disponible para cada tier_usd."""
    init_db(db_path)
    out: dict[float, dict[str, Any]] = {}
    with get_conn(db_path) as conn:
        rows = conn.execute(
            """
            SELECT c.*
            FROM cotizaciones c
            INNER JOIN (
                SELECT tier_usd, MAX(ts_utc) AS max_ts
                FROM cotizaciones
                WHERE origen = 'propio'
                GROUP BY tier_usd
            ) m ON c.tier_usd = m.tier_usd AND c.ts_utc = m.max_ts
            WHERE c.origen = 'propio'
            """
        ).fetchall()
        for r in rows:
            out[float(r["tier_usd"])] = dict(r)
    return out
