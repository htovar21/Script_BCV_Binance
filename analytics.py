"""Motor estadístico desestacionalizado, semáforo de decisión, gráficas en RAM y exportación ZIP."""

from __future__ import annotations

import datetime
import io
import json
import math
import os
import tempfile
import zipfile
from pathlib import Path
from typing import Any

if os.getenv("VERCEL") or os.getenv("AWS_LAMBDA_FUNCTION_NAME"):
    os.environ.setdefault("MPLCONFIGDIR", os.path.join(tempfile.gettempdir(), "matplotlib"))

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from collector import (
    BASE_DIR,
    DB_PATH,
    UTC_TZ,
    VET_TZ,
    db_execute,
    db_fetchall,
    db_fetchone,
    db_read_df,
    get_alertas_activas,
    get_env_config,
    get_ultimas_muestras_propias,
    guardar_estado_bot,
    init_db,
    leer_estado_bot,
    listar_metas_activas,
    marcar_meta_cumplida,
    now_vet,
    obtener_ultima_compra_activa,
    recolectar_muestra,
)

PERFILES_CACHE_PATH = BASE_DIR / "datos" / "perfiles_precalculados.json"

DIAS_SEMANA = ["Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo"]
DIAS_CORTO = ["Lun", "Mar", "Mié", "Jue", "Vie", "Sáb", "Dom"]
CICLO_BINS = [0, 5, 13, 17, 26, 31]
CICLO_LABELS = [
    "01-05 Inicio Mes",
    "06-13 Pre-Quincena 1",
    "14-17 Quincena 1",
    "18-26 Post-Quincena 1",
    "27-31 Fin de Mes / Q2",
]


def _cargar_serie_intradia(tier_usd: float = 500.0, db_path: str = DB_PATH) -> pd.DataFrame:
    """Carga SOLO muestras de resolución intradía ('propio' tier primario + 'seed_intradia')."""
    init_db(db_path)
    df = db_read_df(
        """
        SELECT ts_utc, ts_vet, tier_usd, bcv, p2p_buy_median, p2p_sell_median,
               spread_pct, brecha_buy_pct, brecha_sell_pct, origen
        FROM cotizaciones
        WHERE (
            (origen = 'propio' AND ABS(tier_usd - ?) < 1e-6)
            OR origen = 'seed_intradia'
        )
        AND p2p_buy_median IS NOT NULL
        AND p2p_sell_median IS NOT NULL
        ORDER BY ts_utc ASC
        """,
        params=(float(tier_usd),),
        db_path=db_path,
    )
    if df.empty:
        return df

    df["ts_vet_dt"] = pd.to_datetime(df["ts_vet"], utc=False, format="ISO8601")
    # Normalizar a tz-aware America/Caracas por seguridad
    if df["ts_vet_dt"].dt.tz is None:
        df["ts_vet_dt"] = df["ts_vet_dt"].dt.tz_localize(VET_TZ)
    else:
        df["ts_vet_dt"] = df["ts_vet_dt"].dt.tz_convert(VET_TZ)

    df["fecha_vet"] = df["ts_vet_dt"].dt.date
    df["hora"] = df["ts_vet_dt"].dt.hour
    df["dow"] = df["ts_vet_dt"].dt.dayofweek

    # Desestacionalización intradía: desviación % respecto a la media del mismo (origen, fecha_vet)
    grp = df.groupby(["origen", "fecha_vet"])
    counts = grp["p2p_buy_median"].transform("count")
    df = df[counts >= 12].copy()
    if df.empty:
        return df

    grp = df.groupby(["origen", "fecha_vet"])
    buy_mean = grp["p2p_buy_median"].transform("mean")
    sell_mean = grp["p2p_sell_median"].transform("mean")
    df["buy_delta_pct"] = (df["p2p_buy_median"] - buy_mean) / buy_mean * 100.0
    df["sell_delta_pct"] = (df["p2p_sell_median"] - sell_mean) / sell_mean * 100.0
    return df


def _cargar_serie_diaria_dedup(tier_usd: float = 500.0, db_path: str = DB_PATH) -> pd.DataFrame:
    """Colapsa cada fecha calendario a 1 único registro priorizando: propio > seed_intradia > csv_legacy > seed_diario."""
    init_db(db_path)
    df = db_read_df(
        """
        SELECT ts_vet, bcv,
               COALESCE(p2p_buy_median, p2p_sell_median) AS p2p_buy_median,
               p2p_sell_median,
               COALESCE(brecha_buy_pct, brecha_sell_pct) AS brecha_buy_pct,
               brecha_sell_pct,
               spread_pct, origen
        FROM cotizaciones
        WHERE (
            (origen = 'propio' AND ABS(tier_usd - ?) < 1e-6)
            OR origen = 'seed_intradia'
            OR origen = 'csv_legacy'
            OR origen = 'seed_diario'
        )
        AND bcv > 0
        ORDER BY ts_utc ASC
        """,
        params=(float(tier_usd),),
        db_path=db_path,
    )
    if df.empty:
        return df

    df["fecha_str"] = df["ts_vet"].str.slice(0, 10)
    df["brecha_buy_pct"] = df["brecha_buy_pct"].fillna(
        (df["p2p_buy_median"] - df["bcv"]) / df["bcv"] * 100.0
    )
    df["brecha_sell_pct"] = df["brecha_sell_pct"].fillna(
        (df["p2p_sell_median"] - df["bcv"]) / df["bcv"] * 100.0
    )

    daily = (
        df.groupby(["fecha_str", "origen"], as_index=False)
        .agg(
            bcv=("bcv", "mean"),
            p2p_buy=("p2p_buy_median", "mean"),
            p2p_sell=("p2p_sell_median", "mean"),
            brecha_buy=("brecha_buy_pct", "mean"),
            brecha_sell=("brecha_sell_pct", "mean"),
            spread_pct=("spread_pct", "mean"),
            n_muestras=("bcv", "count"),
        )
    )
    prioridad = {"propio": 0, "seed_intradia": 1, "csv_legacy": 2, "seed_diario": 3}
    daily["prio"] = daily["origen"].map(prioridad).fillna(9)
    daily = daily.sort_values(["fecha_str", "prio"]).drop_duplicates(subset=["fecha_str"], keep="first")
    daily = daily.drop(columns=["prio"]).copy()

    daily["fecha"] = pd.to_datetime(daily["fecha_str"])
    daily = daily.sort_values("fecha").reset_index(drop=True)
    daily["dow"] = daily["fecha"].dt.dayofweek
    daily["dom"] = daily["fecha"].dt.day

    # Tendencia centrada de 15 días (borde derecho rellenado con media móvil trailing 15d)
    ma15_c = daily["brecha_buy"].rolling(15, center=True, min_periods=7).mean()
    ma15_t = daily["brecha_buy"].rolling(15, min_periods=5).mean()
    daily["ma15_brecha"] = ma15_c.fillna(ma15_t)
    daily["brecha_rel_15d"] = daily["brecha_buy"] - daily["ma15_brecha"]
    daily["cambio_diario_pct"] = daily["p2p_buy"].pct_change() * 100.0

    # Ventanas móviles sin look-ahead (para semáforo en vivo)
    daily["ma15_trailing"] = daily["brecha_buy"].rolling(15, min_periods=5).mean()
    daily["std15_trailing"] = daily["brecha_buy"].rolling(15, min_periods=5).std(ddof=0)
    daily["ma30_trailing"] = daily["brecha_buy"].rolling(30, min_periods=10).mean()
    daily["std30_trailing"] = daily["brecha_buy"].rolling(30, min_periods=10).std(ddof=0)
    return daily


def _stats_grupo(df: pd.DataFrame, col_val: str, group_col: str, buy_sign_neg: bool = True) -> pd.DataFrame:
    def _agg(g: pd.Series) -> pd.Series:
        g = g.dropna()
        n = len(g)
        if n == 0:
            return pd.Series(
                {
                    "n_dias": 0, "media": np.nan, "mediana": np.nan, "std": np.nan,
                    "p10": np.nan, "p25": np.nan, "p75": np.nan, "p90": np.nan,
                    "se": np.nan, "win_rate_compra_pct": np.nan, "win_rate_venta_pct": np.nan,
                }
            )
        std = float(g.std(ddof=1)) if n > 1 else 0.0
        se = std / math.sqrt(n) if n > 0 else 0.0
        win_c = float((g < 0).mean() * 100.0) if buy_sign_neg else float((g > 0).mean() * 100.0)
        win_v = float((g > 0).mean() * 100.0) if buy_sign_neg else float((g < 0).mean() * 100.0)
        return pd.Series(
            {
                "n_dias": int(n),
                "media": float(g.mean()),
                "mediana": float(g.median()),
                "std": std,
                "p10": float(g.quantile(0.10)),
                "p25": float(g.quantile(0.25)),
                "p75": float(g.quantile(0.75)),
                "p90": float(g.quantile(0.90)),
                "se": se,
                "win_rate_compra_pct": win_c,
                "win_rate_venta_pct": win_v,
            }
        )

    out = df.groupby(group_col, observed=False)[col_val].apply(_agg).unstack()
    return out


def _round_records(df: pd.DataFrame, decimals: int = 4) -> list[dict[str, Any]]:
    records = df.to_dict(orient="records")
    clean: list[dict[str, Any]] = []
    for row in records:
        out: dict[str, Any] = {}
        for k, v in row.items():
            if isinstance(v, (float, np.floating)):
                out[str(k)] = None if (math.isnan(float(v)) or math.isinf(float(v))) else round(float(v), decimals)
            elif isinstance(v, (int, np.integer)):
                out[str(k)] = int(v)
            elif pd.isna(v):
                out[str(k)] = None
            else:
                out[str(k)] = str(v) if not isinstance(v, str) else v
        clean.append(out)
    return clean


def _db_tiene_seed_intradia(db_path: str = DB_PATH) -> bool:
    init_db(db_path)
    row = db_fetchone(
        "SELECT 1 AS ok FROM cotizaciones WHERE origen = 'seed_intradia' LIMIT 1",
        db_path=db_path,
    )
    return row is not None


def _leer_perfiles_cache() -> dict[str, Any] | None:
    if not PERFILES_CACHE_PATH.exists():
        return None
    try:
        data = json.loads(PERFILES_CACHE_PATH.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except Exception as e:
        print(f"[!] Error leyendo perfiles_precalculados.json: {e}")
        return None


def _reconstruir_matriz(records: list[dict[str, Any]]) -> pd.DataFrame:
    if not records:
        return pd.DataFrame()
    df = pd.DataFrame(records)
    idx_col = "dow" if "dow" in df.columns else ("index" if "index" in df.columns else df.columns[0])
    df = df.set_index(idx_col)
    df.columns = [int(c) if str(c).isdigit() else c for c in df.columns]
    return df.reindex(index=DIAS_CORTO, columns=list(range(24)))


def guardar_perfiles_precalculados(tier_usd: float = 500.0, db_path: str = DB_PATH) -> Path:
    """Guarda perfiles estadísticos compactos en datos/perfiles_precalculados.json (~15 KB) para Vercel."""
    ph = calcular_perfil_horario(tier_usd=tier_usd, db_path=db_path, usar_cache=False)
    pdow = calcular_perfil_dia_semana(tier_usd=tier_usd, db_path=db_path, usar_cache=False)
    ciclos, pdom = calcular_perfil_mensual(tier_usd=tier_usd, db_path=db_path, usar_cache=False)
    mat = calcular_matriz_dia_hora(tier_usd=tier_usd, db_path=db_path, usar_cache=False)

    bm = mat.get("buy_matrix", pd.DataFrame())
    sm = mat.get("sell_matrix", pd.DataFrame())
    payload = {
        "generado_vet": now_vet().strftime("%Y-%m-%d %H:%M:%S"),
        "tier_usd": float(tier_usd),
        "horario": _round_records(ph),
        "dia_semana": _round_records(pdow),
        "ciclos": _round_records(ciclos),
        "dias_mes": _round_records(pdom),
        "buy_matrix": _round_records(bm.reset_index().rename(columns={"index": "dow"})) if not bm.empty else [],
        "sell_matrix": _round_records(sm.reset_index().rename(columns={"index": "dow"})) if not sm.empty else [],
        "top_compra": _round_records(mat.get("top_compra", pd.DataFrame())),
        "top_venta": _round_records(mat.get("top_venta", pd.DataFrame())),
    }
    PERFILES_CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
    PERFILES_CACHE_PATH.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    return PERFILES_CACHE_PATH


def calcular_perfil_horario(
    tier_usd: float = 500.0,
    db_path: str = DB_PATH,
    usar_cache: bool = True,
) -> pd.DataFrame:
    """Calcula perfil estadístico completo para las 24 horas (00–23 VET) sin sesgo inflacionario."""
    if usar_cache and PERFILES_CACHE_PATH.exists() and not _db_tiene_seed_intradia(db_path):
        cache = _leer_perfiles_cache()
        if cache and cache.get("horario"):
            return pd.DataFrame(cache["horario"])

    df = _cargar_serie_intradia(tier_usd=tier_usd, db_path=db_path)
    cols = [
        "hora", "n_muestras", "n_dias",
        "buy_delta_media", "buy_delta_mediana", "buy_delta_std",
        "buy_p10", "buy_p25", "buy_p75", "buy_p90", "buy_se", "win_rate_compra_pct",
        "sell_delta_media", "sell_delta_mediana", "sell_delta_std",
        "sell_p25", "sell_p75", "win_rate_venta_pct", "spread_medio_pct",
    ]
    if df.empty:
        return pd.DataFrame(columns=cols)

    # Primero promediar por (origen, fecha_vet, hora) para que win-rate y SE pesen 1 por día
    dh = (
        df.groupby(["origen", "fecha_vet", "hora"], as_index=False)
        .agg(
            buy_delta_pct=("buy_delta_pct", "mean"),
            sell_delta_pct=("sell_delta_pct", "mean"),
            spread_pct=("spread_pct", "mean"),
            n_m=("buy_delta_pct", "count"),
        )
    )

    rows = []
    for h in range(24):
        sub_m = df[df["hora"] == h]
        sub_d = dh[dh["hora"] == h]
        n_m = int(len(sub_m))
        n_d = int(len(sub_d))
        if n_d == 0:
            rows.append({"hora": h, "n_muestras": 0, "n_dias": 0})
            continue
        bd = sub_d["buy_delta_pct"].dropna()
        sd = sub_d["sell_delta_pct"].dropna()
        b_std = float(bd.std(ddof=1)) if len(bd) > 1 else 0.0
        s_std = float(sd.std(ddof=1)) if len(sd) > 1 else 0.0
        rows.append(
            {
                "hora": h,
                "n_muestras": n_m,
                "n_dias": n_d,
                "buy_delta_media": float(bd.mean()),
                "buy_delta_mediana": float(bd.median()),
                "buy_delta_std": b_std,
                "buy_p10": float(bd.quantile(0.10)),
                "buy_p25": float(bd.quantile(0.25)),
                "buy_p75": float(bd.quantile(0.75)),
                "buy_p90": float(bd.quantile(0.90)),
                "buy_se": b_std / math.sqrt(len(bd)),
                "win_rate_compra_pct": float((bd < 0).mean() * 100.0),
                "sell_delta_media": float(sd.mean()),
                "sell_delta_mediana": float(sd.median()),
                "sell_delta_std": s_std,
                "sell_p25": float(sd.quantile(0.25)),
                "sell_p75": float(sd.quantile(0.75)),
                "win_rate_venta_pct": float((sd > 0).mean() * 100.0),
                "spread_medio_pct": float(sub_d["spread_pct"].mean()),
            }
        )
    return pd.DataFrame(rows, columns=cols)


def calcular_perfil_dia_semana(
    tier_usd: float = 500.0,
    db_path: str = DB_PATH,
    usar_cache: bool = True,
) -> pd.DataFrame:
    """Calcula perfil estadístico desestacionalizado por día de la semana (0=Lunes..6=Domingo)."""
    if usar_cache and PERFILES_CACHE_PATH.exists() and not _db_tiene_seed_intradia(db_path):
        cache = _leer_perfiles_cache()
        if cache and cache.get("dia_semana"):
            return pd.DataFrame(cache["dia_semana"])

    daily = _cargar_serie_diaria_dedup(tier_usd=tier_usd, db_path=db_path)
    cols = [
        "dow", "dia_nombre", "n_dias", "brecha_buy_media",
        "brecha_rel_media", "brecha_rel_mediana", "brecha_rel_std",
        "p25", "p75", "win_rate_compra_pct", "win_rate_venta_pct", "cambio_diario_pct",
    ]
    if daily.empty:
        return pd.DataFrame(columns=cols)

    stats = _stats_grupo(daily.dropna(subset=["brecha_rel_15d"]), "brecha_rel_15d", "dow")
    extra = daily.groupby("dow").agg(
        brecha_buy_media=("brecha_buy", "mean"),
        cambio_diario_pct=("cambio_diario_pct", "mean"),
    )
    rows = []
    for dow in range(7):
        s = stats.loc[dow] if dow in stats.index else None
        e = extra.loc[dow] if dow in extra.index else None
        rows.append(
            {
                "dow": dow,
                "dia_nombre": DIAS_SEMANA[dow],
                "n_dias": int(s["n_dias"]) if s is not None else 0,
                "brecha_buy_media": float(e["brecha_buy_media"]) if e is not None else np.nan,
                "brecha_rel_media": float(s["media"]) if s is not None else np.nan,
                "brecha_rel_mediana": float(s["mediana"]) if s is not None else np.nan,
                "brecha_rel_std": float(s["std"]) if s is not None else np.nan,
                "p25": float(s["p25"]) if s is not None else np.nan,
                "p75": float(s["p75"]) if s is not None else np.nan,
                "win_rate_compra_pct": float(s["win_rate_compra_pct"]) if s is not None else np.nan,
                "win_rate_venta_pct": float(s["win_rate_venta_pct"]) if s is not None else np.nan,
                "cambio_diario_pct": float(e["cambio_diario_pct"]) if e is not None else np.nan,
            }
        )
    return pd.DataFrame(rows, columns=cols)


def calcular_perfil_mensual(
    tier_usd: float = 500.0,
    db_path: str = DB_PATH,
    usar_cache: bool = True,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Devuelve (df_ciclos_quincenales, df_dias_mes_1_31) desestacionalizados."""
    if usar_cache and PERFILES_CACHE_PATH.exists() and not _db_tiene_seed_intradia(db_path):
        cache = _leer_perfiles_cache()
        if cache and cache.get("ciclos") is not None and cache.get("dias_mes") is not None:
            return pd.DataFrame(cache["ciclos"]), pd.DataFrame(cache["dias_mes"])

    daily = _cargar_serie_diaria_dedup(tier_usd=tier_usd, db_path=db_path).dropna(subset=["brecha_rel_15d"]).copy()
    if daily.empty:
        return pd.DataFrame(), pd.DataFrame()

    daily["ciclo"] = pd.cut(daily["dom"], bins=CICLO_BINS, labels=CICLO_LABELS)
    c_stats = _stats_grupo(daily, "brecha_rel_15d", "ciclo").reset_index().rename(
        columns={
            "ciclo": "tramo",
            "media": "brecha_rel_media",
            "mediana": "brecha_rel_mediana",
        }
    )

    d_stats = _stats_grupo(daily, "brecha_rel_15d", "dom").reset_index().rename(
        columns={
            "dom": "dia_mes",
            "media": "brecha_rel_media",
            "mediana": "brecha_rel_mediana",
        }
    )
    return c_stats, d_stats


def calcular_matriz_dia_hora(
    tier_usd: float = 500.0,
    db_path: str = DB_PATH,
    usar_cache: bool = True,
) -> dict[str, Any]:
    """Combina efecto día de semana + desviación intradía (dow, hora) en matrices 7x24 y rankings Top 5."""
    if usar_cache and PERFILES_CACHE_PATH.exists() and not _db_tiene_seed_intradia(db_path):
        cache = _leer_perfiles_cache()
        if cache and cache.get("buy_matrix"):
            return {
                "buy_matrix": _reconstruir_matriz(cache["buy_matrix"]),
                "sell_matrix": _reconstruir_matriz(cache.get("sell_matrix", [])),
                "top_compra": pd.DataFrame(cache.get("top_compra", [])),
                "top_venta": pd.DataFrame(cache.get("top_venta", [])),
            }

    df_intra = _cargar_serie_intradia(tier_usd=tier_usd, db_path=db_path)
    df_dow = calcular_perfil_dia_semana(tier_usd=tier_usd, db_path=db_path)
    if df_intra.empty or df_dow.empty:
        return {
            "buy_matrix": pd.DataFrame(),
            "sell_matrix": pd.DataFrame(),
            "top_compra": pd.DataFrame(),
            "top_venta": pd.DataFrame(),
        }

    # Normalizar efecto del día de semana a % del precio P2P
    brecha_global = float(df_dow["brecha_buy_media"].mean())
    denom = 100.0 + (brecha_global if not math.isnan(brecha_global) else 0.0)
    dow_pct_map = {
        int(r.dow): (float(r.brecha_rel_media) / denom * 100.0 if not math.isnan(r.brecha_rel_media) else 0.0)
        for r in df_dow.itertuples(index=False)
    }

    dh = (
        df_intra.groupby(["dow", "hora"])
        .agg(
            buy_delta=("buy_delta_pct", "mean"),
            sell_delta=("sell_delta_pct", "mean"),
            n_muestras=("buy_delta_pct", "count"),
        )
        .reset_index()
    )
    dh["dia_efecto_pct"] = dh["dow"].map(dow_pct_map).fillna(0.0)
    dh["score_buy_pct"] = dh["dia_efecto_pct"] + dh["buy_delta"]   # más negativo = mejor compra
    dh["score_sell_pct"] = dh["dia_efecto_pct"] + dh["sell_delta"] # más positivo = mejor venta
    dh["dia_nombre"] = dh["dow"].map(lambda d: DIAS_SEMANA[int(d)])

    buy_matrix = dh.pivot(index="dow", columns="hora", values="score_buy_pct").reindex(index=range(7), columns=range(24))
    buy_matrix.index = DIAS_CORTO
    sell_matrix = dh.pivot(index="dow", columns="hora", values="score_sell_pct").reindex(index=range(7), columns=range(24))
    sell_matrix.index = DIAS_CORTO

    top_compra = (
        dh.sort_values("score_buy_pct", ascending=True)
        .head(5)[["dia_nombre", "hora", "score_buy_pct", "dia_efecto_pct", "buy_delta", "n_muestras"]]
        .reset_index(drop=True)
    )
    top_venta = (
        dh.sort_values("score_sell_pct", ascending=False)
        .head(5)[["dia_nombre", "hora", "score_sell_pct", "dia_efecto_pct", "sell_delta", "n_muestras"]]
        .reset_index(drop=True)
    )
    return {
        "buy_matrix": buy_matrix,
        "sell_matrix": sell_matrix,
        "top_compra": top_compra,
        "top_venta": top_venta,
        "tabla_larga": dh,
    }


def calcular_rangos_horarios_bs(
    tier_usd: float = 500.0,
    muestra_actual: dict[str, Any] | None = None,
    db_path: str = DB_PATH,
) -> dict[str, Any]:
    """Calcula mínima, adecuada (compra/venta) y máxima en Bs para cada hora de hoy y las 168h semanales."""
    if muestra_actual is None:
        mapa = get_ultimas_muestras_propias(db_path=db_path)
        muestra_actual = mapa.get(float(tier_usd)) or (next(iter(mapa.values()), None))

    if not muestra_actual:
        return {"ok": False, "error": "Sin muestras propias aún."}

    buy_now = float(
        muestra_actual.get("p2p_buy_exec")
        or muestra_actual.get("p2p_buy_median")
        or muestra_actual.get("p2p_sell_median")
        or muestra_actual["bcv"]
    )
    sell_now = float(
        muestra_actual.get("p2p_sell_exec")
        or muestra_actual.get("p2p_sell_median")
        or buy_now
    )
    spread_bs = max(2.0, buy_now - sell_now)
    ahora = now_vet()
    hora_act = ahora.hour
    dow_act = ahora.weekday()
    hoy_str = ahora.strftime("%Y-%m-%d")

    ph = calcular_perfil_horario(tier_usd=tier_usd, db_path=db_path)
    pdow = calcular_perfil_dia_semana(tier_usd=tier_usd, db_path=db_path)
    brecha_ref = float(muestra_actual.get("brecha_buy_pct") or 16.0)
    denom = 100.0 + brecha_ref

    def _fval(v: Any, default: float = 0.0) -> float:
        try:
            fv = float(v)
            return default if (math.isnan(fv) or math.isinf(fv)) else fv
        except (TypeError, ValueError):
            return default

    ph_map: dict[int, dict[str, float]] = {}
    if not ph.empty:
        for r in ph.itertuples(index=False):
            h = int(r.hora)
            ph_map[h] = {
                "buy_m": _fval(getattr(r, "buy_delta_media", 0.0)),
                "buy_p10": _fval(getattr(r, "buy_p10", -0.6), -0.6),
                "buy_p90": _fval(getattr(r, "buy_p90", 0.6), 0.6),
                "sell_m": _fval(getattr(r, "sell_delta_media", 0.0)),
            }

    dow_map: dict[int, float] = {}
    if not pdow.empty:
        for r in pdow.itertuples(index=False):
            dow_map[int(r.dow)] = _fval(getattr(r, "brecha_rel_media", 0.0)) / denom * 100.0

    base_buy_h = ph_map.get(hora_act, {}).get("buy_m", 0.0)
    base_dow = dow_map.get(dow_act, 0.0)
    nivel_hoy_bs = buy_now / (1.0 + (base_buy_h / 100.0))

    df_hoy_real = db_read_df(
        """
        SELECT ts_vet, p2p_buy_median, p2p_buy_exec, p2p_sell_median, p2p_sell_exec,
               p2p_buy_best, p2p_sell_best
        FROM cotizaciones
        WHERE origen = 'propio' AND ABS(tier_usd - ?) < 1e-6 AND ts_vet LIKE ?
        ORDER BY ts_utc ASC
        """,
        params=(float(tier_usd), f"{hoy_str}%"),
        db_path=db_path,
    )

    real_por_hora: dict[int, tuple[float, float, int]] = {}
    real_min_hoy = min(buy_now, sell_now)
    real_max_hoy = max(buy_now, sell_now)
    n_muestras_hoy = 0
    if not df_hoy_real.empty:
        b_col = df_hoy_real["p2p_buy_exec"].fillna(df_hoy_real["p2p_buy_median"]).dropna()
        s_col = df_hoy_real["p2p_sell_exec"].fillna(df_hoy_real["p2p_sell_median"]).dropna()
        vals = pd.concat([b_col, s_col], ignore_index=True)
        if not vals.empty:
            real_min_hoy = float(vals.min())
            real_max_hoy = float(vals.max())
            n_muestras_hoy = int(len(df_hoy_real))
        df_hoy_real["hora"] = df_hoy_real["ts_vet"].str.slice(11, 13).astype(int)
        for h, g in df_hoy_real.groupby("hora"):
            vb = g["p2p_buy_exec"].fillna(g["p2p_buy_median"]).dropna()
            vs = g["p2p_sell_exec"].fillna(g["p2p_sell_median"]).dropna()
            vg = pd.concat([vb, vs], ignore_index=True)
            if not vg.empty:
                real_por_hora[int(h)] = (float(vg.min()), float(vg.max()), int(len(g)))

    rows_24: list[dict[str, Any]] = []
    for h in range(24):
        info = ph_map.get(h, {"buy_m": 0.0, "buy_p10": -0.6, "buy_p90": 0.6, "sell_m": 0.0})
        ad_compra = nivel_hoy_bs * (1.0 + info["buy_m"] / 100.0)
        ad_venta = ad_compra - spread_bs * 0.90 + (info["sell_m"] - info["buy_m"]) / 100.0 * nivel_hoy_bs * 0.15
        min_est = nivel_hoy_bs * (1.0 + info["buy_p10"] / 100.0) - spread_bs * 0.5
        max_est = nivel_hoy_bs * (1.0 + info["buy_p90"] / 100.0)
        r_min, r_max, n_r = real_por_hora.get(h, (np.nan, np.nan, 0))
        rows_24.append(
            {
                "hora": h,
                "hora_txt": f"{h:02d}:00",
                "minima_bs": round(min(min_est, ad_venta - 1.0), 2),
                "adecuada_compra_bs": round(ad_compra, 2),
                "adecuada_venta_bs": round(min(ad_venta, ad_compra - 0.5), 2),
                "maxima_bs": round(max(max_est, ad_compra + 1.0), 2),
                "real_min_bs": round(r_min, 2) if n_r > 0 else None,
                "real_max_bs": round(r_max, 2) if n_r > 0 else None,
                "n_real": n_r,
            }
        )
    df_hoy_24h = pd.DataFrame(rows_24)

    rows_168: list[dict[str, Any]] = []
    for dow in range(7):
        d_diff = dow_map.get(dow, 0.0) - base_dow
        nivel_d = nivel_hoy_bs * (1.0 + d_diff / 100.0)
        for h in range(24):
            info = ph_map.get(h, {"buy_m": 0.0, "buy_p10": -0.6, "buy_p90": 0.6, "sell_m": 0.0})
            ad_c = nivel_d * (1.0 + info["buy_m"] / 100.0)
            ad_v = ad_c - spread_bs * 0.90 + (info["sell_m"] - info["buy_m"]) / 100.0 * nivel_d * 0.15
            min_e = nivel_d * (1.0 + info["buy_p10"] / 100.0) - spread_bs * 0.5
            max_e = nivel_d * (1.0 + info["buy_p90"] / 100.0)
            rows_168.append(
                {
                    "dia": DIAS_SEMANA[dow],
                    "hora": f"{h:02d}:00",
                    "minima_bs": round(min(min_e, ad_v - 1.0), 2),
                    "adecuada_compra_bs": round(ad_c, 2),
                    "adecuada_venta_bs": round(min(ad_v, ad_c - 0.5), 2),
                    "maxima_bs": round(max(max_e, ad_c + 1.0), 2),
                }
            )
    df_semana_168h = pd.DataFrame(rows_168)

    fila_h = df_hoy_24h[df_hoy_24h["hora"] == hora_act].iloc[0]
    hoy_resumen = {
        "real_min_bs": round(real_min_hoy, 2),
        "real_max_bs": round(real_max_hoy, 2),
        "n_muestras_hoy": n_muestras_hoy,
        "hora_actual": hora_act,
        "hora_min_bs": float(fila_h["minima_bs"]),
        "hora_max_bs": float(fila_h["maxima_bs"]),
        "adecuada_compra_min": round(buy_now * 0.997, 2),
        "adecuada_compra_max": round(buy_now * 1.0025, 2),
        "tope_compra_bs": round(buy_now * 1.003, 2),
        "adecuada_venta_min": round(sell_now * 0.9975, 2),
        "adecuada_venta_max": round(sell_now * 1.003, 2),
        "piso_venta_bs": round(sell_now * 0.997, 2),
        "buy_exec": round(buy_now, 2),
        "sell_exec": round(sell_now, 2),
    }

    return {
        "ok": True,
        "fecha_hoy": hoy_str,
        "hoy_resumen": hoy_resumen,
        "df_hoy_24h": df_hoy_24h,
        "df_semana_168h": df_semana_168h,
    }


def evaluar_tasa_usuario(
    tasa_bs: float,
    lado: str = "ambos",
    monto_usd: float = 500.0,
    muestra_actual: dict[str, Any] | None = None,
    db_path: str = DB_PATH,
) -> dict[str, Any]:
    """Evalúa en vivo si una tasa ofrecida en Binance es buena, justa o mala (anti-trampa)."""
    cfg = get_env_config()
    if muestra_actual is None:
        muestras = recolectar_muestra(
            tiers_usd=[float(monto_usd)] if monto_usd in (50.0, 500.0) else cfg["tiers_usd"],
            db_path=db_path,
        )
        if not muestras:
            mapa = get_ultimas_muestras_propias(db_path=db_path)
            muestra_actual = mapa.get(float(cfg["primary_usd"])) or next(iter(mapa.values()), None)
        else:
            muestra_actual = next(
                (m for m in muestras if abs(float(m["tier_usd"]) - float(monto_usd)) < 1e-6),
                muestras[0],
            )
    if not muestra_actual:
        return {"ok": False, "error": "No se pudo consultar Binance ahora."}

    bcv = float(muestra_actual["bcv"])
    buy_ref = float(muestra_actual.get("p2p_buy_exec") or muestra_actual.get("p2p_buy_median") or bcv)
    sell_ref = float(muestra_actual.get("p2p_sell_exec") or muestra_actual.get("p2p_sell_median") or buy_ref)
    ves_total = bcv * float(monto_usd)
    rangos = calcular_rangos_horarios_bs(tier_usd=float(muestra_actual["tier_usd"]), muestra_actual=muestra_actual, db_path=db_path)
    hr = rangos.get("hoy_resumen", {}) if rangos.get("ok") else {}

    def _calificar_compra() -> dict[str, Any]:
        diff_bs = tasa_bs - buy_ref
        diff_pct = (diff_bs / buy_ref) * 100.0
        usdt_tasa = ves_total / tasa_bs
        usdt_ref = ves_total / buy_ref
        diff_usdt = usdt_tasa - usdt_ref
        if diff_pct <= -0.15:
            etiqueta = "🟢 EXCELENTE TASA (Barata)"
        elif diff_pct <= 0.25:
            etiqueta = "🟡 TASA ADECUADA (Justa)"
        elif diff_pct <= 0.60:
            etiqueta = "🟠 UN POCO CARA"
        else:
            etiqueta = "🔴 MALA TASA (Muy cara — busca otro anuncio)"
        return {
            "etiqueta": etiqueta,
            "ref_bs": buy_ref,
            "diff_bs": diff_bs,
            "diff_pct": diff_pct,
            "diff_usdt": diff_usdt,
            "diff_ves_total": -diff_usdt * buy_ref,
        }

    def _calificar_venta() -> dict[str, Any]:
        diff_bs = tasa_bs - sell_ref
        diff_pct = (diff_bs / sell_ref) * 100.0
        usdt_tasa = ves_total / tasa_bs
        usdt_ref = ves_total / sell_ref
        diff_usdt = usdt_ref - usdt_tasa
        if diff_pct >= 0.15:
            etiqueta = "🟢 EXCELENTE TASA (Pagan muy bien)"
        elif diff_pct >= -0.25:
            etiqueta = "🟡 TASA ADECUADA (Justa)"
        elif diff_pct >= -0.60:
            etiqueta = "🟠 UN POCO BAJA"
        else:
            etiqueta = "🔴 MALA TASA (Muy baja — te pagan de menos)"
        return {
            "etiqueta": etiqueta,
            "ref_bs": sell_ref,
            "diff_bs": diff_bs,
            "diff_pct": diff_pct,
            "diff_usdt": diff_usdt,
            "diff_ves_total": diff_usdt * sell_ref,
        }

    ev_c = _calificar_compra() if lado in ("compra", "ambos") else None
    ev_v = _calificar_venta() if lado in ("venta", "ambos") else None

    pm_aviso = ""
    pm_b = muestra_actual.get("pagomovil_buy")
    pm_s = muestra_actual.get("pagomovil_sell")
    if pm_b and (buy_ref - float(pm_b)) >= 4.0 and lado in ("compra", "ambos"):
        pm_aviso = f"💳 Tip: En <b>Pago Móvil</b> hay compra a <b>{float(pm_b):,.2f} Bs</b> (ahorras {buy_ref - float(pm_b):.2f} Bs)."
    elif pm_s and (float(pm_s) - sell_ref) >= 4.0 and lado in ("venta", "ambos"):
        pm_aviso = f"💳 Tip: En <b>Pago Móvil</b> están pagando <b>{float(pm_s):,.2f} Bs</b> (+{float(pm_s) - sell_ref:.2f} Bs)."

    lineas = [f"🔎 <b>Evaluación de tasa: {tasa_bs:,.2f} Bs</b> (BDV {monto_usd:.0f}$)"]
    if ev_c:
        signo = "+" if ev_c["diff_bs"] >= 0 else ""
        impacto = (
            f"ahorras <b>{ev_c['diff_usdt']:.2f} USDT</b>"
            if ev_c["diff_usdt"] >= 0.05
            else (
                f"perderías <b>{abs(ev_c['diff_usdt']):.2f} USDT (~{abs(ev_c['diff_ves_total']):,.0f} Bs)</b>"
                if ev_c["diff_usdt"] <= -0.05
                else "diferencia mínima"
            )
        )
        lineas += [
            "",
            f"🛒 <b>Si vas a COMPRAR:</b> {ev_c['etiqueta']}",
            f"• Tasa justa ahora: <b>{buy_ref:,.2f} Bs</b> ({signo}{ev_c['diff_bs']:.2f} Bs)",
            f"• En {monto_usd:.0f}$: {impacto}",
        ]
    if ev_v:
        signo = "+" if ev_v["diff_bs"] >= 0 else ""
        impacto = (
            f"ganas <b>{ev_v['diff_usdt']:.2f} USDT</b> extra"
            if ev_v["diff_usdt"] >= 0.05
            else (
                f"dejarías de ganar <b>{abs(ev_v['diff_usdt']):.2f} USDT (~{abs(ev_v['diff_ves_total']):,.0f} Bs)</b>"
                if ev_v["diff_usdt"] <= -0.05
                else "diferencia mínima"
            )
        )
        lineas += [
            "",
            f"💰 <b>Si vas a VENDER:</b> {ev_v['etiqueta']}",
            f"• Tasa justa ahora: <b>{sell_ref:,.2f} Bs</b> ({signo}{ev_v['diff_bs']:.2f} Bs)",
            f"• En {monto_usd:.0f}$: {impacto}",
        ]
    if hr:
        lineas += [
            "",
            f"📊 <b>Hoy:</b> Mín <b>{hr['real_min_bs']:,.2f} Bs</b> | Máx <b>{hr['real_max_bs']:,.2f} Bs</b>",
        ]
    if pm_aviso:
        lineas.append(pm_aviso)
    bait_c = int(muestra_actual.get("buy_bait_skipped") or 0)
    bait_v = int(muestra_actual.get("sell_bait_skipped") or 0)
    if (lado == "compra" and bait_c > 0) or (lado == "venta" and bait_v > 0) or (lado == "ambos" and (bait_c > 0 or bait_v > 0)):
        lineas.append("<i>(Se ignoraron anuncios con poco saldo que no cubren tu monto completo.)</i>")

    return {
        "ok": True,
        "tasa_bs": tasa_bs,
        "compra": ev_c,
        "venta": ev_v,
        "texto_html": "\n".join(lineas),
    }


def evaluar_metas_y_ganancia(
    muestra_primaria: dict[str, Any] | None,
    db_path: str = DB_PATH,
    marcar_cumplidas: bool = True,
) -> dict[str, Any]:
    """Evalúa metas de precio activas, ganancia real de última compra y ventaja PagoMovil vs BDV."""
    out: dict[str, Any] = {"alertas_metas": [], "ganancia_linea": "", "pagomovil_aviso": ""}
    if not muestra_primaria:
        return out

    buy_now = float(muestra_primaria.get("p2p_buy_exec") or muestra_primaria.get("p2p_buy_median") or 0.0)
    sell_now = float(muestra_primaria.get("p2p_sell_exec") or muestra_primaria.get("p2p_sell_median") or 0.0)

    for meta in listar_metas_activas(db_path=db_path):
        tipo = str(meta["tipo"]).upper()
        obj = float(meta["precio_meta"])
        cumplida = False
        msg = ""
        if tipo == "COMPRA" and buy_now > 0 and buy_now <= obj:
            cumplida = True
            msg = (
                f"🎯 <b>¡META DE COMPRA ALCANZADA!</b>\n"
                f"Pediste aviso en <b>{obj:,.2f} Bs</b> y ya hay compra en BDV a <b>{buy_now:,.2f} Bs</b>."
            )
        elif tipo == "VENTA" and sell_now > 0 and sell_now >= obj:
            cumplida = True
            msg = (
                f"🎯 <b>¡META DE VENTA ALCANZADA!</b>\n"
                f"Pediste aviso en <b>{obj:,.2f} Bs</b> y ya están pagando <b>{sell_now:,.2f} Bs</b> en BDV."
            )
        if cumplida:
            out["alertas_metas"].append(msg)
            if marcar_cumplidas:
                marcar_meta_cumplida(int(meta["id"]), db_path=db_path)

    ult_c = obtener_ultima_compra_activa(db_path=db_path)
    if ult_c and sell_now > 0:
        tasa_c = float(ult_c["tasa_bs"])
        monto = float(ult_c.get("monto_usd") or 500.0)
        if tasa_c > 0:
            pct = (sell_now - tasa_c) / tasa_c * 100.0
            diff_ves = (sell_now - tasa_c) * monto
            diff_usd = diff_ves / sell_now
            icono = "📈" if pct >= 0 else "📉"
            signo = "+" if pct >= 0 else ""
            out["ganancia_linea"] = (
                f"{icono} <b>Tu compra ({tasa_c:,.2f} Bs):</b> "
                f"<b>{signo}{pct:.2f}%</b> ({signo}{diff_usd:.2f}$ / {signo}{diff_ves:,.0f} Bs) | "
                f"Meta +1%: <b>{tasa_c * 1.01:,.2f} Bs</b>"
            )

    pm_b = muestra_primaria.get("pagomovil_buy")
    pm_s = muestra_primaria.get("pagomovil_sell")
    if pm_b and buy_now > 0 and (buy_now - float(pm_b)) >= max(4.0, buy_now * 0.004):
        out["pagomovil_aviso"] = (
            f"💳 <b>Tip Pago Móvil:</b> compra en <b>{float(pm_b):,.2f} Bs</b> "
            f"({buy_now - float(pm_b):.2f} Bs más barato que BDV)"
        )
    elif pm_s and sell_now > 0 and (float(pm_s) - sell_now) >= max(4.0, sell_now * 0.004):
        out["pagomovil_aviso"] = (
            f"💳 <b>Tip Pago Móvil:</b> venta en <b>{float(pm_s):,.2f} Bs</b> "
            f"(+{float(pm_s) - sell_now:.2f} Bs más que BDV)"
        )

    return out


def calcular_comparativa_tiers(
    tier_a: float = 500.0,
    tier_b: float = 50.0,
    db_path: str = DB_PATH,
) -> dict[str, Any]:
    """Compara el desempeño real en BDV de 500$ vs 50$ sobre capturas 'propio' emparejadas por ts_utc."""
    init_db(db_path)
    df = db_read_df(
        """
        SELECT ts_utc, ts_vet, tier_usd, bcv, p2p_buy_median, p2p_sell_median,
               p2p_buy_vwap, p2p_sell_vwap, p2p_buy_std5, p2p_sell_std5,
               p2p_buy_liq10_usdt, p2p_sell_liq10_usdt, spread_pct, brecha_buy_pct, brecha_sell_pct
        FROM cotizaciones
        WHERE origen = 'propio' AND (ABS(tier_usd - ?) < 1e-6 OR ABS(tier_usd - ?) < 1e-6)
        ORDER BY ts_utc ASC
        """,
        params=(float(tier_a), float(tier_b)),
        db_path=db_path,
    )
    if df.empty:
        return {"n_pares": 0, "df_pares": pd.DataFrame()}

    a = df[np.isclose(df["tier_usd"], tier_a)].set_index("ts_utc")
    b = df[np.isclose(df["tier_usd"], tier_b)].set_index("ts_utc")
    joined = a.join(b, lsuffix="_a", rsuffix="_b", how="inner")
    if joined.empty:
        return {"n_pares": 0, "df_pares": pd.DataFrame()}

    # Positivo = tier_a (500$) es MÁS barato para comprar / MÁS alto para vender / MENOR spread
    joined["ahorro_compra_ves"] = joined["p2p_buy_median_b"] - joined["p2p_buy_median_a"]
    joined["ahorro_compra_pct"] = joined["ahorro_compra_ves"] / joined["p2p_buy_median_b"] * 100.0
    joined["ventaja_venta_ves"] = joined["p2p_sell_median_a"] - joined["p2p_sell_median_b"]
    joined["ventaja_venta_pct"] = joined["ventaja_venta_ves"] / joined["p2p_sell_median_b"] * 100.0
    joined["mejora_spread_pp"] = joined["spread_pct_b"] - joined["spread_pct_a"]

    return {
        "n_pares": int(len(joined)),
        "tier_a": float(tier_a),
        "tier_b": float(tier_b),
        "ahorro_compra_ves_media": float(joined["ahorro_compra_ves"].mean()),
        "ahorro_compra_pct_media": float(joined["ahorro_compra_pct"].mean()),
        "ventaja_venta_ves_media": float(joined["ventaja_venta_ves"].mean()),
        "ventaja_venta_pct_media": float(joined["ventaja_venta_pct"].mean()),
        "spread_a_medio": float(joined["spread_pct_a"].mean()),
        "spread_b_medio": float(joined["spread_pct_b"].mean()),
        "mejora_spread_pp_media": float(joined["mejora_spread_pp"].mean()),
        "liq_buy_a_media": float(joined["p2p_buy_liq10_usdt_a"].mean()),
        "liq_buy_b_media": float(joined["p2p_buy_liq10_usdt_b"].mean()),
        "liq_sell_a_media": float(joined["p2p_sell_liq10_usdt_a"].mean()),
        "liq_sell_b_media": float(joined["p2p_sell_liq10_usdt_b"].mean()),
        "std5_buy_a_media": float(joined["p2p_buy_std5_a"].mean()),
        "std5_buy_b_media": float(joined["p2p_buy_std5_b"].mean()),
        "df_pares": joined.reset_index(),
    }


def _equivalencias_bcv(muestra: dict[str, Any] | None) -> dict[str, Any] | None:
    if not muestra:
        return None
    tier = float(muestra["tier_usd"])
    bcv = float(muestra["bcv"])
    buy_m = muestra.get("p2p_buy_median")
    sell_m = muestra.get("p2p_sell_median")
    ves_obj = bcv * tier
    usdt_para_cubrir = (ves_obj / sell_m) if (sell_m and sell_m > 0) else None
    ahorro_usdt_cubrir = (tier - usdt_para_cubrir) if usdt_para_cubrir is not None else None
    ahorro_pct_cubrir = (ahorro_usdt_cubrir / tier * 100.0) if ahorro_usdt_cubrir is not None else None
    usdt_por_ves = (ves_obj / buy_m) if (buy_m and buy_m > 0) else None
    return {
        "tier_usd": tier,
        "ves_a_bcv": ves_obj,
        "usdt_vender_para_cubrir": usdt_para_cubrir,
        "ahorro_usdt_cubrir": ahorro_usdt_cubrir,
        "ahorro_pct_cubrir": ahorro_pct_cubrir,
        "usdt_comprar_con_ves": usdt_por_ves,
    }


def _proxima_ventana_sugerida(
    hora_actual: int,
    perfil_h: pd.DataFrame,
    objetivo: str,
) -> str:
    if perfil_h.empty:
        return "08:00–09:30 VET (compra) / 16:00–17:30 VET (venta)"
    if objetivo == "compra":
        top = perfil_h.dropna(subset=["buy_delta_media"]).sort_values("buy_delta_media", ascending=True).head(3)
    else:
        top = perfil_h.dropna(subset=["sell_delta_media"]).sort_values("sell_delta_media", ascending=False).head(3)
    horas = sorted(int(h) for h in top["hora"].tolist())
    # Buscar siguiente hora óptima >= hora_actual o la primera del día siguiente
    siguientes = [h for h in horas if h > hora_actual]
    prox = siguientes[0] if siguientes else horas[0]
    dia_txt = "hoy" if siguientes else "mañana"
    horas_fmt = ", ".join(f"{h:02d}:00" for h in horas)
    return f"{dia_txt} ~{prox:02d}:00 VET (top histórico: {horas_fmt} VET)"


def _clasificar_dir(pred_pct: float, prob_sub: float) -> tuple[str, str]:
    if pred_pct >= 0.25 and prob_sub >= 56.0:
        return "sube", "📈 Tendencia a SUBIR"
    if pred_pct <= -0.10 or prob_sub <= 45.0:
        return "baja", "📉 Posible freno o BAJA"
    return "estable", "➡️ Tendencia ESTABLE"


def _generar_consejo_simple(accion: str, pron: dict[str, Any], hora_vet: int) -> str:
    if not pron.get("ok"):
        return "Revisa la tasa nuevamente mañana entre 8 y 10 AM."
    d12 = pron["corto"]["dir"]
    d24 = pron["h24"]["dir"]
    d48 = pron["h48"]["dir"]

    if accion == "compra":
        return "Buen precio para comprar USDT hoy sin esperar."
    if accion == "venta":
        if d12 == "sube" and hora_vet < 15:
            return "Está alto, pero suele pagar mejor hoy entre 3 y 6 PM."
        if d24 == "baja" or d48 == "baja":
            return "Buen momento para vender USDT hoy antes de que afloje."
        return "Está pagando bien para vender USDT hoy."

    # accion == "neutral"
    if d24 == "sube" or d48 == "sube":
        return "Si tienes bolívares, conviene comprar pronto antes de que siga subiendo."
    if d12 == "baja" and hora_vet >= 15:
        return "Si vas a comprar, espera hasta mañana entre 8 y 10 AM."
    if d24 == "baja":
        return "Si tienes bolívares sin apuro, puedes esperar 1 a 2 días; no guardes bolívares toda la semana."
    return "Precio normal: compra en la mañana (8–11 AM) o vende en la tarde (3–6 PM)."


def _fit_ridge_walkforward(
    df_m: pd.DataFrame,
    fcols: list[str],
    target_col: str,
    x_today: np.ndarray,
    lam: float = 10.0,
) -> dict[str, Any]:
    """Ajusta Ridge causal (walk-forward) y estima bandas empíricas de error fuera de muestra."""
    n = len(df_m)
    if n < 20:
        return {
            "pred_pct": 0.0,
            "res": np.array([-0.5, 0.0, 0.5]),
            "hit_rate_pct": 55.0,
            "mae_pct": 0.6,
            "n_oos": 0,
            "beta": {k: 0.0 for k in (["intercepto"] + fcols)},
        }

    reg = np.diag([0.0] + [lam] * len(fcols))
    X_all = np.column_stack([np.ones(n)] + [df_m[c].to_numpy(dtype=float) for c in fcols])
    y_all = df_m[target_col].to_numpy(dtype=float)

    start_idx = min(60, max(15, n // 3))
    preds: list[float] = []
    actuals: list[float] = []
    for i in range(start_idx, n):
        Xt = X_all[:i]
        yt = y_all[:i]
        beta_i = np.linalg.solve(Xt.T @ Xt + reg, Xt.T @ yt)
        preds.append(float(X_all[i] @ beta_i))
        actuals.append(float(y_all[i]))

    p_arr = np.array(preds, dtype=float)
    a_arr = np.array(actuals, dtype=float)
    res_arr = a_arr - p_arr if len(a_arr) > 0 else np.array([-0.5, 0.0, 0.5])
    hit_rate = float(((p_arr > 0) == (a_arr > 0)).mean() * 100.0) if len(a_arr) > 0 else 55.0
    mae = float(np.abs(res_arr).mean()) if len(res_arr) > 0 else 0.6

    beta_final = np.linalg.solve(X_all.T @ X_all + reg, X_all.T @ y_all)
    pred_today = float(x_today @ beta_final)
    pred_today = max(-8.0, min(8.0, pred_today))
    beta_dict = {k: float(v) for k, v in zip(["intercepto"] + fcols, beta_final)}

    return {
        "pred_pct": pred_today,
        "res": res_arr,
        "hit_rate_pct": hit_rate,
        "mae_pct": mae,
        "n_oos": int(len(a_arr)),
        "beta": beta_dict,
    }


def calcular_pronostico_usdt(
    muestra_primaria: dict[str, Any] | None = None,
    tier_usd: float = 500.0,
    db_path: str = DB_PATH,
) -> dict[str, Any]:
    """Pronóstico estadístico causal 6–12h, 24h y 48h con validación walk-forward Ridge."""
    if muestra_primaria is None:
        mapa = get_ultimas_muestras_propias(db_path=db_path)
        muestra_primaria = mapa.get(float(tier_usd)) or (next(iter(mapa.values()), None))

    daily = _cargar_serie_diaria_dedup(tier_usd=tier_usd, db_path=db_path)
    if muestra_primaria is None and daily.empty:
        return {"ok": False, "error": "Sin datos suficientes para pronosticar."}

    ahora = now_vet()
    hora_act = ahora.hour

    if muestra_primaria is not None:
        bcv_now = float(muestra_primaria["bcv"])
        buy_now = float(muestra_primaria.get("p2p_buy_median") or muestra_primaria.get("p2p_sell_median") or bcv_now)
        sell_now = float(muestra_primaria.get("p2p_sell_median") or buy_now)
        ts_vet_now = str(muestra_primaria.get("ts_vet") or ahora.strftime("%Y-%m-%dT%H:%M:%S-04:00"))
    else:
        last_r = daily.iloc[-1]
        bcv_now = float(last_r["bcv"])
        buy_now = float(last_r["p2p_buy"])
        sell_now = float(last_r["p2p_sell"] if pd.notna(last_r["p2p_sell"]) else buy_now)
        ts_vet_now = ahora.strftime("%Y-%m-%dT%H:%M:%S-04:00")

    # Construir serie diaria continua e inyectar el valor en vivo de hoy
    if not daily.empty:
        d_idx = daily.set_index("fecha").sort_index()
        hoy_ts = pd.Timestamp(ahora.date())
        end_ts = max(d_idx.index.max(), hoy_ts)
        full_d = d_idx.reindex(pd.date_range(d_idx.index.min(), end_ts, freq="D"))
        full_d["p2p"] = full_d["p2p_buy"].ffill()
        full_d["bcv"] = full_d["bcv"].ffill()
        full_d.loc[hoy_ts, "p2p"] = buy_now
        full_d.loc[hoy_ts, "bcv"] = bcv_now
    else:
        hoy_ts = pd.Timestamp(ahora.date())
        full_d = pd.DataFrame({"p2p": [buy_now], "bcv": [bcv_now]}, index=[hoy_ts])

    full_d["brecha"] = (full_d["p2p"] - full_d["bcv"]) / full_d["bcv"] * 100.0
    full_d["ma15_br"] = full_d["brecha"].rolling(15, min_periods=5).mean()
    full_d["std15_br"] = full_d["brecha"].rolling(15, min_periods=5).std(ddof=0)
    full_d["z_br"] = ((full_d["brecha"] - full_d["ma15_br"]) / full_d["std15_br"].replace(0, np.nan)).clip(-3.0, 3.0)
    full_d["bcv_mom3"] = (full_d["bcv"].pct_change(3) * 100.0).clip(-10.0, 15.0)
    full_d["p2p_mom1"] = (full_d["p2p"].pct_change(1) * 100.0).clip(-10.0, 15.0)
    full_d["p2p_mom3"] = (full_d["p2p"].pct_change(3) * 100.0).clip(-15.0, 25.0)

    pdow_df = calcular_perfil_dia_semana(tier_usd=tier_usd, db_path=db_path)
    _, pdom_df = calcular_perfil_mensual(tier_usd=tier_usd, db_path=db_path)
    ph_df = calcular_perfil_horario(tier_usd=tier_usd, db_path=db_path)

    pdow_map = (
        dict(zip(pdow_df["dow"].astype(int), pdow_df["brecha_rel_media"].fillna(0.0)))
        if not pdow_df.empty
        else {}
    )
    pdom_map = (
        dict(zip(pdom_df["dia_mes"].astype(int), pdom_df["brecha_rel_media"].fillna(0.0)))
        if not pdom_df.empty
        else {}
    )

    def _cal_val(ts: pd.Timestamp) -> float:
        return float(pdow_map.get(int(ts.dayofweek), 0.0) * 0.5 + pdom_map.get(int(ts.day), 0.0) * 0.3)

    cal_series = pd.Series([_cal_val(d) for d in full_d.index], index=full_d.index)
    full_d["cal_delta_1d"] = cal_series.shift(-1) - cal_series
    full_d["cal_delta_2d"] = cal_series.shift(-2) - cal_series
    full_d["fwd_1d"] = (full_d["p2p"].shift(-1) - full_d["p2p"]) / full_d["p2p"] * 100.0
    full_d["fwd_2d"] = (full_d["p2p"].shift(-2) - full_d["p2p"]) / full_d["p2p"] * 100.0

    # Vector de características de hoy
    last_row = full_d.iloc[-1]
    cal_today = _cal_val(hoy_ts)
    cal_d1_today = _cal_val(hoy_ts + pd.Timedelta(days=1)) - cal_today
    cal_d2_today = _cal_val(hoy_ts + pd.Timedelta(days=2)) - cal_today

    def _safe(v: Any) -> float:
        try:
            fv = float(v)
            return 0.0 if (math.isnan(fv) or math.isinf(fv)) else fv
        except (TypeError, ValueError):
            return 0.0

    feat_now = {
        "p2p_mom1": _safe(last_row["p2p_mom1"]),
        "p2p_mom3": _safe(last_row["p2p_mom3"]),
        "bcv_mom3": _safe(last_row["bcv_mom3"]),
        "z_br": _safe(last_row["z_br"]),
        "cal_delta_1d": cal_d1_today,
        "cal_delta_2d": cal_d2_today,
    }

    feats_1d = ["p2p_mom1", "p2p_mom3", "bcv_mom3", "z_br", "cal_delta_1d"]
    feats_2d = ["p2p_mom1", "p2p_mom3", "bcv_mom3", "z_br", "cal_delta_2d"]

    x_now_1d = np.array([1.0] + [feat_now[c] for c in feats_1d], dtype=float)
    x_now_2d = np.array([1.0] + [feat_now[c] for c in feats_2d], dtype=float)

    m24 = _fit_ridge_walkforward(full_d.dropna(subset=feats_1d + ["fwd_1d"]), feats_1d, "fwd_1d", x_now_1d)
    m48 = _fit_ridge_walkforward(full_d.dropna(subset=feats_2d + ["fwd_2d"]), feats_2d, "fwd_2d", x_now_2d)

    def _pack_horizon(m: dict[str, Any]) -> dict[str, Any]:
        pred_pct = float(m["pred_pct"])
        res = m["res"]
        dist = pred_pct + res
        prob_sub = float((dist > 0).mean() * 100.0)
        d_key, d_txt = _clasificar_dir(pred_pct, prob_sub)
        return {
            "pred_pct": pred_pct,
            "precio_bs": buy_now * (1.0 + pred_pct / 100.0),
            "p10_bs": buy_now * (1.0 + float(np.quantile(dist, 0.10)) / 100.0),
            "p25_bs": buy_now * (1.0 + float(np.quantile(dist, 0.25)) / 100.0),
            "p75_bs": buy_now * (1.0 + float(np.quantile(dist, 0.75)) / 100.0),
            "p90_bs": buy_now * (1.0 + float(np.quantile(dist, 0.90)) / 100.0),
            "prob_subida_pct": prob_sub,
            "hit_rate_pct": float(m["hit_rate_pct"]),
            "mae_pct": float(m["mae_pct"]),
            "n_oos": int(m["n_oos"]),
            "dir": d_key,
            "texto": d_txt,
            "beta": m["beta"],
        }

    h24 = _pack_horizon(m24)
    h48 = _pack_horizon(m48)

    # Microestructura del libro BDV (acotada a ±0.20%)
    presion_libro = 0.0
    if muestra_primaria is not None:
        buy_liq = _safe(muestra_primaria.get("p2p_buy_liq10_usdt"))
        sell_liq = _safe(muestra_primaria.get("p2p_sell_liq10_usdt"))
        if buy_liq + sell_liq > 0:
            # Más liquidez en anuncios de compra (sell_liq) implica demanda fuerte de USDT
            presion_libro += ((sell_liq - buy_liq) / (sell_liq + buy_liq)) * 0.12
        best_b = _safe(muestra_primaria.get("p2p_buy_best"))
        vwap_b = _safe(muestra_primaria.get("p2p_buy_vwap"))
        if best_b > 0 and vwap_b > 0:
            presion_libro += ((vwap_b - best_b) / best_b) * 100.0 * 0.5
        presion_libro = max(-0.20, min(0.20, presion_libro))
    feat_now["presion_libro"] = presion_libro

    # Horizonte corto (6-12h) usando perfil horario intradía + presión del libro
    def _h_delta(h_list: list[int]) -> float:
        if ph_df.empty or "buy_delta_media" not in ph_df.columns:
            return 0.0
        sub = ph_df[ph_df["hora"].isin(h_list)]["buy_delta_media"].dropna()
        return float(sub.mean()) if not sub.empty else 0.0

    delta_ahora = _h_delta([hora_act])
    if hora_act < 15:
        corto_ventana = "Hoy en la tarde (3–6 PM)"
        corto_pct = (_h_delta([16, 17]) - delta_ahora) + presion_libro
    else:
        corto_ventana = "Mañana temprano (8–10 AM)"
        corto_pct = (_h_delta([8, 9, 10]) - delta_ahora) + 0.35 * h24["pred_pct"] + presion_libro

    if corto_pct >= 0.18:
        corto_dir, corto_txt = "sube", "📈 Tiende a subir"
    elif corto_pct <= -0.12:
        corto_dir, corto_txt = "baja", "📉 Puede bajar un poco"
    else:
        corto_dir, corto_txt = "estable", "➡️ Estable"

    corto = {
        "ventana": corto_ventana,
        "cambio_pct": float(corto_pct),
        "precio_bs": buy_now * (1.0 + corto_pct / 100.0),
        "dir": corto_dir,
        "texto": corto_txt,
    }

    # Razones cotidianas (sin tecnicismos)
    motivos: list[str] = []
    if feat_now["p2p_mom1"] >= 0.5:
        motivos.append("El USDT viene agarrando impulso al alza desde ayer.")
    elif feat_now["p2p_mom1"] <= -0.5:
        motivos.append("El precio viene cediendo un poco desde ayer.")
    if feat_now["p2p_mom3"] >= 2.0:
        motivos.append("Ya acumula varios días subiendo y suele tomar un respiro.")
    if feat_now["bcv_mom3"] >= 1.2:
        motivos.append("El BCV ha subido rápido estos días y eso suele frenar al paralelo.")
    if feat_now["z_br"] <= -0.8:
        motivos.append("El paralelo está pegado al BCV y normalmente vuelve a despegarse.")
    elif feat_now["z_br"] >= 1.0:
        motivos.append("La brecha frente al BCV está estirada y tiende a calmarse.")
    if hora_act < 15:
        motivos.append("En la tarde suele haber más gente buscando refugio en USDT.")
    else:
        motivos.append("En la mañana (8–10 AM) suele aparecer más oferta de venta.")
    if presion_libro >= 0.06:
        motivos.append("Hay buena presión de compra en Banco de Venezuela.")
    elif presion_libro <= -0.06:
        motivos.append("Hay más gente ofreciendo vender USDT en Banco de Venezuela.")
    motivos = motivos[:3]

    # Historial reciente de 14 días para graficar
    hist_tail = full_d.tail(14)[["p2p", "bcv"]].dropna().copy()
    hist_fechas = [d.strftime("%Y-%m-%d") for d in hist_tail.index]
    hist_p2p = [float(v) for v in hist_tail["p2p"].tolist()]
    hist_bcv = [float(v) for v in hist_tail["bcv"].tolist()]

    out = {
        "ok": True,
        "ts_vet": ts_vet_now,
        "hora_vet": hora_act,
        "bcv": bcv_now,
        "precio_base_bs": buy_now,
        "precio_venta_bs": sell_now,
        "corto": corto,
        "h24": h24,
        "h48": h48,
        "features": feat_now,
        "motivos_simples": motivos,
        "hist_14d": {"fechas": hist_fechas, "p2p": hist_p2p, "bcv": hist_bcv},
    }
    out["consejo_simple"] = _generar_consejo_simple("neutral", out, hora_act)
    return out


def generar_grafica_pronostico(
    dias_hist: int = 14,
    tier_usd: float = 500.0,
    muestra_primaria: dict[str, Any] | None = None,
    db_path: str = DB_PATH,
) -> io.BytesIO:
    """Genera gráfico limpio de 1 panel con los últimos días y cono proyectado a +24h y +48h."""
    pron = calcular_pronostico_usdt(muestra_primaria=muestra_primaria, tier_usd=tier_usd, db_path=db_path)
    fig, ax = plt.subplots(figsize=(10, 5.5), dpi=150)

    if not pron.get("ok"):
        ax.text(0.5, 0.5, "Sin datos suficientes para pronóstico", ha="center", va="center")
    else:
        hist = pron["hist_14d"]
        fechas = [pd.Timestamp(f) for f in hist["fechas"]][-dias_hist:]
        p2p = hist["p2p"][-dias_hist:]
        bcv = hist["bcv"][-dias_hist:]
        f_hoy = fechas[-1]
        p_hoy = float(pron["precio_base_bs"])
        p2p[-1] = p_hoy

        f_fut = [f_hoy, f_hoy + pd.Timedelta(days=1), f_hoy + pd.Timedelta(days=2)]
        h24, h48 = pron["h24"], pron["h48"]
        y_mid = [p_hoy, h24["precio_bs"], h48["precio_bs"]]
        y_p25 = [p_hoy, h24["p25_bs"], h48["p25_bs"]]
        y_p75 = [p_hoy, h24["p75_bs"], h48["p75_bs"]]
        y_p10 = [p_hoy, h24["p10_bs"], h48["p10_bs"]]
        y_p90 = [p_hoy, h24["p90_bs"], h48["p90_bs"]]

        ax.plot(fechas, bcv, color="#2563eb", lw=1.8, ls=":", label="BCV Oficial (Bs)")
        ax.plot(fechas, p2p, color="#111827", lw=2.2, marker="o", ms=3.5, label="USDT Compra (Bs)")
        color_proj = "#16a34a" if h24["dir"] == "sube" else ("#ea580c" if h24["dir"] == "baja" else "#64748b")
        ax.plot(f_fut, y_mid, color=color_proj, lw=2.4, ls="--", marker="o", ms=5, label="Proyección estimada")
        ax.fill_between(f_fut, y_p25, y_p75, color=color_proj, alpha=0.25, label="Rango más probable")
        ax.fill_between(f_fut, y_p10, y_p90, color=color_proj, alpha=0.10, label="Rango amplio")

        ax.scatter([f_hoy], [p_hoy], color="#1d4ed8", s=65, zorder=5)
        ax.annotate(
            f"Hoy\n{p_hoy:,.0f} Bs",
            xy=(f_hoy, p_hoy),
            xytext=(-12, 14),
            textcoords="offset points",
            fontsize=8.5,
            fontweight="bold",
            ha="right",
            bbox=dict(boxstyle="round,pad=0.25", fc="white", ec="#cbd5e1", alpha=0.9),
        )
        ax.annotate(
            f"+48h\n~{h48['precio_bs']:,.0f} Bs",
            xy=(f_fut[-1], h48["precio_bs"]),
            xytext=(6, 0),
            textcoords="offset points",
            fontsize=8.5,
            fontweight="bold",
            va="center",
            color=color_proj,
        )

        ax.set_title("Pronóstico USDT / Bs (Próximas 24 a 48 horas)", fontsize=13, fontweight="bold")
        ax.set_ylabel("Bolívares por 1 USDT")
        ax.grid(True, ls="--", alpha=0.35)
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%d/%m"))
        ax.legend(loc="best", fontsize=8.5)
        fig.autofmt_xdate()

    plt.tight_layout()
    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=150)
    plt.close(fig)
    buf.seek(0)
    return buf


def evaluar_senal_actual(
    muestras_actuales: list[dict[str, Any]] | None = None,
    tier_primary: float | None = None,
    tier_secondary: float | None = None,
    db_path: str = DB_PATH,
) -> dict[str, Any]:
    """Evalúa la cotización actual contra ventanas 15d/30d, hora VET y día de semana/mes."""
    cfg = get_env_config()
    tier_primary = float(tier_primary if tier_primary is not None else cfg["primary_usd"])
    tier_secondary = float(tier_secondary if tier_secondary is not None else cfg["secondary_usd"])

    mapa: dict[float, dict[str, Any]] = {}
    if muestras_actuales:
        for m in muestras_actuales:
            mapa[float(m["tier_usd"])] = m
    else:
        mapa = get_ultimas_muestras_propias(db_path=db_path)

    prim = mapa.get(tier_primary) or (next(iter(mapa.values()), None))
    sec = mapa.get(tier_secondary) if abs(tier_secondary - tier_primary) > 1e-6 else None

    if not prim:
        return {"ok": False, "error": "Sin muestras propias aún."}

    bcv = float(prim["bcv"])
    buy_now = prim.get("p2p_buy_median")
    sell_now = prim.get("p2p_sell_median")
    brecha_buy_now = prim.get("brecha_buy_pct")
    brecha_sell_now = prim.get("brecha_sell_pct")

    ahora = now_vet()
    hora_act = ahora.hour
    dow_act = ahora.weekday()
    dom_act = ahora.day

    daily = _cargar_serie_diaria_dedup(tier_usd=tier_primary, db_path=db_path)
    perfil_h = calcular_perfil_horario(tier_usd=tier_primary, db_path=db_path)
    perfil_d = calcular_perfil_dia_semana(tier_usd=tier_primary, db_path=db_path)
    _, perfil_m = calcular_perfil_mensual(tier_usd=tier_primary, db_path=db_path)

    stats_w: dict[str, Any] = {}
    for w in (15, 30):
        tail = daily.tail(w)["brecha_buy"].dropna() if not daily.empty else pd.Series(dtype=float)
        if len(tail) >= 3 and brecha_buy_now is not None:
            mean_w = float(tail.mean())
            std_w = float(tail.std(ddof=0))
            med_w = float(tail.median())
            pct_buy = float((tail <= brecha_buy_now).mean() * 100.0)
            z_buy = (brecha_buy_now - mean_w) / std_w if std_w > 1e-6 else 0.0
            pct_sell = (
                float((tail <= brecha_sell_now).mean() * 100.0)
                if brecha_sell_now is not None
                else pct_buy
            )
            z_sell = (
                (brecha_sell_now - mean_w) / std_w
                if (brecha_sell_now is not None and std_w > 1e-6)
                else z_buy
            )
            stats_w[f"{w}d"] = {
                "n": int(len(tail)),
                "media": mean_w,
                "mediana": med_w,
                "std": std_w,
                "p15": float(tail.quantile(0.15)),
                "p85": float(tail.quantile(0.85)),
                "min": float(tail.min()),
                "max": float(tail.max()),
                "pct_buy": pct_buy,
                "z_buy": z_buy,
                "pct_sell": pct_sell,
                "z_sell": z_sell,
            }
        else:
            stats_w[f"{w}d"] = None

    s15 = stats_w.get("15d") or {}
    pct_b15 = s15.get("pct_buy", 50.0)
    pct_s15 = s15.get("pct_sell", 50.0)
    z_b15 = s15.get("z_buy", 0.0)
    z_s15 = s15.get("z_sell", 0.0)

    # Ventajas temporales actuales
    h_row = perfil_h[perfil_h["hora"] == hora_act]
    h_buy_delta = float(h_row["buy_delta_media"].iloc[0]) if (not h_row.empty and pd.notna(h_row["buy_delta_media"].iloc[0])) else 0.0
    h_sell_delta = float(h_row["sell_delta_media"].iloc[0]) if (not h_row.empty and pd.notna(h_row["sell_delta_media"].iloc[0])) else 0.0

    d_row = perfil_d[perfil_d["dow"] == dow_act]
    d_rel = float(d_row["brecha_rel_media"].iloc[0]) if (not d_row.empty and pd.notna(d_row["brecha_rel_media"].iloc[0])) else 0.0

    m_row = perfil_m[perfil_m["dia_mes"] == dom_act] if not perfil_m.empty else pd.DataFrame()
    m_rel = float(m_row["brecha_rel_media"].iloc[0]) if (not m_row.empty and pd.notna(m_row["brecha_rel_media"].iloc[0])) else 0.0

    # Scores 0-100: 60% percentil 15d, 20% ventaja hora, 10% día semana, 10% fecha mes
    def _clamp(v: float) -> float:
        return max(0.0, min(100.0, v))

    score_compra = _clamp(
        0.60 * (100.0 - pct_b15)
        + 0.20 * _clamp(50.0 - h_buy_delta * 100.0)
        + 0.10 * _clamp(50.0 - d_rel * 40.0)
        + 0.10 * _clamp(50.0 - m_rel * 25.0)
    )
    score_venta = _clamp(
        0.60 * pct_s15
        + 0.20 * _clamp(50.0 + h_sell_delta * 100.0)
        + 0.10 * _clamp(50.0 + d_rel * 40.0)
        + 0.10 * _clamp(50.0 + m_rel * 25.0)
    )

    if pct_b15 <= cfg["alert_buy_percentile"] or z_b15 <= -1.15 or (score_compra >= 68 and score_compra > score_venta + 10):
        clasificacion = "🟢 ÓPTIMO COMPRAR USDT"
        accion = "compra"
    elif pct_s15 >= cfg["alert_sell_percentile"] or z_s15 >= 1.15 or (score_venta >= 68 and score_venta > score_compra + 10):
        clasificacion = "🟠 ÓPTIMO VENDER USDT"
        accion = "venta"
    else:
        clasificacion = "⚪ NEUTRAL / ESPERAR"
        accion = "neutral"

    eq_prim = _equivalencias_bcv(prim)
    eq_sec = _equivalencias_bcv(sec) if sec else None

    ahorro_bloque_compra_ves = None
    ahorro_bloque_venta_ves = None
    if prim and sec and prim.get("p2p_buy_median") and sec.get("p2p_buy_median"):
        ahorro_bloque_compra_ves = sec["p2p_buy_median"] - prim["p2p_buy_median"]
    if prim and sec and prim.get("p2p_sell_median") and sec.get("p2p_sell_median"):
        ahorro_bloque_venta_ves = prim["p2p_sell_median"] - sec["p2p_sell_median"]

    pron = calcular_pronostico_usdt(muestra_primaria=prim, tier_usd=tier_primary, db_path=db_path)
    consejo_simple = _generar_consejo_simple(accion, pron, hora_act)
    if pron.get("ok"):
        pron["consejo_simple"] = consejo_simple

    return {
        "ok": True,
        "ts_vet": prim["ts_vet"],
        "hora_vet": hora_act,
        "dia_nombre": DIAS_SEMANA[dow_act],
        "dia_mes": dom_act,
        "bcv": bcv,
        "bcv_fuente": prim["bcv_fuente"],
        "pay_type": prim["pay_type"],
        "primary": prim,
        "secondary": sec,
        "eq_primary": eq_prim,
        "eq_secondary": eq_sec,
        "ahorro_bloque_compra_ves": ahorro_bloque_compra_ves,
        "ahorro_bloque_venta_ves": ahorro_bloque_venta_ves,
        "stats_ventanas": stats_w,
        "ventaja_hora_buy_pct": h_buy_delta,
        "ventaja_hora_sell_pct": h_sell_delta,
        "ventaja_dia_rel": d_rel,
        "ventaja_dom_rel": m_rel,
        "score_compra": score_compra,
        "score_venta": score_venta,
        "clasificacion": clasificacion,
        "accion": accion,
        "prox_compra": _proxima_ventana_sugerida(hora_act, perfil_h, "compra"),
        "prox_venta": _proxima_ventana_sugerida(hora_act, perfil_h, "venta"),
        "pronostico": pron,
        "consejo_simple": consejo_simple,
    }


def verificar_y_registrar_alerta(
    senal: dict[str, Any],
    cooldown_hours: float | None = None,
    buy_pct_thresh: float | None = None,
    sell_pct_thresh: float | None = None,
    registrar: bool = True,
    db_path: str = DB_PATH,
) -> str | None:
    """Evalúa si corresponde disparar alerta anti-spam de Compra o Venta y la registra en SQLite."""
    if not senal or not senal.get("ok"):
        return None
    if not get_alertas_activas(db_path=db_path):
        return None

    cfg = get_env_config()
    cooldown_hours = float(cooldown_hours if cooldown_hours is not None else cfg["alert_cooldown_hours"])
    buy_pct_thresh = float(buy_pct_thresh if buy_pct_thresh is not None else cfg["alert_buy_percentile"])
    sell_pct_thresh = float(sell_pct_thresh if sell_pct_thresh is not None else cfg["alert_sell_percentile"])

    s15 = senal.get("stats_ventanas", {}).get("15d")
    if not s15:
        return None

    prim = senal["primary"]
    tipo: str | None = None
    precio: float | None = None
    brecha: float | None = None
    zscore: float = 0.0
    percentil: float = 50.0

    if s15["pct_buy"] <= buy_pct_thresh or s15["z_buy"] <= -1.15:
        tipo = "COMPRA"
        precio = prim.get("p2p_buy_median")
        brecha = prim.get("brecha_buy_pct")
        zscore = float(s15["z_buy"])
        percentil = float(s15["pct_buy"])
    elif s15["pct_sell"] >= sell_pct_thresh or s15["z_sell"] >= 1.15:
        tipo = "VENTA"
        precio = prim.get("p2p_sell_median")
        brecha = prim.get("brecha_sell_pct")
        zscore = float(s15["z_sell"])
        percentil = float(s15["pct_sell"])

    if not tipo or precio is None or brecha is None:
        return None

    init_db(db_path)
    cutoff_utc = (datetime.datetime.now(UTC_TZ) - datetime.timedelta(hours=cooldown_hours)).strftime(
        "%Y-%m-%dT%H:%M:%S+00:00"
    )
    estado = leer_estado_bot()
    ult_json = (estado.get("ultimas_alertas_utc") or {}).get(tipo, "")
    if ult_json and ult_json >= cutoff_utc:
        return None
    reciente = db_fetchone(
        "SELECT id FROM alertas_log WHERE tipo = ? AND ts_utc >= ? LIMIT 1",
        (tipo, cutoff_utc),
        db_path=db_path,
    )
    if reciente:
        return None

    eq = senal.get("eq_primary") or {}
    if tipo == "COMPRA":
        linea_eq = ""
        if eq.get("usdt_comprar_con_ves"):
            linea_eq = (
                f"\n\n💡 Con <b>{eq['tier_usd']:.0f}$ a BCV</b> ({eq['ves_a_bcv']:,.0f} Bs) "
                f"compras <b>{eq['usdt_comprar_con_ves']:.2f} USDT</b>."
            )
        mensaje = (
            "🟢 <b>OPORTUNIDAD: BUEN MOMENTO PARA COMPRAR USDT</b>\n"
            "El precio bajó respecto al promedio de los últimos 15 días.\n\n"
            f"💵 Comprar USDT: <b>{precio:,.2f} Bs</b> (BDV)\n"
            f"🏛 BCV: <b>{senal['bcv']:,.2f} Bs</b> | Brecha: <b>{brecha:.1f}%</b>"
            f"{linea_eq}"
        )
    else:
        linea_eq = ""
        if eq.get("usdt_vender_para_cubrir"):
            linea_eq = (
                f"\n\n💡 Para cubrir <b>{eq['tier_usd']:.0f}$ a BCV</b> ({eq['ves_a_bcv']:,.0f} Bs) "
                f"solo vendes <b>{eq['usdt_vender_para_cubrir']:.2f} USDT</b> "
                f"(ahorras <b>{eq['ahorro_usdt_cubrir']:.2f}$</b>)."
            )
        mensaje = (
            "🟠 <b>OPORTUNIDAD: BUEN MOMENTO PARA VENDER USDT</b>\n"
            "El precio subió respecto al promedio de los últimos 15 días.\n\n"
            f"💰 Vender USDT: <b>{precio:,.2f} Bs</b> (BDV)\n"
            f"🏛 BCV: <b>{senal['bcv']:,.2f} Bs</b> | Brecha: <b>{brecha:.1f}%</b>"
            f"{linea_eq}"
        )

    if registrar:
        now_u = datetime.datetime.now(UTC_TZ)
        ts_u_str = now_u.strftime("%Y-%m-%dT%H:%M:%S+00:00")
        db_execute(
            """
            INSERT INTO alertas_log (ts_utc, ts_vet, tipo, tier_usd, precio, bcv, brecha_pct, zscore, percentil, mensaje)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                ts_u_str,
                now_u.astimezone(VET_TZ).strftime("%Y-%m-%dT%H:%M:%S-04:00"),
                tipo,
                float(prim["tier_usd"]),
                float(precio),
                float(senal["bcv"]),
                float(brecha),
                float(zscore),
                float(percentil),
                mensaje,
            ),
            db_path=db_path,
        )
        ult_map = dict(estado.get("ultimas_alertas_utc") or {})
        ult_map[tipo] = ts_u_str
        guardar_estado_bot({"ultimas_alertas_utc": ult_map})

    return mensaje


def generar_dashboard_temporal(tier_usd: float = 500.0, db_path: str = DB_PATH) -> io.BytesIO:
    """Genera figura 2x2 en memoria: Hora, Heatmap 7x24, Día de Semana y Día del Mes (1-31)."""
    ph = calcular_perfil_horario(tier_usd=tier_usd, db_path=db_path)
    pdow = calcular_perfil_dia_semana(tier_usd=tier_usd, db_path=db_path)
    _, pdom = calcular_perfil_mensual(tier_usd=tier_usd, db_path=db_path)
    mat = calcular_matriz_dia_hora(tier_usd=tier_usd, db_path=db_path)

    plt.rcParams.update({"font.size": 9})
    fig, axes = plt.subplots(2, 2, figsize=(14, 10), dpi=150)
    fig.suptitle(
        "Guía Visual: ¿Cuándo Conviene Comprar o Vender USDT?",
        fontsize=14,
        fontweight="bold",
        y=0.98,
    )

    # 1. Arriba-Izquierda: Perfil Horario 00-23h VET
    ax1 = axes[0, 0]
    if not ph.empty and ph["buy_delta_media"].notna().any():
        x = ph["hora"]
        ax1.plot(x, ph["buy_delta_media"], marker="o", ms=4, color="#1b8a5a", lw=2, label="Comprar (abajo = más barato)")
        ax1.fill_between(x, ph["buy_p25"], ph["buy_p75"], color="#1b8a5a", alpha=0.14, label="Rango habitual")
        ax1.plot(x, ph["sell_delta_media"], marker="s", ms=3.5, color="#e06d1b", lw=2, label="Vender (arriba = pagan más)")
        ax1.axhline(0, color="#555", ls="--", lw=1)
        ahora_h = now_vet().hour
        ax1.axvline(ahora_h, color="#2563eb", ls=":", lw=1.5, label=f"Ahora ({ahora_h:02d}:00)")
        ax1.set_xticks(range(0, 24, 2))
        ax1.set_ylabel("Diferencia vs promedio del día (%)")
        ax1.set_xlabel("Hora del día (Venezuela)")
        ax1.set_title("1. Según la Hora del Día (Abajo verde = Comprar | Arriba naranja = Vender)", fontweight="bold", fontsize=9.5)
        ax1.grid(True, ls="--", alpha=0.35)
        ax1.legend(loc="best", fontsize=7.5)
    else:
        ax1.text(0.5, 0.5, "Sin datos intradía suficientes", ha="center", va="center")

    # 2. Arriba-Derecha: Heatmap Día x Hora (7x24)
    ax2 = axes[0, 1]
    bm = mat.get("buy_matrix", pd.DataFrame())
    if not bm.empty:
        arr = bm.to_numpy(dtype=float)
        vmax = np.nanpercentile(np.abs(arr), 98) if np.isfinite(arr).any() else 1.0
        vmax = max(vmax, 0.1)
        im = ax2.imshow(arr, aspect="auto", cmap="RdYlGn_r", vmin=-vmax, vmax=vmax)
        ax2.set_yticks(range(7))
        ax2.set_yticklabels(DIAS_CORTO)
        ax2.set_xticks(range(0, 24, 2))
        ax2.set_xlabel("Hora del día (Venezuela)")
        ax2.set_title("2. Mapa Semana × Hora (Verde = Mejor Compra | Rojo/Naranja = Mejor Venta)", fontweight="bold", fontsize=9.5)
        ahora = now_vet()
        ax2.scatter([ahora.hour], [ahora.weekday()], marker="*", s=160, color="#1d4ed8", edgecolor="white", lw=0.8, zorder=5)
        cbar = fig.colorbar(im, ax=ax2, fraction=0.046, pad=0.04)
        cbar.set_label("Más barato ←  → Más caro")
    else:
        ax2.text(0.5, 0.5, "Sin datos para mapa semanal", ha="center", va="center")

    # 3. Abajo-Izquierda: Día de la Semana (Lun-Dom)
    ax3 = axes[1, 0]
    if not pdow.empty and pdow["brecha_rel_media"].notna().any():
        vals = pdow["brecha_rel_media"].fillna(0).to_numpy()
        colors = ["#1b8a5a" if v < 0 else "#e06d1b" for v in vals]
        bars = ax3.bar(DIAS_CORTO, vals, color=colors, edgecolor="#333", alpha=0.85)
        ax3.axhline(0, color="#555", ls="--", lw=1)
        for bar, r in zip(bars, pdow.itertuples(index=False)):
            wr = r.win_rate_compra_pct if (pd.notna(r.brecha_rel_media) and r.brecha_rel_media < 0) else r.win_rate_venta_pct
            if pd.notna(wr):
                offset = -0.06 if bar.get_height() < 0 else 0.04
                va = "top" if bar.get_height() < 0 else "bottom"
                ax3.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + offset, f"{wr:.0f}%", ha="center", va=va, fontsize=7.5, fontweight="bold")
        ax3.set_ylabel("Diferencia vs tendencia (%)")
        ax3.set_title("3. Según el Día de la Semana (Verde = Mejor Compra | Naranja = Mejor Venta)", fontweight="bold", fontsize=9.5)
        ax3.grid(True, axis="y", ls="--", alpha=0.35)
    else:
        ax3.text(0.5, 0.5, "Sin datos diarios suficientes", ha="center", va="center")

    # 4. Abajo-Derecha: Fecha exacta del Mes (1-31)
    ax4 = axes[1, 1]
    if not pdom.empty and pdom["brecha_rel_media"].notna().any():
        dm = pdom["dia_mes"].to_numpy()
        vals = pdom["brecha_rel_media"].fillna(0).to_numpy()
        colors = ["#1b8a5a" if v < 0 else "#e06d1b" for v in vals]
        ax4.bar(dm, vals, color=colors, alpha=0.85, width=0.8)
        ax4.axhline(0, color="#555", ls="--", lw=1)
        ax4.axvline(15, color="#2563eb", ls=":", lw=1.2, label="Quincena (15)")
        ax4.axvline(30, color="#7c3aed", ls=":", lw=1.2, label="Fin de mes (30)")
        ax4.set_xticks(range(1, 32, 2))
        ax4.set_xlabel("Día del mes (1 al 31)")
        ax4.set_ylabel("Diferencia vs tendencia (%)")
        ax4.set_title("4. Según el Día del Mes (1 al 31)", fontweight="bold", fontsize=9.5)
        ax4.grid(True, axis="y", ls="--", alpha=0.35)
        ax4.legend(loc="best", fontsize=7.5)
    else:
        ax4.text(0.5, 0.5, "Sin datos mensuales suficientes", ha="center", va="center")

    plt.tight_layout(rect=[0, 0, 1, 0.955])
    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=150)
    plt.close(fig)
    buf.seek(0)
    return buf


def generar_dashboard_tendencia(
    dias: int = 45,
    tier_usd: float = 500.0,
    tier_secondary: float = 50.0,
    db_path: str = DB_PATH,
) -> io.BytesIO:
    """Genera figura 2x1 en memoria: tasas (BCV vs P2P) y Brecha % con bandas P15/P85."""
    daily = _cargar_serie_diaria_dedup(tier_usd=tier_usd, db_path=db_path)
    sub = daily.tail(max(7, int(dias))).copy() if not daily.empty else pd.DataFrame()

    # Puntos propios de 50$ para superponer si existen
    init_db(db_path)
    df50 = db_read_df(
        "SELECT ts_vet, p2p_buy_median, p2p_sell_median FROM cotizaciones "
        "WHERE origen = 'propio' AND ABS(tier_usd - ?) < 1e-6 ORDER BY ts_utc ASC",
        params=(float(tier_secondary),),
        db_path=db_path,
    )

    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(12, 8), dpi=150, sharex=True)
    fig.suptitle(
        f"Tendencia USDT/VES y Bandas de Brecha (últimos {len(sub)} días)",
        fontsize=13,
        fontweight="bold",
        y=0.98,
    )

    if not sub.empty:
        ax1.plot(sub["fecha"], sub["bcv"], color="#2563eb", lw=2, label="BCV Oficial")
        ax1.plot(sub["fecha"], sub["p2p_buy"], color="#1b8a5a", lw=2, label=f"P2P Compra ({tier_usd:.0f}$/ref)")
        if (sub["p2p_sell"] - sub["p2p_buy"]).abs().max() > 0.01:
            ax1.plot(sub["fecha"], sub["p2p_sell"], color="#e06d1b", lw=1.6, ls="--", label="P2P Venta")
        if not df50.empty:
            f50 = pd.to_datetime(df50["ts_vet"].str.slice(0, 10))
            mask = f50 >= sub["fecha"].min()
            if mask.any():
                ax1.scatter(f50[mask], df50.loc[mask, "p2p_buy_median"], color="#9333ea", s=24, zorder=5, label=f"BDV Compra {tier_secondary:.0f}$")
        ax1.set_ylabel("VES por USD / USDT")
        ax1.set_title("Evolución de Tasas de Cambio", fontweight="bold")
        ax1.grid(True, ls="--", alpha=0.35)
        ax1.legend(loc="best", fontsize=8.5)

        b_vals = sub["brecha_buy"].dropna()
        p15 = float(b_vals.tail(15).quantile(0.15)) if len(b_vals) >= 3 else np.nan
        p85 = float(b_vals.tail(15).quantile(0.85)) if len(b_vals) >= 3 else np.nan
        ax2.plot(sub["fecha"], sub["brecha_buy"], color="#dc2626", lw=2, marker="o", ms=3, label="Brecha P2P vs BCV (%)")
        ax2.plot(sub["fecha"], sub["ma15_trailing"], color="#111827", lw=1.6, ls="--", label="Media Móvil 15d")
        if not math.isnan(p15):
            ax2.axhline(p15, color="#1b8a5a", ls=":", lw=1.6, label=f"Banda Compra P15 ({p15:.2f}%)")
        if not math.isnan(p85):
            ax2.axhline(p85, color="#e06d1b", ls=":", lw=1.6, label=f"Banda Venta P85 ({p85:.2f}%)")
        ax2.scatter([sub["fecha"].iloc[-1]], [sub["brecha_buy"].iloc[-1]], color="#1d4ed8", s=70, zorder=5)
        ax2.set_ylabel("Brecha (%)")
        ax2.set_title("Evolución de Brecha Cambiaria y Bandas de Oportunidad (15d)", fontweight="bold")
        ax2.grid(True, ls="--", alpha=0.35)
        ax2.legend(loc="best", fontsize=8.5)
        ax2.xaxis.set_major_formatter(mdates.DateFormatter("%d/%m"))
        fig.autofmt_xdate()
    else:
        ax1.text(0.5, 0.5, "Sin datos suficientes", ha="center", va="center")
        ax2.text(0.5, 0.5, "Sin datos suficientes", ha="center", va="center")

    plt.tight_layout(rect=[0, 0, 1, 0.955])
    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=150)
    plt.close(fig)
    buf.seek(0)
    return buf


def generar_resumen_markdown(
    tier_usd: float = 500.0,
    tier_secondary: float = 50.0,
    db_path: str = DB_PATH,
) -> str:
    """Construye un informe Markdown detallado con metodología, conteos n y conclusiones."""
    ph = calcular_perfil_horario(tier_usd=tier_usd, db_path=db_path)
    pdow = calcular_perfil_dia_semana(tier_usd=tier_usd, db_path=db_path)
    ciclos, pdom = calcular_perfil_mensual(tier_usd=tier_usd, db_path=db_path)
    mat = calcular_matriz_dia_hora(tier_usd=tier_usd, db_path=db_path)
    comp = calcular_comparativa_tiers(tier_a=tier_usd, tier_b=tier_secondary, db_path=db_path)

    counts = {
        r["origen"]: int(r["n"])
        for r in db_fetchall("SELECT origen, COUNT(*) AS n FROM cotizaciones GROUP BY origen", db_path=db_path)
    }

    lineas = [
        "# Informe Estadístico USDT/VES (Venezuela, UTC-4)",
        "",
        f"Generado: `{now_vet().strftime('%Y-%m-%d %H:%M:%S')} VET`",
        f"Ticket primario: **{tier_usd:.0f} USD** | Secundario: **{tier_secondary:.0f} USD** | Método: **BancoDeVenezuela**",
        "",
        "## Cobertura de datos",
        "",
    ]
    for k, v in sorted(counts.items()):
        lineas.append(f"- `{k}`: **{v:,}** registros")

    lineas += [
        "",
        "## Metodología",
        "- **Perfil horario (00–23 VET):** solo fuentes intradía (`propio` + `seed_intradia`). Nunca incluye `seed_diario`. Se desestacionaliza por desviación `%` frente al promedio del mismo día.",
        "- **Día de semana y fecha del mes:** 1 promedio diario por fecha calendario (prioridad `propio` > `seed_intradia` > `seed_diario`), desestacionalizado contra media móvil centrada de 15 días (`brecha - MA15`).",
        "",
    ]

    if not ph.empty and ph["buy_delta_media"].notna().any():
        b_top = ph.sort_values("buy_delta_media", ascending=True).head(3)
        s_top = ph.sort_values("sell_delta_media", ascending=False).head(3)
        lineas += ["## Top 3 Horas (VET)", "### Mejor Compra USDT"]
        for r in b_top.itertuples(index=False):
            lineas.append(f"- **{int(r.hora):02d}:00 VET**: `{r.buy_delta_media:+.3f}%` (Win-Rate `{r.win_rate_compra_pct:.1f}%`, n={int(r.n_dias)} días)")
        lineas += ["### Mejor Venta USDT"]
        for r in s_top.itertuples(index=False):
            lineas.append(f"- **{int(r.hora):02d}:00 VET**: `{r.sell_delta_media:+.3f}%` (Win-Rate `{r.win_rate_venta_pct:.1f}%`, n={int(r.n_dias)} días)")
        lineas.append("")

    if not pdow.empty and pdow["brecha_rel_media"].notna().any():
        lineas += ["## Día de la Semana"]
        for r in pdow.itertuples(index=False):
            lineas.append(
                f"- **{r.dia_nombre}** (n={int(r.n_dias)}): brecha rel `{r.brecha_rel_media:+.3f} pp` | "
                f"WR Compra `{r.win_rate_compra_pct:.1f}%` | WR Venta `{r.win_rate_venta_pct:.1f}%`"
            )
        lineas.append("")

    if not ciclos.empty:
        lineas += ["## Ciclos Quincenales"]
        for r in ciclos.itertuples(index=False):
            lineas.append(
                f"- **{r.tramo}** (n={int(r.n_dias)}): brecha rel `{r.brecha_rel_media:+.3f} pp` | "
                f"WR Compra `{r.win_rate_compra_pct:.1f}%` | WR Venta `{r.win_rate_venta_pct:.1f}%`"
            )
        lineas.append("")

    if not pdom.empty:
        b_dom = pdom.sort_values("brecha_rel_media", ascending=True).head(5)
        s_dom = pdom.sort_values("brecha_rel_media", ascending=False).head(5)
        lineas += ["## Top 5 Fechas del Mes (1–31)"]
        lineas.append("- **Mejor Compra:** " + ", ".join(f"Día {int(r.dia_mes)} ({r.brecha_rel_media:+.2f} pp)" for r in b_dom.itertuples(index=False)))
        lineas.append("- **Mejor Venta:** " + ", ".join(f"Día {int(r.dia_mes)} ({r.brecha_rel_media:+.2f} pp)" for r in s_dom.itertuples(index=False)))
        lineas.append("")

    tc = mat.get("top_compra", pd.DataFrame())
    tv = mat.get("top_venta", pd.DataFrame())
    if not tc.empty:
        lineas += ["## Top 5 Combinaciones Día × Hora"]
        lineas.append("### Compra")
        for r in tc.itertuples(index=False):
            lineas.append(f"- {r.dia_nombre} {int(r.hora):02d}:00 VET (`{r.score_buy_pct:+.3f}%`)")
        lineas.append("### Venta")
        for r in tv.itertuples(index=False):
            lineas.append(f"- {r.dia_nombre} {int(r.hora):02d}:00 VET (`{r.score_sell_pct:+.3f}%`)")
        lineas.append("")

    if comp.get("n_pares", 0) > 0:
        lineas += [
            f"## Comparativa Real BDV: {tier_usd:.0f}$ vs {tier_secondary:.0f}$ (n={comp['n_pares']} pares)",
            f"- Ahorro promedio al **comprar** {tier_usd:.0f}$ vs {tier_secondary:.0f}$: `{comp['ahorro_compra_ves_media']:+.3f} VES/USDT` (`{comp['ahorro_compra_pct_media']:+.3f}%`)",
            f"- Ventaja promedio al **vender** {tier_usd:.0f}$ vs {tier_secondary:.0f}$: `{comp['ventaja_venta_ves_media']:+.3f} VES/USDT` (`{comp['ventaja_venta_pct_media']:+.3f}%`)",
            f"- Spread medio {tier_usd:.0f}$: `{comp['spread_a_medio']:.3f}%` vs {tier_secondary:.0f}$: `{comp['spread_b_medio']:.3f}%`",
        ]

    return "\n".join(lineas) + "\n"


def _limpiar_tz_df(df: pd.DataFrame) -> pd.DataFrame:
    """Convierte columnas datetime con zona horaria a texto/naive para compatibilidad con openpyxl."""
    out = df.copy()
    for col in out.columns:
        if pd.api.types.is_datetime64tz_dtype(out[col]):
            out[col] = out[col].dt.strftime("%Y-%m-%d %H:%M:%S")
    return out


def _autoajustar_columnas_excel(ws: Any) -> None:
    from openpyxl.utils import get_column_letter

    for col_idx, col_cells in enumerate(ws.columns, start=1):
        max_len = 0
        for cell in col_cells:
            val = cell.value
            if val is not None:
                s = str(val)
                if len(s) > max_len:
                    max_len = len(s)
        ws.column_dimensions[get_column_letter(col_idx)].width = min(max(max_len + 3, 10), 34)


def generar_excel_estadistico(
    tier_usd: float | None = None,
    tier_secondary: float | None = None,
    db_path: str = DB_PATH,
) -> io.BytesIO:
    """Genera un archivo Excel (.xlsx) en memoria con 8 pestañas estadísticas completas."""
    cfg = get_env_config()
    tier_usd = float(tier_usd if tier_usd is not None else cfg["primary_usd"])
    tier_secondary = float(tier_secondary if tier_secondary is not None else cfg["secondary_usd"])

    init_db(db_path)
    df_propio = db_read_df(
        "SELECT * FROM cotizaciones WHERE origen = 'propio' ORDER BY ts_utc ASC",
        db_path=db_path,
    )
    counts = db_fetchall(
        "SELECT origen, COUNT(*) AS n, MIN(ts_vet) AS desde, MAX(ts_vet) AS hasta "
        "FROM cotizaciones GROUP BY origen ORDER BY origen",
        db_path=db_path,
    )

    senal = evaluar_senal_actual(tier_primary=tier_usd, tier_secondary=tier_secondary, db_path=db_path)
    ph = calcular_perfil_horario(tier_usd=tier_usd, db_path=db_path)
    pdow = calcular_perfil_dia_semana(tier_usd=tier_usd, db_path=db_path)
    ciclos, pdom = calcular_perfil_mensual(tier_usd=tier_usd, db_path=db_path)
    mat = calcular_matriz_dia_hora(tier_usd=tier_usd, db_path=db_path)
    comp = calcular_comparativa_tiers(tier_a=tier_usd, tier_b=tier_secondary, db_path=db_path)

    resumen_rows: list[dict[str, Any]] = [
        {"Metrica": "Fecha reporte (VET)", "Valor": now_vet().strftime("%Y-%m-%d %H:%M:%S")},
        {"Metrica": "Método P2P", "Valor": ", ".join(cfg["pay_types"])},
        {"Metrica": "Ticket principal (USD a BCV)", "Valor": tier_usd},
        {"Metrica": "Ticket secundario (USD a BCV)", "Valor": tier_secondary},
    ]
    if senal.get("ok"):
        prim = senal["primary"]
        resumen_rows += [
            {"Metrica": "Señal actual", "Valor": senal["clasificacion"]},
            {"Metrica": "Score Compra (0-100)", "Valor": round(senal["score_compra"], 2)},
            {"Metrica": "Score Venta (0-100)", "Valor": round(senal["score_venta"], 2)},
            {"Metrica": "BCV actual (Bs)", "Valor": senal["bcv"]},
            {"Metrica": "P2P Compra Mediana (Bs)", "Valor": prim.get("p2p_buy_median")},
            {"Metrica": "P2P Venta Mediana (Bs)", "Valor": prim.get("p2p_sell_median")},
            {"Metrica": "P2P Compra VWAP (Bs)", "Valor": prim.get("p2p_buy_vwap")},
            {"Metrica": "P2P Venta VWAP (Bs)", "Valor": prim.get("p2p_sell_vwap")},
            {"Metrica": "Spread (%)", "Valor": prim.get("spread_pct")},
            {"Metrica": "Brecha Compra (%)", "Valor": prim.get("brecha_buy_pct")},
            {"Metrica": "Brecha Venta (%)", "Valor": prim.get("brecha_sell_pct")},
            {"Metrica": "Factor Venta (BCV/P2P)", "Valor": prim.get("factor_sell")},
        ]
        for w in ("15d", "30d"):
            sw = senal["stats_ventanas"].get(w)
            if sw:
                resumen_rows += [
                    {"Metrica": f"{w} Media brecha (%)", "Valor": round(sw["media"], 4)},
                    {"Metrica": f"{w} Mediana brecha (%)", "Valor": round(sw["mediana"], 4)},
                    {"Metrica": f"{w} Desv. estándar (%)", "Valor": round(sw["std"], 4)},
                    {"Metrica": f"{w} Percentil 15 (%)", "Valor": round(sw["p15"], 4)},
                    {"Metrica": f"{w} Percentil 85 (%)", "Valor": round(sw["p85"], 4)},
                    {"Metrica": f"{w} Percentil compra actual", "Valor": round(sw["pct_buy"], 2)},
                    {"Metrica": f"{w} Percentil venta actual", "Valor": round(sw["pct_sell"], 2)},
                    {"Metrica": f"{w} Z-score compra", "Valor": round(sw["z_buy"], 3)},
                    {"Metrica": f"{w} Z-score venta", "Valor": round(sw["z_sell"], 3)},
                ]
    for r in counts:
        resumen_rows.append(
            {
                "Metrica": f"Registros fuente '{r['origen']}'",
                "Valor": f"{int(r['n'])} ({(r['desde'] or '')[:10]} -> {(r['hasta'] or '')[:10]})",
            }
        )
    df_resumen = pd.DataFrame(resumen_rows)

    bm = mat.get("buy_matrix", pd.DataFrame())
    df_matriz = bm.reset_index().rename(columns={"index": "Dia"}) if not bm.empty else pd.DataFrame({"Info": ["Sin datos"]})
    df_comp = comp.get("df_pares", pd.DataFrame())
    if df_comp.empty:
        df_comp = pd.DataFrame({"Info": ["Aún sin pares comparativos 500$ vs 50$"]})

    pron = (senal.get("pronostico") if senal.get("ok") else None) or calcular_pronostico_usdt(tier_usd=tier_usd, db_path=db_path)
    pron_rows: list[dict[str, Any]] = []
    if pron.get("ok"):
        c = pron["corto"]
        pron_rows.append({"Seccion": "Horizonte", "Variable": f"Corto ({c['ventana']})", "Valor": f"{c['texto']} ({c['cambio_pct']:+.3f}% -> {c['precio_bs']:.2f} Bs)"})
        for lbl, h in [("24h (+1 día)", pron["h24"]), ("48h (+2 días)", pron["h48"])]:
            pron_rows += [
                {"Seccion": lbl, "Variable": "Dirección", "Valor": h["texto"]},
                {"Seccion": lbl, "Variable": "Cambio proyectado (%)", "Valor": round(h["pred_pct"], 4)},
                {"Seccion": lbl, "Variable": "Precio estimado (Bs)", "Valor": round(h["precio_bs"], 2)},
                {"Seccion": lbl, "Variable": "Banda P25 - P75 (Bs)", "Valor": f"{h['p25_bs']:.2f} - {h['p75_bs']:.2f}"},
                {"Seccion": lbl, "Variable": "Banda P10 - P90 (Bs)", "Valor": f"{h['p10_bs']:.2f} - {h['p90_bs']:.2f}"},
                {"Seccion": lbl, "Variable": "Probabilidad subida (%)", "Valor": round(h["prob_subida_pct"], 1)},
                {"Seccion": lbl, "Variable": "Hit-Rate OOS (%)", "Valor": round(h["hit_rate_pct"], 1)},
                {"Seccion": lbl, "Variable": "MAE OOS (%)", "Valor": round(h["mae_pct"], 3)},
                {"Seccion": lbl, "Variable": "Días OOS evaluados", "Valor": h["n_oos"]},
            ]
            for bk, bv in h["beta"].items():
                pron_rows.append({"Seccion": f"Pesos {lbl}", "Variable": bk, "Valor": round(bv, 5)})
        for fk, fv in pron["features"].items():
            pron_rows.append({"Seccion": "Variables Hoy", "Variable": fk, "Valor": round(fv, 4)})
    df_pron = pd.DataFrame(pron_rows) if pron_rows else pd.DataFrame({"Info": ["Sin pronóstico disponible"]})

    hojas: list[tuple[str, pd.DataFrame]] = [
        ("1_Resumen_Actual", df_resumen),
        ("2_Datos_BDV_500_50", df_propio if not df_propio.empty else pd.DataFrame({"Info": ["Sin muestras propias aún"]})),
        ("3_Por_Hora_0_23", ph),
        ("4_Por_Dia_Semana", pdow),
        ("5_Ciclos_Quincenales", ciclos),
        ("6_Fechas_Mes_1_31", pdom),
        ("7_Matriz_Dia_x_Hora", df_matriz),
        ("8_Comparativa_500_vs_50", df_comp),
        ("9_Pronostico_y_Modelo", df_pron),
    ]
    log_path = BASE_DIR / "datos" / "pronosticos_log.csv"
    if log_path.exists():
        try:
            df_log = pd.read_csv(log_path)
            if not df_log.empty:
                hojas.append(("10_Historial_Pronosticos", df_log))
        except Exception:
            pass
    rangos = calcular_rangos_horarios_bs(tier_usd=tier_usd, db_path=db_path)
    if rangos.get("ok") and not rangos["df_semana_168h"].empty:
        hojas.append(("11_Rangos_Hora_y_Dia_Bs", rangos["df_semana_168h"]))

    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as writer:
        for nombre, df_hoja in hojas:
            _limpiar_tz_df(df_hoja).to_excel(writer, sheet_name=nombre[:31], index=False)
            ws = writer.sheets[nombre[:31]]
            ws.freeze_panes = "A2"
            _autoajustar_columnas_excel(ws)

    buf.seek(0)
    return buf


def generar_paquete_exportacion_zip(
    tier_usd: float | None = None,
    tier_secondary: float | None = None,
    db_path: str = DB_PATH,
) -> io.BytesIO:
    """Genera un archivo ZIP en memoria con los 7 CSVs estadísticos + resumen Markdown."""
    cfg = get_env_config()
    tier_usd = float(tier_usd if tier_usd is not None else cfg["primary_usd"])
    tier_secondary = float(tier_secondary if tier_secondary is not None else cfg["secondary_usd"])

    init_db(db_path)
    df_propio = db_read_df(
        "SELECT * FROM cotizaciones WHERE origen = 'propio' ORDER BY ts_utc ASC",
        db_path=db_path,
    )

    ph = calcular_perfil_horario(tier_usd=tier_usd, db_path=db_path)
    pdow = calcular_perfil_dia_semana(tier_usd=tier_usd, db_path=db_path)
    ciclos, pdom = calcular_perfil_mensual(tier_usd=tier_usd, db_path=db_path)
    mat = calcular_matriz_dia_hora(tier_usd=tier_usd, db_path=db_path)
    comp = calcular_comparativa_tiers(tier_a=tier_usd, tier_b=tier_secondary, db_path=db_path)
    resumen_md = generar_resumen_markdown(tier_usd=tier_usd, tier_secondary=tier_secondary, db_path=db_path)

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("1_muestras_propias_bdv.csv", df_propio.to_csv(index=False))
        zf.writestr("2_estadistica_por_hora_0_23.csv", ph.to_csv(index=False))
        zf.writestr("3_estadistica_dia_semana.csv", pdow.to_csv(index=False))
        zf.writestr("4_estadistica_ciclos_quincenales.csv", ciclos.to_csv(index=False))
        zf.writestr("5_estadistica_dia_mes_1_31.csv", pdom.to_csv(index=False))
        zf.writestr("6_matriz_dia_x_hora_7x24.csv", mat.get("buy_matrix", pd.DataFrame()).to_csv(index=True))
        zf.writestr("7_comparativa_500_vs_50_bdv.csv", comp.get("df_pares", pd.DataFrame()).to_csv(index=False))
        zf.writestr("8_resumen_estadistico.md", resumen_md)

    buf.seek(0)
    return buf
