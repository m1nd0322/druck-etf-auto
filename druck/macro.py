from __future__ import annotations
from dataclasses import dataclass
from typing import Dict, Any
import numpy as np
import pandas as pd
from .features import sma, momentum_score, pct_change_n

@dataclass
class MacroRegime:
    risk_score: float
    state: str  # RISK_ON|NEUTRAL|RISK_OFF
    details: Dict[str, float]

# 매크로 지표 계산에 필요한 원천 티커. 선택 유니버스와 무관하게 항상 확보해야 한다.
DEFAULT_MACRO_TICKERS: Dict[str, str] = {
    "usd": "UUP",
    "credit_hyg": "HYG",
    "credit_ief": "IEF",
    "vix": "^VIX",
    "rates": "TLT",
}

def macro_data_tickers(macro_cfg: dict | None = None) -> Dict[str, str]:
    """Return the tickers required to compute every macro component.

    ``macro_cfg`` is the ``macro_filter`` config section: ``data_tickers`` may
    override the defaults and ``thresholds.kr`` names the KR benchmark/cash
    tickers.  Callers use this to make sure the macro inputs are fetched even
    when they are not part of the investable universe.
    """
    macro_cfg = macro_cfg or {}
    tickers: Dict[str, str] = dict(DEFAULT_MACRO_TICKERS)
    for key, value in (macro_cfg.get("data_tickers") or {}).items():
        if value:
            tickers[str(key)] = str(value)
    kr_cfg = (macro_cfg.get("thresholds") or {}).get("kr") or {}
    if kr_cfg.get("benchmark_ticker"):
        tickers["kr_benchmark"] = str(kr_cfg["benchmark_ticker"])
    if kr_cfg.get("cash_ticker"):
        tickers["kr_cash"] = str(kr_cfg["cash_ticker"])
    return tickers

def _clamp01(x: float) -> float:
    return float(max(0.0, min(1.0, x)))

def is_vix_spike(px: pd.DataFrame, mult: float = 1.25, ticker: str = "^VIX") -> bool:
    vix = px.get(ticker)
    if vix is None or len(vix.dropna()) < 30:
        return False
    v = vix.dropna()
    cur = float(v.iloc[-1])
    ma20 = float(v.rolling(20).mean().iloc[-1])
    return cur > ma20 * float(mult)

def compute_rates_overlay(px: pd.DataFrame, cfg: dict | None = None, ticker: str = "TLT") -> dict[str, Any]:
    cfg = cfg or {}
    tlt = px.get(ticker)
    if tlt is None or len(tlt.dropna()) <= 260:
        return {"direction": "neutral", "score": 0.0, "trend_63d": 0.0, "trend_126d": 0.0}
    t = tlt.dropna()
    trend_63d = float(t.iloc[-1] / t.iloc[-64] - 1.0) if len(t) > 64 else 0.0
    trend_126d = float(t.iloc[-1] / t.iloc[-127] - 1.0) if len(t) > 127 else 0.0
    score = 0.5 * trend_63d + 0.5 * trend_126d
    up_threshold = float(cfg.get("up_threshold", 0.02))
    down_threshold = float(cfg.get("down_threshold", -0.02))
    if score >= up_threshold:
        direction = "falling"
    elif score <= down_threshold:
        direction = "rising"
    else:
        direction = "neutral"
    return {"direction": direction, "score": float(score), "trend_63d": trend_63d, "trend_126d": trend_126d}


def compute_macro_regime(
    px: pd.DataFrame,
    thresholds: dict,
    weights: dict,
    data_tickers: dict | None = None,
) -> MacroRegime:
    details: Dict[str, float] = {}
    kr_cfg = thresholds.get("kr", {}) if isinstance(thresholds.get("kr", {}), dict) else {}
    tk = macro_data_tickers({"data_tickers": data_tickers or {}, "thresholds": thresholds})

    spy = px.get("SPY")
    spy_trend = np.nan
    if spy is not None and len(spy.dropna()) > 210:
        s200 = sma(spy.dropna(), 200)
        spy_trend = float(spy.dropna().iloc[-1] > s200) if not np.isnan(s200) else np.nan
    details["spy_trend"] = float(spy_trend) if not np.isnan(spy_trend) else np.nan

    uup = px.get(tk["usd"])
    usd_component = np.nan
    if uup is not None and len(uup.dropna()) > 260:
        usd_mom = momentum_score(uup.dropna())
        if not np.isnan(usd_mom):
            usd_component = _clamp01(0.5 - usd_mom)
    details["usd_component"] = float(usd_component) if not np.isnan(usd_component) else np.nan

    hyg, ief = px.get(tk["credit_hyg"]), px.get(tk["credit_ief"])
    credit_component = np.nan
    if hyg is not None and ief is not None:
        common = pd.concat([hyg, ief], axis=1).dropna()
        if len(common) > 90:
            hyg_r = float(common.iloc[-1,0] / common.iloc[-64,0] - 1.0)
            ief_r = float(common.iloc[-1,1] / common.iloc[-64,1] - 1.0)
            credit_component = _clamp01(0.5 + (hyg_r - ief_r))
    details["credit_component"] = float(credit_component) if not np.isnan(credit_component) else np.nan

    vix = px.get(tk["vix"])
    vix_component = np.nan
    if vix is not None and len(vix.dropna()) > 120:
        v = vix.dropna()
        cur = float(v.iloc[-1])
        mom1m = pct_change_n(v, 21)
        base = _clamp01(1.0 - (cur - 15.0) / 20.0)
        shock = _clamp01(1.0 - max(0.0, mom1m) / 0.3) if not np.isnan(mom1m) else 0.5
        vix_component = 0.6 * base + 0.4 * shock
    details["vix_component"] = float(vix_component) if not np.isnan(vix_component) else np.nan

    tlt = px.get(tk["rates"])
    rates_component = np.nan
    if tlt is not None and len(tlt.dropna()) > 260:
        m = momentum_score(tlt.dropna())
        if not np.isnan(m):
            rates_component = _clamp01(0.5 + m)
    details["rates_component"] = float(rates_component) if not np.isnan(rates_component) else np.nan

    kr_benchmark_ticker = str(kr_cfg.get("benchmark_ticker", "") or "")
    kr_cash_ticker = str(kr_cfg.get("cash_ticker", "") or "")

    kr_trend_component = np.nan
    if kr_benchmark_ticker and kr_benchmark_ticker in px.columns:
        kr_bench = px.get(kr_benchmark_ticker)
        if kr_bench is not None and len(kr_bench.dropna()) > 210:
            s200 = sma(kr_bench.dropna(), 200)
            if not np.isnan(s200):
                kr_trend_component = float(kr_bench.dropna().iloc[-1] > s200)
    details["kr_trend_component"] = float(kr_trend_component) if not np.isnan(kr_trend_component) else np.nan

    kr_relative_component = np.nan
    if kr_benchmark_ticker and kr_cash_ticker and kr_benchmark_ticker in px.columns and kr_cash_ticker in px.columns:
        common = pd.concat([px.get(kr_benchmark_ticker), px.get(kr_cash_ticker)], axis=1).dropna()
        if len(common) > 90:
            bench_r = float(common.iloc[-1, 0] / common.iloc[-64, 0] - 1.0)
            cash_r = float(common.iloc[-1, 1] / common.iloc[-64, 1] - 1.0)
            kr_relative_component = _clamp01(0.5 + (bench_r - cash_r))
    details["kr_relative_component"] = float(kr_relative_component) if not np.isnan(kr_relative_component) else np.nan

    comp = {
        "spy_trend": ("spy_trend", "spy_trend_weight"),
        "usd_component": ("usd_component", "usd_mom_weight"),
        "credit_component": ("credit_component", "credit_weight"),
        "vix_component": ("vix_component", "vix_weight"),
        "rates_component": ("rates_component", "rates_weight"),
        "kr_trend_component": ("kr_trend_component", "kr_trend_weight"),
        "kr_relative_component": ("kr_relative_component", "kr_relative_weight"),
    }

    used=[]
    for k,(_,wk) in comp.items():
        val=details.get(k, np.nan)
        if not (val is None or np.isnan(val)):
            used.append((k, float(weights.get(wk,0.0))))
    if not used:
        return MacroRegime(0.5,"NEUTRAL",details)

    wsum=sum(w for _,w in used)+1e-12
    score=0.0
    for k,w in used:
        score += (w/wsum)*float(details[k])
    score=float(score)

    on_min=float(thresholds.get("risk_on_score_min",0.55))
    off_max=float(thresholds.get("risk_off_score_max",0.45))
    if score>=on_min:
        state="RISK_ON"
    elif score<=off_max:
        state="RISK_OFF"
    else:
        state="NEUTRAL"
    details["risk_score"]=score
    return MacroRegime(score,state,details)
