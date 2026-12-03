import math

import pandas as pd
import pytest

from druck.engine import run_once

INDEX = pd.date_range("2024-01-01", periods=320, freq="D")


def _cfg() -> dict:
    """config.yaml-like setup: the investable universe lacks the macro inputs."""
    return {
        "data": {"lookback_years": 3, "price_provider": "auto", "cache_csv": True, "cache_dir": ".cache"},
        "backtest": {"benchmark_ticker": "SPY"},
        "universe": {
            "kr": {"auto_generate": False, "tickers": ["069500.KS", "130730.KS"]},
            "us": {"tickers": ["SPY", "SMH", "TLT"], "factor_tickers": [], "sector_tickers": [], "country_tickers": []},
        },
        "selection": {
            "top_n_risk_on": 2,
            "top_n_risk_off": 2,
            "max_weight": 1.0,
            "score_weights": {
                "momentum": 0.30,
                "trend": 0.18,
                "persistence": 0.12,
                "recovery": 0.12,
                "downside_efficiency": 0.12,
                "relative_strength": 0.16,
                "vol_penalty": 0.10,
                "dd_penalty": 0.10,
            },
            "regime_sleeve_rotation": {"enabled": False},
        },
        "macro_filter": {
            "thresholds": {
                "risk_on_score_min": 0.55,
                "risk_off_score_max": 0.45,
                "kr": {"benchmark_ticker": "069500.KS", "cash_ticker": "130730.KS"},
            },
            "components": {
                "spy_trend_weight": 0.3,
                "usd_mom_weight": 0.15,
                "credit_weight": 0.2,
                "vix_weight": 0.2,
                "rates_weight": 0.15,
                "kr_trend_weight": 0.0,
                "kr_relative_weight": 0.0,
            },
            "data_tickers": {"usd": "UUP", "credit_hyg": "HYG", "credit_ief": "IEF", "vix": "^VIX", "rates": "TLT"},
        },
        "risk_cut": {
            "enabled": True,
            "rules": {"below_200sma_cut": True, "trailing_dd_cut": -0.12, "hard_stop_cut": -0.18},
            "action": {"cut_to_cash": True, "cash_us": "TLT", "cash_kr": "130730.KS"},
        },
        "strategy_halt": {"enabled": False},
    }


def _universe():
    return type("U", (), {"kr": ["069500.KS", "130730.KS"], "us": ["SPY", "SMH", "TLT"]})()


def _frames():
    # KR calendar deliberately differs from the US calendar (holiday gaps).
    kr_index = INDEX.delete(range(5, len(INDEX), 7))
    universe = pd.DataFrame(
        {
            "SPY": pd.Series([100 + i * 0.40 for i in range(len(INDEX))], index=INDEX),
            "SMH": pd.Series([100 + i * 0.30 for i in range(len(INDEX))], index=INDEX),
            "TLT": pd.Series([100 + i * 0.03 for i in range(len(INDEX))], index=INDEX),
            "069500.KS": pd.Series([100 + i * 0.22 for i in range(len(kr_index))], index=kr_index),
            "130730.KS": pd.Series([100 + i * 0.01 for i in range(len(kr_index))], index=kr_index),
        }
    )
    macro = pd.DataFrame(
        {
            "UUP": pd.Series([100 - i * 0.02 for i in range(len(INDEX))], index=INDEX),
            "HYG": pd.Series([100 + i * 0.10 for i in range(len(INDEX))], index=INDEX),
            "IEF": pd.Series([100 + i * 0.03 for i in range(len(INDEX))], index=INDEX),
            "^VIX": pd.Series([15 + (i % 3) * 0.1 for i in range(len(INDEX))], index=INDEX),
        }
    )
    return universe, macro


def _install_stubs(monkeypatch, frames, requested=None, fail_for=None):
    universe, macro = frames
    everything = pd.concat([universe, macro], axis=1)

    def fake_fetch_prices(tickers, start, end, prefer="auto", cache_dir=None, use_cache=True):
        tickers = list(tickers)
        if requested is not None:
            requested.append(tickers)
        if fail_for and any(t in fail_for for t in tickers):
            raise RuntimeError("provider unavailable")
        return everything[[t for t in tickers if t in everything.columns]]

    monkeypatch.setattr("druck.engine.make_universe", lambda cfg: _universe())
    monkeypatch.setattr("druck.engine.fetch_prices", fake_fetch_prices)
    monkeypatch.setattr("druck.engine.save_report", lambda out_dir, selection, regime_details, cuts: "output/report_test.md")
    monkeypatch.setattr("druck.engine.send_telegram", lambda cfg, msg: None)


def test_run_once_fetches_macro_inputs_missing_from_universe(monkeypatch):
    frames = _frames()
    requested = []
    _install_stubs(monkeypatch, frames, requested=requested)

    result = run_once(_cfg(), do_trade=False)

    details = result["regime"].details
    for component in (
        "spy_trend",
        "usd_component",
        "credit_component",
        "vix_component",
        "rates_component",
        "kr_trend_component",
        "kr_relative_component",
    ):
        assert component in details
        assert not math.isnan(details[component]), f"{component} must be computed from fetched macro data"

    assert {"UUP", "HYG", "IEF", "^VIX"} <= set(requested[-1])
    # macro-only tickers must not become investable candidates
    assert "UUP" not in result["scores"].index
    assert "HYG" not in result["scores"].index
    assert "^VIX" not in result["scores"].index


def test_run_once_keeps_relative_strength_for_cross_market_assets(monkeypatch):
    _install_stubs(monkeypatch, _frames())

    result = run_once(_cfg(), do_trade=False)

    rs = result["scores"]["relative_strength_6m"]
    assert rs.notna().all(), f"cross-market relative strength must not be NaN: {rs.to_dict()}"


def test_run_once_tolerates_macro_fetch_failure(monkeypatch):
    _install_stubs(monkeypatch, _frames(), fail_for={"UUP"})

    result = run_once(_cfg(), do_trade=False)

    assert not result["scores"].empty
    assert result["target_weights"].sum() == pytest.approx(1.0)
