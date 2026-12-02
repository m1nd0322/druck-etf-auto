import pandas as pd

from druck.macro import compute_macro_regime, compute_rates_overlay, is_vix_spike, macro_data_tickers


def make_price_frame():
    idx = pd.date_range("2024-01-01", periods=320, freq="D")
    return pd.DataFrame({
        "SPY": pd.Series([100 + i * 0.5 for i in range(320)], index=idx),
        "UUP": pd.Series([100 - i * 0.02 for i in range(320)], index=idx),
        "HYG": pd.Series([100 + i * 0.15 for i in range(320)], index=idx),
        "IEF": pd.Series([100 + i * 0.03 for i in range(320)], index=idx),
        "TLT": pd.Series([100 + i * 0.04 for i in range(320)], index=idx),
        "^VIX": pd.Series([15 + (i % 3) * 0.1 for i in range(320)], index=idx),
    })


def test_is_vix_spike_detects_large_jump():
    idx = pd.date_range("2024-01-01", periods=40, freq="D")
    vix = [15.0] * 39 + [30.0]
    px = pd.DataFrame({"^VIX": pd.Series(vix, index=idx)})
    assert is_vix_spike(px) is True


def test_compute_macro_regime_returns_risk_on_for_supportive_inputs():
    px = make_price_frame()
    thresholds = {"risk_on_score_min": 0.55, "risk_off_score_max": 0.45}
    weights = {
        "spy_trend_weight": 0.30,
        "usd_mom_weight": 0.15,
        "credit_weight": 0.20,
        "vix_weight": 0.20,
        "rates_weight": 0.15,
    }
    regime = compute_macro_regime(px, thresholds, weights)
    assert regime.state == "RISK_ON"
    assert regime.risk_score >= 0.55


def test_compute_macro_regime_supports_kr_specific_components():
    px = make_price_frame()
    idx = px.index
    px["069500.KS"] = pd.Series([100 + i * 0.22 for i in range(len(idx))], index=idx)
    px["130730.KS"] = pd.Series([100 + i * 0.01 for i in range(len(idx))], index=idx)
    thresholds = {"risk_on_score_min": 0.55, "risk_off_score_max": 0.45}
    weights = {
        "spy_trend_weight": 0.25,
        "usd_mom_weight": 0.10,
        "credit_weight": 0.15,
        "vix_weight": 0.15,
        "rates_weight": 0.15,
        "kr_trend_weight": 0.10,
        "kr_relative_weight": 0.10,
    }
    thresholds["kr"] = {"benchmark_ticker": "069500.KS", "cash_ticker": "130730.KS"}
    regime = compute_macro_regime(px, thresholds, weights)
    assert regime.details["kr_trend_component"] >= 0.0
    assert regime.details["kr_relative_component"] >= 0.0
    assert regime.state == "RISK_ON"


def test_compute_rates_overlay_detects_falling_rate_support():
    px = make_price_frame()
    overlay = compute_rates_overlay(px, {"up_threshold": 0.02, "down_threshold": -0.02})
    assert overlay["direction"] == "falling"
    assert overlay["score"] > 0


def test_macro_data_tickers_cover_defaults_and_kr_pair():
    tickers = macro_data_tickers({
        "thresholds": {"kr": {"benchmark_ticker": "069500.KS", "cash_ticker": "130730.KS"}},
    })

    assert tickers["usd"] == "UUP"
    assert tickers["credit_hyg"] == "HYG"
    assert tickers["credit_ief"] == "IEF"
    assert tickers["vix"] == "^VIX"
    assert tickers["rates"] == "TLT"
    assert tickers["kr_benchmark"] == "069500.KS"
    assert tickers["kr_cash"] == "130730.KS"


def test_macro_data_tickers_accept_overrides():
    tickers = macro_data_tickers({"data_tickers": {"usd": "DXJ", "vix": "VIXY"}})

    assert tickers["usd"] == "DXJ"
    assert tickers["vix"] == "VIXY"
    assert tickers["credit_hyg"] == "HYG"


def test_compute_macro_regime_uses_configured_ticker_names():
    px = make_price_frame()
    px = px.rename(columns={"UUP": "DXJ", "HYG": "ANGL", "IEF": "SHY", "^VIX": "VIXY", "TLT": "GOVT"})
    thresholds = {"risk_on_score_min": 0.55, "risk_off_score_max": 0.45}
    weights = {
        "spy_trend_weight": 0.30,
        "usd_mom_weight": 0.15,
        "credit_weight": 0.20,
        "vix_weight": 0.20,
        "rates_weight": 0.15,
    }
    data_tickers = {"usd": "DXJ", "credit_hyg": "ANGL", "credit_ief": "SHY", "vix": "VIXY", "rates": "GOVT"}

    regime = compute_macro_regime(px, thresholds, weights, data_tickers=data_tickers)

    for key in ("usd_component", "credit_component", "vix_component", "rates_component"):
        assert regime.details[key] == regime.details[key]  # not NaN
    assert regime.state == "RISK_ON"


def test_is_vix_spike_supports_custom_ticker():
    idx = pd.date_range("2024-01-01", periods=40, freq="D")
    px = pd.DataFrame({"VIXY": pd.Series([15.0] * 39 + [30.0], index=idx)})

    assert is_vix_spike(px, ticker="VIXY") is True
    assert is_vix_spike(px) is False
