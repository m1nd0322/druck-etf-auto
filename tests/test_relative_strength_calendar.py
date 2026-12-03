import math

import pandas as pd

from druck.features import relative_strength_vs_benchmark

WINDOW = 126


def _offset_calendar_pair(periods: int = 200, drop_stride: int = 9):
    """Asset (KR) trades every weekday; benchmark (US) misses some of those days."""
    asset_index = pd.bdate_range("2025-01-01", periods=periods)
    dropped = set(range(4, periods, drop_stride))
    benchmark_positions = [i for i in range(periods) if i not in dropped]
    asset = pd.Series([100.0 * (1.001 ** i) for i in range(periods)], index=asset_index)
    benchmark = pd.Series(
        [100.0 * (1.0005 ** i) for i in benchmark_positions],
        index=asset_index[benchmark_positions],
    )
    return asset, benchmark


def _benchmark_carried_forward(asset: pd.Series, benchmark: pd.Series) -> pd.Series:
    """Documented alignment rule: last known close carried over short holiday gaps."""
    union = benchmark.index.union(asset.index)
    filled = benchmark.reindex(union).sort_index().ffill(limit=12).reindex(asset.index)
    return filled


def _expected_relative_strength(asset: pd.Series, benchmark: pd.Series) -> float:
    p = asset.iloc[-(WINDOW + 1):]
    b = _benchmark_carried_forward(asset, benchmark).reindex(p.index)
    return float((p.iloc[-1] / p.iloc[0] - 1.0) - (b.iloc[-1] / b.iloc[0] - 1.0))


def test_relative_strength_vs_benchmark_survives_offset_trading_calendars():
    asset, benchmark = _offset_calendar_pair()

    rs = relative_strength_vs_benchmark(asset, benchmark, WINDOW)

    assert not math.isnan(rs), "benchmark holiday gaps must not turn the 6m relative return into NaN"
    assert math.isclose(rs, _expected_relative_strength(asset, benchmark), abs_tol=1e-9)
    assert rs > 0


def test_relative_strength_vs_benchmark_matches_same_calendar_result():
    asset, benchmark = _offset_calendar_pair(periods=180, drop_stride=4)
    aligned_benchmark = _benchmark_carried_forward(asset, benchmark)

    offset = relative_strength_vs_benchmark(asset, benchmark, WINDOW)
    same_calendar = relative_strength_vs_benchmark(asset, aligned_benchmark, WINDOW)

    assert not math.isnan(offset)
    assert math.isclose(offset, same_calendar, rel_tol=1e-9)


def test_relative_strength_is_nan_without_benchmark_coverage():
    asset_index = pd.bdate_range("2025-01-01", periods=200)
    asset = pd.Series([100.0 + i for i in range(200)], index=asset_index)
    benchmark = pd.Series([100.0, 101.0], index=pd.to_datetime(["2019-01-02", "2019-01-03"]))

    assert math.isnan(relative_strength_vs_benchmark(asset, benchmark, WINDOW))


def test_relative_strength_is_nan_when_benchmark_is_missing():
    asset = pd.Series([100.0 + i for i in range(200)])

    assert math.isnan(relative_strength_vs_benchmark(asset, None, WINDOW))
