"""DP4 loads TRADING 1-minute bars and leaves their version unchanged."""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest

from quant_edai.serving.clickhouse_sync import (
    TradingBarsMissing,
    align_to_schema,
    keep_trading_intraday_bars,
    sync_clickhouse_gold,
)


def _bars() -> pd.DataFrame:
    return pd.DataFrame({
        "ticker_symbol": ["AAPL", "AAPL", "AAPL"],
        "event_timestamp": [
            "2025-01-02T14:30:00Z",
            "2026-03-02T14:30:00Z",
            "2026-05-04T13:30:00Z",
        ],
        "open_price": [1.0, 2.0, 3.0],
        "high_price": [1.0, 2.0, 3.0],
        "low_price": [1.0, 2.0, 3.0],
        "close_price": [1.0, 2.0, 3.0],
        "volume": [10, 10, 10],
        "split_id": ["IS", "OOS", "TRADING"],
        "version": [4, 4, 3],
    })


def test_trading_filter_keeps_source_version_and_drops_other_splits():
    aligned, report = align_to_schema(_bars(), "market_intraday_bars", "ds_replay")
    kept = keep_trading_intraday_bars(aligned, report)
    assert list(kept["split_id"]) == ["TRADING"]
    assert int(kept["version"].iloc[0]) == 3
    assert report["rows_excluded_non_trading"] == 2


def test_missing_version_is_one_and_not_incremented():
    frame = _bars().drop(columns=["version"])
    aligned, _report = align_to_schema(frame, "market_intraday_bars", "ds_replay")
    kept = keep_trading_intraday_bars(aligned, {})
    assert int(kept["version"].iloc[0]) == 1


def test_empty_trading_split_refuses_to_sync(tmp_path: Path):
    root = tmp_path / "lake"
    bars = root / "runs" / "ds_replay" / "gold_market_bars_1m"
    bars.mkdir(parents=True)
    _bars().iloc[:2].drop(columns=["version"]).to_parquet(bars / "part.parquet", index=False)
    with pytest.raises(RuntimeError, match="no split_id='TRADING'"):
        sync_clickhouse_gold(
            source_dir=str(root),
            dataset_id="ds_replay",
            engine="sim",
            mode="smoke",
            tables=["market_intraday_bars"],
            out_file=str(tmp_path / "ev.json"),
        )


def test_dp4_requests_trading_intraday_bars():
    dag_dir = Path(__file__).resolve().parents[2] / "orchestration" / "dags"
    sys.path.insert(0, str(dag_dir))
    from dag_dp4_clickhouse_sync import HISTORICAL_TABLES
    import dag_dp4_clickhouse_sync as dag

    assert "market_intraday_bars" in HISTORICAL_TABLES
    source = Path(dag.__file__).read_text()
    assert "must NEVER sync market_intraday_bars" not in source
    with pytest.raises(TradingBarsMissing):
        keep_trading_intraday_bars(pd.DataFrame({"split_id": ["IS"]}), {})
