"""Unit tests for Strict Gold Quality Gates & Pipeline Locking (Rubric M1 Phase 3)."""

from pathlib import Path
import pandas as pd
import pytest

from quant_edai.orchestration.airflow_trigger import _ensure_dags_on_path

_ensure_dags_on_path()
from dag_dp2_silver_gold import task_quality_gate_gold
from dag_dp3_features import task_calculate_features, task_quality_gate_features


def test_dp2_quality_gate_fails_when_gold_daily_missing(tmp_path: Path):
    """Quality gate must fail immediately if gold_market_bars_daily is missing, ignoring silver/bronze."""
    # Create silver and bronze data to ensure no fallback happens
    stg_dir = tmp_path / "stg_market_ohlcv"
    stg_dir.mkdir(parents=True)
    pd.DataFrame({"ticker_symbol": ["AAPL"], "trade_date": ["2026-05-01"]}).to_parquet(stg_dir / "part.parquet")

    # Create 1m bars
    gold_1m_dir = tmp_path / "gold_market_bars_1m"
    gold_1m_dir.mkdir(parents=True)
    pd.DataFrame({
        "ticker_symbol": ["AAPL"],
        "split_id": ["TRADING"],
        "bar_timestamp": ["2026-05-01T09:30:00Z"],
        "close_price": [150.0],
    }).to_parquet(gold_1m_dir / "part.parquet")

    kwargs = {"dag_run": type("DagRun", (), {"conf": {"OUT_DIR": str(tmp_path)}})()}

    with pytest.raises(FileNotFoundError, match="missing gold_market_bars_daily"):
        task_quality_gate_gold(**kwargs)


def test_dp2_quality_gate_fails_when_gold_1m_missing(tmp_path: Path):
    """Quality gate must fail if gold_market_bars_1m is missing, even if daily bars exist."""
    gold_daily_dir = tmp_path / "gold_market_bars_daily"
    gold_daily_dir.mkdir(parents=True)
    pd.DataFrame({
        "ticker_symbol": ["AAPL"],
        "trade_date": ["2026-05-01"],
        "open_price": [150.0],
        "high_price": [155.0],
        "low_price": [149.0],
        "close_price": [152.0],
        "volume": [1000],
        "exchange": ["NASDAQ"],
    }).to_parquet(gold_daily_dir / "part.parquet")

    kwargs = {"dag_run": type("DagRun", (), {"conf": {"OUT_DIR": str(tmp_path)}})()}

    with pytest.raises(FileNotFoundError, match="missing gold_market_bars_1m"):
        task_quality_gate_gold(**kwargs)


def test_dp2_quality_gate_fails_when_gold_1m_missing_split_id(tmp_path: Path):
    """Quality gate must fail if gold_market_bars_1m does not have split_id column."""
    gold_daily_dir = tmp_path / "gold_market_bars_daily"
    gold_daily_dir.mkdir(parents=True)
    pd.DataFrame({
        "ticker_symbol": ["AAPL"],
        "trade_date": ["2026-05-01"],
        "open_price": [150.0],
        "high_price": [155.0],
        "low_price": [149.0],
        "close_price": [152.0],
        "volume": [1000],
        "exchange": ["NASDAQ"],
    }).to_parquet(gold_daily_dir / "part.parquet")

    # 1m bars without split_id
    gold_1m_dir = tmp_path / "gold_market_bars_1m"
    gold_1m_dir.mkdir(parents=True)
    pd.DataFrame({
        "ticker_symbol": ["AAPL"],
        "bar_timestamp": ["2026-05-01T09:30:00Z"],
        "close_price": [150.0],
    }).to_parquet(gold_1m_dir / "part.parquet")

    kwargs = {"dag_run": type("DagRun", (), {"conf": {"OUT_DIR": str(tmp_path)}})()}

    with pytest.raises(ValueError, match="missing required column 'split_id'"):
        task_quality_gate_gold(**kwargs)


def test_dp2_quality_gate_succeeds_with_both_valid_gold_datasets(tmp_path: Path):
    """Quality gate succeeds when daily passes GX and 1m has rows and split_id."""
    gold_daily_dir = tmp_path / "gold_market_bars_daily"
    gold_daily_dir.mkdir(parents=True)
    pd.DataFrame({
        "ticker_symbol": ["AAPL", "NVDA"],
        "trade_date": ["2026-05-01", "2026-05-01"],
        "open_price": [150.0, 100.0],
        "high_price": [155.0, 105.0],
        "low_price": [149.0, 99.0],
        "close_price": [152.0, 102.0],
        "volume": [1000, 2000],
        "exchange": ["NASDAQ", "NASDAQ"],
    }).to_parquet(gold_daily_dir / "part.parquet")

    gold_1m_dir = tmp_path / "gold_market_bars_1m"
    gold_1m_dir.mkdir(parents=True)
    pd.DataFrame({
        "ticker_symbol": ["AAPL", "NVDA"],
        "split_id": ["TRADING", "TRADING"],
        "bar_timestamp": ["2026-05-01T09:30:00Z", "2026-05-01T09:30:00Z"],
        "open_price": [150.0, 100.0],
        "high_price": [155.0, 105.0],
        "low_price": [149.0, 99.0],
        "close_price": [152.0, 102.0],
        "volume": [1000, 2000],
    }).to_parquet(gold_1m_dir / "part.parquet")

    kwargs = {"dag_run": type("DagRun", (), {"conf": {"OUT_DIR": str(tmp_path)}})()}
    res = task_quality_gate_gold(**kwargs)

    assert res["success"] is True
    assert res["gold_1m_bars_count"] == 2
    assert res["gold_1m_has_split_id"] is True
    assert res["gold_daily_bars_count"] == 2


def test_dp3_feature_calc_fails_when_gold_daily_missing(tmp_path: Path):
    """DP3 must fail if gold_market_bars_daily is missing, refusing fallback to silver/bronze."""
    # Put silver and bronze files in place
    stg_dir = tmp_path / "stg_market_ohlcv"
    stg_dir.mkdir(parents=True)
    pd.DataFrame({"ticker_symbol": ["AAPL"], "trade_date": ["2026-05-01"]}).to_parquet(stg_dir / "part.parquet")
    raw_dir = tmp_path / "raw_market_ohlcv"
    raw_dir.mkdir(parents=True)
    pd.DataFrame({"ticker_symbol": ["AAPL"], "trade_date": ["2026-05-01"]}).to_parquet(raw_dir / "part.parquet")

    kwargs = {"dag_run": type("DagRun", (), {"conf": {"OUT_DIR": str(tmp_path)}})()}

    with pytest.raises(FileNotFoundError, match="missing gold_market_bars_daily"):
        task_calculate_features(**kwargs)


def test_dp3_quality_gate_fails_when_feature_file_missing(tmp_path: Path):
    """DP3 quality gate must fail if the run's feature file is missing, refusing legacy evidence fallback."""
    kwargs = {"dag_run": type("DagRun", (), {"conf": {"OUT_DIR": str(tmp_path)}})()}

    with pytest.raises(FileNotFoundError, match="missing features file"):
        task_quality_gate_features(**kwargs)
