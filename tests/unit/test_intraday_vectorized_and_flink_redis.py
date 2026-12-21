"""Unit tests for Intraday Vectorized Candle Indicators and Flink-Redis Online Feature Store."""

import numpy as np
import pandas as pd
import pytest

from quant_edai.serving.dashboard.dashboard_service import compute_intraday_candle_indicators
from quant_edai.quant.alpha_serving import AlphaSignalServer
from quant_edai.quant.paper_db import PaperDatabase
from quant_edai.processing.flink.streaming_job import FlinkStreamingJob
from quant_edai.ml.feast.feast_manager import FeastFeatureStoreManager


def test_compute_intraday_candle_indicators_dynamic_and_zero_lookahead():
    """Verify 1m candle indicator calculation produces dynamic values with zero look-ahead bias."""
    # Generate realistic 1-minute price sequence (100 bars)
    np.random.seed(42)
    timestamps = pd.date_range("2024-03-15 09:30:00", periods=100, freq="1min", tz="UTC")
    returns = np.random.normal(0.0005, 0.002, size=100)
    prices = 150.0 * np.exp(np.cumsum(returns))
    
    df = pd.DataFrame({
        "timestamp": timestamps,
        "ticker_symbol": "NVDA",
        "open_price": prices - 0.1,
        "high_price": prices + 0.3,
        "low_price": prices - 0.3,
        "close_price": prices,
        "volume": np.random.uniform(1000, 5000, size=100),
        "vwap": prices,
    })

    # Compute on the full sequence
    indicators_full = compute_intraday_candle_indicators(df)

    # 1. Verification: Indicators must not be constant
    rsi_vals = indicators_full["rsi_14"].dropna().values
    assert len(np.unique(np.round(rsi_vals, 2))) > 10, "RSI must vary dynamically across bars"
    
    macd_vals = indicators_full["macd_histogram"].dropna().values
    assert len(np.unique(np.round(macd_vals, 4))) > 10, "MACD histogram must vary dynamically"

    sma_ratio_vals = indicators_full["sma_ratio_20_50"].dropna().values
    assert len(np.unique(np.round(sma_ratio_vals, 4))) > 10, "SMA ratio must vary dynamically"

    # 2. Strict Zero Look-Ahead Verification:
    # Indicators computed on first 50 bars must EXACTLY match the first 50 bars computed on the full 100-bar series
    indicators_half = compute_intraday_candle_indicators(df.iloc[:50])

    for col in ["rsi_14", "sma_20", "sma_ratio_20_50", "macd_12_26", "macd_signal_9", "macd_histogram"]:
        val_full = indicators_full[col].iloc[:50].fillna(0.0).values
        val_half = indicators_half[col].fillna(0.0).values
        np.testing.assert_allclose(
            val_full,
            val_half,
            rtol=1e-5,
            atol=1e-5,
            err_msg=f"Zero look-ahead violated for column {col}",
        )


def test_ensemble_weights_govern_signal_execution():
    """Verify that ensemble weights from PM actually control combined Z-score and order execution."""
    db = PaperDatabase(sqlite_path=":memory:")
    db.init_db(reset=True)
    server = AlphaSignalServer(db=db)

    # Register two distinct alphas with known behavior
    # Alpha 1: Momentum
    db.upsert_alpha({
        "alpha_id": "alpha_test_mom",
        "version": "v1.0.0",
        "alpha_type": "INTRADAY",
        "status": "PROMOTED_ACTIVE",
        "description": "Momentum Test",
        "config_json": {"strategy": "momentum_z", "lookback": 5, "entry_z": 1.5, "exit_z": 0.5},
        "model_version": "v1",
        "dataset_id": "ds_test",
        "feature_source": "test",
    })
    # Alpha 2: RSI Mean Reversion
    db.upsert_alpha({
        "alpha_id": "alpha_test_rsi",
        "version": "v1.0.0",
        "alpha_type": "INTRADAY",
        "status": "PROMOTED_ACTIVE",
        "description": "RSI MR Test",
        "config_json": {"strategy": "rsi_mr", "entry_z": 1.5, "exit_z": 0.5},
        "model_version": "v1",
        "dataset_id": "ds_test",
        "feature_source": "test",
    })

    alpha_ids = ["alpha_test_mom", "alpha_test_rsi"]
    rolling_buffers = {
        "mom": {"NVDA": [100.0, 102.0, 104.0, 106.0, 108.0]},  # Upward momentum -> High positive Z
    }
    features = {
        "rsi_14": 85.0,  # Overbought RSI -> Negative Z (mean reversion)
    }

    # Run 1: Equal weights (0.50, 0.50)
    sig_equal = server.get_intraday_signal(
        ticker="NVDA",
        bar_price=108.0,
        bar_timestamp="2024-03-15T10:30:00Z",
        rolling_buffers=rolling_buffers,
        features=features,
        alpha_ids=alpha_ids,
        alpha_weights={"alpha_test_mom": 0.50, "alpha_test_rsi": 0.50},
    )

    # Run 2: Heavy Momentum weight (0.90 mom, 0.10 rsi)
    sig_mom_heavy = server.get_intraday_signal(
        ticker="NVDA",
        bar_price=108.0,
        bar_timestamp="2024-03-15T10:30:00Z",
        rolling_buffers=rolling_buffers,
        features=features,
        alpha_ids=alpha_ids,
        alpha_weights={"alpha_test_mom": 0.90, "alpha_test_rsi": 0.10},
    )

    # Run 3: Heavy RSI Mean Reversion weight (0.10 mom, 0.90 rsi)
    sig_rsi_heavy = server.get_intraday_signal(
        ticker="NVDA",
        bar_price=108.0,
        bar_timestamp="2024-03-15T10:30:00Z",
        rolling_buffers=rolling_buffers,
        features=features,
        alpha_ids=alpha_ids,
        alpha_weights={"alpha_test_mom": 0.10, "alpha_test_rsi": 0.90},
    )

    # Ensure PM weights actually altered the combined z-score
    assert sig_mom_heavy.z_score != sig_rsi_heavy.z_score
    assert sig_mom_heavy.z_score > sig_equal.z_score > sig_rsi_heavy.z_score, (
        f"Momentum heavy ({sig_mom_heavy.z_score}) must be greater than equal ({sig_equal.z_score}) "
        f"and greater than RSI heavy ({sig_rsi_heavy.z_score})"
    )


def test_flink_sliding_window_sinks_to_redis_and_feast():
    """Verify Flink streaming features sink to Redis Online Store and are retrievable via FeastManager."""
    flink = FlinkStreamingJob()
    feast = FeastFeatureStoreManager(allow_local_fallback=True)

    # Create 5m sliding window features for NVDA and AAPL
    df_sliding_5m = pd.DataFrame([
        {
            "ticker_symbol": "NVDA",
            "window_start": "2024-03-15 09:30:00",
            "window_end": "2024-03-15 09:35:00",
            "rolling_vwap_5m": 125.40,
            "rolling_volatility_5m": 0.015,
            "intraday_vwap_spread": 0.0032,
            "close_price": 125.80,
            "rsi_14": 62.5,
        },
        {
            "ticker_symbol": "AAPL",
            "window_start": "2024-03-15 09:30:00",
            "window_end": "2024-03-15 09:35:00",
            "rolling_vwap_5m": 178.10,
            "rolling_volatility_5m": 0.008,
            "intraday_vwap_spread": -0.0015,
            "close_price": 177.85,
            "rsi_14": 45.2,
        },
    ])

    # Sink features to Redis and feast local store
    sink_count = flink.sink_features_to_redis(
        df_sliding_5m=df_sliding_5m,
        feast_manager=feast,
    )

    assert sink_count == 2

    # Retrieve via FeastManager with sub-10ms SLA
    res_nvda = feast.get_online_feature_record("NVDA")
    assert res_nvda is not None
    assert float(res_nvda["rolling_vwap_5m"]) == pytest.approx(125.40)
    assert float(res_nvda["intraday_vwap_spread"]) == pytest.approx(0.0032)

    res_batch = feast.get_online_features([{"ticker_symbol": "NVDA"}, {"ticker_symbol": "AAPL"}])
    assert res_batch["sub_10ms_sla_met"] is True
    assert len(res_batch["records"]) == 2
