"""Unit tests for Feast Streaming Feature Consumer (market.features.5m -> Feast) & FeatureView schema sync (#8)."""

from pathlib import Path
import pytest

from quant_edai.ml.feast.feature_views import (
    fv_streaming_market_features_5m,
    fv_ticker_technical_indicators,
)
from quant_edai.ml.feast.feast_manager import FeastFeatureStoreManager
from quant_edai.ml.feast.stream_feature_consumer import (
    FeastStreamFeatureConsumer,
    normalize_stream_feature_event,
)


def test_feature_view_schema_matches_feast_manager_streaming_columns():
    """fv_ticker_technical_indicators must contain all columns in FeastFeatureStoreManager.FEATURE_COLUMNS."""
    fv_fields = {f.name for f in fv_ticker_technical_indicators.schema}
    for col in FeastFeatureStoreManager.FEATURE_COLUMNS:
        assert col in fv_fields, f"FeatureView missing column '{col}'"

    stream_fields = {f.name for f in fv_streaming_market_features_5m.schema}
    for col in ("close_price", "rolling_vwap_5m", "rolling_volatility_5m", "intraday_vwap_spread"):
        assert col in stream_fields


def test_normalize_stream_feature_event_maps_pyflink_fields():
    """PyFlink market.features.5m records normalize cleanly into Feast streaming schema."""
    raw = {
        "dataset_id": "ds_canonical_4y_pilot",
        "ticker_symbol": "aapl",
        "window_start": "2026-10-30T14:25:00Z",
        "window_end": "2026-10-30T14:30:00Z",
        "close_price": 225.50,
        "rolling_vwap": 225.00,
        "rolling_volatility": 0.0123,
        "rolling_volume": 15000,
        "rolling_trade_count": 42,
    }
    rec = normalize_stream_feature_event(raw)
    assert rec is not None
    assert rec["ticker_symbol"] == "AAPL"
    assert rec["rolling_vwap_5m"] == 225.0
    assert rec["rolling_volatility_5m"] == 0.0123
    assert rec["intraday_vwap_spread"] == pytest.approx((225.5 - 225.0) / 225.0, rel=1e-4)
    assert rec["rolling_volume_5m"] == 15000
    assert rec["rolling_trade_count_5m"] == 42

    # Control / flush markers are filtered out
    assert normalize_stream_feature_event({"ticker_symbol": "CONTROL", "rolling_vwap": 1.0}) is None
    assert normalize_stream_feature_event({"ticker_symbol": "WATERMARK_FLUSH", "rolling_vwap": 1.0}) is None


def test_stream_consumer_fails_closed_when_redis_unreachable(tmp_path: Path):
    """Consumer must fail closed (ConnectionError) when Redis is down so Kafka offsets are not committed."""
    unreachable_mgr = FeastFeatureStoreManager(
        redis_host="127.0.0.1",
        redis_port=1,
        socket_timeout=0.1,
    )
    consumer = FeastStreamFeatureConsumer(
        feast_manager=unreachable_mgr,
        offline_parquet_path=tmp_path / "stream_offline.parquet",
    )
    with pytest.raises(ConnectionError, match="Redis online store unreachable"):
        consumer.push_batch([{
            "ticker_symbol": "NVDA",
            "window_end": "2026-10-30T14:30:00Z",
            "close_price": 140.0,
            "rolling_vwap": 139.5,
            "rolling_volatility": 0.02,
            "rolling_volume": 5000,
            "rolling_trade_count": 10,
        }])
    assert not (tmp_path / "stream_offline.parquet").exists()
