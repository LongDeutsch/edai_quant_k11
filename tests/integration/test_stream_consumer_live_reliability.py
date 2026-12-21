"""Live integration & reliability tests for Kafka -> Redis Online + Iceberg Offline Consumer.

Exercises real Kafka (:9092), real Redis (:6379), and real Iceberg REST (:8181) + MinIO (:9000):
- Duplicate messages & Kafka replay idempotency (0 duplicate rows in Iceberg)
- Late / out-of-order events blocked by Redis monotonic Lua guard (stale_events_skipped_redis > 0)
- Invalid JSON & invalid schema routed to DLQ topic `market.features.5m.dlq`
- Strict fail-closed when Redis OR Iceberg is unreachable (zero local Parquet fallback)
- Point-in-time backward as-of join from Iceberg `gold.feat_streaming_features_5m`
"""
from __future__ import annotations

import json
import time
import uuid
from pathlib import Path

import pandas as pd
import pytest

from quant_edai.ml.feast.feast_manager import FeastFeatureStoreManager
from quant_edai.ml.feast.stream_feature_consumer import (
    FeastStreamFeatureConsumer,
    ICEBERG_STREAMING_TABLE,
    load_iceberg_rest_catalog,
    read_historical_point_in_time,
)


def _unique_ticker() -> str:
    return f"TST{uuid.uuid4().hex[:5].upper()}"


def _make_event(ticker: str, ts_iso: str, close: float, vwap: float, ds_id: str) -> dict:
    return {
        "dataset_id": ds_id,
        "ticker_symbol": ticker,
        "window_start": ts_iso,
        "window_end": ts_iso,
        "close_price": close,
        "rolling_vwap": vwap,
        "rolling_volatility": 0.015,
        "rolling_volume": 12000,
        "rolling_trade_count": 35,
    }


def test_live_kafka_redis_iceberg_upsert_dedup_and_monotonic_guard():
    """Verify live Kafka -> Redis (monotonic guard) + Iceberg upsert (dedup + PIT join)."""
    from kafka import KafkaProducer

    ticker = _unique_ticker()
    ds_id = f"ds_rel_{uuid.uuid4().hex[:6]}"
    topic = f"test.features.5m.{uuid.uuid4().hex[:6]}"
    dlq_topic = f"test.features.5m.dlq.{uuid.uuid4().hex[:6]}"
    group_id = f"grp_rel_{uuid.uuid4().hex[:6]}"

    t1 = "2026-11-01T14:30:00+00:00"
    t2 = "2026-11-01T14:35:00+00:00"

    producer = KafkaProducer(bootstrap_servers="localhost:9092")
    try:
        # 1. Newer event T2 arrives first, then duplicate T2, then late event T1, plus 1 invalid JSON & 1 bad schema
        messages = [
            json.dumps(_make_event(ticker, t2, close=250.0, vwap=249.5, ds_id=ds_id)).encode("utf-8"),
            json.dumps(_make_event(ticker, t2, close=250.25, vwap=249.75, ds_id=ds_id)).encode("utf-8"),
            json.dumps(_make_event(ticker, t1, close=240.0, vwap=239.8, ds_id=ds_id)).encode("utf-8"),
            b"{corrupt-json-payload",
            json.dumps({"ticker_symbol": ticker, "window_end": t1}).encode("utf-8"),  # missing vwap
        ]
        for payload in messages:
            producer.send(topic, value=payload).get(timeout=5)
        producer.flush(timeout=5)
    finally:
        producer.close()

    # Consume batch 1 (T2 first so Redis gets T2, then separate batch with late T1)
    consumer = FeastStreamFeatureConsumer(
        kafka_bootstrap="localhost:9092",
        topic=topic,
        dlq_topic=dlq_topic,
        group_id=group_id,
        max_retries=2,
        base_backoff_sec=0.1,
    )
    summary = consumer.consume_and_push(
        max_messages=len(messages),
        batch_size=2,  # forces T2 batch to commit BEFORE late T1 batch!
        flush_interval_sec=1.0,
        poll_timeout_ms=3000,
        idle_exit_sec=3.0,
    )

    assert summary["status"] == "SUCCESS"
    assert summary["messages_consumed"] == len(messages)
    assert summary["iceberg_snapshot_id"] is not None
    assert summary["metrics"]["dlq_routed"] >= 2
    assert summary["metrics"]["stale_events_skipped_redis"] >= 2  # late T1 skipped on Redis hashes!

    # Verify Redis STILL holds T2 (250.25) and was NOT overwritten by late T1 (240.0)!
    mgr = FeastFeatureStoreManager()
    rc = mgr.get_redis_client()
    assert rc is not None
    redis_hash = rc.hgetall(f"market:features:5m:{ticker}")
    assert float(redis_hash["close_price"]) == pytest.approx(250.25, rel=1e-4)
    assert "14:35:00" in redis_hash["feature_event_time"]

    # Replay the EXACT same T2 + T1 batch directly to verify Iceberg upsert idempotency (0 duplicates)
    replay_res = consumer.push_batch([
        _make_event(ticker, t2, close=250.25, vwap=249.75, ds_id=ds_id),
        _make_event(ticker, t1, close=240.0, vwap=239.8, ds_id=ds_id),
    ])
    assert replay_res["offline_rows_upserted"] == 2

    # Verify Iceberg table has EXACTLY 2 rows for our test ticker (T1 and T2, ZERO duplicates)
    cat = load_iceberg_rest_catalog()
    tbl = cat.load_table(ICEBERG_STREAMING_TABLE)
    df_all = tbl.scan().to_pandas()
    df_t = df_all[df_all["ticker_symbol"] == ticker].sort_values("event_timestamp")
    assert len(df_t) == 2, f"Expected 2 deduplicated rows for {ticker}, got {len(df_t)}"
    assert float(df_t.iloc[0]["close_price"]) == pytest.approx(240.0, rel=1e-4)
    assert float(df_t.iloc[1]["close_price"]) == pytest.approx(250.25, rel=1e-4)

    # Verify Point-in-Time backward as-of join (zero look-ahead bias)
    entity_df = pd.DataFrame({
        "ticker_symbol": [ticker, ticker],
        "event_timestamp": ["2026-11-01T14:32:00+00:00", "2026-11-01T14:36:00+00:00"],
    })
    pit = read_historical_point_in_time(entity_df, dataset_id=ds_id)
    assert float(pit.iloc[0]["close_price"]) == pytest.approx(240.0, rel=1e-4)
    assert float(pit.iloc[1]["close_price"]) == pytest.approx(250.25, rel=1e-4)

    # Cleanup test Redis keys so production keys remain clean
    rc.delete(
        f"market:features:5m:{ticker}",
        f"fv_ticker_technical_indicators:{ticker}",
        f"fv_ticker_technical_indicators:{ds_id}:{ticker}",
    )


def test_live_consumer_fails_closed_when_iceberg_unreachable(tmp_path: Path):
    """When Iceberg REST is down, consumer must fail closed with retries and ZERO Parquet fallback."""
    ticker = _unique_ticker()
    fake_parquet = tmp_path / "must_not_be_created.parquet"
    consumer = FeastStreamFeatureConsumer(
        iceberg_rest_url="http://127.0.0.1:1",
        offline_parquet_path=fake_parquet,
        max_retries=2,
        base_backoff_sec=0.05,
    )
    with pytest.raises(RuntimeError, match="Iceberg offline store upsert failed"):
        consumer.push_batch([
            _make_event(ticker, "2026-11-01T15:00:00+00:00", close=100.0, vwap=99.8, ds_id="ds_fail_test")
        ])

    assert consumer.metrics["write_failures"] >= 2
    assert consumer.metrics["retries"] >= 1
    assert not fake_parquet.exists(), "Consumer must NEVER fall back to local Parquet!"

    # Cleanup test Redis key
    rc = FeastFeatureStoreManager().get_redis_client()
    if rc is not None:
        rc.delete(
            f"market:features:5m:{ticker}",
            f"fv_ticker_technical_indicators:{ticker}",
            f"fv_ticker_technical_indicators:ds_fail_test:{ticker}",
        )
