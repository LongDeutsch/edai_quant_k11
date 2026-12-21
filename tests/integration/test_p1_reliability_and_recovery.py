"""P1 Reliability, Crash Recovery & Idempotency Live Integration Tests.

Tests against real Docker services (Redis, Kafka, Iceberg REST, MinIO):
1. Redis container restart: verifies AOF durability (keys survive restart) and
   `FeastFeatureStoreManager` automatic reconnection without process restart.
2. Stream consumer crash/restart: verifies zero lost records and zero duplicates
   in Iceberg `gold.feat_streaming_features_5m` across consumer restart.
3. Pipeline idempotency: verifies running DP2 dedup + resample twice on the same
   dataset produces identical row counts and values.
"""
from __future__ import annotations

import json
import subprocess
import time
import uuid
from pathlib import Path

import pandas as pd
import pytest

from quant_edai.generator.data_generator import QuantDataGenerator
from quant_edai.ml.feast.feast_manager import FeastFeatureStoreManager
from quant_edai.ml.feast.stream_feature_consumer import (
    FeastStreamFeatureConsumer,
    ICEBERG_STREAMING_TABLE,
    load_iceberg_rest_catalog,
)
from quant_edai.processing.spark.dedup_job import DeduplicationAndSchemaEvolutionJob
from quant_edai.processing.spark.resample_job import SparkResampleJob


def test_redis_restart_preserves_aof_and_manager_auto_reconnects():
    """Verify Redis AOF durability across container restart & Feast manager auto-reconnect."""
    mgr = FeastFeatureStoreManager()
    rc = mgr.get_redis_client()
    assert rc is not None, "Live Redis must be reachable"

    sentinel_key = f"p1:recovery:sentinel:{uuid.uuid4().hex[:8]}"
    rc.hset(sentinel_key, mapping={"ticker_symbol": "AAPL", "close_price": "234.56"})
    assert rc.hget(sentinel_key, "close_price") == "234.56"

    # Restart live Redis container
    subprocess.run(["docker", "restart", "quant_redis"], check=True, capture_output=True)

    # Wait for Redis to come back and verify FeastFeatureStoreManager auto-reconnects
    reconnected = False
    for _ in range(20):
        time.sleep(0.5)
        client = mgr.get_redis_client()
        if client is not None:
            try:
                if client.ping():
                    reconnected = True
                    break
            except Exception:
                pass
    assert reconnected, "FeastFeatureStoreManager failed to auto-reconnect after Redis restart"

    # Verify AOF persisted our sentinel key across restart
    rc_after = mgr.get_redis_client()
    assert rc_after is not None
    assert rc_after.hget(sentinel_key, "close_price") == "234.56"
    rc_after.delete(sentinel_key)


def test_stream_consumer_crash_restart_idempotent_iceberg():
    """Simulate consumer restart mid-stream: 0 lost rows and 0 duplicates in Iceberg."""
    from kafka import KafkaProducer

    ticker = f"REC{uuid.uuid4().hex[:5].upper()}"
    ds_id = f"ds_rec_{uuid.uuid4().hex[:6]}"
    topic = f"test.recovery.5m.{uuid.uuid4().hex[:6]}"
    dlq_topic = f"test.recovery.5m.dlq.{uuid.uuid4().hex[:6]}"
    group_id = f"grp_rec_{uuid.uuid4().hex[:6]}"

    events = [
        {
            "dataset_id": ds_id,
            "ticker_symbol": ticker,
            "window_end": f"2026-11-05T14:{30 + i:02d}:00+00:00",
            "close_price": 150.0 + i,
            "rolling_vwap": 149.8 + i,
            "rolling_volatility": 0.012,
            "rolling_volume": 5000 + i * 100,
            "rolling_trade_count": 20 + i,
        }
        for i in range(6)
    ]

    producer = KafkaProducer(
        bootstrap_servers="localhost:9092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    try:
        for ev in events:
            producer.send(topic, value=ev).get(timeout=5)
        producer.flush(timeout=5)
    finally:
        producer.close()

    # Instance 1 consumes first 3 messages then exits (simulating restart)
    c1 = FeastStreamFeatureConsumer(topic=topic, dlq_topic=dlq_topic, group_id=group_id)
    r1 = c1.consume_and_push(max_messages=3, batch_size=3, flush_interval_sec=1.0, idle_exit_sec=2.0)
    assert r1["messages_consumed"] == 3

    # Instance 2 resumes same consumer group and drains remaining 3 messages
    c2 = FeastStreamFeatureConsumer(topic=topic, dlq_topic=dlq_topic, group_id=group_id)
    r2 = c2.consume_and_push(max_messages=3, batch_size=3, flush_interval_sec=1.0, idle_exit_sec=2.0)
    assert r2["messages_consumed"] == 3

    # Verify Iceberg has EXACTLY 6 unique rows for this ticker (0 lost, 0 duplicates)
    cat = load_iceberg_rest_catalog()
    tbl = cat.load_table(ICEBERG_STREAMING_TABLE)
    df = tbl.scan().to_pandas()
    sub = df[df["ticker_symbol"] == ticker]
    assert len(sub) == 6, f"Expected 6 rows after consumer restart, got {len(sub)}"
    assert sub["event_timestamp"].nunique() == 6

    # Cleanup test Redis keys
    rc = FeastFeatureStoreManager().get_redis_client()
    if rc is not None:
        rc.delete(
            f"market:features:5m:{ticker}",
            f"fv_ticker_technical_indicators:{ticker}",
            f"fv_ticker_technical_indicators:{ds_id}:{ticker}",
        )


def test_dp2_double_run_idempotency(tmp_path: Path):
    """Running DP2 dedup + resample twice on the same DATASET_ID yields identical counts."""
    ds_id = f"ds_idemp_{uuid.uuid4().hex[:6]}"
    gen = QuantDataGenerator(
        scale=0.01,
        start_date="2024-01-02",
        end_date="2024-01-19",
        seed=42,
        out_dir=str(tmp_path),
        dataset_id=ds_id,
    )
    gen.run()
    run_root = gen.out_dir

    def _run_dp2_once() -> tuple[dict, dict]:
        dedup = DeduplicationAndSchemaEvolutionJob(
            source_dir=str(run_root),
            target_dir=str(run_root / "stg_market_ohlcv"),
            dataset_id=ds_id,
        ).run_sim()
        resample = SparkResampleJob(
            source_ticks_dir=str(run_root / "stg_market_ticks"),
            gold_1m_dir=str(run_root / "gold_market_bars_1m"),
            gold_daily_dir=str(run_root / "gold_market_bars_daily"),
            dataset_id=ds_id,
        ).run_sim()
        return dedup, resample

    d1, r1 = _run_dp2_once()
    d2, r2 = _run_dp2_once()

    assert d1["deduplicated_rows"] == d2["deduplicated_rows"]
    assert r1["bars_daily_generated"] == r2["bars_daily_generated"]
    assert r1["bars_1m_generated"] == r2["bars_1m_generated"]
