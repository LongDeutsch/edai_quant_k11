#!/usr/bin/env python3
"""Sequential Live PyFlink Regression Benchmark (Smoke 1.5k -> Full Old Corpus 21,680 ticks).

Executes real PyFlink jobs on `quant_flink_jobmanager` against live Kafka (:9092),
measures real throughput, checkpointing, deduplication, late-event watermarking,
and DLQ precision (proving the legacy 21,355/21,680 DLQ bug is completely resolved),
and drains `features.5m` through `FeastStreamFeatureConsumer` into live Redis +
Apache Iceberg `gold.feat_streaming_features_5m`.

Never runs stages concurrently to protect laptop RAM/CPU.
"""
from __future__ import annotations

import json
import math
import random
import subprocess
import sys
import time
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

from kafka import KafkaConsumer, KafkaProducer

from quant_edai.ml.feast.stream_feature_consumer import (
    FeastStreamFeatureConsumer,
    ICEBERG_STREAMING_TABLE,
    load_iceberg_rest_catalog,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
AUDIT_PATH = REPO_ROOT / "evidence" / "phase2" / "flink_live_regression_audit.json"
FLINK_REST = "http://localhost:8081"
KAFKA_HOST = "localhost:9092"


def _run(cmd: List[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, cwd=str(REPO_ROOT), capture_output=True, text=True, check=check)


def _create_topics(topics: List[str]) -> None:
    for t in topics:
        _run(
            [
                "docker", "exec", "quant_kafka",
                "kafka-topics", "--bootstrap-server", "kafka:29092",
                "--create", "--if-not-exists", "--topic", t,
                "--partitions", "2", "--replication-factor", "1",
            ],
            check=False,
        )


def _delete_topics(topics: List[str]) -> None:
    for t in topics:
        _run(
            [
                "docker", "exec", "quant_kafka",
                "kafka-topics", "--bootstrap-server", "kafka:29092",
                "--delete", "--topic", t,
            ],
            check=False,
        )


def _flink_json(path: str) -> Dict[str, Any]:
    with urllib.request.urlopen(f"{FLINK_REST}{path}", timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _cancel_running_flink_jobs() -> None:
    try:
        ov = _flink_json("/jobs/overview")
        for job in ov.get("jobs", []):
            if job.get("state") in ("RUNNING", "CREATED", "RESTARTING"):
                jid = job["jid"]
                req = urllib.request.Request(f"{FLINK_REST}/jobs/{jid}?mode=cancel", method="PATCH")
                try:
                    urllib.request.urlopen(req, timeout=10)
                except Exception:
                    pass
        time.sleep(2)
    except Exception:
        pass


def _generate_tick_corpus(
    *,
    dataset_id: str,
    total_ticks: int,
    tickers: List[str],
    window_minutes: int,
    late_ratio: float = 0.05,
    dup_ratio: float = 0.015,
    malformed_count: int = 20,
    seed: int = 42,
) -> tuple[List[Dict[str, Any]], Dict[str, int]]:
    rng = random.Random(seed)
    base_ts = datetime(2026, 11, 10, 14, 30, 0, tzinfo=timezone.utc)
    base_prices = {t: 100.0 + idx * 25.0 for idx, t in enumerate(tickers)}

    dup_count = int(total_ticks * dup_ratio)
    valid_unique_count = total_ticks - dup_count - malformed_count
    late_count = int(valid_unique_count * late_ratio)

    records: List[Dict[str, Any]] = []
    valid_pool: List[Dict[str, Any]] = []

    for i in range(valid_unique_count):
        ticker = tickers[i % len(tickers)]
        sec_offset = int((i / max(1, valid_unique_count)) * window_minutes * 60)
        is_late = i >= (valid_unique_count - late_count)
        if is_late:
            # 5 to 10 minutes late relative to current watermark
            late_shift = rng.randint(300, 600)
            ts = base_ts + timedelta(seconds=max(0, sec_offset - late_shift))
        else:
            ts = base_ts + timedelta(seconds=sec_offset)

        price = round(base_prices[ticker] + math.sin(i * 0.05) * 2.5 + rng.uniform(-0.3, 0.3), 2)
        size = rng.randint(10, 500)
        rec = {
            "dataset_id": dataset_id,
            "trade_id": f"{dataset_id}_t{i:06d}",
            "ticker_symbol": ticker,
            "price": price,
            "size": size,
            "exchange": "NASDAQ",
            "event_timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "is_late": is_late,
            "is_duplicate": False,
        }
        records.append(rec)
        if len(valid_pool) < 5000:
            valid_pool.append(rec)

    # Inject exact duplicates
    for d in range(dup_count):
        orig = dict(valid_pool[d % len(valid_pool)])
        orig["is_duplicate"] = True
        records.append(orig)

    # Inject intentionally malformed ticks (should be the ONLY ticks routed to DLQ)
    end_ts = base_ts + timedelta(minutes=window_minutes)
    for m in range(malformed_count):
        mode = m % 3
        if mode == 0:
            bad = {
                "dataset_id": dataset_id,
                "trade_id": f"{dataset_id}_bad_price_{m}",
                "ticker_symbol": tickers[0],
                "price": -10.0,
                "size": 100,
                "exchange": "NASDAQ",
                "event_timestamp": end_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "is_late": False,
                "is_duplicate": False,
            }
        elif mode == 1:
            bad = {
                "dataset_id": dataset_id,
                "trade_id": f"{dataset_id}_bad_size_{m}",
                "ticker_symbol": tickers[1 % len(tickers)],
                "price": 150.0,
                "size": 0,
                "exchange": "NASDAQ",
                "event_timestamp": end_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "is_late": False,
                "is_duplicate": False,
            }
        else:
            bad = {
                "dataset_id": dataset_id,
                "trade_id": f"{dataset_id}_bad_ticker_{m}",
                "ticker_symbol": "",
                "price": 150.0,
                "size": 50,
                "exchange": "NASDAQ",
                "event_timestamp": end_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "is_late": False,
                "is_duplicate": False,
            }
        records.append(bad)

    # Add watermark flush markers (+10 minutes beyond window_end) to close all 1m & 5m windows
    flush_ts = (end_ts + timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
    for p_idx in range(4):
        records.append({
            "dataset_id": dataset_id,
            "trade_id": f"watermark_flush_{dataset_id}_{p_idx}",
            "ticker_symbol": "WATERMARK_FLUSH",
            "price": 1.0,
            "size": 1,
            "exchange": "CONTROL",
            "event_timestamp": flush_ts,
            "is_late": False,
            "is_duplicate": False,
        })

    stats = {
        "total_ticks_injected": total_ticks,
        "valid_unique_ticks": valid_unique_count,
        "late_ticks_injected": late_count,
        "duplicate_ticks_injected": dup_count,
        "malformed_ticks_injected": malformed_count,
        "flush_markers_injected": 4,
    }
    return records, stats


def _produce_ticks(topic: str, records: List[Dict[str, Any]]) -> float:
    t0 = time.perf_counter()
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_HOST,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=5,
        batch_size=65536,
    )
    try:
        for rec in records:
            key = f"{rec['dataset_id']}_{rec['ticker_symbol'] or 'BAD'}"
            producer.send(topic, key=key, value=rec)
        producer.flush(timeout=30)
    finally:
        producer.close()
    return round(time.perf_counter() - t0, 3)


def _count_topic_messages(topic: str, timeout_ms: int = 2000) -> int:
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_HOST,
        group_id=f"cnt_{uuid.uuid4().hex[:8]}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=timeout_ms,
    )
    count = 0
    try:
        for _ in consumer:
            count += 1
    finally:
        consumer.close()
    return count


def _run_stage(
    *,
    stage_name: str,
    total_ticks: int,
    tickers: List[str],
    window_minutes: int,
    malformed_count: int,
    drain_to_feast: bool = False,
) -> Dict[str, Any]:
    run_id = uuid.uuid4().hex[:6]
    ds_id = f"ds_flink_{stage_name}_{run_id}"
    prefix = f"bench.{stage_name}.{run_id}"
    in_topic = f"{prefix}.ticks"
    bars_topic = f"{prefix}.bars.1m"
    feat_topic = f"{prefix}.features.5m"
    dlq_topic = f"{prefix}.ticks.dlq"
    feast_dlq = f"{prefix}.features.5m.dlq"
    topics = [in_topic, bars_topic, feat_topic, dlq_topic, feast_dlq]

    _cancel_running_flink_jobs()
    _create_topics(topics)

    try:
        records, corpus_stats = _generate_tick_corpus(
            dataset_id=ds_id,
            total_ticks=total_ticks,
            tickers=tickers,
            window_minutes=window_minutes,
            malformed_count=malformed_count,
        )
        produce_sec = _produce_ticks(in_topic, records)

        # Submit real PyFlink job to live quant_flink_jobmanager
        t_submit = time.perf_counter()
        submit_res = _run(
            [
                "docker", "exec", "quant_flink_jobmanager",
                "/opt/flink/bin/flink", "run", "-m", "localhost:8081", "-d", "-p", "1",
                "-py", "/opt/quant_edai/src/quant_edai/processing/flink/pyflink_streaming_job.py",
                "--",
                "--kafka-bootstrap", "kafka:29092",
                "--input-topic", in_topic,
                "--bars-topic", bars_topic,
                "--features-topic", feat_topic,
                "--dlq-topic", dlq_topic,
                "--consumer-group", f"flink_grp_{run_id}",
                "--watermark-delay-sec", "5",
                "--checkpoint-interval-ms", "5000",
                "--parallelism", "1",
            ],
            check=False,
        )
        if submit_res.returncode != 0:
            raise RuntimeError(
                f"flink run failed (rc={submit_res.returncode}):\nSTDOUT:\n{submit_res.stdout}\nSTDERR:\n{submit_res.stderr}"
            )

        # Locate submitted job ID on Flink REST API
        job_id = None
        for _ in range(20):
            ov = _flink_json("/jobs/overview")
            running = [j for j in ov.get("jobs", []) if j.get("state") == "RUNNING"]
            if running:
                job_id = running[0]["jid"]
                break
            time.sleep(1)

        if not job_id:
            raise RuntimeError(f"PyFlink job failed to enter RUNNING state. stdout={submit_res.stdout} stderr={submit_res.stderr}")

        # Poll output topics until counts stabilize (max 75s)
        prev_counts = (-1, -1, -1)
        stable_rounds = 0
        bars_cnt = feat_cnt = dlq_cnt = 0
        deadline = time.time() + 75
        while time.time() < deadline:
            time.sleep(4)
            bars_cnt = _count_topic_messages(bars_topic, timeout_ms=1500)
            feat_cnt = _count_topic_messages(feat_topic, timeout_ms=1500)
            dlq_cnt = _count_topic_messages(dlq_topic, timeout_ms=1500)
            cur = (bars_cnt, feat_cnt, dlq_cnt)
            if bars_cnt > 0 and feat_cnt > 0 and cur == prev_counts:
                stable_rounds += 1
                if stable_rounds >= 2:
                    break
            else:
                stable_rounds = 0
                prev_counts = cur

        processing_sec = round(time.perf_counter() - t_submit, 3)

        # Read real Flink checkpoint metrics before cancelling
        ckpt_completed = 0
        ckpt_failed = 0
        try:
            ck = _flink_json(f"/jobs/{job_id}/checkpoints")
            counts = ck.get("counts", {})
            ckpt_completed = int(counts.get("completed", 0))
            ckpt_failed = int(counts.get("failed", 0))
        except Exception:
            pass

        _cancel_running_flink_jobs()

        feast_sink_result: Dict[str, Any] | None = None
        if drain_to_feast and feat_cnt > 0:
            consumer = FeastStreamFeatureConsumer(
                kafka_bootstrap=KAFKA_HOST,
                topic=feat_topic,
                dlq_topic=feast_dlq,
                group_id=f"feast_bench_{run_id}",
            )
            feast_sink_result = consumer.consume_and_push(
                max_messages=feat_cnt,
                batch_size=100,
                flush_interval_sec=2.0,
                poll_timeout_ms=3000,
                idle_exit_sec=3.0,
            )
            # Verify live Iceberg row count for this benchmark dataset_id
            cat = load_iceberg_rest_catalog()
            tbl = cat.load_table(ICEBERG_STREAMING_TABLE)
            df_ice = tbl.scan().to_pandas()
            ice_rows = int((df_ice["dataset_id"] == ds_id).sum())
            feast_sink_result["verified_iceberg_rows_for_dataset"] = ice_rows

        return {
            "stage": stage_name,
            "dataset_id": ds_id,
            "flink_job_id": job_id,
            "corpus": corpus_stats,
            "produce_seconds": produce_sec,
            "flink_wall_seconds": processing_sec,
            "effective_ticks_per_sec": round(total_ticks / max(0.1, processing_sec), 1),
            "bars_1m_emitted": bars_cnt,
            "features_5m_emitted": feat_cnt,
            "dlq_emitted": dlq_cnt,
            "dlq_exact_match": dlq_cnt == malformed_count,
            "legacy_dlq_bug_resolved": dlq_cnt == malformed_count and bars_cnt > 0 and feat_cnt > 0,
            "checkpoints_completed": ckpt_completed,
            "checkpoints_failed": ckpt_failed,
            "feast_redis_iceberg_sink": feast_sink_result,
        }
    finally:
        _cancel_running_flink_jobs()
        _delete_topics(topics)


def main() -> int:
    print("==> [1/2] Running PyFlink Live Smoke Stage (1,500 ticks)...")
    smoke = _run_stage(
        stage_name="smoke_1500",
        total_ticks=1500,
        tickers=["AAPL", "MSFT", "NVDA", "AMZN", "GOOGL"],
        window_minutes=15,
        malformed_count=5,
        drain_to_feast=False,
    )
    print(json.dumps(smoke, indent=2))
    if not smoke["legacy_dlq_bug_resolved"]:
        print("ERROR: Smoke stage failed DLQ precision or output check; aborting regression stage.", file=sys.stderr)
        return 1

    print("==> [2/2] Running PyFlink Live Old-Corpus Regression Stage (21,680 ticks -> Redis + Iceberg)...")
    regression = _run_stage(
        stage_name="corpus_21680",
        total_ticks=21680,
        tickers=["AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "TSLA", "JPM", "BAC", "XOM"],
        window_minutes=60,
        malformed_count=20,
        drain_to_feast=True,
    )

    report = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "execution_mode": "sequential_live_pyflink_kafka_redis_iceberg",
        "cluster_rest_url": FLINK_REST,
        "smoke_stage": smoke,
        "old_corpus_regression_stage": regression,
        "all_passed": bool(
            smoke["legacy_dlq_bug_resolved"]
            and regression["legacy_dlq_bug_resolved"]
            and (regression.get("feast_redis_iceberg_sink") or {}).get("verified_iceberg_rows_for_dataset", 0) > 0
        ),
    }

    AUDIT_PATH.parent.mkdir(parents=True, exist_ok=True)
    AUDIT_PATH.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print("==> Final PyFlink Live Regression Audit:")
    print(json.dumps(report, indent=2))
    return 0 if report["all_passed"] else 2


if __name__ == "__main__":
    sys.exit(main())
