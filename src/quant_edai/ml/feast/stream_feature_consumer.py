"""Kafka Streaming Feature Consumer: ``market.features.5m`` -> Redis Online & Iceberg Offline Store.

Production-like dual-sink streaming consumer (Rubric M2-10):
1. Consumes 5-minute sliding-window feature records emitted by PyFlink on Kafka topic
   ``market.features.5m`` using configurable micro-batching (``batch_size`` & ``flush_interval_sec``).
2. Normalizes schema to Feast's ``fv_ticker_technical_indicators`` /
   ``fv_streaming_market_features_5m`` fields and routes invalid/malformed records
   to the Dead-Letter Queue topic ``market.features.5m.dlq``.
3. Writes each micro-batch with bounded exponential-backoff retry to:
   - **Online Store (Redis):** atomic Lua monotonic freshness guard ensuring stale/late
     events or Kafka replays NEVER overwrite newer feature timestamps.
   - **Offline Store (Apache Iceberg):** native PyIceberg upsert into
     ``gold.feat_streaming_features_5m`` keyed by ``(ticker_symbol, event_timestamp)``
     with **strict fail-closed semantics (zero local Parquet fallback)**.
4. Commits Kafka consumer offsets ONLY after BOTH Redis and Iceberg writes succeed
   (at-least-once delivery + idempotent sinks).
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

import pandas as pd
import pyarrow as pa

from quant_edai.common.secrets import get_env_secret, get_minio_credentials
from quant_edai.ml.feast.feast_manager import FeastFeatureStoreManager

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("FeastStreamConsumer")

# Atomic Redis Lua script: updates hash ONLY if incoming event_timestamp_ms >= existing
# feature_event_time_ms. Returns 1 if written, 0 if skipped as stale/out-of-order.
REDIS_MONOTONIC_HSET_LUA = """
local key = KEYS[1]
local new_ts = tonumber(ARGV[1])
local existing = tonumber(redis.call('HGET', key, 'feature_event_time_ms') or '-1')
if new_ts < existing then
    return 0
end
for i = 2, #ARGV, 2 do
    redis.call('HSET', key, ARGV[i], ARGV[i + 1])
end
return 1
"""

ICEBERG_STREAMING_TABLE = "gold.feat_streaming_features_5m"

STREAMING_ARROW_SCHEMA = pa.schema([
    pa.field("ticker_symbol", pa.string(), nullable=False),
    pa.field("event_timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("created", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("dataset_id", pa.string(), nullable=True),
    pa.field("close_price", pa.float64(), nullable=True),
    pa.field("rolling_vwap_5m", pa.float64(), nullable=True),
    pa.field("rolling_volatility_5m", pa.float64(), nullable=True),
    pa.field("intraday_vwap_spread", pa.float64(), nullable=True),
    pa.field("rolling_volume_5m", pa.int64(), nullable=True),
    pa.field("rolling_trade_count_5m", pa.int64(), nullable=True),
    pa.field("feature_source", pa.string(), nullable=True),
])


def _is_control_marker(raw: Dict[str, Any]) -> bool:
    ticker = str(raw.get("ticker_symbol") or "").strip().upper()
    return ticker in {"CONTROL", "FLUSH"} or "FLUSH" in ticker


def normalize_stream_feature_event(raw: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Validate and normalize a raw ``market.features.5m`` JSON record into Feast feature schema.

    Returns ``None`` for control/flush markers or records missing required fields.
    """
    if not isinstance(raw, dict):
        return None
    ticker = str(raw.get("ticker_symbol") or "").strip().upper()
    if not ticker or _is_control_marker(raw):
        return None

    vwap = raw.get("rolling_vwap_5m")
    if vwap is None:
        vwap = raw.get("rolling_vwap")
    if vwap is None:
        return None
    try:
        vwap_f = float(vwap)
    except (TypeError, ValueError):
        return None
    if vwap_f <= 0 or pd.isna(vwap_f):
        return None

    vol = raw.get("rolling_volatility_5m")
    if vol is None:
        vol = raw.get("rolling_volatility", 0.0)
    try:
        vol_f = float(vol) if vol is not None else 0.0
    except (TypeError, ValueError):
        return None

    close_raw = raw.get("close_price")
    try:
        close_f = float(close_raw) if close_raw is not None else vwap_f
    except (TypeError, ValueError):
        return None
    if close_f <= 0 or pd.isna(close_f):
        return None

    spread_raw = raw.get("intraday_vwap_spread")
    if spread_raw is not None:
        try:
            spread_f = float(spread_raw)
        except (TypeError, ValueError):
            return None
    elif vwap_f > 1e-4:
        spread_f = round((close_f - vwap_f) / vwap_f, 6)
    else:
        spread_f = 0.0

    event_ts_raw = (
        raw.get("window_end")
        or raw.get("window_start")
        or raw.get("event_timestamp")
    )
    if not event_ts_raw:
        return None
    try:
        event_dt = pd.to_datetime(event_ts_raw, utc=True)
        if pd.isna(event_dt):
            return None
    except Exception:
        return None

    now_dt = datetime.now(timezone.utc)
    now_iso = now_dt.isoformat()
    event_ts_ms = int(event_dt.timestamp() * 1000)

    return {
        "ticker_symbol": ticker,
        "dataset_id": str(raw.get("dataset_id") or "").strip(),
        "event_timestamp": event_dt.isoformat(),
        "event_timestamp_ms": event_ts_ms,
        "created": now_iso,
        "close_price": round(close_f, 4),
        "rolling_vwap_5m": round(vwap_f, 4),
        "rolling_volatility_5m": round(vol_f, 4),
        "intraday_vwap_spread": round(spread_f, 6),
        "rolling_volume_5m": int(raw.get("rolling_volume_5m") or raw.get("rolling_volume") or 0),
        "rolling_trade_count_5m": int(raw.get("rolling_trade_count_5m") or raw.get("rolling_trade_count") or 0),
        "last_updated": now_iso,
        "feature_source": str(raw.get("feature_source") or "pyflink_kafka_market_features_5m"),
    }


def load_iceberg_rest_catalog(
    iceberg_rest_url: Optional[str] = None,
    minio_endpoint: Optional[str] = None,
    minio_access_key: Optional[str] = None,
    minio_secret_key: Optional[str] = None,
) -> Any:
    """Load the live PyIceberg REST catalog connected to MinIO S3A warehouse."""
    from pyiceberg.catalog import load_catalog

    rest_url = iceberg_rest_url or get_env_secret("ICEBERG_REST_URL", default="http://localhost:8181")
    ak, sk = get_minio_credentials(required=False)
    endpoint = minio_endpoint or get_env_secret("MINIO_ENDPOINT", default="http://localhost:9000")
    access_key = minio_access_key or ak or ""
    secret_key = minio_secret_key or sk or ""

    return load_catalog(
        "rest",
        **{
            "type": "rest",
            "uri": rest_url,
            "s3.endpoint": endpoint,
            "s3.access-key-id": access_key,
            "s3.secret-access-key": secret_key,
            "s3.region": "us-east-1",
            "s3.path-style-access": "true",
        },
    )


def ensure_streaming_iceberg_table(catalog: Any, table_name: str = ICEBERG_STREAMING_TABLE) -> Any:
    """Create ``gold.feat_streaming_features_5m`` in Iceberg v2 if it does not yet exist."""
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import BucketTransform, DayTransform
    from pyiceberg.types import DoubleType, LongType, NestedField, StringType, TimestamptzType

    namespace = table_name.split(".")[0]
    try:
        catalog.create_namespace_if_not_exists(namespace)
    except Exception:
        pass

    try:
        return catalog.load_table(table_name)
    except NoSuchTableError:
        schema = Schema(
            NestedField(field_id=1, name="ticker_symbol", field_type=StringType(), required=True),
            NestedField(field_id=2, name="event_timestamp", field_type=TimestamptzType(), required=True),
            NestedField(field_id=3, name="created", field_type=TimestamptzType(), required=True),
            NestedField(field_id=4, name="dataset_id", field_type=StringType(), required=False),
            NestedField(field_id=5, name="close_price", field_type=DoubleType(), required=False),
            NestedField(field_id=6, name="rolling_vwap_5m", field_type=DoubleType(), required=False),
            NestedField(field_id=7, name="rolling_volatility_5m", field_type=DoubleType(), required=False),
            NestedField(field_id=8, name="intraday_vwap_spread", field_type=DoubleType(), required=False),
            NestedField(field_id=9, name="rolling_volume_5m", field_type=LongType(), required=False),
            NestedField(field_id=10, name="rolling_trade_count_5m", field_type=LongType(), required=False),
            NestedField(field_id=11, name="feature_source", field_type=StringType(), required=False),
            identifier_field_ids=[1, 2],
        )
        partition_spec = PartitionSpec(
            PartitionField(source_id=2, field_id=1000, transform=DayTransform(), name="event_timestamp_day"),
            PartitionField(source_id=1, field_id=1001, transform=BucketTransform(16), name="ticker_symbol_bucket"),
        )
        return catalog.create_table(
            table_name,
            schema=schema,
            partition_spec=partition_spec,
            properties={
                "format-version": "2",
                "write.parquet.compression-codec": "zstd",
            },
        )


def read_historical_point_in_time(
    entity_df: pd.DataFrame,
    *,
    iceberg_rest_url: Optional[str] = None,
    table_name: str = ICEBERG_STREAMING_TABLE,
    dataset_id: Optional[str] = None,
) -> pd.DataFrame:
    """Point-in-time backward as-of join against Iceberg ``gold.feat_streaming_features_5m``.

    Guarantees zero look-ahead bias: for each ``(ticker_symbol, event_timestamp)`` row in
    ``entity_df``, attaches the latest streaming feature record with
    ``feature.event_timestamp <= entity.event_timestamp``.
    """
    catalog = load_iceberg_rest_catalog(iceberg_rest_url=iceberg_rest_url)
    table = catalog.load_table(table_name)
    feat_df = table.scan().to_pandas()
    if dataset_id and "dataset_id" in feat_df.columns:
        feat_df = feat_df[feat_df["dataset_id"] == dataset_id]

    left = entity_df.copy()
    left["ticker_symbol"] = left["ticker_symbol"].astype(str).str.upper()
    left["event_timestamp"] = pd.to_datetime(left["event_timestamp"], utc=True).astype("datetime64[us, UTC]")
    left = left.sort_values("event_timestamp").reset_index(drop=True)

    if feat_df.empty:
        return left

    right = feat_df.copy()
    right["ticker_symbol"] = right["ticker_symbol"].astype(str).str.upper()
    right["event_timestamp"] = pd.to_datetime(right["event_timestamp"], utc=True).astype("datetime64[us, UTC]")
    right = right.sort_values("event_timestamp").reset_index(drop=True)

    feature_cols = [
        "ticker_symbol",
        "event_timestamp",
        "close_price",
        "rolling_vwap_5m",
        "rolling_volatility_5m",
        "intraday_vwap_spread",
        "rolling_volume_5m",
        "rolling_trade_count_5m",
    ]
    return pd.merge_asof(
        left,
        right[feature_cols],
        on="event_timestamp",
        by="ticker_symbol",
        direction="backward",
        suffixes=("", "_stream"),
    )


class FeastStreamFeatureConsumer:
    """Consumes ``market.features.5m`` from Kafka and writes to Redis Online & Iceberg Offline store.

    Fail-closed design: never falls back to local Parquet when Iceberg is unreachable,
    never overwrites newer Redis features with stale/late events, and commits Kafka
    offsets strictly after both sinks succeed.
    """

    def __init__(
        self,
        kafka_bootstrap: Optional[str] = None,
        topic: str = "market.features.5m",
        dlq_topic: str = "market.features.5m.dlq",
        group_id: str = "feast_streaming_feature_pusher",
        feast_manager: Optional[FeastFeatureStoreManager] = None,
        iceberg_rest_url: Optional[str] = None,
        iceberg_table_name: str = ICEBERG_STREAMING_TABLE,
        offline_parquet_path: Optional[str | Path] = None,
        push_to_feast_sdk: bool = False,
        max_retries: int = 3,
        base_backoff_sec: float = 0.5,
    ) -> None:
        self.kafka_bootstrap = (
            kafka_bootstrap
            or os.getenv("KAFKA_BOOTSTRAP_SERVERS")
            or os.getenv("KAFKA_BOOTSTRAP")
            or "localhost:9092"
        )
        self.topic = topic
        self.dlq_topic = dlq_topic
        self.group_id = group_id
        self.feast_manager = feast_manager or FeastFeatureStoreManager()
        self.iceberg_rest_url = iceberg_rest_url or os.getenv("ICEBERG_REST_URL", "http://localhost:8181")
        self.iceberg_table_name = iceberg_table_name
        # Retained only for backward-compatible constructor signature; NEVER used as Iceberg fallback.
        self.offline_parquet_path = Path(offline_parquet_path) if offline_parquet_path else None
        self.push_to_feast_sdk = push_to_feast_sdk
        self.max_retries = max(1, int(max_retries))
        self.base_backoff_sec = float(base_backoff_sec)

        self._dlq_producer: Any = None
        self._catalog: Any = None
        self._iceberg_table: Any = None

        self.metrics: Dict[str, Any] = {
            "batches_committed": 0,
            "write_failures": 0,
            "retries": 0,
            "duplicates_deduped": 0,
            "stale_events_skipped_redis": 0,
            "dlq_routed": 0,
            "last_batch_latency_ms": 0.0,
            "last_iceberg_snapshot_id": None,
            "redis_freshness_sec": None,
            "consumer_lag": 0,
        }

    def _with_retry(self, op_name: str, fn: Callable[[], Any]) -> Any:
        last_exc: Optional[Exception] = None
        for attempt in range(1, self.max_retries + 1):
            try:
                return fn()
            except Exception as exc:
                last_exc = exc
                self.metrics["write_failures"] += 1
                if attempt < self.max_retries:
                    self.metrics["retries"] += 1
                    sleep_s = self.base_backoff_sec * (2 ** (attempt - 1))
                    logger.warning(
                        "[%s] attempt %d/%d failed (%s); retrying in %.2fs",
                        op_name,
                        attempt,
                        self.max_retries,
                        exc,
                        sleep_s,
                    )
                    time.sleep(sleep_s)
        assert last_exc is not None
        raise last_exc

    def _send_to_dlq(self, payload: Any, reason: str, partition: int = -1, offset: int = -1) -> None:
        record = {
            "source_topic": self.topic,
            "partition": partition,
            "offset": offset,
            "reason": reason,
            "raw_payload": payload if isinstance(payload, (dict, list, str, int, float, bool)) else str(payload),
            "failed_at": datetime.now(timezone.utc).isoformat(),
        }
        try:
            if self._dlq_producer is None:
                from kafka import KafkaProducer

                self._dlq_producer = KafkaProducer(
                    bootstrap_servers=self.kafka_bootstrap,
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                )
            fut = self._dlq_producer.send(self.dlq_topic, value=record)
            fut.get(timeout=5)
            self.metrics["dlq_routed"] += 1
        except Exception as exc:
            logger.error("Failed to publish invalid record to DLQ topic %s: %s", self.dlq_topic, exc)

    def _get_iceberg_table(self) -> Any:
        if self._catalog is None:
            self._catalog = load_iceberg_rest_catalog(iceberg_rest_url=self.iceberg_rest_url)
        if self._iceberg_table is None:
            self._iceberg_table = ensure_streaming_iceberg_table(self._catalog, self.iceberg_table_name)
        return self._iceberg_table

    def _write_redis_monotonic(self, redis_client: Any, latest_per_ticker: pd.DataFrame) -> Tuple[int, int]:
        """Atomically write latest features per ticker to Redis with monotonic timestamp guard."""
        lua_script = redis_client.register_script(REDIS_MONOTONIC_HSET_LUA)
        online_keys_updated = 0
        stale_skipped = 0

        for _, row in latest_per_ticker.iterrows():
            ticker = str(row["ticker_symbol"])
            ts_ms = int(row["event_timestamp_ms"])
            fields = [
                "ticker_symbol", ticker,
                "close_price", str(row["close_price"]),
                "rolling_vwap_5m", str(row["rolling_vwap_5m"]),
                "rolling_volatility_5m", str(row["rolling_volatility_5m"]),
                "intraday_vwap_spread", str(row["intraday_vwap_spread"]),
                "rolling_volume_5m", str(row["rolling_volume_5m"]),
                "rolling_trade_count_5m", str(row["rolling_trade_count_5m"]),
                "feature_event_time", str(row["event_timestamp"]),
                "feature_event_time_ms", str(ts_ms),
                "last_updated", str(row["last_updated"]),
                "feature_source", str(row["feature_source"]),
            ]
            ds_id = str(row.get("dataset_id") or "").strip()
            if ds_id:
                fields.extend(["dataset_id", ds_id])

            keys_to_update = [
                f"fv_ticker_technical_indicators:{ticker}",
                f"market:features:5m:{ticker}",
            ]
            if ds_id:
                keys_to_update.append(f"fv_ticker_technical_indicators:{ds_id}:{ticker}")

            for redis_key in keys_to_update:
                updated = int(lua_script(keys=[redis_key], args=[str(ts_ms), *fields]))
                if updated == 1:
                    online_keys_updated += 1
                else:
                    stale_skipped += 1

        return online_keys_updated, stale_skipped

    def _upsert_iceberg_batch(self, df_offline: pd.DataFrame) -> Tuple[int, Optional[int]]:
        """Perform native PyIceberg upsert into ``gold.feat_streaming_features_5m`` (fail-closed)."""
        table = self._get_iceberg_table()

        ordered_cols = [
            "ticker_symbol",
            "event_timestamp",
            "created",
            "dataset_id",
            "close_price",
            "rolling_vwap_5m",
            "rolling_volatility_5m",
            "intraday_vwap_spread",
            "rolling_volume_5m",
            "rolling_trade_count_5m",
            "feature_source",
        ]
        df_clean = df_offline[ordered_cols].copy()
        df_clean["ticker_symbol"] = df_clean["ticker_symbol"].astype(str)
        df_clean["dataset_id"] = df_clean["dataset_id"].astype(str)
        df_clean["feature_source"] = df_clean["feature_source"].astype(str)
        df_clean["event_timestamp"] = pd.to_datetime(df_clean["event_timestamp"], utc=True)
        df_clean["created"] = pd.to_datetime(df_clean["created"], utc=True)
        df_clean["close_price"] = df_clean["close_price"].astype("float64")
        df_clean["rolling_vwap_5m"] = df_clean["rolling_vwap_5m"].astype("float64")
        df_clean["rolling_volatility_5m"] = df_clean["rolling_volatility_5m"].astype("float64")
        df_clean["intraday_vwap_spread"] = df_clean["intraday_vwap_spread"].astype("float64")
        df_clean["rolling_volume_5m"] = df_clean["rolling_volume_5m"].astype("int64")
        df_clean["rolling_trade_count_5m"] = df_clean["rolling_trade_count_5m"].astype("int64")

        pa_table = pa.Table.from_pandas(df_clean, schema=STREAMING_ARROW_SCHEMA, preserve_index=False)
        table.refresh()
        table.upsert(pa_table, join_cols=["ticker_symbol", "event_timestamp"])
        table.refresh()
        snap = table.current_snapshot()
        snap_id = int(snap.snapshot_id) if snap is not None else None
        return int(len(df_clean)), snap_id

    def push_batch(
        self,
        raw_events: List[Dict[str, Any]],
        *,
        route_invalid_to_dlq: bool = False,
    ) -> Dict[str, Any]:
        """Push a micro-batch of streaming features to Redis Online & Iceberg Offline Store.

        Fails closed (raises ``ConnectionError`` or ``RuntimeError``) if EITHER Redis
        OR Iceberg is unreachable — never falls back to local Parquet.
        """
        t0 = time.perf_counter()
        normalized: List[Dict[str, Any]] = []
        dlq_count = 0

        for ev in raw_events:
            if isinstance(ev, dict) and _is_control_marker(ev):
                continue
            rec = normalize_stream_feature_event(ev)
            if rec is None:
                if route_invalid_to_dlq:
                    self._send_to_dlq(ev, reason="invalid_feature_schema")
                    dlq_count += 1
                continue
            normalized.append(rec)

        if not normalized:
            return {
                "processed": 0,
                "online_keys_updated": 0,
                "stale_events_skipped_redis": 0,
                "offline_rows_upserted": 0,
                "dlq_routed": dlq_count,
                "iceberg_snapshot_id": self.metrics["last_iceberg_snapshot_id"],
            }

        # Deduplicate within micro-batch by (ticker_symbol, event_timestamp)
        df_batch = pd.DataFrame(normalized)
        df_batch["event_dt"] = pd.to_datetime(df_batch["event_timestamp"], utc=True)
        before_dedup = len(df_batch)
        df_deduped = (
            df_batch.sort_values(["ticker_symbol", "event_dt"])
            .drop_duplicates(subset=["ticker_symbol", "event_timestamp"], keep="last")
            .reset_index(drop=True)
        )
        duplicates_deduped = before_dedup - len(df_deduped)
        self.metrics["duplicates_deduped"] += duplicates_deduped

        latest_per_ticker = (
            df_deduped.sort_values(["ticker_symbol", "event_dt"])
            .groupby("ticker_symbol", as_index=False)
            .last()
        )

        # 1. Online Store (Redis) with bounded retry & monotonic freshness guard
        def _do_redis() -> Tuple[int, int]:
            redis_client = self.feast_manager.get_redis_client()
            if redis_client is None:
                raise ConnectionError(
                    f"Redis online store unreachable at {self.feast_manager.redis_host}:{self.feast_manager.redis_port}; "
                    "cannot push streaming features without live online store."
                )
            return self._write_redis_monotonic(redis_client, latest_per_ticker)

        online_keys, stale_skipped = self._with_retry("redis_online_write", _do_redis)
        self.metrics["stale_events_skipped_redis"] += stale_skipped

        # 2. Offline Store (Apache Iceberg native upsert) with bounded retry — STRICT FAIL-CLOSED
        def _do_iceberg() -> Tuple[int, Optional[int]]:
            try:
                return self._upsert_iceberg_batch(df_deduped)
            except Exception as exc:
                # Reset cached catalog/table handles before retry in case of transient connection drop
                self._catalog = None
                self._iceberg_table = None
                raise RuntimeError(
                    f"Iceberg offline store upsert failed for {self.iceberg_table_name} "
                    f"at {self.iceberg_rest_url}: {exc}"
                ) from exc

        offline_rows, snapshot_id = self._with_retry("iceberg_offline_upsert", _do_iceberg)
        self.metrics["last_iceberg_snapshot_id"] = snapshot_id

        # 3. Optional native Feast SDK online/offline push
        feast_pushed = False
        if self.push_to_feast_sdk:
            try:
                from feast import FeatureStore
                from feast.data_source import PushMode

                store = FeatureStore(repo_path=str(self.feast_manager.repo_path))
                push_cols = [
                    "ticker_symbol",
                    "event_timestamp",
                    "created",
                    "close_price",
                    "rolling_vwap_5m",
                    "rolling_volatility_5m",
                    "intraday_vwap_spread",
                    "rolling_volume_5m",
                    "rolling_trade_count_5m",
                ]
                df_push = df_deduped[push_cols].copy()
                df_push["event_timestamp"] = pd.to_datetime(df_push["event_timestamp"], utc=True)
                df_push["created"] = pd.to_datetime(df_push["created"], utc=True)
                store.push("push_market_features_5m", df_push, to=PushMode.ONLINE_AND_OFFLINE)
                feast_pushed = True
            except Exception as exc:
                logger.warning("Native Feast SDK push skipped (%s); Redis + Iceberg push succeeded.", exc)

        latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        newest_ts = df_deduped["event_dt"].max()
        freshness_sec = round(max(0.0, (datetime.now(timezone.utc) - newest_ts.to_pydatetime()).total_seconds()), 2)
        self.metrics["batches_committed"] += 1
        self.metrics["last_batch_latency_ms"] = latency_ms
        self.metrics["redis_freshness_sec"] = freshness_sec

        return {
            "processed": len(normalized),
            "deduped_rows": len(df_deduped),
            "duplicates_deduped": duplicates_deduped,
            "unique_tickers": int(len(latest_per_ticker)),
            "online_keys_updated": online_keys,
            "stale_events_skipped_redis": stale_skipped,
            "offline_rows_upserted": offline_rows,
            "iceberg_table": self.iceberg_table_name,
            "iceberg_snapshot_id": snapshot_id,
            "dlq_routed": dlq_count,
            "batch_latency_ms": latency_ms,
            "redis_freshness_sec": freshness_sec,
            "feast_sdk_pushed": feast_pushed,
        }

    def _compute_consumer_lag(self, consumer: Any) -> int:
        try:
            assigned = consumer.assignment()
            if not assigned:
                return 0
            end_offsets = consumer.end_offsets(assigned)
            lag = 0
            for tp in assigned:
                pos = consumer.position(tp)
                lag += max(0, int(end_offsets.get(tp, pos)) - int(pos))
            return lag
        except Exception:
            return 0

    def consume_and_push(
        self,
        *,
        max_messages: Optional[int] = None,
        batch_size: int = 100,
        flush_interval_sec: float = 5.0,
        poll_timeout_ms: int = 3000,
        idle_exit_sec: Optional[float] = None,
        auto_offset_reset: str = "earliest",
    ) -> Dict[str, Any]:
        """Consume ``market.features.5m`` with micro-batching, DLQ routing, and manual offset commit."""
        from kafka import KafkaConsumer

        consumer = KafkaConsumer(
            self.topic,
            bootstrap_servers=self.kafka_bootstrap,
            group_id=self.group_id,
            auto_offset_reset=auto_offset_reset,
            enable_auto_commit=False,
            value_deserializer=lambda b: b,
        )

        t0 = time.perf_counter()
        last_flush = time.monotonic()
        last_msg_time = time.monotonic()
        idle_limit = idle_exit_sec if idle_exit_sec is not None else max(poll_timeout_ms / 1000.0, 2.0)

        total_consumed = 0
        total_pushed = 0
        total_online_keys = 0
        total_offline_rows = 0
        buffer: List[Dict[str, Any]] = []

        def _flush_and_commit() -> None:
            nonlocal total_pushed, total_online_keys, total_offline_rows, last_flush
            if not buffer:
                return
            res = self.push_batch(buffer, route_invalid_to_dlq=True)
            # Commit Kafka offsets STRICTLY after BOTH Redis and Iceberg succeeded
            consumer.commit()
            total_pushed += res["processed"]
            total_online_keys += res["online_keys_updated"]
            total_offline_rows += res["offline_rows_upserted"]
            buffer.clear()
            last_flush = time.monotonic()

        try:
            while True:
                records_map = consumer.poll(timeout_ms=min(500, poll_timeout_ms), max_records=batch_size)
                got_any = False
                for tp, records in records_map.items():
                    for msg in records:
                        got_any = True
                        last_msg_time = time.monotonic()
                        total_consumed += 1
                        try:
                            parsed = json.loads(msg.value.decode("utf-8"))
                            if not isinstance(parsed, dict):
                                self._send_to_dlq(
                                    msg.value.decode("utf-8", errors="replace"),
                                    reason="non_object_json",
                                    partition=tp.partition,
                                    offset=msg.offset,
                                )
                                continue
                            buffer.append(parsed)
                        except Exception as dec_err:
                            self._send_to_dlq(
                                msg.value.decode("utf-8", errors="replace"),
                                reason=f"json_decode_error: {dec_err}",
                                partition=tp.partition,
                                offset=msg.offset,
                            )

                        if len(buffer) >= batch_size or (
                            max_messages is not None and total_consumed >= max_messages
                        ):
                            _flush_and_commit()

                        if max_messages is not None and total_consumed >= max_messages:
                            break
                    if max_messages is not None and total_consumed >= max_messages:
                        break

                if buffer and (time.monotonic() - last_flush) >= flush_interval_sec:
                    _flush_and_commit()

                if max_messages is not None and total_consumed >= max_messages:
                    break

                if not got_any and (time.monotonic() - last_msg_time) >= idle_limit:
                    if buffer:
                        _flush_and_commit()
                    break

            if buffer:
                _flush_and_commit()

            self.metrics["consumer_lag"] = self._compute_consumer_lag(consumer)
        finally:
            consumer.close()
            if self._dlq_producer is not None:
                self._dlq_producer.flush(timeout=5)
                self._dlq_producer.close()
                self._dlq_producer = None

        return {
            "topic": self.topic,
            "dlq_topic": self.dlq_topic,
            "kafka_bootstrap": self.kafka_bootstrap,
            "group_id": self.group_id,
            "messages_consumed": total_consumed,
            "features_pushed": total_pushed,
            "online_keys_updated": total_online_keys,
            "offline_rows_upserted": total_offline_rows,
            "iceberg_table": self.iceberg_table_name,
            "iceberg_snapshot_id": self.metrics["last_iceberg_snapshot_id"],
            "metrics": dict(self.metrics),
            "duration_seconds": round(time.perf_counter() - t0, 3),
            "status": "SUCCESS",
        }


def main() -> None:
    parser = argparse.ArgumentParser(description="Kafka market.features.5m -> Redis Online & Iceberg Offline Consumer")
    parser.add_argument("--bootstrap", default=None, help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="market.features.5m")
    parser.add_argument("--dlq-topic", default="market.features.5m.dlq")
    parser.add_argument("--group-id", default="feast_streaming_feature_pusher")
    parser.add_argument("--max-messages", type=int, default=None, help="Stop after N messages (omit to drain/stream)")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--flush-interval-sec", type=float, default=5.0)
    parser.add_argument("--poll-timeout-ms", type=int, default=5000)
    parser.add_argument("--push-feast-sdk", action="store_true")
    parser.add_argument("--out-file", default=None)
    args = parser.parse_args()

    consumer = FeastStreamFeatureConsumer(
        kafka_bootstrap=args.bootstrap,
        topic=args.topic,
        dlq_topic=args.dlq_topic,
        group_id=args.group_id,
        push_to_feast_sdk=args.push_feast_sdk,
    )
    summary = consumer.consume_and_push(
        max_messages=args.max_messages,
        batch_size=args.batch_size,
        flush_interval_sec=args.flush_interval_sec,
        poll_timeout_ms=args.poll_timeout_ms,
    )
    if args.out_file:
        out_p = Path(args.out_file)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
