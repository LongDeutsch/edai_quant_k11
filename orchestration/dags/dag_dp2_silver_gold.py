"""DP2: Silver & Gold Lakehouse Processing DAG.

Executes:
1. PySpark Deduplication & Schema Evolution (Bronze -> Silver stg_market_ohlcv)
2. SCD Type 2 Dimension Builder for dim_companies (Silver -> Gold gold_dim_companies)
3. Lakehouse Iceberg binpack compaction
4. Great Expectations Quality Gate for Gold Market Data
"""

from __future__ import annotations

from datetime import datetime, timedelta
import json
import logging
import os
from pathlib import Path
from typing import Any
import pandas as pd

from airflow_config import get_dag_param, get_minio_credentials
from quant_paths import repo_path, repo_root

logger = logging.getLogger("DP2_Silver_Gold")

default_args = {
    "owner": "quant_data_eng",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=15),
}


def _dataset_root(kwargs: dict | None = None) -> str:
    from quant_edai.common.dataset_paths import resolve_dataset_root

    kw = kwargs or {}
    out = get_dag_param(kw, "OUT_DIR", "/tmp/lakehouse_source")
    ds = get_dag_param(kw, "DATASET_ID")
    try:
        return str(resolve_dataset_root(out, ds, allow_legacy=True))
    except Exception:
        return out


def task_dedup_and_evolve(**kwargs) -> dict:
    """Execute deduplication and schema evolution from bronze to silver."""
    source_dir = _dataset_root(kwargs)
    target_dir = os.path.join(source_dir, "stg_market_ohlcv")
    engine = get_dag_param(kwargs, "SPARK_ENGINE") or get_dag_param(kwargs, "ENGINE", "auto")
    dataset_id = get_dag_param(kwargs, "DATASET_ID")

    from quant_edai.processing.spark.dedup_job import DeduplicationAndSchemaEvolutionJob
    logger.info(f"Running Deduplication & Schema Evolution ({engine}) from {source_dir} to {target_dir} (dataset_id={dataset_id})")
    job = DeduplicationAndSchemaEvolutionJob(source_dir=source_dir, target_dir=target_dir, dataset_id=dataset_id)
    stats = job.run(engine=engine)
    return stats


def task_resample_gold_bars(**kwargs) -> dict:
    """Resample Silver ticks into Gold 1m and Daily bars."""
    source_dir = _dataset_root(kwargs)
    source_ticks = os.path.join(source_dir, "stg_market_ticks")
    gold_1m = os.path.join(source_dir, "gold_market_bars_1m")
    gold_daily = os.path.join(source_dir, "gold_market_bars_daily")
    engine = get_dag_param(kwargs, "SPARK_ENGINE") or get_dag_param(kwargs, "ENGINE", "auto")
    dataset_id = get_dag_param(kwargs, "DATASET_ID")

    from quant_edai.processing.spark.resample_job import SparkResampleJob
    logger.info(f"Running Spark Resampler ({engine}) from {source_ticks} to {gold_1m} and {gold_daily} (dataset_id={dataset_id})")
    job = SparkResampleJob(source_ticks_dir=source_ticks, gold_1m_dir=gold_1m, gold_daily_dir=gold_daily, dataset_id=dataset_id)
    stats = job.run(engine=engine)

    # Capture Iceberg snapshot IDs for lineage and audit
    mode = str(get_dag_param(kwargs, "MODE", "smoke")).strip().lower()
    is_integration = mode in {"integration", "full"}
    try:
        from pyiceberg.catalog import load_catalog

        rest_url = get_dag_param(kwargs, "ICEBERG_REST_URL", "http://iceberg-rest:8181")
        minio_cfg = get_minio_credentials(kwargs)
        cat = load_catalog("rest", **{
            "type": "rest",
            "uri": rest_url,
            "s3.endpoint": minio_cfg["endpoint"],
            "s3.access-key-id": minio_cfg["access_key"],
            "s3.secret-access-key": minio_cfg["secret_key"],
        })
        snap_map = {}
        table_errors = {}
        for tbl_name in ["silver.stg_market_ticks", "gold.fact_daily_ohlcv", "gold.fact_market_bars_1m"]:
            try:
                t = cat.load_table(tbl_name)
                curr = t.current_snapshot()
                if curr:
                    snap_map[tbl_name] = curr.snapshot_id
            except Exception as tbl_err:
                table_errors[tbl_name] = str(tbl_err)
                logger.warning(f"Could not read Iceberg snapshot for {tbl_name}: {tbl_err}")
        stats["iceberg_snapshots"] = snap_map
        if table_errors:
            stats["iceberg_snapshot_errors"] = table_errors
        logger.info(f"Recorded Iceberg snapshot IDs: {snap_map}")
        if is_integration and not snap_map:
            raise RuntimeError(
                f"Iceberg snapshot capture produced 0 snapshots in MODE={mode} "
                f"(errors={table_errors})"
            )
    except Exception as e:
        logger.error(f"Could not capture Iceberg snapshots via pyiceberg: {e}")
        if is_integration:
            raise
        stats["iceberg_snapshot_error"] = str(e)

    return stats


def task_scd2_dimension(**kwargs) -> dict:
    """Build SCD Type 2 dimension table for dim_companies."""
    source_dir = _dataset_root(kwargs)
    source_file = os.path.join(source_dir, "dim_companies", "dim_companies.parquet")
    target_dir = os.path.join(source_dir, "gold_dim_companies")
    engine = get_dag_param(kwargs, "SPARK_ENGINE") or get_dag_param(kwargs, "ENGINE", "auto")

    from quant_edai.processing.spark.scd2_builder import SCD2DimensionBuilder
    logger.info(f"Running SCD2 Dimension Builder ({engine}) from {source_file} to {target_dir}")
    builder = SCD2DimensionBuilder(source_file=source_file, target_dir=target_dir)
    return builder.run(engine=engine)


def task_iceberg_compaction(**kwargs) -> dict:
    """Execute Iceberg binpack compaction on raw_market_ohlcv."""
    source_dir = _dataset_root(kwargs)
    table_dir = os.path.join(source_dir, "raw_market_ohlcv")
    compacted_dir = os.path.join(source_dir, "compacted_market_ohlcv")
    engine = get_dag_param(kwargs, "SPARK_ENGINE") or get_dag_param(kwargs, "ENGINE", "auto")

    from quant_edai.processing.spark.iceberg_compaction import IcebergCompactionJob
    logger.info(f"Running Iceberg Binpack Compaction ({engine}) on {table_dir}")
    job = IcebergCompactionJob(table_dir=table_dir, compacted_dir=compacted_dir)
    return job.run(engine=engine)


def task_quality_gate_gold(**kwargs) -> dict:
    """Run Quality Gate for Gold market data: strictly validates both 1m bars and Daily bars."""
    source_dir = _dataset_root(kwargs)
    gold_daily_path = Path(source_dir) / "gold_market_bars_daily"
    gold_1m_path = Path(source_dir) / "gold_market_bars_1m"

    # Strictly require both Gold datasets to exist - NO fallback to Silver or Bronze
    if not gold_daily_path.exists():
        raise FileNotFoundError(
            f"Gold Quality Gate FAILED: missing gold_market_bars_daily at {gold_daily_path}. "
            "DP2 Resample must produce gold_market_bars_daily."
        )
    if not gold_1m_path.exists():
        raise FileNotFoundError(
            f"Gold Quality Gate FAILED: missing gold_market_bars_1m at {gold_1m_path}. "
            "DP2 Resample must produce gold_market_bars_1m."
        )

    # 1. Validate 1-minute Gold bars: rows > 0 and column split_id exists
    try:
        df_1m = pd.read_parquet(gold_1m_path)
    except Exception as exc:
        raise RuntimeError(f"Gold Quality Gate FAILED: unable to read gold_market_bars_1m: {exc}") from exc

    if len(df_1m) == 0:
        raise ValueError(f"Gold Quality Gate FAILED: gold_market_bars_1m at {gold_1m_path} is empty (0 rows).")
    if "split_id" not in df_1m.columns:
        raise ValueError(f"Gold Quality Gate FAILED: gold_market_bars_1m missing required column 'split_id'.")

    # 2. Validate Daily Gold bars: rows > 0 and run Great Expectations suite (trade_date, exchange, close_price, etc.)
    try:
        df_daily = pd.read_parquet(gold_daily_path)
    except Exception as exc:
        raise RuntimeError(f"Gold Quality Gate FAILED: unable to read gold_market_bars_daily: {exc}") from exc

    if len(df_daily) == 0:
        raise ValueError(f"Gold Quality Gate FAILED: gold_market_bars_daily at {gold_daily_path} is empty (0 rows).")

    suite_path = repo_path("configs", "quality", "suite_gold_market_data.json")
    doc_out = repo_path("evidence", "phase3", "dp2_gx_report.md")

    from quant_edai.quality.gx_runner import run_gx_checkpoint
    logger.info(f"Running Gold Quality Gate on daily bars against {suite_path} (repo={repo_root()})")
    results = run_gx_checkpoint(data_path=str(gold_daily_path), suite_path=suite_path, doc_out_path=doc_out)

    results["gold_1m_bars_count"] = len(df_1m)
    results["gold_1m_has_split_id"] = True
    results["gold_daily_bars_count"] = len(df_daily)

    # Save consolidated metrics
    evidence_dir = Path(repo_path("evidence", "phase3"))
    evidence_dir.mkdir(parents=True, exist_ok=True)
    with open(evidence_dir / "dp2_silver_gold_metrics.json", "w") as f:
        json.dump(results, f, indent=2)

    if not results.get("success", False):
        raise ValueError(f"Gold Quality Gate failed on daily bars: {results.get('unsuccessful_expectations')} failed expectations")
    return results


try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator

    with DAG(
        dag_id="dag_dp2_silver_gold",
        default_args=default_args,
        description="DP2: Silver & Gold Lakehouse Processing (Dedup -> SCD2 -> Compaction -> Quality Gate)",
        schedule_interval="@daily",
        start_date=datetime(2026, 1, 1),
        catchup=False,
        max_active_runs=1,
        tags=["phase3", "silver", "gold", "scd2", "compaction", "gx"],
    ) as dag:
        dedup_task = PythonOperator(
            task_id="dedup_and_evolve_schema",
            python_callable=task_dedup_and_evolve,
            pool="spark_pool",
        )

        resample_task = PythonOperator(
            task_id="resample_gold_bars",
            python_callable=task_resample_gold_bars,
            pool="spark_pool",
        )

        scd2_task = PythonOperator(
            task_id="scd2_dimension_builder",
            python_callable=task_scd2_dimension,
            pool="spark_pool",
        )

        compaction_task = PythonOperator(
            task_id="iceberg_binpack_compaction",
            python_callable=task_iceberg_compaction,
            pool="spark_pool",
        )

        quality_task = PythonOperator(
            task_id="quality_gate_gold",
            python_callable=task_quality_gate_gold,
        )

        # DP2: dedup → resample Gold bars + SCD2 + compaction → GX on Gold/Silver
        dedup_task >> [resample_task, scd2_task, compaction_task] >> quality_task

except ImportError:
    logger.info("Airflow package not installed in environment; DAG definition available in Airflow container.")
