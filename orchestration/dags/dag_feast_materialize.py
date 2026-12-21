"""DAG: Feast Feature Store Materialization Pipeline.

Materializes the Gold feature file of the requested dataset into Redis.
The master DAG triggers this after DP3 and does not wait for it.
Satisfies Rubric M2-09.
"""

from __future__ import annotations

from datetime import datetime, timedelta
import logging
import os

logger = logging.getLogger("FeastMaterializeDAG")

default_args = {
    "owner": "quant_mlops",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


def dag_run_conf(context: dict) -> dict:
    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) or {}
    return conf if isinstance(conf, dict) else {}


def feast_materialize_kwargs(conf: dict | None) -> dict:
    """Dataset id from the DAG conf wins over the current-run pointer."""
    from quant_edai.common.dataset_paths import gold_feature_parquet

    conf = conf or {}
    dataset_id = str(conf.get("DATASET_ID") or "").strip() or os.environ.get("DATASET_ID") or None
    out_dir = conf.get("OUT_DIR") or os.environ.get("OUT_DIR", "/tmp/lakehouse_source")
    kwargs = {"out_dir": out_dir}
    if dataset_id:
        kwargs["dataset_id"] = dataset_id
        kwargs["source_parquet"] = str(gold_feature_parquet(out_dir, dataset_id))
    return kwargs


def task_apply_feast_schema(**kwargs) -> dict:
    """Apply Feast schema, entities, and feature views."""
    from quant_edai.ml.feast.feast_manager import FeastFeatureStoreManager
    manager = FeastFeatureStoreManager(**feast_materialize_kwargs(dag_run_conf(kwargs)))
    res = manager.apply_definitions()
    logger.info("Feast definitions applied: %s", res)
    return res


def task_materialize_to_redis(**kwargs) -> dict:
    """Materialize the latest feature row of each ticker for this dataset."""
    from quant_edai.ml.feast.feast_manager import FeastFeatureStoreManager
    manager = FeastFeatureStoreManager(**feast_materialize_kwargs(dag_run_conf(kwargs)))
    stats = manager.materialize(out_file="evidence/phase4/feast_materialize_metrics.json")
    logger.info("Materialized %s tickers to online store.", stats.get("materialized_tickers_count"))
    return stats


try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator

    with DAG(
        dag_id="dag_feast_materialize",
        default_args=default_args,
        description="Feast Materialize: Lakehouse Gold Features -> Redis Online Store",
        schedule_interval="@daily",
        start_date=datetime(2026, 1, 1),
        catchup=False,
        max_active_runs=1,
        tags=["phase4", "mlops", "feast", "redis"],
    ) as dag:
        apply_task = PythonOperator(
            task_id="apply_feast_schema",
            python_callable=task_apply_feast_schema,
        )

        materialize_task = PythonOperator(
            task_id="materialize_to_redis",
            python_callable=task_materialize_to_redis,
        )

        apply_task >> materialize_task

except ImportError:
    logger.info("Airflow package not installed in environment; DAG definition available in Airflow container.")
