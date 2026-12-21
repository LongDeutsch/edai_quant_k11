"""DAG: Feature drift monitoring and candidate retraining.

This DAG is not on the master schedule. simulate_drift is off unless the
run conf sets SIMULATE_DRIFT=true. A recommended retrain writes a candidate
model and does not change the approved ensemble.
"""

from __future__ import annotations

from datetime import datetime, timedelta
import logging
import os
from pathlib import Path

logger = logging.getLogger("DriftRetrainDAG")

default_args = {
    "owner": "quant_mlops",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

RETRAIN_TASK_ID = "trigger_model_retrain"
SKIP_TASK_ID = "skip_model_retrain"
DRIFT_TASK_ID = "evaluate_feature_drift"


def dag_run_conf(context: dict) -> dict:
    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) or {}
    return conf if isinstance(conf, dict) else {}


def simulate_drift_enabled(conf: dict | None) -> bool:
    """Only an explicit conf flag turns the smoke injector on."""
    raw = (conf or {}).get("SIMULATE_DRIFT", False)
    if isinstance(raw, bool):
        return raw
    return str(raw).strip().lower() in {"1", "true", "yes"}


def drift_dataset_paths(conf: dict | None) -> tuple[str | None, str | None]:
    """Feature parquet and label directory for the dataset named in the conf."""
    from quant_edai.common.dataset_paths import gold_feature_parquet

    conf = conf or {}
    dataset_id = str(conf.get("DATASET_ID") or "").strip() or os.environ.get("DATASET_ID") or None
    out_dir = conf.get("OUT_DIR") or os.environ.get("OUT_DIR", "/tmp/lakehouse_source")
    if not dataset_id:
        return None, None
    features = str(gold_feature_parquet(out_dir, dataset_id))
    labels = str(Path(out_dir) / "runs" / dataset_id / "label_ticker_daily_return")
    return features, labels


def branch_on_drift(drift_metrics: dict | None = None, **kwargs) -> str:
    """Train only when the drift report recommends it."""
    if drift_metrics is None:
        ti = kwargs.get("ti")
        pulled = ti.xcom_pull(task_ids=DRIFT_TASK_ID) if ti is not None and hasattr(ti, "xcom_pull") else None
        drift_metrics = pulled or {}
    if drift_metrics.get("retrain_recommended"):
        return RETRAIN_TASK_ID
    return SKIP_TASK_ID


def task_evaluate_feature_drift(**kwargs) -> dict:
    """KS and PSI of OOS against IS for the dataset in the run conf."""
    from quant_edai.ml.drift_api import run_drift_analysis

    conf = dag_run_conf(kwargs)
    features_path, _labels = drift_dataset_paths(conf)
    dataset_id = str(conf.get("DATASET_ID") or "").strip() or os.environ.get("DATASET_ID")
    out_dir = conf.get("OUT_DIR") or os.environ.get("OUT_DIR", "/tmp/lakehouse_source")
    drift_metrics = run_drift_analysis(
        out_file="evidence/phase4/drift_detection_metrics.json",
        simulate_drift=simulate_drift_enabled(conf),
        features_path=features_path,
        dataset_id=dataset_id,
        out_dir=out_dir,
    )
    logger.info(
        "Drift assessment: %s, retrain=%s",
        drift_metrics.get("overall_status"),
        drift_metrics.get("retrain_recommended"),
    )
    return drift_metrics


def task_skip_model_retrain(**kwargs) -> dict:
    """Healthy drift ends the DAG without training."""
    return {"status": "SKIPPED", "trained": False, "candidate_role": None}


def task_trigger_model_retrain(**kwargs) -> dict:
    """Train a candidate from this dataset. Do not promote it or edit the ensemble."""
    from quant_edai.ml.trainer import run_training_pipeline

    features_path, labels_path = drift_dataset_paths(dag_run_conf(kwargs))
    summary = run_training_pipeline(
        out_file="evidence/phase4/candidate_model_summary.json",
        features_path=features_path,
        labels_path=labels_path,
        candidate_only=True,
    )
    logger.info("Candidate training completed: status=%s", summary.get("status"))
    return summary


try:
    from airflow import DAG
    from airflow.operators.python import BranchPythonOperator, PythonOperator

    with DAG(
        dag_id="dag_drift_retrain",
        default_args=default_args,
        description="MLOps: Statistical Drift Detection -> Candidate Model Retraining",
        schedule_interval=None,
        start_date=datetime(2026, 1, 1),
        catchup=False,
        max_active_runs=1,
        tags=["phase4", "mlops", "drift", "mlflow"],
    ) as dag:
        eval_drift = PythonOperator(
            task_id=DRIFT_TASK_ID,
            python_callable=task_evaluate_feature_drift,
        )

        branch = BranchPythonOperator(
            task_id="branch_on_drift",
            python_callable=branch_on_drift,
        )

        retrain_model = PythonOperator(
            task_id=RETRAIN_TASK_ID,
            python_callable=task_trigger_model_retrain,
        )

        skip_model = PythonOperator(
            task_id=SKIP_TASK_ID,
            python_callable=task_skip_model_retrain,
        )

        eval_drift >> branch
        branch >> retrain_model
        branch >> skip_model

except ImportError:
    logger.info("Airflow package not present in current Python environment. Running in standalone local mode.")
