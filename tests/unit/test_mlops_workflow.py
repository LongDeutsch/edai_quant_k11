"""MLOps wiring: Feast after DP3, IS/OOS drift, candidate retrain.

These tests use path resolution, missing files, and the split column.
They do not invent a price panel and they do not stub a successful Redis write.
"""

from __future__ import annotations

import importlib
import inspect
import sys
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from quant_edai.common.dataset_paths import gold_feature_parquet
from quant_edai.ml.drift_api import DriftSplitError, run_drift_analysis, run_is_oos_drift, split_is_oos
from quant_edai.ml.feast.feast_manager import FeastFeatureStoreManager
from quant_edai.ml.trainer import model_artifact_name
from quant_edai.serving.dashboard.dashboard_service import ReplayController

REPO = Path(__file__).resolve().parents[2]
DAG_DIR = REPO / "orchestration" / "dags"


def _dag(module_name: str):
    if str(DAG_DIR) not in sys.path:
        sys.path.insert(0, str(DAG_DIR))
    return importlib.import_module(module_name)


def test_feast_conf_selects_the_dataset_gold_file():
    feast = _dag("dag_feast_materialize")
    selected = feast.feast_materialize_kwargs(
        {"DATASET_ID": "ds_canonical_4y_eval_s05", "OUT_DIR": "/data/lake"}
    )
    expected = gold_feature_parquet("/data/lake", "ds_canonical_4y_eval_s05")
    assert Path(selected["source_parquet"]) == expected
    assert selected["dataset_id"] == "ds_canonical_4y_eval_s05"


def test_feast_manager_uses_requested_dataset_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("MODE", "smoke")
    manager = FeastFeatureStoreManager(dataset_id="ds_run", out_dir=str(tmp_path))
    assert Path(manager.source_parquet) == gold_feature_parquet(tmp_path, "ds_run")


def test_integration_feast_missing_file_raises(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("MODE", "integration")
    monkeypatch.delenv("REDIS_ENABLED", raising=False)
    monkeypatch.delenv("REDIS_URL", raising=False)
    manager = FeastFeatureStoreManager(
        dataset_id="ds_run",
        out_dir=str(tmp_path),
    )
    with pytest.raises(RuntimeError, match="missing"):
        manager.materialize(out_file=str(tmp_path / "feast.json"))
    assert manager._local_cache == {}
    assert not (tmp_path / "feast.json").exists()


def test_smoke_feast_missing_file_writes_no_tickers(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("MODE", "smoke")
    monkeypatch.delenv("REDIS_ENABLED", raising=False)
    monkeypatch.delenv("REDIS_URL", raising=False)
    manager = FeastFeatureStoreManager(dataset_id="ds_run", out_dir=str(tmp_path))
    stats = manager.materialize(out_file=str(tmp_path / "feast.json"))
    assert stats["status"] == "PASSED_SIMULATED"
    assert stats["materialized_tickers_count"] == 0
    assert stats["tickers"] == []


def test_master_summary_does_not_wait_for_feast():
    master = _dag("dag_e2e_quant_pipeline")
    assert master.FEAST_WAIT_FOR_COMPLETION is False
    assert master.FEAST_TRIGGER_TASK_ID not in master.MASTER_SUCCESS_CHAIN
    assert master.MASTER_SUCCESS_CHAIN[-2:] == (
        "trigger_dp4_clickhouse_sync",
        "verify_e2e_summary",
    )
    summary = master.task_verify_e2e_summary(
        dag_run=SimpleNamespace(conf={"DATASET_ID": "ds_run", "MODE": "integration"})
    )
    assert "dag_feast_materialize" not in summary["phases_executed"]
    assert summary["non_blocking"] == ["dag_feast_materialize"]
    source = Path(master.__file__).read_text(encoding="utf-8")
    assert "wait_for_completion=FEAST_WAIT_FOR_COMPLETION" in source
    assert "dp3_task >> feast_task" in source
    assert "dp4_task >> summary_task" in source
    dag = getattr(master, "dag", None)
    if dag is not None:
        feast = dag.get_task(master.FEAST_TRIGGER_TASK_ID)
        summary_task = dag.get_task("verify_e2e_summary")
        assert feast.downstream_task_ids == set()
        assert master.FEAST_TRIGGER_TASK_ID not in summary_task.upstream_task_ids


def test_official_drift_missing_file_does_not_write_a_report(tmp_path: Path):
    report = tmp_path / "drift.json"
    with pytest.raises(DriftSplitError, match="missing"):
        run_drift_analysis(
            out_file=str(report),
            simulate_drift=False,
            dataset_id="ds_absent",
            out_dir=str(tmp_path),
        )
    assert not report.exists()


def test_drift_fails_when_one_split_is_absent(tmp_path: Path):
    for present in ("IS", "OOS"):
        path = tmp_path / f"only_{present}.parquet"
        pd.DataFrame({"split_id": [present]}).to_parquet(path)
        with pytest.raises(DriftSplitError, match="both split_id"):
            run_is_oos_drift(out_file=str(tmp_path / "drift.json"), features_path=str(path))


def test_both_splits_without_drift_skip_training(tmp_path: Path):
    drift = _dag("dag_drift_retrain")
    path = tmp_path / "features.parquet"
    pd.DataFrame({"split_id": ["IS", "OOS"]}).to_parquet(path)
    report = run_is_oos_drift(out_file=str(tmp_path / "drift.json"), features_path=str(path))
    assert report["simulate_drift"] is False
    assert report["retrain_recommended"] is False
    assert report["reference_split"] == "IS"
    assert report["current_split"] == "OOS"
    assert drift.branch_on_drift(report) == drift.SKIP_TASK_ID
    assert drift.task_skip_model_retrain()["trained"] is False


def test_drift_branch_trains_only_when_recommended():
    drift = _dag("dag_drift_retrain")
    assert drift.simulate_drift_enabled({}) is False
    assert drift.simulate_drift_enabled({"SIMULATE_DRIFT": "true"}) is True
    assert drift.branch_on_drift({"retrain_recommended": False}) == drift.SKIP_TASK_ID
    assert drift.branch_on_drift({"retrain_recommended": True}) == drift.RETRAIN_TASK_ID


def test_drift_retrain_is_a_candidate_and_does_not_touch_the_ensemble():
    drift = _dag("dag_drift_retrain")
    source = inspect.getsource(drift)
    assert "persist_ensemble_approval" not in source
    assert "candidate_only=True" in inspect.getsource(drift.task_trigger_model_retrain)
    assert model_artifact_name(True) == "champion_model.joblib"
    assert model_artifact_name(False) == "candidate_model.joblib"
    features, labels = drift.drift_dataset_paths(
        {"DATASET_ID": "ds_run", "OUT_DIR": "/data/lake"}
    )
    assert features == str(gold_feature_parquet("/data/lake", "ds_run"))
    assert labels == "/data/lake/runs/ds_run/label_ticker_daily_return"


def test_split_without_a_split_column_is_rejected():
    with pytest.raises(DriftSplitError, match="split_id"):
        split_is_oos(pd.DataFrame({"event_timestamp": ["2026-01-01"]}))


def test_replay_page_does_not_call_redis_or_kserve():
    page = (REPO / "src/quant_edai/serving/dashboard/pages/3_Real_Time_Trading.py").read_text(
        encoding="utf-8"
    )
    lowered = page.lower()
    assert "kserve" not in lowered
    assert "redis" not in lowered
    worker = inspect.getsource(ReplayController.start_replay).lower()
    assert "kserve" not in worker
    assert "redis" not in worker
    assert "get_online_features" not in worker
