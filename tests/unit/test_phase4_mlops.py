"""Unit tests for Phase 4: Feast, MLflow Model Registry, KFP v2, KServe v2, Feature API, and Drift Detection.

All serving tests enforce fail-closed behavior (HTTP 503 when Redis, model files, or reference data are missing)
with zero synthetic/seed data fallbacks.
"""

from datetime import datetime, timezone
import json
from pathlib import Path
import time
import numpy as np
import pandas as pd
import pytest
import yaml

from quant_edai.ml.feast.entities import ticker_symbol
from quant_edai.ml.feast.feature_views import fv_ticker_technical_indicators
from quant_edai.ml.feast.feast_manager import FeastFeatureStoreManager
from quant_edai.ml.trainer import QuantModelTrainer
from quant_edai.ml.kfp.pipeline import KFPExecutionEngine, compile_kfp_pipeline
from quant_edai.serving import api_feature_fetch
from quant_edai.serving.mock_kserve_v2 import create_kserve_app, ModelRegistry
from quant_edai.ml.drift_api import calculate_psi, calculate_ks, create_drift_app, FeatureDriftMonitor


def test_feast_entity_and_feature_view_definitions():
    """Verify Feast entity and feature view definitions match FeastManager schema (M2-09, #8)."""
    assert ticker_symbol.name == "ticker_symbol"
    assert ticker_symbol.join_key == "ticker_symbol"

    assert fv_ticker_technical_indicators.name == "fv_ticker_technical_indicators"
    assert len(fv_ticker_technical_indicators.entities) == 1
    assert fv_ticker_technical_indicators.entities[0] == "ticker_symbol"

    field_names = [f.name for f in fv_ticker_technical_indicators.schema]
    required_features = [
        "close_price",
        "sma_20",
        "sma_50",
        "sma_ratio_20_50",
        "rsi_14d",
        "macd_12_26",
        "macd_signal_9",
        "macd_histogram",
        "rolling_volatility_30d",
        "intraday_return_1d",
    ]
    for rf in required_features:
        assert rf in field_names, f"Missing field in FeatureView: {rf}"

    # Verify event_timestamp and created audit fields on source (M1-34)
    assert fv_ticker_technical_indicators.source.timestamp_field == "event_timestamp"
    assert fv_ticker_technical_indicators.source.created_timestamp_column == "created"


def test_feast_manager_fail_closed_and_auto_reconnect(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Verify FeastFeatureStoreManager fails closed when Redis is unreachable and retries after cooldown (#2)."""
    monkeypatch.setenv("REDIS_ENABLED", "1")
    monkeypatch.delenv("REDIS_URL", raising=False)
    # Point to an unreachable port so we never silently serve synthetic AAPL=185.5 data
    manager = FeastFeatureStoreManager(
        redis_host="127.0.0.1",
        redis_port=1,
        source_parquet=str(tmp_path / "missing.parquet"),
        socket_timeout=0.1,
        reconnect_cooldown_sec=0.05,
    )
    assert manager._local_cache == {}, "Feast manager must never seed fake AAPL=185.5 features"
    assert manager.ping_redis(force_reconnect=True) is False
    with pytest.raises(ConnectionError, match="Redis online feature store unreachable"):
        manager.get_online_features("AAPL")

    # Verify reconnect cooldown expires and does not permanently lock via _redis_checked
    assert not hasattr(manager, "_redis_checked")
    first_fail_ts = manager._last_redis_failure_ts
    assert first_fail_ts is not None
    time.sleep(0.06)
    assert manager.get_redis_client() is None
    assert manager._last_redis_failure_ts > first_fail_ts


def test_walk_forward_split_no_lookahead_bias():
    """Verify chronological walk-forward split (80/10/10) eliminates look-ahead bias (M2-11)."""
    dates = pd.date_range("2026-01-01", periods=100, freq="D")
    records = []
    for d in dates:
        for ticker in ["AAPL", "MSFT"]:
            records.append({
                "ticker_symbol": ticker,
                "join_date": d.strftime("%Y-%m-%d"),
                "event_timestamp": d,
                "close_price": 100.0,
                "sma_20": 100.0,
                "sma_50": 100.0,
                "sma_ratio_20_50": 1.0,
                "rsi_14d": 50.0,
                "macd_12_26": 0.0,
                "macd_signal_9": 0.0,
                "macd_histogram": 0.0,
                "rolling_volatility_30d": 0.2,
                "intraday_return_1d": 0.01,
                "direction_label": 1,
            })
    df = pd.DataFrame(records)

    trainer = QuantModelTrainer()
    df_train, df_val, df_test = trainer.temporal_walk_forward_split(df)

    assert len(df_train) == 80 * 2
    assert len(df_val) == 10 * 2
    assert len(df_test) == 10 * 2

    assert df_train["join_date"].max() < df_val["join_date"].min()
    assert df_val["join_date"].max() < df_test["join_date"].min()


def test_quant_trainer_and_mlflow_registry(tmp_path: Path):
    """Verify baseline LR + LightGBM training logs real model binary, aliases & SHA-256 to MLflow Registry (#5)."""
    from mlflow.tracking import MlflowClient

    dates = pd.date_range("2026-01-01", periods=60, freq="D")
    rng = np.random.default_rng(42)
    n = len(dates)
    df = pd.DataFrame({
        "join_date": [d.strftime("%Y-%m-%d") for d in dates],
        "close_price": rng.uniform(100, 200, n),
        "sma_20": rng.uniform(100, 200, n),
        "sma_50": rng.uniform(100, 200, n),
        "sma_ratio_20_50": rng.uniform(0.9, 1.1, n),
        "rsi_14d": rng.uniform(30, 70, n),
        "macd_12_26": rng.uniform(-2, 2, n),
        "macd_signal_9": rng.uniform(-2, 2, n),
        "macd_histogram": rng.uniform(-1, 1, n),
        "rolling_volatility_30d": rng.uniform(0.1, 0.4, n),
        "intraday_return_1d": rng.uniform(-0.03, 0.03, n),
        "direction_label": rng.choice([0, 1], size=n),
    })

    mlflow_db = f"sqlite:///{tmp_path / 'mlflow_test.db'}"
    trainer = QuantModelTrainer(
        models_dir=str(tmp_path / "models"),
        mlflow_tracking_uri=mlflow_db,
    )
    results = trainer.train_models(df.iloc[:40], df.iloc[40:50], df.iloc[50:])

    assert "baseline" in results and "champion" in results
    assert Path(results["artifacts"]["baseline_path"]).exists()
    assert Path(results["artifacts"]["champion_path"]).exists()
    assert results["provenance"]["training_data_sha256"]

    mlflow_info = results["mlflow"]
    assert mlflow_info["status"] == "LOGGED"
    assert mlflow_info["registered_model_name"] == "quant_equity_direction_lgbm"
    assert mlflow_info["registered_model_version"] is not None
    assert "production" in mlflow_info["aliases"]
    assert "champion" in mlflow_info["aliases"]

    # Confirm MLflow Registry actually stored the model alias and run tags
    client = MlflowClient(tracking_uri=mlflow_db)
    mv = client.get_model_version_by_alias("quant_equity_direction_lgbm", "production")
    assert mv.run_id == mlflow_info["run_id"]


def test_kfp_pipeline_no_redundant_execution_and_sdk_compile(tmp_path: Path):
    """Verify KFP v2 compiles valid IR YAML and local run executes 1x load and 1x train (#4)."""
    yaml_out = tmp_path / "quant_training_pipeline.yaml"
    compiled = compile_kfp_pipeline(yaml_out)
    assert compiled.exists()
    ir = yaml.safe_load(compiled.read_text(encoding="utf-8"))
    assert "pipelineInfo" in ir and ir["pipelineInfo"]["name"] == "quant-equity-direction-training"

    # Build real parquet inputs for local artifact-passing execution
    dates = pd.date_range("2026-01-01", periods=50, freq="D")
    rng = np.random.default_rng(7)
    n = len(dates)
    df_feat = pd.DataFrame({
        "ticker_symbol": ["AAPL"] * n,
        "trade_date": [d.strftime("%Y-%m-%d") for d in dates],
        "close_price": rng.uniform(150, 200, n),
        "sma_20": rng.uniform(150, 200, n),
        "sma_50": rng.uniform(150, 200, n),
        "sma_ratio_20_50": rng.uniform(0.95, 1.05, n),
        "rsi_14d": rng.uniform(35, 65, n),
        "macd_12_26": rng.uniform(-1, 1, n),
        "macd_signal_9": rng.uniform(-1, 1, n),
        "macd_histogram": rng.uniform(-0.5, 0.5, n),
        "rolling_volatility_30d": rng.uniform(0.1, 0.3, n),
        "intraday_return_1d": rng.uniform(-0.02, 0.02, n),
    })
    df_lbl = pd.DataFrame({
        "ticker_symbol": ["AAPL"] * n,
        "label_date": [d.strftime("%Y-%m-%d") for d in dates],
        "direction_label": rng.choice([0, 1], size=n),
        "daily_return_fwd": rng.uniform(-0.02, 0.02, n),
    })
    feat_p = tmp_path / "feat.parquet"
    lbl_p = tmp_path / "lbl.parquet"
    df_feat.to_parquet(feat_p, index=False)
    df_lbl.to_parquet(lbl_p, index=False)

    trainer = QuantModelTrainer(
        features_path=str(feat_p),
        labels_path=str(lbl_p),
        models_dir=str(tmp_path / "models"),
        mlflow_tracking_uri=f"sqlite:///{tmp_path / 'kfp_mlflow.db'}",
    )

    # Instrument call counters to prove 1x load and 1x train
    load_calls = 0
    train_calls = 0
    orig_load = trainer.load_and_prepare_dataset
    orig_train = trainer.train_models

    def counted_load():
        nonlocal load_calls
        load_calls += 1
        return orig_load()

    def counted_train(*args, **kwargs):
        nonlocal train_calls
        train_calls += 1
        return orig_train(*args, **kwargs)

    trainer.load_and_prepare_dataset = counted_load  # type: ignore[method-assign]
    trainer.train_models = counted_train  # type: ignore[method-assign]

    engine = KFPExecutionEngine(
        mode="local",
        trainer=trainer,
        work_dir=tmp_path / "kfp_work",
        kfp_yaml_path=yaml_out,
    )
    summary = engine.run_pipeline(out_file=str(tmp_path / "kfp_exec.json"))

    assert summary["status"] == "SUCCESS"
    assert load_calls == 1, f"Expected 1x data load across 4 steps, got {load_calls}"
    assert train_calls == 1, f"Expected 1x model training across 4 steps, got {train_calls}"
    assert summary["steps"][3]["mlflow_registration"]["status"] == "LOGGED"


def test_kserve_v2_fail_closed_and_real_canary_routing(tmp_path: Path):
    """Verify KServe v2 returns 503 when models are missing and routes 80/20 with real models (#3)."""
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient

    # 1. Fail-closed check when models do not exist (NO random.uniform fallback!)
    empty_reg = ModelRegistry(
        champion_path=str(tmp_path / "missing_champ.joblib"),
        baseline_path=str(tmp_path / "missing_base.joblib"),
        scaler_path=str(tmp_path / "missing_scaler.joblib"),
    )
    app_unready = create_kserve_app(champion_weight=0.8, registry=empty_reg)
    c_unready = TestClient(app_unready)
    assert c_unready.get("/v2/health/live").status_code == 200
    assert c_unready.get("/v2/health/ready").status_code == 503
    assert c_unready.get("/v2/models/quant-test-model").json()["ready"] is False
    sample_feat = [100.0, 99.0, 98.0, 1.01, 55.0, 0.5, 0.4, 0.1, 0.2, 0.01]
    resp_503 = c_unready.post(
        "/v2/models/quant-test-model/infer",
        json={"id": "unready-1", "inputs": [{"name": "features", "shape": [1, 10], "datatype": "FP64", "data": [sample_feat]}]},
    )
    assert resp_503.status_code == 503

    # 2. Verify real trained models in models/ serve 80/20 canary traffic cleanly
    app = create_kserve_app(champion_weight=0.8)
    client = TestClient(app)
    assert client.get("/v2/health/live").status_code == 200
    assert client.get("/v2/health/ready").status_code == 200

    meta = client.get("/v2/models/quant-test-model").json()
    assert meta["ready"] is True
    assert meta["canary_split"]["v1-champion"] == 0.8
    assert meta["canary_split"]["v2-challenger"] == 0.2

    versions = set()
    for i in range(50):
        resp = client.post(
            "/v2/models/quant-test-model/infer",
            json={
                "id": f"test-{i}",
                "inputs": [{"name": "features", "shape": [1, 10], "datatype": "FP64", "data": [sample_feat]}],
            },
        )
        assert resp.status_code == 200
        data = resp.json()
        assert len(data["outputs"]) == 2
        versions.add(data["model_version"])

    assert "v1-champion" in versions
    assert "v2-challenger" in versions


def test_feature_fetch_api_fail_closed_when_redis_down(monkeypatch: pytest.MonkeyPatch):
    """Verify FeatureFetchAPI returns HTTP 503 on /health and /v1/features when Redis is down (#2, #7)."""
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient

    unreachable_mgr = FeastFeatureStoreManager(
        redis_host="127.0.0.1",
        redis_port=1,
        socket_timeout=0.1,
    )
    monkeypatch.setattr(api_feature_fetch, "manager", unreachable_mgr)
    client = TestClient(api_feature_fetch.app)

    assert client.get("/health/live").status_code == 200
    h_resp = client.get("/health")
    assert h_resp.status_code == 503
    assert h_resp.json()["status"] == "DEGRADED"
    assert h_resp.json()["redis_connected"] is False

    assert client.get("/v1/features/AAPL").status_code == 503
    assert client.post("/v1/features/batch", json={"tickers": ["AAPL", "MSFT"]}).status_code == 503


def test_statistical_drift_detection_ks_psi_and_fail_closed(tmp_path: Path):
    """Verify KS/PSI out-of-range tail capture and fail-closed HTTP 503 when reference missing (#7)."""
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient

    rng = np.random.default_rng(42)
    ref = rng.normal(loc=100.0, scale=10.0, size=1000)

    # 1. Identical distribution: PSI < 0.10, KS p-value > 0.05
    same = rng.normal(loc=100.0, scale=10.0, size=500)
    assert calculate_psi(ref, same) < 0.10
    assert calculate_ks(ref, same)[1] > 0.05

    # 2. Extreme out-of-range shift (completely above max(ref)): [-inf, +inf] must detect huge PSI
    extreme_shift = rng.normal(loc=500.0, scale=5.0, size=500)
    psi_extreme = calculate_psi(ref, extreme_shift)
    assert psi_extreme > 1.0, f"Out-of-range tail values must produce high PSI, got {psi_extreme}"

    # 3. Missing reference must fail closed (no synthetic N(0, 1) comparison)
    empty_monitor = FeatureDriftMonitor(reference_path=str(tmp_path / "does_not_exist.parquet"))
    assert empty_monitor.df_ref is None
    with pytest.raises(RuntimeError, match="Reference dataset not loaded"):
        empty_monitor.evaluate_drift(pd.DataFrame({"close_price": extreme_shift}))

    drift_app = create_drift_app(monitor=empty_monitor)
    client = TestClient(drift_app)
    assert client.get("/health/live").status_code == 200
    assert client.get("/health").status_code == 503
    assert client.post("/v1/drift/evaluate", json={"features": [{"close_price": 150.0}]}).status_code == 503

    # 4. Loaded reference evaluates drift asynchronously and returns HTTP 200
    df_ref = pd.DataFrame({
        "close_price": ref,
        "rsi_14d": rng.uniform(40, 60, size=1000),
    })
    empty_monitor.df_ref = df_ref
    assert client.get("/health").status_code == 200
    eval_resp = client.post(
        "/v1/drift/evaluate",
        json={"features": [{"close_price": float(v), "rsi_14d": 92.0} for v in extreme_shift[:50]]},
    )
    assert eval_resp.status_code == 200
    report = eval_resp.json()
    assert report["overall_status"] == "ALERT_TRIGGERED"
    assert report["retrain_recommended"] is True
    assert report["features"]["close_price"]["status"] == "SIGNIFICANT_DRIFT"
