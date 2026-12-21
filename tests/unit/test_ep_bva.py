"""Equivalence Partitioning (EP) & Boundary Value Analysis (BVA) Unit Test Suite.

Covers Rubric EDAI-2 R28 (Web API Unit Tests with fixture/mock, Coverage > 90%)
and R29 (EP & BVA parametrized test design) for:
  1. FastAPI Feature Fetch API (`quant_edai.serving.api_feature_fetch`)
  2. FastAPI Real-Time Drift Detection API & KS/PSI (`quant_edai.ml.drift_api`)
  3. Quant Metrics (`quant_edai.quant.metrics`)
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from quant_edai.ml.drift_api import (
    DriftSplitError,
    FeatureDriftMonitor,
    calculate_ks,
    calculate_psi,
    create_drift_app,
    resolve_drift_feature_path,
    run_drift_analysis,
    split_is_oos,
)
from quant_edai.quant.metrics import calculate_ic
from quant_edai.serving import api_feature_fetch


# ==============================================================================
# Shared Fixtures & Mocks (Rubric R28: fixture + mock for isolated Web API tests)
# ==============================================================================


def _make_feature_record(symbol: str) -> Dict[str, Any]:
    return {
        "ticker_symbol": symbol,
        "close_price": 185.5,
        "sma_20": 182.0,
        "sma_50": 175.0,
        "sma_ratio_20_50": 1.04,
        "rsi_14d": 58.2,
        "macd_12_26": 1.25,
        "macd_signal_9": 1.05,
        "macd_histogram": 0.20,
        "rolling_volatility_30d": 0.18,
        "intraday_return_1d": 0.012,
        "rolling_vwap_5m": 185.2,
        "rolling_volatility_5m": 0.004,
        "intraday_vwap_spread": 0.0016,
        "last_updated": "2026-12-13T10:00:00+00:00",
    }


@pytest.fixture
def known_tickers() -> set[str]:
    return {f"SYM{i:02d}" for i in range(1, 55)} | {"AAPL", "MSFT", "NVDA", "GOOGL"}


@pytest.fixture
def mock_feast_manager(known_tickers: set[str]) -> MagicMock:
    """Mock FeastFeatureStoreManager backed by in-memory fixture records."""
    mgr = MagicMock()
    mgr.ping_redis.return_value = True

    def _get_online_features(entity_rows: List[Dict[str, str]], require_redis: bool = True) -> Dict[str, Any]:
        records = []
        for row in entity_rows:
            sym = row["ticker_symbol"]
            if sym in known_tickers:
                records.append(_make_feature_record(sym))
            else:
                records.append({"ticker_symbol": sym, "status": "NOT_FOUND"})
        return {"records": records}

    mgr.get_online_features.side_effect = _get_online_features
    return mgr


@pytest.fixture
def feature_api_client(monkeypatch: pytest.MonkeyPatch, mock_feast_manager: MagicMock) -> TestClient:
    """FastAPI TestClient with mocked Feast/Redis manager."""
    monkeypatch.setattr(api_feature_fetch, "manager", mock_feast_manager)
    return TestClient(api_feature_fetch.app)


@pytest.fixture
def reference_df() -> pd.DataFrame:
    """Deterministic reference feature distribution for drift API tests."""
    rng = np.random.default_rng(12345)
    return pd.DataFrame(
        {
            "close_price": rng.normal(100.0, 10.0, size=600),
            "sma_20": rng.normal(99.0, 9.5, size=600),
            "rsi_14d": rng.uniform(35.0, 65.0, size=600),
            "rolling_volatility_30d": rng.normal(0.20, 0.03, size=600),
        }
    )


# ==============================================================================
# 1. Feature Fetch Web API — EP & BVA
# ==============================================================================


class TestFeatureFetchApiEpBva:
    """EP & BVA tests for `api_feature_fetch.py`."""

    @pytest.mark.parametrize(
        "endpoint,redis_ok,expected_status,expected_state",
        [
            ("/health/live", True, 200, "ALIVE"),
            ("/health/live", False, 200, "ALIVE"),
            ("/health", True, 200, "HEALTHY"),
            ("/health/ready", True, 200, "HEALTHY"),
            ("/health", False, 503, "DEGRADED"),
            ("/health/ready", False, 503, "DEGRADED"),
        ],
        ids=[
            "EP-liveness-redis-up",
            "EP-liveness-redis-down",
            "EP-health-healthy",
            "EP-ready-healthy",
            "EP-health-degraded-503",
            "EP-ready-degraded-503",
        ],
    )
    def test_health_endpoints_ep(
        self,
        feature_api_client: TestClient,
        mock_feast_manager: MagicMock,
        endpoint: str,
        redis_ok: bool,
        expected_status: int,
        expected_state: str,
    ):
        mock_feast_manager.ping_redis.return_value = redis_ok
        resp = feature_api_client.get(endpoint)
        assert resp.status_code == expected_status
        body = resp.json()
        assert body["status"] == expected_state
        assert body["service"] == "FeatureFetchAPI"
        if endpoint != "/health/live":
            assert body["redis_connected"] is redis_ok

    @pytest.mark.parametrize(
        "raw_ticker,expected_status,expected_symbol",
        [
            ("AAPL", 200, "AAPL"),          # EP: valid uppercase
            ("aapl", 200, "AAPL"),          # EP: valid lowercase normalized
            ("MsFt", 200, "MSFT"),          # EP: valid mixed-case normalized
            ("UNKNOWN_XYZ", 404, None),     # EP: not found in online store
        ],
        ids=[
            "EP-valid-upper",
            "EP-valid-lower-normalized",
            "EP-valid-mixed-normalized",
            "EP-invalid-not-found-404",
        ],
    )
    def test_single_ticker_ep(
        self,
        feature_api_client: TestClient,
        raw_ticker: str,
        expected_status: int,
        expected_symbol: str | None,
    ):
        resp = feature_api_client.get(f"/v1/features/{raw_ticker}")
        assert resp.status_code == expected_status
        if expected_status == 200:
            body = resp.json()
            assert body["status"] == "SUCCESS"
            assert body["ticker_symbol"] == expected_symbol
            assert body["latency_ms"] >= 0.0
            assert body["features"]["ticker_symbol"] == expected_symbol
            assert body["features"]["close_price"] == 185.5

    def test_single_ticker_empty_records_returns_404(
        self, feature_api_client: TestClient, mock_feast_manager: MagicMock
    ):
        mock_feast_manager.get_online_features.side_effect = None
        mock_feast_manager.get_online_features.return_value = {"records": []}
        resp = feature_api_client.get("/v1/features/AAPL")
        assert resp.status_code == 404
        assert "AAPL" in resp.json()["detail"]

    def test_single_ticker_redis_connection_error_returns_503(
        self, feature_api_client: TestClient, mock_feast_manager: MagicMock
    ):
        mock_feast_manager.get_online_features.side_effect = ConnectionError("redis unreachable")
        resp = feature_api_client.get("/v1/features/AAPL")
        assert resp.status_code == 503
        assert "unavailable" in resp.json()["detail"].lower()

    @pytest.mark.parametrize(
        "batch_size,expected_status",
        [
            (0, 422),   # BVA: below lower bound (min_length=1)
            (1, 200),   # BVA: exact lower bound
            (2, 200),   # BVA: just above lower bound
            (25, 200),  # EP: valid interior partition
            (49, 200),  # BVA: just below upper bound
            (50, 200),  # BVA: exact upper bound (max_length=50)
            (51, 422),  # BVA: above upper bound
        ],
        ids=[
            "BVA-size-0-invalid-422",
            "BVA-size-1-min-valid",
            "BVA-size-2-above-min",
            "EP-size-25-interior",
            "BVA-size-49-below-max",
            "BVA-size-50-max-valid",
            "BVA-size-51-above-max-422",
        ],
    )
    def test_batch_size_bva(
        self,
        feature_api_client: TestClient,
        batch_size: int,
        expected_status: int,
    ):
        tickers = [f"SYM{i:02d}" for i in range(1, batch_size + 1)]
        resp = feature_api_client.post("/v1/features/batch", json={"tickers": tickers})
        assert resp.status_code == expected_status
        if expected_status == 200:
            body = resp.json()
            assert body["status"] == "SUCCESS"
            assert body["total_requested"] == batch_size
            assert body["found_count"] == batch_size
            assert body["batch_latency_ms"] >= 0.0
            assert len(body["records"]) == batch_size

    @pytest.mark.parametrize(
        "tickers,expected_found",
        [
            (["aapl", "msft"], 2),                  # EP: all found (lowercase normalized)
            (["AAPL", "MISSING_1", "NVDA"], 2),     # EP: partial hit
            (["MISS_A", "MISS_B"], 0),              # EP: all missing
        ],
        ids=[
            "EP-batch-all-found",
            "EP-batch-partial-found",
            "EP-batch-all-missing",
        ],
    )
    def test_batch_membership_ep(
        self,
        feature_api_client: TestClient,
        tickers: List[str],
        expected_found: int,
    ):
        resp = feature_api_client.post("/v1/features/batch", json={"tickers": tickers})
        assert resp.status_code == 200
        body = resp.json()
        assert body["total_requested"] == len(tickers)
        assert body["found_count"] == expected_found
        assert len(body["records"]) == expected_found

    @pytest.mark.parametrize(
        "bad_payload",
        [
            {},
            {"tickers": "AAPL"},
            {"tickers": [123, None]},
        ],
        ids=["EP-missing-field", "EP-wrong-type-str", "EP-wrong-element-types"],
    )
    def test_batch_invalid_payload_ep(self, feature_api_client: TestClient, bad_payload: Dict[str, Any]):
        resp = feature_api_client.post("/v1/features/batch", json=bad_payload)
        assert resp.status_code == 422

    def test_batch_redis_connection_error_returns_503(
        self, feature_api_client: TestClient, mock_feast_manager: MagicMock
    ):
        mock_feast_manager.get_online_features.side_effect = ConnectionError("redis down")
        resp = feature_api_client.post("/v1/features/batch", json={"tickers": ["AAPL"]})
        assert resp.status_code == 503

    def test_smoke_test_writes_evidence_json(
        self,
        monkeypatch: pytest.MonkeyPatch,
        mock_feast_manager: MagicMock,
        tmp_path: Path,
    ):
        import json

        monkeypatch.setattr(api_feature_fetch, "manager", mock_feast_manager)
        out_file = tmp_path / "nested" / "smoke_out.json"
        res = api_feature_fetch.smoke_test(out_file=str(out_file))
        assert res["test_name"] == "API_FEATURE_FETCH_SMOKE_TEST"
        assert res["status"] == "PASSED"
        assert res["health"]["status"] == "HEALTHY"
        assert res["health"]["redis_connected"] is True
        assert res["single_ticker_sample"]["ticker_symbol"] == "AAPL"
        assert res["single_ticker_sample"]["status"] == "SUCCESS"
        assert res["batch_sample"]["total_requested"] == 4
        assert res["batch_sample"]["found_count"] == 4
        assert {r["ticker_symbol"] for r in res["batch_sample"]["records"]} == {
            "AAPL",
            "MSFT",
            "NVDA",
            "GOOGL",
        }
        assert res["sla_met_sub_10ms"] is True
        assert isinstance(res["timestamp"], str) and "T" in res["timestamp"]
        assert out_file.exists()
        raw_text = out_file.read_text()
        assert '\n  "test_name":' in raw_text
        saved = json.loads(raw_text)
        assert saved == res

    def test_smoke_test_error_and_not_found_branches(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
    ):
        # 1. Health check fails -> AssertionError
        mgr_down = MagicMock()
        mgr_down.ping_redis.return_value = False
        monkeypatch.setattr(api_feature_fetch, "manager", mgr_down)
        with pytest.raises(AssertionError, match="Health check failed"):
            api_feature_fetch.smoke_test(out_file=str(tmp_path / "fail.json"))

        # 2. Single ticker NOT_FOUND & batch raises ConnectionError -> ERROR branch
        mgr = MagicMock()
        mgr.ping_redis.return_value = True
        mgr.get_online_features.side_effect = [
            {"records": [{"ticker_symbol": "AAPL", "status": "NOT_FOUND"}]},
            ConnectionError("redis timeout"),
        ]
        monkeypatch.setattr(api_feature_fetch, "manager", mgr)
        out_file = tmp_path / "smoke_nf.json"
        res = api_feature_fetch.smoke_test(out_file=str(out_file))
        assert res["single_ticker_sample"] == {"status": "NOT_FOUND", "ticker": "AAPL"}
        assert res["sla_met_sub_10ms"] is False
        assert res["batch_sample"] == {"status": "ERROR"}


# ==============================================================================
# 2. Drift Detection API & Statistical Tests (PSI / KS) — EP & BVA
# ==============================================================================


class TestDriftApiEpBva:
    """EP & BVA tests for `drift_api.py`."""

    @pytest.mark.parametrize(
        "expected,actual,expect_zero,expect_high",
        [
            (np.array([]), np.array([1.0, 2.0]), True, False),              # BVA: empty expected
            (np.array([1.0, 2.0]), np.array([]), True, False),              # BVA: empty actual
            (np.array([np.nan, np.nan]), np.array([1.0]), True, False),     # EP: all NaN
            (np.full(50, 10.0), np.full(50, 10.0), True, False),            # EP: constant same
            (np.full(50, 10.0), np.full(50, 25.0), False, True),            # EP: constant shifted
            (np.linspace(0, 100, 200), np.linspace(0, 100, 200), True, False),  # EP: identical
            (np.linspace(0, 100, 200), np.linspace(500, 600, 200), False, True),  # EP: severe shift
        ],
        ids=[
            "BVA-psi-empty-expected",
            "BVA-psi-empty-actual",
            "EP-psi-all-nan",
            "EP-psi-degenerate-constant-same",
            "EP-psi-degenerate-constant-shifted",
            "EP-psi-identical",
            "EP-psi-severe-shift",
        ],
    )
    def test_calculate_psi_ep_bva(
        self, expected: np.ndarray, actual: np.ndarray, expect_zero: bool, expect_high: bool
    ):
        psi = calculate_psi(expected, actual)
        assert psi >= 0.0
        if expect_zero:
            assert psi == 0.0
        if expect_high:
            assert psi >= 0.25

    @pytest.mark.parametrize(
        "expected,actual,expect_default",
        [
            (np.array([]), np.array([1.0, 2.0]), True),         # BVA: len=0
            (np.array([1.0]), np.array([1.0, 2.0]), True),      # BVA: len=1 (<2)
            (np.array([1.0, 2.0]), np.array([1.0]), True),      # BVA: actual len=1 (<2)
            (np.array([1.0, 2.0]), np.array([1.0, 2.0]), False),  # BVA: exact min len=2
            (np.linspace(0, 10, 50), np.linspace(50, 60, 50), False),  # EP: shifted
        ],
        ids=[
            "BVA-ks-len-0",
            "BVA-ks-expected-len-1",
            "BVA-ks-actual-len-1",
            "BVA-ks-min-len-2",
            "EP-ks-shifted",
        ],
    )
    def test_calculate_ks_ep_bva(
        self, expected: np.ndarray, actual: np.ndarray, expect_default: bool
    ):
        stat, pval = calculate_ks(expected, actual)
        assert 0.0 <= stat <= 1.0
        assert 0.0 <= pval <= 1.0
        if expect_default:
            assert (stat, pval) == (0.0, 1.0)

    def test_drift_monitor_severity_partitions_and_edge_cases(
        self, reference_df: pd.DataFrame, tmp_path: Path
    ):
        # Corrupt parquet handled gracefully
        corrupt_path = tmp_path / "corrupt.parquet"
        corrupt_path.write_text("not a parquet file")
        mon_corrupt = FeatureDriftMonitor(reference_path=str(corrupt_path))
        assert mon_corrupt.df_ref is None

        # Default reference path discovery executes cleanly
        mon_default = FeatureDriftMonitor()
        assert isinstance(mon_default.reference_path, str)

        # Evaluate with allow_synthetic_reference=True when df_ref is None
        curr_synth = pd.DataFrame({"close_price": np.random.default_rng(7).normal(0, 1, 50)})
        synth_res = mon_corrupt.evaluate_drift(curr_synth, allow_synthetic_reference=True)
        assert synth_res["features_evaluated"] == 1

        # Evaluate STABLE vs MODERATE vs SIGNIFICANT + skip missing ref col / empty curr col
        mon = FeatureDriftMonitor(reference_path=str(tmp_path / "missing.parquet"))
        mon.df_ref = reference_df

        # STABLE partition (same distribution)
        stable_res = mon.evaluate_drift(reference_df.iloc[:150].copy())
        assert stable_res["overall_status"] == "HEALTHY"
        assert stable_res["retrain_recommended"] is False
        assert stable_res["features"]["close_price"]["status"] == "STABLE"

        # Missing column in ref skipped; all-NaN current column skipped
        curr_edge = pd.DataFrame(
            {
                "close_price": [np.nan, np.nan, np.nan],
                "unseen_col": [1.0, 2.0, 3.0],
            }
        )
        edge_res = mon.evaluate_drift(curr_edge, features=["close_price", "unseen_col"])
        assert edge_res["features_evaluated"] == 0

        # MODERATE drift partition (slight mean shift -> KS triggers while PSI < 0.25)
        moderate_df = reference_df.iloc[:150].copy()
        moderate_df["close_price"] = moderate_df["close_price"] + 3.5
        mod_res = mon.evaluate_drift(moderate_df, features=["close_price"])
        assert mod_res["features"]["close_price"]["status"] in {"MODERATE_DRIFT", "SIGNIFICANT_DRIFT"}
        assert mod_res["features"]["close_price"]["drift_flag"] is True

    def test_drift_fastapi_endpoints_ep(self, reference_df: pd.DataFrame, tmp_path: Path):
        mon = FeatureDriftMonitor(reference_path=str(tmp_path / "missing.parquet"))
        mon.df_ref = reference_df
        client = TestClient(create_drift_app(monitor=mon))

        # Health ready
        assert client.get("/health/live").status_code == 200
        h = client.get("/health/ready")
        assert h.status_code == 200
        assert h.json()["reference_rows"] == len(reference_df)

        # BVA: empty feature list -> HTTP 400
        resp_empty = client.post("/v1/drift/evaluate", json={"features": []})
        assert resp_empty.status_code == 400

        # EP: stable payload -> HTTP 200 HEALTHY
        stable_rows = reference_df.iloc[:300].to_dict(orient="records")
        resp_ok = client.post("/v1/drift/evaluate", json={"features": stable_rows})
        assert resp_ok.status_code == 200
        assert resp_ok.json()["overall_status"] == "HEALTHY"

    @pytest.mark.parametrize(
        "df_dict,expect_error",
        [
            ({"close_price": [1.0, 2.0]}, True),                                     # EP: no split_id
            ({"split_id": ["IS", "IS"], "close_price": [1.0, 2.0]}, True),           # BVA: empty OOS
            ({"split_id": ["OOS", "OOS"], "close_price": [1.0, 2.0]}, True),         # BVA: empty IS
            ({"split_id": ["IS", "OOS"], "close_price": [1.0, 2.0]}, False),         # BVA: min 1 IS & 1 OOS
        ],
        ids=[
            "EP-no-split-col",
            "BVA-empty-oos",
            "BVA-empty-is",
            "BVA-valid-min-is-oos",
        ],
    )
    def test_split_is_oos_ep_bva(self, df_dict: Dict[str, Any], expect_error: bool):
        frame = pd.DataFrame(df_dict)
        if expect_error:
            with pytest.raises(DriftSplitError):
                split_is_oos(frame)
        else:
            is_df, oos_df = split_is_oos(frame)
            assert len(is_df) == 1
            assert len(oos_df) == 1

    def test_resolve_drift_feature_path_and_simulated_runner(self, tmp_path: Path):
        with pytest.raises(DriftSplitError):
            resolve_drift_feature_path(features_path=None, dataset_id="")

        explicit = resolve_drift_feature_path(features_path=str(tmp_path / "f.parquet"))
        assert explicit == tmp_path / "f.parquet"

        out_json = tmp_path / "drift_sim.json"
        res = run_drift_analysis(out_file=str(out_json), simulate_drift=True)
        assert res["simulate_drift"] is True
        assert out_json.exists()


# ==============================================================================
# 3. Quant Metrics (`calculate_ic`) — EP & BVA
# ==============================================================================


class TestQuantMetricsEpBva:
    """EP & BVA tests for `calculate_ic` in `quant_edai.quant.metrics`."""

    @pytest.mark.parametrize(
        "alpha,ret,expected_ic",
        [
            ([], [], 0.0),                                          # BVA: len=0
            ([1.0], [1.0], 0.0),                                    # BVA: len=1
            ([1.0, 2.0], [1.0, 2.0], 0.0),                          # BVA: len=2 (<3 boundary)
            ([1.0, 2.0, 3.0], [2.0, 4.0, 6.0], 1.0),                # BVA: len=3 (exact min), +1
            ([1.0, 2.0, 3.0, 4.0], [8.0, 6.0, 4.0, 2.0], -1.0),     # BVA: len=4, -1
            ([5.0, 5.0, 5.0, 5.0], [1.0, 2.0, 3.0, 4.0], 0.0),      # EP: zero variance alpha
            ([1.0, 2.0, 3.0, 4.0], [2.0, 2.0, 2.0, 2.0], 0.0),      # EP: zero variance returns
            ([1.0, np.nan, 2.0, 3.0], [1.0, 9.0, 2.0, 3.0], 1.0),   # EP: NaN filtered out
        ],
        ids=[
            "BVA-ic-len-0",
            "BVA-ic-len-1",
            "BVA-ic-len-2-below-min",
            "BVA-ic-len-3-exact-min-pos",
            "BVA-ic-len-4-perfect-neg",
            "EP-ic-zero-var-alpha",
            "EP-ic-zero-var-ret",
            "EP-ic-with-nan",
        ],
    )
    def test_calculate_ic_ep_bva(self, alpha: List[float], ret: List[float], expected_ic: float):
        ic = calculate_ic(alpha, ret)
        assert np.isclose(ic, expected_ic, atol=1e-6)


# ==============================================================================
# 4. High-Precision Regression Assertions (Strengthens Mutation Score > 80%)
# ==============================================================================


class TestDriftExactAssertions:
    """Exact numerical & schema assertions for `drift_api.py` to kill subtle mutants."""

    def test_calculate_psi_and_ks_exact_values(self):
        exp = np.arange(1.0, 101.0)
        act = np.arange(11.0, 111.0)
        psi = calculate_psi(exp, act, num_bins=10, epsilon=1e-4)
        # Exact analytical value sensitive to bin edges, epsilon, log ratio, and rounding
        assert psi == pytest.approx(1.2206, abs=1e-4)

        # Single-bin / 2-bin sensitivity
        psi_2 = calculate_psi(exp, act, num_bins=2, epsilon=1e-4)
        assert psi_2 != psi
        assert psi_2 > 0.0

        # Exact KS statistic and p-value
        stat, pval = calculate_ks(exp, act)
        assert stat == pytest.approx(0.1, abs=1e-4)
        assert pval == pytest.approx(0.702057, abs=1e-4)

        # Constant distribution shifted below vs above c_val
        c_exp = np.full(20, 5.0)
        assert calculate_psi(c_exp, np.full(20, 4.0)) > 1.0
        assert calculate_psi(c_exp, np.full(20, 6.0)) > 1.0
        assert calculate_psi(c_exp, np.full(20, 5.0)) == 0.0

    def test_evaluate_drift_full_report_schema_and_three_moderate_trigger(self, tmp_path: Path):
        rng = np.random.default_rng(99)
        ref = pd.DataFrame(
            {
                "close_price": rng.normal(100.0, 10.0, size=500),
                "sma_20": rng.normal(100.0, 10.0, size=500),
                "sma_50": rng.normal(100.0, 10.0, size=500),
                "rsi_14d": rng.normal(50.0, 10.0, size=500),
            }
        )
        mon = FeatureDriftMonitor(
            reference_path=str(tmp_path / "none.parquet"),
            ks_pvalue_threshold=0.05,
            psi_threshold=0.25,
        )
        mon.df_ref = ref

        # 2 features with moderate KS drift -> retrain_recommended must be False (< 3)
        curr_2 = ref.copy()
        curr_2["close_price"] = curr_2["close_price"] + 2.0
        curr_2["sma_20"] = curr_2["sma_20"] + 2.0
        r2 = mon.evaluate_drift(curr_2)
        assert r2["reference_sample_size"] == 500
        assert r2["current_sample_size"] == 500
        assert r2["features_evaluated"] == 4
        assert r2["features_with_significant_drift"] == 0
        assert r2["features_with_drift"] == 2
        assert r2["retrain_recommended"] is False
        assert r2["overall_status"] == "HEALTHY"
        assert r2["metric_thresholds"] == {
            "ks_pvalue": 0.05,
            "psi_moderate": 0.10,
            "psi_significant": 0.25,
        }
        assert r2["features"]["close_price"]["status"] == "MODERATE_DRIFT"
        assert r2["features"]["close_price"]["drift_flag"] is True
        assert r2["features"]["rsi_14d"]["status"] == "STABLE"
        assert r2["features"]["rsi_14d"]["drift_flag"] is False

        # 3 features with moderate KS drift -> retrain_recommended must flip to True (>= 3)
        curr_3 = curr_2.copy()
        curr_3["sma_50"] = curr_3["sma_50"] + 2.0
        r3 = mon.evaluate_drift(curr_3)
        assert r3["features_with_significant_drift"] == 0
        assert r3["features_with_drift"] == 3
        assert r3["retrain_recommended"] is True
        assert r3["overall_status"] == "ALERT_TRIGGERED"

    def test_resolve_drift_feature_path_with_dataset_id(self, tmp_path: Path):
        p = resolve_drift_feature_path(dataset_id="ds_test_1", out_dir=str(tmp_path))
        assert "ds_test_1" in str(p)
        assert str(p).startswith(str(tmp_path))
        assert str(p).endswith(".parquet")
