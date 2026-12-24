"""Property-Based Idempotency Test Suite using Hypothesis.

Covers Rubric EDAI-2 R31:
  Idempotency testing using property-based testing (`hypothesis`) to verify that
  statistical drift metrics, quantitative alpha metrics, FastAPI feature retrieval,
  and trained ML model predictions produce strictly consistent outputs across
  repeated invocations on arbitrary generated inputs.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import MagicMock

import joblib
import numpy as np
import pytest
from fastapi.testclient import TestClient
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from quant_edai.ml.drift_api import calculate_ks, calculate_psi
from quant_edai.quant.metrics import calculate_ic
from quant_edai.serving import api_feature_fetch


# ==============================================================================
# Reusable Hypothesis Strategies
# ==============================================================================

finite_float = st.floats(
    min_value=-1e4,
    max_value=1e4,
    allow_nan=False,
    allow_infinity=False,
)

non_empty_float_list = st.lists(finite_float, min_size=5, max_size=50)

ticker_strategy = st.text(
    alphabet="abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ",
    min_size=1,
    max_size=8,
)


# ==============================================================================
# 1. Statistical Drift (PSI & KS) Idempotency
# ==============================================================================


@settings(max_examples=50, deadline=None)
@given(expected=non_empty_float_list, actual=non_empty_float_list)
def test_calculate_psi_idempotency_and_invariants(expected: List[float], actual: List[float]):
    """Calling calculate_psi repeatedly on identical inputs must return identical non-negative values."""
    exp_arr = np.asarray(expected, dtype=float)
    act_arr = np.asarray(actual, dtype=float)

    r1 = calculate_psi(exp_arr, act_arr)
    r2 = calculate_psi(exp_arr, act_arr)
    r3 = calculate_psi(exp_arr.copy(), act_arr.copy())

    assert r1 == r2 == r3
    assert r1 >= 0.0
    assert calculate_psi(exp_arr, exp_arr) == 0.0


@settings(max_examples=50, deadline=None)
@given(expected=non_empty_float_list, actual=non_empty_float_list)
def test_calculate_ks_idempotency_and_bounds(expected: List[float], actual: List[float]):
    """Calling calculate_ks repeatedly on identical inputs must return identical bounded (stat, pval)."""
    exp_arr = np.asarray(expected, dtype=float)
    act_arr = np.asarray(actual, dtype=float)

    r1 = calculate_ks(exp_arr, act_arr)
    r2 = calculate_ks(exp_arr, act_arr)
    r3 = calculate_ks(exp_arr.copy(), act_arr.copy())

    assert r1 == r2 == r3
    stat, pval = r1
    assert 0.0 <= stat <= 1.0
    assert 0.0 <= pval <= 1.0


# ==============================================================================
# 2. Quantitative Metrics (`calculate_ic`) Idempotency
# ==============================================================================


@settings(max_examples=50, deadline=None)
@given(
    pair=st.integers(min_value=3, max_value=40).flatmap(
        lambda n: st.tuples(
            st.lists(finite_float, min_size=n, max_size=n),
            st.lists(finite_float, min_size=n, max_size=n),
        )
    )
)
def test_calculate_ic_idempotency_and_bounds(pair: tuple[List[float], List[float]]):
    """Information Coefficient must be deterministic across repeated calls and bounded in [-1, 1]."""
    alpha, returns = pair
    r1 = calculate_ic(alpha, returns)
    r2 = calculate_ic(alpha, returns)
    r3 = calculate_ic(list(alpha), list(returns))

    assert r1 == r2 == r3
    assert -1.0 - 1e-9 <= r1 <= 1.0 + 1e-9


# ==============================================================================
# 3. FastAPI Feature Fetch Case-Normalization & Read Idempotency
# ==============================================================================


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(raw_ticker=ticker_strategy)
def test_feature_fetch_api_idempotency(monkeypatch: pytest.MonkeyPatch, raw_ticker: str):
    """Repeated GET /v1/features/{ticker} across case variants must return identical features."""
    norm = raw_ticker.upper()
    record: Dict[str, Any] = {
        "ticker_symbol": norm,
        "close_price": 150.25,
        "sma_20": 148.0,
        "sma_50": 142.5,
        "sma_ratio_20_50": 1.0386,
        "rsi_14d": 54.0,
        "macd_12_26": 0.9,
        "macd_signal_9": 0.7,
        "macd_histogram": 0.2,
        "rolling_volatility_30d": 0.21,
        "intraday_return_1d": 0.005,
        "rolling_vwap_5m": 150.1,
        "rolling_volatility_5m": 0.003,
        "intraday_vwap_spread": 0.001,
        "last_updated": "2026-12-13T10:00:00+00:00",
    }

    mgr = MagicMock()
    mgr.get_online_features.return_value = {"records": [record]}
    monkeypatch.setattr(api_feature_fetch, "manager", mgr)
    # This test checks response idempotency. Keep it independent of a
    # FEATURE_API_KEY that another test or local .env may have loaded.
    monkeypatch.delenv("FEATURE_API_KEY", raising=False)
    client = TestClient(api_feature_fetch.app)

    resp_raw = client.get(f"/v1/features/{raw_ticker}")
    resp_lower = client.get(f"/v1/features/{raw_ticker.lower()}")
    resp_upper = client.get(f"/v1/features/{raw_ticker.upper()}")

    assert resp_raw.status_code == 200
    assert resp_lower.status_code == 200
    assert resp_upper.status_code == 200

    b1, b2, b3 = resp_raw.json(), resp_lower.json(), resp_upper.json()
    assert b1["ticker_symbol"] == b2["ticker_symbol"] == b3["ticker_symbol"] == norm
    assert b1["features"] == b2["features"] == b3["features"]


# ==============================================================================
# 4. Trained ML Model Prediction Idempotency
# ==============================================================================

_CHAMPION_PATH = Path("models/champion_model.joblib")
_SCALER_PATH = Path("models/scaler.joblib")
_MODEL_CACHE: Dict[str, Any] = {}


def _load_champion_bundle():
    """Lazy-load LightGBM champion model & scaler on demand (never at pytest collection time)."""
    if "loaded" not in _MODEL_CACHE:
        bundle = joblib.load(_CHAMPION_PATH) if _CHAMPION_PATH.exists() else None
        if isinstance(bundle, dict):
            model = bundle.get("model")
            scaler = bundle.get("scaler") or (
                joblib.load(_SCALER_PATH) if _SCALER_PATH.exists() else None
            )
            feature_names = bundle.get("features")
        else:
            model = bundle
            scaler = joblib.load(_SCALER_PATH) if _SCALER_PATH.exists() else None
            feature_names = None
        _MODEL_CACHE["loaded"] = (model, scaler, feature_names)
    return _MODEL_CACHE["loaded"]


@pytest.mark.skipif(
    not _CHAMPION_PATH.exists(),
    reason="Trained champion_model.joblib not found in models/",
)
@settings(max_examples=40, deadline=None)
@given(
    features=st.lists(
        st.floats(min_value=-1000.0, max_value=1000.0, allow_nan=False, allow_infinity=False),
        min_size=10,
        max_size=10,
    )
)
def test_trained_model_prediction_idempotency(features: List[float]):
    """Model inference on the same 10-feature vector must produce identical probabilities across runs."""
    import pandas as pd

    loaded_model, loaded_scaler, feature_names = _load_champion_bundle()
    if loaded_model is None or loaded_scaler is None:
        pytest.skip("Trained champion_model.joblib / scaler.joblib could not be loaded")

    if feature_names and len(feature_names) == len(features):
        x_in = pd.DataFrame([features], columns=feature_names)
        x_in_copy = pd.DataFrame([list(features)], columns=feature_names)
    else:
        x_in = np.asarray([features], dtype=float)
        x_in_copy = x_in.copy()

    x_scaled = loaded_scaler.transform(x_in)

    p1 = loaded_model.predict_proba(x_scaled)
    p2 = loaded_model.predict_proba(x_scaled)
    p3 = loaded_model.predict_proba(loaded_scaler.transform(x_in_copy))

    assert np.array_equal(p1, p2)
    assert np.array_equal(p1, p3)
    assert np.all(p1 >= 0.0) and np.all(p1 <= 1.0)
    assert np.isclose(float(np.sum(p1)), 1.0, atol=1e-6)
