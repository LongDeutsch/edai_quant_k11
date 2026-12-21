"""Unit tests for Batch A FEATURE_API_KEY auth middleware on FeatureFetchAPI."""

from __future__ import annotations

from unittest.mock import patch

from fastapi.testclient import TestClient

from quant_edai.serving import api_feature_fetch as api_mod

client = TestClient(api_mod.app)

_MOCK_FEATURE_RESPONSE = {
    "records": [
        {
            "ticker_symbol": "AAPL",
            "close_price": 225.5,
            "sma_20": 220.1,
            "sma_50": 215.0,
        }
    ]
}


def test_auth_disabled_when_env_unset(monkeypatch):
    """When FEATURE_API_KEY is unset (local dev), endpoints remain open."""
    monkeypatch.delenv("FEATURE_API_KEY", raising=False)
    with patch.object(api_mod.manager, "get_online_features", return_value=_MOCK_FEATURE_RESPONSE):
        resp = client.get("/v1/features/AAPL")
    assert resp.status_code == 200
    assert resp.json()["ticker_symbol"] == "AAPL"


def test_missing_or_wrong_api_key_returns_401(monkeypatch):
    """When FEATURE_API_KEY is set, missing or wrong headers must return 401."""
    monkeypatch.setenv("FEATURE_API_KEY", "test-secret-key-batch-a")

    resp_missing = client.get("/v1/features/AAPL")
    assert resp_missing.status_code == 401
    assert "API key" in resp_missing.json()["detail"]

    resp_wrong = client.get("/v1/features/AAPL", headers={"X-API-Key": "wrong-key"})
    assert resp_wrong.status_code == 401

    resp_bad_bearer = client.get(
        "/v1/features/AAPL", headers={"Authorization": "Bearer wrong-key"}
    )
    assert resp_bad_bearer.status_code == 401

    resp_batch = client.post("/v1/features/batch", json={"tickers": ["AAPL"]})
    assert resp_batch.status_code == 401


def test_valid_x_api_key_and_bearer_succeed(monkeypatch):
    """Valid X-API-Key or Authorization: Bearer header grants access."""
    monkeypatch.setenv("FEATURE_API_KEY", "test-secret-key-batch-a")

    with patch.object(api_mod.manager, "get_online_features", return_value=_MOCK_FEATURE_RESPONSE):
        r1 = client.get("/v1/features/AAPL", headers={"X-API-Key": "test-secret-key-batch-a"})
        r2 = client.get(
            "/v1/features/AAPL",
            headers={"Authorization": "Bearer test-secret-key-batch-a"},
        )
        r3 = client.post(
            "/v1/features/batch",
            json={"tickers": ["AAPL"]},
            headers={"X-API-Key": "test-secret-key-batch-a"},
        )

    assert r1.status_code == 200
    assert r2.status_code == 200
    assert r3.status_code == 200
    assert r3.json()["found_count"] == 1


def test_health_probes_exempt_from_api_key(monkeypatch):
    """Health probes (/health, /health/ready, /health/live) must bypass auth."""
    monkeypatch.setenv("FEATURE_API_KEY", "test-secret-key-batch-a")

    with patch.object(api_mod.manager, "ping_redis", return_value=True):
        assert client.get("/health/live").status_code == 200
        assert client.get("/health").status_code == 200
        assert client.get("/health/ready").status_code == 200

    with patch.object(api_mod.manager, "ping_redis", return_value=False):
        assert client.get("/health").status_code == 503
        assert client.get("/health/ready").status_code == 503
