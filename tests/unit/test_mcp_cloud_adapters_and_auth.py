"""Unit tests for Stage 3 cloud-ready MCP adapters & pure ASGI MCP_API_KEY auth."""

from __future__ import annotations

import asyncio
from unittest.mock import MagicMock, patch

import pytest
from starlette.applications import Starlette
from starlette.responses import JSONResponse
from starlette.routing import Route
from starlette.testclient import TestClient

from quant_edai.mcp_server.adapters import (
    FeastQuantFeaturesAdapter,
    MLPredictionAdapter,
    RetrievalBackendAdapter,
)
from quant_edai.mcp_server.auth import MCPApiKeyMiddleware


def _make_dummy_app(api_key: str | None = "secret-mcp-key"):
    async def health(request):
        return JSONResponse({"status": "ALIVE"})

    async def sse(request):
        return JSONResponse({"event": "connected"})

    base = Starlette(
        routes=[
            Route("/health", health),
            Route("/health/live", health),
            Route("/health/ready", health),
            Route("/sse", sse),
        ]
    )
    return MCPApiKeyMiddleware(base, api_key=api_key)


def test_mcp_auth_middleware_enforces_key_and_exempts_health():
    client = TestClient(_make_dummy_app("mcp-test-secret"))

    # Health endpoints are always exempt
    assert client.get("/health").status_code == 200
    assert client.get("/health/live").status_code == 200
    assert client.get("/health/ready").status_code == 200

    # Missing or wrong key -> 401
    assert client.get("/sse").status_code == 401
    assert client.get("/sse", headers={"X-API-Key": "wrong"}).status_code == 401

    # Valid X-API-Key or Bearer -> 200
    assert client.get("/sse", headers={"X-API-Key": "mcp-test-secret"}).status_code == 200
    assert client.get("/sse", headers={"Authorization": "Bearer mcp-test-secret"}).status_code == 200


def test_mcp_auth_middleware_allows_when_key_unset(monkeypatch):
    monkeypatch.delenv("MCP_API_KEY", raising=False)
    client = TestClient(_make_dummy_app(api_key=None))
    assert client.get("/sse").status_code == 200


def test_feast_adapter_http_cloud_mode_sends_x_api_key_without_redis():
    adapter = FeastQuantFeaturesAdapter(
        feature_api_url="http://quant-feature-fetch-api.kserve-inference.svc.cluster.local:8000",
        feature_api_key="cloud-feat-key",
    )

    fake_resp = MagicMock()
    fake_resp.status_code = 200
    fake_resp.json.return_value = {
        "status": "SUCCESS",
        "ticker_symbol": "AAPL",
        "features": {
            "close_price": 133.28,
            "volume": 1000000,
            "sma_20": 132.1,
            "sma_50": 130.8,
            "sma_ratio_20_50": 1.009,
            "rsi_14d": 66.38,
            "macd_12_26": 0.64,
            "macd_signal_9": 0.57,
            "macd_histogram": 0.07,
            "rolling_volatility_30d": 0.042,
            "intraday_return_1d": 0.0001,
            "last_updated": "2026-12-22T03:49:31+00:00",
        },
    }

    with patch("quant_edai.mcp_server.adapters.requests.get", return_value=fake_resp) as mock_get:
        out = asyncio.run(adapter.fetch_features("aapl"))

    assert out.status == "SUCCESS"
    assert out.ticker == "AAPL"
    assert out.features is not None
    assert out.features.close_price == pytest.approx(133.28)
    assert out.freshness["data_mode"] == "CLOUD_FEATURE_API_HTTP"
    _, kwargs = mock_get.call_args
    assert kwargs["headers"]["X-API-Key"] == "cloud-feat-key"


def test_ml_adapter_calls_kserve_v2_http_in_cloud_mode():
    feast = FeastQuantFeaturesAdapter(
        feature_api_url="http://quant-feature-fetch-api.kserve-inference.svc.cluster.local:8000",
        feature_api_key="k",
    )
    ml = MLPredictionAdapter(
        feast_adapter=feast,
        kserve_url="http://quant-inference.kserve-inference.svc.cluster.local:8080",
        kserve_model_name="quant-direction-predictor",
    )

    ready_resp = MagicMock(status_code=200)
    feat_resp = MagicMock(
        status_code=200,
        json=lambda: {
            "status": "SUCCESS",
            "features": {
                "close_price": 133.28,
                "sma_20": 132.1,
                "sma_50": 130.8,
                "sma_ratio_20_50": 1.009,
                "rsi_14d": 66.38,
                "macd_12_26": 0.64,
                "macd_signal_9": 0.57,
                "macd_histogram": 0.07,
                "rolling_volatility_30d": 0.042,
                "intraday_return_1d": 0.0001,
            },
        },
    )
    infer_resp = MagicMock(
        status_code=200,
        json=lambda: {
            "id": "corr-1",
            "model_name": "quant-direction-predictor",
            "model_version": "v1-champion",
            "outputs": [
                {"name": "prediction", "datatype": "INT64", "shape": [1], "data": [1]},
                {"name": "probability", "datatype": "FP64", "shape": [1], "data": [0.7321]},
            ],
        },
    )

    def fake_get(url, **kwargs):
        if "/v2/health/ready" in url:
            return ready_resp
        return feat_resp

    with (
        patch("quant_edai.mcp_server.adapters.requests.get", side_effect=fake_get),
        patch("quant_edai.mcp_server.adapters.requests.post", return_value=infer_resp) as mock_post,
    ):
        out = asyncio.run(ml.predict("AAPL"))

    assert out.status == "SUCCESS"
    assert out.predicted_direction == 1
    assert out.predicted_label == "UP"
    assert out.probability_up == pytest.approx(0.7321)
    assert out.inference_backend == "KSERVE_V2_HTTP"
    assert out.model_version == "v1-champion"
    assert mock_post.call_args.args[0].endswith("/v2/models/quant-direction-predictor/infer")


def test_retrieval_adapter_reads_runtime_env_dns(monkeypatch):
    monkeypatch.setenv("RETRIEVAL_SERVICE_URL", "http://quant-retrieval.quant-system.svc.cluster.local:8001")
    monkeypatch.setenv("QDRANT_URL", "http://qdrant.quant-system.svc.cluster.local:6333")
    ret = RetrievalBackendAdapter()
    assert ret.service_url == "http://quant-retrieval.quant-system.svc.cluster.local:8001"
    assert ret.qdrant_url == "http://qdrant.quant-system.svc.cluster.local:6333"
