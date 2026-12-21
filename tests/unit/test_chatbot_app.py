"""Unit tests for Batch B standalone Cloud Quant Research Chatbot UI."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock, patch

import httpx
import pytest

from quant_edai.serving.dashboard import chatbot_app


def test_extract_tickers_deduplicates_and_normalizes():
    prompt = "Compare aapl vs NVDA and also check AAPL momentum vs msft."
    assert chatbot_app.extract_tickers(prompt) == ["AAPL", "NVDA", "MSFT"]
    assert chatbot_app.extract_tickers("General market question") == []


def test_fetch_live_features_sends_x_api_key_and_handles_success():
    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.json.return_value = {
        "status": "SUCCESS",
        "features": {"ticker_symbol": "AAPL", "close_price": 225.0, "rsi_14d": 61.2},
    }
    mock_client = MagicMock()
    mock_client.__enter__.return_value.get.return_value = mock_resp

    with patch("quant_edai.serving.dashboard.chatbot_app.httpx.Client", return_value=mock_client):
        feats = chatbot_app.fetch_live_features(
            "aapl",
            "http://quant-feature-fetch-api.kserve-inference.svc.cluster.local:8000",
            "demo-feature-key",
        )

    assert feats is not None
    assert feats["close_price"] == 225.0
    mock_client.__enter__.return_value.get.assert_called_once_with(
        "http://quant-feature-fetch-api.kserve-inference.svc.cluster.local:8000/v1/features/AAPL",
        headers={"X-API-Key": "demo-feature-key"},
    )


def test_fetch_live_features_returns_none_on_404_or_network_error():
    mock_resp = MagicMock()
    mock_resp.status_code = 404
    mock_client = MagicMock()
    mock_client.__enter__.return_value.get.return_value = mock_resp

    with patch("quant_edai.serving.dashboard.chatbot_app.httpx.Client", return_value=mock_client):
        assert chatbot_app.fetch_live_features("AAPL", "http://feature-api:8000") is None

    mock_client.__enter__.return_value.get.side_effect = httpx.ConnectError("down")
    with patch("quant_edai.serving.dashboard.chatbot_app.httpx.Client", return_value=mock_client):
        assert chatbot_app.fetch_live_features("AAPL", "http://feature-api:8000") is None


def test_call_agentgateway_chat_requires_key_and_sends_bearer_token():
    with pytest.raises(ValueError, match="GATEWAY_API_KEY"):
        chatbot_app.call_agentgateway_chat(
            messages=[{"role": "user", "content": "Hi"}],
            gateway_url="http://agentgateway.quant-system.svc.cluster.local:3000/v1",
            gateway_api_key="",
            model_name="gpt-4o-mini",
        )

    mock_resp = MagicMock()
    mock_resp.raise_for_status.return_value = None
    mock_resp.json.return_value = {
        "choices": [{"message": {"content": "AAPL RSI is 61.2 (neutral-bullish)."}}]
    }
    mock_client = MagicMock()
    mock_client.__enter__.return_value.post.return_value = mock_resp

    with patch("quant_edai.serving.dashboard.chatbot_app.httpx.Client", return_value=mock_client):
        reply = chatbot_app.call_agentgateway_chat(
            messages=[{"role": "user", "content": "Check AAPL"}],
            gateway_url="http://agentgateway.quant-system.svc.cluster.local:3000/v1",
            gateway_api_key="gw-secret-token",
            model_name="gpt-4o-mini",
        )

    assert "61.2" in reply
    mock_client.__enter__.return_value.post.assert_called_once_with(
        "http://agentgateway.quant-system.svc.cluster.local:3000/v1/chat/completions",
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer gw-secret-token",
        },
        json={
            "model": "gpt-4o-mini",
            "messages": [{"role": "user", "content": "Check AAPL"}],
            "temperature": 0.2,
        },
    )


def test_chatbot_app_security_and_cloud_isolation_invariants():
    """Verify chatbot_app.py never reads OPENAI_API_KEY or connects to localhost DBs."""
    src = Path("src/quant_edai/serving/dashboard/chatbot_app.py").read_text(encoding="utf-8")
    assert "OPENAI_API_KEY" not in src
    assert "psycopg2" not in src
    assert "clickhouse" not in src.lower() or "no localhost" in src.lower()
    assert "localhost:5432" not in src
    assert "localhost:8123" not in src
    assert "localhost:6379" not in src


def test_page5_sets_local_defaults_without_overriding_cloud_env():
    """Page 5 must default to local Gateway/Feature API while setdefault keeps GKE env."""
    src = Path("src/quant_edai/serving/dashboard/pages/5_Quant_Research_Chatbot.py").read_text(
        encoding="utf-8"
    )
    assert 'os.environ.setdefault("AGENTGATEWAY_URL", "http://127.0.0.1:3000/v1")' in src
    assert 'os.environ.setdefault("FEATURE_API_URL", "http://127.0.0.1:8000")' in src
    assert 'os.environ.setdefault("LLM_ROUTE_NAME", "qwen2.5:7b")' in src
    assert "OPENAI_API_KEY" not in src


def test_dashboard_image_copies_serving_package_init():
    dockerfile = Path("infra/docker/Dockerfile.dashboard").read_text(encoding="utf-8")
    serving_init = Path("src/quant_edai/serving/__init__.py")
    assert serving_init.is_file()
    assert "COPY src/quant_edai/serving/__init__.py" in dockerfile
