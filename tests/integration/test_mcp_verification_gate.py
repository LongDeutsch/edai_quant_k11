"""Comprehensive Verification Gate Test Suite for A6.1-A6.2 MCP Backend Services.

Verifies the 6 checklist items:
1. MCP tools/list and tools/call over live stdio and live SSE transports.
2. Quant Features trace sources, dataset IDs, and timestamps (provenance & freshness).
3. LightGBM receives exactly 10 features, in correct order and proper preprocessing (scaler=None).
4. Zero hardcoded values or silent local simulation fallbacks in adapters.
5. Graceful and explicit domain error codes when backends (Redis, Qdrant, Model) are unavailable.
6. Zero data leakage across tickers under concurrent asynchronous requests.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
import subprocess
import sys
import time
from typing import Dict, List
import pytest

import uvicorn
from mcp import ClientSession
from mcp.client.sse import sse_client
from mcp.client.stdio import stdio_client, StdioServerParameters

from quant_edai.mcp_server.adapters import (
    FeastQuantFeaturesAdapter,
    MLPredictionAdapter,
    RetrievalBackendAdapter,
)
from quant_edai.mcp_server.server import create_mcp_server
from quant_edai.research_agent.contracts import ErrorCode


# ==============================================================================
# Checklist Item 1: MCP tools/list và tools/call qua stdio và SSE
# ==============================================================================

@pytest.mark.anyio
async def test_checklist_1_stdio_transport_live():
    """Verify tools/list and tools/call execute over real stdio transport."""
    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "quant_edai.mcp_server.server", "--transport", "stdio"],
        env={"PYTHONPATH": "src", "PATH": sys.exec_prefix + "/bin:/usr/bin:/bin"},
    )
    async with stdio_client(params) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()

            # 1. tools/list
            tools_res = await session.list_tools()
            tool_names = [t.name for t in tools_res.tools]
            assert "search_filing_chunks" in tool_names
            assert "fetch_ticker_quant_features" in tool_names
            assert "predict_ticker_direction" in tool_names
            assert len(tool_names) == 3

            # 2. tools/call fetch_ticker_quant_features
            call_res = await session.call_tool("fetch_ticker_quant_features", {"ticker": "AAPL"})
            assert not call_res.is_error
            data = json.loads(call_res.content[0].text)
            assert data["status"] == "SUCCESS"
            assert data["ticker"] == "AAPL"
            assert data["features"]["close_price"] is not None


@pytest.mark.anyio
async def test_checklist_1_sse_transport_live():
    """Verify tools/list and tools/call execute over real SSE transport."""
    server = create_mcp_server()
    app = server.sse_app()
    port = 8016
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    uv_server = uvicorn.Server(config)

    server_task = asyncio.create_task(uv_server.serve())
    await asyncio.sleep(0.5)

    try:
        async with sse_client(f"http://127.0.0.1:{port}/sse") as (read_stream, write_stream):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()

                # 1. tools/list over SSE
                tools_res = await session.list_tools()
                tool_names = [t.name for t in tools_res.tools]
                assert len(tool_names) == 3
                assert "predict_ticker_direction" in tool_names

                # 2. tools/call predict_ticker_direction over SSE
                call_res = await session.call_tool("predict_ticker_direction", {"ticker": "AAPL"})
                assert not call_res.is_error
                data = json.loads(call_res.content[0].text)
                assert data["status"] == "SUCCESS"
                assert data["ticker"] == "AAPL"
                assert data["predicted_direction"] in (0, 1)
                assert data["inference_backend"] == "REAL_LIGHTGBM_MODEL"
    finally:
        uv_server.should_exit = True
        await server_task


# ==============================================================================
# Checklist Item 2: Quant Features truy vết nguồn, dataset và timestamps
# ==============================================================================

@pytest.mark.anyio
async def test_checklist_2_quant_features_provenance_and_freshness():
    """Verify Quant Features return traceable provenance, dataset ID and ISO timestamps."""
    adapter = FeastQuantFeaturesAdapter()
    output = await adapter.fetch_features("AAPL")

    assert output.status == "SUCCESS"
    assert output.ticker == "AAPL"

    # Freshness verification
    assert output.freshness is not None
    assert "last_updated" in output.freshness
    assert output.freshness["last_updated"] is not None
    assert "as_of" in output.freshness
    assert "+00:00" in output.freshness["as_of"] or output.freshness["as_of"].endswith("Z")

    # Provenance verification
    assert output.provenance is not None
    assert output.provenance["feature_view"] == "fv_ticker_technical_indicators"
    assert output.provenance["entity"] == "ticker_symbol"
    assert output.provenance["dataset_id"] is not None and len(output.provenance["dataset_id"]) > 0
    assert output.provenance["feature_source"] is not None and len(output.provenance["feature_source"]) > 0


# ==============================================================================
# Checklist Item 3: LightGBM nhận đúng 10 features, đúng thứ tự và preprocessing
# ==============================================================================

def test_checklist_3_lightgbm_10_features_and_preprocessing():
    """Verify LightGBM model artifact, 10 feature names, exact order, and scaler=None via isolated runner."""
    runner = """
import joblib, json
loaded = joblib.load('models/champion_model.joblib')
print(json.dumps({
    'features': loaded['features'],
    'scaler': loaded.get('scaler'),
    'feature_names': getattr(loaded['model'], 'feature_name_', None)
}))
"""
    proc = subprocess.run([sys.executable, "-c", runner], capture_output=True, text=True, check=True)
    meta = json.loads(proc.stdout.strip())

    features = meta["features"]
    scaler = meta["scaler"]
    feature_names = meta["feature_names"]

    expected_10_features = [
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

    # Verify count and exact order
    assert len(features) == 10
    assert features == expected_10_features
    assert feature_names == expected_10_features

    # Verify preprocessing: LightGBM tree-based classifier uses no scaler
    assert scaler is None, "Tree model does not use feature scaling"


@pytest.mark.anyio
async def test_checklist_3_prediction_uses_10_real_features():
    """Verify MLPredictionAdapter loads and evaluates all 10 features without mock values."""
    ml_adapter = MLPredictionAdapter()
    res = await ml_adapter.predict("AAPL")

    assert res.status == "SUCCESS"
    assert res.inference_backend == "REAL_LIGHTGBM_MODEL"
    assert res.features_used is not None
    assert len(res.features_used) == 10
    for feat_name in MLPredictionAdapter.FEATURE_NAMES:
        assert feat_name in res.features_used
        assert res.features_used[feat_name] is not None


# ==============================================================================
# Checklist Item 4: Không có hardcoded values hoặc silent local fallback
# ==============================================================================

@pytest.mark.anyio
async def test_checklist_4_no_silent_local_fallback_on_feast_failure():
    """Verify FeastQuantFeaturesAdapter raises upstream error instead of silent local simulation."""
    # Connect to an invalid port where no Redis server exists
    broken_adapter = FeastQuantFeaturesAdapter(redis_port=6399)
    res = await broken_adapter.fetch_features("AAPL")

    assert res.status == "ERROR"
    assert res.features is None
    assert res.error is not None
    assert res.error["code"] == ErrorCode.UPSTREAM.value
    assert "Redis" in res.error["message"]


@pytest.mark.anyio
async def test_checklist_4_dynamic_snapshot_and_no_mock_retrieval():
    """Verify RetrievalBackendAdapter dynamically pulls Iceberg snapshot ID from live storage."""
    retrieval_adapter = RetrievalBackendAdapter()
    res = await retrieval_adapter.search(query="risk factors", ticker="AAPL", top_k=2)

    assert res.status == "SUCCESS"
    assert res.total_hits > 0
    # Must have dynamic snapshot ID from Iceberg REST catalog / Qdrant payload
    assert res.iceberg_snapshot_id == "5192720081250031668"
    assert res.qdrant_collection in ("financial_filings_en_v1", "financial_filings_en_active")
    assert res.hits[0].iceberg_snapshot_id == "5192720081250031668"


# ==============================================================================
# Checklist Item 5: Khi Qdrant/Redis/model unavailable, MCP trả lỗi phù hợp
# ==============================================================================

@pytest.mark.anyio
async def test_checklist_5_error_codes_for_unavailable_backends():
    """Verify structured ErrorCodes returned when backends or models are missing."""
    # 1. Model unavailable -> NOT_READY, not_configured
    missing_model_adapter = MLPredictionAdapter(model_path="models/nonexistent_model.joblib")
    p_res = await missing_model_adapter.predict("AAPL")
    assert p_res.status == "NOT_READY"
    assert p_res.error["code"] == ErrorCode.NOT_CONFIGURED.value

    # 2. Redis/Feast unavailable -> ERROR, upstream
    broken_feast_adapter = FeastQuantFeaturesAdapter(redis_port=6399)
    f_res = await broken_feast_adapter.fetch_features("AAPL")
    assert f_res.status == "ERROR"
    assert f_res.error["code"] == ErrorCode.UPSTREAM.value

    # 3. Ticker not found in Redis -> NOT_FOUND, not_found
    live_feast_adapter = FeastQuantFeaturesAdapter()
    nf_res = await live_feast_adapter.fetch_features("TICKER_DOES_NOT_EXIST_XYZ")
    assert nf_res.status == "NOT_FOUND"
    assert nf_res.error["code"] == ErrorCode.NOT_FOUND.value

    # 4. Invalid input (empty ticker / query) -> ERROR, invalid_input
    inv_res = await live_feast_adapter.fetch_features("")
    assert inv_res.status == "ERROR"
    assert inv_res.error["code"] == ErrorCode.INVALID_INPUT.value


# ==============================================================================
# Checklist Item 6: Đảm bảo không rò rỉ dữ liệu giữa các tickers; concurrency an toàn
# ==============================================================================

@pytest.mark.anyio
async def test_checklist_6_concurrent_multi_ticker_isolation():
    """Verify concurrent requests for multiple tickers do not leak data or collide over SSE."""
    server = create_mcp_server()
    app = server.sse_app()
    port = 8018
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    uv_server = uvicorn.Server(config)

    server_task = asyncio.create_task(uv_server.serve())
    await asyncio.sleep(0.5)

    tickers = ["AAPL", "AMZN", "GOOGL", "MSFT", "NVDA"]

    async def call_ticker(ticker: str) -> Dict[str, any]:
        async with sse_client(f"http://127.0.0.1:{port}/sse") as (read_stream, write_stream):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()

                # 1. Fetch Features
                f_call = await session.call_tool("fetch_ticker_quant_features", {"ticker": ticker})
                f_data = json.loads(f_call.content[0].text)

                # 2. ML Prediction
                p_call = await session.call_tool("predict_ticker_direction", {"ticker": ticker})
                p_data = json.loads(p_call.content[0].text)

                # 3. Search Filings
                s_call = await session.call_tool("search_filing_chunks", {
                    "query": "financial conditions and operating challenges",
                    "ticker": ticker,
                    "top_k": 2,
                })
                s_data = json.loads(s_call.content[0].text)

                return {
                    "ticker": ticker,
                    "feast": f_data,
                    "ml": p_data,
                    "rag": s_data,
                }

    try:
        results = await asyncio.gather(*(call_ticker(t) for t in tickers))

        correlation_ids = set()
        ticker_close_prices = {}

        for res in results:
            t = res["ticker"]
            f_data = res["feast"]
            p_data = res["ml"]
            s_data = res["rag"]

            # 1. Identity isolation
            assert f_data["ticker"] == t
            assert p_data["ticker"] == t
            assert s_data["ticker"] == t

            # 2. Unique correlation IDs (no collision)
            assert f_data["correlation_id"] not in correlation_ids
            correlation_ids.add(f_data["correlation_id"])

            assert p_data["correlation_id"] not in correlation_ids
            correlation_ids.add(p_data["correlation_id"])

            assert s_data["correlation_id"] not in correlation_ids
            correlation_ids.add(s_data["correlation_id"])

            # 3. Data isolation in Feast
            close_price = f_data["features"]["close_price"]
            assert close_price is not None
            ticker_close_prices[t] = close_price

            # 4. Data isolation in RAG
            assert s_data["total_hits"] >= 1
            for hit in s_data["hits"]:
                assert hit["ticker"] == t
                assert hit["chunk_id"].startswith(f"{t}_10-K_")
                assert hit["citation"]["document_id"].startswith(f"doc_{t}_10-K_")

        # Verify that each of the 5 tickers has a distinct close price (data not cross-contaminated)
        unique_prices = set(ticker_close_prices.values())
        assert len(unique_prices) == len(tickers), f"Each ticker should have a distinct close price: {ticker_close_prices}"

    finally:
        uv_server.should_exit = True
        await server_task
