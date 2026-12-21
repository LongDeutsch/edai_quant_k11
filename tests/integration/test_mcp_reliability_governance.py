"""Comprehensive Reliability and Governance Integration Tests for MCP Backend Services (Stack A A6.3).

Verifies:
1. Feature provenance and time taxonomy: feature_event_time vs materialized_at vs retrieved_at.
2. LightGBM inference governance: schema, units, preprocessing, prediction horizon, and staleness warning.
3. Live Redis outage and recovery without silent fallback.
4. Live Qdrant outage and recovery without fake hits.
5. Missing model handling with structured domain error (NOT_READY, not_configured).
6. End-to-end backend readiness probe and server metrics tracking.
7. Concurrent multi-ticker isolation over real SSE transport.
"""

from __future__ import annotations

import asyncio
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys
import time
from typing import Dict, List
import pytest

import anyio
import uvicorn
from mcp import ClientSession
from mcp.client.sse import sse_client
from mcp.shared.memory import create_client_server_memory_streams

from quant_edai.mcp_server.adapters import (
    FEATURE_UNITS,
    FeastQuantFeaturesAdapter,
    MLPredictionAdapter,
    RetrievalBackendAdapter,
)
from quant_edai.mcp_server.server import check_backend_readiness, create_mcp_server
from quant_edai.research_agent.contracts import ErrorCode


# ==============================================================================
# 1. Feature Provenance and Time Taxonomy
# ==============================================================================

@pytest.mark.anyio
async def test_feature_provenance_and_time_taxonomy():
    """Verify Feast technical features trace dataset source and distinguish 3 timestamps."""
    adapter = FeastQuantFeaturesAdapter()
    res = await adapter.fetch_features("AAPL")

    assert res.status == "SUCCESS"
    assert res.ticker == "AAPL"

    # 1. Three distinct timestamps
    freshness = res.freshness
    assert freshness is not None
    assert "feature_event_time" in freshness
    assert freshness["feature_event_time"] is not None
    assert "materialized_at" in freshness
    assert freshness["materialized_at"] is not None
    assert "retrieved_at" in freshness
    assert freshness["retrieved_at"] is not None

    # Verify event time corresponds to the historical market bar (2026-10-30)
    assert freshness["feature_event_time"].startswith("2026-10-30")

    # Verify materialized_at and retrieved_at are today (2026-11)
    assert "2026-11" in freshness["materialized_at"]
    assert "2026-11" in freshness["retrieved_at"]

    # 2. Staleness detection & governance warning
    assert freshness["is_stale"] is True
    assert freshness["warning"] is not None
    assert "historical" in freshness["warning"].lower()
    assert "realtime" in freshness["warning"].lower()

    # 3. Provenance tracing
    prov = res.provenance
    assert prov is not None
    assert prov["feature_view"] == "fv_ticker_technical_indicators"
    assert prov["entity"] == "ticker_symbol"
    assert "gold_market_bars_daily" in prov["feature_source"] or "feat_ticker_technical_indicators" in prov["feature_source"]
    assert prov["dataset_id"] == "ds_canonical_4y_pilot"
    assert prov["lakehouse_zone"] == "gold"
    assert prov["feature_units"] is not None
    assert prov["feature_units"]["close_price"] == "USD"
    assert prov["feature_units"]["rsi_14d"] == "index_0_to_100"


# ==============================================================================
# 2. LightGBM Inference Governance & Horizon
# ==============================================================================

@pytest.mark.anyio
async def test_lightgbm_inference_governance_and_horizon():
    """Verify LightGBM inference feature schema, units, preprocessing, and prediction horizon."""
    ml_adapter = MLPredictionAdapter()
    res = await ml_adapter.predict("AAPL")

    assert res.status == "SUCCESS"
    assert res.inference_backend == "REAL_LIGHTGBM_MODEL"

    # 1. Prediction horizon is strictly defined
    assert res.prediction_horizon == "next_day_forward_1d"

    # 2. Historical event time and staleness warning
    assert res.feature_event_time is not None
    assert res.feature_event_time.startswith("2026-10-30")
    assert res.is_stale is True
    assert res.warning is not None
    assert "historical" in res.warning.lower()

    # 3. Exactly 10 features used (no volume, matching training schema)
    assert res.features_used is not None
    assert len(res.features_used) == 10
    assert "volume" not in res.features_used
    assert "close_price" in res.features_used
    assert "rsi_14d" in res.features_used

    # 4. Units dictionary present
    assert res.feature_units is not None
    assert len(res.feature_units) == 10
    assert res.feature_units["close_price"] == "USD"
    assert res.feature_units["rolling_volatility_30d"] == "std_dev_return"


# ==============================================================================
# 3. Live Outage and Recovery: Redis / Feast
# ==============================================================================

@pytest.mark.anyio
async def test_live_redis_outage_and_recovery():
    """Verify Redis outage returns structured upstream error without silent simulation fallback, then recovers."""
    # Outage: Unused port 6399
    down_adapter = FeastQuantFeaturesAdapter(redis_port=6399)
    err_res = await down_adapter.fetch_features("AAPL")

    assert err_res.status == "ERROR"
    assert err_res.features is None
    assert err_res.error is not None
    assert err_res.error["code"] == ErrorCode.UPSTREAM.value
    assert "Redis" in err_res.error["message"]

    # Recovery: Live port 6379
    live_adapter = FeastQuantFeaturesAdapter(redis_port=6379)
    ok_res = await live_adapter.fetch_features("AAPL")

    assert ok_res.status == "SUCCESS"
    assert ok_res.features is not None
    assert ok_res.features.close_price == 133.28


# ==============================================================================
# 4. Live Outage and Recovery: Qdrant Retrieval
# ==============================================================================

@pytest.mark.anyio
async def test_live_qdrant_outage_and_recovery():
    """Verify Qdrant outage returns structured upstream error without mock fallback, then recovers."""
    # Outage: Invalid Qdrant URL
    down_retrieval = RetrievalBackendAdapter(
        service_url="http://localhost:9999",
        qdrant_url="http://localhost:6339",
        timeout=1.0,
    )
    err_res = await down_retrieval.search(query="risk factors", ticker="AAPL", top_k=2)

    assert err_res.status == "ERROR"
    assert err_res.total_hits == 0
    assert len(err_res.hits) == 0
    assert err_res.error is not None
    assert err_res.error["code"] == ErrorCode.UPSTREAM.value

    # Recovery: Live Qdrant URL
    live_retrieval = RetrievalBackendAdapter(
        service_url="http://localhost:9999",
        qdrant_url="http://localhost:6333",
        timeout=10.0,
    )
    ok_res = await live_retrieval.search(query="risk factors", ticker="AAPL", top_k=2)

    assert ok_res.status == "SUCCESS"
    assert ok_res.total_hits >= 1
    assert len(ok_res.hits) >= 1
    assert ok_res.iceberg_snapshot_id == "5192720081250031668"


# ==============================================================================
# 5. Missing Model Error Handling
# ==============================================================================

@pytest.mark.anyio
async def test_missing_model_and_not_configured_error():
    """Verify missing model artifact returns NOT_READY with not_configured code."""
    missing_ml = MLPredictionAdapter(model_path="models/nonexistent_champion.joblib")
    res = await missing_ml.predict("AAPL")

    assert res.status == "NOT_READY"
    assert res.inference_backend == "NOT_READY"
    assert res.predicted_direction is None
    assert res.error is not None
    assert res.error["code"] == ErrorCode.NOT_CONFIGURED.value


# ==============================================================================
# 6. Backend Readiness & Server Metrics
# ==============================================================================

def test_backend_readiness_probe_all_ready():
    """Verify unified readiness probe checks all 3 backends and returns is_ready=True."""
    status = check_backend_readiness()

    assert status["is_ready"] is True
    backends = status["backends"]

    assert backends["qdrant_vector_db"]["ready"] is True
    assert backends["qdrant_vector_db"]["collection"] == "financial_filings_en_active"

    assert backends["redis_online_store"]["ready"] is True
    assert backends["redis_online_store"]["port"] == 6379

    assert backends["ml_champion_model"]["ready"] is True
    assert "champion_model.joblib" in backends["ml_champion_model"]["model_path"]


@pytest.mark.anyio
async def test_server_metrics_tracking():
    """Verify MCP server records invocation counts, success/failure, and latency metrics."""
    server = create_mcp_server()

    async with create_client_server_memory_streams() as (client_streams, server_streams):
        async with anyio.create_task_group() as tg:
            tg.start_soon(
                server._lowlevel_server.run,
                server_streams[0],
                server_streams[1],
                server._lowlevel_server.create_initialization_options(),
            )
            async with ClientSession(client_streams[0], client_streams[1]) as session:
                await session.initialize()

                # Call Tool 2
                await session.call_tool("fetch_ticker_quant_features", {"ticker": "AAPL"})

                # Call Tool 3
                await session.call_tool("predict_ticker_direction", {"ticker": "AAPL"})

                # Inspect metrics snapshot
                metrics = server.get_metrics()
                assert "fetch_ticker_quant_features" in metrics
                f_m = metrics["fetch_ticker_quant_features"]
                assert f_m["total_calls"] >= 1
                assert f_m["success_calls"] >= 1
                assert f_m["error_calls"] == 0
                assert f_m["avg_latency_ms"] > 0.0

                assert "predict_ticker_direction" in metrics
                p_m = metrics["predict_ticker_direction"]
                assert p_m["total_calls"] >= 1
                assert p_m["success_calls"] >= 1
                assert p_m["error_calls"] == 0

            tg.cancel_scope.cancel()


# ==============================================================================
# 7. Concurrent Multi-Ticker Isolation over SSE Transport
# ==============================================================================

@pytest.mark.anyio
async def test_multi_ticker_sse_concurrency_and_isolation():
    """Verify concurrent multi-ticker requests over real SSE transport do not collide or leak data."""
    server = create_mcp_server()
    app = server.sse_app()
    port = 8019
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    uv_server = uvicorn.Server(config)

    server_task = asyncio.create_task(uv_server.serve())
    await asyncio.sleep(0.5)

    tickers = ["AAPL", "AMZN", "GOOGL", "MSFT", "NVDA"]

    async def worker(ticker: str) -> Dict[str, any]:
        async with sse_client(f"http://127.0.0.1:{port}/sse") as (read_stream, write_stream):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()

                # Concurrent Feast Feature Fetch
                f_res = await session.call_tool("fetch_ticker_quant_features", {"ticker": ticker})
                f_data = json.loads(f_res.content[0].text)

                # Concurrent ML Direction Prediction
                p_res = await session.call_tool("predict_ticker_direction", {"ticker": ticker})
                p_data = json.loads(p_res.content[0].text)

                # Concurrent RAG Search
                s_res = await session.call_tool("search_filing_chunks", {
                    "query": "principal risk factors and operations",
                    "ticker": ticker,
                    "top_k": 2,
                })
                s_data = json.loads(s_res.content[0].text)

                return {
                    "ticker": ticker,
                    "feast": f_data,
                    "ml": p_data,
                    "rag": s_data,
                }

    try:
        results = await asyncio.gather(*(worker(t) for t in tickers))

        correlation_ids = set()
        ticker_prices = {}

        for r in results:
            t = r["ticker"]
            f = r["feast"]
            m = r["ml"]
            s = r["rag"]

            # Identity checks
            assert f["status"] == "SUCCESS"
            assert f["ticker"] == t
            assert m["status"] == "SUCCESS"
            assert m["ticker"] == t
            assert s["status"] == "SUCCESS"
            assert s["ticker"] == t

            # Unique correlation IDs
            for payload in (f, m, s):
                c_id = payload["correlation_id"]
                assert c_id not in correlation_ids, f"Collision detected for correlation_id {c_id}"
                correlation_ids.add(c_id)

            # Price data isolation
            price = f["features"]["close_price"]
            assert price is not None
            ticker_prices[t] = price

            # RAG citation isolation
            assert s["total_hits"] >= 1
            for hit in s["hits"]:
                assert hit["ticker"] == t
                assert hit["chunk_id"].startswith(f"{t}_10-K_")
                assert hit["citation"]["document_id"].startswith(f"doc_{t}_10-K_")

            # Governance verification in concurrent responses
            assert f["freshness"]["is_stale"] is True
            assert m["prediction_horizon"] == "next_day_forward_1d"
            assert m["is_stale"] is True

        # Verify prices across the 5 tickers are distinct
        assert len(set(ticker_prices.values())) == len(tickers), f"Non-distinct prices: {ticker_prices}"

    finally:
        uv_server.should_exit = True
        await server_task
