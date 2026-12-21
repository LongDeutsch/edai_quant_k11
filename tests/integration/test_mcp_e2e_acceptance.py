"""E2E Integration & Final Acceptance Gate for Stack A (A1-A6.4).

Validates:
1. P0 Feature Reconciliation: LightGBM 10 features, order, units, scaler=None vs Feast 11 features.
2. Quant Feature Provenance: Live Gold Parquet, Redis hashes, 3-tier time taxonomy.
3. Stale Data Policy: Explicit historical bar disclaimer, data_mode, stale_data_policy.
4. E2E All 3 MCP tools live over stdio transport.
5. E2E All 3 MCP tools live over SSE transport.
6. Real Upstream Timeout handling with ErrorCode.TIMEOUT.
7. Retry Exhaustion and Unavailable Backend handling with ErrorCode.UPSTREAM.
8. Missing Data and Invalid Inputs handling with ErrorCode.NOT_FOUND / INVALID_INPUT / NOT_CONFIGURED.
9. Snapshot Mismatch prevention via IndexLifecycleManager.
10. Multi-ticker Concurrency and Zero Data Leakage under parallel execution.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any, Dict

import anyio
import joblib
import lightgbm
import pyarrow.parquet as pq
import pytest
import uvicorn

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.client.sse import sse_client

from quant_edai.mcp_server.adapters import (
    FEATURE_UNITS,
    FeastQuantFeaturesAdapter,
    MLPredictionAdapter,
    RetrievalBackendAdapter,
)
from quant_edai.mcp_server.contracts import (
    FetchTickerQuantFeaturesOutput,
    PredictTickerDirectionOutput,
    SearchFilingChunksOutput,
)
from quant_edai.mcp_server.server import create_mcp_server
from quant_edai.rag.index_lifecycle import IndexLifecycleManager
from quant_edai.research_agent.contracts import ErrorCode


# ==============================================================================
# Test 1: P0 Feature Names, Order & Preprocessing Reconciliation
# ==============================================================================

def test_p0_feature_reconciliation_and_model_governance():
    """Verify LightGBM 10 features, scaler=None, and comparison with Feast 11 features."""
    model_path = Path("models/champion_model.joblib")
    meta_path = Path("models/champion_model.meta.json")

    assert model_path.exists(), f"Model artifact not found at {model_path}"
    assert meta_path.exists(), f"Metadata not found at {meta_path}"

    # Use isolated runner to prevent PyTorch / LightGBM OpenMP runtime conflicts on macOS
    runner = """
import joblib, json
loaded = joblib.load('models/champion_model.joblib')
model = loaded['model']
print(json.dumps({
    'features': loaded['features'],
    'scaler': loaded.get('scaler'),
    'booster_features': model.booster_.feature_name(),
    'model_type': str(type(model)),
}))
"""
    proc = subprocess.run([sys.executable, "-c", runner], capture_output=True, text=True, check=True)
    loaded_info = json.loads(proc.stdout.strip())

    assert "LGBMClassifier" in loaded_info["model_type"]
    assert loaded_info["scaler"] is None, "Decision trees are scale-invariant; scaler must be None"

    model_features = loaded_info["features"]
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
    assert model_features == expected_10_features, "Feature order in model does not match expected"
    assert loaded_info["booster_features"] == expected_10_features

    # Verify Feast adapter has 11 features (including volume)
    feast_keys = FeastQuantFeaturesAdapter.FEATURE_KEYS
    assert len(feast_keys) == 11
    assert "volume" in feast_keys
    for f in expected_10_features:
        assert f in feast_keys

    # Verify ML adapter explicitly uses the 10 model features
    assert MLPredictionAdapter.FEATURE_NAMES == expected_10_features

    # Verify units for all features
    for f in feast_keys:
        assert f in FEATURE_UNITS, f"Missing physical unit definition for {f}"

    # Verify metadata
    with open(meta_path) as f:
        meta = json.load(f)
    assert meta["features"] == expected_10_features
    assert meta["model_version"] == "lgbm-20261113T025254Z-ds_canonical_4y_eval_s05"
    assert meta["dataset_id"] == "ds_canonical_4y_eval_s05"


# ==============================================================================
# Test 2: Quant Feature Provenance from Live Gold Parquet & Redis
# ==============================================================================

@pytest.mark.anyio
async def test_quant_feature_provenance_from_gold_and_redis():
    """Verify feature provenance traces back to Iceberg Gold Parquet and Redis hashes."""
    gold_parquet = Path("/tmp/lakehouse_source/gold_features/feat_ticker_technical_indicators.parquet")
    assert gold_parquet.exists(), f"Source Gold Parquet not found at {gold_parquet}"

    pq_table = pq.read_table(gold_parquet)
    assert "event_timestamp" in pq_table.column_names
    assert "ticker_symbol" in pq_table.column_names
    assert "close_price" in pq_table.column_names
    assert pq_table.num_rows > 0

    # Query via live adapter
    adapter = FeastQuantFeaturesAdapter()
    res = await adapter.fetch_features("AAPL")
    assert res.status == "SUCCESS"
    assert res.features is not None
    assert res.features.close_price is not None

    # Check 3-tier time taxonomy
    fresh = res.freshness
    assert "feature_event_time" in fresh
    assert fresh["feature_event_time"] == "2026-10-30T16:00:00"
    assert "materialized_at" in fresh
    assert "retrieved_at" in fresh

    # Check provenance
    prov = res.provenance
    assert prov["dataset_id"] == "ds_canonical_4y_pilot"
    assert prov["lakehouse_zone"] == "gold"
    assert prov["feature_view"] == "fv_ticker_technical_indicators"


# ==============================================================================
# Test 3: Stale Data Policy & Disclaimer Enforcement
# ==============================================================================

@pytest.mark.anyio
async def test_stale_data_policy_and_disclaimer():
    """Verify that historical market bars (>1 day old) are flagged with explicit disclaimers."""
    feast_adapter = FeastQuantFeaturesAdapter()
    ml_adapter = MLPredictionAdapter(feast_adapter=feast_adapter)

    # 1. Feast Features Check
    f_res = await feast_adapter.fetch_features("AAPL")
    assert f_res.freshness["is_stale"] is True
    assert f_res.freshness["data_mode"] == "HISTORICAL_BAR_ANALYSIS"
    assert f_res.freshness["stale_data_policy"] == "REJECT_REALTIME_CLAIM_FOR_HISTORICAL_BAR"
    assert "Not live streaming realtime market data" in f_res.freshness["warning"]

    # 2. ML Prediction Check
    p_res = await ml_adapter.predict("AAPL")
    assert p_res.status == "SUCCESS"
    assert p_res.is_stale is True
    assert p_res.data_mode == "HISTORICAL_BAR_ANALYSIS"
    assert p_res.stale_data_policy == "REJECT_REALTIME_CLAIM_FOR_HISTORICAL_BAR"
    assert p_res.prediction_horizon == "next_day_forward_1d"
    assert "Not live streaming realtime market data" in p_res.warning


# ==============================================================================
# Test 4: E2E Live MCP Tools Discovery & Invocation over Stdio
# ==============================================================================

@pytest.mark.anyio
async def test_e2e_mcp_stdio_all_three_tools_live():
    """Test tools/list and tools/call across all 3 tools via live Stdio client."""
    server_params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "quant_edai.mcp_server.server", "--transport", "stdio"],
        env={**os.environ, "PYTHONPATH": "src"},
    )

    async with stdio_client(server_params) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()

            # 1. tools/list
            tools_list = await session.list_tools()
            tool_names = [t.name for t in tools_list.tools]
            assert "search_filing_chunks" in tool_names
            assert "fetch_ticker_quant_features" in tool_names
            assert "predict_ticker_direction" in tool_names

            # 2. Tool 1: search_filing_chunks
            r1 = await session.call_tool(
                "search_filing_chunks",
                {"ticker": "AAPL", "query": "iPhone revenue and sales growth", "top_k": 3},
            )
            data1 = json.loads(r1.content[0].text)
            assert data1["status"] in ("SUCCESS", "NOT_FOUND")
            assert "correlation_id" in data1
            assert data1["qdrant_collection"] in ("financial_filings_en_v1", "financial_filings_en_active")
            if data1["status"] == "SUCCESS":
                assert len(data1["hits"]) > 0
                assert "citation" in data1["hits"][0]

            # 3. Tool 2: fetch_ticker_quant_features
            r2 = await session.call_tool("fetch_ticker_quant_features", {"ticker": "AAPL"})
            data2 = json.loads(r2.content[0].text)
            assert data2["status"] == "SUCCESS"
            assert data2["features"]["close_price"] > 0
            assert data2["freshness"]["is_stale"] is True

            # 4. Tool 3: predict_ticker_direction
            r3 = await session.call_tool("predict_ticker_direction", {"ticker": "AAPL"})
            data3 = json.loads(r3.content[0].text)
            assert data3["status"] == "SUCCESS"
            assert data3["predicted_direction"] in (0, 1)
            assert data3["predicted_label"] in ("UP", "DOWN")
            assert 0.0 <= data3["probability_up"] <= 1.0
            assert data3["confidence"] >= 0.5


# ==============================================================================
# Test 5: E2E Live MCP Tools Discovery & Invocation over SSE
# ==============================================================================

@pytest.mark.anyio
async def test_e2e_mcp_sse_all_three_tools_live():
    """Test tools/list and tools/call across all 3 tools via live SSE client."""
    server = create_mcp_server()
    app = server.sse_app()
    port = 8031
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    uv_server = uvicorn.Server(config)

    server_task = asyncio.create_task(uv_server.serve())
    await asyncio.sleep(0.5)

    try:
        sse_url = f"http://127.0.0.1:{port}/sse"
        async with sse_client(sse_url) as (read_stream, write_stream):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()

                tools_list = await session.list_tools()
                tool_names = [t.name for t in tools_list.tools]
                assert len(tool_names) == 3
                assert "predict_ticker_direction" in tool_names

                # Call predict_ticker_direction over SSE
                res = await session.call_tool("predict_ticker_direction", {"ticker": "MSFT"})
                data = json.loads(res.content[0].text)
                assert data["status"] == "SUCCESS"
                assert data["ticker"] == "MSFT"
                assert data["predicted_label"] in ("UP", "DOWN")
    finally:
        uv_server.should_exit = True
        await server_task


# ==============================================================================
# Test 6: Real Upstream Timeout Handling (ErrorCode.TIMEOUT)
# ==============================================================================

@pytest.mark.anyio
async def test_e2e_real_upstream_timeout_handling():
    """Verify that upstream timeouts cleanly return ErrorCode.TIMEOUT."""
    # Test Retrieval adapter timeout with an unreachable drop-route or tiny timeout
    adapter = RetrievalBackendAdapter(service_url="http://10.255.255.1:8000", timeout=0.01)
    res = await adapter.search("test query", "AAPL")
    assert res.status == "ERROR"
    assert res.error["code"] in (ErrorCode.TIMEOUT.value, ErrorCode.UPSTREAM.value)

    # Test Feast adapter with simulated timeout exception
    feast_adapter = FeastQuantFeaturesAdapter()

    class SlowManager:
        def get_redis_client(self):
            class R:
                def ping(self):
                    return True
            return R()
        def get_online_feature_record(self, ticker, dataset_id=None):
            raise TimeoutError("Connection timed out waiting for Redis read SLA")

    feast_adapter._feast_manager = SlowManager()
    f_res = await feast_adapter.fetch_features("AAPL")
    assert f_res.status == "ERROR"
    assert f_res.error["code"] == ErrorCode.TIMEOUT.value
    assert "timed out" in f_res.error["message"].lower()


# ==============================================================================
# Test 7: Retry Exhaustion and Unavailable Backend (ErrorCode.UPSTREAM)
# ==============================================================================

@pytest.mark.anyio
async def test_e2e_retry_exhaustion_and_unavailable_backend():
    """Verify that when Redis is down, retries are exhausted and ErrorCode.UPSTREAM is returned."""
    # Point to invalid closed port
    broken_adapter = FeastQuantFeaturesAdapter(redis_host="127.0.0.1", redis_port=6397)
    res = await broken_adapter.fetch_features("AAPL")
    assert res.status == "ERROR"
    assert res.error["code"] == ErrorCode.UPSTREAM.value
    assert "6397" in res.error["message"]
    # Verify zero fake fallback
    assert res.features is None


# ==============================================================================
# Test 8: Missing Data & Invalid Inputs Handling
# ==============================================================================

@pytest.mark.anyio
async def test_e2e_missing_data_and_invalid_inputs():
    """Verify graceful handling of empty inputs, non-existent tickers, and missing models."""
    feast_adapter = FeastQuantFeaturesAdapter()
    ml_adapter = MLPredictionAdapter(feast_adapter=feast_adapter)
    rag_adapter = RetrievalBackendAdapter()

    # 1. Empty ticker -> INVALID_INPUT
    f_empty = await feast_adapter.fetch_features("")
    assert f_empty.status == "ERROR"
    assert f_empty.error["code"] == ErrorCode.INVALID_INPUT.value

    p_empty = await ml_adapter.predict("")
    assert p_empty.status == "ERROR"
    assert p_empty.error["code"] == ErrorCode.INVALID_INPUT.value

    r_empty = await rag_adapter.search("", "AAPL")
    assert r_empty.status == "ERROR"
    assert r_empty.error["code"] == ErrorCode.INVALID_INPUT.value

    # 2. Non-existent ticker -> NOT_FOUND
    f_non = await feast_adapter.fetch_features("TICKER_DOES_NOT_EXIST_XYZ")
    assert f_non.status == "NOT_FOUND"
    assert f_non.error["code"] == ErrorCode.NOT_FOUND.value

    p_non = await ml_adapter.predict("TICKER_DOES_NOT_EXIST_XYZ")
    assert p_non.status == "NOT_FOUND"
    assert p_non.error["code"] == ErrorCode.NOT_FOUND.value

    # 3. Missing model artifact -> NOT_CONFIGURED
    missing_ml = MLPredictionAdapter(model_path="models/non_existent_model.joblib")
    p_miss = await missing_ml.predict("AAPL")
    assert p_miss.status == "NOT_READY"
    assert p_miss.error["code"] == ErrorCode.NOT_CONFIGURED.value


# ==============================================================================
# Test 9: Snapshot Mismatch Prevention in Lifecycle Manager
# ==============================================================================

def test_e2e_snapshot_mismatch_prevention():
    """Verify that IndexLifecycleManager blocks versions with mismatched Iceberg snapshot IDs."""
    lm = IndexLifecycleManager()
    active_ver = lm.get_active_version()
    assert active_ver is not None, "There must be an active published index version"

    # Register candidate version with a fictitious snapshot mismatch
    candidate_id = "v_mismatch_test_e2e"
    registered = lm.register_new_version(
        version_id=candidate_id,
        gold_snapshot_id="9999999999999999999",  # Deliberate mismatch
    )
    assert registered.status == "PREPARING"

    # Validate version against live environment
    val_ok = lm.validate_version(candidate_id)
    assert val_ok is False, "Candidate version with wrong snapshot ID must fail validation"

    meta = lm.get_version(candidate_id)
    assert meta.status == "FAILED"
    assert "mismatch" in meta.validation_details.get("error", "").lower()

    # Attempting to publish a failed or mismatched version must be blocked
    with pytest.raises(Exception):
        lm.publish_version(candidate_id)

    # Verify active serving version remains untouched and intact
    current_active = lm.get_active_version()
    assert current_active.version_id == active_ver.version_id


# ==============================================================================
# Test 10: Multi-Ticker Concurrency & Zero Data Leakage
# ==============================================================================

@pytest.mark.anyio
async def test_e2e_multi_ticker_concurrency_and_isolation():
    """Verify concurrent requests across distinct tickers have zero cross-leakage."""
    feast_adapter = FeastQuantFeaturesAdapter()
    ml_adapter = MLPredictionAdapter(feast_adapter=feast_adapter)

    tickers = ["AAPL", "MSFT", "NVDA", "AMZN"]

    # Run parallel predictions
    tasks = [ml_adapter.predict(t) for t in tickers]
    results = await asyncio.gather(*tasks)

    seen_correlations = set()
    for t, r in zip(tickers, results):
        assert r.status == "SUCCESS"
        assert r.ticker == t
        assert r.correlation_id not in seen_correlations
        seen_correlations.add(r.correlation_id)
        assert r.features_used is not None
        assert "close_price" in r.features_used
        assert r.predicted_direction in (0, 1)

    # Verify prices differ between tickers (confirming distinct feature loads)
    prices = {r.ticker: r.features_used["close_price"] for r in results}
    assert len(set(prices.values())) == len(tickers), "Distinct tickers must load distinct prices"
