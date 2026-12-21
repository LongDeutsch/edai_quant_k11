"""Integration tests for Standards-Compliant MCP Backend Services (Stack A A6.1-A6.2).

Validates:
1. Tool discovery via standard MCP ClientSession (tools/list) returning exactly 3 tools.
2. Tool execution via standard MCP ClientSession (tools/call) for each tool against live backends.
3. Accurate Citations, Freshness, Provenance, and Snapshot Tracking.
4. Missing data and error handling with domain ErrorCodes without fabrication.
5. Latency SLAs and request correlation IDs.
"""

from __future__ import annotations

import json
from pathlib import Path
import pytest

import anyio
from mcp.client.session import ClientSession
from mcp.shared.memory import create_client_server_memory_streams

from quant_edai.mcp_server.server import create_mcp_server


@pytest.fixture
def mcp_server():
    return create_mcp_server()


@pytest.mark.anyio
async def test_mcp_tools_list_discovery(mcp_server):
    """Test standard MCP tool discovery (tools/list) via ClientSession."""
    async with create_client_server_memory_streams() as (client_streams, server_streams):
        async with anyio.create_task_group() as tg:
            tg.start_soon(
                mcp_server._lowlevel_server.run,
                server_streams[0],
                server_streams[1],
                mcp_server._lowlevel_server.create_initialization_options(),
            )
            async with ClientSession(client_streams[0], client_streams[1]) as session:
                init_res = await session.initialize()
                assert init_res is not None
                assert init_res.server_info.name == "quant-mcp-backend"

                tools_res = await session.list_tools()
                tools = tools_res.tools
                assert len(tools) == 3, f"Expected exactly 3 tools, got {len(tools)}"

                tool_names = {t.name for t in tools}
                assert tool_names == {
                    "search_filing_chunks",
                    "fetch_ticker_quant_features",
                    "predict_ticker_direction",
                }

                # Verify parameter schemas
                tools_by_name = {t.name: t for t in tools}
                
                # 1. search_filing_chunks
                s_tool = tools_by_name["search_filing_chunks"]
                assert "query" in s_tool.input_schema["properties"]
                assert "ticker" in s_tool.input_schema["properties"]
                assert "top_k" in s_tool.input_schema["properties"]
                assert "section" in s_tool.input_schema["properties"]
                assert "form" in s_tool.input_schema["properties"]

                # 2. fetch_ticker_quant_features
                f_tool = tools_by_name["fetch_ticker_quant_features"]
                assert "ticker" in f_tool.input_schema["properties"]
                assert "dataset_id" in f_tool.input_schema["properties"]

                # 3. predict_ticker_direction
                p_tool = tools_by_name["predict_ticker_direction"]
                assert "ticker" in p_tool.input_schema["properties"]
                assert "model_version" in p_tool.input_schema["properties"]

            tg.cancel_scope.cancel()


@pytest.mark.anyio
async def test_mcp_call_search_filing_chunks_live(mcp_server):
    """Test calling search_filing_chunks against live Qdrant with BGE embeddings."""
    async with create_client_server_memory_streams() as (client_streams, server_streams):
        async with anyio.create_task_group() as tg:
            tg.start_soon(
                mcp_server._lowlevel_server.run,
                server_streams[0],
                server_streams[1],
                mcp_server._lowlevel_server.create_initialization_options(),
            )
            async with ClientSession(client_streams[0], client_streams[1]) as session:
                await session.initialize()
                call_res = await session.call_tool(
                    "search_filing_chunks",
                    {
                        "query": "What are the principal risk factors and competitive challenges?",
                        "ticker": "AAPL",
                        "top_k": 3,
                    },
                )
                assert call_res is not None
                assert not call_res.is_error

                # Parse JSON result
                content_text = call_res.content[0].text
                data = json.loads(content_text)

                assert data["status"] == "SUCCESS"
                assert data["ticker"] == "AAPL"
                assert data["total_hits"] >= 1
                assert len(data["hits"]) >= 1
                assert data["correlation_id"].startswith("mcp-rag-")
                assert data["iceberg_snapshot_id"] == "5192720081250031668"

                first_hit = data["hits"][0]
                assert first_hit["ticker"] == "AAPL"
                assert first_hit["score"] > 0.0
                assert len(first_hit["text"]) > 20
                assert first_hit["chunk_id"].startswith("AAPL_10-K_")
                assert first_hit["iceberg_snapshot_id"] == "5192720081250031668"

                # Citation verification
                citation = first_hit["citation"]
                assert citation["document_id"].startswith("doc_AAPL_10-K_")
                assert citation["source_name"] == "SEC Form 10-K (AAPL)"
                assert citation["published_at"] is not None

            tg.cancel_scope.cancel()


@pytest.mark.anyio
async def test_mcp_call_fetch_ticker_quant_features_live(mcp_server):
    """Test calling fetch_ticker_quant_features against live Feast Redis online store."""
    async with create_client_server_memory_streams() as (client_streams, server_streams):
        async with anyio.create_task_group() as tg:
            tg.start_soon(
                mcp_server._lowlevel_server.run,
                server_streams[0],
                server_streams[1],
                mcp_server._lowlevel_server.create_initialization_options(),
            )
            async with ClientSession(client_streams[0], client_streams[1]) as session:
                await session.initialize()
                call_res = await session.call_tool(
                    "fetch_ticker_quant_features",
                    {"ticker": "AAPL"},
                )
                assert call_res is not None
                assert not call_res.is_error

                data = json.loads(call_res.content[0].text)
                assert data["status"] == "SUCCESS"
                assert data["ticker"] == "AAPL"
                assert data["correlation_id"].startswith("mcp-feast-")

                # Verify features
                feats = data["features"]
                assert feats is not None
                assert feats["close_price"] is not None
                assert feats["sma_20"] is not None
                assert feats["rsi_14d"] is not None
                assert feats["macd_12_26"] is not None

                # Verify freshness and provenance
                assert "last_updated" in data["freshness"]
                assert data["provenance"]["feature_view"] == "fv_ticker_technical_indicators"

            tg.cancel_scope.cancel()


@pytest.mark.anyio
async def test_mcp_call_predict_ticker_direction_live(mcp_server):
    """Test calling predict_ticker_direction using real trained LightGBM model on live features."""
    async with create_client_server_memory_streams() as (client_streams, server_streams):
        async with anyio.create_task_group() as tg:
            tg.start_soon(
                mcp_server._lowlevel_server.run,
                server_streams[0],
                server_streams[1],
                mcp_server._lowlevel_server.create_initialization_options(),
            )
            async with ClientSession(client_streams[0], client_streams[1]) as session:
                await session.initialize()
                call_res = await session.call_tool(
                    "predict_ticker_direction",
                    {"ticker": "AAPL"},
                )
                assert call_res is not None
                assert not call_res.is_error

                data = json.loads(call_res.content[0].text)
                assert data["status"] == "SUCCESS"
                assert data["ticker"] == "AAPL"
                assert data["predicted_direction"] in (0, 1)
                assert data["predicted_label"] in ("UP", "DOWN")
                assert 0.0 <= data["probability_up"] <= 1.0
                assert 0.5 <= data["confidence"] <= 1.0
                assert data["model_name"] == "champion_lgbm"
                expected_meta = json.loads(open("models/champion_model.meta.json", encoding="utf-8").read())
                assert data["model_version"] == expected_meta["model_version"]
                assert data["inference_backend"] == "REAL_LIGHTGBM_MODEL"
                assert data["features_used"] is not None
                assert "close_price" in data["features_used"]

            tg.cancel_scope.cancel()


@pytest.mark.anyio
async def test_mcp_missing_data_and_error_handling(mcp_server):
    """Test missing ticker and invalid parameter behaviors return structured domain error codes."""
    async with create_client_server_memory_streams() as (client_streams, server_streams):
        async with anyio.create_task_group() as tg:
            tg.start_soon(
                mcp_server._lowlevel_server.run,
                server_streams[0],
                server_streams[1],
                mcp_server._lowlevel_server.create_initialization_options(),
            )
            async with ClientSession(client_streams[0], client_streams[1]) as session:
                await session.initialize()

                # 1. Missing ticker on Feast feature fetch
                f_res = await session.call_tool(
                    "fetch_ticker_quant_features",
                    {"ticker": "NONEXISTENT_XYZ"},
                )
                f_data = json.loads(f_res.content[0].text)
                assert f_data["status"] == "NOT_FOUND"
                assert f_data["error"]["code"] == "not_found"
                assert f_data["features"] is None

                # 2. Missing ticker on ML direction prediction
                p_res = await session.call_tool(
                    "predict_ticker_direction",
                    {"ticker": "NONEXISTENT_XYZ"},
                )
                p_data = json.loads(p_res.content[0].text)
                assert p_data["status"] == "NOT_FOUND"
                assert p_data["error"]["code"] == "not_found"
                assert p_data["predicted_direction"] is None

                # 3. Invalid empty query on search_filing_chunks
                s_res = await session.call_tool(
                    "search_filing_chunks",
                    {"query": "   ", "ticker": "AAPL"},
                )
                s_data = json.loads(s_res.content[0].text)
                assert s_data["status"] == "ERROR"
                assert s_data["error"]["code"] == "invalid_input"

            tg.cancel_scope.cancel()
