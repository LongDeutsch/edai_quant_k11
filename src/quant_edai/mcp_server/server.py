"""Standards-compliant MCP Server for Quant EDAI (Stack A A6.1-A6.2).

Exposes exactly 3 tools:
1. search_filing_chunks: Natural language semantic search over 10-K filings with citations & provenance.
2. fetch_ticker_quant_features: Online technical features from Feast / Redis online store (<10ms SLA).
3. predict_ticker_direction: Next-bar directional prediction using real trained LightGBM champion model.
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
import json
import logging
import os
import sys
import time
from typing import Any, Dict, List, Optional

from mcp.server.mcpserver import MCPServer

from quant_edai.mcp_server.adapters import (
    FeastBackendAdapter,
    MLPredictionAdapter,
    RetrievalBackendAdapter,
)
from quant_edai.mcp_server.contracts import (
    FetchTickerQuantFeaturesOutput,
    PredictTickerDirectionOutput,
    SearchFilingChunksOutput,
    generate_correlation_id,
)

# Configure structured logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(name)s] %(message)s",
)
logger = logging.getLogger("QuantMCPServer")


class ServerMetrics:
    """Tracks latency, call count, and error metrics per MCP tool."""

    def __init__(self) -> None:
        self.call_count: Dict[str, int] = {}
        self.success_count: Dict[str, int] = {}
        self.error_count: Dict[str, int] = {}
        self.total_latency_ms: Dict[str, float] = {}

    def record(self, tool_name: str, success: bool, latency_ms: float) -> None:
        """Record a single MCP tool invocation outcome and latency in milliseconds."""
        if tool_name not in self.call_count:
            self.call_count[tool_name] = 0
            self.success_count[tool_name] = 0
            self.error_count[tool_name] = 0
            self.total_latency_ms[tool_name] = 0.0

        self.call_count[tool_name] += 1
        if success:
            self.success_count[tool_name] += 1
        else:
            self.error_count[tool_name] += 1
        self.total_latency_ms[tool_name] += latency_ms

    def snapshot(self) -> Dict[str, Any]:
        """Return aggregated call counts, error rates, and average latency per MCP tool."""
        result = {}
        for tool, total in self.call_count.items():
            succ = self.success_count.get(tool, 0)
            err = self.error_count.get(tool, 0)
            tot_lat = self.total_latency_ms.get(tool, 0.0)
            avg_lat = round(tot_lat / total, 2) if total > 0 else 0.0
            result[tool] = {
                "total_calls": total,
                "success_calls": succ,
                "error_calls": err,
                "error_rate": round(err / total, 4) if total > 0 else 0.0,
                "avg_latency_ms": avg_lat,
            }
        return result


def check_backend_readiness(
    retrieval_adapter: Optional[RetrievalBackendAdapter] = None,
    feast_adapter: Optional[FeastBackendAdapter] = None,
    ml_adapter: Optional[MLPredictionAdapter] = None,
) -> Dict[str, Any]:
    """Check readiness across all 3 backend services (Qdrant, Redis, ML model)."""
    ret = retrieval_adapter or RetrievalBackendAdapter()
    fst = feast_adapter or FeastBackendAdapter()
    ml = ml_adapter or MLPredictionAdapter()

    # 1. Qdrant
    qdrant_ok = False
    collection_name = ""
    try:
        if ret._is_http_alive():
            qdrant_ok = True
            collection_name = "http_service"
        else:
            svc = ret._get_in_process_service()
            collection_name = svc.collection_name
            qdrant_ok = svc.qdrant_manager.client.collection_exists(collection_name)
    except Exception as e:
        logger.warning(f"Qdrant readiness probe failed: {e}")
        qdrant_ok = False

    # 2. Redis / Feast
    redis_ok = False
    try:
        r_client = fst._get_manager().get_redis_client()
        redis_ok = r_client is not None and bool(r_client.ping())
    except Exception as e:
        logger.warning(f"Redis readiness probe failed: {e}")
        redis_ok = False

    # 3. Model
    model_ok = ml.is_backend_available()

    is_ready = qdrant_ok and redis_ok and model_ok
    return {
        "is_ready": is_ready,
        "backends": {
            "qdrant_vector_db": {
                "ready": qdrant_ok,
                "collection": collection_name,
            },
            "redis_online_store": {
                "ready": redis_ok,
                "host": fst.redis_host,
                "port": fst.redis_port,
            },
            "ml_champion_model": {
                "ready": model_ok,
                "model_path": str(ml.model_path),
            },
        },
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def create_mcp_server(
    retrieval_adapter: Optional[RetrievalBackendAdapter] = None,
    feast_adapter: Optional[FeastBackendAdapter] = None,
    ml_adapter: Optional[MLPredictionAdapter] = None,
) -> MCPServer:
    """Factory creating and wiring the standards-compliant Quant MCP Server."""

    server = MCPServer(
        name="quant-mcp-backend",
        version="1.0.0",
        instructions=(
            "Quant Financial Intelligence MCP Server. "
            "Exposes tools to search SEC 10-K financial filings with citations, "
            "fetch low-latency quant technical indicators from Feast/Redis, "
            "and predict price direction using real trained ML models."
        ),
    )

    # Initialize backend adapters
    _retrieval = retrieval_adapter or RetrievalBackendAdapter()
    _feast = feast_adapter or FeastBackendAdapter()
    _ml = ml_adapter or MLPredictionAdapter(feast_adapter=_feast)

    metrics = ServerMetrics()
    server.metrics = metrics
    server.check_backend_readiness = lambda: check_backend_readiness(_retrieval, _feast, _ml)
    server.get_metrics = lambda: metrics.snapshot()

    # --------------------------------------------------------------------------
    # Tool 1: search_filing_chunks
    # --------------------------------------------------------------------------
    @server.tool(
        name="search_filing_chunks",
        description=(
            "Search SEC Form 10-K financial filings using natural language queries in English. "
            "Queries Qdrant Vector DB with BGE embeddings, returning text passages with exact citations, "
            "section metadata, Iceberg snapshot IDs, and timestamps."
        ),
    )
    async def search_filing_chunks(
        query: str,
        ticker: str,
        top_k: int = 5,
        section: Optional[str] = None,
        form: Optional[str] = None,
    ) -> SearchFilingChunksOutput:
        corr_id = generate_correlation_id("mcp-rag")
        logger.info(
            f"[{corr_id}] CALL search_filing_chunks: ticker={ticker}, top_k={top_k}, section={section}, query={query[:60]}..."
        )
        t0 = time.perf_counter()
        try:
            res = await asyncio.wait_for(
                _retrieval.search(
                    query=query,
                    ticker=ticker,
                    top_k=top_k,
                    section=section,
                    form=form,
                    correlation_id=corr_id,
                ),
                timeout=15.0,
            )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            metrics.record("search_filing_chunks", success=(res.status == "SUCCESS"), latency_ms=elapsed_ms)
            logger.info(
                f"[{corr_id}] COMPLETED search_filing_chunks: status={res.status}, hits={res.total_hits}, latency={elapsed_ms:.2f}ms"
            )
            return res
        except asyncio.TimeoutError:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            metrics.record("search_filing_chunks", success=False, latency_ms=elapsed_ms)
            logger.error(f"[{corr_id}] TIMEOUT in search_filing_chunks after {elapsed_ms:.2f}ms")
            return SearchFilingChunksOutput(
                status="ERROR",
                correlation_id=corr_id,
                ticker=ticker,
                query=query,
                total_hits=0,
                latency_ms=round(elapsed_ms, 2),
                error={"code": "timeout", "message": "Search request timed out after 15.0s"},
            )

    # --------------------------------------------------------------------------
    # Tool 2: fetch_ticker_quant_features
    # --------------------------------------------------------------------------
    @server.tool(
        name="fetch_ticker_quant_features",
        description=(
            "Fetch real-time online quantitative technical features for a ticker symbol from Feast Feature Store "
            "(Redis online store). Returns 10 technical indicators (close, volume, SMA ratios, RSI, MACD, volatility) "
            "with sub-10ms SLA tracking and data lineage."
        ),
    )
    async def fetch_ticker_quant_features(
        ticker: str,
        dataset_id: Optional[str] = None,
    ) -> FetchTickerQuantFeaturesOutput:
        corr_id = generate_correlation_id("mcp-feast")
        logger.info(f"[{corr_id}] CALL fetch_ticker_quant_features: ticker={ticker}, dataset_id={dataset_id}")
        t0 = time.perf_counter()
        try:
            res = await asyncio.wait_for(
                _feast.fetch_features(
                    ticker=ticker,
                    dataset_id=dataset_id,
                    correlation_id=corr_id,
                ),
                timeout=5.0,
            )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            metrics.record("fetch_ticker_quant_features", success=(res.status == "SUCCESS"), latency_ms=elapsed_ms)
            logger.info(
                f"[{corr_id}] COMPLETED fetch_ticker_quant_features: status={res.status}, sla_met={res.sub_10ms_sla_met}, latency={elapsed_ms:.2f}ms"
            )
            return res
        except asyncio.TimeoutError:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            metrics.record("fetch_ticker_quant_features", success=False, latency_ms=elapsed_ms)
            logger.error(f"[{corr_id}] TIMEOUT in fetch_ticker_quant_features after {elapsed_ms:.2f}ms")
            return FetchTickerQuantFeaturesOutput(
                status="ERROR",
                correlation_id=corr_id,
                ticker=ticker,
                retrieval_latency_ms=round(elapsed_ms, 2),
                error={"code": "timeout", "message": "Feast retrieval timed out after 5.0s"},
            )

    # --------------------------------------------------------------------------
    # Tool 3: predict_ticker_direction
    # --------------------------------------------------------------------------
    @server.tool(
        name="predict_ticker_direction",
        description=(
            "Predict next-bar price direction (UP or DOWN) for a stock ticker symbol using real trained "
            "LightGBM Champion Classifier. Automatically retrieves online technical features from Feast, "
            "evaluates class probabilities, and returns structured confidence scores without fabricated data."
        ),
    )
    async def predict_ticker_direction(
        ticker: str,
        model_version: Optional[str] = None,
    ) -> PredictTickerDirectionOutput:
        corr_id = generate_correlation_id("mcp-ml")
        logger.info(f"[{corr_id}] CALL predict_ticker_direction: ticker={ticker}, model_version={model_version}")
        t0 = time.perf_counter()
        try:
            res = await asyncio.wait_for(
                _ml.predict(
                    ticker=ticker,
                    model_version=model_version,
                    correlation_id=corr_id,
                ),
                timeout=10.0,
            )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            metrics.record("predict_ticker_direction", success=(res.status == "SUCCESS"), latency_ms=elapsed_ms)
            logger.info(
                f"[{corr_id}] COMPLETED predict_ticker_direction: status={res.status}, label={res.predicted_label}, prob={res.probability_up}, latency={elapsed_ms:.2f}ms"
            )
            return res
        except asyncio.TimeoutError:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            metrics.record("predict_ticker_direction", success=False, latency_ms=elapsed_ms)
            logger.error(f"[{corr_id}] TIMEOUT in predict_ticker_direction after {elapsed_ms:.2f}ms")
            return PredictTickerDirectionOutput(
                status="ERROR",
                correlation_id=corr_id,
                ticker=ticker,
                inference_backend="NOT_READY",
                latency_ms=round(elapsed_ms, 2),
                error={"code": "timeout", "message": "ML inference timed out after 10.0s"},
            )

    return server


def main() -> None:
    parser = argparse.ArgumentParser(description="Quant EDAI MCP Server (A6.1-A6.2)")
    parser.add_argument(
        "--transport",
        choices=["stdio", "sse"],
        default="stdio",
        help="Transport protocol: 'stdio' (default) or 'sse'",
    )
    parser.add_argument(
        "--host",
        default=os.environ.get("MCP_HOST", "0.0.0.0"),
        help="Host to bind for SSE transport (default: 0.0.0.0)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("MCP_PORT", "8005")),
        help="Port to bind for SSE transport (default: 8005)",
    )
    args = parser.parse_args()

    server = create_mcp_server()

    if args.transport == "stdio":
        logger.info("Starting Quant MCP Server via stdio transport...")
        server.run(transport="stdio")
    elif args.transport == "sse":
        logger.info(f"Starting Quant MCP Server via SSE transport on {args.host}:{args.port}...")
        server.run(transport="sse", host=args.host, port=args.port)


if __name__ == "__main__":
    main()
