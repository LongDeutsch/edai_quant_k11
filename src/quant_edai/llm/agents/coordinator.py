"""Coordinator orchestration logic for Quant EDAI Stack C Multi-Agent Investment Memo.

Coordinates one-way A2A calls through AgentGateway to:
- Agent 1 (``quant-features-agent``): quantitative technical features via MCP
- Agent 2 (``quant-research-agent``): ML directional prediction + SEC 10-K citations via MCP
and synthesizes a structured multi-section ``InvestmentMemo``.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from typing import Optional

import httpx

from quant_edai.llm.agents.a2a_client import GatewayA2AClient
from quant_edai.llm.agents.prompts import PROMPT_VERSION
from quant_edai.llm.agents.schemas import A2ATaskRequest, A2ATaskResponse, InvestmentMemo
from quant_edai.observability import record_agent_call, scan_and_record_pii_safety, start_span

FEATURES_AGENT_NAME = "quant-features-agent"
RESEARCH_AGENT_NAME = "quant-research-agent"


class QuantCoordinator:
    """One-way A2A Coordinator synthesizing specialist outputs into a structured memo."""

    def __init__(
        self,
        a2a_client: Optional[GatewayA2AClient] = None,
        features_agent: str = FEATURES_AGENT_NAME,
        research_agent: str = RESEARCH_AGENT_NAME,
    ) -> None:
        self.a2a_client = a2a_client or GatewayA2AClient()
        self.features_agent = features_agent
        self.research_agent = research_agent

    async def generate_memo(
        self,
        ticker: str,
        query: str,
        *,
        correlation_id: Optional[str] = None,
        client: Optional[httpx.AsyncClient] = None,
    ) -> InvestmentMemo:
        """Invoke Agent 1 and Agent 2 concurrently via A2A through AgentGateway and synthesize memo."""
        t0 = time.perf_counter()
        clean_ticker = (ticker or "").strip().upper()
        clean_query = (query or "").strip()
        corr_id = correlation_id or f"coord-{uuid.uuid4().hex[:10]}"
        scan_and_record_pii_safety(f"{clean_ticker} {clean_query}")

        req_features = A2ATaskRequest(
            task_id=f"{corr_id}-feat",
            target_agent=self.features_agent,
            ticker=clean_ticker,
            query=f"Fetch latest quantitative technical features for {clean_ticker}.",
            correlation_id=corr_id,
        )
        req_research = A2ATaskRequest(
            task_id=f"{corr_id}-res",
            target_agent=self.research_agent,
            ticker=clean_ticker,
            query=(
                f"Run directional ML prediction and search SEC Form 10-K filings with citations "
                f"for {clean_ticker} to answer: {clean_query}"
            ),
            correlation_id=corr_id,
        )

        with start_span("coordinator.generate_memo", {"quant.ticker": clean_ticker, "correlation_id": corr_id}):
            feat_resp, res_resp = await asyncio.gather(
                self.a2a_client.send_task(req_features, client=client),
                self.a2a_client.send_task(req_research, client=client),
            )

        total_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        memo = self._synthesize(
            ticker=clean_ticker,
            query=clean_query,
            correlation_id=corr_id,
            feat_resp=feat_resp,
            res_resp=res_resp,
            total_latency_ms=total_ms,
        )
        record_agent_call(
            agent="quant-coordinator-agent",
            status=memo.status.lower(),
            tools_used=[self.features_agent, self.research_agent],
            error_type=None if memo.status == "SUCCESS" else memo.status.lower(),
        )
        return memo

    def _synthesize(
        self,
        *,
        ticker: str,
        query: str,
        correlation_id: str,
        feat_resp: A2ATaskResponse,
        res_resp: A2ATaskResponse,
        total_latency_ms: float,
    ) -> InvestmentMemo:
        ok_feat = feat_resp.status == "SUCCESS"
        ok_res = res_resp.status == "SUCCESS"
        if ok_feat and ok_res:
            status = "SUCCESS"
        elif ok_feat or ok_res:
            status = "PARTIAL"
        else:
            status = "ERROR"

        quant_section = (
            feat_resp.content
            if ok_feat
            else f"[UNAVAILABLE] {feat_resp.error.message if feat_resp.error else feat_resp.status}"
        )
        research_section = (
            res_resp.content
            if ok_res
            else f"[UNAVAILABLE] {res_resp.error.message if res_resp.error else res_resp.status}"
        )

        exec_summary = (
            f"Investment research memo for {ticker} synthesized via one-way A2A "
            f"(Agent 1: {feat_resp.status}, Agent 2: {res_resp.status}, latency={total_latency_ms}ms)."
        )
        caveats = (
            "All quantitative metrics and SEC 10-K citations originate exclusively from MCP tools "
            "routed through AgentGateway. Historical gold bars do not represent live tick quotes."
        )
        all_citations = list(feat_resp.citations) + list(res_resp.citations)

        return InvestmentMemo(
            ticker=ticker,
            query=query,
            correlation_id=correlation_id,
            prompt_version=PROMPT_VERSION,
            executive_summary=exec_summary,
            quantitative_signals=quant_section,
            ml_directional_forecast=research_section,
            sec_10k_evidence=research_section,
            risk_and_freshness_caveats=caveats,
            agent_responses=[feat_resp, res_resp],
            citations=all_citations,
            total_latency_ms=total_latency_ms,
            status=status,
        )
