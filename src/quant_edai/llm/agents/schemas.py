"""Structured Pydantic schemas for Stack C A2A messaging, warmup, and investment memos.

Reuses domain contracts (``Citation``, ``ErrorCode``, ``Freshness``, ``ResearchError``)
from ``quant_edai.research_agent.contracts`` without duplicating definitions.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, Field

from quant_edai.research_agent.contracts import (
    Citation,
    ErrorCode,
    Freshness,
    ResearchError,
)


class A2ATaskRequest(BaseModel):
    """Outbound one-way A2A JSON-RPC task request routed via AgentGateway."""

    task_id: str
    target_agent: str
    ticker: str
    query: str
    correlation_id: str


class A2ATaskResponse(BaseModel):
    """Normalized response from a specialist agent invoked over A2A."""

    task_id: str
    agent_name: str
    status: Literal["SUCCESS", "ERROR", "TIMEOUT"]
    content: str = ""
    latency_ms: float = 0.0
    citations: List[Citation] = Field(default_factory=list)
    raw_payload: Dict[str, Any] = Field(default_factory=dict)
    error: Optional[ResearchError] = None


class WarmupCheckResult(BaseModel):
    """Readiness result of a single warm-standby dependency probe."""

    component: str
    endpoint: str
    ready: bool
    latency_ms: float
    detail: str = ""


class WarmupReport(BaseModel):
    """Aggregated WorkerPool / warm-standby readiness snapshot before first user request."""

    all_ready: bool
    worker_pool_size: int
    checks: List[WarmupCheckResult] = Field(default_factory=list)
    warmed_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


class InvestmentMemo(BaseModel):
    """Multi-section investment memo synthesized by Coordinator from Agent 1 & Agent 2."""

    ticker: str
    query: str
    correlation_id: str
    prompt_version: str
    executive_summary: str
    quantitative_signals: str
    ml_directional_forecast: str
    sec_10k_evidence: str
    risk_and_freshness_caveats: str
    agent_responses: List[A2ATaskResponse] = Field(default_factory=list)
    citations: List[Citation] = Field(default_factory=list)
    total_latency_ms: float = 0.0
    generated_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    status: Literal["SUCCESS", "PARTIAL", "ERROR"] = "SUCCESS"


__all__ = [
    "A2ATaskRequest",
    "A2ATaskResponse",
    "Citation",
    "ErrorCode",
    "Freshness",
    "InvestmentMemo",
    "ResearchError",
    "WarmupCheckResult",
    "WarmupReport",
]
