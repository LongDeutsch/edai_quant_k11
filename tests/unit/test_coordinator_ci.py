"""CI verification tests for QuantCoordinator, kagent/aregistry manifests & A/B configs (M2-33)."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, Dict

import pytest
import yaml

from quant_edai.llm.agents import (
    A2ATaskRequest,
    A2ATaskResponse,
    QuantCoordinator,
)
from quant_edai.research_agent.contracts import Citation, ErrorCode, Freshness, ResearchError

REPO_ROOT = Path(__file__).resolve().parents[2]


class _FakeA2AClient:
    """Deterministic A2A client stub for Coordinator synthesis testing."""

    def __init__(self, fail_research: bool = False, fail_all: bool = False) -> None:
        self.fail_research = fail_research
        self.fail_all = fail_all
        self.calls: list[A2ATaskRequest] = []

    async def send_task(self, request: A2ATaskRequest, client: Any = None) -> A2ATaskResponse:
        self.calls.append(request)
        if self.fail_all or (self.fail_research and "research" in request.target_agent):
            return A2ATaskResponse(
                task_id=request.task_id,
                agent_name=request.target_agent,
                status="ERROR",
                content="",
                error=ResearchError(code=ErrorCode.UPSTREAM, message="Simulated A2A timeout"),
            )
        if "features" in request.target_agent:
            return A2ATaskResponse(
                task_id=request.task_id,
                agent_name=request.target_agent,
                status="SUCCESS",
                content="AAPL close=133.28, RSI_14=66.38, MACD=1.42",
                latency_ms=42.5,
            )
        return A2ATaskResponse(
            task_id=request.task_id,
            agent_name=request.target_agent,
            status="SUCCESS",
            content="ML forecast=DOWN (0.4024 UP / 0.5976 DOWN). Supply chain risks cited.",
            citations=[
                Citation(
                    document_id="AAPL_10-K_risk_factors_01_005",
                    source_name="sec_10k_qdrant",
                    freshness=Freshness(published_at=None, ingested_at=None),
                    title="Item 1A. Risk Factors",
                )
            ],
            latency_ms=115.0,
        )


def test_coordinator_synthesizes_full_memo_and_preserves_citations():
    fake = _FakeA2AClient()
    coord = QuantCoordinator(a2a_client=fake)
    memo = asyncio.run(coord.generate_memo("aapl", "Summarize technicals and 10-K risks"))

    assert memo.status == "SUCCESS"
    assert memo.ticker == "AAPL"
    assert len(fake.calls) == 2
    assert {c.target_agent for c in fake.calls} == {"quant-features-agent", "quant-research-agent"}
    assert "133.28" in memo.quantitative_signals
    assert len(memo.citations) == 1
    assert memo.citations[0].document_id == "AAPL_10-K_risk_factors_01_005"


def test_coordinator_degrades_honestly_on_partial_and_total_a2a_failures():
    partial_memo = asyncio.run(
        QuantCoordinator(a2a_client=_FakeA2AClient(fail_research=True)).generate_memo("NVDA", "Check risks")
    )
    assert partial_memo.status == "PARTIAL"
    assert "[UNAVAILABLE]" in partial_memo.sec_10k_evidence

    error_memo = asyncio.run(
        QuantCoordinator(a2a_client=_FakeA2AClient(fail_all=True)).generate_memo("MSFT", "Check risks")
    )
    assert error_memo.status == "ERROR"


def test_kagent_and_ab_modelconfig_manifests_are_consistent():
    prod_mc = yaml.safe_load((REPO_ROOT / "configs/llm/model_config.yaml").read_text())
    canary_mc = yaml.safe_load((REPO_ROOT / "configs/llm/kagent/model_config_ab_canary.yaml").read_text())
    coord_agent = yaml.safe_load((REPO_ROOT / "configs/llm/kagent/agent_coordinator.yaml").read_text())
    canary_agent = yaml.safe_load((REPO_ROOT / "configs/llm/kagent/agent_features_ab_canary.yaml").read_text())
    hpa = yaml.safe_load((REPO_ROOT / "configs/llm/kagent/coordinator_hpa.yaml").read_text())

    # Unified cloud secret contract across both A/B ModelConfigs
    for mc in (prod_mc, canary_mc):
        assert mc["kind"] == "ModelConfig"
        assert mc["spec"]["apiKeySecret"] == "agentgateway-secrets"
        assert mc["spec"]["apiKeySecretKey"] == "gateway_api_key"
        assert "agentgateway.quant-system.svc.cluster.local:3000/v1" in mc["spec"]["openAI"]["baseUrl"]

    assert prod_mc["spec"]["model"] == "gpt-4o-mini"
    assert canary_mc["spec"]["model"] == "gpt-4.1-mini"
    assert canary_agent["spec"]["declarative"]["modelConfig"] == canary_mc["metadata"]["name"]
    assert coord_agent["spec"]["declarative"]["deployment"]["replicas"] >= 2
    assert hpa["spec"]["minReplicas"] >= 2
    assert hpa["spec"]["maxReplicas"] >= 4


def test_agentgateway_stack_c_contains_weighted_ab_llm_and_a2a_routes():
    docs = list(yaml.safe_load_all((REPO_ROOT / "infra/k8s/gke/agentgateway_stack_c_gke.yaml").read_text()))
    cfg_doc = next(d for d in docs if d and d.get("kind") == "ConfigMap")
    agw_cfg: Dict[str, Any] = yaml.safe_load(cfg_doc["data"]["config.yaml"])

    model_names = [m["name"] for m in agw_cfg["llm"]["models"]]
    assert "${LLM_ROUTE_NAME}" in model_names
    assert "${LLM_CANARY_MODEL}" in model_names

    ab_route = next(r for r in agw_cfg["routes"] if r["name"] == "llm-ab-weighted")
    weights = [b["weight"] for b in ab_route["backends"]]
    assert sum(weights) == 100 and len(weights) == 2

    route_names = {r["name"] for r in agw_cfg["routes"]}
    assert "a2a-quant-features-agent" in route_names
    assert "a2a-quant-research-agent" in route_names
    assert "a2a-quant-features-agent-canary" in route_names
