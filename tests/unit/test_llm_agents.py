"""Unit tests for Stack C src/quant_edai/llm/agents/ package (A2A, Warmup, Coordinator)."""

from __future__ import annotations

import asyncio

import httpx

from quant_edai.llm.agents import (
    AgentWarmupPool,
    GatewayA2AClient,
    PROMPT_VERSION,
    QuantCoordinator,
)


def _mock_transport(handler):
    return httpx.MockTransport(handler)


def test_coordinator_synthesizes_memo_via_one_way_a2a_through_gateway():
    seen_urls = []
    seen_auth = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        seen_auth.append(request.headers.get("authorization"))
        if "quant-features-agent" in str(request.url):
            return httpx.Response(
                200,
                json={
                    "jsonrpc": "2.0",
                    "id": "t1",
                    "result": {
                        "status": {
                            "state": "completed",
                            "message": {
                                "parts": [{"kind": "text", "text": "AAPL close=$133.28, RSI14=66.38"}]
                            },
                        }
                    },
                },
            )
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": "t2",
                "result": {
                    "artifacts": [
                        {
                            "parts": [
                                {
                                    "kind": "text",
                                    "text": "Direction: UP (0.68). Citation: AAPL_10-K_risk_factors_00_001",
                                }
                            ]
                        }
                    ]
                },
            },
        )

    async def _run():
        a2a = GatewayA2AClient(
            gateway_base_url="http://agentgateway.quant-system.svc.cluster.local:3000",
            gateway_api_key="gw-key-123",
        )
        coord = QuantCoordinator(a2a_client=a2a)
        async with httpx.AsyncClient(transport=_mock_transport(handler)) as client:
            return await coord.generate_memo("aapl", "Summarize risk and signal", client=client)

    memo = asyncio.run(_run())
    assert memo.status == "SUCCESS"
    assert memo.ticker == "AAPL"
    assert memo.prompt_version == PROMPT_VERSION
    assert "133.28" in memo.quantitative_signals
    assert "AAPL_10-K_risk_factors_00_001" in memo.sec_10k_evidence
    assert len(seen_urls) == 2
    assert all("agentgateway.quant-system.svc.cluster.local:3000/a2a/" in u for u in seen_urls)
    assert all(a == "Bearer gw-key-123" for a in seen_auth)


def test_warmup_pool_probes_gateway_and_agent_cards():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"ok": True})

    async def _run():
        pool = AgentWarmupPool(
            gateway_base_url="http://agentgateway.quant-system.svc.cluster.local:3000",
            gateway_api_key="gw-key-123",
            worker_pool_size=2,
        )
        async with httpx.AsyncClient(transport=_mock_transport(handler)) as client:
            return await pool.warmup(client=client)

    report = asyncio.run(_run())
    assert report.all_ready is True
    assert report.worker_pool_size == 2
    assert len(report.checks) == 3
    assert all(c.ready for c in report.checks)
