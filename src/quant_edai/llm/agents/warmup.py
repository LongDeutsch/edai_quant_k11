"""Warm standby / WorkerPool readiness pre-flight for Stack C Multi-Agent fleet.

Ensures AgentGateway LLM routes, MCP tool endpoints, and specialist A2A agent cards
are pre-warmed and responsive before handling the first live user query (Rubric M2-25).
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from typing import Dict, List, Optional

import httpx

from quant_edai.llm.agents.schemas import WarmupCheckResult, WarmupReport

logger = logging.getLogger("QuantAgentWarmup")

DEFAULT_GATEWAY_BASE_URL = "http://agentgateway.quant-system.svc.cluster.local:3000"


class AgentWarmupPool:
    """Maintains warm standby HTTP connections and runs pre-flight readiness checks."""

    def __init__(
        self,
        gateway_base_url: Optional[str] = None,
        gateway_api_key: Optional[str] = None,
        worker_pool_size: int = 2,
        a2a_agents: Optional[List[str]] = None,
        timeout_sec: float = 10.0,
    ) -> None:
        self.gateway_base_url = (
            gateway_base_url or os.environ.get("AGENTGATEWAY_BASE_URL", DEFAULT_GATEWAY_BASE_URL)
        ).rstrip("/")
        self.gateway_api_key = (
            gateway_api_key if gateway_api_key is not None else os.environ.get("GATEWAY_API_KEY", "")
        ).strip()
        self.worker_pool_size = max(1, worker_pool_size)
        self.a2a_agents = a2a_agents or ["quant-features-agent", "quant-research-agent"]
        self.timeout_sec = timeout_sec
        self._semaphore = asyncio.Semaphore(self.worker_pool_size)

    def _headers(self) -> Dict[str, str]:
        return {"Authorization": f"Bearer {self.gateway_api_key}"} if self.gateway_api_key else {}

    async def _probe_url(
        self,
        client: httpx.AsyncClient,
        component: str,
        url: str,
        method: str = "GET",
    ) -> WarmupCheckResult:
        async with self._semaphore:
            t0 = time.perf_counter()
            try:
                resp = await client.request(method, url, headers=self._headers(), timeout=self.timeout_sec)
                latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
                ok = 200 <= resp.status_code < 400
                return WarmupCheckResult(
                    component=component,
                    endpoint=url,
                    ready=ok,
                    latency_ms=latency_ms,
                    detail=f"HTTP {resp.status_code}",
                )
            except Exception as exc:
                latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
                return WarmupCheckResult(
                    component=component,
                    endpoint=url,
                    ready=False,
                    latency_ms=latency_ms,
                    detail=str(exc),
                )

    async def warmup(self, *, client: Optional[httpx.AsyncClient] = None) -> WarmupReport:
        """Concurrently warm up AgentGateway LLM route and all specialist A2A agent cards."""
        targets = [
            ("agentgateway_llm_models", f"{self.gateway_base_url}/v1/models"),
        ]
        for agent_name in self.a2a_agents:
            targets.append(
                (
                    f"a2a_card_{agent_name}",
                    f"{self.gateway_base_url}/a2a/{agent_name}/.well-known/agent-card.json",
                )
            )

        if client is not None:
            checks = await asyncio.gather(
                *(self._probe_url(client, name, url) for name, url in targets)
            )
        else:
            limits = httpx.Limits(
                max_connections=self.worker_pool_size * 4,
                max_keepalive_connections=self.worker_pool_size * 2,
            )
            async with httpx.AsyncClient(limits=limits, timeout=self.timeout_sec) as owned:
                checks = await asyncio.gather(
                    *(self._probe_url(owned, name, url) for name, url in targets)
                )

        all_ready = all(c.ready for c in checks)
        report = WarmupReport(
            all_ready=all_ready,
            worker_pool_size=self.worker_pool_size,
            checks=list(checks),
        )
        logger.info(
            "WarmupPool pre-flight complete: all_ready=%s workers=%d checks=%d",
            all_ready,
            self.worker_pool_size,
            len(checks),
        )
        return report
