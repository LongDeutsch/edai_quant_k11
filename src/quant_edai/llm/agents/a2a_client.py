"""Async A2A JSON-RPC client routing strictly through AgentGateway.

All agent-to-agent calls go through AgentGateway (:3000) using Bearer authentication,
never bypassing the gateway to hit specialist agent pods directly.
"""

from __future__ import annotations

import asyncio
import os
import time
import uuid
from typing import Any, Dict, Optional

import httpx

from quant_edai.llm.agents.schemas import A2ATaskRequest, A2ATaskResponse, ErrorCode, ResearchError

DEFAULT_GATEWAY_BASE_URL = "http://agentgateway.quant-system.svc.cluster.local:3000"


def _extract_a2a_text(payload: Dict[str, Any]) -> str:
    """Extract human-readable text from an A2A JSON-RPC 2.0 response payload."""
    result = payload.get("result") or {}
    # Standard A2A Message / Task artifacts or status.message parts
    parts = []
    status_msg = (result.get("status") or {}).get("message") or {}
    for p in status_msg.get("parts") or []:
        if isinstance(p, dict) and p.get("text"):
            parts.append(str(p["text"]))
    for artifact in result.get("artifacts") or []:
        for p in artifact.get("parts") or []:
            if isinstance(p, dict) and p.get("text"):
                parts.append(str(p["text"]))
    for p in result.get("parts") or []:
        if isinstance(p, dict) and p.get("text"):
            parts.append(str(p["text"]))
    if parts:
        return "\n".join(parts).strip()
    if isinstance(result.get("text"), str):
        return result["text"].strip()
    return str(result) if result else ""


class GatewayA2AClient:
    """One-way A2A client forwarding JSON-RPC 2.0 message/send requests via AgentGateway."""

    def __init__(
        self,
        gateway_base_url: Optional[str] = None,
        gateway_api_key: Optional[str] = None,
        timeout_sec: float = 30.0,
        max_retries: int = 1,
    ) -> None:
        self.gateway_base_url = (
            gateway_base_url or os.environ.get("AGENTGATEWAY_BASE_URL", DEFAULT_GATEWAY_BASE_URL)
        ).rstrip("/")
        self.gateway_api_key = (
            gateway_api_key if gateway_api_key is not None else os.environ.get("GATEWAY_API_KEY", "")
        ).strip()
        self.timeout_sec = timeout_sec
        self.max_retries = max(0, max_retries)

    def _headers(self, correlation_id: str) -> Dict[str, str]:
        headers = {
            "Content-Type": "application/json",
            "X-Correlation-ID": correlation_id,
        }
        if self.gateway_api_key:
            headers["Authorization"] = f"Bearer {self.gateway_api_key}"
        return headers

    def build_jsonrpc_payload(self, req: A2ATaskRequest) -> Dict[str, Any]:
        """Build standards-compliant A2A JSON-RPC 2.0 `message/send` payload."""
        return {
            "jsonrpc": "2.0",
            "id": req.task_id,
            "method": "message/send",
            "params": {
                "message": {
                    "messageId": f"msg-{uuid.uuid4().hex[:12]}",
                    "role": "user",
                    "parts": [
                        {
                            "kind": "text",
                            "text": f"[ticker={req.ticker}] {req.query}",
                        }
                    ],
                },
                "metadata": {
                    "ticker": req.ticker,
                    "correlation_id": req.correlation_id,
                },
            },
        }

    async def send_task(
        self,
        req: A2ATaskRequest,
        *,
        client: Optional[httpx.AsyncClient] = None,
    ) -> A2ATaskResponse:
        """Send an A2A task through AgentGateway route `/a2a/{target_agent}`."""
        t0 = time.perf_counter()
        url = f"{self.gateway_base_url}/a2a/{req.target_agent}/"
        payload = self.build_jsonrpc_payload(req)
        headers = self._headers(req.correlation_id)

        last_err: Optional[Exception] = None
        for attempt in range(self.max_retries + 1):
            try:
                if client is not None:
                    resp = await client.post(url, json=payload, headers=headers, timeout=self.timeout_sec)
                else:
                    async with httpx.AsyncClient(timeout=self.timeout_sec) as owned:
                        resp = await owned.post(url, json=payload, headers=headers)

                latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
                if resp.status_code != 200:
                    return A2ATaskResponse(
                        task_id=req.task_id,
                        agent_name=req.target_agent,
                        status="ERROR",
                        latency_ms=latency_ms,
                        error=ResearchError(
                            code=ErrorCode.UPSTREAM,
                            message=f"A2A route {url} returned HTTP {resp.status_code}: {resp.text[:200]}",
                        ),
                    )
                body = resp.json()
                if "error" in body and body["error"]:
                    return A2ATaskResponse(
                        task_id=req.task_id,
                        agent_name=req.target_agent,
                        status="ERROR",
                        latency_ms=latency_ms,
                        raw_payload=body,
                        error=ResearchError(
                            code=ErrorCode.UPSTREAM,
                            message=f"A2A JSON-RPC error: {body['error']}",
                        ),
                    )
                return A2ATaskResponse(
                    task_id=req.task_id,
                    agent_name=req.target_agent,
                    status="SUCCESS",
                    content=_extract_a2a_text(body),
                    latency_ms=latency_ms,
                    raw_payload=body,
                )
            except (httpx.TimeoutException, asyncio.TimeoutError) as exc:
                last_err = exc
                if attempt < self.max_retries:
                    await asyncio.sleep(0.2 * (attempt + 1))
                    continue
                latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
                return A2ATaskResponse(
                    task_id=req.task_id,
                    agent_name=req.target_agent,
                    status="TIMEOUT",
                    latency_ms=latency_ms,
                    error=ResearchError(
                        code=ErrorCode.TIMEOUT,
                        message=f"A2A call to {req.target_agent} timed out after {self.timeout_sec}s: {exc}",
                    ),
                )
            except Exception as exc:
                last_err = exc
                if attempt < self.max_retries:
                    await asyncio.sleep(0.2 * (attempt + 1))
                    continue

        latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        return A2ATaskResponse(
            task_id=req.task_id,
            agent_name=req.target_agent,
            status="ERROR",
            latency_ms=latency_ms,
            error=ResearchError(
                code=ErrorCode.UPSTREAM,
                message=f"A2A call to {req.target_agent} failed: {last_err}",
            ),
        )
