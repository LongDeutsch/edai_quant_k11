"""Unit tests verifying LLMToMCPInteropHarness async HTTP and cross-layer deadline propagation (#11)."""

from __future__ import annotations

import asyncio
import inspect
import json
import time
from typing import Any, Dict, List

import httpx
import pytest

from quant_edai.research_agent.interop_harness import LLMToMCPInteropHarness


class _SlowMCPClient:
    """In-process test double verifying asyncio.wait_for deadline enforcement."""

    def __init__(self, delay_sec: float = 0.05) -> None:
        self.delay_sec = delay_sec
        self.calls: List[str] = []

    async def list_tools(self) -> List[Dict[str, Any]]:
        return [{
            "name": "fetch_ticker_quant_features",
            "description": "Fetch quant features",
            "input_schema": {"type": "object", "properties": {"ticker": {"type": "string"}}},
        }]

    async def call_tool(self, name: str, args: Dict[str, Any]) -> Dict[str, Any]:
        self.calls.append(name)
        await asyncio.sleep(self.delay_sec)
        return {"is_error": False, "result": {"ticker": args.get("ticker", "AAPL"), "status": "SUCCESS"}}


def test_call_gateway_api_is_async_coroutine():
    """_call_gateway_api must be an async coroutine using httpx (never blocking urllib)."""
    assert inspect.iscoroutinefunction(LLMToMCPInteropHarness._call_gateway_api)
    src = inspect.getsource(LLMToMCPInteropHarness)
    assert "urllib" not in src
    assert "httpx.AsyncClient" in src


@pytest.mark.anyio
async def test_interop_harness_propagates_decreasing_deadline_and_headers():
    """Verify X-Request-Deadline-Ms shrinks across Turn 1 -> MCP Tool -> Turn 2."""
    seen_deadlines: List[int] = []
    turn_counter = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal turn_counter
        turn_counter += 1
        seen_deadlines.append(int(request.headers["X-Request-Deadline-Ms"]))
        await asyncio.sleep(0.05)
        if turn_counter == 1:
            return httpx.Response(200, json={
                "choices": [{
                    "finish_reason": "tool_calls",
                    "message": {
                        "role": "assistant",
                        "content": None,
                        "tool_calls": [{
                            "id": "call_1",
                            "type": "function",
                            "function": {
                                "name": "fetch_ticker_quant_features",
                                "arguments": json.dumps({"ticker": "AAPL"}),
                            },
                        }],
                    },
                }],
            })
        return httpx.Response(200, json={
            "choices": [{
                "finish_reason": "stop",
                "message": {"role": "assistant", "content": "Grounded AAPL summary."},
            }],
            "usage": {"total_tokens": 25},
        })

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        harness = LLMToMCPInteropHarness(
            gateway_url="http://gateway.test",
            api_key="test-key",
            mcp_client=_SlowMCPClient(delay_sec=0.06),  # type: ignore[arg-type]
            http_client=client,
        )
        trace = await harness.execute_roundtrip(prompt="Analyze AAPL", timeout=2.0)

    assert trace["success"] is True
    assert trace["is_grounded"] is True
    assert len(seen_deadlines) == 2
    assert seen_deadlines[1] < seen_deadlines[0], (
        f"Turn 2 deadline ({seen_deadlines[1]}ms) must be strictly less than Turn 1 ({seen_deadlines[0]}ms)"
    )


@pytest.mark.anyio
async def test_interop_harness_enforces_deadline_on_slow_mcp_tool():
    """Verify a slow MCP tool is cancelled cleanly when remaining end-to-end deadline expires."""
    async def handler(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(0.05)
        return httpx.Response(200, json={
            "choices": [{
                "finish_reason": "tool_calls",
                "message": {
                    "role": "assistant",
                    "tool_calls": [{
                        "id": "call_slow",
                        "type": "function",
                        "function": {"name": "fetch_ticker_quant_features", "arguments": '{"ticker": "AAPL"}'},
                    }],
                },
            }],
        })

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        harness = LLMToMCPInteropHarness(
            gateway_url="http://gateway.test",
            api_key="test-key",
            mcp_client=_SlowMCPClient(delay_sec=2.0),  # type: ignore[arg-type]
            http_client=client,
        )
        t0 = time.monotonic()
        trace = await harness.execute_roundtrip(prompt="Analyze AAPL", timeout=0.15)
        elapsed = time.monotonic() - t0

    assert trace["success"] is False
    assert "deadline" in trace.get("error", "").lower()
    assert elapsed < 0.8, f"Expected fast deadline abort, took {elapsed:.2f}s"
