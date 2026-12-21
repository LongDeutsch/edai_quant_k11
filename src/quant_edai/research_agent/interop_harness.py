"""
Stack B - B2.3 Minimal LLM <-> MCP Interoperability Harness.

Provides a minimal, deterministic, non-autonomous 2-turn execution loop:
1. Dynamically discovers MCP tools from Stack A QuantMCPClient.
2. Translates schemas into OpenAI-compatible tool definitions.
3. Sends prompt + tools to official AgentGateway (:3000) with Bearer auth.
4. Executes real tool_calls via QuantMCPClient.
5. Correlates tool_call_ids and submits results to AgentGateway for final grounded text.
6. Measures latency, token counts, correlation tracking, and preserves provenance.

Non-autonomous guarantee: Strictly limits execution to Turn 1 -> Tool execution -> Turn 2.
No recursive while-loop, no autonomous agent loop, no multi-agent coordinator.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from typing import Any, Dict, List, Optional, Tuple

import dotenv
import httpx

from quant_edai.mcp_server.client import QuantMCPClient

dotenv.load_dotenv()
logger = logging.getLogger("InteropHarness")


class LLMToMCPInteropHarness:
    """Minimal non-autonomous async harness connecting AgentGateway LLM to Stack A MCP Server.

    Uses a shared ``httpx.AsyncClient`` (never blocking the asyncio event loop) and propagates
    a single end-to-end deadline across Client -> AgentGateway -> MCP Tool Calls -> AgentGateway.
    """

    def __init__(
        self,
        gateway_url: Optional[str] = None,
        api_key: Optional[str] = None,
        model: str = "qwen2.5:7b",
        mcp_client: Optional[QuantMCPClient] = None,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self.gateway_url = (gateway_url or os.environ.get("GATEWAY_URL", "http://127.0.0.1:3000")).rstrip("/")
        self.api_key = api_key or os.environ.get("GATEWAY_API_KEY")
        if not self.api_key:
            raise ValueError("GATEWAY_API_KEY must be provided or configured in .env")
        self.model = model
        self.mcp_client = mcp_client or QuantMCPClient()
        self._external_http_client = http_client is not None
        self._http_client: Optional[httpx.AsyncClient] = http_client

    def _get_http_client(self) -> httpx.AsyncClient:
        """Lazily create a pooled httpx.AsyncClient for non-blocking Gateway requests."""
        if self._http_client is None or self._http_client.is_closed:
            self._http_client = httpx.AsyncClient(
                limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
            )
            self._external_http_client = False
        return self._http_client

    async def aclose(self) -> None:
        """Close the internally managed AsyncClient cleanly."""
        if self._http_client is not None and not self._external_http_client and not self._http_client.is_closed:
            await self._http_client.aclose()
            self._http_client = None

    async def __aenter__(self) -> "LLMToMCPInteropHarness":
        self._get_http_client()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.aclose()

    async def discover_tools(self) -> List[Dict[str, Any]]:
        """Discover tools from MCP Server and translate into OpenAI-compatible format."""
        raw_tools = await self.mcp_client.list_tools()
        openai_tools = []
        for t in raw_tools:
            openai_tools.append({
                "type": "function",
                "function": {
                    "name": t["name"],
                    "description": t["description"],
                    "parameters": t["input_schema"],
                },
            })
        return openai_tools

    async def _call_gateway_api(
        self,
        endpoint: str,
        payload: Dict[str, Any],
        headers: Optional[Dict[str, str]] = None,
        timeout: float = 60.0,
    ) -> Tuple[int, Dict[str, Any], float]:
        """Asynchronous HTTP call to AgentGateway with remaining-deadline header & latency tracking."""
        if timeout <= 0:
            return 504, {"error": "End-to-end request deadline exceeded before Gateway call"}, 0.0

        req_headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
            "X-Request-Deadline-Ms": str(int(timeout * 1000)),
        }
        if headers:
            req_headers.update(headers)

        url = f"{self.gateway_url}{endpoint}"
        client = self._get_http_client()

        t0 = time.perf_counter()
        try:
            resp = await client.post(
                url,
                json=payload,
                headers=req_headers,
                timeout=httpx.Timeout(timeout),
            )
            elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
            try:
                body_json = resp.json()
            except Exception:
                body_json = {"raw_error": resp.text}
            return resp.status_code, body_json, elapsed_ms
        except httpx.TimeoutException as e:
            elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
            return 504, {"error": f"Gateway request timed out after {timeout:.2f}s: {e}"}, elapsed_ms
        except Exception as e:
            elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
            return 0, {"error": str(e)}, elapsed_ms

    @staticmethod
    def optimize_tool_result_for_context(func_name: str, result: Dict[str, Any]) -> Dict[str, Any]:
        """Optimize tool result JSON payload for LLM context window.

        Removes duplicate text snippets and internal UUIDs while strictly preserving:
        - Exact chunk_id citations
        - Full passage text
        - Section key, title, and subsection title
        - Similarity scores
        - Iceberg snapshot IDs
        - All factual quant feature values
        - Model name and prediction horizon
        - Freshness and stale data warnings
        - SEC document IDs and publication timestamps
        """
        if not isinstance(result, dict):
            return result

        if func_name == "search_filing_chunks":
            hits = result.get("hits", [])
            opt_hits = []
            for h in hits:
                cit = h.get("citation", {}) if isinstance(h.get("citation"), dict) else {}
                opt_hits.append({
                    "chunk_id": h.get("chunk_id"),
                    "score": h.get("score"),
                    "section_key": h.get("section_key"),
                    "section_title": h.get("section_title"),
                    "subsection_title": h.get("subsection_title"),
                    "text": h.get("text"),
                    "citation": {
                        "document_id": cit.get("document_id") or h.get("document_id"),
                        "source_name": cit.get("source_name", "SEC Form 10-K"),
                        "published_at": cit.get("published_at"),
                        "ingested_at": cit.get("ingested_at"),
                    },
                })
            return {
                "status": result.get("status"),
                "ticker": result.get("ticker"),
                "query": result.get("query"),
                "total_hits": result.get("total_hits"),
                "iceberg_snapshot_id": result.get("iceberg_snapshot_id"),
                "hits": opt_hits,
                "error": result.get("error"),
            }

        elif func_name == "fetch_ticker_quant_features":
            # Retain all 10 features, provenance, and freshness, omit duplicate raw_features
            opt = dict(result)
            if "raw_features" in opt and "features" in opt:
                opt.pop("raw_features", None)
            return opt

        return result

    async def execute_roundtrip(
        self,
        prompt: str,
        tools: Optional[List[Dict[str, Any]]] = None,
        correlation_id: Optional[str] = None,
        temperature: float = 0.1,
        max_tokens: int = 1024,
        timeout: float = 60.0,
        optimize_context: bool = True,
    ) -> Dict[str, Any]:
        """Execute a minimal non-autonomous 2-turn LLM <-> MCP roundtrip.

        Turn 1: User prompt -> AgentGateway (Qwen2.5-7B) -> Tool call(s) requested.
        Execution: MCP Server executes tool(s) on live backend (Redis/Qdrant/LightGBM).
        Turn 2: Correlated tool results -> AgentGateway -> Final grounded answer.
        """
        corr_id = correlation_id or f"interop-{int(time.time()*1000)}"
        gateway_headers = {
            "X-Correlation-ID": corr_id,
            "X-Request-ID": corr_id,
        }

        # Step 1: Discover tools if not passed explicitly
        if tools is None:
            available_tools = await self.discover_tools()
        else:
            available_tools = tools

        trace: Dict[str, Any] = {
            "correlation_id": corr_id,
            "prompt": prompt,
            "model": self.model,
            "tools_provided": [t["function"]["name"] for t in available_tools],
            "turn1": {},
            "tools_executed": [],
            "turn2": {},
            "total_latency_ms": 0.0,
            "success": False,
            "is_grounded": False,
        }

        t_start = time.perf_counter()
        deadline = time.monotonic() + float(timeout)

        def _remaining_timeout() -> float:
            return deadline - time.monotonic()

        # Step 2: Turn 1 - Request LLM with tools
        messages: List[Dict[str, Any]] = [
            {"role": "user", "content": prompt}
        ]

        turn1_payload = {
            "model": self.model,
            "messages": messages,
            "temperature": temperature,
            "max_tokens": max_tokens,
        }
        if available_tools:
            turn1_payload["tools"] = available_tools

        rem_turn1 = _remaining_timeout()
        status1, resp1, latency1 = await self._call_gateway_api(
            "/v1/chat/completions",
            turn1_payload,
            headers=gateway_headers,
            timeout=rem_turn1,
        )

        trace["turn1"] = {
            "status_code": status1,
            "latency_ms": latency1,
            "remaining_deadline_ms_before_call": round(max(0.0, rem_turn1) * 1000, 2),
            "raw_response": resp1,
        }

        if status1 != 200:
            trace["total_latency_ms"] = round((time.perf_counter() - t_start) * 1000, 2)
            trace["error"] = f"Turn 1 Gateway HTTP error: {status1}"
            return trace

        choice = resp1.get("choices", [{}])[0]
        assistant_message = choice.get("message", {})
        finish_reason = choice.get("finish_reason")
        tool_calls = assistant_message.get("tool_calls") or []

        trace["turn1"]["finish_reason"] = finish_reason
        trace["turn1"]["tool_calls_count"] = len(tool_calls)

        # If LLM did not request tool calls (e.g. conversational prompt or no-tool mode)
        if finish_reason != "tool_calls" or not tool_calls:
            trace["success"] = True
            trace["is_grounded"] = False
            trace["direct_response"] = assistant_message.get("content", "")
            trace["total_latency_ms"] = round((time.perf_counter() - t_start) * 1000, 2)
            return trace

        # Step 3: Execute tool calls through Stack A MCP Client with shared deadline enforcement
        messages.append(assistant_message)

        for tc in tool_calls:
            tc_id = tc.get("id", f"call_{int(time.time()*1000)}")
            func_obj = tc.get("function", {})
            func_name = func_obj.get("name", "")
            raw_args = func_obj.get("arguments", "{}")

            try:
                parsed_args = json.loads(raw_args) if isinstance(raw_args, str) else (raw_args or {})
            except Exception as pe:
                parsed_args = {"_parse_error": str(pe), "_raw": raw_args}

            rem_tool = _remaining_timeout()
            if rem_tool <= 0:
                trace["total_latency_ms"] = round((time.perf_counter() - t_start) * 1000, 2)
                trace["error"] = f"End-to-end deadline exceeded before MCP tool '{func_name}'"
                return trace

            t_tool_0 = time.perf_counter()
            try:
                tool_res_obj = await asyncio.wait_for(
                    self.mcp_client.call_tool(func_name, parsed_args),
                    timeout=rem_tool,
                )
            except asyncio.TimeoutError:
                trace["total_latency_ms"] = round((time.perf_counter() - t_start) * 1000, 2)
                trace["error"] = f"MCP tool '{func_name}' exceeded remaining deadline ({rem_tool:.2f}s)"
                return trace
            t_tool_elapsed = round((time.perf_counter() - t_tool_0) * 1000, 2)

            tool_result = tool_res_obj.get("result", {})
            is_err = tool_res_obj.get("is_error", False)

            trace["tools_executed"].append({
                "tool_call_id": tc_id,
                "tool_name": func_name,
                "arguments": parsed_args,
                "latency_ms": t_tool_elapsed,
                "remaining_deadline_ms_before_call": round(rem_tool * 1000, 2),
                "is_error": is_err,
                "result": tool_result,
            })

            payload_for_context = (
                self.optimize_tool_result_for_context(func_name, tool_result)
                if optimize_context
                else tool_result
            )

            # Append correlated tool message for Turn 2
            messages.append({
                "role": "tool",
                "tool_call_id": tc_id,
                "name": func_name,
                "content": json.dumps(payload_for_context),
            })

        # Step 4: Turn 2 - Send tool responses back to LLM for final synthesis with remaining deadline
        turn2_payload = {
            "model": self.model,
            "messages": messages,
            "temperature": temperature,
            "max_tokens": max_tokens,
        }

        rem_turn2 = _remaining_timeout()
        status2, resp2, latency2 = await self._call_gateway_api(
            "/v1/chat/completions",
            turn2_payload,
            headers=gateway_headers,
            timeout=rem_turn2,
        )

        trace["turn2"] = {
            "status_code": status2,
            "latency_ms": latency2,
            "remaining_deadline_ms_before_call": round(max(0.0, rem_turn2) * 1000, 2),
            "raw_response": resp2,
        }

        if status2 != 200:
            trace["total_latency_ms"] = round((time.perf_counter() - t_start) * 1000, 2)
            trace["error"] = f"Turn 2 Gateway HTTP error: {status2}"
            return trace

        choice2 = resp2.get("choices", [{}])[0]
        final_msg = choice2.get("message", {})
        final_content = final_msg.get("content", "")
        usage2 = resp2.get("usage", {})

        trace["turn2"]["content"] = final_content
        trace["turn2"]["finish_reason"] = choice2.get("finish_reason")
        trace["turn2"]["usage"] = usage2
        trace["final_grounded_answer"] = final_content
        trace["success"] = True
        trace["is_grounded"] = True
        trace["total_latency_ms"] = round((time.perf_counter() - t_start) * 1000, 2)

        return trace
