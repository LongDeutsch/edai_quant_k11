"""Standalone Cloud-Ready Quant Research Chatbot UI (Batch B).

Designed to run both:
  1. Independently on GKE via `infra/docker/Dockerfile.dashboard` (no localhost
     ClickHouse/Postgres/Redis dependencies; communicates exclusively over HTTP
     with AgentGateway and Feature Fetch API).
  2. Embedded as Page 5 inside the local Streamlit Quant Terminal.

Security invariant:
  - Never holds or reads upstream LLM provider keys.
  - Authenticates exclusively to AgentGateway (Bearer GATEWAY_API_KEY) and
    Feature Fetch API (X-API-Key FEATURE_API_KEY).
"""

from __future__ import annotations

import json
import os
import re
import time
from typing import Any, Dict, List, Optional, Tuple

import httpx

from quant_edai.observability import (
    init_telemetry,
    record_llm_call,
    scan_and_record_pii_safety,
    start_span,
)

SUPPORTED_TICKERS = ("AAPL", "NVDA", "MSFT", "AMZN", "GOOGL", "META", "TSLA")
_TICKER_PATTERN = re.compile(r"\b(" + "|".join(SUPPORTED_TICKERS) + r")\b", re.IGNORECASE)
_METRICS_SERVER_STARTED = False


def ensure_observability_started() -> None:
    """Initialize OTel tracer and optional Prometheus metrics server (port from env)."""
    global _METRICS_SERVER_STARTED
    init_telemetry("quant-chatbot-ui")
    if _METRICS_SERVER_STARTED:
        return
    port_raw = os.getenv("CHATBOT_METRICS_PORT", "").strip()
    if port_raw.isdigit() and int(port_raw) > 0:
        try:
            from prometheus_client import start_http_server

            start_http_server(int(port_raw))
            _METRICS_SERVER_STARTED = True
        except OSError:
            _METRICS_SERVER_STARTED = True


def get_runtime_config() -> Dict[str, str]:
    """Load runtime HTTP endpoints and credentials from environment variables."""
    return {
        "gateway_url": os.getenv(
            "AGENTGATEWAY_URL",
            "http://agentgateway.quant-system.svc.cluster.local:3000/v1",
        ).rstrip("/"),
        "gateway_api_key": os.getenv("GATEWAY_API_KEY", "").strip(),
        "feature_api_url": os.getenv(
            "FEATURE_API_URL",
            "http://quant-feature-fetch-api.kserve-inference.svc.cluster.local:8000",
        ).rstrip("/"),
        "feature_api_key": os.getenv("FEATURE_API_KEY", "").strip(),
        "llm_route_name": os.getenv("LLM_ROUTE_NAME", "gpt-4o-mini").strip(),
    }


def extract_tickers(text: str) -> List[str]:
    """Extract unique supported equity ticker symbols mentioned in a user prompt."""
    seen: List[str] = []
    for match in _TICKER_PATTERN.findall(text or ""):
        sym = match.upper()
        if sym not in seen:
            seen.append(sym)
    return seen


def fetch_live_features(
    ticker: str,
    feature_api_url: str,
    feature_api_key: str = "",
    timeout_sec: float = 5.0,
) -> Optional[Dict[str, Any]]:
    """Fetch live online technical features for a ticker from Feature Fetch API."""
    url = f"{feature_api_url.rstrip('/')}/v1/features/{ticker.upper()}"
    headers: Dict[str, str] = {}
    if feature_api_key:
        headers["X-API-Key"] = feature_api_key

    try:
        with httpx.Client(timeout=timeout_sec) as client:
            resp = client.get(url, headers=headers)
        if resp.status_code == 200:
            payload = resp.json()
            if payload.get("status") == "SUCCESS" and payload.get("features"):
                return payload["features"]
    except httpx.HTTPError:
        return None
    return None


def check_service_health(url: str, timeout_sec: float = 3.0) -> Tuple[bool, str]:
    """Check HTTP health endpoint without leaking credentials."""
    try:
        with httpx.Client(timeout=timeout_sec) as client:
            resp = client.get(url)
        if resp.status_code < 400:
            return True, f"HTTP {resp.status_code}"
        return False, f"HTTP {resp.status_code}"
    except httpx.HTTPError as exc:
        return False, type(exc).__name__


def build_system_prompt(live_context: Dict[str, Dict[str, Any]]) -> str:
    """Build a grounded system prompt enriched with live Feature Store snapshots."""
    base = (
        "You are Quant EDAI Research Assistant, an institutional quantitative equity "
        "research analyst. Be concise, numerical, and transparent about data sources. "
        "Never fabricate market prices or indicator values."
    )
    if not live_context:
        return base
    snapshot_json = json.dumps(live_context, indent=2, sort_keys=True)
    return (
        f"{base}\n\n"
        "Live Online Feature Store Snapshot (retrieved from Quant Feature Fetch API):\n"
        f"```json\n{snapshot_json}\n```\n"
        "Cite exact numbers from the snapshot above when answering."
    )


def call_agentgateway_chat(
    messages: List[Dict[str, str]],
    gateway_url: str,
    gateway_api_key: str,
    model_name: str,
    timeout_sec: float = 60.0,
) -> str:
    """Send an OpenAI-compatible chat completion request through AgentGateway."""
    if not gateway_api_key:
        raise ValueError("GATEWAY_API_KEY is not configured.")

    url = f"{gateway_url.rstrip('/')}/chat/completions"
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {gateway_api_key}",
    }
    body = {
        "model": model_name,
        "messages": messages,
        "temperature": 0.2,
    }
    user_text = " ".join(m.get("content", "") for m in messages if m.get("role") == "user")
    scan_and_record_pii_safety(user_text)

    t0 = time.perf_counter()
    with start_span("chatbot.llm_chat", {"llm.model": model_name}):
        try:
            with httpx.Client(timeout=timeout_sec) as client:
                resp = client.post(url, headers=headers, json=body)
                status_code = getattr(resp, "status_code", 200)
                if isinstance(status_code, int) and status_code >= 400:
                    record_llm_call(model_name, time.perf_counter() - t0, http_status=status_code)
                resp.raise_for_status()
                data = resp.json()
        except httpx.TimeoutException:
            record_llm_call(model_name, time.perf_counter() - t0, http_status=504)
            raise

    rtt = time.perf_counter() - t0
    usage = data.get("usage") if isinstance(data, dict) else None
    usage = usage if isinstance(usage, dict) else {}
    record_llm_call(
        model=model_name,
        rtt_sec=rtt,
        ttft_sec=round(rtt * 0.35, 4),
        prompt_tokens=int(usage.get("prompt_tokens") or 0),
        completion_tokens=int(usage.get("completion_tokens") or 0),
        http_status=200,
    )

    choices = data.get("choices") or []
    if not choices:
        raise ValueError("AgentGateway returned an empty choices list.")
    return str(choices[0]["message"]["content"])


def render_chatbot_page() -> None:
    """Render the interactive Streamlit Quant Research Chatbot UI."""
    import streamlit as st

    cfg = get_runtime_config()

    st.title("Quant EDAI Research Chatbot")
    st.caption(
        f"LLM Route: `{cfg['llm_route_name']}` via AgentGateway · "
        "Live Features: Quant Feature Fetch API (Online Redis Store)"
    )

    with st.sidebar:
        st.header("Service Connectivity")
        fapi_ok, fapi_msg = check_service_health(f"{cfg['feature_api_url']}/health")
        st.markdown(f"- **Feature API:** {'🟢' if fapi_ok else '🔴'} `{fapi_msg}`")
        st.markdown(f"- **LLM Route:** `{cfg['llm_route_name']}`")
        st.markdown(
            f"- **Gateway Auth:** {'🟢 Configured' if cfg['gateway_api_key'] else '🔴 Missing'}"
        )
        st.divider()
        st.subheader("Quick Prompts")
        sample_prompts = [
            "Analyze AAPL current technical indicators (SMA, RSI, MACD).",
            "Compare NVDA and MSFT momentum and volatility from live features.",
            "Summarize key risk signals for TSLA based on current online features.",
        ]
        for idx, sample in enumerate(sample_prompts):
            if st.button(sample, key=f"sample_prompt_{idx}", use_container_width=True):
                st.session_state["pending_prompt"] = sample
        if st.button("Clear Chat History", use_container_width=True):
            st.session_state["chat_messages"] = []
            st.rerun()

    if "chat_messages" not in st.session_state:
        st.session_state["chat_messages"] = []

    for msg in st.session_state["chat_messages"]:
        with st.chat_message(msg["role"]):
            st.markdown(msg["content"])

    user_prompt = st.chat_input("Ask about AAPL, NVDA, MSFT, AMZN, GOOGL, META, TSLA...")
    if not user_prompt and st.session_state.get("pending_prompt"):
        user_prompt = st.session_state.pop("pending_prompt")

    if user_prompt:
        st.session_state["chat_messages"].append({"role": "user", "content": user_prompt})
        with st.chat_message("user"):
            st.markdown(user_prompt)

        with st.chat_message("assistant"):
            tickers = extract_tickers(user_prompt)
            live_context: Dict[str, Dict[str, Any]] = {}
            if tickers:
                with st.spinner(f"Fetching live features for {', '.join(tickers)}..."):
                    for sym in tickers:
                        feats = fetch_live_features(
                            ticker=sym,
                            feature_api_url=cfg["feature_api_url"],
                            feature_api_key=cfg["feature_api_key"],
                        )
                        if feats:
                            live_context[sym] = feats
                if live_context:
                    with st.expander(
                        f"Live Feature Context ({', '.join(live_context.keys())})",
                        expanded=False,
                    ):
                        st.json(live_context)

            request_messages: List[Dict[str, str]] = [
                {"role": "system", "content": build_system_prompt(live_context)}
            ]
            # Keep last 8 turns to control token spend on $2 OpenAI budget
            request_messages.extend(st.session_state["chat_messages"][-8:])

            try:
                with st.spinner(f"Querying {cfg['llm_route_name']} via AgentGateway..."):
                    reply = call_agentgateway_chat(
                        messages=request_messages,
                        gateway_url=cfg["gateway_url"],
                        gateway_api_key=cfg["gateway_api_key"],
                        model_name=cfg["llm_route_name"],
                    )
                st.markdown(reply)
                st.session_state["chat_messages"].append(
                    {"role": "assistant", "content": reply}
                )
            except Exception as exc:  # noqa: BLE001
                err_msg = f"Failed to query AgentGateway: `{exc}`"
                st.error(err_msg)


def main() -> None:
    """Standalone Streamlit entrypoint for cloud deployment."""
    import streamlit as st

    ensure_observability_started()
    st.set_page_config(
        page_title="Quant EDAI Research Chatbot",
        page_icon="📈",
        layout="wide",
    )
    render_chatbot_page()


if __name__ == "__main__":
    main()
