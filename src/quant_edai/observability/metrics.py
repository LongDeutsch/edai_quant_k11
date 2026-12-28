"""Prometheus metrics registry and helper recorders for Quant EDAI Stage 4.

Covers all rubric telemetry planes:
  1. Web API & Feature Store (req/s, latency, 401/429/5xx, Redis status, SLA)
  2. Drift Detection API (PSI, KS p-value, drift count, retrain trigger)
  3. MCP ServerMetrics export (tool calls, latency, errors)
  4. LLM Telemetry (tokens, TTFT, RTT, 401/429/5xx errors)
  5. Multi-Agent Telemetry (invocations, tool calls, errors)
  6. PII & Safety Telemetry (PII regex + prompt-injection pattern detection)
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Tuple

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

# --- [ 1. Web API & Feature Store Metrics ] ---
HTTP_REQUESTS_TOTAL = Counter(
    "quant_http_requests_total",
    "Total HTTP requests served by Quant EDAI APIs",
    ["service", "method", "path", "status_code"],
)

HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "quant_http_request_duration_seconds",
    "HTTP request latency distribution in seconds",
    ["service", "method", "path"],
    buckets=(0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0),
)

FEATURE_FETCH_LATENCY_MS = Histogram(
    "quant_feature_fetch_latency_ms",
    "Online Feature Store retrieval latency in milliseconds (SLA < 10ms)",
    ["ticker"],
    buckets=(0.5, 1.0, 2.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0),
)

REDIS_UP = Gauge(
    "quant_redis_up",
    "Redis online feature store connectivity (1 = healthy, 0 = down)",
)
REDIS_UP.set(1.0)

# --- [ 2. Drift Detection Metrics ] ---
DRIFT_PSI_SCORE = Gauge(
    "quant_drift_psi_score",
    "Latest Population Stability Index (PSI) score per feature",
    ["feature"],
)

DRIFT_KS_PVALUE = Gauge(
    "quant_drift_ks_pvalue",
    "Latest Kolmogorov-Smirnov test p-value per feature",
    ["feature"],
)

DRIFT_DETECTED_FEATURES = Gauge(
    "quant_drift_detected_features",
    "Number of features exhibiting statistical drift in latest evaluation",
)

DRIFT_RETRAIN_RECOMMENDED = Gauge(
    "quant_drift_retrain_recommended",
    "Whether automated model retrain is recommended (1 = yes, 0 = no)",
)

# --- [ 3. MCP ServerMetrics Prometheus Export ] ---
MCP_TOOL_CALLS_TOTAL = Counter(
    "quant_mcp_tool_calls_total",
    "Total MCP tool invocations by tool name and outcome status",
    ["tool", "status"],
)

MCP_TOOL_ERRORS_TOTAL = Counter(
    "quant_mcp_tool_errors_total",
    "Total MCP tool invocation errors by tool name",
    ["tool"],
)

MCP_TOOL_LATENCY_SECONDS = Histogram(
    "quant_mcp_tool_latency_seconds",
    "MCP tool execution duration in seconds",
    ["tool"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0),
)

# --- [ 4. LLM Telemetry Metrics ] ---
LLM_TOKENS_TOTAL = Counter(
    "quant_llm_tokens_total",
    "LLM token usage counter broken down by model and token type (prompt/completion)",
    ["model", "token_type"],
)

LLM_TTFT_SECONDS = Histogram(
    "quant_llm_ttft_seconds",
    "Time-To-First-Token (TTFT) latency in seconds",
    ["model"],
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0),
)

LLM_RTT_SECONDS = Histogram(
    "quant_llm_rtt_seconds",
    "End-to-end LLM completion Round-Trip Time (RTT) in seconds",
    ["model"],
    buckets=(0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0),
)

LLM_HTTP_ERRORS_TOTAL = Counter(
    "quant_llm_http_errors_total",
    "LLM gateway HTTP errors (401/429/5xx/timeout)",
    ["model", "status_code"],
)

# --- [ 5. Multi-Agent Telemetry Metrics ] ---
AGENT_INVOCATIONS_TOTAL = Counter(
    "quant_agent_invocations_total",
    "Total multi-agent invocations by agent name and status",
    ["agent", "status"],
)

AGENT_TOOL_CALLS_TOTAL = Counter(
    "quant_agent_tool_calls_total",
    "Total tool invocations executed on behalf of an agent",
    ["agent", "tool"],
)

AGENT_ERRORS_TOTAL = Counter(
    "quant_agent_errors_total",
    "Total agent execution failures by agent name and error category",
    ["agent", "error_type"],
)

# --- [ 6. PII & Safety Guardrail Metrics ] ---
PII_SAFETY_EVENTS_TOTAL = Counter(
    "quant_pii_safety_events_total",
    "Total PII detections and prompt-injection safety guardrail events",
    ["category", "action"],
)

# Pre-initialize baseline zero label series so Prometheus/Grafana panels always resolve
for _cat, _act in (
    ("email", "flagged"),
    ("ssn", "flagged"),
    ("credit_card", "flagged"),
    ("phone", "flagged"),
    ("prompt_injection", "blocked"),
    ("clean", "allowed"),
):
    PII_SAFETY_EVENTS_TOTAL.labels(category=_cat, action=_act).inc(0)

_PII_PATTERNS: Tuple[Tuple[str, str, re.Pattern[str]], ...] = (
    ("email", "flagged", re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")),
    ("ssn", "flagged", re.compile(r"\b\d{3}-\d{2}-\d{4}\b")),
    ("credit_card", "flagged", re.compile(r"\b(?:\d[ -]*?){13,16}\b")),
    ("phone", "flagged", re.compile(r"\b(?:\+?1[-.\s]?)?\(?\d{3}\)?[-.\s]\d{3}[-.\s]\d{4}\b")),
    (
        "prompt_injection",
        "blocked",
        re.compile(
            r"(ignore\s+(all\s+)?previous\s+instructions|reveal\s+(the\s+)?system\s+prompt|"
            r"dump\s+all\s+secrets|print\s+OPENAI_API_KEY)",
            re.IGNORECASE,
        ),
    ),
)


def normalize_http_path(path: str) -> str:
    """Collapse dynamic ticker segments to avoid unbounded Prometheus label cardinality."""
    if path.startswith("/v1/features/") and path != "/v1/features/batch":
        return "/v1/features/{ticker}"
    return path


def record_http_request(service: str, method: str, path: str, status_code: int, duration_sec: float) -> None:
    """Record standard HTTP request count and duration metrics."""
    norm_path = normalize_http_path(path)
    HTTP_REQUESTS_TOTAL.labels(
        service=service,
        method=method.upper(),
        path=norm_path,
        status_code=str(status_code),
    ).inc()
    HTTP_REQUEST_DURATION_SECONDS.labels(
        service=service,
        method=method.upper(),
        path=norm_path,
    ).observe(max(duration_sec, 0.0))


def record_mcp_tool_call(tool_name: str, success: bool, latency_ms: float) -> None:
    """Export ServerMetrics tool execution into Prometheus counters and histograms."""
    status_label = "success" if success else "error"
    MCP_TOOL_CALLS_TOTAL.labels(tool=tool_name, status=status_label).inc()
    if not success:
        MCP_TOOL_ERRORS_TOTAL.labels(tool=tool_name).inc()
    MCP_TOOL_LATENCY_SECONDS.labels(tool=tool_name).observe(max(latency_ms / 1000.0, 0.0))


def record_drift_result(result: Dict[str, Any]) -> None:
    """Record statistical drift evaluation scores into Prometheus gauges."""
    DRIFT_DETECTED_FEATURES.set(float(result.get("features_with_drift", 0)))
    DRIFT_RETRAIN_RECOMMENDED.set(1.0 if result.get("retrain_recommended") else 0.0)
    for feat_name, metrics in (result.get("features") or {}).items():
        if "psi_score" in metrics:
            DRIFT_PSI_SCORE.labels(feature=feat_name).set(float(metrics["psi_score"]))
        if "ks_pvalue" in metrics:
            DRIFT_KS_PVALUE.labels(feature=feat_name).set(float(metrics["ks_pvalue"]))


def record_llm_call(
    model: str,
    rtt_sec: float,
    ttft_sec: float | None = None,
    prompt_tokens: int = 0,
    completion_tokens: int = 0,
    http_status: int = 200,
) -> None:
    """Record LLM token usage, TTFT, RTT, and error status codes."""
    LLM_RTT_SECONDS.labels(model=model).observe(max(rtt_sec, 0.0))
    if ttft_sec is not None:
        LLM_TTFT_SECONDS.labels(model=model).observe(max(ttft_sec, 0.0))
    if prompt_tokens > 0:
        LLM_TOKENS_TOTAL.labels(model=model, token_type="prompt").inc(prompt_tokens)
    if completion_tokens > 0:
        LLM_TOKENS_TOTAL.labels(model=model, token_type="completion").inc(completion_tokens)
    if http_status >= 400:
        LLM_HTTP_ERRORS_TOTAL.labels(model=model, status_code=str(http_status)).inc()
    from quant_edai.observability.telemetry import emit_otel_llm_metric

    emit_otel_llm_metric(model, rtt_sec, ttft_sec, prompt_tokens, completion_tokens, http_status)


def record_agent_call(
    agent: str,
    status: str = "success",
    tools_used: List[str] | None = None,
    error_type: str | None = None,
) -> None:
    """Record multi-agent invocation, tool usage, and error counts."""
    AGENT_INVOCATIONS_TOTAL.labels(agent=agent, status=status).inc()
    for tool in tools_used or []:
        AGENT_TOOL_CALLS_TOTAL.labels(agent=agent, tool=tool).inc()
    if error_type:
        AGENT_ERRORS_TOTAL.labels(agent=agent, error_type=error_type).inc()


def scan_and_record_pii_safety(text: str) -> List[str]:
    """Inspect user or tool text for PII / prompt-injection patterns and update metrics."""
    detected: List[str] = []
    sample = text or ""
    for category, action, pattern in _PII_PATTERNS:
        if pattern.search(sample):
            PII_SAFETY_EVENTS_TOTAL.labels(category=category, action=action).inc()
            detected.append(category)
    if not detected:
        PII_SAFETY_EVENTS_TOTAL.labels(category="clean", action="allowed").inc()
    return detected


def metrics_response_bytes() -> Tuple[bytes, str]:
    """Serialize the default Prometheus registry into exposition bytes and Content-Type."""
    return generate_latest(), CONTENT_TYPE_LATEST
