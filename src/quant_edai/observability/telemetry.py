"""OpenTelemetry tracing & OTLP export bootstrap for Quant EDAI services.

Activates OTLP HTTP/gRPC span export automatically when ``OTEL_EXPORTER_OTLP_ENDPOINT``
is configured (e.g. ``http://otel-collector.observability.svc.cluster.local:4318`` on GKE).
Falls back cleanly to a zero-overhead no-op tracer in local/unit-test runs.
"""

from __future__ import annotations

from contextlib import contextmanager
import logging
import os
from typing import Any, Dict, Iterator, Optional

logger = logging.getLogger("QuantTelemetry")

_INITIALIZED_SERVICES: set[str] = set()
_OTEL_METER_READY = False
_OTEL_INSTRUMENTS: Dict[str, Any] = {}


def init_otel_metrics(service_name: str, otlp_endpoint: Optional[str] = None) -> bool:
    """Configure OpenTelemetry MeterProvider -> OTLP HTTP (/v1/metrics) when endpoint is set."""
    global _OTEL_METER_READY
    endpoint = (otlp_endpoint or os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")).strip()
    if not endpoint:
        return False
    if _OTEL_METER_READY:
        return True
    try:
        from opentelemetry import metrics as otel_metrics
        from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
        from opentelemetry.sdk.metrics import MeterProvider
        from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
        from opentelemetry.sdk.resources import Resource

        metrics_url = endpoint.rstrip("/")
        if not metrics_url.endswith("/v1/metrics"):
            metrics_url = f"{metrics_url}/v1/metrics"

        resource = Resource.create(
            {
                "service.name": os.getenv("OTEL_SERVICE_NAME", service_name),
                "service.namespace": os.getenv("OTEL_SERVICE_NAMESPACE", "quant-edai"),
                "deployment.environment": os.getenv("QUANT_ENV", "gke-cloud-c"),
            }
        )
        reader = PeriodicExportingMetricReader(
            OTLPMetricExporter(endpoint=metrics_url),
            export_interval_millis=5000,
        )
        provider = MeterProvider(resource=resource, metric_readers=[reader])
        otel_metrics.set_meter_provider(provider)
        meter = otel_metrics.get_meter("quant_edai")
        _OTEL_INSTRUMENTS["llm_tokens"] = meter.create_counter("llm_tokens", description="LLM tokens")
        _OTEL_INSTRUMENTS["llm_rtt_seconds"] = meter.create_histogram("llm_rtt_seconds", description="LLM RTT s")
        _OTEL_INSTRUMENTS["llm_ttft_seconds"] = meter.create_histogram("llm_ttft_seconds", description="LLM TTFT s")
        _OTEL_INSTRUMENTS["llm_http_errors"] = meter.create_counter("llm_http_errors", description="LLM HTTP errors")
        _OTEL_INSTRUMENTS["pii_events"] = meter.create_counter("pii_safety_events", description="PII/safety events")
        _OTEL_METER_READY = True
        return True
    except Exception as exc:  # pragma: no cover - optional OTLP metric exporter
        logger.warning("OpenTelemetry OTLP metrics setup skipped for %s: %s", service_name, exc)
        return False


def emit_otel_llm_metric(
    model: str,
    rtt_sec: float,
    ttft_sec: Optional[float],
    prompt_tokens: int,
    completion_tokens: int,
    http_status: int,
) -> None:
    """Forward LLM telemetry to OTel MeterProvider when configured."""
    if not _OTEL_METER_READY:
        init_otel_metrics("quant-llm-client")
    if not _OTEL_METER_READY:
        return
    try:
        _OTEL_INSTRUMENTS["llm_rtt_seconds"].record(max(rtt_sec, 0.0), {"model": model})
        if ttft_sec is not None:
            _OTEL_INSTRUMENTS["llm_ttft_seconds"].record(max(ttft_sec, 0.0), {"model": model})
        if prompt_tokens > 0:
            _OTEL_INSTRUMENTS["llm_tokens"].add(prompt_tokens, {"model": model, "token_type": "prompt"})
        if completion_tokens > 0:
            _OTEL_INSTRUMENTS["llm_tokens"].add(completion_tokens, {"model": model, "token_type": "completion"})
        if http_status >= 400:
            _OTEL_INSTRUMENTS["llm_http_errors"].add(1, {"model": model, "status_code": str(http_status)})
    except Exception:  # pragma: no cover
        pass


def flush_otel_metrics() -> None:
    """Force-flush OTel MeterProvider (useful for short-lived CLI/exec callers)."""
    if not _OTEL_METER_READY:
        return
    try:
        from opentelemetry import metrics as otel_metrics

        provider = otel_metrics.get_meter_provider()
        if hasattr(provider, "force_flush"):
            provider.force_flush()
    except Exception:  # pragma: no cover
        pass


def init_telemetry(service_name: str, otlp_endpoint: Optional[str] = None) -> bool:
    """Configure OpenTelemetry TracerProvider with OTLP exporter if endpoint is set."""
    endpoint = (otlp_endpoint or os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")).strip()
    if not endpoint:
        return False
    if service_name in _INITIALIZED_SERVICES:
        return True

    try:
        from opentelemetry import trace
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        traces_url = endpoint.rstrip("/")
        if not traces_url.endswith("/v1/traces"):
            traces_url = f"{traces_url}/v1/traces"

        resource = Resource.create(
            {
                "service.name": os.getenv("OTEL_SERVICE_NAME", service_name),
                "service.namespace": os.getenv("OTEL_SERVICE_NAMESPACE", "quant-edai"),
                "deployment.environment": os.getenv("QUANT_ENV", "gke-cloud-c"),
            }
        )
        provider = TracerProvider(resource=resource)
        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=traces_url)))
        trace.set_tracer_provider(provider)
        _INITIALIZED_SERVICES.add(service_name)
        logger.info("OpenTelemetry OTLP tracer initialized for %s -> %s", service_name, traces_url)
        return True
    except Exception as exc:  # pragma: no cover - optional runtime exporter
        logger.warning("OpenTelemetry OTLP setup skipped for %s: %s", service_name, exc)
        return False


def instrument_fastapi_app(app: Any, service_name: str) -> bool:
    """Attach OpenTelemetry FastAPI middleware when OTLP endpoint & library are present."""
    if not init_telemetry(service_name):
        return False
    try:
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

        FastAPIInstrumentor.instrument_app(app)
        return True
    except Exception as exc:  # pragma: no cover - optional instrumentation pkg
        logger.warning("FastAPI OpenTelemetry instrumentation skipped: %s", exc)
        return False


@contextmanager
def start_span(name: str, attributes: Optional[Dict[str, Any]] = None) -> Iterator[Any]:
    """Create an OpenTelemetry span when opentelemetry-api is available, else no-op."""
    try:
        from opentelemetry import trace

        tracer = trace.get_tracer("quant_edai")
    except Exception:  # pragma: no cover - graceful fallback when otel absent
        yield None
        return

    with tracer.start_as_current_span(name) as span:
        if attributes:
            for key, val in attributes.items():
                if val is not None:
                    span.set_attribute(key, val)
        yield span
