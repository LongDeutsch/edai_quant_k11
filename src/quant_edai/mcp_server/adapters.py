"""Backend adapters for MCP Server tools (Stack A A6.1-A6.2).

Wraps Retrieval Service (A4.3), Feast/Redis Feature Store (A4.1), and real ML inference.
Reuses existing business logic and contracts without duplicate implementations.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any, Dict, List, Optional

import requests

from quant_edai.mcp_server.contracts import (
    CitationPayload,
    FetchTickerQuantFeaturesOutput,
    PredictTickerDirectionOutput,
    QuantFeaturesPayload,
    SearchFilingChunksOutput,
    SearchHitPayload,
    generate_correlation_id,
)
from quant_edai.research_agent.contracts import ErrorCode

logger = logging.getLogger("MCPAdapters")

FEATURE_UNITS: Dict[str, str] = {
    "close_price": "USD",
    "volume": "shares",
    "sma_20": "USD",
    "sma_50": "USD",
    "sma_ratio_20_50": "ratio",
    "rsi_14d": "index_0_to_100",
    "macd_12_26": "USD",
    "macd_signal_9": "USD",
    "macd_histogram": "USD",
    "rolling_volatility_30d": "std_dev_return",
    "intraday_return_1d": "fractional_return",
}

DEFAULT_RETRIEVAL_URL = os.environ.get("RETRIEVAL_SERVICE_URL", "http://localhost:8000")
DEFAULT_FEATURE_API_URL = os.environ.get("FEATURE_API_URL", "")
DEFAULT_KSERVE_URL = os.environ.get("KSERVE_INFERENCE_URL", "")
DEFAULT_KSERVE_MODEL_NAME = os.environ.get("KSERVE_MODEL_NAME", "quant-direction-predictor")
DEFAULT_MODEL_PATH = os.environ.get("CHAMPION_MODEL_PATH", "models/champion_model.joblib")
DEFAULT_META_PATH = os.environ.get("CHAMPION_META_PATH", "models/champion_model.meta.json")


class RetrievalBackendAdapter:
    """Adapter for SEC Form 10-K Retrieval Service (FastAPI or In-Process)."""

    def __init__(
        self,
        service_url: Optional[str] = None,
        qdrant_url: Optional[str] = None,
        timeout: float = 10.0,
    ) -> None:
        resolved_url = service_url if service_url is not None else os.environ.get("RETRIEVAL_SERVICE_URL", DEFAULT_RETRIEVAL_URL)
        self.service_url = resolved_url.rstrip("/")
        self.qdrant_url = qdrant_url or os.environ.get("QDRANT_URL", "http://localhost:6333")
        self.timeout = timeout
        self._in_process_service = None

    def _get_in_process_service(self):
        if self._in_process_service is None:
            from quant_edai.rag.retrieval_service import RetrievalService
            self._in_process_service = RetrievalService(
                qdrant_url=self.qdrant_url,
                timeout=self.timeout,
            )
            self._in_process_service.initialize()
        return self._in_process_service

    def _is_http_alive(self) -> bool:
        try:
            resp = requests.get(f"{self.service_url}/v1/retrieval/health", timeout=1.0)
            return resp.status_code == 200
        except Exception:
            return False

    async def search(
        self,
        query: str,
        ticker: str,
        top_k: int = 5,
        section: Optional[str] = None,
        form: Optional[str] = None,
        correlation_id: Optional[str] = None,
    ) -> SearchFilingChunksOutput:
        corr_id = correlation_id or generate_correlation_id("mcp-rag")
        t0 = time.perf_counter()

        # Validate basic inputs
        clean_q = (query or "").strip()
        clean_t = (ticker or "").strip().upper()
        if not clean_q or not clean_t:
            return SearchFilingChunksOutput(
                status="ERROR",
                correlation_id=corr_id,
                ticker=clean_t,
                query=clean_q,
                total_hits=0,
                error={
                    "code": ErrorCode.INVALID_INPUT.value,
                    "message": "Both query and ticker must be non-empty strings",
                },
            )

        # Path A: Try HTTP service if running
        if self._is_http_alive():
            try:
                payload = {
                    "query": clean_q,
                    "ticker": clean_t,
                    "top_k": top_k,
                    "section": section,
                    "form": form,
                }
                resp = await asyncio.to_thread(
                    requests.post,
                    f"{self.service_url}/v1/retrieval/search",
                    json=payload,
                    timeout=10.0,
                )
                latency_ms = (time.perf_counter() - t0) * 1000.0
                if resp.status_code == 200:
                    data = resp.json()
                    hits_payload = []
                    for h in data.get("hits", []):
                        cit = h.get("citation", {})
                        cit_fresh = cit.get("freshness", {})
                        hits_payload.append(
                            SearchHitPayload(
                                point_id=h.get("point_id", ""),
                                chunk_id=h.get("chunk_id", ""),
                                document_id=h.get("document_id", ""),
                                score=round(float(h.get("score", 0.0)), 4),
                                text=h.get("text", ""),
                                ticker=h.get("ticker", clean_t),
                                form=h.get("form", "10-K"),
                                section_key=h.get("section_key", ""),
                                section_title=h.get("section_title", ""),
                                subsection_title=h.get("subsection_title", ""),
                                chunk_index=int(h.get("chunk_index", 0)),
                                word_count=int(h.get("word_count", 0)),
                                iceberg_snapshot_id=str(h.get("iceberg_snapshot_id", "")),
                                citation=CitationPayload(
                                    document_id=cit.get("document_id", ""),
                                    source_name=cit.get("source_name", "SEC EDGAR"),
                                    title=cit.get("title"),
                                    uri=cit.get("uri"),
                                    snippet=cit.get("snippet"),
                                    published_at=cit_fresh.get("published_at"),
                                    ingested_at=cit_fresh.get("ingested_at"),
                                    as_of=cit_fresh.get("as_of"),
                                ),
                            )
                        )
                    status_str = "SUCCESS" if hits_payload else "NOT_FOUND"
                    return SearchFilingChunksOutput(
                        status=status_str,
                        correlation_id=corr_id,
                        ticker=clean_t,
                        query=clean_q,
                        total_hits=len(hits_payload),
                        hits=hits_payload,
                        iceberg_snapshot_id=str(data.get("iceberg_snapshot_id", "")),
                        qdrant_collection=str(data.get("qdrant_collection", "")),
                        latency_ms=round(latency_ms, 2),
                    )
            except Exception as e:
                logger.warning(f"HTTP Retrieval Service call failed, falling back to in-process: {e}")

        # Path B: Direct In-Process Retrieval Service
        try:
            svc = await asyncio.to_thread(self._get_in_process_service)
            raw_hits = await asyncio.to_thread(
                svc.search_filing_chunks,
                query=clean_q,
                ticker=clean_t,
                top_k=top_k,
                section=section,
                form=form,
            )
            latency_ms = (time.perf_counter() - t0) * 1000.0
            hits_payload = []
            for h in raw_hits:
                cit_dom = h.to_domain_citation()
                hits_payload.append(
                    SearchHitPayload(
                        point_id=h.point_id,
                        chunk_id=h.chunk_id,
                        document_id=h.document_id,
                        score=round(h.score, 4),
                        text=h.text,
                        ticker=h.ticker,
                        form=h.form,
                        section_key=h.section_key,
                        section_title=h.section_title,
                        subsection_title=h.subsection_title,
                        chunk_index=h.chunk_index,
                        word_count=h.word_count,
                        iceberg_snapshot_id=h.iceberg_snapshot_id,
                        citation=CitationPayload.from_domain(cit_dom),
                    )
                )

            status_str = "SUCCESS" if hits_payload else "NOT_FOUND"
            snapshot_id = (
                raw_hits[0].iceberg_snapshot_id
                if raw_hits
                else (getattr(svc, "export_snapshot_id", "") or "")
            )
            return SearchFilingChunksOutput(
                status=status_str,
                correlation_id=corr_id,
                ticker=clean_t,
                query=clean_q,
                total_hits=len(hits_payload),
                hits=hits_payload,
                iceberg_snapshot_id=snapshot_id,
                qdrant_collection=svc.collection_name,
                latency_ms=round(latency_ms, 2),
            )
        except Exception as e:
            latency_ms = (time.perf_counter() - t0) * 1000.0
            logger.error(f"Retrieval Service search failed: {e}", exc_info=True)
            is_timeout = isinstance(e, (TimeoutError, asyncio.TimeoutError, requests.exceptions.Timeout)) or "timeout" in str(e).lower()
            err_code = ErrorCode.TIMEOUT.value if is_timeout else ErrorCode.UPSTREAM.value
            return SearchFilingChunksOutput(
                status="ERROR",
                correlation_id=corr_id,
                ticker=clean_t,
                query=clean_q,
                total_hits=0,
                latency_ms=round(latency_ms, 2),
                error={
                    "code": err_code,
                    "message": f"Retrieval backend error: {str(e)}",
                },
            )


class FeastQuantFeaturesAdapter:
    """Adapter for Feast / Redis technical indicators FeatureView."""

    FEATURE_KEYS = [
        "close_price",
        "volume",
        "sma_20",
        "sma_50",
        "sma_ratio_20_50",
        "rsi_14d",
        "macd_12_26",
        "macd_signal_9",
        "macd_histogram",
        "rolling_volatility_30d",
        "intraday_return_1d",
    ]

    def __init__(
        self,
        redis_host: str = "localhost",
        redis_port: int = 6379,
        feature_api_url: Optional[str] = None,
        feature_api_key: Optional[str] = None,
        timeout: float = 5.0,
    ) -> None:
        self.redis_host = redis_host
        self.redis_port = redis_port
        resolved_api_url = (
            feature_api_url
            if feature_api_url is not None
            else os.environ.get("FEATURE_API_URL", DEFAULT_FEATURE_API_URL)
        )
        self.feature_api_url = resolved_api_url.strip().rstrip("/")
        self.feature_api_key = (
            feature_api_key
            if feature_api_key is not None
            else os.environ.get("FEATURE_API_KEY", "")
        ).strip()
        self.timeout = timeout
        if not self.feature_api_url:
            os.environ.setdefault("REDIS_ENABLED", "1")
        self._feast_manager = None

    def _get_manager(self):
        if self._feast_manager is None:
            from quant_edai.ml.feast.feast_manager import FeastFeatureStoreManager
            self._feast_manager = FeastFeatureStoreManager(
                redis_host=self.redis_host,
                redis_port=self.redis_port,
            )
        return self._feast_manager

    def is_backend_ready(self) -> bool:
        """Check readiness of either HTTP Feature API (GKE cloud mode) or Redis (local fallback)."""
        if self.feature_api_url:
            try:
                resp = requests.get(f"{self.feature_api_url}/health/ready", timeout=2.0)
                return resp.status_code == 200
            except Exception:
                return False
        r_client = self._get_manager().get_redis_client()
        return r_client is not None and bool(r_client.ping())

    async def _fetch_via_http(
        self,
        clean_t: str,
        dataset_id: Optional[str],
        corr_id: str,
        t0: float,
    ) -> FetchTickerQuantFeaturesOutput:
        headers: Dict[str, str] = {"X-Correlation-ID": corr_id}
        if self.feature_api_key:
            headers["X-API-Key"] = self.feature_api_key

        resp = await asyncio.to_thread(
            requests.get,
            f"{self.feature_api_url}/v1/features/{clean_t}",
            headers=headers,
            timeout=self.timeout,
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0

        if resp.status_code == 404:
            return FetchTickerQuantFeaturesOutput(
                status="NOT_FOUND",
                correlation_id=corr_id,
                ticker=clean_t,
                retrieval_latency_ms=round(latency_ms, 2),
                sub_10ms_sla_met=latency_ms < 10.0,
                error={
                    "code": ErrorCode.NOT_FOUND.value,
                    "message": f"No online technical features found for ticker '{clean_t}' via Feature API",
                },
            )
        if resp.status_code == 401:
            raise PermissionError("Feature API rejected X-API-Key with HTTP 401 Unauthorized")
        if resp.status_code != 200:
            raise RuntimeError(f"Feature API returned HTTP {resp.status_code}: {resp.text[:200]}")

        body = resp.json()
        record = body.get("features") or {}
        if not record:
            return FetchTickerQuantFeaturesOutput(
                status="NOT_FOUND",
                correlation_id=corr_id,
                ticker=clean_t,
                retrieval_latency_ms=round(latency_ms, 2),
                sub_10ms_sla_met=latency_ms < 10.0,
                error={
                    "code": ErrorCode.NOT_FOUND.value,
                    "message": f"Empty feature payload for ticker '{clean_t}' via Feature API",
                },
            )

        metrics: Dict[str, Optional[float]] = {}
        for k in self.FEATURE_KEYS:
            val = record.get(k)
            try:
                metrics[k] = float(val) if val is not None else None
            except (ValueError, TypeError):
                metrics[k] = None

        now_iso = datetime.now(timezone.utc).isoformat()
        mat_at = record.get("last_updated") or now_iso
        freshness = {
            "feature_event_time": mat_at,
            "materialized_at": mat_at,
            "retrieved_at": now_iso,
            "last_updated": mat_at,
            "as_of": now_iso,
            "is_stale": False,
            "warning": None,
            "data_mode": "CLOUD_FEATURE_API_HTTP",
            "stale_data_policy": "REJECT_REALTIME_CLAIM_FOR_HISTORICAL_BAR",
        }
        provenance = {
            "feature_source": self.feature_api_url,
            "dataset_id": dataset_id or "ds_canonical_4y_pilot",
            "feature_view": "fv_ticker_technical_indicators",
            "entity": "ticker_symbol",
            "feature_units": FEATURE_UNITS,
            "lakehouse_zone": "gold",
        }
        return FetchTickerQuantFeaturesOutput(
            status="SUCCESS",
            correlation_id=corr_id,
            ticker=clean_t,
            features=QuantFeaturesPayload(**metrics),
            raw_features=record,
            freshness=freshness,
            provenance=provenance,
            sub_10ms_sla_met=latency_ms < 10.0,
            retrieval_latency_ms=round(latency_ms, 2),
        )

    async def fetch_features(
        self,
        ticker: str,
        dataset_id: Optional[str] = None,
        correlation_id: Optional[str] = None,
    ) -> FetchTickerQuantFeaturesOutput:
        corr_id = correlation_id or generate_correlation_id("mcp-feast")
        t0 = time.perf_counter()

        clean_t = (ticker or "").strip().upper()
        if not clean_t:
            return FetchTickerQuantFeaturesOutput(
                status="ERROR",
                correlation_id=corr_id,
                ticker=clean_t,
                error={
                    "code": ErrorCode.INVALID_INPUT.value,
                    "message": "ticker must be a non-empty string",
                },
            )

        try:
            # Cloud GKE path: call Feature Fetch HTTP API with X-API-Key (no Redis password in MCP pod)
            if self.feature_api_url:
                return await self._fetch_via_http(clean_t, dataset_id, corr_id, t0)

            mgr = self._get_manager()
            redis_client = mgr.get_redis_client()
            if not redis_client:
                raise ConnectionError(
                    f"Redis online store unreachable at {self.redis_host}:{self.redis_port}; "
                    "silent local simulation cache fallback is prohibited."
                )

            # Retry ping up to 2 times on transient socket issues
            ping_ok = False
            last_ping_err = None
            for attempt in range(2):
                try:
                    if redis_client.ping():
                        ping_ok = True
                        break
                except Exception as p_err:
                    last_ping_err = p_err
                    time.sleep(0.05 * (attempt + 1))

            if not ping_ok:
                raise ConnectionError(
                    f"Redis online store ping failed at {self.redis_host}:{self.redis_port}: {last_ping_err}"
                )

            record = await asyncio.to_thread(
                mgr.get_online_feature_record,
                ticker=clean_t,
                dataset_id=dataset_id,
            )
            latency_ms = (time.perf_counter() - t0) * 1000.0

            if not record or record.get("status") == "NOT_FOUND":
                return FetchTickerQuantFeaturesOutput(
                    status="NOT_FOUND",
                    correlation_id=corr_id,
                    ticker=clean_t,
                    retrieval_latency_ms=round(latency_ms, 2),
                    sub_10ms_sla_met=latency_ms < 10.0,
                    error={
                        "code": ErrorCode.NOT_FOUND.value,
                        "message": f"No online technical features found for ticker '{clean_t}' in Feast/Redis",
                    },
                )

            # Extract numeric metrics
            metrics = {}
            for k in self.FEATURE_KEYS:
                val = record.get(k)
                try:
                    metrics[k] = float(val) if val is not None else None
                except (ValueError, TypeError):
                    metrics[k] = None

            now_iso = datetime.now(timezone.utc).isoformat()
            mat_at = record.get("materialized_at") or record.get("last_updated") or now_iso
            evt_time = record.get("feature_event_time")

            # Check staleness against historical threshold (market bars > 1 day old)
            is_stale = False
            staleness_warning = None
            if evt_time:
                try:
                    clean_iso = evt_time.replace("Z", "+00:00")
                    dt_evt = datetime.fromisoformat(clean_iso)
                    if dt_evt.tzinfo is None:
                        dt_evt = dt_evt.replace(tzinfo=timezone.utc)
                    age_days = (datetime.now(timezone.utc) - dt_evt).total_seconds() / 86400.0
                    if age_days > 1.0:
                        is_stale = True
                        staleness_warning = (
                            f"Features correspond to historical market bar ({evt_time}); "
                            f"data age is ~{age_days:.1f} days. Not live streaming realtime market data."
                        )
                except Exception:
                    is_stale = True
                    staleness_warning = f"Features correspond to historical market bar ({evt_time}); not live realtime data."

            freshness = {
                "feature_event_time": evt_time,
                "materialized_at": mat_at,
                "retrieved_at": now_iso,
                "last_updated": mat_at,
                "as_of": now_iso,
                "is_stale": is_stale,
                "warning": staleness_warning,
                "data_mode": "HISTORICAL_BAR_ANALYSIS" if is_stale else "CURRENT_MARKET_BAR",
                "stale_data_policy": "REJECT_REALTIME_CLAIM_FOR_HISTORICAL_BAR",
            }
            provenance = {
                "feature_source": record.get("feature_source") or str(getattr(mgr, "source_parquet", "") or ""),
                "dataset_id": record.get("dataset_id") or dataset_id or str(getattr(mgr, "dataset_id", "") or "ds_canonical_4y_pilot"),
                "feature_view": "fv_ticker_technical_indicators",
                "entity": "ticker_symbol",
                "feature_units": FEATURE_UNITS,
                "lakehouse_zone": "gold",
            }

            return FetchTickerQuantFeaturesOutput(
                status="SUCCESS",
                correlation_id=corr_id,
                ticker=clean_t,
                features=QuantFeaturesPayload(**metrics),
                raw_features=record,
                freshness=freshness,
                provenance=provenance,
                sub_10ms_sla_met=latency_ms < 10.0,
                retrieval_latency_ms=round(latency_ms, 2),
            )

        except Exception as e:
            latency_ms = (time.perf_counter() - t0) * 1000.0
            logger.error(f"Feast feature retrieval failed for {clean_t}: {e}", exc_info=True)
            is_timeout = isinstance(e, (TimeoutError, asyncio.TimeoutError)) or "timeout" in str(e).lower()
            err_code = ErrorCode.TIMEOUT.value if is_timeout else ErrorCode.UPSTREAM.value
            return FetchTickerQuantFeaturesOutput(
                status="ERROR",
                correlation_id=corr_id,
                ticker=clean_t,
                retrieval_latency_ms=round(latency_ms, 2),
                error={
                    "code": err_code,
                    "message": f"Feast/Redis error: {str(e)}",
                },
            )


# Alias for backward compatibility
FeastBackendAdapter = FeastQuantFeaturesAdapter


class MLPredictionAdapter:
    """Adapter for real ML direction inference (LGBMClassifier champion model)."""

    FEATURE_NAMES = [
        "close_price",
        "sma_20",
        "sma_50",
        "sma_ratio_20_50",
        "rsi_14d",
        "macd_12_26",
        "macd_signal_9",
        "macd_histogram",
        "rolling_volatility_30d",
        "intraday_return_1d",
    ]

    def __init__(
        self,
        feast_adapter: Optional[FeastQuantFeaturesAdapter] = None,
        model_path: str = DEFAULT_MODEL_PATH,
        meta_path: str = DEFAULT_META_PATH,
        kserve_url: Optional[str] = None,
        kserve_model_name: Optional[str] = None,
        timeout: float = 5.0,
    ) -> None:
        self.feast_adapter = feast_adapter or FeastQuantFeaturesAdapter()
        self.model_path = Path(model_path)
        self.meta_path = Path(meta_path)
        resolved_kserve = (
            kserve_url if kserve_url is not None else os.environ.get("KSERVE_INFERENCE_URL", DEFAULT_KSERVE_URL)
        )
        self.kserve_url = resolved_kserve.strip().rstrip("/")
        self.kserve_model_name = (
            kserve_model_name
            if kserve_model_name is not None
            else os.environ.get("KSERVE_MODEL_NAME", DEFAULT_KSERVE_MODEL_NAME)
        ).strip()
        self.timeout = timeout
        self._meta = self._load_meta()
        self._in_memory_bundle: Optional[Dict[str, Any]] = None

    def _load_meta(self) -> Dict[str, Any]:
        if self.meta_path.exists():
            try:
                with open(self.meta_path) as f:
                    return json.load(f)
            except Exception:
                pass
        return {}

    def is_backend_available(self) -> bool:
        """Check if a live KServe v2 endpoint or local model artifact is ready."""
        if self.kserve_url:
            try:
                r = requests.get(f"{self.kserve_url}/v2/health/ready", timeout=2.0)
                if r.status_code == 200:
                    return True
            except Exception:
                pass
        return self.model_path.exists()

    def _run_inference_kserve_v2(self, feature_dict: Dict[str, float], corr_id: str) -> Dict[str, Any]:
        """Run directional inference via KServe v2 HTTP Data Plane protocol (GKE cloud mode)."""
        ordered_vec = [float(feature_dict.get(k) or 0.0) for k in self.FEATURE_NAMES]
        payload = {
            "id": corr_id,
            "inputs": [
                {
                    "name": "features",
                    "shape": [1, len(ordered_vec)],
                    "datatype": "FP64",
                    "data": [ordered_vec],
                }
            ],
        }
        resp = requests.post(
            f"{self.kserve_url}/v2/models/{self.kserve_model_name}/infer",
            json=payload,
            timeout=self.timeout,
        )
        if resp.status_code != 200:
            raise RuntimeError(f"KServe v2 inference returned HTTP {resp.status_code}: {resp.text[:200]}")
        data = resp.json()
        outputs = {o.get("name"): o.get("data", []) for o in data.get("outputs", [])}
        preds = outputs.get("prediction", [])
        probs = outputs.get("probability", [])
        if not preds or not probs:
            raise RuntimeError(f"Unexpected KServe v2 response schema: {data}")
        return {
            "prediction": int(preds[0]),
            "probability": float(probs[0]),
            "model_version": str(data.get("model_version", "")),
            "backend": "KSERVE_V2_HTTP",
        }

    def _run_inference_in_memory(self, feature_dict: Dict[str, float]) -> Dict[str, Any]:
        """Run cached in-memory LightGBM inference on Linux containers (avoids subprocess overhead)."""
        import joblib
        import pandas as pd

        if self._in_memory_bundle is None:
            loaded = joblib.load(self.model_path)
            if isinstance(loaded, dict):
                model = loaded.get("model", loaded)
                features = loaded.get("features", self.FEATURE_NAMES)
            else:
                model = loaded
                features = self.FEATURE_NAMES
            self._in_memory_bundle = {"model": model, "features": features}

        model = self._in_memory_bundle["model"]
        features = self._in_memory_bundle["features"]
        row = {f: float(feature_dict.get(f) or 0.0) for f in features}
        df = pd.DataFrame([row])
        prob = float(model.predict_proba(df)[:, 1][0])
        pred = int(prob >= 0.5)
        return {"probability": prob, "prediction": pred, "backend": "REAL_LIGHTGBM_MODEL"}

    def _run_inference_subprocess(self, feature_dict: Dict[str, float]) -> Dict[str, Any]:
        """Run LightGBM inference in an isolated python subprocess (Darwin macOS OpenMP workaround only)."""
        runner_code = """
import sys, json, joblib, pandas as pd
model_path = sys.argv[1]
feats = json.loads(sys.argv[2])
loaded = joblib.load(model_path)
model = loaded.get('model', loaded)
features = loaded.get('features', list(feats.keys()))
row = {f: float(feats.get(f, 0.0)) for f in features}
df = pd.DataFrame([row])
prob = float(model.predict_proba(df)[:, 1][0])
pred = int(prob >= 0.5)
print(json.dumps({'probability': prob, 'prediction': pred}))
"""
        python_bin = sys.executable or ".venv/bin/python"
        proc = subprocess.run(
            [python_bin, "-c", runner_code, str(self.model_path.resolve()), json.dumps(feature_dict)],
            capture_output=True,
            text=True,
            timeout=5.0,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"Subprocess inference failed (code {proc.returncode}): {proc.stderr}")
        out = json.loads(proc.stdout.strip())
        out["backend"] = "REAL_LIGHTGBM_MODEL"
        return out

    def _execute_inference(self, feature_dict: Dict[str, float], corr_id: str) -> Dict[str, Any]:
        """Dispatch inference: KServe v2 HTTP (cloud) -> in-memory (Linux) -> subprocess (Darwin)."""
        if self.kserve_url:
            return self._run_inference_kserve_v2(feature_dict, corr_id)
        if sys.platform != "darwin":
            return self._run_inference_in_memory(feature_dict)
        return self._run_inference_subprocess(feature_dict)

    async def predict(
        self,
        ticker: str,
        model_version: Optional[str] = None,
        correlation_id: Optional[str] = None,
    ) -> PredictTickerDirectionOutput:
        corr_id = correlation_id or generate_correlation_id("mcp-ml")
        t0 = time.perf_counter()

        clean_t = (ticker or "").strip().upper()
        if not clean_t:
            return PredictTickerDirectionOutput(
                status="ERROR",
                correlation_id=corr_id,
                ticker=clean_t,
                inference_backend="NOT_READY",
                error={
                    "code": ErrorCode.INVALID_INPUT.value,
                    "message": "ticker must be a non-empty string",
                },
            )

        # Step 1: Verify model readiness
        if not self.is_backend_available():
            return PredictTickerDirectionOutput(
                status="NOT_READY",
                correlation_id=corr_id,
                ticker=clean_t,
                inference_backend="NOT_READY",
                error={
                    "code": ErrorCode.NOT_CONFIGURED.value,
                    "message": f"ML Inference backend NOT READY: Model artifact not found at {self.model_path} and no live KServe service reachable.",
                },
            )

        # Step 2: Fetch real technical indicators from Feast/Redis
        feat_res = await self.feast_adapter.fetch_features(clean_t, correlation_id=corr_id)
        if feat_res.status == "NOT_FOUND":
            latency_ms = (time.perf_counter() - t0) * 1000.0
            return PredictTickerDirectionOutput(
                status="NOT_FOUND",
                correlation_id=corr_id,
                ticker=clean_t,
                inference_backend="REAL_LIGHTGBM_MODEL",
                latency_ms=round(latency_ms, 2),
                error={
                    "code": ErrorCode.NOT_FOUND.value,
                    "message": f"Cannot run ML prediction: No technical features found for ticker '{clean_t}' in Feast/Redis.",
                },
            )
        elif feat_res.status != "SUCCESS" or not feat_res.features:
            latency_ms = (time.perf_counter() - t0) * 1000.0
            return PredictTickerDirectionOutput(
                status="ERROR",
                correlation_id=corr_id,
                ticker=clean_t,
                inference_backend="REAL_LIGHTGBM_MODEL",
                latency_ms=round(latency_ms, 2),
                error=feat_res.error or {
                    "code": ErrorCode.UPSTREAM.value,
                    "message": f"Upstream error fetching features for ticker '{clean_t}' from Feast/Redis",
                },
            )

        # Step 3: Run real inference (KServe HTTP v2 on GKE, in-memory on Linux, subprocess on Darwin)
        try:
            feat_dict = feat_res.features.model_dump()
            res = await asyncio.to_thread(self._execute_inference, feat_dict, corr_id)
            latency_ms = (time.perf_counter() - t0) * 1000.0

            prob_up = round(float(res["probability"]), 4)
            pred_dir = int(res["prediction"])
            label = "UP" if pred_dir == 1 else "DOWN"
            confidence = round(max(prob_up, 1.0 - prob_up), 4)
            backend_name = str(res.get("backend") or "REAL_LIGHTGBM_MODEL")
            resolved_model_ver = str(res.get("model_version") or self._meta.get("model_version", ""))

            # Filter strictly to the 10 model features
            model_feats = {
                k: float(feat_dict[k])
                for k in self.FEATURE_NAMES
                if k in feat_dict and feat_dict[k] is not None
            }

            # Governance and staleness flags
            evt_time = feat_res.freshness.get("feature_event_time")
            is_stale = feat_res.freshness.get("is_stale", False)
            stale_warning = feat_res.freshness.get("warning") or (
                f"Historical bar used: {evt_time}. Directional forecast represents next-day forward return."
                if is_stale else None
            )

            data_mode = "HISTORICAL_BAR_ANALYSIS" if is_stale else "CURRENT_PREDICTION"
            return PredictTickerDirectionOutput(
                status="SUCCESS",
                correlation_id=corr_id,
                ticker=clean_t,
                predicted_direction=pred_dir,
                predicted_label=label,
                probability_up=prob_up,
                confidence=confidence,
                model_name=self._meta.get("model_name", self.kserve_model_name),
                model_version=resolved_model_ver,
                dataset_id=self._meta.get("dataset_id") or feat_res.provenance.get("dataset_id"),
                features_used=model_feats,
                prediction_horizon="next_day_forward_1d",
                feature_event_time=evt_time,
                is_stale=is_stale,
                warning=stale_warning,
                data_mode=data_mode,
                stale_data_policy="REJECT_REALTIME_CLAIM_FOR_HISTORICAL_BAR",
                feature_units={k: FEATURE_UNITS[k] for k in self.FEATURE_NAMES if k in FEATURE_UNITS},
                inference_backend=backend_name,
                latency_ms=round(latency_ms, 2),
            )
        except Exception as e:
            latency_ms = (time.perf_counter() - t0) * 1000.0
            logger.error(f"Inference execution failed for {clean_t}: {e}", exc_info=True)
            is_timeout = (
                isinstance(e, (subprocess.TimeoutExpired, TimeoutError, asyncio.TimeoutError))
                or "timeout" in str(e).lower()
            )
            err_code = ErrorCode.TIMEOUT.value if is_timeout else ErrorCode.UPSTREAM.value
            return PredictTickerDirectionOutput(
                status="ERROR",
                correlation_id=corr_id,
                ticker=clean_t,
                inference_backend="REAL_LIGHTGBM_MODEL",
                latency_ms=round(latency_ms, 2),
                error={
                    "code": err_code,
                    "message": f"ML inference execution error: {str(e)}",
                },
            )
