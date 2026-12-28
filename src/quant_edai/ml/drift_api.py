"""Real-Time Feature Drift Detection & Monitoring Service.

Implements Statistical Drift Tests:
1. Kolmogorov-Smirnov (KS) 2-sample test (p-value < 0.05 indicates drift)
2. Population Stability Index (PSI):
   - PSI < 0.10: Stable (No Change)
   - 0.10 <= PSI < 0.25: Moderate Drift
   - PSI >= 0.25: Significant Drift (Triggers automated retrain)

Provides:
- DriftMonitor class
- CLI runner (--smoke-test, --evaluate)
- FastAPI /v1/drift/evaluate endpoint
- Generates evidence/phase4/drift_detection_metrics.json
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import time
from typing import Any, Dict, List, Optional, Tuple

from quant_edai.common.dataset_paths import gold_feature_parquet
from quant_edai.observability import (
    instrument_fastapi_app,
    metrics_response_bytes,
    record_drift_result,
    record_http_request,
)

import numpy as np
import pandas as pd
from scipy import stats

try:
    from fastapi import FastAPI, HTTPException, Request, Response, status
    from fastapi.responses import JSONResponse
    from pydantic import BaseModel, Field
    FASTAPI_AVAILABLE = True
except ImportError:
    FASTAPI_AVAILABLE = False

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("DriftDetection")

DEFAULT_EVIDENCE_PATH = Path("evidence/phase4/drift_detection_metrics.json")


class DriftSplitError(ValueError):
    """Official drift comparison needs both IS and OOS rows from the feature file."""


def calculate_psi(
    expected: np.ndarray,
    actual: np.ndarray,
    num_bins: int = 10,
    epsilon: float = 1e-4,
) -> float:
    """Calculate Population Stability Index (PSI) between two samples."""
    expected = expected[~np.isnan(expected)]
    actual = actual[~np.isnan(actual)]

    if len(expected) == 0 or len(actual) == 0:
        return 0.0

    # Determine interior quantiles on expected distribution and open outer tails to [-inf, +inf]
    # so out-of-range shifted actual values are captured in the tail bins instead of dropped.
    percentiles = np.linspace(0, 100, num_bins + 1)
    raw_edges = np.percentile(expected, percentiles)
    interior_edges = np.unique(raw_edges[1:-1])
    if len(interior_edges) == 0 or float(raw_edges[0]) == float(raw_edges[-1]):
        # Degenerate constant expected distribution: split around the constant value
        c_val = float(raw_edges[0])
        bin_edges = np.array([-np.inf, c_val - 1e-6, c_val + 1e-6, np.inf], dtype=float)
    else:
        bin_edges = np.concatenate(([-np.inf], interior_edges, [np.inf]))

    expected_counts, _ = np.histogram(expected, bins=bin_edges)
    actual_counts, _ = np.histogram(actual, bins=bin_edges)

    expected_pct = (expected_counts + epsilon) / (len(expected) + epsilon * len(expected_counts))
    actual_pct = (actual_counts + epsilon) / (len(actual) + epsilon * len(actual_counts))

    psi_val = np.sum((actual_pct - expected_pct) * np.log(actual_pct / expected_pct))
    return float(np.round(psi_val, 4))


def calculate_ks(expected: np.ndarray, actual: np.ndarray) -> Tuple[float, float]:
    """Calculate 2-sample Kolmogorov-Smirnov test statistic and p-value."""
    expected = expected[~np.isnan(expected)]
    actual = actual[~np.isnan(actual)]

    if len(expected) < 2 or len(actual) < 2:
        return 0.0, 1.0

    res = stats.ks_2samp(expected, actual)
    return float(np.round(res.statistic, 4)), float(np.round(res.pvalue, 6))


class FeatureDriftMonitor:
    """Evaluates data drift between reference training baseline and current inference window."""

    FEATURE_COLS = [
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
        reference_path: Optional[str] = None,
        ks_pvalue_threshold: float = 0.05,
        psi_threshold: float = 0.25,
    ) -> None:
        self.reference_path = reference_path or self._find_reference_path()
        self.ks_threshold = ks_pvalue_threshold
        self.psi_threshold = psi_threshold
        self.df_ref: Optional[pd.DataFrame] = None
        self._load_reference()

    def _find_reference_path(self) -> str:
        candidates = [
            os.path.join(os.getenv("OUT_DIR", "/tmp/lakehouse_source"), "gold_features", "feat_ticker_technical_indicators.parquet"),
            "evidence/phase3/feat_ticker_technical_indicators.parquet",
        ]
        for c in candidates:
            if os.path.exists(c):
                return c
        return candidates[0]

    def _load_reference(self) -> None:
        if os.path.exists(self.reference_path):
            try:
                self.df_ref = pd.read_parquet(self.reference_path)
                logger.info(f"Loaded reference dataset with {len(self.df_ref)} rows from {self.reference_path}")
            except Exception as e:
                logger.warning(f"Could not load reference parquet: {e}")
        else:
            logger.warning(f"Reference dataset not found at {self.reference_path}")

    def evaluate_drift(
        self,
        current_data: pd.DataFrame,
        features: Optional[List[str]] = None,
        allow_synthetic_reference: bool = False,
    ) -> Dict[str, Any]:
        """Compare current_data against reference dataset across features.

        Fails closed when reference dataset is missing unless allow_synthetic_reference=True
        is explicitly requested (never enabled by default in serving).
        """
        if self.df_ref is None and not allow_synthetic_reference:
            raise RuntimeError(
                f"Reference dataset not loaded (path={self.reference_path}); "
                "refusing to compare production features against synthetic N(0, 1)."
            )

        target_features = features or [c for c in self.FEATURE_COLS if c in current_data.columns]
        feature_metrics: Dict[str, Any] = {}
        drift_detected_count = 0
        significant_drift_count = 0

        for col in target_features:
            if self.df_ref is not None and col in self.df_ref.columns:
                ref_vals = self.df_ref[col].dropna().values
            elif not allow_synthetic_reference:
                continue
            else:
                ref_vals = np.random.normal(0, 1, size=1000)

            curr_vals = current_data[col].dropna().values
            if len(curr_vals) == 0:
                continue

            ks_stat, p_val = calculate_ks(ref_vals, curr_vals)
            psi = calculate_psi(ref_vals, curr_vals)

            is_ks_drift = p_val < self.ks_threshold
            is_psi_drift = psi >= self.psi_threshold

            if is_psi_drift:
                severity = "SIGNIFICANT_DRIFT"
                significant_drift_count += 1
                drift_detected_count += 1
            elif is_ks_drift or psi >= 0.10:
                severity = "MODERATE_DRIFT"
                drift_detected_count += 1
            else:
                severity = "STABLE"

            feature_metrics[col] = {
                "ks_statistic": ks_stat,
                "ks_pvalue": p_val,
                "psi_score": psi,
                "status": severity,
                "drift_flag": is_psi_drift or is_ks_drift,
            }

        retrain_trigger_required = significant_drift_count > 0 or drift_detected_count >= 3

        return {
            "evaluation_timestamp": datetime.now(timezone.utc).isoformat(),
            "reference_sample_size": len(self.df_ref) if self.df_ref is not None else 0,
            "current_sample_size": len(current_data),
            "features_evaluated": len(feature_metrics),
            "features_with_drift": drift_detected_count,
            "features_with_significant_drift": significant_drift_count,
            "retrain_recommended": retrain_trigger_required,
            "overall_status": "ALERT_TRIGGERED" if retrain_trigger_required else "HEALTHY",
            "metric_thresholds": {
                "ks_pvalue": self.ks_threshold,
                "psi_moderate": 0.10,
                "psi_significant": self.psi_threshold,
            },
            "features": feature_metrics,
        }


if FASTAPI_AVAILABLE:
    class DriftEvalRequest(BaseModel):
        """Request payload carrying current feature rows for statistical drift evaluation."""

        features: List[Dict[str, float]]
        features_to_check: Optional[List[str]] = None


def create_drift_app(monitor: Optional[FeatureDriftMonitor] = None) -> FastAPI:
    """FastAPI service for real-time drift evaluation."""
    app = FastAPI(title="Quant EDAI Drift Detection API", version="1.0.0")
    mon = monitor or FeatureDriftMonitor()
    instrument_fastapi_app(app, "quant-drift-api")

    @app.middleware("http")
    async def record_drift_http_metrics(request: Request, call_next):
        t0 = time.perf_counter()
        resp = await call_next(request)
        if request.url.path != "/metrics":
            record_http_request(
                "drift-api",
                request.method,
                request.url.path,
                resp.status_code,
                time.perf_counter() - t0,
            )
        return resp

    @app.get("/metrics", include_in_schema=False)
    async def prometheus_metrics() -> Response:
        payload, content_type = metrics_response_bytes()
        return Response(content=payload, media_type=content_type)

    @app.get("/health/live")
    async def health_live():
        return {"status": "ALIVE"}

    @app.get("/health")
    @app.get("/health/ready")
    async def health():
        loaded = mon.df_ref is not None and not mon.df_ref.empty
        payload = {
            "status": "HEALTHY" if loaded else "UNHEALTHY",
            "reference_loaded": loaded,
            "reference_rows": len(mon.df_ref) if loaded else 0,
        }
        if not loaded:
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content=payload,
            )
        return payload

    @app.post("/v1/drift/evaluate")
    async def evaluate(request: DriftEvalRequest):
        if mon.df_ref is None or mon.df_ref.empty:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Reference dataset not loaded; drift evaluation service is not ready.",
            )
        if not request.features:
            raise HTTPException(status_code=400, detail="Empty feature list")
        df_curr = pd.DataFrame(request.features)
        loop = asyncio.get_running_loop()
        result = await loop.run_in_executor(
            None,
            lambda: mon.evaluate_drift(
                df_curr,
                request.features_to_check,
                allow_synthetic_reference=False,
            ),
        )
        record_drift_result(result)
        return result

    return app


def split_is_oos(frame: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Split one feature file into reference IS and current OOS. Either side empty is an error."""
    if "split_id" not in frame.columns:
        raise DriftSplitError(
            "Feature file has no split_id column. Drift requires split_id=IS and split_id=OOS."
        )
    is_frame = frame.loc[frame["split_id"].astype(str) == "IS"]
    oos_frame = frame.loc[frame["split_id"].astype(str) == "OOS"]
    if is_frame.empty or oos_frame.empty:
        raise DriftSplitError(
            "Drift requires both split_id=IS and split_id=OOS rows in the same feature file."
        )
    return is_frame, oos_frame


def resolve_drift_feature_path(
    features_path: Optional[str] = None,
    dataset_id: Optional[str] = None,
    out_dir: Optional[str] = None,
) -> Path:
    """Official drift reads one dataset's Gold feature parquet and nothing else."""
    if features_path:
        return Path(features_path)
    resolved_id = (dataset_id or "").strip()
    if not resolved_id:
        raise DriftSplitError("Drift requires DATASET_ID or an explicit feature parquet path.")
    root = out_dir or os.getenv("OUT_DIR", "/tmp/lakehouse_source")
    return gold_feature_parquet(root, resolved_id)


def _write_drift_report(results: Dict[str, Any], out_file: str) -> Dict[str, Any]:
    out_p = Path(out_file)
    out_p.parent.mkdir(parents=True, exist_ok=True)
    with open(out_p, "w") as handle:
        json.dump(results, handle, indent=2)
    logger.info(
        "Drift evaluation completed: Status=%s, Retrain Recommended=%s",
        results["overall_status"],
        results["retrain_recommended"],
    )
    logger.info("Saved drift detection metrics to %s", out_file)
    return results


def run_is_oos_drift(
    out_file: str,
    features_path: Optional[str] = None,
    dataset_id: Optional[str] = None,
    out_dir: Optional[str] = None,
) -> Dict[str, Any]:
    """Compare split_id=OOS with split_id=IS in the dataset feature file."""
    path = resolve_drift_feature_path(features_path, dataset_id, out_dir)
    if not path.exists():
        raise DriftSplitError(f"Feature parquet missing: {path}")
    frame = pd.read_parquet(path)
    is_frame, oos_frame = split_is_oos(frame)
    monitor = FeatureDriftMonitor(reference_path=str(path))
    monitor.df_ref = is_frame
    results = monitor.evaluate_drift(oos_frame, allow_synthetic_reference=False)
    results["reference_split"] = "IS"
    results["current_split"] = "OOS"
    results["simulate_drift"] = False
    results["feature_source"] = str(path)
    results["dataset_id"] = dataset_id
    return _write_drift_report(results, out_file)


def run_drift_analysis(
    out_file: str = "evidence/phase4/drift_detection_metrics.json",
    simulate_drift: bool = True,
    features_path: Optional[str] = None,
    dataset_id: Optional[str] = None,
    out_dir: Optional[str] = None,
) -> Dict[str, Any]:
    """Execute drift detection. The production DAG calls this with simulate_drift=False."""
    if not simulate_drift:
        return run_is_oos_drift(
            out_file=out_file,
            features_path=features_path,
            dataset_id=dataset_id,
            out_dir=out_dir,
        )
    logger.info("Initializing Feature Drift Monitor...")
    monitor = FeatureDriftMonitor()

    if monitor.df_ref is not None:
        # Create normal test batch from tail
        df_normal = monitor.df_ref.tail(1000).copy()

        if simulate_drift:
            # Simulate a market regime shift on a subset of features (e.g. volatility shock & RSI distribution shift)
            logger.info("Injecting simulated market volatility shock to verify drift detection sensitivity...")
            df_curr = df_normal.copy()
            df_curr["rolling_volatility_30d"] = df_curr["rolling_volatility_30d"] * 2.8 + 0.15
            df_curr["rsi_14d"] = np.clip(df_curr["rsi_14d"] * 0.5 + 10, 0, 100)
            df_curr["intraday_return_1d"] = df_curr["intraday_return_1d"] * 3.5 - 0.02
        else:
            df_curr = df_normal
    else:
        # Fallback synthetic data
        logger.info("Generating synthetic distributions for drift validation...")
        ref_data = {col: np.random.normal(0, 1, 1000) for col in FeatureDriftMonitor.FEATURE_COLS}
        monitor.df_ref = pd.DataFrame(ref_data)
        curr_data = {col: np.random.normal(0.8, 1.5, 500) if col in ["rolling_volatility_30d", "rsi_14d"] else np.random.normal(0, 1, 500) for col in FeatureDriftMonitor.FEATURE_COLS}
        df_curr = pd.DataFrame(curr_data)

    results = monitor.evaluate_drift(df_curr)
    results["simulate_drift"] = True
    return _write_drift_report(results, out_file)


def main():
    parser = argparse.ArgumentParser(description="Feature Drift Detection Engine")
    parser.add_argument("--out-file", default=str(DEFAULT_EVIDENCE_PATH))
    parser.add_argument("--smoke-test", action="store_true", help="Run drift test and verify alert triggering")
    args = parser.parse_args()

    results = run_drift_analysis(out_file=args.out_file, simulate_drift=True)
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
