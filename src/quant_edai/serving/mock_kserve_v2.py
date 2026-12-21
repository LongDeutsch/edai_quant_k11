"""Mock KServe v2 Inference Service with 80/20 Canary Routing.

Adheres to KServe v2 Data Plane Protocol:
- GET  /v2/health/live
- GET  /v2/health/ready
- GET  /v2/models/{model_name}
- POST /v2/models/{model_name}/infer

Features 80/20 Canary Split:
- 80% traffic -> v1-champion (LightGBM)
- 20% traffic -> v2-challenger (Logistic Regression Baseline)
Logs every prediction request to evidence/phase4/kserve_canary_routing.log.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import random
import sys
import time
from typing import Any, Dict, List, Optional, Tuple
import uuid

import joblib
import numpy as np
from pydantic import BaseModel, Field

try:
    from fastapi import FastAPI, HTTPException, Request, Response
    from fastapi.responses import JSONResponse
    FASTAPI_AVAILABLE = True
except ImportError:
    FASTAPI_AVAILABLE = False

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("KServeV2Mock")

LOG_FILE_PATH = Path("evidence/phase4/kserve_canary_routing.log")


def _build_canary_logger(log_path: Path = LOG_FILE_PATH) -> logging.Logger:
    """Create a thread-safe rotating logger for canary inference routing decisions."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    canary_logger = logging.getLogger(f"KServeCanaryRouter.{log_path.resolve()}")
    canary_logger.setLevel(logging.INFO)
    canary_logger.propagate = False
    # Re-attach handler if file was rotated/removed or not yet configured
    for h in list(canary_logger.handlers):
        canary_logger.removeHandler(h)
        try:
            h.close()
        except Exception:
            pass
    file_handler = RotatingFileHandler(
        log_path,
        maxBytes=10 * 1024 * 1024,
        backupCount=3,
        encoding="utf-8",
    )
    file_handler.setFormatter(logging.Formatter("%(message)s"))
    canary_logger.addHandler(file_handler)
    return canary_logger


class KServeInput(BaseModel):
    """Single input tensor entry adhering to KServe v2 inference request schema."""

    name: str = "features"
    shape: List[int] = Field(default_factory=lambda: [1, 10])
    datatype: str = "FP64"
    data: List[Any]


class KServeInferenceRequest(BaseModel):
    """KServe v2 /infer request payload containing one or more input tensors."""

    id: Optional[str] = None
    parameters: Optional[Dict[str, Any]] = None
    inputs: List[KServeInput]


class KServeOutput(BaseModel):
    """Single output tensor entry in a KServe v2 inference response."""

    name: str
    datatype: str
    shape: List[int]
    data: List[Any]


class KServeInferenceResponse(BaseModel):
    """KServe v2 /infer response containing routed model version and output tensors."""

    id: str
    model_name: str
    model_version: str
    parameters: Optional[Dict[str, Any]] = None
    outputs: List[KServeOutput]


class ModelRegistry:
    """Loads and holds Champion and Challenger models in memory."""

    def __init__(
        self,
        champion_path: Optional[str] = None,
        baseline_path: Optional[str] = None,
        scaler_path: Optional[str] = None,
    ) -> None:
        model_dir = Path(os.getenv("KSERVE_MODEL_DIR", "models"))
        champion_path = champion_path or str(model_dir / "champion_model.joblib")
        baseline_path = baseline_path or str(model_dir / "baseline_model.joblib")
        scaler_path = scaler_path or str(model_dir / "scaler.joblib")
        self.champion_model: Optional[Any] = None
        self.challenger_model: Optional[Any] = None
        self.scaler: Optional[Any] = None
        self.feature_names: List[str] = [
            "close_price", "sma_20", "sma_50", "sma_ratio_20_50", "rsi_14d",
            "macd_12_26", "macd_signal_9", "macd_histogram", "rolling_volatility_30d", "intraday_return_1d"
        ]
        self._load_models(champion_path, baseline_path, scaler_path)

    def _load_models(self, champion_path: str, baseline_path: str, scaler_path: str) -> None:
        if os.path.exists(champion_path):
            try:
                loaded = joblib.load(champion_path)
                self.champion_model = loaded.get("model", loaded) if isinstance(loaded, dict) else loaded
                if hasattr(self.champion_model, "set_params") and "n_jobs" in getattr(self.champion_model, "get_params", lambda: {})():
                    self.champion_model.set_params(n_jobs=int(os.getenv("LGBM_N_JOBS", "1")))
                if isinstance(loaded, dict) and "features" in loaded:
                    self.feature_names = loaded["features"]
                logger.info(f"Loaded Champion model from {champion_path}")
            except Exception as e:
                logger.warning(f"Could not load champion model: {e}")

        if os.path.exists(baseline_path):
            try:
                loaded = joblib.load(baseline_path)
                self.challenger_model = loaded.get("model", loaded) if isinstance(loaded, dict) else loaded
                logger.info(f"Loaded Challenger baseline model from {baseline_path}")
            except Exception as e:
                logger.warning(f"Could not load baseline model: {e}")

        if os.path.exists(scaler_path):
            try:
                self.scaler = joblib.load(scaler_path)
                logger.info(f"Loaded feature scaler from {scaler_path}")
            except Exception as e:
                logger.warning(f"Could not load scaler: {e}")

    def is_ready(self, champion_weight: float = 0.8) -> bool:
        """Return True only if all model versions required by canary routing are loaded."""
        if champion_weight > 0.0 and self.champion_model is None:
            return False
        if champion_weight < 1.0 and self.challenger_model is None:
            return False
        return True

    def loaded_versions(self) -> List[str]:
        """Return currently loaded model version names."""
        versions: List[str] = []
        if self.champion_model is not None:
            versions.append("v1-champion")
        if self.challenger_model is not None:
            versions.append("v2-challenger")
        return versions

    def predict(self, model_version: str, features: np.ndarray) -> Tuple[List[int], List[float]]:
        """Run prediction on selected model version. Fails closed if model is not loaded."""
        import pandas as pd
        df_feat = pd.DataFrame(features, columns=self.feature_names[:features.shape[1]])

        if model_version == "v1-champion":
            if self.champion_model is None:
                raise RuntimeError("Model version 'v1-champion' is not loaded; refusing synthetic prediction.")
            model = self.champion_model
            if not hasattr(model, "predict_proba"):
                raise RuntimeError("Loaded champion model does not support predict_proba().")
            probs = model.predict_proba(df_feat)[:, 1]
            preds = (probs >= 0.5).astype(int).tolist()
            return preds, [round(float(p), 4) for p in probs]

        elif model_version == "v2-challenger":
            if self.challenger_model is None:
                raise RuntimeError("Model version 'v2-challenger' is not loaded; refusing synthetic prediction.")
            model = self.challenger_model
            x = df_feat
            if self.scaler is not None:
                x = self.scaler.transform(df_feat)
            if not hasattr(model, "predict_proba"):
                raise RuntimeError("Loaded challenger model does not support predict_proba().")
            probs = model.predict_proba(x)[:, 1]
            preds = (probs >= 0.5).astype(int).tolist()
            return preds, [round(float(p), 4) for p in probs]

        raise RuntimeError(f"Unknown or unloaded model version '{model_version}'.")


def create_kserve_app(
    champion_weight: float = 0.8,
    registry: Optional[ModelRegistry] = None,
) -> FastAPI:
    """Create FastAPI application implementing KServe v2 protocol."""
    app = FastAPI(
        title="Quant EDAI KServe v2 Mock Server",
        description="KServe v2 Data Plane inference server with 80/20 Canary traffic routing",
        version="2.0.0",
    )

    reg = registry or ModelRegistry()
    canary_logger = _build_canary_logger(LOG_FILE_PATH)

    @app.get("/v2/health/live")
    def health_live():
        return {"status": "alive"}

    @app.get("/v2/health/ready")
    def health_ready():
        ready = reg.is_ready(champion_weight=champion_weight)
        payload = {
            "status": "ready" if ready else "not_ready",
            "models_loaded": reg.loaded_versions(),
        }
        if not ready:
            return JSONResponse(status_code=503, content=payload)
        return payload

    @app.get("/v2/models/{model_name}")
    def get_model_metadata(model_name: str):
        return {
            "name": model_name,
            "versions": reg.loaded_versions(),
            "platform": "kserve_v2",
            "inputs": [
                {"name": "features", "datatype": "FP64", "shape": [-1, len(reg.feature_names)]}
            ],
            "outputs": [
                {"name": "prediction", "datatype": "INT64", "shape": [-1]},
                {"name": "probability", "datatype": "FP64", "shape": [-1]},
            ],
            "canary_split": {
                "v1-champion": champion_weight,
                "v2-challenger": round(1.0 - champion_weight, 2),
            },
            "ready": reg.is_ready(champion_weight=champion_weight),
        }

    @app.post("/v2/models/{model_name}/infer", response_model=KServeInferenceResponse)
    def infer(model_name: str, request: KServeInferenceRequest):
        t0 = time.perf_counter()
        req_id = request.id or str(uuid.uuid4())

        if not request.inputs:
            raise HTTPException(status_code=400, detail="Missing 'inputs' in request payload")

        input_data = request.inputs[0].data
        # Reshape data into 2D numpy array
        raw_arr = np.array(input_data, dtype=np.float64)
        if raw_arr.ndim == 1:
            raw_arr = raw_arr.reshape(1, -1)

        # In KServe Serverless (Knative), each revision pins KSERVE_MODEL_VERSION so
        # Knative/Kourier performs native traffic splitting between v1 and v2 pods.
        pinned_version = os.getenv("KSERVE_MODEL_VERSION", "").strip()
        if pinned_version in ("v1-champion", "v2-challenger"):
            selected_version = pinned_version
        else:
            # Local single-process fallback: 80% Champion, 20% Challenger
            u = random.random()
            selected_version = "v1-champion" if u < champion_weight else "v2-challenger"

        try:
            preds, probs = reg.predict(selected_version, raw_arr)
        except RuntimeError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=500, detail=f"Inference execution error: {exc}") from exc
        latency_ms = round((time.perf_counter() - t0) * 1000, 3)

        # Log canary routing decision via thread-safe RotatingFileHandler
        log_line = (
            f"{datetime.now(timezone.utc).isoformat()} [CANARY_ROUTER] "
            f"req_id={req_id} model={model_name} version={selected_version} "
            f"batch_size={len(preds)} latency_ms={latency_ms} pred={preds} prob={probs}"
        )
        canary_logger.info(log_line)

        return KServeInferenceResponse(
            id=req_id,
            model_name=model_name,
            model_version=selected_version,
            outputs=[
                KServeOutput(
                    name="prediction",
                    datatype="INT64",
                    shape=[len(preds)],
                    data=preds,
                ),
                KServeOutput(
                    name="probability",
                    datatype="FP64",
                    shape=[len(probs)],
                    data=probs,
                ),
            ],
        )

    return app


def run_smoke_test(num_requests: int = 100) -> Dict[str, Any]:
    """Execute smoke test over KServe v2 mock using TestClient."""
    from fastapi.testclient import TestClient

    logger.info(f"Starting KServe v2 Canary Smoke Test with {num_requests} requests...")
    # Clear or initialize log file
    if LOG_FILE_PATH.exists():
        LOG_FILE_PATH.unlink()

    app = create_kserve_app(champion_weight=0.8)
    client = TestClient(app)

    # 1. Check live & ready
    live_resp = client.get("/v2/health/live")
    assert live_resp.status_code == 200, f"Live check failed: {live_resp.text}"

    ready_resp = client.get("/v2/health/ready")
    assert ready_resp.status_code == 200, f"Ready check failed: {ready_resp.text}"

    # 2. Check metadata
    meta_resp = client.get("/v2/models/quant-direction-predictor")
    assert meta_resp.status_code == 200, f"Meta check failed: {meta_resp.text}"
    meta = meta_resp.json()
    assert meta["canary_split"]["v1-champion"] == 0.8
    assert meta["canary_split"]["v2-challenger"] == 0.2

    # 3. Simulate requests
    version_counts = {"v1-champion": 0, "v2-challenger": 0}
    sample_features = [
        185.5,   # close_price
        182.1,   # sma_20
        179.3,   # sma_50
        1.015,   # sma_ratio_20_50
        58.4,    # rsi_14d
        1.25,    # macd_12_26
        1.10,    # macd_signal_9
        0.15,    # macd_histogram
        0.185,   # rolling_volatility_30d
        0.008,   # intraday_return_1d
    ]

    for i in range(num_requests):
        payload = {
            "id": f"req-{i+1:04d}",
            "inputs": [
                {
                    "name": "features",
                    "shape": [1, 10],
                    "datatype": "FP64",
                    "data": [sample_features],
                }
            ],
        }
        res = client.post("/v2/models/quant-direction-predictor/infer", json=payload)
        assert res.status_code == 200, f"Inference failed on req {i}: {res.text}"
        data = res.json()
        version = data["model_version"]
        version_counts[version] = version_counts.get(version, 0) + 1

    champ_ratio = version_counts["v1-champion"] / num_requests
    chall_ratio = version_counts["v2-challenger"] / num_requests

    logger.info(
        f"Smoke test complete: {num_requests} requests. "
        f"Champion={version_counts['v1-champion']} ({champ_ratio:.1%}), "
        f"Challenger={version_counts['v2-challenger']} ({chall_ratio:.1%})"
    )

    # Sanity check that both models received traffic and champion received majority
    assert version_counts["v1-champion"] > version_counts["v2-challenger"], "Champion must receive majority of canary traffic"
    assert version_counts["v2-challenger"] > 0, "Challenger must receive canary traffic"
    assert LOG_FILE_PATH.exists(), f"Log file {LOG_FILE_PATH} was not written"

    return {
        "total_requests": num_requests,
        "champion_count": version_counts["v1-champion"],
        "challenger_count": version_counts["v2-challenger"],
        "champion_ratio": round(champ_ratio, 3),
        "challenger_ratio": round(chall_ratio, 3),
        "log_path": str(LOG_FILE_PATH),
        "status": "PASSED",
    }


def main():
    parser = argparse.ArgumentParser(description="KServe v2 Mock Inference Server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--smoke-test", action="store_true", help="Run 100-request canary smoke test")
    parser.add_argument("--requests", type=int, default=100)
    args = parser.parse_args()

    if args.smoke_test:
        result = run_smoke_test(num_requests=args.requests)
        print(json.dumps(result, indent=2))
        return

    import uvicorn
    app = create_kserve_app()
    uvicorn.run(app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
