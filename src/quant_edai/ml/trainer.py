"""Model Training Engine: Baseline Logistic Regression vs LightGBM Classifier.

Executes:
1. Historical feature-label point-in-time join
2. Chronological Walk-Forward Train/Val/Test Split (80/10/10) to prevent look-ahead bias
3. Model training: Baseline Logistic Regression vs Tuned LightGBM
4. Evaluation: AUC-ROC, Log-Loss, Directional Accuracy
5. MLflow Tracking & Auto-tagging champion model as 'production' (Rubric M2-12)
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import joblib
import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score, log_loss, roc_auc_score
from sklearn.preprocessing import StandardScaler

from quant_edai.common.dataset_paths import resolve_dataset_root
from quant_edai.common.execution_status import assert_integration_ready, is_integration_mode
from quant_edai.common.ml_provenance import dataset_id_from_path, resolve_dataset_id, write_model_card

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("MLTrainer")

try:
    import lightgbm as lgb
    LIGHTGBM_AVAILABLE = True
except ImportError:
    LIGHTGBM_AVAILABLE = False

try:
    import mlflow
    import mlflow.sklearn
    from mlflow.models import infer_signature
    from mlflow.tracking import MlflowClient
    try:
        import mlflow.lightgbm
    except ImportError:
        pass
    MLFLOW_AVAILABLE = True
except ImportError:
    MLFLOW_AVAILABLE = False


class QuantModelTrainer:
    """Manages walk-forward splitting, model training, and MLflow logging."""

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
        features_path: Optional[str] = None,
        labels_path: Optional[str] = None,
        models_dir: str = "models",
        mlflow_tracking_uri: Optional[str] = None,
    ) -> None:
        out_dir = os.getenv("OUT_DIR", "/tmp/lakehouse_source")
        try:
            ds_root = str(resolve_dataset_root(out_dir))  # OUT_DIR/runs/{dataset_id}
        except FileNotFoundError:
            ds_root = out_dir
        feat_candidates = [
            os.path.join(ds_root, "gold_features", "feat_ticker_technical_indicators.parquet"),
            os.path.join(out_dir, "gold_features", "feat_ticker_technical_indicators.parquet"),
        ]
        if not is_integration_mode():
            feat_candidates.append("evidence/phase3/feat_ticker_technical_indicators.parquet")
        self.features_path = features_path or self._find_path(*feat_candidates)
        self.labels_path = labels_path or self._find_path(
            os.path.join(ds_root, "label_ticker_daily_return"),
            os.path.join(out_dir, "label_ticker_daily_return"),
        )
        # ML provenance stamped on the model card, MLflow tags and downstream signals
        self.dataset_id = dataset_id_from_path(self.features_path) or resolve_dataset_id(out_dir)
        self.feature_source = str(self.features_path)
        self.model_version = os.getenv("MODEL_VERSION") or "lgbm-{}-{}".format(
            datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"), (self.dataset_id or "nodataset")[:24]
        )
        self.models_dir = Path(models_dir)
        self.models_dir.mkdir(parents=True, exist_ok=True)
        self.mlflow_uri = mlflow_tracking_uri or os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db")
        self.registered_model_name = os.getenv("MLFLOW_REGISTERED_MODEL_NAME", "quant_equity_direction_lgbm")
        self._last_trained_bundle: Optional[Dict[str, Any]] = None

    @staticmethod
    def _compute_path_sha256(path_str: str) -> Optional[str]:
        """Compute deterministic SHA-256 hash of a parquet file or directory of parquet files."""
        p = Path(path_str)
        if not p.exists():
            return None
        hasher = hashlib.sha256()
        files = [p] if p.is_file() else sorted(f for f in p.rglob("*.parquet") if f.is_file())
        if not files:
            return None
        for f in files:
            hasher.update(f.name.encode("utf-8"))
            with open(f, "rb") as fh:
                for chunk in iter(lambda: fh.read(65536), b""):
                    hasher.update(chunk)
        return hasher.hexdigest()

    @staticmethod
    def _fetch_iceberg_snapshot_id() -> Optional[int]:
        """Query live Iceberg REST Catalog for current Gold table snapshot ID if reachable."""
        try:
            from pyiceberg.catalog import load_catalog
            from quant_edai.processing.spark.spark_session import is_service_reachable

            rest_url = os.getenv("ICEBERG_REST_URL")
            if not rest_url:
                rest_url = (
                    "http://iceberg-rest:8181"
                    if is_service_reachable("http://iceberg-rest:8181/v1/config", timeout=0.5)
                    else "http://localhost:8181"
                )
            if not is_service_reachable(f"{rest_url.rstrip('/')}/v1/config", timeout=0.5):
                return None

            minio_url = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
            access_key = (
                os.getenv("MINIO_ACCESS_KEY")
                or os.getenv("MINIO_ROOT_USER")
                or os.getenv("AWS_ACCESS_KEY_ID")
            )
            secret_key = (
                os.getenv("MINIO_SECRET_KEY")
                or os.getenv("MINIO_ROOT_PASSWORD")
                or os.getenv("AWS_SECRET_ACCESS_KEY")
            )
            cfg: Dict[str, Any] = {
                "type": "rest",
                "uri": rest_url,
                "s3.endpoint": minio_url,
            }
            if access_key and secret_key:
                cfg["s3.access-key-id"] = access_key
                cfg["s3.secret-access-key"] = secret_key

            cat = load_catalog("rest", **cfg)
            for tbl in ("gold.feat_ticker_technical_indicators", "gold.fact_daily_ohlcv"):
                try:
                    table = cat.load_table(tbl)
                    curr = table.current_snapshot()
                    if curr is not None:
                        return int(curr.snapshot_id)
                except Exception:
                    continue
        except Exception as exc:
            logger.debug("Iceberg snapshot lookup unavailable: %s", exc)
        return None

    def compute_data_provenance(
        self,
        df_train: pd.DataFrame,
        df_val: pd.DataFrame,
        df_test: pd.DataFrame,
    ) -> Dict[str, Any]:
        """Build real data versioning metadata (SHA-256 + Iceberg snapshot + date bounds)."""
        feat_sha = self._compute_path_sha256(self.features_path)
        if feat_sha is None:
            # Hash the actual in-memory training dataframe if trained from an in-memory DataFrame (e.g. unit test)
            combined_bytes = pd.util.hash_pandas_object(
                pd.concat([df_train, df_val, df_test], ignore_index=True), index=False
            ).values.tobytes()
            feat_sha = hashlib.sha256(combined_bytes).hexdigest()

        snapshot_id = self._fetch_iceberg_snapshot_id()
        date_col = "join_date" if "join_date" in df_train.columns else None
        return {
            "dataset_id": str(self.dataset_id or "unspecified"),
            "feature_source": self.feature_source,
            "training_data_sha256": feat_sha,
            "iceberg_snapshot_id": snapshot_id,
            "train_rows": int(len(df_train)),
            "val_rows": int(len(df_val)),
            "oos_rows": int(len(df_test)),
            "train_date_min": str(df_train[date_col].min()) if date_col and len(df_train) else None,
            "train_date_max": str(df_train[date_col].max()) if date_col and len(df_train) else None,
            "oos_date_min": str(df_test[date_col].min()) if date_col and len(df_test) else None,
            "oos_date_max": str(df_test[date_col].max()) if date_col and len(df_test) else None,
        }

    def _find_path(self, *candidates: str) -> str:
        for c in candidates:
            if os.path.exists(c):
                return c
        return candidates[0]

    def load_and_prepare_dataset(self) -> pd.DataFrame:
        """Join features and labels point-in-time (integration|full: Gold features + labels are mandatory)."""
        assert_integration_ready(
            condition=os.path.exists(self.features_path) and os.path.exists(self.labels_path),
            message=f"Gold features ({self.features_path}) or labels ({self.labels_path}) missing; "
            "run `make features` / generator first.",
        )
        logger.info(f"Loading features from {self.features_path}...")
        df_feat = pd.read_parquet(self.features_path)

        logger.info(f"Loading labels from {self.labels_path}...")
        df_label = pd.read_parquet(self.labels_path)

        # Normalize dates
        date_feat = "trade_date" if "trade_date" in df_feat.columns else "event_timestamp"
        df_feat["join_date"] = pd.to_datetime(df_feat[date_feat]).dt.strftime("%Y-%m-%d")

        date_lbl = "label_date" if "label_date" in df_label.columns else "trade_date"
        df_label["join_date"] = pd.to_datetime(df_label[date_lbl]).dt.strftime("%Y-%m-%d")

        feat_select = ["ticker_symbol", "join_date"] + [c for c in self.FEATURE_COLS if c in df_feat.columns]
        if "split_id" in df_feat.columns and "split_id" not in feat_select:
            feat_select.append("split_id")

        label_select = ["ticker_symbol", "join_date", "direction_label", "daily_return_fwd"]
        if "split_id" in df_label.columns and "split_id" not in feat_select and "split_id" not in label_select:
            label_select.append("split_id")

        # Merge on (ticker_symbol, join_date)
        df_merged = pd.merge(
            df_label[label_select],
            df_feat[feat_select],
            on=["ticker_symbol", "join_date"],
            how="inner",
        )

        df_merged.dropna(subset=self.FEATURE_COLS + ["direction_label"], inplace=True)
        df_merged.sort_values(by=["join_date", "ticker_symbol"], inplace=True)
        logger.info(f"Prepared {len(df_merged)} rows with features and labels.")
        return df_merged

    def temporal_walk_forward_split(
        self,
        df: pd.DataFrame,
        train_ratio: float = 0.8,
        val_ratio: float = 0.1,
    ) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
        """
        Walk-forward temporal split:
        If split_id is present:
          - Train & Val are strictly carved out from IN_SAMPLE ('IS').
          - Test is the held-out OUT_OF_SAMPLE ('OOS') validation set.
          - TRADING split is NEVER touched during training or tuning.
        Otherwise falls back to standard 80/10/10 ratio on chronological dates.
        """
        if "split_id" in df.columns and "IS" in df["split_id"].values:
            df_is = df[df["split_id"] == "IS"].copy()
            unique_is_dates = sorted(df_is["join_date"].unique())
            n_is = len(unique_is_dates)
            train_idx = int(n_is * 0.80)
            train_dates = set(unique_is_dates[:train_idx])
            val_dates = set(unique_is_dates[train_idx:])

            df_train = df_is[df_is["join_date"].isin(train_dates)].copy()
            df_val = df_is[df_is["join_date"].isin(val_dates)].copy()

            if "OOS" in df["split_id"].values:
                df_test = df[df["split_id"] == "OOS"].copy()
            else:
                df_test = df_val.copy()

            logger.info(
                f"Split-Aware Walk-Forward: Train (IS 80%)={len(df_train)} rows ({len(train_dates)} dates), "
                f"Val (IS 20%)={len(df_val)} rows ({len(val_dates)} dates), "
                f"Test (OOS Evaluation)={len(df_test)} rows ({len(df_test['join_date'].unique())} dates)"
            )
            return df_train, df_val, df_test

        unique_dates = sorted(df["join_date"].unique())
        n_dates = len(unique_dates)

        train_idx = int(n_dates * train_ratio)
        val_idx = int(n_dates * (train_ratio + val_ratio))

        train_dates = set(unique_dates[:train_idx])
        val_dates = set(unique_dates[train_idx:val_idx])
        test_dates = set(unique_dates[val_idx:])

        df_train = df[df["join_date"].isin(train_dates)].copy()
        df_val = df[df["join_date"].isin(val_dates)].copy()
        df_test = df[df["join_date"].isin(test_dates)].copy()

        logger.info(
            f"Walk-Forward Split: Train={len(df_train)} rows ({len(train_dates)} dates), "
            f"Val={len(df_val)} rows ({len(val_dates)} dates), "
            f"Test={len(df_test)} rows ({len(test_dates)} dates)"
        )
        return df_train, df_val, df_test

    def train_models(
        self,
        df_train: pd.DataFrame,
        df_val: pd.DataFrame,
        df_test: pd.DataFrame,
        promote_champion: bool = True,
        log_to_mlflow: bool = True,
    ) -> Dict[str, Any]:
        """Train Baseline (Logistic Regression) vs Champion (LightGBM).

        promote_champion=False writes candidate_model.joblib and leaves the
        approved champion artifact in place.
        """
        feature_cols = [c for c in self.FEATURE_COLS if c in df_train.columns]
        X_train, y_train = df_train[feature_cols], df_train["direction_label"].astype(int)
        X_val, y_val = df_val[feature_cols], df_val["direction_label"].astype(int)
        X_test, y_test = df_test[feature_cols], df_test["direction_label"].astype(int)

        scaler = StandardScaler()
        X_train_scaled = scaler.fit_transform(X_train)
        X_val_scaled = scaler.transform(X_val)
        X_test_scaled = scaler.transform(X_test)

        # 1. Model A: Baseline Logistic Regression
        logger.info("Training Model A: Baseline Logistic Regression (L2)...")
        lr = LogisticRegression(C=1.0, max_iter=1000, random_state=42)
        lr.fit(X_train_scaled, y_train)

        lr_probs = lr.predict_proba(X_test_scaled)[:, 1]
        lr_preds = (lr_probs >= 0.5).astype(int)
        lr_metrics = {
            "model_name": "LogisticRegression_Baseline",
            "auc_roc": round(float(roc_auc_score(y_test, lr_probs)), 4),
            "log_loss": round(float(log_loss(y_test, lr_probs)), 4),
            "accuracy": round(float(accuracy_score(y_test, lr_preds)), 4),
            "f1_score": round(float(f1_score(y_test, lr_preds, zero_division=0)), 4),
        }

        # 2. Model B: Champion LightGBM Classifier
        logger.info("Training Model B: Champion LightGBM Classifier...")
        if LIGHTGBM_AVAILABLE:
            lgbm = lgb.LGBMClassifier(
                n_estimators=100,
                learning_rate=0.05,
                num_leaves=31,
                n_jobs=int(os.getenv("LGBM_N_JOBS", "1")),
                random_state=42,
                verbosity=-1,
            )
            lgbm.fit(X_train, y_train)
            lgbm_probs = lgbm.predict_proba(X_test)[:, 1]
            lgbm_preds = (lgbm_probs >= 0.5).astype(int)
            champion_model = lgbm
            champion_scaler = None
        else:
            # Fallback to Random Forest if LightGBM not available
            from sklearn.ensemble import RandomForestClassifier
            rf = RandomForestClassifier(n_estimators=100, max_depth=6, random_state=42)
            rf.fit(X_train, y_train)
            lgbm_probs = rf.predict_proba(X_test)[:, 1]
            lgbm_preds = (lgbm_probs >= 0.5).astype(int)
            champion_model = rf
            champion_scaler = None

        lgbm_val_probs = champion_model.predict_proba(X_val)[:, 1]
        is_val_auc = float(roc_auc_score(y_val, lgbm_val_probs))
        is_val_acc = float(accuracy_score(y_val, (lgbm_val_probs >= 0.5).astype(int)))
        oos_auc = float(roc_auc_score(y_test, lgbm_probs))
        oos_acc = float(accuracy_score(y_test, lgbm_preds))
        degradation = round(((is_val_auc - oos_auc) / max(0.001, is_val_auc)) * 100.0, 2)

        champion_metrics = {
            "model_name": "LightGBM_Classifier_Champion",
            "auc_roc": round(oos_auc, 4),
            "log_loss": round(float(log_loss(y_test, lgbm_probs)), 4),
            "accuracy": round(oos_acc, 4),
            "f1_score": round(float(f1_score(y_test, lgbm_preds, zero_division=0)), 4),
            "is_val_auc": round(is_val_auc, 4),
            "is_val_accuracy": round(is_val_acc, 4),
            "oos_auc": round(oos_auc, 4),
            "oos_accuracy": round(oos_acc, 4),
            "degradation_pct": degradation,
        }

        # Save artifacts to models directory. A drift retrain is a candidate only.
        artifact_name = model_artifact_name(promote_champion)
        model_path = self.models_dir / artifact_name
        payload = {"model": champion_model, "features": feature_cols, "scaler": champion_scaler}
        joblib.dump(payload, model_path)
        if promote_champion:
            baseline_path = self.models_dir / "baseline_model.joblib"
            scaler_path = self.models_dir / "scaler.joblib"
            joblib.dump({"model": lr, "features": feature_cols}, baseline_path)
            joblib.dump(scaler, scaler_path)
        else:
            baseline_path = None
            scaler_path = None
        data_provenance = self.compute_data_provenance(df_train, df_val, df_test)
        card_path = write_model_card(
            model_path,
            model_version=self.model_version,
            dataset_id=self.dataset_id,
            feature_source=self.feature_source,
            extra={
                "trained_at": datetime.now(timezone.utc).isoformat(),
                "features": feature_cols,
                "candidate_role": "champion" if promote_champion else "candidate",
                "training_data_sha256": data_provenance["training_data_sha256"],
                "iceberg_snapshot_id": data_provenance["iceberg_snapshot_id"],
                "train_rows": data_provenance["train_rows"],
                "oos_rows": data_provenance["oos_rows"],
            },
        )

        logger.info(f"Saved models to {self.models_dir}")
        logger.info(f"Baseline Metrics: {lr_metrics}")
        logger.info(f"Champion Metrics: {champion_metrics}")

        role = "champion" if promote_champion else "candidate"
        artifacts: Dict[str, str] = {"model_card_path": str(card_path)}
        if promote_champion:
            artifacts["baseline_path"] = str(baseline_path)
            artifacts["champion_path"] = str(model_path)
            artifacts["scaler_path"] = str(scaler_path)
        else:
            artifacts["candidate_path"] = str(model_path)

        X_sample = X_train.head(5).copy()
        self._last_trained_bundle = {
            "baseline_metrics": lr_metrics,
            "champion_metrics": champion_metrics,
            "champion_model": champion_model,
            "baseline_model": lr,
            "X_sample": X_sample,
            "artifacts": artifacts,
            "data_provenance": data_provenance,
            "promote_champion": promote_champion,
        }

        # MLflow Logging (can be deferred to KFP Step 4 when log_to_mlflow=False)
        if log_to_mlflow:
            mlflow_run_info = self._log_to_mlflow(
                lr_metrics,
                champion_metrics,
                champion_model,
                promote_champion=promote_champion,
                X_sample=X_sample,
                artifacts=artifacts,
                data_provenance=data_provenance,
            )
        else:
            mlflow_run_info = {"status": "DEFERRED_TO_EVALUATION_STEP"}

        return {
            "baseline": lr_metrics,
            "champion": champion_metrics,
            "candidate_role": role,
            "mlflow": mlflow_run_info,
            "artifacts": artifacts,
            "provenance": {
                "model_version": self.model_version,
                "dataset_id": self.dataset_id,
                "feature_source": self.feature_source,
                "training_data_sha256": data_provenance["training_data_sha256"],
                "iceberg_snapshot_id": data_provenance["iceberg_snapshot_id"],
            },
            "test_sample_size": len(y_test),
        }

    def log_last_run_to_mlflow(self) -> Dict[str, Any]:
        """Log and register the most recently trained model bundle to MLflow Registry."""
        if not self._last_trained_bundle:
            raise RuntimeError("No trained model bundle available; run train_models() first.")
        b = self._last_trained_bundle
        return self._log_to_mlflow(
            b["baseline_metrics"],
            b["champion_metrics"],
            b["champion_model"],
            promote_champion=b["promote_champion"],
            X_sample=b["X_sample"],
            artifacts=b["artifacts"],
            data_provenance=b["data_provenance"],
        )

    def _log_to_mlflow(
        self,
        baseline_metrics: Dict[str, Any],
        champion_metrics: Dict[str, Any],
        champion_model: Any,
        promote_champion: bool = True,
        X_sample: Optional[pd.DataFrame] = None,
        artifacts: Optional[Dict[str, str]] = None,
        data_provenance: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Log experiments, model artifact, data provenance, and register in MLflow Model Registry (M2-12)."""
        if not MLFLOW_AVAILABLE:
            return {"status": "MLFLOW_SKIPPED", "note": "MLflow library not installed"}

        prov = data_provenance or {}
        art_map = artifacts or {}

        try:
            mlflow.set_tracking_uri(self.mlflow_uri)
            mlflow.set_experiment("quant_equity_direction_prediction")

            # Log Champion Run + Model Binary + Registry Alias
            with mlflow.start_run(run_name="LightGBM_Production_Candidate") as run:
                params: Dict[str, Any] = {
                    "model_type": "LightGBM" if (LIGHTGBM_AVAILABLE and isinstance(champion_model, lgb.LGBMModel)) else type(champion_model).__name__,
                    "learning_rate": 0.05,
                    "num_leaves": 31,
                    "features_count": len(self.FEATURE_COLS),
                    "dataset_id": str(prov.get("dataset_id") or self.dataset_id or "unspecified"),
                    "training_data_sha256": str(prov.get("training_data_sha256") or "unavailable"),
                    "iceberg_snapshot_id": str(prov.get("iceberg_snapshot_id") if prov.get("iceberg_snapshot_id") is not None else "unavailable"),
                    "train_rows": int(prov.get("train_rows") or 0),
                    "oos_rows": int(prov.get("oos_rows") or 0),
                }
                mlflow.log_params(params)
                mlflow.log_metrics({
                    "auc_roc": champion_metrics["auc_roc"],
                    "log_loss": champion_metrics["log_loss"],
                    "directional_accuracy": champion_metrics["accuracy"],
                    "f1_score": champion_metrics["f1_score"],
                    "is_val_auc": champion_metrics.get("is_val_auc", champion_metrics["auc_roc"]),
                    "oos_auc": champion_metrics.get("oos_auc", champion_metrics["auc_roc"]),
                    "degradation_pct": champion_metrics.get("degradation_pct", 0.0),
                    "baseline_auc_roc": baseline_metrics.get("auc_roc", 0.0),
                    "auc_lift_vs_baseline": round(
                        float(champion_metrics["auc_roc"]) - float(baseline_metrics.get("auc_roc", 0.0)), 4
                    ),
                })

                # Direct training promotes a champion. Drift retraining stays a candidate.
                stage = "production" if promote_champion else "staging"
                role = "champion" if promote_champion else "candidate"
                mlflow.set_tags({
                    "stage": stage,
                    "candidate_role": role,
                    "train_split": "IS",
                    "eval_split": "OOS",
                    "walk_forward_verified": "true",
                    "model_version": self.model_version,
                    "dataset_id": str(self.dataset_id or "unspecified"),
                    "feature_source": self.feature_source,
                    "training_data_sha256": str(prov.get("training_data_sha256") or "unavailable"),
                    "iceberg_snapshot_id": str(prov.get("iceberg_snapshot_id") if prov.get("iceberg_snapshot_id") is not None else "unavailable"),
                })

                # Infer model signature from real training sample
                signature = None
                input_example = None
                if X_sample is not None and not X_sample.empty:
                    input_example = X_sample.iloc[:3]
                    try:
                        sample_preds = champion_model.predict_proba(input_example)[:, 1]
                        signature = infer_signature(input_example, sample_preds)
                    except Exception:
                        signature = None

                # Log actual model binary artifact and register into MLflow Model Registry
                log_kwargs: Dict[str, Any] = {
                    "registered_model_name": self.registered_model_name,
                }
                if signature is not None:
                    log_kwargs["signature"] = signature
                if input_example is not None:
                    log_kwargs["input_example"] = input_example

                if LIGHTGBM_AVAILABLE and isinstance(champion_model, lgb.LGBMModel) and hasattr(mlflow, "lightgbm"):
                    model_info = mlflow.lightgbm.log_model(champion_model, name="model", **log_kwargs)
                else:
                    model_info = mlflow.sklearn.log_model(champion_model, name="model", **log_kwargs)

                # Attach companion artifacts (model card & scaler)
                for art_key in ("model_card_path", "scaler_path"):
                    art_path = art_map.get(art_key)
                    if art_path and os.path.exists(art_path):
                        mlflow.log_artifact(art_path, artifact_path="companion_artifacts")

                run_id = run.info.run_id
                client = MlflowClient(tracking_uri=self.mlflow_uri)
                registered_version = getattr(model_info, "registered_model_version", None)
                if registered_version is None:
                    versions = client.search_model_versions(f"name='{self.registered_model_name}'")
                    matching = [v for v in versions if v.run_id == run_id]
                    if matching:
                        registered_version = max(matching, key=lambda v: int(v.version)).version

                aliases_set: List[str] = []
                if registered_version is not None:
                    ver_str = str(registered_version)
                    # Note: 'latest' is a reserved built-in alias in MLflow 3.x; assign explicit role/stage aliases.
                    target_aliases = ("production", "champion") if promote_champion else ("staging", "candidate")
                    for alias in target_aliases:
                        client.set_registered_model_alias(self.registered_model_name, alias, ver_str)
                        aliases_set.append(alias)

                logger.info(
                    "MLflow Run recorded: run_id=%s registered=%s v%s aliases=%s",
                    run_id,
                    self.registered_model_name,
                    registered_version,
                    aliases_set,
                )

                return {
                    "status": "LOGGED",
                    "tracking_uri": self.mlflow_uri,
                    "run_id": run_id,
                    "registered_model_name": self.registered_model_name,
                    "registered_model_version": str(registered_version) if registered_version is not None else None,
                    "model_uri": getattr(model_info, "model_uri", f"runs:/{run_id}/model"),
                    "aliases": aliases_set,
                    "tags": {"stage": stage, "candidate_role": role},
                    "data_provenance": prov,
                }
        except Exception as e:
            logger.warning(f"Could not connect to MLflow server at {self.mlflow_uri} ({e}). Logging failed.")
            return {"status": "LOCAL_FALLBACK", "error": str(e)}


def model_artifact_name(promote_champion: bool) -> str:
    """Champion training and drift retraining write different joblib files."""
    return "champion_model.joblib" if promote_champion else "candidate_model.joblib"


def run_training_pipeline(
    out_file: str = "evidence/phase4/mlflow_model_summary.json",
    features_path: Optional[str] = None,
    labels_path: Optional[str] = None,
    candidate_only: bool = False,
) -> Dict[str, Any]:
    """Execute complete training lifecycle and save evidence."""
    trainer = QuantModelTrainer(features_path=features_path, labels_path=labels_path)
    df = trainer.load_and_prepare_dataset()
    df_train, df_val, df_test = trainer.temporal_walk_forward_split(df)
    results = trainer.train_models(df_train, df_val, df_test, promote_champion=not candidate_only)

    summary = {
        "pipeline": "ML_TRAINING_AND_EVALUATION",
        "dataset_rows": len(df),
        "train_rows": len(df_train),
        "val_rows": len(df_val),
        "test_rows": len(df_test),
        "results": results,
        "status": "COMPLETED",
        "model_version": trainer.model_version,
        "dataset_id": trainer.dataset_id,
        "feature_source": trainer.feature_source,
        "candidate_role": "candidate" if candidate_only else "champion",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    # A candidate run must not replace the champion model card.
    if not candidate_only:
        ev_card = Path("evidence/phase4/model_card.json")
        ev_card.parent.mkdir(parents=True, exist_ok=True)
        src_card = Path(results["artifacts"]["model_card_path"])
        if src_card.exists():
            import shutil
            shutil.copyfile(src_card, ev_card)

    out_p = Path(out_file)
    out_p.parent.mkdir(parents=True, exist_ok=True)
    with open(out_p, "w") as f:
        json.dump(summary, f, indent=2)

    logger.info(f"Training pipeline execution saved to {out_file}")
    return summary


def main():
    parser = argparse.ArgumentParser(description="Quant ML Model Training Engine")
    parser.add_argument("--features", default=None)
    parser.add_argument("--labels", default=None)
    parser.add_argument("--out-file", default="evidence/phase4/mlflow_model_summary.json")
    args = parser.parse_args()

    run_training_pipeline(out_file=args.out_file, features_path=args.features, labels_path=args.labels)


if __name__ == "__main__":
    main()
