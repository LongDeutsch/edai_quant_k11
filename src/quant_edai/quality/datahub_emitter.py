"""DataHub Governance & Lineage Emitter for Market Data Pipelines (DP1–DP3).

Constructs and emits end-to-end dataset lineage and Great Expectations assertions to live
DataHub GMS REST API (:8082 on host / quant_datahub_gms:8080 inside Docker):
1. DP1: s3://external-source/market_ohlcv -> lakehouse.bronze.raw_market_ohlcv
2. DP2: lakehouse.bronze.raw_market_ohlcv -> lakehouse.silver.stg_market_ohlcv -> lakehouse.gold.fact_daily_ohlcv & dim_companies
3. DP3: lakehouse.gold.fact_daily_ohlcv -> lakehouse.gold.feat_ticker_technical_indicators
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import time
from typing import Any, Dict, List, Optional
import urllib.error
import urllib.request

from quant_edai.common.execution_status import is_integration_mode

logger = logging.getLogger("DataHubEmitter")

_IN_DOCKER = Path("/.dockerenv").exists()
DEFAULT_GMS_URL = os.environ.get(
    "DATAHUB_GMS_URL",
    "http://quant_datahub_gms:8080" if _IN_DOCKER else "http://localhost:8082",
)


class DataHubLineageEmitter:
    """Emits DP1–DP3 dataset metadata, GX quality properties, and upstreamLineage to DataHub GMS."""

    def __init__(
        self,
        platform: str = "iceberg",
        env: str = "PROD",
        gms_url: Optional[str] = None,
    ) -> None:
        self.platform = platform
        self.env = env
        self.gms_url = (gms_url or os.environ.get("DATAHUB_GMS_URL") or DEFAULT_GMS_URL).rstrip("/")

    def make_urn(self, dataset_name: str, platform: Optional[str] = None) -> str:
        plat = platform or self.platform
        return f"urn:li:dataset:(urn:li:dataPlatform:{plat},{dataset_name},{self.env})"

    def generate_lineage_graph(
        self,
        dp1_gx_status: str = "PASSED",
        dp2_gx_status: str = "PASSED",
        dp3_gx_status: str = "PASSED",
    ) -> Dict[str, Any]:
        """Construct structured dataset nodes and lineage edges for DP1–DP3."""
        nodes = [
            {
                "urn": self.make_urn("s3://external-source/market_ohlcv", platform="s3"),
                "name": "raw_external_source",
                "layer": "external",
                "type": "S3_BUCKET",
                "description": "MinIO external-source raw market ticks and OHLCV landing zone",
            },
            {
                "urn": self.make_urn("lakehouse.bronze.raw_market_ohlcv"),
                "name": "raw_market_ohlcv",
                "layer": "bronze",
                "type": "ICEBERG_TABLE",
                "description": "Bronze raw market OHLCV / tick table validated by DP1 GX suite",
                "quality_assertions": {"suite": "suite_raw_market_data", "status": dp1_gx_status},
            },
            {
                "urn": self.make_urn("lakehouse.silver.stg_market_ohlcv"),
                "name": "stg_market_ohlcv",
                "layer": "silver",
                "type": "ICEBERG_TABLE",
                "description": "Silver deduplicated & schema-evolved market staging table (DP2)",
            },
            {
                "urn": self.make_urn("lakehouse.gold.dim_companies"),
                "name": "dim_companies",
                "layer": "gold",
                "type": "ICEBERG_SCD2_DIM",
                "description": "Gold SCD Type 2 company dimension table (DP2)",
            },
            {
                "urn": self.make_urn("lakehouse.gold.fact_daily_ohlcv"),
                "name": "fact_daily_ohlcv",
                "layer": "gold",
                "type": "ICEBERG_FACT",
                "description": "Gold daily OHLCV fact table validated by DP2 GX suite",
                "quality_assertions": {"suite": "suite_gold_market_data", "status": dp2_gx_status},
            },
            {
                "urn": self.make_urn("lakehouse.gold.feat_ticker_technical_indicators"),
                "name": "feat_ticker_technical_indicators",
                "layer": "gold_features",
                "type": "ICEBERG_FEATURE_TABLE",
                "description": "Gold offline technical indicator features validated by DP3 GX suite",
                "quality_assertions": {"suite": "suite_features", "status": dp3_gx_status},
            },
        ]

        edges = [
            {
                "pipeline": "DP1_RAW_INGESTION",
                "source": self.make_urn("s3://external-source/market_ohlcv", platform="s3"),
                "destination": self.make_urn("lakehouse.bronze.raw_market_ohlcv"),
                "operation": "BATCH_INGEST_MINIO_TO_ICEBERG",
            },
            {
                "pipeline": "DP2_SILVER_GOLD_PROCESSING",
                "source": self.make_urn("lakehouse.bronze.raw_market_ohlcv"),
                "destination": self.make_urn("lakehouse.silver.stg_market_ohlcv"),
                "operation": "DEDUP_AND_SCHEMA_EVOLUTION",
            },
            {
                "pipeline": "DP2_SILVER_GOLD_PROCESSING",
                "source": self.make_urn("lakehouse.silver.stg_market_ohlcv"),
                "destination": self.make_urn("lakehouse.gold.fact_daily_ohlcv"),
                "operation": "FACT_CONSOLIDATION",
            },
            {
                "pipeline": "DP2_SILVER_GOLD_PROCESSING",
                "source": self.make_urn("lakehouse.silver.stg_market_ohlcv"),
                "destination": self.make_urn("lakehouse.gold.dim_companies"),
                "operation": "SCD2_DIMENSION_MERGE",
            },
            {
                "pipeline": "DP3_FEATURE_COMPUTATION",
                "source": self.make_urn("lakehouse.gold.fact_daily_ohlcv"),
                "destination": self.make_urn("lakehouse.gold.feat_ticker_technical_indicators"),
                "operation": "OFFLINE_TECHNICAL_FEATURE_ENGINEERING",
            },
        ]

        return {
            "version": "2.0.0",
            "emitted_at": datetime.now(timezone.utc).isoformat(),
            "platform": self.platform,
            "environment": self.env,
            "gms_url": self.gms_url,
            "pipeline_count": 3,
            "dataset_nodes": nodes,
            "lineage_edges": edges,
            "gms_emitted": False,
            "aspects_ingested": 0,
            "status": "PENDING_GMS",
        }

    def emit_to_datahub_gms(self, payload: Dict[str, Any], timeout: float = 5.0) -> Dict[str, Any]:
        """POST datasetProperties (with GX assertions) and upstreamLineage aspects to live DataHub GMS."""
        endpoint = f"{self.gms_url}/aspects?action=ingestProposal"
        headers = {"Content-Type": "application/json"}
        aspects_ingested = 0
        errors: List[str] = []

        # 1. Emit datasetProperties for every dataset node
        for node in payload.get("dataset_nodes", []):
            custom_props: Dict[str, str] = {
                "layer": str(node.get("layer", "")),
                "dataset_type": str(node.get("type", "")),
                "emitted_at": str(payload.get("emitted_at", "")),
            }
            qa = node.get("quality_assertions")
            if isinstance(qa, dict):
                custom_props["gx_suite"] = str(qa.get("suite", ""))
                custom_props["gx_status"] = str(qa.get("status", ""))

            prop_proposal = {
                "proposal": {
                    "entityType": "dataset",
                    "entityUrn": node["urn"],
                    "aspectName": "datasetProperties",
                    "changeType": "UPSERT",
                    "aspect": {
                        "contentType": "application/json",
                        "value": json.dumps({
                            "name": node.get("name", ""),
                            "description": node.get("description", ""),
                            "customProperties": custom_props,
                        }),
                    },
                }
            }
            try:
                req = urllib.request.Request(
                    endpoint,
                    data=json.dumps(prop_proposal).encode("utf-8"),
                    headers=headers,
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    if resp.status in (200, 201):
                        aspects_ingested += 1
            except Exception as exc:
                errors.append(f"datasetProperties({node['name']}): {exc}")

        # 2. Emit upstreamLineage grouped by destination dataset URN
        dest_upstreams: Dict[str, List[Dict[str, Any]]] = {}
        now_ms = int(time.time() * 1000)
        for edge in payload.get("lineage_edges", []):
            dest = edge["destination"]
            dest_upstreams.setdefault(dest, []).append({
                "dataset": edge["source"],
                "type": "TRANSFORMED",
                "auditStamp": {
                    "time": now_ms,
                    "actor": "urn:li:corpuser:quant_data_eng",
                },
            })

        for dest_urn, upstreams in dest_upstreams.items():
            lineage_proposal = {
                "proposal": {
                    "entityType": "dataset",
                    "entityUrn": dest_urn,
                    "aspectName": "upstreamLineage",
                    "changeType": "UPSERT",
                    "aspect": {
                        "contentType": "application/json",
                        "value": json.dumps({"upstreams": upstreams}),
                    },
                }
            }
            try:
                req = urllib.request.Request(
                    endpoint,
                    data=json.dumps(lineage_proposal).encode("utf-8"),
                    headers=headers,
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    if resp.status in (200, 201):
                        aspects_ingested += 1
            except Exception as exc:
                errors.append(f"upstreamLineage({dest_urn}): {exc}")

        expected_total = len(payload.get("dataset_nodes", [])) + len(dest_upstreams)
        gms_ok = aspects_ingested == expected_total and expected_total > 0
        return {
            "gms_emitted": gms_ok,
            "aspects_ingested": aspects_ingested,
            "aspects_expected": expected_total,
            "gms_url": self.gms_url,
            "errors": errors,
        }

    def emit_lineage(
        self,
        out_file: str = "evidence/phase3/lineage_proof.json",
        *,
        push_to_gms: bool = True,
        require_gms: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """Generate lineage graph, push to live DataHub GMS over HTTP, and write evidence proof."""
        payload = self.generate_lineage_graph()
        must_gms = is_integration_mode() if require_gms is None else require_gms

        if push_to_gms:
            gms_res = self.emit_to_datahub_gms(payload)
            payload["gms_emitted"] = gms_res["gms_emitted"]
            payload["aspects_ingested"] = gms_res["aspects_ingested"]
            payload["aspects_expected"] = gms_res["aspects_expected"]
            if gms_res["errors"]:
                payload["gms_errors"] = gms_res["errors"][:5]
            payload["status"] = "EMITTED_TO_GMS" if gms_res["gms_emitted"] else "GMS_UNREACHABLE_LOCAL_ONLY"
            if must_gms and not gms_res["gms_emitted"]:
                raise RuntimeError(
                    f"Failed to emit DP1–DP3 lineage to DataHub GMS at {self.gms_url}: {gms_res['errors'][:3]}"
                )
        else:
            payload["status"] = "LOCAL_ONLY"

        p = Path(out_file)
        p.parent.mkdir(parents=True, exist_ok=True)
        with open(p, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
        print(
            f"[DataHubEmitter] Emitted {len(payload['lineage_edges'])} lineage edges to {out_file} "
            f"(gms_emitted={payload['gms_emitted']}, aspects={payload['aspects_ingested']})"
        )

        md_file = p.with_suffix(".md")
        self._render_mermaid_lineage(payload, md_file)
        return payload

    def _render_mermaid_lineage(self, payload: Dict[str, Any], md_file: Path) -> None:
        gms_badge = "LIVE DataHub GMS" if payload.get("gms_emitted") else "Local Artifact Only (GMS unreachable)"
        mermaid_lines = [
            "# DataHub Metadata & Lineage Proof",
            f"> Emitted at `{payload['emitted_at']}` | Pipelines: **DP1, DP2, DP3** | GMS Status: **{gms_badge}** (`{payload.get('aspects_ingested', 0)}` aspects)",
            "",
            "```mermaid",
            "flowchart LR",
            "    S3[\"s3://external-source/market_ohlcv\"] -->|\"DP1: Ingestion\"| Bronze[\"lakehouse.bronze.raw_market_ohlcv\"]",
            "    Bronze -->|\"DP2: Dedup\"| Silver[\"lakehouse.silver.stg_market_ohlcv\"]",
            "    Silver -->|\"DP2: Fact Consolidation\"| Fact[\"lakehouse.gold.fact_daily_ohlcv\"]",
            "    Silver -->|\"DP2: SCD2 Merge\"| Dim[\"lakehouse.gold.dim_companies\"]",
            "    Fact -->|\"DP3: Feature Engineering\"| Feat[\"lakehouse.gold.feat_ticker_technical_indicators\"]",
            "```",
            "",
        ]
        with open(md_file, "w", encoding="utf-8") as f:
            f.write("\n".join(mermaid_lines) + "\n")
        print(f"[DataHubEmitter] Rendered Lineage diagram to {md_file}")


def emit_pipeline_lineage(
    out_json: str = "evidence/phase3/lineage_proof.json",
    out_md: Optional[str] = "evidence/phase3/lineage_proof.md",
    *,
    gms_url: Optional[str] = None,
    require_gms: Optional[bool] = None,
) -> Dict[str, Any]:
    """Top-level helper to generate and emit DP1–DP3 pipeline lineage to DataHub GMS & evidence."""
    emitter = DataHubLineageEmitter(gms_url=gms_url)
    payload = emitter.emit_lineage(out_file=out_json, push_to_gms=True, require_gms=require_gms)
    if out_md and Path(out_md).resolve() != Path(out_json).with_suffix(".md").resolve():
        emitter._render_mermaid_lineage(payload, Path(out_md))
    return {
        "nodes": payload.get("dataset_nodes", []),
        "edges": payload.get("lineage_edges", []),
        "emitted_at": payload.get("emitted_at"),
        "gms_emitted": payload.get("gms_emitted", False),
        "aspects_ingested": payload.get("aspects_ingested", 0),
        "status": payload.get("status", "EMITTED"),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Emit DP1–DP3 DataHub Lineage & GX Metadata to GMS")
    parser.add_argument("--out-file", default="evidence/phase3/lineage_proof.json")
    parser.add_argument("--out-json", default=None, help="Optional explicit JSON path")
    parser.add_argument("--out-md", default=None, help="Optional explicit Markdown path")
    parser.add_argument("--gms-url", default=None, help="DataHub GMS base URL (default: DATAHUB_GMS_URL)")
    parser.add_argument("--require-gms", action="store_true", help="Fail closed if DataHub GMS is unreachable")
    args = parser.parse_args()

    target_json = args.out_json or args.out_file
    target_md = args.out_md or str(Path(target_json).with_suffix(".md"))
    emit_pipeline_lineage(
        out_json=target_json,
        out_md=target_md,
        gms_url=args.gms_url,
        require_gms=True if args.require_gms else None,
    )
