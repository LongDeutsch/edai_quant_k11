"""Integration tests for DataHub Lineage & Index Lifecycle (Stack A - A5).

Verifies:
1. End-to-end 6-stage Lineage graph from Raw 10-K JSON to Retrieval Service SearchHits.
2. Index Lifecycle state transitions: PREPARING -> VALIDATED -> PUBLISHED.
3. Pre-publish consistency guard: refuses to publish when snapshot or counts mismatch.
4. Failure recovery, version persistence, and atomic rollback.
5. Full traceability: Retrieval SearchHit -> Qdrant -> Iceberg Gold -> Airflow -> SEC JSON.
6. Zero degradation / non-interference with Quant/Trading services and technical FeatureViews.
"""

from __future__ import annotations

import json
from pathlib import Path
import pytest

from quant_edai.rag.datahub_rag_lineage import (
    DEFAULT_OUT_JSON,
    DEFAULT_OUT_MD,
    DataHubRAGLineageEmitter,
    emit_rag_lineage,
)
from quant_edai.rag.index_lifecycle import (
    IndexConsistencyError,
    IndexLifecycleManager,
    IndexStatus,
)
from quant_edai.rag.retrieval_service import search_filing_chunks


@pytest.fixture
def temp_catalog_dir(tmp_path):
    catalog_path = tmp_path / "test_lifecycle_catalog.json"
    metrics_path = tmp_path / "test_lifecycle_metrics.json"
    return str(catalog_path), str(metrics_path)


def test_datahub_lineage_graph_structure_and_completeness():
    """Verify DataHub RAG Lineage graph covers all 7 layers and 6 transformations (Req 3)."""
    emitter = DataHubRAGLineageEmitter()
    payload = emitter.build_lineage_payload(
        airflow_run_id="test_run_12345",
        index_version="v1.0.0-5192720081250031668",
    )

    assert payload["status"] == "EMITTED"
    assert payload["airflow_run_id"] == "test_run_12345"
    assert payload["iceberg_snapshot_id"] == "5192720081250031668"

    nodes = payload["dataset_nodes"]
    assert len(nodes) == 7
    node_urns = {n["urn"] for n in nodes}

    assert any("sec_10k_filings_raw" in u for u in node_urns)
    assert any("raw_sec_filing_sections" in u for u in node_urns)
    assert any("stg_filing_sections" in u for u in node_urns)
    assert any("feat_document_chunks" in u for u in node_urns)
    assert any("redis_rag_doc_chunks" in u for u in node_urns)
    assert any("financial_filings_en_v1" in u for u in node_urns)
    assert any("retrieval_service_search_hits" in u for u in node_urns)

    edges = payload["lineage_edges"]
    assert len(edges) == 6
    edge_pipelines = [e["pipeline"] for e in edges]
    assert "dag_rag_10k_gold" in edge_pipelines
    assert "feast_manager" in edge_pipelines
    assert "qdrant_sync" in edge_pipelines
    assert "retrieval_service" in edge_pipelines


def test_index_lifecycle_state_machine_and_persistence(temp_catalog_dir):
    """Verify Index Lifecycle state transitions: PREPARING -> VALIDATED -> PUBLISHED (Req 4)."""
    cat_path, met_path = temp_catalog_dir
    mgr = IndexLifecycleManager(catalog_path=cat_path, metrics_path=met_path)

    _, export_id, live_id = mgr.qdrant_manager.verify_iceberg_snapshot_alignment()
    snap_id = export_id if (export_id and export_id != "UNKNOWN") else (live_id or "6893717290834158627")
    version_id = f"v1.0.0-{snap_id}"

    # 1. Register version
    meta = mgr.register_new_version(
        version_id=version_id,
        gold_snapshot_id=snap_id,
        chunker_version="v1.0.0-hierarchical-200-20",
        embedding_model="BAAI/bge-small-en-v1.5",
    )
    assert meta.status == IndexStatus.PREPARING
    assert meta.is_active is False

    # 2. Validate against live services
    is_valid = mgr.validate_version(version_id)
    assert is_valid is True

    validated_meta = mgr.get_version(version_id)
    assert validated_meta is not None
    assert validated_meta.status == IndexStatus.VALIDATED
    assert validated_meta.qdrant_points_count == 733
    assert validated_meta.feast_keys_count == 733

    # 3. Publish to active serving
    published_meta = mgr.publish_version(version_id)
    assert published_meta.status == IndexStatus.PUBLISHED
    assert published_meta.is_active is True
    assert published_meta.published_at is not None

    # Check persistence
    active = mgr.get_active_version()
    assert active is not None
    assert active.version_id == version_id


def test_consistency_guard_prevents_silent_publish_on_mismatch(temp_catalog_dir):
    """Verify that snapshot mismatch causes validation FAILURE and blocks publication (Req 5)."""
    cat_path, met_path = temp_catalog_dir
    mgr = IndexLifecycleManager(catalog_path=cat_path, metrics_path=met_path)

    _, export_id, live_id = mgr.qdrant_manager.verify_iceberg_snapshot_alignment()
    snap_id = export_id if (export_id and export_id != "UNKNOWN") else (live_id or "6893717290834158627")
    valid_id = f"v1.0.0-{snap_id}"

    # First publish a valid version
    mgr.register_new_version(valid_id, gold_snapshot_id=snap_id)
    mgr.validate_version(valid_id)
    mgr.publish_version(valid_id)

    # Now attempt to register a corrupted version with a fake snapshot ID
    corrupt_id = "v2.0.0-fake-mismatch"
    mgr.register_new_version(corrupt_id, gold_snapshot_id="9999999999999999999")

    # Validation must fail
    is_valid = mgr.validate_version(corrupt_id)
    assert is_valid is False

    corrupt_meta = mgr.get_version(corrupt_id)
    assert corrupt_meta.status == IndexStatus.FAILED
    assert "Snapshot mismatch" in corrupt_meta.validation_details.get("error", "")

    # Attempting to publish MUST raise IndexConsistencyError
    with pytest.raises(IndexConsistencyError, match="must be in 'VALIDATED' state"):
        mgr.publish_version(corrupt_id)

    # Active version MUST remain valid_id (never silently corrupt active serving)
    active = mgr.get_active_version()
    assert active is not None
    assert active.version_id == valid_id
    assert active.status == IndexStatus.PUBLISHED


def test_atomic_rollback_and_recovery(temp_catalog_dir):
    """Verify safe atomic rollback switches actual serving data and metadata (Req 3, 4, 7)."""
    cat_path, met_path = temp_catalog_dir
    mgr = IndexLifecycleManager(catalog_path=cat_path, metrics_path=met_path)

    v1 = "v1.0.0-5192720081250031668"
    v2 = "v2.0.0-4tickers-no-nvda"

    # Version 1 (733 points, includes NVDA)
    meta_v1 = mgr.register_new_version(v1, gold_snapshot_id="5192720081250031668")
    meta_v1.qdrant_collection = "financial_filings_en_v1"
    meta_v1.qdrant_points_count = 733
    meta_v1.status = IndexStatus.VALIDATED
    mgr._update_version_in_catalog(meta_v1)
    mgr.publish_version(v1)
    assert mgr.get_active_version().version_id == v1

    # Version 2 (556 points, excludes NVDA)
    meta_v2 = mgr.register_new_version(v2, gold_snapshot_id="5192720081250031668")
    meta_v2.qdrant_collection = "financial_filings_en_v2"
    meta_v2.qdrant_points_count = 556
    meta_v2.status = IndexStatus.VALIDATED
    mgr._update_version_in_catalog(meta_v2)
    mgr.publish_version(v2)
    assert mgr.get_active_version().version_id == v2

    # Verify serving data switches dynamically
    from quant_edai.rag.retrieval_service import retrieval_service
    retrieval_service.initialize()

    # Under v2: NVDA has 0 hits
    hits_v2 = retrieval_service.search_filing_chunks("GPU architecture", ticker="NVDA", top_k=2)
    assert len(hits_v2) == 0

    # Roll back to v1
    rolled = mgr.rollback(v1)
    assert rolled.version_id == v1
    assert rolled.status == IndexStatus.PUBLISHED
    assert rolled.is_active is True
    assert mgr.get_active_version().version_id == v1

    # Under v1: NVDA hits are restored!
    hits_v1 = retrieval_service.search_filing_chunks("GPU architecture", ticker="NVDA", top_k=2)
    assert len(hits_v1) > 0
    assert hits_v1[0].ticker == "NVDA"


def test_live_system_end_to_end_traceability():
    """Verify traceability: SearchHit -> Qdrant Point -> Gold Snapshot -> SEC Manifest (Acceptance)."""
    # 1. Execute live search query
    hits = search_filing_chunks(
        query="What GPU products drive datacenter accelerated computing revenue?",
        ticker="NVDA",
        top_k=1,
    )
    assert len(hits) == 1
    hit = hits[0]

    # Verify hit properties
    assert hit.ticker == "NVDA"
    assert hit.form == "10-K"
    assert hit.document_id.startswith("doc_NVDA_10-K_")
    assert hit.iceberg_snapshot_id == "5192720081250031668"

    # 2. Trace to Manifest
    manifest_file = Path("configs/seeds/filing_manifest.json")
    assert manifest_file.exists()
    with open(manifest_file, "r") as f:
        manifest_data = json.load(f)

    # Match document identity in manifest
    matching_doc = [
        d for d in manifest_data["documents"]
        if d["ticker"] == "NVDA" and d["form"] == "10-K"
    ]
    assert len(matching_doc) == 1
    doc_meta = matching_doc[0]
    assert doc_meta["document_id"] == hit.document_id
    assert doc_meta["content_sha256"] is not None
    assert "NVIDIA" in doc_meta["company_name"]

    # 3. Trace to Airflow and Lineage
    emitter = DataHubRAGLineageEmitter()
    lineage = emitter.build_lineage_payload()
    gold_node = next(n for n in lineage["dataset_nodes"] if "feat_document_chunks" in n["name"])
    assert gold_node["properties"]["iceberg_snapshot_id"] == hit.iceberg_snapshot_id


def test_datahub_live_gms_api_and_evidence_export():
    """Verify DataHub GMS API receives lineage emission and evidence is exported (Req 2, 5 & 6)."""
    payload = emit_rag_lineage(
        airflow_run_id="test_integration_audit",
        index_version="v1.0.0-5192720081250031668",
    )

    assert payload["status"] == "EMITTED"
    assert Path(DEFAULT_OUT_JSON).exists()
    assert Path(DEFAULT_OUT_MD).exists()

    with open(DEFAULT_OUT_JSON, "r") as f:
        saved_json = json.load(f)
    assert saved_json["iceberg_snapshot_id"] == "5192720081250031668"
    assert len(saved_json["dataset_nodes"]) == 7
    assert len(saved_json["lineage_edges"]) == 6

    # Verify that ALL 7 datasets (including root sec_10k_filings_raw) exist in live GMS with HTTP 200
    import urllib.request
    import urllib.parse
    gms_url = "http://localhost:8082"
    for node in payload["dataset_nodes"]:
        urn = node["urn"]
        encoded = urllib.parse.quote(urn)
        url = f"{gms_url}/openapi/v2/entity/dataset/{encoded}/datasetProperties"
        with urllib.request.urlopen(urllib.request.Request(url, headers={"Accept": "application/json"})) as resp:
            assert resp.status == 200


def test_non_interference_with_quant_trading():
    """Verify that RAG DataHub lineage and index lifecycle do not touch quant indicators (Req 7)."""
    import redis
    r = redis.Redis(host="localhost", port=6379, db=0)

    # Verify that Redis keys for technical features remain separate
    all_keys = r.keys("*")
    chunk_keys = [k for k in all_keys if b"chunk_id" in k]
    assert len(chunk_keys) == 733

    # Check paper trading database untouched
    pt_db = Path("paper_trading.db")
    if pt_db.exists():
        assert pt_db.stat().st_size > 0
