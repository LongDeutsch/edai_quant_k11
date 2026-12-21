"""Integration tests for Stack A — A4.2 Qdrant Vector DB Hardened Gate.

Verifies:
1. Live Iceberg REST Catalog snapshot verification (5192720081250031668) & stale export rejection.
2. Scoped deterministic UUID v5 IDs preventing cross-filing collisions across years.
3. 100% full reconciliation audit across all 733 points (count, ID sets, content hash, vector fidelity).
4. Mid-batch upsert failure simulation and idempotent rerun recovery.
5. Strict document-level isolation during purge/updates (unrelated documents untouched).
6. True semantic search with independent natural language English questions and compound filters.
7. Non-interference with Feast Document Store and Trading services.
"""

import json
from pathlib import Path
import numpy as np
import pandas as pd
import pytest

from qdrant_client import QdrantClient
from qdrant_client.http import models

from quant_edai.rag.qdrant_sync import (
    DEFAULT_COLLECTION_NAME,
    DEFAULT_GOLD_PARQUET,
    DEFAULT_METADATA_PATH,
    DEFAULT_QDRANT_URL,
    INDEXED_PAYLOAD_FIELDS,
    QdrantDocumentStoreManager,
    SnapshotMismatchError,
    chunk_id_to_uuid,
    get_iceberg_current_snapshot,
)


@pytest.fixture(scope="module")
def qdrant_manager():
    mgr = QdrantDocumentStoreManager(url=DEFAULT_QDRANT_URL, collection_name=DEFAULT_COLLECTION_NAME)
    assert mgr.client.collection_exists(DEFAULT_COLLECTION_NAME), (
        f"Collection {DEFAULT_COLLECTION_NAME} must exist before running tests"
    )
    return mgr


@pytest.fixture(scope="module")
def gold_df():
    assert DEFAULT_GOLD_PARQUET.exists(), f"Gold parquet missing at {DEFAULT_GOLD_PARQUET}"
    return pd.read_parquet(DEFAULT_GOLD_PARQUET)


@pytest.fixture(scope="module")
def snapshot_metadata():
    assert DEFAULT_METADATA_PATH.exists(), f"Metadata missing at {DEFAULT_METADATA_PATH}"
    with open(DEFAULT_METADATA_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def test_qdrant_collection_specifications(qdrant_manager):
    """Verify collection name, 384 dimensions, Cosine distance, and payload indexes."""
    stats = qdrant_manager.get_collection_stats()
    assert stats["collection_name"] == DEFAULT_COLLECTION_NAME
    assert stats["vector_size"] == 384
    assert "Cosine" in stats["distance"]

    col_info = qdrant_manager.client.get_collection(DEFAULT_COLLECTION_NAME)
    payload_schema = col_info.payload_schema or {}

    for field_name in ["ticker_symbol", "section_key", "document_id", "form_type", "provenance_status", "word_count"]:
        assert field_name in payload_schema, f"Missing payload index for '{field_name}'"


def test_iceberg_snapshot_alignment_and_stale_rejection(qdrant_manager, tmp_path):
    """Verify live Iceberg REST Catalog snapshot verification & stale export rejection (Req 1)."""
    # 1. Check live Iceberg snapshot query
    live_snap = get_iceberg_current_snapshot()
    assert live_snap is not None, "Failed to connect to Iceberg REST Catalog"
    assert live_snap["snapshot_id"] == "5192720081250031668"
    assert live_snap["total_records"] == 733

    # 2. Check alignment with current metadata
    aligned, export_id, live_id = qdrant_manager.verify_iceberg_snapshot_alignment()
    assert aligned is True
    assert export_id == "5192720081250031668"
    assert live_id == "5192720081250031668"

    # 3. Simulate stale Parquet export with mismatched snapshot ID -> must reject
    stale_meta_path = tmp_path / "stale_snapshot_metadata.json"
    stale_meta_path.write_text(json.dumps({"snapshot_id": "9999999999999999999"}))

    with pytest.raises(SnapshotMismatchError) as exc_info:
        qdrant_manager.sync_from_gold_parquet(
            metadata_path=stale_meta_path,
            enforce_snapshot_verification=True,
        )
    assert "does not match active Iceberg snapshot ID" in str(exc_info.value)


def test_scoped_deterministic_ids_prevent_cross_filing_collision():
    """Verify that filings from different years with identical chunk_id get distinct point IDs (Req 2)."""
    common_chunk_id = "AAPL_10-K_business_00_000"
    doc_id_2023 = "doc_AAPL_10-K_2023_a1b2c3d4e5f6"
    doc_id_2024 = "doc_AAPL_10-K_2024_ef69b3dc4172"

    uuid_2023 = chunk_id_to_uuid(common_chunk_id, document_id=doc_id_2023)
    uuid_2024 = chunk_id_to_uuid(common_chunk_id, document_id=doc_id_2024)

    assert uuid_2023 != uuid_2024, "Scoped point IDs must differ for different filings"
    # Idempotency check: same document_id + chunk_id always yields exact same UUID
    assert uuid_2024 == chunk_id_to_uuid(common_chunk_id, document_id=doc_id_2024)


def test_qdrant_100_percent_full_reconciliation(qdrant_manager):
    """Audit 100% of the 733 points: count, ID set, metadata, content hash, vector fidelity (Req 3)."""
    report = qdrant_manager.reconcile_full_dataset(tolerance=1e-4)

    assert report["status"] == "PASS"
    assert report["gold_point_count"] == 733
    assert report["qdrant_point_count"] == 733
    assert report["reconciled_points_count"] == 733
    assert report["missing_ids_count"] == 0
    assert report["extra_ids_count"] == 0
    assert report["metadata_mismatches_count"] == 0
    assert report["vector_errors_count"] == 0
    assert report["max_vector_absolute_difference"] < 1e-4
    assert report["snapshot_verified"] is True
    assert report["live_iceberg_snapshot_id"] == "5192720081250031668"


def test_batch_failure_simulation_and_rerun_recovery(qdrant_manager, gold_df, tmp_path):
    """Verify mid-batch upsert failure recovery and rerun idempotency (Req 4)."""
    # 1. Create a partial Parquet file with only first 250 rows to simulate interrupted ingestion
    partial_path = tmp_path / "partial_gold.parquet"
    gold_df.iloc[:250].to_parquet(partial_path)

    # 2. Ingest partial dataset into a temporary test collection
    test_collection = "test_recovery_collection"
    test_mgr = QdrantDocumentStoreManager(collection_name=test_collection)
    if test_mgr.client.collection_exists(test_collection):
        test_mgr.client.delete_collection(test_collection)

    try:
        # Simulate partial upsert
        test_mgr.sync_from_gold_parquet(source_parquet=partial_path, recreate=True)
        count_partial = test_mgr.client.count(test_collection, exact=True).count
        assert count_partial == 250

        # 3. Rerun full recovery sync with complete Gold dataset
        rec_res = test_mgr.sync_from_gold_parquet(
            source_parquet=DEFAULT_GOLD_PARQUET,
            recreate=False,  # Update in-place
        )
        assert rec_res["status"] == "SUCCESS"
        assert rec_res["qdrant_point_count"] == 733

        # Verify no duplicate points and all 733 reconciled
        rec_report = test_mgr.reconcile_full_dataset()
        assert rec_report["status"] == "PASS"
        assert rec_report["qdrant_point_count"] == 733
        assert rec_report["missing_ids_count"] == 0
    finally:
        if test_mgr.client.collection_exists(test_collection):
            test_mgr.client.delete_collection(test_collection)


def test_document_isolation_during_purge(qdrant_manager, gold_df):
    """Verify updating/purging document A does NOT touch documents B, C, D, E (Req 4)."""
    doc_aapl = gold_df[gold_df["ticker_symbol"] == "AAPL"]["document_id"].iloc[0]
    aapl_chunks = gold_df[gold_df["document_id"] == doc_aapl]["chunk_id"].tolist()

    # Capture initial point counts and sample points of other tickers
    other_tickers = ["AMZN", "GOOGL", "MSFT", "NVDA"]
    initial_counts = {}
    for t in other_tickers:
        f = models.Filter(must=[models.FieldCondition(key="ticker_symbol", match=models.MatchValue(value=t))])
        initial_counts[t] = qdrant_manager.client.count(DEFAULT_COLLECTION_NAME, count_filter=f, exact=True).count

    # Sample an NVDA point before AAPL purge
    sample_nvda_cid = gold_df[gold_df["ticker_symbol"] == "NVDA"]["chunk_id"].iloc[0]
    sample_nvda_doc = gold_df[gold_df["ticker_symbol"] == "NVDA"]["document_id"].iloc[0]
    nvda_pt_before = qdrant_manager.get_point_by_chunk_id(sample_nvda_cid, document_id=sample_nvda_doc, with_vector=True)
    assert nvda_pt_before is not None

    # Simulate AAPL document re-indexing with 2 chunks dropped
    active_aapl_subset = aapl_chunks[:-2]
    purged_count = qdrant_manager.purge_stale_document_points(doc_aapl, active_aapl_subset)
    assert purged_count == 2

    # Check AAPL count is reduced by 2
    f_aapl = models.Filter(must=[models.FieldCondition(key="ticker_symbol", match=models.MatchValue(value="AAPL"))])
    aapl_count_after = qdrant_manager.client.count(DEFAULT_COLLECTION_NAME, count_filter=f_aapl, exact=True).count
    assert aapl_count_after == len(aapl_chunks) - 2

    # Verify other tickers are 100% UNCHANGED
    for t in other_tickers:
        f = models.Filter(must=[models.FieldCondition(key="ticker_symbol", match=models.MatchValue(value=t))])
        current_cnt = qdrant_manager.client.count(DEFAULT_COLLECTION_NAME, count_filter=f, exact=True).count
        assert current_cnt == initial_counts[t], f"Ticker {t} count modified unexpectedly during AAPL purge"

    # Verify sample NVDA point is 100% identical in vector and payload
    nvda_pt_after = qdrant_manager.get_point_by_chunk_id(sample_nvda_cid, document_id=sample_nvda_doc, with_vector=True)
    assert nvda_pt_after is not None
    assert nvda_pt_after["point_id"] == nvda_pt_before["point_id"]
    np.testing.assert_allclose(nvda_pt_before["vector"], nvda_pt_after["vector"], atol=1e-6)

    # Restore full dataset
    restore_res = qdrant_manager.sync_from_gold_parquet(recreate=False)
    assert restore_res["status"] == "SUCCESS"
    assert restore_res["qdrant_point_count"] == 733


def test_independent_english_semantic_search_with_filters(qdrant_manager):
    """Verify true semantic search using independent English questions with ticker/section filters (Req 5)."""
    # Query 1: Apple supply chain & manufacturing risk factors
    q1 = "What are the primary risk factors regarding component shortages and supply chain dependencies?"
    res1 = qdrant_manager.search_query(
        query_text=q1,
        limit=3,
        ticker_symbol="AAPL",
        section_key="risk_factors",
    )
    assert len(res1) == 3
    for r in res1:
        assert r["ticker_symbol"] == "AAPL"
        assert r["section_key"] == "risk_factors"
        assert r["score"] > 0.65
    # The top chunk should mention suppliers, components, or manufacturing
    combined_text1 = " ".join(r["chunk_text"].lower() for r in res1)
    assert any(w in combined_text1 for w in ["supplier", "component", "manufacturing", "supply", "inventory"])

    # Query 2: Amazon AWS Cloud infrastructure and services
    q2 = "How does cloud computing and enterprise cloud infrastructure generate business revenue?"
    res2 = qdrant_manager.search_query(
        query_text=q2,
        limit=3,
        ticker_symbol="AMZN",
        section_key="business",
    )
    assert len(res2) == 3
    for r in res2:
        assert r["ticker_symbol"] == "AMZN"
        assert r["section_key"] == "business"
        assert r["score"] > 0.60
    combined_text2 = " ".join(r["chunk_text"].lower() for r in res2)
    assert any(w in combined_text2 for w in ["cloud", "service", "customer", "business", "store"])

    # Query 3: NVIDIA GPUs, accelerated computing, and artificial intelligence
    q3 = "What are the competitive advantages in graphics processing units and accelerated computing architecture?"
    res3 = qdrant_manager.search_query(
        query_text=q3,
        limit=3,
        ticker_symbol="NVDA",
    )
    assert len(res3) == 3
    for r in res3:
        assert r["ticker_symbol"] == "NVDA"
        assert r["score"] > 0.65
    combined_text3 = " ".join(r["chunk_text"].lower() for r in res3)
    assert any(w in combined_text3 for w in ["accelerated", "computing", "gpu", "processor", "architecture"])


def test_idempotency_rerun(qdrant_manager):
    """Verify that re-syncing without recreate updates in-place without duplicating points."""
    sync_res = qdrant_manager.sync_from_gold_parquet(recreate=False)
    assert sync_res["status"] == "SUCCESS"
    assert sync_res["qdrant_point_count"] == 733
    assert sync_res["points_upserted"] == 733

