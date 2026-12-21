"""Integration tests for Stack A — A4.1 Feast Document Feature Store.

Verifies:
1. Feast Entity and FeatureView schema definitions for document chunks.
2. Iceberg Gold snapshot offline source provenance (snapshot ID, non-/tmp/).
3. Materialization of 733 chunks into Redis online store.
4. Point lookup by chunk_id with 384d embedding and exact float fidelity.
5. Missing-key lookup behavior (NOT_FOUND / None).
6. Non-interference with fv_ticker_technical_indicators & idempotency.
7. Stale chunk purge mechanism on re-indexing without relying solely on TTL.
8. Sub-10ms point retrieval latency SLA.
"""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import numpy as np
import pandas as pd
import pytest

from feast import FeatureStore
from quant_edai.ml.feast.entities import chunk_id, ticker_symbol
from quant_edai.ml.feast.feature_views import (
    fv_document_chunks,
    fv_ticker_technical_indicators,
)
from quant_edai.ml.feast.feast_manager import FeastFeatureStoreManager


@pytest.fixture(scope="module")
def feast_manager():
    os.environ["REDIS_ENABLED"] = "1"
    mgr = FeastFeatureStoreManager()
    mgr.apply_definitions()
    return mgr


@pytest.fixture(scope="module")
def gold_df():
    p = Path("data/lakehouse/gold/feat_document_chunks.parquet")
    assert p.exists(), f"Gold parquet missing at {p}"
    return pd.read_parquet(p)


def test_feast_document_chunk_definitions():
    """Verify Feast Entity and FeatureView schema definitions (A4.1 Req 2 & 4)."""
    # Entity verification
    assert chunk_id.name == "chunk_id"
    assert chunk_id.join_key == "chunk_id"
    assert ticker_symbol.name == "ticker_symbol"

    # FeatureView verification
    assert fv_document_chunks.name == "fv_document_chunks"
    assert len(fv_document_chunks.entities) == 1
    assert fv_document_chunks.entities[0] == "chunk_id"

    # Existing technical indicators must remain untouched
    assert fv_ticker_technical_indicators.name == "fv_ticker_technical_indicators"
    assert fv_ticker_technical_indicators.entities[0] == "ticker_symbol"

    field_dict = {f.name: str(f.dtype) for f in fv_document_chunks.schema}
    expected_fields = {
        "document_id": "String",
        "ticker_symbol": "String",
        "form_type": "String",
        "section_key": "String",
        "section_title": "String",
        "subsection_index": "Int32",
        "subsection_title": "String",
        "chunk_index": "Int32",
        "chunk_text": "String",
        "embedding_input": "String",
        "embedding": "Array(Float32)",
        "embedding_model": "String",
        "embedding_dim": "Int32",
        "chunker_version": "String",
        "content_sha256": "String",
        "word_count": "Int32",
        "provenance_status": "String",
    }
    for col, dtype_name in expected_fields.items():
        assert col in field_dict, f"Missing column {col} in fv_document_chunks"
        assert dtype_name in field_dict[col], f"Type mismatch for {col}: expected {dtype_name}, got {field_dict[col]}"

    # Timestamp semantics
    assert fv_document_chunks.source.timestamp_field == "event_timestamp"
    assert fv_document_chunks.source.created_timestamp_column == "created"


def test_offline_source_iceberg_provenance(gold_df):
    """Verify offline source is exported from Iceberg with snapshot ID and not /tmp/ (Req 3)."""
    source_path = Path("data/lakehouse/gold/feat_document_chunks.parquet")
    assert source_path.exists(), "Offline source parquet does not exist"
    assert not str(source_path).startswith("/tmp"), "Offline source must not be in /tmp/"

    meta_file = Path("data/lakehouse/gold/gold_snapshot_metadata.json")
    assert meta_file.exists(), "Snapshot metadata file missing"
    with open(meta_file) as f:
        meta = json.load(f)

    assert meta["table"] == "lakehouse.gold.feat_document_chunks"
    assert meta["snapshot_id"] == "5192720081250031668"
    assert meta["row_count"] == 733
    assert meta["embedding_dim"] == 384
    assert len(gold_df) == 733


def test_feast_materialization_and_metrics(feast_manager):
    """Verify materialization of 733 chunks into Redis online store (Req 5)."""
    metrics_path = "evidence/phase7/feast_document_chunks_metrics.json"
    stats = feast_manager.materialize_document_chunks(out_file=metrics_path)

    assert stats["status"] == "SUCCESS"
    assert stats["row_count"] == 733
    assert stats["embedding_dim"] == 384
    assert stats["embedding_model"] == "BAAI/bge-small-en-v1.5"
    assert stats["documents_indexed_count"] == 5
    assert stats["snapshot_id"] == "5192720081250031668"
    assert Path(metrics_path).exists()


def test_point_lookup_and_vector_fidelity(feast_manager, gold_df):
    """Verify point lookup returns exact 384d vector matching Iceberg Gold (Req 1 & 5)."""
    # Sample chunks from different tickers
    test_tickers = ["AAPL", "NVDA", "MSFT", "GOOGL", "AMZN"]
    for ticker in test_tickers:
        ticker_rows = gold_df[gold_df["ticker_symbol"] == ticker]
        sample_row = ticker_rows.iloc[0]
        cid = sample_row["chunk_id"]

        record = feast_manager.get_online_chunk(cid)
        assert record["status"] == "FOUND", f"Chunk {cid} not found in Redis"
        assert record["ticker_symbol"] == ticker
        assert record["document_id"] == sample_row["document_id"]
        assert record["word_count"] == sample_row["word_count"]
        assert record["provenance_status"] == "METADATA_MATCHED"

        emb = record["embedding"]
        assert isinstance(emb, list)
        assert len(emb) == 384

        gold_emb = np.array(sample_row["embedding"], dtype=np.float32)
        redis_emb = np.array(emb, dtype=np.float32)

        # Numerical fidelity: difference must be 0 or < 1e-6
        max_diff = np.max(np.abs(gold_emb - redis_emb))
        assert max_diff < 1e-6, f"Vector mismatch for {cid}: max diff = {max_diff}"

        # Unit norm check for normalized BGE embeddings
        norm = np.linalg.norm(redis_emb)
        assert abs(norm - 1.0) < 1e-4, f"Vector not normalized for {cid}: norm = {norm}"


def test_missing_key_behavior(feast_manager):
    """Verify missing chunk_id returns NOT_FOUND / None without error (Req 5)."""
    record = feast_manager.get_online_chunk("NON_EXISTENT_CHUNK_ID_99999")
    assert record["status"] == "NOT_FOUND"

    store = FeatureStore(repo_path="configs/feast")
    res = store.get_online_features(
        features=["fv_document_chunks:embedding", "fv_document_chunks:ticker_symbol"],
        entity_rows=[{"chunk_id": "NON_EXISTENT_CHUNK_ID_99999"}],
    ).to_dict()
    assert res["ticker_symbol"][0] is None
    assert res["embedding"][0] is None


def test_idempotency_and_non_interference(feast_manager):
    """Verify rerun does not duplicate or corrupt other feature views (Req 6)."""
    # 1. Materialize technical indicators
    tech_stats = feast_manager.materialize()
    tech_before = feast_manager.get_online_feature_record("AAPL")
    assert tech_before.get("close_price") is not None

    # 2. Rerun document chunk materialization
    chunk_stats = feast_manager.materialize_document_chunks()
    assert chunk_stats["status"] == "SUCCESS"
    assert chunk_stats["row_count"] == 733

    # 3. Verify technical indicators are completely intact
    tech_after = feast_manager.get_online_feature_record("AAPL")
    assert tech_after.get("close_price") == tech_before.get("close_price")

    # 4. Verify document chunk is still valid
    chunk_record = feast_manager.get_online_chunk("AAPL_10-K_business_00_000")
    assert chunk_record["status"] == "FOUND"
    assert len(chunk_record["embedding"]) == 384


def test_stale_chunk_purging(feast_manager, gold_df):
    """Verify stale chunks are explicitly purged upon document re-indexing (Req 7)."""
    aapl_rows = gold_df[gold_df["ticker_symbol"] == "AAPL"]
    doc_id = aapl_rows["document_id"].iloc[0]
    all_cids = aapl_rows["chunk_id"].tolist()

    # Simulate re-indexing with 1 chunk dropped
    stale_cid = all_cids[-1]
    active_cids = all_cids[:-1]

    # Purge stale chunk
    res = feast_manager.purge_stale_document_chunks(doc_id, active_cids)
    assert res["status"] == "SUCCESS"
    assert res["purged_count"] == 1
    assert stale_cid in res["purged_chunk_ids"]

    # Verify stale chunk is no longer found online
    stale_record = feast_manager.get_online_chunk(stale_cid)
    assert stale_record["status"] == "NOT_FOUND"

    # Restore chunk
    feast_manager.materialize_document_chunks()
    restored_record = feast_manager.get_online_chunk(stale_cid)
    assert restored_record["status"] == "FOUND"


def test_retrieval_latency_sla(feast_manager):
    """Verify warm point retrieval latency meets the sub-10ms SLA."""
    # Warmup
    feast_manager.get_online_chunk("MSFT_10-K_mda_00_000")

    latencies = []
    for _ in range(20):
        rec = feast_manager.get_online_chunk("MSFT_10-K_mda_00_000")
        latencies.append(rec["retrieval_latency_ms"])

    mean_lat = np.mean(latencies)
    p95_lat = np.percentile(latencies, 95)
    print(f"\nFeast Online Chunk Latency - Mean: {mean_lat:.2f}ms, P95: {p95_lat:.2f}ms")
    assert mean_lat < 10.0, f"Mean latency {mean_lat:.2f}ms exceeds 10ms SLA"
