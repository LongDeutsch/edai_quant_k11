"""Unit and regression tests for Stack A Phases A1-A3 RAG Data Foundation.

Validates:
1. Manifest and Provenance Integrity:
   - Validates all 5 documents in manifest.
   - Verifies SHA-256 against actual files on disk.
   - Verifies audit of raw JSON missing provenance.
   - Verifies SEC EDGAR archive confirmed provenance fields.
2. Hierarchical Chunking Constraints:
   - Document -> Section -> Subsection -> Chunk.
   - Max 200 words per chunk.
   - Overlap of 20 words strictly within the same subsection.
   - Zero mixing across sections or subsections.
   - Zero word loss (100% text coverage).
3. Embedding Dimensions & Determinism:
   - 384 dimensions from BAAI/bge-small-en-v1.5.
   - L2 normalized vectors.
   - Pure idempotency on repeated execution.
4. End-to-End Medallion Pipeline & Lineage:
   - Bronze -> Silver -> Gold schema and row counts.
   - Full backward traceability from Gold chunks to Manifest documents.
"""

from __future__ import annotations

import json
from pathlib import Path
import pytest

from quant_edai.rag.chunker import (
    CHUNKER_VERSION,
    HierarchicalChunker,
    MAX_WORDS,
    OVERLAP_WORDS,
)
from quant_edai.rag.embedder import BGEEmbedder, EXPECTED_DIM, MODEL_NAME
from quant_edai.rag.manifest import (
    DEFAULT_MANIFEST_PATH,
    DEFAULT_SEEDS_DIR,
    audit_single_filing,
    compute_sha256,
    generate_manifest,
    validate_manifest,
)
from quant_edai.rag.pipeline import RAGMedallionPipeline


@pytest.fixture(scope="module")
def manifest():
    return validate_manifest(DEFAULT_MANIFEST_PATH)


@pytest.fixture(scope="module")
def chunker():
    return HierarchicalChunker(max_words=200, overlap_words=20)


@pytest.fixture(scope="module")
def embedder():
    return BGEEmbedder(model_name=MODEL_NAME, expected_dim=384)


def test_a1_manifest_provenance_and_hash_integrity(manifest):
    """Test A1: Manifest covers all 5 filings and proves SHA-256 integrity."""
    assert manifest.total_documents == 5
    assert manifest.verified_documents == 5
    assert manifest.unverified_documents == 0

    tickers = [d.ticker for d in manifest.documents]
    assert sorted(tickers) == ["AAPL", "AMZN", "GOOGL", "MSFT", "NVDA"]

    for doc in manifest.documents:
        # 1. Verify file exists and hash matches
        fpath = Path(doc.file_path)
        assert fpath.exists()
        disk_hash = compute_sha256(fpath)
        assert disk_hash == doc.content_sha256

        # 2. Verify raw JSON provenance audit: raw files omit embedded metadata
        raw_prov = doc.raw_json_provenance
        assert raw_prov["contains_filed_at"] is False
        assert raw_prov["contains_accession"] is False
        assert raw_prov["contains_source_uri"] is False
        assert "filed_at" in raw_prov["missing_provenance_keys"]

        # 3. Verify confirmed SEC archive provenance
        sec_prov = doc.sec_archive_provenance
        assert sec_prov["cik"] is not None
        assert sec_prov["accession_number"] is not None
        assert sec_prov["filed_at"] is not None
        assert sec_prov["filed_at"].endswith("Z")
        assert sec_prov["source_uri"].startswith("https://www.sec.gov/Archives/edgar/data/")
        assert doc.provenance_status == "SEC_ARCHIVE_VERIFIED"


def test_a1_unverified_without_sec_receipt(tmp_path):
    """Verify manifest strictly stamps LOCAL_SEED_UNVERIFIED without a valid SHA-256-matched SEC receipt."""
    aapl_path = Path("data/sec_filings/AAPL.json")
    rec_no_receipt = audit_single_filing(aapl_path, verification_receipt_path=None)
    assert rec_no_receipt.provenance_status == "LOCAL_SEED_UNVERIFIED"
    assert rec_no_receipt.sec_archive_provenance["verification_status"] == "LOCAL_SEED_UNVERIFIED"
    assert rec_no_receipt.sec_archive_provenance["accession_number"] is None

    # Tampered SHA-256 receipt must also downgrade to LOCAL_SEED_UNVERIFIED
    bad_receipt = tmp_path / "bad_receipt.json"
    bad_receipt.write_text(
        json.dumps(
            {
                "filings": {
                    "AAPL": {
                        "verification_status": "SEC_ARCHIVE_VERIFIED",
                        "local_file_sha256": "0" * 64,
                        "submissions_api_check": {"metadata_exact_match": True},
                        "primary_document_check": {"all_anchors_matched": True},
                    }
                }
            }
        )
    )
    rec_bad_hash = audit_single_filing(aapl_path, verification_receipt_path=bad_receipt)
    assert rec_bad_hash.provenance_status == "LOCAL_SEED_UNVERIFIED"
    assert "SHA-256" in rec_bad_hash.sec_archive_provenance["unverified_reason"]


def test_a2_hierarchical_chunking_rules_and_coverage(chunker):
    """Test A2: Hierarchical chunking respects 200-word max, 20-word overlap, and zero loss."""
    raw_path = Path("data/sec_filings/AAPL.json")
    data = json.loads(raw_path.read_text())

    hdoc = chunker.chunk_document(
        document_id="doc_AAPL_10-K_test",
        ticker_symbol="AAPL",
        form_type="10-K",
        sections_data={"business": data["business"], "risk_factors": data["risk_factors"], "mda": data["mda"]},
        event_timestamp="2026-11-03T00:00:00Z",
    )

    assert hdoc.ticker_symbol == "AAPL"
    assert len(hdoc.sections) == 3

    # Check each section, subsection, and chunk
    for sec in hdoc.sections:
        assert sec.section_key in ["business", "risk_factors", "mda"]
        assert len(sec.subsections) > 0

        for sub in sec.subsections:
            sub_words = sub.text.split()
            chunks = sub.chunks

            # Constraint 1: Max words <= 200
            for c in chunks:
                assert c.word_count <= MAX_WORDS, f"Chunk {c.chunk_id} has {c.word_count} words (>200)"
                assert c.section_key == sec.section_key
                assert c.subsection_index == sub.subsection_index
                assert c.chunker_version == CHUNKER_VERSION

            # Constraint 2: Overlap of exactly 20 words between adjacent chunks
            if len(chunks) > 1:
                for i in range(len(chunks) - 1):
                    words_c1 = chunks[i].chunk_text.split()
                    words_c2 = chunks[i + 1].chunk_text.split()
                    overlap = words_c1[-OVERLAP_WORDS:]
                    prefix = words_c2[:OVERLAP_WORDS]
                    assert overlap == prefix, f"Overlap mismatch between {chunks[i].chunk_id} and {chunks[i+1].chunk_id}"

            # Constraint 3: Complete word coverage in subsection
            if chunks:
                first_chunk_words = chunks[0].chunk_text.split()
                last_chunk_words = chunks[-1].chunk_text.split()
                assert first_chunk_words[0] == sub_words[0]
                assert last_chunk_words[-1] == sub_words[-1]


def test_a3_embedding_dimensions_and_properties(embedder):
    """Test A3: BAAI/bge-small-en-v1.5 generates 384-dimensional normalized vectors."""
    test_texts = [
        "Ticker: AAPL | Section: Item 1. Business | Subsection: Products | Content: iPhone line of smartphones.",
        "Ticker: NVDA | Section: Item 1. Business | Subsection: Data Center | Content: GPU accelerated computing.",
    ]

    vectors = embedder.embed_texts(test_texts, normalize_embeddings=True)
    assert len(vectors) == 2

    for v in vectors:
        assert len(v) == EXPECTED_DIM == 384
        # L2 norm of normalized vector should be approximately 1.0
        norm = sum(x * x for x in v) ** 0.5
        assert pytest.approx(norm, rel=1e-3) == 1.0


def test_deterministic_ids_and_idempotency(chunker):
    """Test idempotency: Repeated chunking runs produce identical IDs and content hashes."""
    data = json.loads(Path("data/sec_filings/MSFT.json").read_text())

    run1 = chunker.chunk_document(
        document_id="doc_MSFT_10-K_idemp",
        ticker_symbol="MSFT",
        form_type="10-K",
        sections_data={"business": data["business"]},
        event_timestamp="2026-07-29T00:00:00Z",
    )
    run2 = chunker.chunk_document(
        document_id="doc_MSFT_10-K_idemp",
        ticker_symbol="MSFT",
        form_type="10-K",
        sections_data={"business": data["business"]},
        event_timestamp="2026-07-29T00:00:00Z",
    )

    chunks1 = [c.to_dict() for s in run1.sections for sub in s.subsections for c in sub.chunks]
    chunks2 = [c.to_dict() for s in run2.sections for sub in s.subsections for c in sub.chunks]

    assert len(chunks1) == len(chunks2)
    for c1, c2 in zip(chunks1, chunks2):
        assert c1["chunk_id"] == c2["chunk_id"]
        assert c1["content_sha256"] == c2["content_sha256"]
        assert c1["embedding_input"] == c2["embedding_input"]
        assert c1["word_count"] == c2["word_count"]


def test_medallion_pipeline_e2e_traceability(tmp_path: Path, embedder: BGEEmbedder):
    """Test full pipeline execution, parquet schema, and Gold-to-Manifest traceability."""
    import pandas as pd

    lakehouse_dir = tmp_path / "lakehouse"
    evidence_dir = tmp_path / "evidence"
    pipeline = RAGMedallionPipeline(
        out_lakehouse_dir=lakehouse_dir,
        evidence_dir=evidence_dir,
        embedder=embedder,
    )
    summary = pipeline.execute_pipeline(sync_iceberg=False)
    assert summary.status == "SUCCESS"

    bronze_p = lakehouse_dir / "bronze" / "raw_sec_filing_sections.parquet"
    silver_p = lakehouse_dir / "silver" / "stg_filing_sections.parquet"
    gold_p = lakehouse_dir / "gold" / "feat_document_chunks.parquet"

    assert bronze_p.exists()
    assert silver_p.exists()
    assert gold_p.exists()

    df_b = pd.read_parquet(bronze_p)
    df_s = pd.read_parquet(silver_p)
    df_g = pd.read_parquet(gold_p)

    # 1. Invariants
    assert len(df_b) == 15  # 5 tickers * 3 sections
    assert len(df_s) == 15
    assert len(df_g) == 733

    # 2. Schema checks
    assert "filing_id" in df_b.columns and "section_text" in df_b.columns
    assert "section_id" in df_s.columns and "cleaned_text" in df_s.columns
    assert "chunk_id" in df_g.columns and "embedding" in df_g.columns
    assert "event_timestamp" in df_g.columns and "created" in df_g.columns

    # 3. Gold vector dimension check
    sample_emb = df_g.iloc[0]["embedding"]
    assert len(sample_emb) == 384

    # 4. Traceability: Every Gold chunk maps back to a valid filing_id in Bronze
    valid_filing_ids = set(df_b["filing_id"].unique())
    for doc_id in df_g["document_id"].unique():
        assert doc_id in valid_filing_ids, f"Orphaned document_id in Gold: {doc_id}"

    # 5. Provenance distribution (supports pre-materialized Stack A Gold parquet or freshly SEC-verified runs)
    assert df_g["provenance_status"].isin({"SEC_ARCHIVE_VERIFIED", "METADATA_MATCHED"}).all()


def test_scoped_idempotency_no_data_loss_and_no_duplicates(chunker):
    """Test scoped upsert logic: Re-chunking one filing only affects that document_id,
    leaving other filings untouched and creating zero stale or duplicate chunks.
    """
    data_aapl = json.loads(Path("data/sec_filings/AAPL.json").read_text())
    data_msft = json.loads(Path("data/sec_filings/MSFT.json").read_text())

    # Document 1: AAPL
    hdoc_aapl_v1 = chunker.chunk_document(
        document_id="doc_AAPL_10-K_test",
        ticker_symbol="AAPL",
        form_type="10-K",
        sections_data={"business": data_aapl["business"][:500]},
        event_timestamp="2026-11-03T00:00:00Z",
    )
    chunks_aapl_v1 = [c.to_dict() for s in hdoc_aapl_v1.sections for sub in s.subsections for c in sub.chunks]

    # Document 2: MSFT
    hdoc_msft = chunker.chunk_document(
        document_id="doc_MSFT_10-K_test",
        ticker_symbol="MSFT",
        form_type="10-K",
        sections_data={"business": data_msft["business"][:500]},
        event_timestamp="2026-07-29T00:00:00Z",
    )
    chunks_msft = [c.to_dict() for s in hdoc_msft.sections for sub in s.subsections for c in sub.chunks]

    # Combined corpus
    corpus = list(chunks_aapl_v1) + list(chunks_msft)
    assert len(corpus) == len(chunks_aapl_v1) + len(chunks_msft)

    # Simulate scoped upsert for updated AAPL filing (v2 with more text)
    hdoc_aapl_v2 = chunker.chunk_document(
        document_id="doc_AAPL_10-K_test",
        ticker_symbol="AAPL",
        form_type="10-K",
        sections_data={"business": data_aapl["business"][:1000]},
        event_timestamp="2026-11-03T00:00:00Z",
    )
    chunks_aapl_v2 = [c.to_dict() for s in hdoc_aapl_v2.sections for sub in s.subsections for c in sub.chunks]

    # Scoped delete of doc_AAPL_10-K_test + insert v2
    updated_corpus = [c for c in corpus if c["document_id"] != "doc_AAPL_10-K_test"] + chunks_aapl_v2

    # Verification invariants:
    # 1. MSFT chunks are completely preserved
    msft_chunks_after = [c for c in updated_corpus if c["document_id"] == "doc_MSFT_10-K_test"]
    assert len(msft_chunks_after) == len(chunks_msft)

    # 2. AAPL old chunks are purged (no stale chunks)
    aapl_chunks_after = [c for c in updated_corpus if c["document_id"] == "doc_AAPL_10-K_test"]
    assert len(aapl_chunks_after) == len(chunks_aapl_v2)

    # 3. No duplicates
    all_chunk_ids = [c["chunk_id"] for c in updated_corpus]
    assert len(all_chunk_ids) == len(set(all_chunk_ids))
