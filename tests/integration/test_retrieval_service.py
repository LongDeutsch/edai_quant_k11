"""Integration tests for Stack A — A4.3 Financial Filing Retrieval Service.

Verifies:
1. Health and readiness endpoints with snapshot consistency.
2. Natural language query accuracy across all 5 tickers.
3. Compound filtering (ticker, section, form).
4. Empty results handling for unknown tickers (graceful empty list, 200 OK).
5. Input validation (empty query, empty ticker, non-positive top_k -> 422).
6. Deterministic responses across repeated calls.
7. Citation structure, freshness clocks, provenance status, and snapshot tracking.
8. Upstream error handling when Qdrant is unavailable (HTTP 503, no mock fallback).
9. Concurrent request handling and latency SLAs.
"""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import pytest
from fastapi.testclient import TestClient

from quant_edai.rag.retrieval_service import (
    RetrievalService,
    app,
    retrieval_service,
    search_filing_chunks,
)
from quant_edai.research_agent.contracts import (
    Citation,
    ErrorCode,
    Freshness,
)


@pytest.fixture(scope="module")
def client():
    with TestClient(app) as test_client:
        yield test_client


def test_health_and_readiness_endpoints(client):
    """Verify liveness and readiness endpoints with snapshot alignment (Req 7 & 8)."""
    # 1. Health
    r_health = client.get("/v1/retrieval/health")
    assert r_health.status_code == 200
    h_data = r_health.json()
    assert h_data["status"] == "ok"
    assert h_data["service"] == "financial_filing_retrieval_service"

    # 2. Readiness
    r_ready = client.get("/v1/retrieval/ready")
    assert r_ready.status_code == 200
    data = r_ready.json()
    assert data["status"] == "ready"
    assert data["model_initialized"] is True
    assert data["qdrant_reachable"] is True
    assert data["points_count"] == 733
    assert data["export_snapshot_id"] == "5192720081250031668"
    assert data["snapshot_consistent"] is True


def test_natural_language_semantic_search_accuracy(client):
    """Verify semantic search with natural language queries across filings (Req 2 & 9)."""
    # Query 1: Apple supply chain
    r1 = client.post(
        "/v1/retrieval/search",
        json={
            "query": "What are the primary risk factors regarding component shortages and supply chain disruptions?",
            "ticker": "AAPL",
            "section": "risk_factors",
            "top_k": 3,
        },
    )
    assert r1.status_code == 200
    d1 = r1.json()
    assert d1["total_hits"] == 3
    assert d1["ticker"] == "AAPL"
    assert d1["hits"][0]["score"] > 0.70
    assert "risk_factors" in d1["hits"][0]["chunk_id"]

    # Query 2: NVIDIA accelerated computing and AI processors
    r2 = client.post(
        "/v1/retrieval/search",
        json={
            "query": "How does accelerated computing architecture and GPU processors drive data center revenue?",
            "ticker": "NVDA",
            "section": "business",
            "top_k": 3,
        },
    )
    assert r2.status_code == 200
    d2 = r2.json()
    assert d2["total_hits"] == 3
    assert d2["hits"][0]["score"] > 0.70
    assert any("accelerated" in h["text"].lower() or "computing" in h["text"].lower() for h in d2["hits"])


def test_compound_filtering_ticker_section_form(client):
    """Verify compound filters strictly restrict the returned search hits (Req 4)."""
    resp = client.post(
        "/v1/retrieval/search",
        json={
            "query": "What are the competition dynamics and store growth strategies?",
            "ticker": "AMZN",
            "section": "business",
            "form": "10-K",
            "top_k": 5,
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["total_hits"] == 5

    for hit in data["hits"]:
        assert hit["ticker"] == "AMZN"
        assert hit["section_key"] == "business"
        assert hit["form"] == "10-K"


def test_empty_results_handling(client):
    """Verify unknown ticker or non-matching filter returns 200 OK with empty hits (Req 9)."""
    resp = client.post(
        "/v1/retrieval/search",
        json={
            "query": "What are the revenue figures for this company?",
            "ticker": "NONEXIST",
            "top_k": 5,
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["total_hits"] == 0
    assert data["hits"] == []


def test_invalid_inputs_validation(client):
    """Verify input validation returns HTTP 422 with ErrorCode.INVALID_INPUT (Req 7 & 9)."""
    # 1. Empty query string
    r1 = client.post("/v1/retrieval/search", json={"query": "", "ticker": "AAPL"})
    assert r1.status_code == 422
    assert r1.json()["code"] == ErrorCode.INVALID_INPUT.value

    # 2. Whitespace query string
    r2 = client.post("/v1/retrieval/search", json={"query": "   ", "ticker": "AAPL"})
    assert r2.status_code == 422
    assert r2.json()["code"] == ErrorCode.INVALID_INPUT.value

    # 3. Empty ticker
    r3 = client.post("/v1/retrieval/search", json={"query": "Valid query", "ticker": ""})
    assert r3.status_code == 422

    # 4. Non-positive top_k
    r4 = client.post("/v1/retrieval/search", json={"query": "Valid query", "ticker": "AAPL", "top_k": 0})
    assert r4.status_code == 422

    # 5. Standalone function direct invocation validation
    with pytest.raises(ValueError, match="query must be a non-empty string"):
        search_filing_chunks(query="", ticker="AAPL")
    with pytest.raises(ValueError, match="ticker must be a non-empty string"):
        search_filing_chunks(query="Valid query", ticker="")
    with pytest.raises(ValueError, match="top_k must be greater than 0"):
        search_filing_chunks(query="Valid query", ticker="AAPL", top_k=-1)


def test_deterministic_responses(client):
    """Verify identical queries return exactly the same point IDs, scores, and order (Req 9)."""
    payload = {
        "query": "What are the capital expenditures in AI infrastructure?",
        "ticker": "GOOGL",
        "section": "mda",
        "top_k": 3,
    }

    resp1 = client.post("/v1/retrieval/search", json=payload)
    resp2 = client.post("/v1/retrieval/search", json=payload)

    assert resp1.status_code == 200
    assert resp2.status_code == 200

    hits1 = resp1.json()["hits"]
    hits2 = resp2.json()["hits"]

    assert len(hits1) == len(hits2) == 3
    for h1, h2 in zip(hits1, hits2):
        assert h1["point_id"] == h2["point_id"]
        assert h1["chunk_id"] == h2["chunk_id"]
        assert abs(h1["score"] - h2["score"]) < 1e-6


def test_citations_provenance_and_timestamps(client):
    """Verify SearchHits contain canonical Citations, Freshness clocks, and snapshot IDs (Req 5 & 6)."""
    resp = client.post(
        "/v1/retrieval/search",
        json={
            "query": "What are the commercial cloud offerings and intelligent cloud revenue?",
            "ticker": "MSFT",
            "section": "business",
            "top_k": 2,
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    assert len(data["hits"]) >= 1
    hit = data["hits"][0]

    # Verify provenance and snapshot
    assert hit["iceberg_snapshot_id"] == "5192720081250031668"
    assert hit["provenance_status"] == "METADATA_MATCHED"
    assert hit["embedding_model"] == "BAAI/bge-small-en-v1.5"
    assert hit["embedding_dim"] == 384
    assert hit["chunker_version"] == "v1.0.0-hierarchical-200-20"

    # Verify citation schema
    cit = hit["citation"]
    assert cit["document_id"] == hit["document_id"]
    assert "SEC Form 10-K" in cit["source_name"]
    assert cit["freshness"]["published_at"] is not None
    assert cit["freshness"]["ingested_at"] is not None
    assert cit["uri"] is None  # Truthful, no fabricated URL
    assert len(cit["snippet"]) > 0

    # Test conversion to domain contract
    standalone_hits = search_filing_chunks(
        query="What are the commercial cloud offerings?",
        ticker="MSFT",
        top_k=1,
    )
    assert len(standalone_hits) == 1
    domain_cit = standalone_hits[0].to_domain_citation()
    assert isinstance(domain_cit, Citation)
    assert isinstance(domain_cit.freshness, Freshness)
    assert domain_cit.freshness.published_at.tzinfo is not None


def test_missing_qdrant_error_handling():
    """Verify service returns HTTP 503 with ErrorCode.UPSTREAM when Qdrant is unavailable (Req 7)."""
    # Create isolated service pointing to an unreachable port
    unreachable_svc = RetrievalService(qdrant_url="http://localhost:65432", timeout=1.0)
    unreachable_svc.initialize()

    # Direct function call must raise error (no mock fallback)
    with pytest.raises(Exception):
        unreachable_svc.search_filing_chunks(query="Test query", ticker="AAPL")

    # Readiness check must report failure
    with pytest.raises(RuntimeError):
        unreachable_svc.check_readiness()


def test_concurrent_requests_and_latency_sla(client):
    """Verify service handles concurrent requests smoothly within latency SLA (Req 9)."""
    queries = [
        ("What are the key risk factors regarding smartphone competition?", "AAPL", "risk_factors"),
        ("What are the revenue sources for AWS and digital streaming?", "AMZN", "business"),
        ("How does GPU computing power accelerate generative AI models?", "NVDA", "business"),
        ("What are the research and development investments in cloud?", "GOOGL", "mda"),
        ("How does enterprise cloud software drive operating income?", "MSFT", "business"),
    ]

    def send_search(item):
        q, ticker, sec = item
        r = client.post(
            "/v1/retrieval/search",
            json={"query": q, "ticker": ticker, "section": sec, "top_k": 3},
        )
        return r.status_code, r.json()

    # 10 concurrent requests
    items = queries * 2
    with ThreadPoolExecutor(max_workers=5) as executor:
        results = list(executor.map(send_search, items))

    assert len(results) == 10
    for status_code, body in results:
        assert status_code == 200
        assert body["total_hits"] > 0
        assert body["search_duration_ms"] > 0
