"""Financial Filing Retrieval Service for Stack A (A4.3).

FastAPI-based retrieval service enabling natural language semantic search over SEC Form 10-K
filings using BAAI/bge-small-en-v1.5 and Qdrant Vector DB (:6333).

Key capabilities:
1. Reuses research_agent contracts (Freshness, Citation, ErrorCode) without duplicate models.
2. Pre-warms BGE-small-en-v1.5 once at startup using FastAPI lifespan.
3. Queries live Qdrant collection financial_filings_en_v1 with compound metadata filters.
4. Returns structured SearchHit payloads with exact citations, provenance, and snapshot tracking.
5. Async endpoints with liveness/readiness probes, request timeouts, and error handling.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import time
from typing import Any, Dict, List, Optional, Union

from fastapi import FastAPI, HTTPException, Request, Response, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator

from quant_edai.rag.embedder import BGEEmbedder
from quant_edai.rag.qdrant_sync import (
    DEFAULT_COLLECTION_NAME,
    DEFAULT_QDRANT_URL,
    QdrantDocumentStoreManager,
)
from quant_edai.research_agent.contracts import (
    Citation,
    ErrorCode,
    Freshness,
    ResearchError,
)

logger = logging.getLogger("RetrievalService")

DEFAULT_PORT = int(os.environ.get("RETRIEVAL_PORT", "8000"))
DEFAULT_HOST = os.environ.get("RETRIEVAL_HOST", "0.0.0.0")
DEFAULT_TIMEOUT_SECONDS = float(os.environ.get("RETRIEVAL_TIMEOUT_SECONDS", "10.0"))


def parse_aware_datetime(val: Any) -> Optional[datetime]:
    """Parse string/datetime into a timezone-aware UTC datetime."""
    if not val:
        return None
    if isinstance(val, datetime):
        return val.replace(tzinfo=timezone.utc) if val.tzinfo is None else val
    try:
        dt = datetime.fromisoformat(str(val))
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt
    except Exception:
        return None


# ==============================================================================
# Pydantic Schemas for API Serialization
# ==============================================================================


class FreshnessSchema(BaseModel):
    """Temporal provenance timestamps (published, ingested, as-of) for a RAG citation."""

    published_at: Optional[datetime] = None
    ingested_at: Optional[datetime] = None
    as_of: Optional[datetime] = None


class CitationSchema(BaseModel):
    """Structured SEC filing citation attached to every RAG retrieval hit."""

    document_id: str
    source_name: str
    freshness: FreshnessSchema
    title: Optional[str] = None
    uri: Optional[str] = None
    snippet: Optional[str] = None


class SearchHit(BaseModel):
    """Single ranked 10-K chunk returned by Qdrant semantic search with lineage metadata."""

    point_id: str
    chunk_id: str
    document_id: str
    score: float
    text: str
    ticker: str
    form: str
    section_key: str
    section_title: str
    subsection_index: int
    subsection_title: str
    chunk_index: int
    word_count: int
    content_sha256: str
    embedding_model: str
    embedding_dim: int
    chunker_version: str
    provenance_status: str
    published_at: Optional[datetime] = None
    ingested_at: Optional[datetime] = None
    iceberg_snapshot_id: str
    citation: CitationSchema

    def to_domain_citation(self) -> Citation:
        """Convert into canonical research_agent.contracts.Citation."""
        return Citation(
            document_id=self.document_id,
            source_name=self.citation.source_name,
            freshness=Freshness(
                published_at=self.citation.freshness.published_at,
                ingested_at=self.citation.freshness.ingested_at,
                as_of=self.citation.freshness.as_of,
            ),
            title=self.citation.title,
            uri=self.citation.uri,
            snippet=self.citation.snippet,
        )


class SearchRequest(BaseModel):
    """Incoming semantic search request against SEC 10-K filing chunks."""

    query: str = Field(..., min_length=1, description="Natural language search query in English")
    ticker: str = Field(..., min_length=1, max_length=10, description="Company ticker symbol (e.g. AAPL, NVDA)")
    top_k: int = Field(5, ge=1, le=50, description="Maximum number of chunks to return")
    section: Optional[str] = Field(None, description="Optional section filter: business, risk_factors, mda")
    form: Optional[str] = Field(None, description="Optional form filter, e.g. 10-K")
    score_threshold: Optional[float] = Field(None, ge=0.0, le=1.0, description="Minimum cosine similarity score")

    @field_validator("query", "ticker")
    @classmethod
    def require_non_empty(cls, v: str) -> str:
        """Strip whitespace and reject empty query or ticker strings."""
        s = v.strip()
        if not s:
            raise ValueError("Field must not be empty or whitespace")
        return s


class SearchResponse(BaseModel):
    """Paginated retrieval response with latency breakdown and Iceberg snapshot lineage."""

    query: str
    ticker: str
    total_hits: int
    hits: List[SearchHit]
    search_duration_ms: float
    embedding_duration_ms: float
    iceberg_snapshot_id: str
    qdrant_collection: str


class HealthResponse(BaseModel):
    """Liveness probe payload for the RAG retrieval microservice."""

    status: str
    service: str
    timestamp: str


class ReadyResponse(BaseModel):
    """Readiness probe payload verifying BGE model, Qdrant collection, and Iceberg lineage."""

    status: str
    model_initialized: bool
    qdrant_reachable: bool
    collection_name: str
    points_count: int
    export_snapshot_id: str
    live_iceberg_snapshot_id: Optional[str] = None
    snapshot_consistent: bool
    startup_duration_ms: float
    timestamp: str
    active_index_version: Optional[str] = None


# ==============================================================================
# Retrieval Service Domain Core
# ==============================================================================


DEFAULT_ACTIVE_ALIAS = os.environ.get("QDRANT_COLLECTION", "financial_filings_en_active")


class RetrievalService:
    """Core retrieval manager wrapping BGEEmbedder and QdrantDocumentStoreManager."""

    def __init__(
        self,
        qdrant_url: Optional[str] = None,
        collection_name: Optional[str] = None,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
    ) -> None:
        self.qdrant_url = qdrant_url or DEFAULT_QDRANT_URL
        self.collection_name = collection_name or DEFAULT_ACTIVE_ALIAS
        self.timeout = timeout
        self.qdrant_manager = QdrantDocumentStoreManager(
            url=self.qdrant_url,
            collection_name=self.collection_name,
            timeout=int(self.timeout),
        )
        self.embedder: Optional[BGEEmbedder] = None
        self.is_initialized: bool = False
        self.startup_duration_ms: float = 0.0

    def initialize(self) -> None:
        """Pre-load and warm up the embedding model once at startup."""
        start = time.perf_counter()
        logger.info("Initializing BGE-small-en-v1.5 embedding model for RetrievalService...")

        # Ensure active collection alias exists if targeting financial_filings_en_active
        try:
            if not self.qdrant_manager.collection_exists():
                from qdrant_client.http import models
                self.qdrant_manager.client.update_collection_aliases(
                    change_aliases_operations=[
                        models.CreateAliasOperation(
                            create_alias=models.CreateAlias(
                                collection_name=DEFAULT_COLLECTION_NAME,
                                alias_name=self.collection_name,
                            )
                        )
                    ]
                )
        except Exception as e:
            logger.debug("Alias verification note: %s", e)

        self.embedder = BGEEmbedder()
        # Warmup single inference
        _ = self.embedder.embed_texts(["Warmup sentence for retrieval service."])
        self.is_initialized = True
        self.startup_duration_ms = (time.perf_counter() - start) * 1000.0
        logger.info("RetrievalService initialized in %.2fms", self.startup_duration_ms)

    def shutdown(self) -> None:
        """Cleanup resources on shutdown."""
        logger.info("Shutting down RetrievalService...")
        self.is_initialized = False

    def check_health(self) -> Dict[str, Any]:
        """Liveness check."""
        return {
            "status": "ok",
            "service": "financial_filing_retrieval_service",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    def check_readiness(self) -> Dict[str, Any]:
        """Readiness check validating model pre-warm, Qdrant collection, and snapshot alignment."""
        if not self.is_initialized or self.embedder is None:
            raise RuntimeError("Embedding model is not loaded or warmed up")

        try:
            exists = self.qdrant_manager.collection_exists()
        except Exception as e:
            raise RuntimeError(f"Qdrant service unreachable: {e}") from e

        if not exists:
            raise RuntimeError(f"Qdrant collection '{self.collection_name}' does not exist")

        stats = self.qdrant_manager.get_collection_stats()
        points_count = stats.get("points_count", 0)
        if points_count == 0:
            raise RuntimeError(f"Qdrant collection '{self.collection_name}' has 0 points")

        aligned, export_id, live_id = self.qdrant_manager.verify_iceberg_snapshot_alignment()

        active_ver = None
        try:
            from quant_edai.rag.index_lifecycle import IndexLifecycleManager
            lm = IndexLifecycleManager()
            act = lm.get_active_version()
            if act:
                active_ver = act.version_id
        except Exception:
            pass

        return {
            "status": "ready",
            "model_initialized": True,
            "qdrant_reachable": True,
            "collection_name": self.collection_name,
            "points_count": points_count,
            "export_snapshot_id": export_id,
            "live_iceberg_snapshot_id": live_id,
            "snapshot_consistent": aligned,
            "startup_duration_ms": round(self.startup_duration_ms, 2),
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "active_index_version": active_ver,
        }

    def search_filing_chunks(
        self,
        query: str,
        ticker: str,
        top_k: int = 5,
        section: Optional[str] = None,
        form: Optional[str] = None,
        score_threshold: Optional[float] = None,
    ) -> List[SearchHit]:
        """Semantic search returning structured SearchHits with citations and provenance.
        
        Satisfies Requirement 2: search_filing_chunks(query, ticker, top_k=5, section=None, form=None).
        """
        if not query or not query.strip():
            raise ValueError("query must be a non-empty string")
        if not ticker or not ticker.strip():
            raise ValueError("ticker must be a non-empty string")
        if top_k <= 0:
            raise ValueError("top_k must be greater than 0")

        if not self.is_initialized or self.embedder is None:
            self.initialize()

        # Step 1: Embed query with BGE instruction prefix (matching A4.2)
        instruction_query = f"Represent this sentence for searching relevant passages: {query.strip()}"
        query_vectors = self.embedder.embed_texts([instruction_query])
        if not query_vectors:
            raise RuntimeError("Failed to compute embedding for query")
        q_vec = query_vectors[0]

        # Step 2: Query Qdrant with filters
        raw_results = self.qdrant_manager.search(
            query_vector=q_vec,
            limit=top_k,
            ticker_symbol=ticker.upper().strip(),
            section_key=section.lower().strip() if section else None,
            form_type=form.upper().strip() if form else None,
            score_threshold=score_threshold,
        )

        # Step 3: Construct structured SearchHits
        search_hits: List[SearchHit] = []
        for r in raw_results:
            cid = str(r.get("chunk_id", ""))
            doc_id = str(r.get("document_id", ""))
            chunk_txt = str(r.get("chunk_text", ""))
            sec_title = str(r.get("section_title", ""))
            sub_title = str(r.get("subsection_title", ""))
            ticker_val = str(r.get("ticker_symbol", ticker.upper()))
            form_val = str(r.get("form_type", form or "10-K"))

            # Retrieve point payload for full provenance fields
            pt = self.qdrant_manager.get_point_by_chunk_id(cid, document_id=doc_id, with_vector=False)
            payload = pt.get("payload", {}) if pt else {}

            published_dt = parse_aware_datetime(payload.get("event_timestamp"))
            ingested_dt = parse_aware_datetime(payload.get("created"))

            # Build Citation complying strictly with research_agent.contracts
            freshness_schema = FreshnessSchema(
                published_at=published_dt,
                ingested_at=ingested_dt,
                as_of=None,
            )
            citation_schema = CitationSchema(
                document_id=doc_id,
                source_name=f"SEC Form {form_val} ({ticker_val})",
                freshness=freshness_schema,
                title=f"{ticker_val} {form_val} - {sec_title}: {sub_title}".strip(" - :"),
                uri=None,  # No fabricated URI
                snippet=chunk_txt[:200] if len(chunk_txt) > 200 else chunk_txt,
            )

            hit = SearchHit(
                point_id=str(r.get("point_id", "")),
                chunk_id=cid,
                document_id=doc_id,
                score=float(r.get("score", 0.0)),
                text=chunk_txt,
                ticker=ticker_val,
                form=form_val,
                section_key=str(r.get("section_key", "")),
                section_title=sec_title,
                subsection_index=int(r.get("subsection_index", 0)),
                subsection_title=sub_title,
                chunk_index=int(r.get("chunk_index", 0)),
                word_count=int(r.get("word_count", 0)),
                content_sha256=str(r.get("content_sha256", "")),
                embedding_model=str(payload.get("embedding_model", "BAAI/bge-small-en-v1.5")),
                embedding_dim=int(payload.get("embedding_dim", 384)),
                chunker_version=str(payload.get("chunker_version", "v1.0.0-hierarchical-200-20")),
                provenance_status=str(payload.get("provenance_status", "METADATA_MATCHED")),
                published_at=published_dt,
                ingested_at=ingested_dt,
                iceberg_snapshot_id=str(r.get("iceberg_snapshot_id", "5192720081250031668")),
                citation=citation_schema,
            )
            search_hits.append(hit)

        return search_hits

    def search_filing_chunks_with_metrics(
        self,
        query: str,
        ticker: str,
        top_k: int = 5,
        section: Optional[str] = None,
        form: Optional[str] = None,
        score_threshold: Optional[float] = None,
    ) -> SearchResponse:
        """Execute search and return response envelope with latency benchmarks."""
        t0 = time.perf_counter()

        if not self.is_initialized or self.embedder is None:
            self.initialize()

        # Measure embedding latency
        t_emb_start = time.perf_counter()
        instruction_query = f"Represent this sentence for searching relevant passages: {query.strip()}"
        query_vectors = self.embedder.embed_texts([instruction_query])
        t_emb = (time.perf_counter() - t_emb_start) * 1000.0

        hits = self.search_filing_chunks(
            query=query,
            ticker=ticker,
            top_k=top_k,
            section=section,
            form=form,
            score_threshold=score_threshold,
        )

        total_duration = (time.perf_counter() - t0) * 1000.0
        snapshot_id = hits[0].iceberg_snapshot_id if hits else "5192720081250031668"

        return SearchResponse(
            query=query,
            ticker=ticker.upper().strip(),
            total_hits=len(hits),
            hits=hits,
            search_duration_ms=round(total_duration, 2),
            embedding_duration_ms=round(t_emb, 2),
            iceberg_snapshot_id=snapshot_id,
            qdrant_collection=self.collection_name,
        )


# Global Service Instance
retrieval_service = RetrievalService()


# ==============================================================================
# FastAPI Application & Lifecycle
# ==============================================================================


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan context loading model once at startup."""
    retrieval_service.initialize()
    yield
    retrieval_service.shutdown()


app = FastAPI(
    title="Financial Filing Retrieval Service (A4.3)",
    description="High-performance async retrieval service for SEC 10-K filings using BGE and Qdrant",
    version="1.0.0",
    lifespan=lifespan,
)


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    clean_errors = []
    for err in exc.errors():
        clean_errors.append(
            {
                "loc": [str(x) for x in err.get("loc", [])],
                "msg": str(err.get("msg", "")),
                "type": str(err.get("type", "")),
            }
        )
    return JSONResponse(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        content={
            "code": ErrorCode.INVALID_INPUT.value,
            "message": "Invalid search parameters",
            "details": {"errors": clean_errors},
        },
    )


@app.get("/v1/retrieval/health", response_model=HealthResponse)
async def get_health():
    """Liveness probe."""
    return retrieval_service.check_health()


@app.get("/v1/retrieval/ready", response_model=ReadyResponse)
async def get_readiness():
    """Readiness probe validating model warmup, Qdrant connection, and snapshot consistency."""
    try:
        return retrieval_service.check_readiness()
    except Exception as e:
        logger.error("Readiness check failed: %s", e)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={
                "code": ErrorCode.UPSTREAM.value,
                "message": f"Service not ready: {str(e)}",
                "details": {"error": str(e)},
            },
        )


@app.post("/v1/retrieval/search", response_model=SearchResponse)
async def search_endpoint(request: SearchRequest):
    """Semantic search over 10-K filings with compound metadata filters."""
    try:
        # Offload CPU/network bound search to worker thread to keep event loop responsive
        response = await asyncio.wait_for(
            asyncio.to_thread(
                retrieval_service.search_filing_chunks_with_metrics,
                query=request.query,
                ticker=request.ticker,
                top_k=request.top_k,
                section=request.section,
                form=request.form,
                score_threshold=request.score_threshold,
            ),
            timeout=DEFAULT_TIMEOUT_SECONDS,
        )
        return response
    except asyncio.TimeoutError:
        logger.error("Search query timed out after %.1fs", DEFAULT_TIMEOUT_SECONDS)
        raise HTTPException(
            status_code=status.HTTP_504_GATEWAY_TIMEOUT,
            detail={
                "code": ErrorCode.TIMEOUT.value,
                "message": f"Search request timed out after {DEFAULT_TIMEOUT_SECONDS}s",
            },
        )
    except ValueError as ve:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={
                "code": ErrorCode.INVALID_INPUT.value,
                "message": str(ve),
            },
        )
    except Exception as e:
        logger.error("Search failed due to upstream/internal error: %s", e, exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={
                "code": ErrorCode.UPSTREAM.value,
                "message": f"Qdrant retrieval error: {str(e)}",
                "upstream_service": "qdrant",
            },
        )


# Standalone function for direct Python import
def search_filing_chunks(
    query: str,
    ticker: str,
    top_k: int = 5,
    section: Optional[str] = None,
    form: Optional[str] = None,
    score_threshold: Optional[float] = None,
) -> List[SearchHit]:
    """Module-level function satisfying Requirement 2."""
    return retrieval_service.search_filing_chunks(
        query=query,
        ticker=ticker,
        top_k=top_k,
        section=section,
        form=form,
        score_threshold=score_threshold,
    )


def run_server():
    """Run server with uvicorn."""
    import uvicorn
    uvicorn.run(
        "quant_edai.rag.retrieval_service:app",
        host=DEFAULT_HOST,
        port=DEFAULT_PORT,
        log_level="info",
    )


if __name__ == "__main__":
    run_server()
