"""MCP Tool Contracts and Domain Data Models for Quant EDAI (Stack A A6.1-A6.2).

Reuses domain contracts from quant_edai.research_agent.contracts (ErrorCode, Freshness, Citation)
without duplicating domain models.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import uuid

from pydantic import BaseModel, Field, field_validator

from quant_edai.research_agent.contracts import (
    Citation,
    ErrorCode,
    Freshness,
    ResearchError,
)


def generate_correlation_id(prefix: str = "mcp") -> str:
    """Generate a unique request correlation ID."""
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


# ==============================================================================
# Input Schemas
# ==============================================================================


class SearchFilingChunksInput(BaseModel):
    """Input parameters for search_filing_chunks tool."""

    query: str = Field(
        ...,
        min_length=1,
        description="Natural language question or search query in English (e.g. 'What are the main risk factors?')",
    )
    ticker: str = Field(
        ...,
        min_length=1,
        max_length=10,
        description="Company stock ticker symbol (e.g. AAPL, NVDA, MSFT, AMZN, GOOGL)",
    )
    top_k: int = Field(
        default=5,
        ge=1,
        le=50,
        description="Maximum number of filing text chunks to return (1-50)",
    )
    section: Optional[str] = Field(
        default=None,
        description="Optional section filter: 'business', 'risk_factors', or 'mda'",
    )
    form: Optional[str] = Field(
        default=None,
        description="Optional SEC form filter, e.g. '10-K'",
    )

    @field_validator("query", "ticker")
    @classmethod
    def clean_strings(cls, v: str) -> str:
        s = v.strip()
        if not s:
            raise ValueError("Field must not be empty or whitespace")
        return s


class FetchTickerQuantFeaturesInput(BaseModel):
    """Input parameters for fetch_ticker_quant_features tool."""

    ticker: str = Field(
        ...,
        min_length=1,
        max_length=10,
        description="Stock ticker symbol to look up technical features for (e.g. AAPL, NVDA, MSFT)",
    )
    dataset_id: Optional[str] = Field(
        default=None,
        description="Optional dataset ID for dataset-scoped feature retrieval",
    )

    @field_validator("ticker")
    @classmethod
    def clean_ticker(cls, v: str) -> str:
        s = v.strip().upper()
        if not s:
            raise ValueError("ticker must not be empty")
        return s


class PredictTickerDirectionInput(BaseModel):
    """Input parameters for predict_ticker_direction tool."""

    ticker: str = Field(
        ...,
        min_length=1,
        max_length=10,
        description="Stock ticker symbol to predict next-bar price direction for (e.g. AAPL, NVDA)",
    )
    model_version: Optional[str] = Field(
        default=None,
        description="Optional model version or name, e.g. 'champion' or 'v1-champion'",
    )

    @field_validator("ticker")
    @classmethod
    def clean_ticker(cls, v: str) -> str:
        s = v.strip().upper()
        if not s:
            raise ValueError("ticker must not be empty")
        return s


# ==============================================================================
# Output Schemas & Payloads
# ==============================================================================


class CitationPayload(BaseModel):
    """Citation metadata identifying exact document provenance and freshness."""

    document_id: str
    source_name: str
    title: Optional[str] = None
    uri: Optional[str] = None
    snippet: Optional[str] = None
    published_at: Optional[str] = None
    ingested_at: Optional[str] = None
    as_of: Optional[str] = None

    @classmethod
    def from_domain(cls, citation: Citation) -> CitationPayload:
        return cls(
            document_id=citation.document_id,
            source_name=citation.source_name,
            title=citation.title,
            uri=citation.uri,
            snippet=citation.snippet,
            published_at=citation.freshness.published_at.isoformat() if citation.freshness.published_at else None,
            ingested_at=citation.freshness.ingested_at.isoformat() if citation.freshness.ingested_at else None,
            as_of=citation.freshness.as_of.isoformat() if citation.freshness.as_of else None,
        )


class SearchHitPayload(BaseModel):
    """Structured search hit from the Financial Filing Retrieval Service."""

    point_id: str
    chunk_id: str
    document_id: str
    score: float
    text: str
    ticker: str
    form: str
    section_key: str
    section_title: str
    subsection_title: str
    chunk_index: int
    word_count: int
    iceberg_snapshot_id: str
    citation: CitationPayload


class SearchFilingChunksOutput(BaseModel):
    """Full response payload for search_filing_chunks tool."""

    status: str = Field(..., description="'SUCCESS', 'NOT_FOUND', or 'ERROR'")
    correlation_id: str
    ticker: str
    query: str
    total_hits: int
    hits: List[SearchHitPayload] = Field(default_factory=list)
    iceberg_snapshot_id: str = ""
    qdrant_collection: str = ""
    latency_ms: float = 0.0
    error: Optional[Dict[str, Any]] = None


class QuantFeaturesPayload(BaseModel):
    """Technical indicator metrics retrieved from Feast/Redis Feature Store."""

    close_price: Optional[float] = None
    volume: Optional[float] = None
    sma_20: Optional[float] = None
    sma_50: Optional[float] = None
    sma_ratio_20_50: Optional[float] = None
    rsi_14d: Optional[float] = None
    macd_12_26: Optional[float] = None
    macd_signal_9: Optional[float] = None
    macd_histogram: Optional[float] = None
    rolling_volatility_30d: Optional[float] = None
    intraday_return_1d: Optional[float] = None


class FetchTickerQuantFeaturesOutput(BaseModel):
    """Full response payload for fetch_ticker_quant_features tool."""

    status: str = Field(..., description="'SUCCESS', 'NOT_FOUND', or 'ERROR'")
    correlation_id: str
    ticker: str
    features: Optional[QuantFeaturesPayload] = None
    raw_features: Optional[Dict[str, Any]] = None
    freshness: Dict[str, Any] = Field(default_factory=dict)
    provenance: Dict[str, Any] = Field(default_factory=dict)
    sub_10ms_sla_met: bool = False
    retrieval_latency_ms: float = 0.0
    error: Optional[Dict[str, Any]] = None


class PredictTickerDirectionOutput(BaseModel):
    """Full response payload for predict_ticker_direction tool."""

    status: str = Field(..., description="'SUCCESS', 'NOT_FOUND', 'NOT_READY', or 'ERROR'")
    correlation_id: str
    ticker: str
    predicted_direction: Optional[int] = Field(
        None, description="1 for UP / Positive direction, 0 for DOWN / Negative direction"
    )
    predicted_label: Optional[str] = Field(
        None, description="'UP' or 'DOWN'"
    )
    probability_up: Optional[float] = Field(
        None, description="Estimated class probability for positive direction [0.0 - 1.0]"
    )
    confidence: Optional[float] = Field(
        None, description="Prediction confidence score max(prob, 1 - prob)"
    )
    model_name: str = ""
    model_version: str = ""
    dataset_id: Optional[str] = None
    features_used: Optional[Dict[str, float]] = None
    prediction_horizon: str = Field(
        default="next_day_forward_1d",
        description="Target horizon of ML forecast (1-day forward return direction)",
    )
    feature_event_time: Optional[str] = Field(
        default=None,
        description="Timestamp of the historical market bar used for inference",
    )
    is_stale: bool = Field(
        default=False,
        description="Flag indicating if the feature bar is historical / stale",
    )
    warning: Optional[str] = Field(
        default=None,
        description="Governance or staleness warning",
    )
    data_mode: str = Field(
        default="HISTORICAL_BAR_ANALYSIS",
        description="'HISTORICAL_BAR_ANALYSIS' for historical market bar analysis, or 'CURRENT_PREDICTION' if live fresh bar",
    )
    stale_data_policy: str = Field(
        default="REJECT_REALTIME_CLAIM_FOR_HISTORICAL_BAR",
        description="Policy governing data freshness: historical market bars (>1d old) must not be interpreted as live streaming market data",
    )
    feature_units: Optional[Dict[str, str]] = Field(
        default=None,
        description="Units for each feature used",
    )
    inference_backend: str = Field(
        ..., description="'REAL_LIGHTGBM_MODEL', 'KSERVE_HTTP', or 'NOT_READY'"
    )
    latency_ms: float = 0.0
    error: Optional[Dict[str, Any]] = None
