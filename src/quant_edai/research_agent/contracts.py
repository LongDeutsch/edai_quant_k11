"""Shared domain contracts for the Financial Research Agent (Stack 8).

These types are the only Stack 8 application surface implemented in
Implementation A. Runtime, LLM, RAG, MCP, and adapters live in later phases
and must reuse these shapes instead of inventing parallel models.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Mapping


class ErrorCode(str, Enum):
    """Stable error codes for tool/API/domain outcomes."""

    NOT_CONFIGURED = "not_configured"
    NOT_FOUND = "not_found"
    UPSTREAM = "upstream"
    TIMEOUT = "timeout"
    INVALID_INPUT = "invalid_input"


class ReportingPeriod(str, Enum):
    """How a financial metric is aggregated for reporting."""

    ANNUAL = "annual"
    QUARTERLY = "quarterly"
    TTM = "ttm"
    POINT_IN_TIME = "point_in_time"


def _require_non_empty(name: str, value: str) -> None:
    if not value or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")


def _require_aware(name: str, value: datetime | None) -> None:
    if value is not None and value.tzinfo is None:
        raise ValueError(f"{name} must be timezone-aware when provided")


@dataclass(frozen=True)
class Freshness:
    """Provenance clocks for a fact or document.

    ``published_at`` is when the source published the information.
    ``ingested_at`` is when this platform stored it.
    ``as_of`` is the optional query/as-of instant requested by the caller.
    """

    published_at: datetime | None
    ingested_at: datetime | None
    as_of: datetime | None = None

    def __post_init__(self) -> None:
        _require_aware("published_at", self.published_at)
        _require_aware("ingested_at", self.ingested_at)
        _require_aware("as_of", self.as_of)


@dataclass(frozen=True)
class ResearchError:
    """Structured failure returned by ports instead of raising for expected gaps."""

    code: ErrorCode
    message: str
    details: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _require_non_empty("message", self.message)
        object.__setattr__(self, "details", dict(self.details))


class ResearchAgentError(Exception):
    """Raised by the composition root when the agent graph is not wired."""

    def __init__(self, error: ResearchError) -> None:
        super().__init__(error.message)
        self.error = error


@dataclass(frozen=True)
class FiscalPeriod:
    """Issuer fiscal calendar coordinates (not the OHLCV IS/OOS/TRADING split)."""

    fiscal_year: int
    fiscal_quarter: int | None = None

    def __post_init__(self) -> None:
        if self.fiscal_year < 1900:
            raise ValueError("fiscal_year must be >= 1900")
        if self.fiscal_quarter is not None and self.fiscal_quarter not in (1, 2, 3, 4):
            raise ValueError("fiscal_quarter must be 1-4 when provided")


@dataclass(frozen=True)
class FinancialMetric:
    """One named fundamental or ratio observation."""

    ticker: str
    metric: str
    value: float | None
    unit: str
    reporting_period: ReportingPeriod
    fiscal_period: FiscalPeriod | None
    source_name: str
    freshness: Freshness

    def __post_init__(self) -> None:
        _require_non_empty("ticker", self.ticker)
        _require_non_empty("metric", self.metric)
        _require_non_empty("unit", self.unit)
        _require_non_empty("source_name", self.source_name)


@dataclass(frozen=True)
class CompanyProfile:
    ticker: str
    name: str
    source_name: str
    freshness: Freshness
    sector: str | None = None
    industry: str | None = None

    def __post_init__(self) -> None:
        _require_non_empty("ticker", self.ticker)
        _require_non_empty("name", self.name)
        _require_non_empty("source_name", self.source_name)


@dataclass(frozen=True)
class Document:
    """Source-agnostic unstructured payload for a future RAG layer."""

    document_id: str
    title: str
    text: str
    source_name: str
    freshness: Freshness
    ticker: str | None = None
    uri: str | None = None
    metadata: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _require_non_empty("document_id", self.document_id)
        _require_non_empty("title", self.title)
        _require_non_empty("source_name", self.source_name)
        object.__setattr__(self, "metadata", dict(self.metadata))


@dataclass(frozen=True)
class Citation:
    document_id: str
    source_name: str
    freshness: Freshness
    title: str | None = None
    uri: str | None = None
    snippet: str | None = None

    def __post_init__(self) -> None:
        _require_non_empty("document_id", self.document_id)
        _require_non_empty("source_name", self.source_name)


@dataclass(frozen=True)
class NewsHit:
    """News/announcement metadata (not full document text)."""

    document_id: str
    headline: str
    source_name: str
    freshness: Freshness
    ticker: str | None = None
    uri: str | None = None

    def __post_init__(self) -> None:
        _require_non_empty("document_id", self.document_id)
        _require_non_empty("headline", self.headline)
        _require_non_empty("source_name", self.source_name)


def citation_from_document(document: Document, *, snippet: str | None = None) -> Citation:
    return Citation(
        document_id=document.document_id,
        source_name=document.source_name,
        freshness=document.freshness,
        title=document.title,
        uri=document.uri,
        snippet=snippet,
    )
