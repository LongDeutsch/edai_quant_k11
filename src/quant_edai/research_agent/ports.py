"""Inbound ports for a future Single Agent runtime (dependency inversion).

Agent Runtime (Implementation C) must depend on these Protocols.
ClickHouse, MinIO, object stores, and any later LLM/vector clients belong in
adapters and are not defined here.
"""

from __future__ import annotations

from datetime import datetime
from typing import Protocol, Sequence

from quant_edai.research_agent.contracts import (
    CompanyProfile,
    FinancialMetric,
    NewsHit,
    ResearchError,
)


class FinancialDataPort(Protocol):
    """Structured company and fundamentals access."""

    def get_company(self, ticker: str) -> CompanyProfile | ResearchError:
        """Return a company profile or a structured error."""

    def get_metrics(
        self,
        ticker: str,
        *,
        metric_names: Sequence[str] | None = None,
        as_of: datetime | None = None,
    ) -> Sequence[FinancialMetric] | ResearchError:
        """Return metrics for one ticker. Empty metric_names means adapter default set."""

    def compare(
        self,
        tickers: Sequence[str],
        *,
        metric_names: Sequence[str] | None = None,
        as_of: datetime | None = None,
    ) -> Sequence[FinancialMetric] | ResearchError:
        """Return comparable metrics across tickers."""


class NewsMetadataPort(Protocol):
    """News/announcement catalog search (metadata, not vector search)."""

    def search(
        self,
        *,
        ticker: str | None = None,
        query: str | None = None,
        since: datetime | None = None,
        limit: int = 10,
    ) -> Sequence[NewsHit] | ResearchError:
        """Return news metadata hits or a structured error."""
