"""Tests for Stack 8 Implementation A contracts, ports, and composition."""

from __future__ import annotations

import ast
from datetime import datetime, timezone
from pathlib import Path

import pytest

from quant_edai.research_agent import (
    Citation,
    CompanyProfile,
    Document,
    ErrorCode,
    FinancialMetric,
    FiscalPeriod,
    Freshness,
    NewsHit,
    ReportingPeriod,
    ResearchAgentError,
    ResearchError,
    citation_from_document,
    compose,
    compose_default,
)
from quant_edai.research_agent.composition import ResearchAgentDependencies
from quant_edai.research_agent.ports import FinancialDataPort, NewsMetadataPort

PKG_ROOT = Path(__file__).resolve().parents[2] / "src" / "quant_edai" / "research_agent"
FORBIDDEN_IMPORT_PREFIXES = (
    "quant_edai.quant",
    "quant_edai.ml",
    "quant_edai.serving",
    "quant_edai.processing",
    "quant_edai.generator",
    "quant_edai.ingestion",
)


def _utc(year: int, month: int, day: int) -> datetime:
    return datetime(year, month, day, tzinfo=timezone.utc)


def test_freshness_separates_publication_and_ingestion_clocks() -> None:
    published = _utc(2026, 2, 1)
    ingested = _utc(2026, 2, 3)
    freshness = Freshness(published_at=published, ingested_at=ingested, as_of=_utc(2026, 2, 4))
    assert freshness.published_at == published
    assert freshness.ingested_at == ingested
    assert freshness.published_at != freshness.ingested_at
    assert freshness.as_of is not None


def test_freshness_rejects_naive_datetimes() -> None:
    naive = datetime(2026, 1, 1)
    with pytest.raises(ValueError, match="timezone-aware"):
        Freshness(published_at=naive, ingested_at=_utc(2026, 1, 2))


def test_financial_metric_distinguishes_identity_period_unit_and_source() -> None:
    metric = FinancialMetric(
        ticker="AAPL",
        metric="revenue",
        value=394_328_000_000.0,
        unit="USD",
        reporting_period=ReportingPeriod.ANNUAL,
        fiscal_period=FiscalPeriod(fiscal_year=2025, fiscal_quarter=None),
        source_name="placeholder_adapter",
        freshness=Freshness(published_at=_utc(2025, 10, 31), ingested_at=_utc(2025, 11, 2)),
    )
    assert metric.metric == "revenue"
    assert metric.reporting_period is ReportingPeriod.ANNUAL
    assert metric.fiscal_period is not None
    assert metric.fiscal_period.fiscal_year == 2025
    assert metric.fiscal_period.fiscal_quarter is None
    assert metric.unit == "USD"
    assert metric.source_name == "placeholder_adapter"
    assert metric.freshness.published_at is not None
    assert metric.freshness.ingested_at is not None


def test_fiscal_quarter_bounds() -> None:
    with pytest.raises(ValueError, match="fiscal_quarter"):
        FiscalPeriod(fiscal_year=2024, fiscal_quarter=5)


def test_citation_from_document_preserves_freshness() -> None:
    freshness = Freshness(published_at=_utc(2026, 1, 10), ingested_at=_utc(2026, 1, 11))
    document = Document(
        document_id="doc-1",
        title="10-K excerpt",
        text="Risk factors...",
        source_name="filing_store",
        freshness=freshness,
        ticker="MSFT",
        uri="https://example.invalid/msft-10k",
    )
    citation = citation_from_document(document, snippet="Risk factors")
    assert isinstance(citation, Citation)
    assert citation.document_id == "doc-1"
    assert citation.freshness == freshness
    assert citation.snippet == "Risk factors"


def test_research_error_codes() -> None:
    err = ResearchError(code=ErrorCode.NOT_CONFIGURED, message="no adapter", details={"port": "financial"})
    assert err.code is ErrorCode.NOT_CONFIGURED
    assert err.details["port"] == "financial"


class _StubFinancial:
    def get_company(self, ticker: str) -> CompanyProfile | ResearchError:
        if not ticker:
            return ResearchError(code=ErrorCode.INVALID_INPUT, message="ticker required")
        return CompanyProfile(
            ticker=ticker,
            name="Stub Co",
            source_name="test",
            freshness=Freshness(published_at=_utc(2026, 1, 1), ingested_at=_utc(2026, 1, 2)),
        )

    def get_metrics(self, ticker: str, *, metric_names=None, as_of=None):
        return ResearchError(code=ErrorCode.NOT_CONFIGURED, message="metrics not wired")

    def compare(self, tickers, *, metric_names=None, as_of=None):
        return ResearchError(code=ErrorCode.NOT_CONFIGURED, message="compare not wired")


class _StubNews:
    def search(self, *, ticker=None, query=None, since=None, limit=10):
        return (
            NewsHit(
                document_id="n1",
                headline="Stub headline",
                source_name="test",
                freshness=Freshness(published_at=_utc(2026, 3, 1), ingested_at=_utc(2026, 3, 2)),
                ticker=ticker,
            ),
        )


def test_compose_accepts_injected_ports_without_adapters() -> None:
    financial: FinancialDataPort = _StubFinancial()
    news: NewsMetadataPort = _StubNews()
    deps = compose(financial_data=financial, news_metadata=news)
    assert isinstance(deps, ResearchAgentDependencies)
    profile = deps.financial_data.get_company("NVDA")
    assert isinstance(profile, CompanyProfile)
    assert profile.ticker == "NVDA"
    hits = deps.news_metadata.search(ticker="NVDA")
    assert not isinstance(hits, ResearchError)
    assert hits[0].headline == "Stub headline"


def test_compose_default_does_not_fabricate_financial_facts() -> None:
    with pytest.raises(ResearchAgentError) as exc:
        compose_default()
    assert exc.value.error.code is ErrorCode.NOT_CONFIGURED
    assert "adapters are not configured" in exc.value.error.message.lower()


def test_research_agent_package_does_not_import_quant_ml_or_serving() -> None:
    imported: list[str] = []
    for path in PKG_ROOT.glob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.append(node.module)
    leaked = [
        name
        for name in imported
        if any(name == prefix or name.startswith(prefix + ".") for prefix in FORBIDDEN_IMPORT_PREFIXES)
    ]
    assert leaked == []
