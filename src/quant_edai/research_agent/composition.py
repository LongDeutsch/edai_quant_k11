"""Composition root: the only place that should bind ports to adapters.

Implementation A has no adapters. ``compose`` accepts injected ports (tests
and later phases). ``compose_default`` refuses to invent fake financial data.
"""

from __future__ import annotations

from dataclasses import dataclass

from quant_edai.research_agent.contracts import (
    ErrorCode,
    ResearchAgentError,
    ResearchError,
)
from quant_edai.research_agent.ports import FinancialDataPort, NewsMetadataPort


@dataclass(frozen=True)
class ResearchAgentDependencies:
    """Port bundle a future Agent Runtime will receive.

    Do not add ClickHouse/Qdrant/LLM client types here.
    """

    financial_data: FinancialDataPort
    news_metadata: NewsMetadataPort


def compose(
    *,
    financial_data: FinancialDataPort,
    news_metadata: NewsMetadataPort,
) -> ResearchAgentDependencies:
    """Explicit wiring used by tests and by later adapter composition."""
    return ResearchAgentDependencies(
        financial_data=financial_data,
        news_metadata=news_metadata,
    )


def compose_default() -> ResearchAgentDependencies:
    """Application default graph. Not wired until adapters exist."""
    raise ResearchAgentError(
        ResearchError(
            code=ErrorCode.NOT_CONFIGURED,
            message=(
                "Research Agent adapters are not configured. Implementation A "
                "ships contracts and ports only; inject FinancialDataPort and "
                "NewsMetadataPort via compose() after data sources are chosen."
            ),
            details={"phase": "implementation_a"},
        )
    )
