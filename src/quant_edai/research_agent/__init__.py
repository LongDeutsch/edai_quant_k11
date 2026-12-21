"""Financial Fundamental & News Research Agent (Stack 8).

Implementation A: domain contracts, inbound ports, and an unwired composition
root. LLM client, RAG, MCP, Agent Runtime, and UI are not implemented here.
"""

from quant_edai.research_agent.composition import (
    ResearchAgentDependencies,
    compose,
    compose_default,
)
from quant_edai.research_agent.contracts import (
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
)
from quant_edai.research_agent.ports import FinancialDataPort, NewsMetadataPort

__all__ = [
    "Citation",
    "CompanyProfile",
    "Document",
    "ErrorCode",
    "FinancialDataPort",
    "FinancialMetric",
    "FiscalPeriod",
    "Freshness",
    "NewsHit",
    "NewsMetadataPort",
    "ReportingPeriod",
    "ResearchAgentDependencies",
    "ResearchAgentError",
    "ResearchError",
    "citation_from_document",
    "compose",
    "compose_default",
]
