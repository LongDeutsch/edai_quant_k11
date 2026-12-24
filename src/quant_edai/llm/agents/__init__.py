"""Multi-agent helper modules for Quant EDAI Stack C.

Planned runtime agents (deployed via kagent CRDs in Stage 3):
- Agent 1 (Quant Features): calls ``fetch_ticker_quant_features`` via AgentGateway MCP.
- Agent 2 (Research & ML): calls ``predict_ticker_direction`` and ``search_filing_chunks`` via MCP.
- Coordinator: invokes Agent 1 and Agent 2 over A2A to synthesize a structured investment memo.

Shared domain contracts are re-exported from ``quant_edai.research_agent.contracts``.
"""

from quant_edai.research_agent.contracts import (
    Citation,
    ErrorCode,
    Freshness,
    ResearchError,
)

__all__ = [
    "Citation",
    "ErrorCode",
    "Freshness",
    "ResearchError",
]
