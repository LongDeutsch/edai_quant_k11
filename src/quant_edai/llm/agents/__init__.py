"""Multi-agent helper modules for Quant EDAI Stack C.

Runtime control plane is ``kagent`` v0.7.2 (CRD ``kagent.dev/v1alpha2``) routing all
LLM, MCP, and A2A calls through AgentGateway v1.7.0.
"""

from quant_edai.llm.agents.a2a_client import GatewayA2AClient
from quant_edai.llm.agents.coordinator import (
    FEATURES_AGENT_NAME,
    RESEARCH_AGENT_NAME,
    QuantCoordinator,
)
from quant_edai.llm.agents.prompts import (
    COORDINATOR_SYSTEM_PROMPT,
    FEATURES_AGENT_SYSTEM_PROMPT,
    PROMPT_VERSION,
    RESEARCH_AGENT_SYSTEM_PROMPT,
)
from quant_edai.llm.agents.schemas import (
    A2ATaskRequest,
    A2ATaskResponse,
    Citation,
    ErrorCode,
    Freshness,
    InvestmentMemo,
    ResearchError,
    WarmupCheckResult,
    WarmupReport,
)
from quant_edai.llm.agents.warmup import AgentWarmupPool

__all__ = [
    "A2ATaskRequest",
    "A2ATaskResponse",
    "AgentWarmupPool",
    "COORDINATOR_SYSTEM_PROMPT",
    "Citation",
    "ErrorCode",
    "FEATURES_AGENT_NAME",
    "FEATURES_AGENT_SYSTEM_PROMPT",
    "Freshness",
    "GatewayA2AClient",
    "InvestmentMemo",
    "PROMPT_VERSION",
    "QuantCoordinator",
    "RESEARCH_AGENT_NAME",
    "RESEARCH_AGENT_SYSTEM_PROMPT",
    "ResearchError",
    "WarmupCheckResult",
    "WarmupReport",
]
