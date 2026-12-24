"""LLM serving and multi-agent support package for Quant EDAI (Stack C).

Runtime control plane is ``kagent`` (CRD ``kagent.dev/v1alpha2``) routing all LLM,
MCP, and A2A calls through AgentGateway. Domain contracts (``Citation``,
``ErrorCode``, ``Freshness``, ``ResearchError``) are reused from
``quant_edai.research_agent.contracts`` without duplication.
"""
