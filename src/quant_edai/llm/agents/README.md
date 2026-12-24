# `src/quant_edai/llm/agents`

Package hỗ trợ tầng Multi-Agent cho **Stack C** (triển khai trên GKE cùng `kagent` v0.7.2 và `aregistry`).

- **Runtime chính:** `kagent` CRD (`kagent.dev/v1alpha2`) định tuyến mọi lời gọi LLM, MCP và A2A qua `AgentGateway`.
- **Tái sử dụng contract:** Import trực tiếp `Citation`, `ErrorCode`, `Freshness`, `ResearchError` từ `quant_edai.research_agent.contracts` (không nhân đôi schema).
- **Hướng dẫn vận hành cloud:** xem [docs/LLM_SERVING_RUNBOOK.md](../../../../docs/LLM_SERVING_RUNBOOK.md).
