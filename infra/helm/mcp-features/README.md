# `mcp-features` Helm Chart

Helm chart triển khai Quant EDAI MCP Server (`quant-mcp.quant-system.svc.cluster.local:8005`, SSE transport + `MCP_API_KEY`, 3 tools) lên GKE Stack C.

- **Lint:** `helm lint infra/helm/mcp-features`
- **Deploy atomic:** `helm upgrade --install mcp-features infra/helm/mcp-features --namespace quant-system --atomic --timeout 5m --set image.repository=<AR_REPO>/mcp-features --set image.tag=<GIT_SHA>`
- **Hướng dẫn đầy đủ:** xem [docs/LLM_SERVING_RUNBOOK.md](../../../docs/LLM_SERVING_RUNBOOK.md).
