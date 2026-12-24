# Least-privilege policy for AgentGateway v1.7.0 (namespace: quant-system)
# Sole workload allowed to read OPENAI_API_KEY (llm_upstream_api_key) & gateway keys.
path "secret/data/quant-edai/agentgateway" {
  capabilities = ["read"]
}
