# Least-privilege policy for Quant Chatbot UI (namespace: quant-system)
# Grants read-only access strictly to GATEWAY_API_KEY & FEATURE_API_KEY (NO OpenAI key).
path "secret/data/quant-edai/chatbot-ui" {
  capabilities = ["read"]
}
