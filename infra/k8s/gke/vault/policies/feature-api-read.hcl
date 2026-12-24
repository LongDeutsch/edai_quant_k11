# Least-privilege policy for Quant Feature Fetch API (namespace: kserve-inference)
# Grants read-only access strictly to feature-api secrets (REDIS_URL, FEATURE_API_KEY).
path "secret/data/quant-edai/feature-api" {
  capabilities = ["read"]
}
