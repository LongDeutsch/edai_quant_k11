# A/B Testing Report — Multi-ModelConfig Agent Comparison on GKE (M2-50)

- **Timestamp (UTC):** `2026-12-27T09:19:07.886854+00:00`
- **Tickers Evaluated:** `AAPL, NVDA, MSFT`

| Variant | Agent | ModelConfig | Model | Success (Grounded) | Avg Latency (ms) | p50 Latency (ms) |
| :--- | :--- | :--- | :--- | :---: | :---: | :---: |
| `variant_a_prod` | `quant-features-agent` | `agentgateway-gpt-4o-mini` | `gpt-4o-mini` | 3/3 | 4192.06 | 4071.07 |
| `variant_b_canary` | `quant-features-agent-canary` | `agentgateway-gpt-4-1-mini` | `gpt-4.1-mini` | 3/3 | 3411.32 | 3473.95 |
