# A/B Testing Report — LLM Weighted Routing on AgentGateway v1.7.0 (M2-51)

- **Timestamp (UTC):** `2026-12-27T09:18:44.751532+00:00`
- **Gateway Route:** `POST /ab/v1/chat/completions` (configured weight: `50% gpt-4o-mini` / `50% gpt-4.1-mini`)
- **Total / Successful Requests:** `20 / 20`

| Variant | Requests | Observed Share (%) | p50 Latency (ms) | Avg Latency (ms) | Total Tokens |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `gpt-4.1-mini` | 8 | 40.0% | 1089.08 | 1095.57 | 240 |
| `gpt-4o-mini` | 12 | 60.0% | 983.59 | 1149.67 | 360 |
