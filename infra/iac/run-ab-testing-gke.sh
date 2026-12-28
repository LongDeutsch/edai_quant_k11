#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Stage 5 Live A/B Testing on GKE (M2-50 A/B Agent & M2-51 A/B LLM)
# ==============================================================================
# Runs TWO live A/B experiments against AgentGateway v1.7.0 + kagent on GKE:
#   1. A/B LLM Weighted Traffic Splitting (/ab/v1):
#      50% gpt-4o-mini vs 50% gpt-4.1-nano across 20 real OpenAI requests.
#      Outputs: evidence/ab_testing/ab_llm_gateway_report.{json,md}
#   2. A/B Agent Multi-ModelConfig Comparison (/a2a/*):
#      Variant A (quant-features-agent / agentgateway-gpt-4o-mini) vs
#      Variant B (quant-features-agent-canary / agentgateway-gpt-4-1-nano)
#      across AAPL, NVDA, MSFT with real MCP online features.
#      Outputs: evidence/ab_testing/ab_agent_comparison_report.{json,md}
# ==============================================================================

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TF_PROD="${REPO_ROOT}/infra/terraform/environments/prod"
OUT_DIR="${REPO_ROOT}/evidence/ab_testing"
mkdir -p "${OUT_DIR}"

GKE_CLUSTER="$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_name)"
GKE_ZONE="$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_zone)"
PROJECT_ID="$(terraform -chdir="${TF_PROD}" output -raw project_id)"

gcloud container clusters get-credentials "${GKE_CLUSTER}" --zone "${GKE_ZONE}" --project "${PROJECT_ID}"

echo "==> [1/4] Cập nhật AgentGateway (50/50 weighted /ab/v1 + gpt-4.1-mini + A2A canary)..."
kubectl apply -f "${REPO_ROOT}/infra/k8s/gke/agentgateway_stack_c_gke.yaml"
kubectl -n quant-system rollout restart deploy/agentgateway
kubectl -n quant-system rollout status deploy/agentgateway --timeout=180s

echo "==> [2/4] Triển khai ModelConfig Canary (agentgateway-gpt-4-1-mini) & Agent Canary..."
kubectl apply -f "${REPO_ROOT}/configs/llm/kagent/model_config_ab_canary.yaml"
kubectl apply -f "${REPO_ROOT}/configs/llm/kagent/agent_features_ab_canary.yaml"
for _ in $(seq 1 30); do
  if kubectl -n quant-system get deploy quant-features-agent-canary >/dev/null 2>&1; then
    break
  fi
  sleep 3
done
# AgentGateway vừa restart ở bước [1/4] nên cần refresh MCP session cho cả 2 agent A/B
# (tránh lỗi stale session: "Received request before initialization was complete")
kubectl -n quant-system rollout restart deploy/quant-features-agent deploy/quant-features-agent-canary
kubectl -n quant-system rollout status deploy/quant-features-agent --timeout=180s
kubectl -n quant-system rollout status deploy/quant-features-agent-canary --timeout=180s
kubectl -n quant-system get modelconfig,agent | tee "${OUT_DIR}/kagent_ab_resources.txt"

GW_KEY="$(kubectl -n quant-system get secret agentgateway-secrets -o jsonpath='{.data.gateway_api_key}' | base64 -d)"

kubectl -n quant-system port-forward svc/agentgateway 13001:3000 >/tmp/s5_ab_gw.log 2>&1 &
PF_PID=$!
trap 'kill "${PF_PID}" 2>/dev/null || true' EXIT
sleep 4

echo "==> [3/4] Chạy A/B LLM Weighted Routing (20 requests tới /ab/v1/chat/completions)..."
PYTHONPATH="${REPO_ROOT}/src" "${REPO_ROOT}/.venv/bin/python" - "${GW_KEY}" "${OUT_DIR}" <<'PY'
import json, statistics, sys, time, httpx
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

gw_key, out_dir = sys.argv[1], Path(sys.argv[2])
url = "http://127.0.0.1:13001/ab/v1/chat/completions"
headers = {"Authorization": f"Bearer {gw_key}", "Content-Type": "application/json"}

records = []
with httpx.Client(timeout=45.0) as client:
    for i in range(1, 21):
        t0 = time.perf_counter()
        resp = client.post(
            url,
            headers=headers,
            json={
                "model": "gpt-4o-mini",
                "max_tokens": 20,
                "temperature": 0.0,
                "messages": [{"role": "user", "content": f"Request #{i}: Reply with one word: BULLISH or BEARISH for AAPL."}],
            },
        )
        lat_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        body = resp.json() if resp.status_code == 200 else {"error": resp.text[:200]}
        model_served = body.get("model", "unknown")
        bucket = "gpt-4.1-mini" if "4.1-mini" in model_served else ("gpt-4o-mini" if "4o-mini" in model_served else model_served)
        usage = body.get("usage") or {}
        records.append({
            "request_id": i,
            "http_status": resp.status_code,
            "model_served": model_served,
            "variant": bucket,
            "latency_ms": lat_ms,
            "prompt_tokens": usage.get("prompt_tokens", 0),
            "completion_tokens": usage.get("completion_tokens", 0),
        })

counts = Counter(r["variant"] for r in records if r["http_status"] == 200)
total_ok = sum(counts.values())
by_variant = {}
for v in sorted(counts):
    lats = [r["latency_ms"] for r in records if r["variant"] == v and r["http_status"] == 200]
    toks = sum(r["prompt_tokens"] + r["completion_tokens"] for r in records if r["variant"] == v)
    by_variant[v] = {
        "requests": counts[v],
        "traffic_share_pct": round(counts[v] * 100.0 / max(total_ok, 1), 2),
        "latency_p50_ms": round(statistics.median(lats), 2),
        "latency_avg_ms": round(statistics.mean(lats), 2),
        "total_tokens": toks,
    }

report = {
    "experiment": "M2-51_AgentGateway_LLM_Weighted_AB_Split",
    "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    "gateway_route": "/ab/v1/chat/completions",
    "configured_weights": {"gpt-4o-mini": 50, "gpt-4.1-mini": 50},
    "total_requests": len(records),
    "successful_requests": total_ok,
    "variant_summary": by_variant,
    "both_variants_served": ("gpt-4o-mini" in counts and "gpt-4.1-mini" in counts),
    "requests": records,
}
(out_dir / "ab_llm_gateway_report.json").write_text(json.dumps(report, indent=2))

md_lines = [
    "# A/B Testing Report — LLM Weighted Routing on AgentGateway v1.7.0 (M2-51)",
    "",
    f"- **Timestamp (UTC):** `{report['timestamp_utc']}`",
    "- **Gateway Route:** `POST /ab/v1/chat/completions` (configured weight: `50% gpt-4o-mini` / `50% gpt-4.1-mini`)",
    f"- **Total / Successful Requests:** `{report['total_requests']} / {report['successful_requests']}`",
    "",
    "| Variant | Requests | Observed Share (%) | p50 Latency (ms) | Avg Latency (ms) | Total Tokens |",
    "| :--- | :---: | :---: | :---: | :---: | :---: |",
]
for v, s in by_variant.items():
    md_lines.append(f"| `{v}` | {s['requests']} | {s['traffic_share_pct']}% | {s['latency_p50_ms']} | {s['latency_avg_ms']} | {s['total_tokens']} |")
(out_dir / "ab_llm_gateway_report.md").write_text("\n".join(md_lines) + "\n")

print(json.dumps(report["variant_summary"], indent=2))
assert report["successful_requests"] == 20, f"Expected 20/20 HTTP 200, got {total_ok}"
assert report["both_variants_served"], f"Weighted routing did not hit both models: {counts}"
PY

echo "==> [4/4] Chạy A/B Agent Multi-ModelConfig Comparison (Variant A gpt-4o-mini vs Variant B gpt-4.1-mini)..."
PYTHONPATH="${REPO_ROOT}/src" "${REPO_ROOT}/.venv/bin/python" - "${GW_KEY}" "${OUT_DIR}" <<'PY'
import asyncio, json, statistics, sys, time, uuid
from datetime import datetime, timezone
from pathlib import Path
from quant_edai.llm.agents import A2ATaskRequest, GatewayA2AClient

gw_key, out_dir = sys.argv[1], Path(sys.argv[2])
tickers = ["AAPL", "NVDA", "MSFT"]
variants = [
    ("variant_a_prod", "quant-features-agent", "agentgateway-gpt-4o-mini", "gpt-4o-mini"),
    ("variant_b_canary", "quant-features-agent-canary", "agentgateway-gpt-4-1-mini", "gpt-4.1-mini"),
]

async def run():
    client = GatewayA2AClient("http://127.0.0.1:13001", gw_key, timeout_sec=60.0)
    trials = []
    for ticker in tickers:
        for v_id, agent_name, mc_name, model_name in variants:
            req = A2ATaskRequest(
                task_id=f"ab-{v_id}-{ticker}-{uuid.uuid4().hex[:6]}",
                target_agent=agent_name,
                ticker=ticker,
                query=f"Fetch latest quantitative technical features (close price, RSI, SMA) for {ticker} and summarize in 2 sentences.",
                correlation_id=f"ab-{ticker}",
            )
            t0 = time.perf_counter()
            resp = await client.send_task(req)
            lat_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            has_numeric = any(ch.isdigit() for ch in resp.content)
            trials.append({
                "ticker": ticker,
                "variant": v_id,
                "agent": agent_name,
                "model_config": mc_name,
                "model": model_name,
                "status": resp.status,
                "latency_ms": lat_ms,
                "grounded_numbers": has_numeric,
                "response_snippet": resp.content[:300],
            })
            print(f"  [{v_id}] {ticker} -> {resp.status} ({lat_ms}ms) | {resp.content[:90]}")

    summary = {}
    for v_id, agent_name, mc_name, model_name in variants:
        v_trials = [t for t in trials if t["variant"] == v_id]
        lats = [t["latency_ms"] for t in v_trials]
        ok_n = sum(1 for t in v_trials if t["status"] == "SUCCESS" and t["grounded_numbers"])
        summary[v_id] = {
            "agent": agent_name,
            "model_config": mc_name,
            "model": model_name,
            "total_trials": len(v_trials),
            "success_grounded": ok_n,
            "avg_latency_ms": round(statistics.mean(lats), 2),
            "p50_latency_ms": round(statistics.median(lats), 2),
        }

    report = {
        "experiment": "M2-50_kagent_Multi_ModelConfig_AB_Agent_Comparison",
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "tickers": tickers,
        "summary": summary,
        "all_trials_passed": all(t["status"] == "SUCCESS" and t["grounded_numbers"] for t in trials),
        "trials": trials,
    }
    (out_dir / "ab_agent_comparison_report.json").write_text(json.dumps(report, indent=2))

    md_lines = [
        "# A/B Testing Report — Multi-ModelConfig Agent Comparison on GKE (M2-50)",
        "",
        f"- **Timestamp (UTC):** `{report['timestamp_utc']}`",
        f"- **Tickers Evaluated:** `{', '.join(tickers)}`",
        "",
        "| Variant | Agent | ModelConfig | Model | Success (Grounded) | Avg Latency (ms) | p50 Latency (ms) |",
        "| :--- | :--- | :--- | :--- | :---: | :---: | :---: |",
    ]
    for v_id, s in summary.items():
        md_lines.append(
            f"| `{v_id}` | `{s['agent']}` | `{s['model_config']}` | `{s['model']}` | {s['success_grounded']}/{s['total_trials']} | {s['avg_latency_ms']} | {s['p50_latency_ms']} |"
        )
    (out_dir / "ab_agent_comparison_report.md").write_text("\n".join(md_lines) + "\n")
    assert report["all_trials_passed"], f"Some A/B agent trial failed: {trials}"

asyncio.run(run())
PY

echo "[OK] Stage 5 A/B LLM (M2-51) & A/B Agent (M2-50) live testing PASSED!"
