#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — In-Cluster CD Smoke & Security Verification (Phase 0 / Stage 6)
# ==============================================================================
# Runs ephemeral Python verification pods INSIDE GKE with exact Dataplane V2
# NetworkPolicy-permitted labels (ZERO fixed-port `kubectl port-forward`!).
#
# Checks verified:
#   1. Feature API (:8000): /health/ready=200, unauth=401, auth AAPL=200
#   2. Chatbot UI (:8501):  /_stcore/health=200, zero OPENAI_API_KEY in pod env
#   3. AgentGateway (:3000): unauth=401, Bearer GATEWAY_API_KEY=200
#   4. MCP Server (:8005):  /health/ready=200, unauth /sse=401, auth MCP_API_KEY=200
#   5. Retrieval (:8001) & Qdrant (:6333): /v1/retrieval/ready=200, points_count==733
#   6. Inference (:8080):   /v2/health/ready=200
#   7. (Optional) Data VM Feature API (:8000) via VM_INTERNAL_IP: 401/200
#   8. (Optional) Ingress HTTPS via LB IP: 401/200
#
# Required env vars:
#   FEATURE_API_KEY, GATEWAY_API_KEY, MCP_API_KEY
# Optional env vars:
#   VERIFY_TICKER (default: AAPL), EXPECTED_QDRANT_POINTS (default: 733),
#   SMOKE_IMAGE (default: python:3.11-slim),
#   VM_INTERNAL_IP, INGRESS_BASIC_AUTH_USER (default: quantadmin),
#   INGRESS_BASIC_AUTH_PASSWORD
# ==============================================================================

set -euo pipefail

VERIFY_TICKER="${VERIFY_TICKER:-AAPL}"
EXPECTED_QDRANT_POINTS="${EXPECTED_QDRANT_POINTS:-733}"
SMOKE_IMAGE="${SMOKE_IMAGE:-python:3.11-slim}"
BASIC_USER="${INGRESS_BASIC_AUTH_USER:-quantadmin}"
RUN_ID="$(date +%s)-$$"

for req_var in FEATURE_API_KEY GATEWAY_API_KEY MCP_API_KEY; do
  if [[ -z "${!req_var:-}" ]]; then
    echo "[ERROR] Missing required env var: ${req_var}" >&2
    exit 1
  fi
done

run_smoke_pod() {
  local pod_name="$1"
  local labels="$2"
  local py_script="$3"
  shift 3

  kubectl -n quant-system run "${pod_name}" \
    --rm -i --restart=Never \
    --image="${SMOKE_IMAGE}" \
    --labels="${labels}" \
    "$@" \
    -- python -c "${py_script}"
}

echo "==> [1/6] In-cluster check (label app=quant-mcp): Feature API, Retrieval, Qdrant, Inference..."
run_smoke_pod "smoke-mcp-${RUN_ID}" "app=quant-mcp,quant-edai.io/smoke=true" '
import json, os, sys, urllib.error, urllib.request

def get_code(url, headers=None):
    req = urllib.request.Request(url, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=8) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="ignore")

# 1. Feature API
fapi = "http://quant-feature-fetch-api.kserve-inference.svc.cluster.local:8000"
c, _ = get_code(f"{fapi}/health/ready")
assert c == 200, f"Feature API /health/ready expected 200, got {c}"
c, _ = get_code(f"{fapi}/v1/features/" + os.environ["VERIFY_TICKER"])
assert c == 401, f"Feature API unauth expected 401, got {c}"
c, body = get_code(f"{fapi}/v1/features/" + os.environ["VERIFY_TICKER"], {"X-API-Key": os.environ["FEATURE_API_KEY"]})
assert c == 200 and json.loads(body).get("status") == "SUCCESS", f"Feature API auth failed: {c}"
print("[OK] Feature API: ready=200, unauth=401, auth=200")

# 2. Retrieval & Qdrant
ret = "http://quant-retrieval.quant-system.svc.cluster.local:8001"
c, _ = get_code(f"{ret}/v1/retrieval/ready")
assert c == 200, f"Retrieval /v1/retrieval/ready expected 200, got {c}"
qdr = "http://qdrant.quant-system.svc.cluster.local:6333"
c, body = get_code(f"{qdr}/collections/financial_filings_en_active")
assert c == 200, f"Qdrant alias expected 200, got {c}"
pts = json.loads(body)["result"]["points_count"]
expected_pts = int(os.environ["EXPECTED_QDRANT_POINTS"])
assert pts == expected_pts, f"Qdrant points_count expected {expected_pts}, got {pts}"
print(f"[OK] Retrieval ready=200 & Qdrant points_count={pts}")

# 3. Inference (KServe v2)
inf = "http://quant-inference.kserve-inference.svc.cluster.local:8080"
c, _ = get_code(f"{inf}/v2/health/ready")
assert c == 200, f"Inference /v2/health/ready expected 200, got {c}"
print("[OK] Inference /v2/health/ready=200")
' \
  --env="VERIFY_TICKER=${VERIFY_TICKER}" \
  --env="EXPECTED_QDRANT_POINTS=${EXPECTED_QDRANT_POINTS}" \
  --env="FEATURE_API_KEY=${FEATURE_API_KEY}"

echo "==> [2/6] In-cluster check (label app=agentgateway): MCP Server 401/200 & ready..."
run_smoke_pod "smoke-agw-${RUN_ID}" "app=agentgateway,quant-edai.io/smoke=true" '
import os, urllib.error, urllib.request

def get_code(url, headers=None, timeout=5):
    req = urllib.request.Request(url, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code

mcp = "http://quant-mcp.quant-system.svc.cluster.local:8005"
assert get_code(f"{mcp}/health/ready") == 200, "MCP /health/ready failed"
assert get_code(f"{mcp}/sse") == 401, "MCP /sse without X-API-Key must return 401"
req = urllib.request.Request(f"{mcp}/sse", headers={"X-API-Key": os.environ["MCP_API_KEY"]})
with urllib.request.urlopen(req, timeout=5) as r:
    assert r.status == 200, f"MCP /sse auth expected 200, got {r.status}"
print("[OK] MCP Server: ready=200, unauth /sse=401, auth /sse=200")
' \
  --env="MCP_API_KEY=${MCP_API_KEY}"

echo "==> [3/6] In-cluster check (label quant-edai.io/role=agent): AgentGateway 401/200..."
run_smoke_pod "smoke-agent-${RUN_ID}" "quant-edai.io/role=agent,quant-edai.io/smoke=true" '
import os, urllib.error, urllib.request

def get_code(url, headers=None):
    req = urllib.request.Request(url, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=8) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code

agw = "http://agentgateway.quant-system.svc.cluster.local:3000"
assert get_code(f"{agw}/v1/models") == 401, "AgentGateway unauth expected 401"
assert get_code(f"{agw}/v1/models", {"Authorization": "Bearer " + os.environ["GATEWAY_API_KEY"]}) == 200, "AgentGateway auth expected 200"
print("[OK] AgentGateway: unauth=401, Bearer auth=200")
' \
  --env="GATEWAY_API_KEY=${GATEWAY_API_KEY}"

echo "==> [4/6] Chatbot UI health & secret isolation (zero OPENAI_API_KEY)..."
UI_POD="$(kubectl -n quant-system get pods -l app=quant-chatbot-ui -o jsonpath='{.items[0].metadata.name}')"
kubectl -n quant-system exec "${UI_POD}" -c chatbot-ui -- \
  python -c "import os, urllib.request; assert 'OPENAI_API_KEY' not in os.environ, 'LEAK: OPENAI_API_KEY in UI pod!'; assert urllib.request.urlopen('http://127.0.0.1:8501/_stcore/health', timeout=3).status == 200; print('[OK] Chatbot UI: health=200 & zero OPENAI_API_KEY')"

echo "==> [5/6] Optional Data VM Feature API check via internal IP..."
if [[ -n "${VM_INTERNAL_IP:-}" ]]; then
  UNAUTH_VM="$(curl -s -o /dev/null -w "%{http_code}" "http://${VM_INTERNAL_IP}:8000/v1/features/${VERIFY_TICKER}")"
  AUTH_VM="$(curl -s -o /dev/null -w "%{http_code}" -H "X-API-Key: ${FEATURE_API_KEY}" "http://${VM_INTERNAL_IP}:8000/v1/features/${VERIFY_TICKER}")"
  test "${UNAUTH_VM}" = "401" || { echo "[ERROR] VM Feature API unauth expected 401, got ${UNAUTH_VM}" >&2; exit 1; }
  test "${AUTH_VM}" = "200" || { echo "[ERROR] VM Feature API auth expected 200, got ${AUTH_VM}" >&2; exit 1; }
  echo "[OK] Data VM Feature API (${VM_INTERNAL_IP}:8000): unauth=401, auth=200"
else
  echo "    [SKIP] VM_INTERNAL_IP not set."
fi

echo "==> [6/6] Optional NGINX Ingress HTTPS check..."
LB_IP="$(kubectl -n ingress-nginx get svc ingress-nginx-controller -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>/dev/null || true)"
if [[ -n "${LB_IP}" && -n "${INGRESS_BASIC_AUTH_PASSWORD:-}" ]]; then
  HOST="quant.${LB_IP}.sslip.io"
  UNAUTH_ING="$(curl -sk -o /dev/null -w "%{http_code}" "https://${HOST}/_stcore/health")"
  AUTH_ING="$(curl -sk -u "${BASIC_USER}:${INGRESS_BASIC_AUTH_PASSWORD}" -o /dev/null -w "%{http_code}" "https://${HOST}/_stcore/health")"
  test "${UNAUTH_ING}" = "401" || { echo "[ERROR] Ingress unauth expected 401, got ${UNAUTH_ING}" >&2; exit 1; }
  test "${AUTH_ING}" = "200" || { echo "[ERROR] Ingress auth expected 200, got ${AUTH_ING}" >&2; exit 1; }
  echo "[OK] Ingress HTTPS (${HOST}): unauth=401, Basic Auth=200"
else
  echo "    [SKIP] Ingress LB IP or INGRESS_BASIC_AUTH_PASSWORD not set."
fi

echo ""
echo "[OK] All in-cluster CD smoke & security checks PASSED."
