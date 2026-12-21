#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Batch B (LLM Gateway + Chatbot UI + NGINX Ingress) Verifier
# ==============================================================================
# Offline (0 đồng):
#   1. Tách LLM_ROUTE_NAME & LLM_UPSTREAM_MODEL; giữ local qwen2.5:7b -> ctx8k
#   2. Chatbot UI độc lập, page 5 local defaults, Dockerfile COPY serving/__init__.py
#   3. 3 GKE manifests: Secret isolation, Admin UI 127.0.0.1, limit-rps 30,
#      WebSocket 180s (429 lấy từ Helm limit-req-status-code, không annotation giả)
#   4. Scripts + Makefile (iac-check, live verify, destroy teardown LB)
#   5. docker compose local Ollama default
#
# Live (khi GKE Batch B đang chạy):
#   bash infra/iac/verify-batch-b.sh --live
#     - pods Ready, UI không có OPENAI_API_KEY
#     - HTTPS 401 / 200 / 429
#     - Feature API AAPL qua ClusterIP
#
# Usage:
#   bash infra/iac/verify-batch-b.sh
#   bash infra/iac/verify-batch-b.sh --live
# ==============================================================================

set -u

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PASS=0
FAIL=0
LIVE_MODE=0
if [[ "${1:-}" == "--live" ]]; then
  LIVE_MODE=1
fi

ok()   { echo "[OK]   $1"; PASS=$((PASS + 1)); }
fail() { echo "[FAIL] $1"; FAIL=$((FAIL + 1)); }

echo "=== 1. Kiểm tra tham số hóa AgentGateway (Local Ollama + Cloud OpenAI) ==="
AGW_CFG="${REPO_ROOT}/infra/agentgateway/config.yaml"
AGW_COMPOSE="${REPO_ROOT}/infra/docker-compose.agentgateway.yml"
if grep -q 'name: "qwen2.5:7b"' "${AGW_CFG}" \
  && grep -q 'model: "qwen2.5:7b-ctx8k"' "${AGW_CFG}" \
  && grep -q 'LLM_ROUTE_NAME' "${AGW_CFG}" \
  && grep -q 'LLM_UPSTREAM_MODEL' "${AGW_CFG}" \
  && grep -q 'LLM_UPSTREAM_API_KEY' "${AGW_CFG}" \
  && grep -q 'ADMIN_UI_BIND_ADDR' "${AGW_CFG}"; then
  ok "infra/agentgateway/config.yaml giữ route local qwen2.5:7b->ctx8k & tách LLM_ROUTE_NAME/LLM_UPSTREAM_MODEL"
else
  fail "infra/agentgateway/config.yaml thiếu biến Batch B hoặc làm hỏng route local qwen2.5:7b"
fi

AGW_DEFAULTS="$(cd "${REPO_ROOT}" && GATEWAY_API_KEY=dummy ADMIN_UI_API_KEY=dummy SESSION_KEY=dummy \
    docker compose --env-file /dev/null -f "${AGW_COMPOSE}" config 2>/dev/null || true)"
if echo "${AGW_DEFAULTS}" | grep -q 'OLLAMA_BASE_URL: http://host.docker.internal:11434/v1' \
  && echo "${AGW_DEFAULTS}" | grep -q 'LLM_BASE_URL: http://host.docker.internal:11434/v1' \
  && echo "${AGW_DEFAULTS}" | grep -q 'LLM_UPSTREAM_MODEL: qwen2.5:7b-ctx8k' \
  && echo "${AGW_DEFAULTS}" | grep -q 'LLM_ROUTE_NAME: qwen2.5:7b-local'; then
  ok "docker-compose.agentgateway.yml default local Ollama + route qwen2.5:7b-local (không đụng tên qwen2.5:7b)"
else
  fail "docker-compose.agentgateway.yml không resolve default local Ollama / qwen2.5:7b-local"
fi

echo ""
echo "=== 2. Kiểm tra Chatbot UI độc lập & Dockerfile.dashboard ==="
CHATBOT_PY="${REPO_ROOT}/src/quant_edai/serving/dashboard/chatbot_app.py"
PAGE5_PY="${REPO_ROOT}/src/quant_edai/serving/dashboard/pages/5_Quant_Research_Chatbot.py"
DF_DASH="${REPO_ROOT}/infra/docker/Dockerfile.dashboard"
SERVING_INIT="${REPO_ROOT}/src/quant_edai/serving/__init__.py"

if [[ -f "${CHATBOT_PY}" && -f "${PAGE5_PY}" ]] \
  && ! grep -q 'OPENAI_API_KEY' "${CHATBOT_PY}" \
  && ! grep -q 'localhost:5432' "${CHATBOT_PY}" \
  && ! grep -q 'localhost:8123' "${CHATBOT_PY}"; then
  ok "chatbot_app.py độc lập (không chứa OPENAI_API_KEY, không chạm DB localhost) + wrapper page 5"
else
  fail "Thiếu chatbot_app.py / page 5 hoặc vi phạm cách ly Secret/DB"
fi

if [[ -f "${PAGE5_PY}" ]] \
  && grep -q 'setdefault("AGENTGATEWAY_URL", "http://127.0.0.1:3000/v1")' "${PAGE5_PY}" \
  && grep -q 'setdefault("FEATURE_API_URL", "http://127.0.0.1:8000")' "${PAGE5_PY}" \
  && grep -q 'setdefault("LLM_ROUTE_NAME", "qwen2.5:7b")' "${PAGE5_PY}"; then
  ok "page 5 đặt default local 127.0.0.1 + route qwen2.5:7b (cloud env vẫn override)"
else
  fail "page 5 thiếu default local cho Gateway / Feature API / LLM_ROUTE_NAME"
fi

if [[ -f "${SERVING_INIT}" ]] \
  && [[ -f "${DF_DASH}" ]] \
  && grep -q 'COPY src/quant_edai/serving/__init__.py' "${DF_DASH}" \
  && grep -q '^USER appuser' "${DF_DASH}" \
  && grep -q 'chatbot_app.py' "${DF_DASH}" \
  && grep -q '/_stcore/health' "${DF_DASH}"; then
  ok "Dockerfile.dashboard COPY serving/__init__.py, non-root appuser, entrypoint chatbot_app.py & healthcheck"
else
  fail "Dockerfile.dashboard thiếu COPY serving/__init__.py / non-root / chatbot_app.py / healthcheck"
fi

echo ""
echo "=== 3. Kiểm tra 3 GKE Manifests (Gateway, Chatbot UI, NGINX Ingress) ==="
AGW_GKE="${REPO_ROOT}/infra/k8s/gke/agentgateway_gke.yaml"
UI_GKE="${REPO_ROOT}/infra/k8s/gke/streamlit_ui_gke.yaml"
ING_GKE="${REPO_ROOT}/infra/k8s/gke/ingress_chatbot_gke.yaml"

if [[ -f "${AGW_GKE}" ]] \
  && grep -q 'type: Recreate' "${AGW_GKE}" \
  && grep -q 'value: "127.0.0.1"' "${AGW_GKE}" \
  && grep -q 'value: "https://api.openai.com/v1"' "${AGW_GKE}" \
  && grep -q 'value: "gpt-4o-mini"' "${AGW_GKE}" \
  && grep -q 'type: ClusterIP' "${AGW_GKE}" \
  && grep -q 'readinessProbe:' "${AGW_GKE}" \
  && grep -q 'allowPrivilegeEscalation: false' "${AGW_GKE}" \
  && grep -q 'runAsNonRoot: true' "${AGW_GKE}" \
  && grep -q 'runAsUser: 65532' "${AGW_GKE}"; then
  ok "agentgateway_gke.yaml đủ env cloud, Admin UI 127.0.0.1, Recreate, ClusterIP, probes & non-root 65532"
else
  fail "agentgateway_gke.yaml thiếu cấu hình chuẩn Batch B"
fi

if [[ -f "${UI_GKE}" ]] \
  && grep -q '__IMAGE_TAG__' "${UI_GKE}" \
  && grep -q 'agentgateway.quant-system.svc.cluster.local:3000/v1' "${UI_GKE}" \
  && grep -q 'quant-feature-fetch-api.kserve-inference.svc.cluster.local:8000' "${UI_GKE}" \
  && ! grep -q 'name: OPENAI_API_KEY' "${UI_GKE}" \
  && grep -q '/_stcore/health' "${UI_GKE}"; then
  ok "streamlit_ui_gke.yaml dùng immutable tag, đúng DNS liên namespace, không có OPENAI_API_KEY & có probes"
else
  fail "streamlit_ui_gke.yaml thiếu cấu hình chuẩn Batch B"
fi

if [[ -f "${ING_GKE}" ]] \
  && grep -q 'limit-rps: "30"' "${ING_GKE}" \
  && grep -q 'limit-burst-multiplier: "3"' "${ING_GKE}" \
  && ! grep -q 'limit-status-code' "${ING_GKE}" \
  && grep -q 'proxy-read-timeout: "180"' "${ING_GKE}" \
  && grep -q 'auth-secret: chatbot-basic-auth' "${ING_GKE}" \
  && grep -q 'secretName: quant-chatbot-tls' "${ING_GKE}"; then
  ok "ingress_chatbot_gke.yaml có Basic Auth, TLS, limit-rps 30, WebSocket 180s (429 từ Helm controller)"
else
  fail "ingress_chatbot_gke.yaml thiếu annotation bảo mật/WebSocket hoặc còn annotation 429 không hợp lệ"
fi

echo ""
echo "=== 4. Kiểm tra Scripts, Makefile & cleanup Batch B ==="
for s in deploy-llm-gateway-gke.sh deploy-chatbot-ui-gke.sh deploy-chatbot-ingress-gke.sh teardown-ingress-gke.sh verify-batch-b.sh; do
  fp="${REPO_ROOT}/infra/iac/${s}"
  if [[ -f "${fp}" && -x "${fp}" ]] && bash -n "${fp}" >/dev/null 2>&1; then
    ok "Script executable & bash -n PASS: infra/iac/${s}"
  else
    fail "Script thiếu, chưa chmod +x hoặc lỗi cú pháp: infra/iac/${s}"
  fi
done

if grep -q 'limit-req-status-code="429"' "${REPO_ROOT}/infra/iac/deploy-chatbot-ingress-gke.sh" \
  && grep -q -- '--version 4.15.1' "${REPO_ROOT}/infra/iac/deploy-chatbot-ingress-gke.sh" \
  && grep -q 'externalTrafficPolicy=Local' "${REPO_ROOT}/infra/iac/deploy-chatbot-ingress-gke.sh" \
  && grep -q 'Expected HTTP 429' "${REPO_ROOT}/infra/iac/deploy-chatbot-ingress-gke.sh"; then
  ok "deploy-chatbot-ingress-gke.sh pin Helm 4.15.1, bật 429 và có vòng curl kiểm chứng 429"
else
  fail "deploy-chatbot-ingress-gke.sh thiếu Helm pin 4.15.1 / 429 / vòng curl 429"
fi

for s in deploy-gke-demo.sh deploy-llm-gateway-gke.sh deploy-chatbot-ui-gke.sh deploy-chatbot-ingress-gke.sh; do
  if grep -q 'assert_gke_batch_b_nodes' "${REPO_ROOT}/infra/iac/${s}"; then
    ok "infra/iac/${s} fail-fast Non-Spot & min_nodes>=1"
  else
    fail "infra/iac/${s} chưa fail-fast Spot/min_nodes"
  fi
done

MK="${REPO_ROOT}/make/10_iac.mk"
if grep -q '^iac-push-dashboard:' "${MK}" \
  && grep -q '^iac-deploy-chatbot-gke:' "${MK}" \
  && grep -q '^iac-verify-chatbot:' "${MK}" \
  && grep -q '^iac-teardown-ingress:' "${MK}" \
  && grep -q 'verify-batch-b.sh' "${MK}" \
  && grep -q 'verify-batch-a.sh' "${MK}" \
  && grep -q 'iac-push-dashboard' "${MK}" \
  && grep -q 'teardown-ingress-gke.sh' "${MK}" \
  && ! grep -q -- '-bash infra/iac/teardown-ingress-gke.sh' "${MK}"; then
  ok "make/10_iac.mk đủ targets Batch B, iac-check gọi Batch A/B, deploy push image, destroy fail-closed teardown"
else
  fail "make/10_iac.mk thiếu target Batch B / verify / push image / teardown fail-closed"
fi

CLEANUP="${REPO_ROOT}/scripts/ops/gcp_cleanup_check.sh"
if grep -q 'forwarding-rules list' "${CLEANUP}" \
  && grep -q 'target-pools list' "${CLEANUP}" \
  && grep -q 'backend-services list' "${CLEANUP}"; then
  ok "gcp_cleanup_check.sh quét Forwarding Rule / Target Pool / Backend Service (Load Balancer)"
else
  fail "gcp_cleanup_check.sh chưa quét Load Balancer sau khi teardown Ingress"
fi

if [[ "${LIVE_MODE}" -eq 1 ]]; then
  echo ""
  echo "=== 5. Live GKE verification (Batch B) ==="
  VAULT_FILE="${REPO_ROOT}/infra/ansible/group_vars/vault.yml"
  VAULT_PASS_DEFAULT="${HOME}/iac-secrets/ansible-vault-pass"
  BASIC_USER="${INGRESS_BASIC_AUTH_USER:-quantadmin}"

  read_vault_key() {
    local key_name="$1"
    if [[ ! -f "${VAULT_FILE}" ]]; then
      return 0
    fi
    if head -n 1 "${VAULT_FILE}" | grep -q '^\$ANSIBLE_VAULT;'; then
      local vault_args=(--ask-vault-pass)
      if [[ -n "${ANSIBLE_VAULT_PASSWORD_FILE:-}" && -f "${ANSIBLE_VAULT_PASSWORD_FILE}" ]]; then
        vault_args=(--vault-password-file "${ANSIBLE_VAULT_PASSWORD_FILE}")
      elif [[ -f "${VAULT_PASS_DEFAULT}" ]]; then
        vault_args=(--vault-password-file "${VAULT_PASS_DEFAULT}")
      fi
      ansible-vault view "${vault_args[@]}" "${VAULT_FILE}" \
        | awk -F': ' -v k="^${key_name}:" '$0 ~ k {gsub(/^["'\'']|["'\'']$/, "", $2); print $2}'
    else
      awk -F': ' -v k="^${key_name}:" '$0 ~ k {gsub(/^["'\'']|["'\'']$/, "", $2); print $2}' "${VAULT_FILE}"
    fi
  }

  read_dotenv_key() {
    local key_name="$1"
    local env_file="${REPO_ROOT}/.env"
    [[ -f "${env_file}" ]] || return 0
    awk -F= -v k="${key_name}" '$1==k {sub(/^[^=]*=/,""); gsub(/^["'\'']|["'\'']$/,""); print; exit}' "${env_file}"
  }

  if ! kubectl cluster-info >/dev/null 2>&1; then
    fail "Live mode: kubectl không kết nối được cluster GKE"
  else
    AGW_READY="$(kubectl -n quant-system get deploy agentgateway -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true)"
    UI_READY="$(kubectl -n quant-system get deploy quant-chatbot-ui -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true)"
    FAPI_READY="$(kubectl -n kserve-inference get deploy quant-feature-fetch-api -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true)"
    if [[ "${AGW_READY}" == "1" && "${UI_READY}" == "1" && "${FAPI_READY}" == "1" ]]; then
      ok "Live: Gateway, Chatbot UI và Feature API đều 1/1 Ready"
    else
      fail "Live: Ready replicas Gateway/UI/FeatureAPI = ${AGW_READY:-0}/${UI_READY:-0}/${FAPI_READY:-0}"
    fi

    UI_POD="$(kubectl -n quant-system get pods -l app=quant-chatbot-ui -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
    if [[ -n "${UI_POD}" ]] && kubectl -n quant-system exec "${UI_POD}" -- \
      python -c "import os; assert 'OPENAI_API_KEY' not in os.environ; assert 'LLM_UPSTREAM_API_KEY' not in os.environ"; then
      ok "Live: pod Chatbot UI không chứa OPENAI_API_KEY / LLM_UPSTREAM_API_KEY"
    else
      fail "Live: không xác minh được cách ly OPENAI_API_KEY trên Chatbot UI"
    fi

    AAPL_JSON="$(kubectl -n kserve-inference exec deploy/quant-feature-fetch-api -- \
      python -c "import os,urllib.request; req=urllib.request.Request('http://127.0.0.1:8000/v1/features/AAPL', headers={'X-API-Key': os.environ.get('FEATURE_API_KEY','')}); print(urllib.request.urlopen(req, timeout=5).read().decode())" 2>/dev/null || true)"
    if echo "${AAPL_JSON}" | grep -q 'AAPL'; then
      ok "Live: Feature API trả dữ liệu AAPL"
    else
      fail "Live: Feature API không trả AAPL (kiểm tra Redis VM :6379 và FEATURE_API_KEY)"
    fi

    UI_AAPL="$( [[ -n "${UI_POD}" ]] && kubectl -n quant-system exec "${UI_POD}" -- \
      python -c "import os,urllib.request; req=urllib.request.Request(os.environ['FEATURE_API_URL'].rstrip('/') + '/v1/features/AAPL', headers={'X-API-Key': os.environ.get('FEATURE_API_KEY','')}); print(urllib.request.urlopen(req, timeout=5).read().decode())" 2>/dev/null || true)"
    if echo "${UI_AAPL}" | grep -q 'AAPL'; then
      ok "Live: Chatbot UI gọi được Feature API liên namespace và nhận AAPL"
    else
      fail "Live: Chatbot UI không gọi được Feature API ClusterIP / AAPL"
    fi

    LB_IP="$(kubectl -n ingress-nginx get svc ingress-nginx-controller -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>/dev/null || true)"
    BASIC_PASS="${INGRESS_BASIC_AUTH_PASSWORD:-$(read_vault_key vault_ingress_basic_auth_password)}"
    if [[ -z "${BASIC_PASS}" ]]; then
      BASIC_PASS="$(read_dotenv_key INGRESS_BASIC_AUTH_PASSWORD)"
    fi
    if [[ -z "${LB_IP}" || -z "${BASIC_PASS}" ]]; then
      fail "Live: thiếu LB IP hoặc mật khẩu Basic Auth để kiểm HTTPS"
    else
      HOST="quant.${LB_IP}.sslip.io"
      UNAUTH_CODE="$(curl -sk -o /dev/null -w "%{http_code}" "https://${HOST}/_stcore/health")"
      AUTH_CODE="$(curl -sk -u "${BASIC_USER}:${BASIC_PASS}" -o /dev/null -w "%{http_code}" "https://${HOST}/_stcore/health")"
      if [[ "${UNAUTH_CODE}" == "401" && "${AUTH_CODE}" == "200" ]]; then
        ok "Live: HTTPS thiếu Basic Auth = 401, đúng mật khẩu = 200"
      else
        fail "Live: HTTPS expect 401/200, got ${UNAUTH_CODE}/${AUTH_CODE}"
      fi

      RATE_TMP="$(mktemp)"
      seq 1 360 | xargs -P 120 -I{} curl -sk -u "${BASIC_USER}:${BASIC_PASS}" -o /dev/null -w "%{http_code}\n" \
        "https://${HOST}/_stcore/health" >> "${RATE_TMP}" || true
      if grep -q '^429$' "${RATE_TMP}"; then
        ok "Live: vòng curl vượt limit-rps=30 trả HTTP 429"
      else
        fail "Live: không quan sát được HTTP 429 sau khi vượt rate limit"
      fi
      rm -f "${RATE_TMP}"
    fi
  fi
fi

echo ""
echo "=== Kết quả Batch B Verification: ${PASS} đạt / ${FAIL} chưa đạt ==="
if [[ "${FAIL}" -gt 0 ]]; then
  exit 1
fi
