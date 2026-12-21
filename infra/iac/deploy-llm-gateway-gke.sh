#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Batch B Step 3: Deploy AgentGateway v1.7.0 on GKE (OpenAI Mode)
# ==============================================================================
# - Fails fast if GKE is disabled OR node pool is Spot / min_node_count == 0
# - Injects OPENAI_API_KEY ONLY into AgentGateway pod (Secret agentgateway-secrets)
# - Locks Admin UI (:15001) to 127.0.0.1 & exposes only ClusterIP :3000
# - Verifies unauthenticated -> 401 and Bearer GATEWAY_API_KEY -> 200 (gpt-4o-mini)
#
# Usage:
#   bash infra/iac/deploy-llm-gateway-gke.sh
# ==============================================================================

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TF_PROD="${REPO_ROOT}/infra/terraform/environments/prod"
MANIFEST="${REPO_ROOT}/infra/k8s/gke/agentgateway_gke.yaml"
VAULT_FILE="${REPO_ROOT}/infra/ansible/group_vars/vault.yml"
VAULT_PASS_DEFAULT="${HOME}/iac-secrets/ansible-vault-pass"

GKE_CLUSTER="$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_name 2>/dev/null || true)"
GKE_ZONE="$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_zone 2>/dev/null || true)"
PROJECT_ID="$(terraform -chdir="${TF_PROD}" output -raw project_id 2>/dev/null || gcloud config get-value project 2>/dev/null || true)"

if [[ -z "${GKE_CLUSTER}" || "${GKE_CLUSTER}" == "null" || -z "${GKE_ZONE}" || "${GKE_ZONE}" == "null" ]]; then
  echo "[ERROR] GKE chưa được bật. Hãy chạy trước:" >&2
  echo "        terraform -chdir=infra/terraform/environments/prod apply -var=\"enable_gke=true\" -var=\"gke_spot_nodes=false\" -var=\"gke_min_nodes=1\"" >&2
  exit 1
fi

echo "==> [1/4] Kiểm tra GKE node pool Non-Spot & min_node_count >= 1..."
# shellcheck source=infra/iac/assert-gke-batch-b-nodes.sh
source "${REPO_ROOT}/infra/iac/assert-gke-batch-b-nodes.sh"
assert_gke_batch_b_nodes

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

resolve_secret() {
  local env_name="$1"
  local vault_name="$2"
  local value="${!env_name:-}"
  if [[ -z "${value}" ]]; then
    value="$(read_vault_key "${vault_name}")"
  fi
  if [[ -z "${value}" ]]; then
    value="$(read_dotenv_key "${env_name}")"
  fi
  printf '%s' "${value}"
}

OPENAI_KEY="$(resolve_secret OPENAI_API_KEY vault_openai_api_key)"
GW_KEY="$(resolve_secret GATEWAY_API_KEY vault_gateway_api_key)"
ADMIN_KEY="$(resolve_secret ADMIN_UI_API_KEY vault_admin_ui_api_key)"
SESS_KEY="$(resolve_secret SESSION_KEY vault_session_key)"

for pair in "OPENAI_API_KEY:${OPENAI_KEY}" "GATEWAY_API_KEY:${GW_KEY}" "ADMIN_UI_API_KEY:${ADMIN_KEY}" "SESSION_KEY:${SESS_KEY}"; do
  k="${pair%%:*}"
  v="${pair#*:}"
  if [[ -z "${v}" || "${v}" == CHANGE_ME_* ]]; then
    echo "[ERROR] Thiếu giá trị thật cho ${k} (điền trong env hoặc ${VAULT_FILE})." >&2
    exit 1
  fi
done

echo "==> [2/4] Cấu hình kubectl & tạo K8s Secret 'agentgateway-secrets' trong quant-system..."
gcloud container clusters get-credentials "${GKE_CLUSTER}" --zone "${GKE_ZONE}" --project "${PROJECT_ID}"
kubectl create namespace quant-system --dry-run=client -o yaml | kubectl apply -f -
kubectl -n quant-system create secret generic agentgateway-secrets \
  --from-literal="llm_upstream_api_key=${OPENAI_KEY}" \
  --from-literal="gateway_api_key=${GW_KEY}" \
  --from-literal="admin_ui_api_key=${ADMIN_KEY}" \
  --from-literal="session_key=${SESS_KEY}" \
  --dry-run=client -o yaml | kubectl apply -f -

echo "==> [3/4] Triển khai AgentGateway v1.7.0 (ClusterIP :3000, Admin UI 127.0.0.1)..."
kubectl apply -f "${MANIFEST}"
if ! kubectl -n quant-system rollout status deployment/agentgateway --timeout=180s; then
  echo "[ERROR] AgentGateway rollout timeout. Pod hiện tại:" >&2
  kubectl -n quant-system get pods -l app=agentgateway -o wide >&2 || true
  kubectl -n quant-system describe pods -l app=agentgateway >&2 || true
  echo "[ERROR] Nếu Pending / Insufficient cpu: node e2-medium đã hết CPU request. Kiểm tra kubectl describe nodes." >&2
  exit 1
fi
kubectl -n quant-system get pods,svc -l app=agentgateway

echo "==> [4/4] Kiểm chứng 401 (thiếu Bearer) & 200 OK (Bearer -> OpenAI gpt-4o-mini)..."
kubectl -n quant-system port-forward svc/agentgateway 13000:3000 >/tmp/agw_pf.log 2>&1 &
PF_PID=$!
trap 'kill "${PF_PID}" 2>/dev/null || true' EXIT
sleep 3

UNAUTH_CODE="$(curl -s -o /dev/null -w "%{http_code}" http://127.0.0.1:13000/v1/models)"
echo "    HTTP status without Bearer: ${UNAUTH_CODE}"
test "${UNAUTH_CODE}" = "401" || { echo "[ERROR] Expected 401, got ${UNAUTH_CODE}" >&2; exit 1; }

CHAT_RESP="$(curl -sf http://127.0.0.1:13000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer ${GW_KEY}" \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"Reply OK"}],"max_tokens":5}')"
echo "    Authenticated chat response: ${CHAT_RESP}"
echo "[OK] AgentGateway v1.7.0 trên GKE đã sống 1/1 Ready và route thành công sang OpenAI gpt-4o-mini."
