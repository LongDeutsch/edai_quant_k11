#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Stage 3: Deploy Full Stack C Multi-Agent Platform on GKE Cloud-C
# ==============================================================================
# Strict sequence (per plan_llm_serving.md Section 6.2):
#   1. Deploy MCP Server via Helm --atomic (:8005, MCP_API_KEY, no Redis password)
#   2. Upgrade AgentGateway v1.7.0 to Stack C config (LLM + MCP + A2A routes)
#   3. Install kagent v0.7.2 (CRDs + lean controller/UI) & apply ModelConfig + RemoteMCPServer
#   4. Install Agent Registry (aregistry v0.5.0) & verify Registry UI/API live BEFORE publishing
#   5. Deploy 3 kagent Agents (Agent 1, Agent 2, Coordinator replicas>=2 + HPA)
#   6. Apply Dataplane V2 NetworkPolicies (agent -> Gateway only, MCP -> backends)
#   7. Publish all 3 agents to aregistry catalog
# ==============================================================================

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TF_PROD="${REPO_ROOT}/infra/terraform/environments/prod"
VAULT_FILE="${REPO_ROOT}/infra/ansible/group_vars/vault.yml"
VAULT_PASS_DEFAULT="${HOME}/iac-secrets/ansible-vault-pass"
EVIDENCE_DIR="${REPO_ROOT}/evidence/stack_c"
IMAGE_TAG="${IAC_IMAGE_TAG:-$(git -C "${REPO_ROOT}" rev-parse --short HEAD)}"

mkdir -p "${EVIDENCE_DIR}"

GKE_CLUSTER="${GKE_CLUSTER:-$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_name 2>/dev/null || true)}"
GKE_ZONE="${GKE_ZONE:-$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_zone 2>/dev/null || true)}"
PROJECT_ID="${PROJECT_ID:-$(terraform -chdir="${TF_PROD}" output -raw project_id 2>/dev/null || gcloud config get-value project 2>/dev/null || true)}"
AR_REPO="${AR_REPO:-$(terraform -chdir="${TF_PROD}" output -raw artifact_repo_url 2>/dev/null || true)}"
CD_MODE="${CD_MODE:-0}"
SKIP_BOOTSTRAP_CHARTS="${SKIP_BOOTSTRAP_CHARTS:-${CD_MODE}}"
MCP_IMAGE_DIGEST="${MCP_IMAGE_DIGEST:-}"

for req_var in GKE_CLUSTER GKE_ZONE PROJECT_ID AR_REPO; do
  if [[ -z "${!req_var}" || "${!req_var}" == "null" ]]; then
    echo "[ERROR] Thiếu biến ${req_var}. Truyền qua env hoặc khởi tạo Terraform state trước." >&2
    exit 1
  fi
done

gcloud container clusters get-credentials "${GKE_CLUSTER}" --zone "${GKE_ZONE}" --project "${PROJECT_ID}"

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

FEATURE_KEY="${FEATURE_API_KEY:-$(read_vault_key vault_feature_api_key)}"
OPENAI_KEY="${OPENAI_API_KEY:-$(read_vault_key vault_openai_api_key)}"
GW_KEY="${GATEWAY_API_KEY:-$(read_vault_key vault_gateway_api_key)}"
ADMIN_KEY="${ADMIN_UI_API_KEY:-$(read_vault_key vault_admin_ui_api_key)}"
SESS_KEY="${SESSION_KEY:-$(read_vault_key vault_session_key)}"
EXISTING_MCP_KEY="$(kubectl -n quant-system get secret quant-mcp-secrets -o jsonpath='{.data.mcp_api_key}' 2>/dev/null | base64 -d 2>/dev/null || true)"
if [[ -n "${MCP_API_KEY:-}" ]]; then
  MCP_KEY="${MCP_API_KEY}"
elif [[ -n "${EXISTING_MCP_KEY}" ]]; then
  MCP_KEY="${EXISTING_MCP_KEY}"
elif [[ "${CD_MODE}" == "1" ]]; then
  echo "[ERROR] CD_MODE=1 cấm tự sinh MCP_API_KEY mới. Hãy truyền MCP_API_KEY từ GCP Secret Manager." >&2
  exit 1
else
  MCP_KEY="$(python3 -c 'import secrets; print("mcp-" + secrets.token_hex(24))')"
fi

for pair in "FEATURE_KEY:${FEATURE_KEY}" "OPENAI_KEY:${OPENAI_KEY}" "GW_KEY:${GW_KEY}" "ADMIN_KEY:${ADMIN_KEY}" "SESS_KEY:${SESS_KEY}"; do
  k="${pair%%:*}"
  v="${pair#*:}"
  if [[ -z "${v}" || "${v}" == CHANGE_ME_* ]]; then
    echo "[ERROR] Thiếu giá trị thật cho ${k} trong ${VAULT_FILE}." >&2
    exit 1
  fi
done

echo "==> [1/7] Deploy MCP Server qua Helm --atomic (quant-mcp:8005, MCP_API_KEY, không có Redis password)..."
kubectl create namespace quant-system --dry-run=client -o yaml | kubectl apply -f -
kubectl -n quant-system create secret generic quant-mcp-secrets \
  --from-literal="feature_api_key=${FEATURE_KEY}" \
  --from-literal="mcp_api_key=${MCP_KEY}" \
  --dry-run=client -o yaml | kubectl apply -f -

helm lint "${REPO_ROOT}/infra/helm/mcp-features" | tee "${EVIDENCE_DIR}/mcp_helm_lint.log"
HELM_IMAGE_ARGS=(--set "image.repository=${AR_REPO}/mcp-features")
if [[ -n "${MCP_IMAGE_DIGEST}" ]]; then
  HELM_IMAGE_ARGS+=(--set "image.digest=${MCP_IMAGE_DIGEST}" --set "image.tag=")
else
  HELM_IMAGE_ARGS+=(--set "image.tag=${IMAGE_TAG}" --set "image.digest=")
fi
helm upgrade --install mcp-features "${REPO_ROOT}/infra/helm/mcp-features" \
  --namespace quant-system \
  --atomic \
  --timeout 5m \
  "${HELM_IMAGE_ARGS[@]}" | tee "${EVIDENCE_DIR}/mcp_helm_atomic_deploy.log"
kubectl -n quant-system rollout restart deployment/quant-mcp
kubectl -n quant-system rollout status deployment/quant-mcp --timeout=180s

echo "==> [2/7] Cập nhật AgentGateway v1.7.0 lên Stack C (LLM + MCP + A2A routes)..."
kubectl -n quant-system create secret generic agentgateway-secrets \
  --from-literal="llm_upstream_api_key=${OPENAI_KEY}" \
  --from-literal="gateway_api_key=${GW_KEY}" \
  --from-literal="gateway_bearer_header=Bearer ${GW_KEY}" \
  --from-literal="admin_ui_api_key=${ADMIN_KEY}" \
  --from-literal="session_key=${SESS_KEY}" \
  --from-literal="mcp_api_key=${MCP_KEY}" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl apply -f "${REPO_ROOT}/infra/k8s/gke/agentgateway_stack_c_gke.yaml"
kubectl -n quant-system rollout restart deployment/agentgateway
kubectl -n quant-system rollout status deployment/agentgateway --timeout=180s

echo "==> [3/7] Cài kagent v0.7.2 (CRDs + controller/UI) & apply ModelConfig + RemoteMCPServer..."
helm upgrade --install kagent-crds oci://ghcr.io/kagent-dev/kagent/helm/kagent-crds \
  --version 0.7.2 \
  --namespace kagent \
  --create-namespace

helm upgrade --install kagent oci://ghcr.io/kagent-dev/kagent/helm/kagent \
  --version 0.7.2 \
  --namespace kagent \
  -f "${REPO_ROOT}/infra/k8s/gke/kagent/values-gke.yaml" \
  --set "providers.openAI.apiKey=${OPENAI_KEY}" \
  --wait \
  --timeout 5m

kubectl apply -f "${REPO_ROOT}/configs/llm/model_config.yaml"
kubectl apply -f "${REPO_ROOT}/configs/llm/kagent/remote_mcp_gateway.yaml"
kubectl -n quant-system get modelconfig,remotemcpserver

echo "==> [4/7] Kiểm tra/Cài Agent Registry (aregistry v0.5.0) — không xoay JWT trên CD lặp lại..."
if [[ "${SKIP_BOOTSTRAP_CHARTS}" == "1" ]] || helm status agentregistry -n agentregistry >/dev/null 2>&1; then
  echo "    [OK] Giữ nguyên release agentregistry hiện có (không sinh lại config.jwtPrivateKey)."
else
  JWT_KEY="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
  helm upgrade --install agentregistry oci://ghcr.io/agentregistry-dev/agentregistry/charts/agentregistry \
    --version 0.5.0 \
    --namespace agentregistry \
    --create-namespace \
    -f "${REPO_ROOT}/infra/k8s/gke/aregistry/values-gke.yaml" \
    --set "config.jwtPrivateKey=${JWT_KEY}" \
    --wait \
    --timeout 5m
fi

kubectl -n agentregistry get pods,svc -o wide | tee "${EVIDENCE_DIR}/aregistry_pre_publish_pods.txt"

echo "==> [5/7] Deploy 3 Agents (Agent 1, Agent 2, Coordinator replicas>=2 + HPA)..."
kubectl apply -f "${REPO_ROOT}/configs/llm/kagent/agent_features.yaml"
kubectl apply -f "${REPO_ROOT}/configs/llm/kagent/agent_research.yaml"
kubectl apply -f "${REPO_ROOT}/configs/llm/kagent/agent_coordinator.yaml"
kubectl apply -f "${REPO_ROOT}/configs/llm/kagent/coordinator_hpa.yaml"

for dep in quant-features-agent quant-research-agent quant-coordinator-agent; do
  echo "    Đợi deployment/${dep} được kagent controller tạo và Ready..."
  for _ in $(seq 1 40); do
    if kubectl -n quant-system get deployment "${dep}" >/dev/null 2>&1; then
      break
    fi
    sleep 3
  done
  kubectl -n quant-system rollout status "deployment/${dep}" --timeout=240s
done

echo "==> [6/7] Áp dụng Dataplane V2 NetworkPolicies..."
kubectl apply -f "${REPO_ROOT}/infra/k8s/gke/networkpolicies_gke.yaml"
kubectl get networkpolicy -A

echo "==> [7/7] Publish 3 agents lên Agent Registry sau khi UI/API đã sống..."
kubectl -n agentregistry port-forward svc/agentregistry 12121:12121 >/tmp/areg_pf.log 2>&1 &
AREG_PID=$!
trap 'kill "${AREG_PID}" 2>/dev/null || true' EXIT
sleep 3

curl -sf http://127.0.0.1:12121/ -o /dev/null -w "Registry UI HTTP status: %{http_code}\n" | tee "${EVIDENCE_DIR}/aregistry_ui_health.txt"

echo "    Applying ar.dev/v1alpha1 catalog via POST /v0/apply ..."
curl -sf -X POST \
  -H "Content-Type: application/yaml" \
  --data-binary @"${REPO_ROOT}/configs/llm/aregistry/agents_catalog.yaml" \
  http://127.0.0.1:12121/v0/apply | tee "${EVIDENCE_DIR}/aregistry_apply_response.json"
echo ""
echo "    Listing published agents from GET /v0/agents ..."
curl -sf http://127.0.0.1:12121/v0/agents | python3 -m json.tool | tee "${EVIDENCE_DIR}/aregistry_publish.json"

kill "${AREG_PID}" 2>/dev/null || true
trap - EXIT

echo "[OK] Stack C triển khai hoàn tất trên GKE Cloud-C."
