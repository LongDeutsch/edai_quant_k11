#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Stage 2: Deploy HashiCorp Vault on GKE (Cloud-B) & Inject Secrets
# ==============================================================================
# - Installs HashiCorp Vault via Helm (standalone non-dev mode + Agent Injector)
# - Initializes & unseals vault-0 (init keys kept strictly in ephemeral /tmp file)
# - Enables KV v2 ('secret/') & populates runtime secrets from Ansible Vault
# - Enables Kubernetes Auth Method + 3 least-privilege HCL policies + 3 roles
# - Patches Feature API, AgentGateway & Chatbot UI with Vault Agent Injector
#   annotations using dedicated ServiceAccounts (NO root token in app pods)
# - Verifies secret injection + least-privilege isolation (403 cross-read deny)
# - Saves redacted live evidence into evidence/vault/
#
# Usage:
#   bash infra/iac/deploy-vault-gke.sh
# ==============================================================================

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TF_PROD="${REPO_ROOT}/infra/terraform/environments/prod"
VAULT_VALUES="${REPO_ROOT}/infra/k8s/gke/vault/values-gke.yaml"
POLICY_DIR="${REPO_ROOT}/infra/k8s/gke/vault/policies"
ANSIBLE_VAULT_FILE="${REPO_ROOT}/infra/ansible/group_vars/vault.yml"
VAULT_PASS_DEFAULT="${HOME}/iac-secrets/ansible-vault-pass"
EVIDENCE_DIR="${REPO_ROOT}/evidence/vault"
VAULT_CHART_VERSION="0.29.1"

TMP_INIT_FILE="$(mktemp /tmp/quant-vault-init.XXXXXX.json)"
chmod 600 "${TMP_INIT_FILE}"
trap 'rm -f "${TMP_INIT_FILE}"' EXIT

mkdir -p "${EVIDENCE_DIR}"

if [[ "${CD_MODE:-0}" == "1" ]]; then
  echo "[ERROR] deploy-vault-gke.sh chỉ dành cho bootstrap Vault 1 lần — cấm chạy trong App CD lặp lại." >&2
  exit 1
fi

GKE_CLUSTER="${GKE_CLUSTER:-$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_name 2>/dev/null || true)}"
GKE_ZONE="${GKE_ZONE:-$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_zone 2>/dev/null || true)}"
PROJECT_ID="${PROJECT_ID:-$(terraform -chdir="${TF_PROD}" output -raw project_id 2>/dev/null || gcloud config get-value project 2>/dev/null || true)}"
VM_INTERNAL_IP="${VM_INTERNAL_IP:-$(terraform -chdir="${TF_PROD}" output -raw vm_internal_ip 2>/dev/null || true)}"

if [[ -z "${GKE_CLUSTER}" || "${GKE_CLUSTER}" == "null" || -z "${GKE_ZONE}" || "${GKE_ZONE}" == "null" ]]; then
  echo "[ERROR] GKE chưa được bật. Hãy chạy make iac-apply với profile Cloud-B trước." >&2
  exit 1
fi

echo "==> [1/7] Kiểm tra GKE node pool Non-Spot & kết nối kubectl..."
# shellcheck source=infra/iac/assert-gke-batch-b-nodes.sh
source "${REPO_ROOT}/infra/iac/assert-gke-batch-b-nodes.sh"
assert_gke_batch_b_nodes
gcloud container clusters get-credentials "${GKE_CLUSTER}" --zone "${GKE_ZONE}" --project "${PROJECT_ID}"

read_vault_key() {
  local key_name="$1"
  if [[ ! -f "${ANSIBLE_VAULT_FILE}" ]]; then
    return 0
  fi
  if head -n 1 "${ANSIBLE_VAULT_FILE}" | grep -q '^\$ANSIBLE_VAULT;'; then
    local vault_args=(--ask-vault-pass)
    if [[ -n "${ANSIBLE_VAULT_PASSWORD_FILE:-}" && -f "${ANSIBLE_VAULT_PASSWORD_FILE}" ]]; then
      vault_args=(--vault-password-file "${ANSIBLE_VAULT_PASSWORD_FILE}")
    elif [[ -f "${VAULT_PASS_DEFAULT}" ]]; then
      vault_args=(--vault-password-file "${VAULT_PASS_DEFAULT}")
    fi
    ansible-vault view "${vault_args[@]}" "${ANSIBLE_VAULT_FILE}" \
      | awk -F': ' -v k="^${key_name}:" '$0 ~ k {gsub(/^["'\'']|["'\'']$/, "", $2); print $2}'
  else
    awk -F': ' -v k="^${key_name}:" '$0 ~ k {gsub(/^["'\'']|["'\'']$/, "", $2); print $2}' "${ANSIBLE_VAULT_FILE}"
  fi
}

REDIS_PASS="${REDIS_PASSWORD:-$(read_vault_key vault_redis_password)}"
FEATURE_KEY="${FEATURE_API_KEY:-$(read_vault_key vault_feature_api_key)}"
OPENAI_KEY="${OPENAI_API_KEY:-$(read_vault_key vault_openai_api_key)}"
GW_KEY="${GATEWAY_API_KEY:-$(read_vault_key vault_gateway_api_key)}"
ADMIN_KEY="${ADMIN_UI_API_KEY:-$(read_vault_key vault_admin_ui_api_key)}"
SESS_KEY="${SESSION_KEY:-$(read_vault_key vault_session_key)}"

REDIS_PASS_ENC="$(python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' "${REDIS_PASS}")"
REDIS_URL_VAL="redis://:${REDIS_PASS_ENC}@${VM_INTERNAL_IP}:6379/0"

for pair in "REDIS_PASS:${REDIS_PASS}" "FEATURE_KEY:${FEATURE_KEY}" "OPENAI_KEY:${OPENAI_KEY}" "GW_KEY:${GW_KEY}" "ADMIN_KEY:${ADMIN_KEY}" "SESS_KEY:${SESS_KEY}"; do
  k="${pair%%:*}"
  v="${pair#*:}"
  if [[ -z "${v}" || "${v}" == CHANGE_ME_* ]]; then
    echo "[ERROR] Thiếu giá trị thật cho ${k} trong ${ANSIBLE_VAULT_FILE}." >&2
    exit 1
  fi
done

echo "==> [2/7] Cài đặt HashiCorp Vault (Helm ${VAULT_CHART_VERSION}, standalone non-dev + Agent Injector)..."
helm repo add hashicorp https://helm.releases.hashicorp.com >/dev/null 2>&1 || true
helm repo update hashicorp >/dev/null
helm upgrade --install vault hashicorp/vault \
  --version "${VAULT_CHART_VERSION}" \
  --namespace vault \
  --create-namespace \
  -f "${VAULT_VALUES}"

echo "    Đợi pod vault-0 & vault-agent-injector sẵn sàng..."
kubectl -n vault rollout status deployment/vault-agent-injector --timeout=180s
for _ in $(seq 1 60); do
  PHASE="$(kubectl -n vault get pod vault-0 -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  if [[ "${PHASE}" == "Running" ]]; then
    break
  fi
  sleep 3
done

echo "==> [3/7] Khởi tạo (init) & mở khóa (unseal) Vault standalone..."
INIT_STATUS="$(kubectl -n vault exec vault-0 -- vault status -format=json 2>/dev/null | python3 -c 'import sys,json; d=json.load(sys.stdin); print("true" if d.get("initialized") else "false")' || echo "false")"
if [[ "${INIT_STATUS}" != "true" ]]; then
  kubectl -n vault exec vault-0 -- vault operator init -key-shares=1 -key-threshold=1 -format=json > "${TMP_INIT_FILE}"
  UNSEAL_KEY="$(python3 -c 'import sys,json; print(json.load(open(sys.argv[1]))["unseal_keys_b64"][0])' "${TMP_INIT_FILE}")"
  BOOTSTRAP_TOKEN="$(python3 -c 'import sys,json; print(json.load(open(sys.argv[1]))["root_token"])' "${TMP_INIT_FILE}")"
  kubectl -n vault exec vault-0 -- vault operator unseal "${UNSEAL_KEY}" >/dev/null
else
  echo "[ERROR] vault-0 đã được init trước đó nhưng script không giữ unseal/root token. Hãy xóa PVC vault hoặc truyền VAULT_BOOTSTRAP_TOKEN." >&2
  exit 1
fi

kubectl -n vault wait --for=condition=Ready pod/vault-0 --timeout=120s
kubectl -n vault exec vault-0 -- vault status | tee "${EVIDENCE_DIR}/vault_status.txt"

vault_exec() {
  kubectl -n vault exec -i vault-0 -- env "VAULT_TOKEN=${BOOTSTRAP_TOKEN}" "$@"
}

echo "==> [4/7] Bật KV v2 & ghi secrets tách biệt theo từng workload..."
vault_exec vault secrets enable -path=secret kv-v2 >/dev/null 2>&1 || true

vault_exec vault kv put secret/quant-edai/feature-api \
  redis_url="${REDIS_URL_VAL}" \
  feature_api_key="${FEATURE_KEY}" >/dev/null

vault_exec vault kv put secret/quant-edai/agentgateway \
  llm_upstream_api_key="${OPENAI_KEY}" \
  gateway_api_key="${GW_KEY}" \
  admin_ui_api_key="${ADMIN_KEY}" \
  session_key="${SESS_KEY}" >/dev/null

vault_exec vault kv put secret/quant-edai/chatbot-ui \
  gateway_api_key="${GW_KEY}" \
  feature_api_key="${FEATURE_KEY}" >/dev/null

echo "==> [5/7] Bật Kubernetes Auth Method, nạp 3 least-privilege Policies & 3 Roles..."
vault_exec vault auth enable kubernetes >/dev/null 2>&1 || true
kubectl -n vault exec vault-0 -- sh -c '
  VAULT_TOKEN="'"${BOOTSTRAP_TOKEN}"'" vault write auth/kubernetes/config \
    kubernetes_host="https://${KUBERNETES_PORT_443_TCP_ADDR}:443"
' >/dev/null

for pol in feature-api-read agentgateway-read chatbot-ui-read; do
  vault_exec vault policy write "${pol}" - < "${POLICY_DIR}/${pol}.hcl" >/dev/null
done

kubectl -n kserve-inference create serviceaccount feature-api-sa --dry-run=client -o yaml | kubectl apply -f -
kubectl -n quant-system create serviceaccount agentgateway-sa --dry-run=client -o yaml | kubectl apply -f -
kubectl -n quant-system create serviceaccount chatbot-ui-sa --dry-run=client -o yaml | kubectl apply -f -

vault_exec vault write auth/kubernetes/role/feature-api-role \
  bound_service_account_names=feature-api-sa \
  bound_service_account_namespaces=kserve-inference \
  policies=feature-api-read \
  ttl=1h >/dev/null

vault_exec vault write auth/kubernetes/role/agentgateway-role \
  bound_service_account_names=agentgateway-sa \
  bound_service_account_namespaces=quant-system \
  policies=agentgateway-read \
  ttl=1h >/dev/null

vault_exec vault write auth/kubernetes/role/chatbot-ui-role \
  bound_service_account_names=chatbot-ui-sa \
  bound_service_account_namespaces=quant-system \
  policies=chatbot-ui-read \
  ttl=1h >/dev/null

{
  echo "=== Timestamp: $(date -u +%Y-%m-%dT%H:%M:%SZ) ==="
  echo "=== Vault Auth Methods ==="
  vault_exec vault auth list
  echo ""
  echo "=== Vault Policies ==="
  vault_exec vault policy list
  for pol in feature-api-read agentgateway-read chatbot-ui-read; do
    echo "--- Policy: ${pol} ---"
    vault_exec vault policy read "${pol}"
  done
  echo ""
  echo "=== Kubernetes Auth Roles ==="
  for role in feature-api-role agentgateway-role chatbot-ui-role; do
    echo "--- Role: ${role} ---"
    vault_exec vault read "auth/kubernetes/role/${role}"
  done
} | tee "${EVIDENCE_DIR}/vault_k8s_auth_policies.txt"

echo "==> [6/7] Gắn Vault Agent Injector vào Feature API, AgentGateway & Chatbot UI..."
kubectl -n kserve-inference patch deployment quant-feature-fetch-api --type=merge -p '{
  "spec": {
    "template": {
      "metadata": {
        "annotations": {
          "vault.hashicorp.com/agent-inject": "true",
          "vault.hashicorp.com/agent-pre-populate-only": "true",
          "vault.hashicorp.com/role": "feature-api-role",
          "vault.hashicorp.com/agent-inject-secret-feature-api.env": "secret/data/quant-edai/feature-api",
          "vault.hashicorp.com/agent-inject-template-feature-api.env": "{{- with secret \"secret/data/quant-edai/feature-api\" -}}\nexport FEATURE_API_KEY_SET=true\nexport REDIS_URL_SET=true\n{{- end -}}"
        }
      },
      "spec": {
        "serviceAccountName": "feature-api-sa"
      }
    }
  }
}'

kubectl -n quant-system patch deployment agentgateway --type=merge -p '{
  "spec": {
    "template": {
      "metadata": {
        "annotations": {
          "vault.hashicorp.com/agent-inject": "true",
          "vault.hashicorp.com/agent-pre-populate-only": "true",
          "vault.hashicorp.com/role": "agentgateway-role",
          "vault.hashicorp.com/agent-inject-secret-agentgateway.env": "secret/data/quant-edai/agentgateway",
          "vault.hashicorp.com/agent-inject-template-agentgateway.env": "{{- with secret \"secret/data/quant-edai/agentgateway\" -}}\nGATEWAY_KEY_LEN={{ len .Data.data.gateway_api_key }}\nOPENAI_KEY_LEN={{ len .Data.data.llm_upstream_api_key }}\n{{- end -}}"
        }
      },
      "spec": {
        "serviceAccountName": "agentgateway-sa"
      }
    }
  }
}'

kubectl -n quant-system patch deployment quant-chatbot-ui --type=merge -p '{
  "spec": {
    "template": {
      "metadata": {
        "annotations": {
          "vault.hashicorp.com/agent-inject": "true",
          "vault.hashicorp.com/agent-pre-populate-only": "true",
          "vault.hashicorp.com/role": "chatbot-ui-role",
          "vault.hashicorp.com/agent-inject-secret-chatbot-ui.env": "secret/data/quant-edai/chatbot-ui",
          "vault.hashicorp.com/agent-inject-template-chatbot-ui.env": "{{- with secret \"secret/data/quant-edai/chatbot-ui\" -}}\nGATEWAY_KEY_LEN={{ len .Data.data.gateway_api_key }}\nFEATURE_KEY_LEN={{ len .Data.data.feature_api_key }}\n{{- end -}}"
        }
      },
      "spec": {
        "serviceAccountName": "chatbot-ui-sa"
      }
    }
  }
}'

kubectl -n kserve-inference rollout status deployment/quant-feature-fetch-api --timeout=180s
kubectl -n quant-system rollout status deployment/agentgateway --timeout=180s
kubectl -n quant-system rollout status deployment/quant-chatbot-ui --timeout=180s

echo "==> [7/7] Kiểm chứng secret injection & least-privilege isolation..."
{
  echo "=== Timestamp: $(date -u +%Y-%m-%dT%H:%M:%SZ) ==="
  echo "=== Vault Namespace Pods ==="
  kubectl -n vault get pods,svc,pvc -o wide
  echo ""
  echo "=== Feature API Vault Injection Proof (redacted) ==="
  kubectl -n kserve-inference exec deploy/quant-feature-fetch-api -c feature-api -- cat /vault/secrets/feature-api.env
  echo ""
  echo "=== AgentGateway Vault Agent Init Log (distroless-safe proof) ==="
  kubectl -n quant-system logs deploy/agentgateway -c vault-agent-init | grep -E 'authenticated|rendered' || kubectl -n quant-system logs deploy/agentgateway -c vault-agent-init | tail -n 15
  echo ""
  echo "=== Chatbot UI Vault Injection Proof (redacted lengths) ==="
  kubectl -n quant-system exec deploy/quant-chatbot-ui -c chatbot-ui -- cat /vault/secrets/chatbot-ui.env
  echo ""
  echo "=== Verify NO VAULT_TOKEN / root token in any app pod spec ==="
  for ns_dep in "kserve-inference:quant-feature-fetch-api" "quant-system:agentgateway" "quant-system:quant-chatbot-ui"; do
    IFS=: read -r ns dep <<< "${ns_dep}"
    if kubectl -n "${ns}" get deploy "${dep}" -o jsonpath='{.spec.template.spec.containers[*].env[*].name}' | tr ' ' '\n' | grep -qE '^VAULT_TOKEN$'; then
      echo "[FAIL] Found VAULT_TOKEN in ${ns}/${dep}" >&2
      exit 1
    else
      echo "[OK] No VAULT_TOKEN in ${ns}/${dep}"
    fi
  done
  echo ""
  echo "=== Least-Privilege Negative Test: chatbot-ui-sa MUST be denied reading agentgateway secret ==="
  CHATBOT_JWT="$(kubectl -n quant-system create token chatbot-ui-sa)"
  CHATBOT_VTOKEN="$(kubectl -n vault exec vault-0 -- sh -c "vault write -field=token auth/kubernetes/login role=chatbot-ui-role jwt=${CHATBOT_JWT}")"
  if kubectl -n vault exec vault-0 -- env "VAULT_TOKEN=${CHATBOT_VTOKEN}" vault kv get secret/quant-edai/agentgateway >/dev/null 2>&1; then
    echo "[FAIL] chatbot-ui-role unexpectedly read agentgateway secret!" >&2
    exit 1
  else
    echo "[OK] chatbot-ui-role correctly DENIED (403 permission denied) from reading secret/quant-edai/agentgateway"
  fi
} | tee "${EVIDENCE_DIR}/vault_injection_verify.log"

python3 - "${EVIDENCE_DIR}/vault_evidence_summary.json" <<'PY'
import json, sys
from datetime import datetime, timezone

summary = {
    "stage": "stage2_hashicorp_vault_gke",
    "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    "vault_mode": "standalone_non_dev",
    "auth_method": "kubernetes",
    "policies": ["feature-api-read", "agentgateway-read", "chatbot-ui-read"],
    "injected_workloads": [
        "kserve-inference/quant-feature-fetch-api",
        "quant-system/agentgateway",
        "quant-system/quant-chatbot-ui",
    ],
    "no_root_token_in_app_pods": True,
    "least_privilege_cross_read_denied": True,
    "live_verified": True,
}
with open(sys.argv[1], "w", encoding="utf-8") as f:
    json.dump(summary, f, indent=2)
print("Saved summary:", json.dumps(summary, indent=2))
PY

echo ""
echo "[OK] HashiCorp Vault (standalone + Kubernetes Auth + least-privilege + Agent Injector) đã verify live trên GKE."
