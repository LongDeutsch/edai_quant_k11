#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Batch B Step 4: Deploy Standalone Cloud Chatbot UI on GKE
# ==============================================================================
# - Uses immutable git SHA tag (IAC_IMAGE_TAG) from Artifact Registry
# - Injects ONLY GATEWAY_API_KEY & FEATURE_API_KEY into chatbot-ui-secrets
#   (NEVER injects OPENAI_API_KEY into UI pod)
# - Verifies 1/1 Ready, /_stcore/health (200), and zero OPENAI_API_KEY in pod env
#
# Usage:
#   bash infra/iac/deploy-chatbot-ui-gke.sh
# ==============================================================================

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TF_PROD="${REPO_ROOT}/infra/terraform/environments/prod"
MANIFEST="${REPO_ROOT}/infra/k8s/gke/streamlit_ui_gke.yaml"
VAULT_FILE="${REPO_ROOT}/infra/ansible/group_vars/vault.yml"
VAULT_PASS_DEFAULT="${HOME}/iac-secrets/ansible-vault-pass"
IMAGE_TAG="${IAC_IMAGE_TAG:-$(git -C "${REPO_ROOT}" rev-parse --short HEAD 2>/dev/null || echo v1)}"

GKE_CLUSTER="$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_name 2>/dev/null || true)"
GKE_ZONE="$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_zone 2>/dev/null || true)"
PROJECT_ID="$(terraform -chdir="${TF_PROD}" output -raw project_id 2>/dev/null || gcloud config get-value project 2>/dev/null || true)"
AR_REPO="$(terraform -chdir="${TF_PROD}" output -raw artifact_repo_url)"

if [[ -z "${GKE_CLUSTER}" || "${GKE_CLUSTER}" == "null" || -z "${GKE_ZONE}" || "${GKE_ZONE}" == "null" ]]; then
  echo "[ERROR] GKE chưa được bật." >&2
  exit 1
fi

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

GW_KEY="$(resolve_secret GATEWAY_API_KEY vault_gateway_api_key)"
FAPI_KEY="$(resolve_secret FEATURE_API_KEY vault_feature_api_key)"

if [[ -z "${GW_KEY}" || "${GW_KEY}" == CHANGE_ME_* || -z "${FAPI_KEY}" || "${FAPI_KEY}" == CHANGE_ME_* ]]; then
  echo "[ERROR] Thiếu GATEWAY_API_KEY hoặc FEATURE_API_KEY hợp lệ." >&2
  exit 1
fi

echo "==> [1/3] Tạo K8s Secret 'chatbot-ui-secrets' (CHỈ có GATEWAY_API_KEY + FEATURE_API_KEY)..."
gcloud container clusters get-credentials "${GKE_CLUSTER}" --zone "${GKE_ZONE}" --project "${PROJECT_ID}"
kubectl create namespace quant-system --dry-run=client -o yaml | kubectl apply -f -
kubectl -n quant-system create secret generic chatbot-ui-secrets \
  --from-literal="gateway_api_key=${GW_KEY}" \
  --from-literal="feature_api_key=${FAPI_KEY}" \
  --dry-run=client -o yaml | kubectl apply -f -

echo "==> [2/3] Triển khai Quant Chatbot UI (image: ${AR_REPO}/chatbot-ui:${IMAGE_TAG})..."
sed -e "s|__ARTIFACT_REPO_URL__|${AR_REPO}|g" -e "s|__IMAGE_TAG__|${IMAGE_TAG}|g" "${MANIFEST}" | kubectl apply -f -
kubectl -n quant-system rollout status deployment/quant-chatbot-ui --timeout=300s
kubectl -n quant-system get pods,svc -l app=quant-chatbot-ui

echo "==> [3/3] Xác minh /_stcore/health & cách ly Secret (không có OPENAI_API_KEY)..."
POD_NAME="$(kubectl -n quant-system get pods -l app=quant-chatbot-ui -o jsonpath='{.items[0].metadata.name}')"
kubectl -n quant-system exec "${POD_NAME}" -- \
  python -c "import os, urllib.request; assert 'OPENAI_API_KEY' not in os.environ, 'LEAK: OPENAI_API_KEY in UI pod!'; print('Health:', urllib.request.urlopen('http://127.0.0.1:8501/_stcore/health', timeout=3).read().decode())"

echo "[OK] Quant Chatbot UI (tag=${IMAGE_TAG}) đã sẵn sàng 1/1 Ready trên GKE."
