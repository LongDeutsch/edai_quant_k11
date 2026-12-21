#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Deploy & Verify FastAPI Feature Fetch Pod on GKE Zonal Cluster
# ==============================================================================
# Batch A Hardened:
#   - No `eval`: invokes `gcloud container clusters get-credentials` directly
#   - Uses immutable git SHA tag (IAC_IMAGE_TAG) across Artifact Registry & GKE
#   - URL-encodes REDIS_PASSWORD before building REDIS_URL K8s Secret
#   - Injects FEATURE_API_KEY via K8s Secret & verifies /health/ready (200),
#     unauthenticated /v1/features (401), and authenticated /v1/features (200)
#
# Cách dùng:
#   bash infra/iac/deploy-gke-demo.sh
# ==============================================================================

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TF_PROD="${REPO_ROOT}/infra/terraform/environments/prod"
MANIFEST="${REPO_ROOT}/infra/k8s/gke/feature_fetch_api_gke.yaml"
VAULT_FILE="${REPO_ROOT}/infra/ansible/group_vars/vault.yml"
VAULT_PASS_DEFAULT="${HOME}/iac-secrets/ansible-vault-pass"
VERIFY_TICKER="${IAC_VERIFY_TICKER:-AAPL}"
IMAGE_TAG="${IAC_IMAGE_TAG:-$(git -C "${REPO_ROOT}" rev-parse --short HEAD 2>/dev/null || echo v1)}"

GKE_CLUSTER="$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_name 2>/dev/null || true)"
GKE_ZONE="$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_zone 2>/dev/null || true)"
PROJECT_ID="$(terraform -chdir="${TF_PROD}" output -raw project_id 2>/dev/null || gcloud config get-value project 2>/dev/null || true)"
AR_REPO="$(terraform -chdir="${TF_PROD}" output -raw artifact_repo_url)"
VM_INTERNAL_IP="$(terraform -chdir="${TF_PROD}" output -raw vm_internal_ip)"

if [[ -z "${GKE_CLUSTER}" || "${GKE_CLUSTER}" == "null" || -z "${GKE_ZONE}" || "${GKE_ZONE}" == "null" ]]; then
  echo "[ERROR] GKE chưa được bật. Hãy chạy:" >&2
  echo "        terraform -chdir=infra/terraform/environments/prod apply -var=\"enable_gke=true\"" >&2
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

REDIS_PASSWORD="${REDIS_PASSWORD:-$(read_vault_key vault_redis_password)}"
FEATURE_API_KEY="${FEATURE_API_KEY:-$(read_vault_key vault_feature_api_key)}"

if [[ -z "${REDIS_PASSWORD}" ]]; then
  echo "[ERROR] Không lấy được REDIS_PASSWORD. Truyền REDIS_PASSWORD=... hoặc kiểm tra ${VAULT_FILE}." >&2
  exit 1
fi

if [[ -z "${FEATURE_API_KEY}" || "${FEATURE_API_KEY}" == "CHANGE_ME_STRONG_FEATURE_API_KEY" ]]; then
  echo "[ERROR] Không lấy được FEATURE_API_KEY hợp lệ. Truyền FEATURE_API_KEY=... hoặc điền vault_feature_api_key trong ${VAULT_FILE}." >&2
  exit 1
fi

ENCODED_REDIS_PASS="$(python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' "${REDIS_PASSWORD}")"

echo "==> [1/4] Cấu hình kubectl trỏ về GKE Zonal Cluster (${GKE_CLUSTER} / ${GKE_ZONE})..."
gcloud container clusters get-credentials "${GKE_CLUSTER}" --zone "${GKE_ZONE}" --project "${PROJECT_ID}"
kubectl get nodes

echo ""
echo "==> [2/4] Tạo namespace kserve-inference & K8s Secret (REDIS_URL -> ${VM_INTERNAL_IP}:6379 + FEATURE_API_KEY)..."
kubectl create namespace kserve-inference --dry-run=client -o yaml | kubectl apply -f -
kubectl -n kserve-inference create secret generic quant-redis-secret \
  --from-literal="redis_url=redis://:${ENCODED_REDIS_PASS}@${VM_INTERNAL_IP}:6379/0" \
  --from-literal="feature_api_key=${FEATURE_API_KEY}" \
  --dry-run=client -o yaml | kubectl apply -f -

echo ""
echo "==> [3/4] Triển khai manifest GKE (image: ${AR_REPO}/feature-api:${IMAGE_TAG}, type: ClusterIP)..."
sed -e "s|__ARTIFACT_REPO_URL__|${AR_REPO}|g" -e "s|__IMAGE_TAG__|${IMAGE_TAG}|g" "${MANIFEST}" | kubectl apply -f -
kubectl -n kserve-inference rollout status deployment/quant-feature-fetch-api --timeout=180s

echo ""
echo "==> [4/4] Xác minh GKE Pod đạt 1/1 Ready, chặn 401 khi thiếu key & trả 200 khi đủ key..."
kubectl -n kserve-inference get pods,svc -l app=quant-feature-fetch-api
POD_NAME="$(kubectl -n kserve-inference get pods -l app=quant-feature-fetch-api -o jsonpath='{.items[0].metadata.name}')"

echo "--- 1. GET /health/ready (không cần API key -> expect 200) ---"
kubectl -n kserve-inference exec "${POD_NAME}" -- \
  python -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8000/health/ready', timeout=3).read().decode())"

echo "--- 2. GET /v1/features/${VERIFY_TICKER} không có X-API-Key (expect 401) ---"
kubectl -n kserve-inference exec "${POD_NAME}" -- \
  python -c "import urllib.request, urllib.error, sys
try:
    urllib.request.urlopen('http://127.0.0.1:8000/v1/features/${VERIFY_TICKER}', timeout=3)
    sys.exit('ERROR: expected 401 but succeeded')
except urllib.error.HTTPError as e:
    assert e.code == 401, f'Expected 401, got {e.code}'
    print('Unauthenticated rejected with HTTP', e.code)"

echo "--- 3. GET /v1/features/${VERIFY_TICKER} có X-API-Key (GKE Pod -> VPC :6379 -> VM Redis -> expect 200) ---"
kubectl -n kserve-inference exec "${POD_NAME}" -- \
  python -c "import os, urllib.request
req = urllib.request.Request('http://127.0.0.1:8000/v1/features/${VERIFY_TICKER}', headers={'X-API-Key': os.environ['FEATURE_API_KEY']})
print(urllib.request.urlopen(req, timeout=3).read().decode())"

echo ""
echo "[OK] GKE Pod quant-feature-fetch-api (tag=${IMAGE_TAG}) đã sẵn sàng 1/1 Ready, enforce API key 401/200 và đọc dữ liệu thật từ VM Redis qua Custom VPC."
