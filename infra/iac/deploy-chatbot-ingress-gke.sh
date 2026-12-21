#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Batch B Step 5: Install NGINX Ingress + Self-Signed TLS +
#                              Basic Auth + Rate Limit (429) for Chatbot UI
# ==============================================================================
# - Installs ingress-nginx with controller.config.limit-req-status-code="429"
# - Uses Self-Signed TLS Secret by default (0 MiB extra RAM on 4 GB e2-medium)
# - Protects Chatbot UI with Basic Auth ('chatbot-basic-auth') & Rate Limit 30 rps
# - Verifies unauthenticated -> 401 and authenticated -> 200 over HTTPS
#
# Teardown BEFORE `make iac-destroy`:
#   bash infra/iac/teardown-ingress-gke.sh
# ==============================================================================

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TF_PROD="${REPO_ROOT}/infra/terraform/environments/prod"
MANIFEST="${REPO_ROOT}/infra/k8s/gke/ingress_chatbot_gke.yaml"
VAULT_FILE="${REPO_ROOT}/infra/ansible/group_vars/vault.yml"
VAULT_PASS_DEFAULT="${HOME}/iac-secrets/ansible-vault-pass"
BASIC_USER="${INGRESS_BASIC_AUTH_USER:-quantadmin}"

GKE_CLUSTER="$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_name 2>/dev/null || true)"
GKE_ZONE="$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_zone 2>/dev/null || true)"
PROJECT_ID="$(terraform -chdir="${TF_PROD}" output -raw project_id 2>/dev/null || gcloud config get-value project 2>/dev/null || true)"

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

BASIC_PASS="${INGRESS_BASIC_AUTH_PASSWORD:-$(read_vault_key vault_ingress_basic_auth_password)}"
if [[ -z "${BASIC_PASS}" ]]; then
  BASIC_PASS="$(read_dotenv_key INGRESS_BASIC_AUTH_PASSWORD)"
fi
if [[ -z "${BASIC_PASS}" || "${BASIC_PASS}" == CHANGE_ME_* ]]; then
  echo "[ERROR] Thiếu INGRESS_BASIC_AUTH_PASSWORD hoặc vault_ingress_basic_auth_password trong ${VAULT_FILE}." >&2
  exit 1
fi

gcloud container clusters get-credentials "${GKE_CLUSTER}" --zone "${GKE_ZONE}" --project "${PROJECT_ID}"

echo "==> [1/4] Cài đặt NGINX Ingress Controller (limit-req-status-code=429, 100m/128Mi)..."
helm repo add ingress-nginx https://kubernetes.github.io/ingress-nginx >/dev/null 2>&1 || true
helm repo update ingress-nginx >/dev/null
helm upgrade --install ingress-nginx ingress-nginx/ingress-nginx \
  --version 4.15.1 \
  --namespace ingress-nginx \
  --create-namespace \
  --set controller.config.limit-req-status-code="429" \
  --set controller.service.externalTrafficPolicy=Local \
  --set controller.resources.requests.cpu="100m" \
  --set controller.resources.requests.memory="128Mi" \
  --set controller.resources.limits.cpu="300m" \
  --set controller.resources.limits.memory="256Mi" \
  --wait --timeout 5m

echo "==> [2/4] Đợi GCP External Load Balancer cấp IP..."
LB_IP=""
for _ in $(seq 1 30); do
  LB_IP="$(kubectl -n ingress-nginx get svc ingress-nginx-controller -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>/dev/null || true)"
  if [[ -n "${LB_IP}" ]]; then
    break
  fi
  sleep 5
done
if [[ -z "${LB_IP}" ]]; then
  echo "[ERROR] Hết thời gian chờ External IP của ingress-nginx-controller." >&2
  exit 1
fi
HOST="quant.${LB_IP}.sslip.io"
echo "    External LB IP = ${LB_IP} | Host = https://${HOST}"

echo "==> [3/4] Tạo Self-Signed TLS Secret & Basic Auth Secret (trong /tmp, tự xóa sau khi apply)..."
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

openssl req -x509 -nodes -days 30 -newkey rsa:2048 \
  -keyout "${TMP_DIR}/tls.key" -out "${TMP_DIR}/tls.crt" \
  -subj "/CN=${HOST}/O=QuantEDAI" \
  -addext "subjectAltName=DNS:${HOST}" 2>/dev/null

kubectl -n quant-system create secret tls quant-chatbot-tls \
  --key="${TMP_DIR}/tls.key" --cert="${TMP_DIR}/tls.crt" \
  --dry-run=client -o yaml | kubectl apply -f -

if command -v htpasswd >/dev/null 2>&1; then
  htpasswd -nbB "${BASIC_USER}" "${BASIC_PASS}" > "${TMP_DIR}/auth"
else
  python3 - "${BASIC_USER}" "${BASIC_PASS}" "${TMP_DIR}/auth" <<'PY'
import base64, hashlib, sys
user, pwd, out_path = sys.argv[1], sys.argv[2], sys.argv[3]
digest = base64.b64encode(hashlib.sha1(pwd.encode("utf-8")).digest()).decode("ascii")
with open(out_path, "w", encoding="utf-8") as f:
    f.write(f"{user}:{{SHA}}{digest}\n")
PY
fi

kubectl -n quant-system create secret generic chatbot-basic-auth \
  --from-file=auth="${TMP_DIR}/auth" \
  --dry-run=client -o yaml | kubectl apply -f -

echo "==> [4/4] Apply Ingress & kiểm chứng HTTPS + Basic Auth (401 -> 200)..."
sed "s|__LB_IP__|${LB_IP}|g" "${MANIFEST}" | kubectl apply -f -
sleep 10

UNAUTH_CODE="$(curl -sk -o /dev/null -w "%{http_code}" "https://${HOST}/_stcore/health")"
AUTH_CODE="$(curl -sk -u "${BASIC_USER}:${BASIC_PASS}" -o /dev/null -w "%{http_code}" "https://${HOST}/_stcore/health")"
echo "    HTTPS without Basic Auth: ${UNAUTH_CODE} (expect 401)"
echo "    HTTPS with Basic Auth   : ${AUTH_CODE} (expect 200)"
test "${UNAUTH_CODE}" = "401" || { echo "[ERROR] Expected 401 without Basic Auth, got ${UNAUTH_CODE}" >&2; exit 1; }
test "${AUTH_CODE}" = "200" || { echo "[ERROR] Expected 200 with Basic Auth, got ${AUTH_CODE}" >&2; exit 1; }

echo "==> [4b/4] Kiểm chứng rate-limit trả 429 khi vượt ngưỡng (curl song song)..."
RATE_TMP="$(mktemp)"
# limit-rps=30 + burst=90: 180 request dễ bị hấp thụ hết. Bắn dày hơn để vượt bucket.
seq 1 360 | xargs -P 120 -I{} curl -sk -u "${BASIC_USER}:${BASIC_PASS}" -o /dev/null -w "%{http_code}\n" \
  "https://${HOST}/_stcore/health" >> "${RATE_TMP}" || true
if grep -q '^429$' "${RATE_TMP}"; then
  echo "    Rate limit trả 429 như kỳ vọng."
else
  rm -f "${RATE_TMP}"
  echo "[ERROR] Expected HTTP 429 after exceeding limit-rps=30, did not observe 429." >&2
  exit 1
fi
rm -f "${RATE_TMP}"

echo ""
echo "[OK] Quant Research Chatbot đã sẵn sàng qua HTTPS + Basic Auth + Rate Limit (429):"
echo "     URL  : https://${HOST}"
echo "     User : ${BASIC_USER}"
echo "     (Lưu ý: khi destroy, chạy 'make iac-teardown-ingress' TRƯỚC 'make iac-destroy'.)"
