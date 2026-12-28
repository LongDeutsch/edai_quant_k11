#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Stage 4 Deploy: Lean Observability Stack + Extended Multi-UI NGINX
# ==============================================================================
# Deploys on GKE Cloud-C (e2-standard-4, 60 GB disk, Dataplane V2):
#   1. Namespace observability: OTel Collector, Jaeger, Loki + Promtail,
#      Node Exporter, Prometheus (5 alert rules), Grafana (4 dashboards)
#   2. Multi-SAN Self-Signed TLS & Basic Auth synced across quant-system,
#      observability, kagent, and agentregistry namespaces
#   3. Zero-trust NetworkPolicies protecting /metrics (Prometheus-only scrape)
#   4. Extended NGINX Ingress sharing the SINGLE Batch B External Load Balancer:
#      - Chatbot UI:        https://quant.<LB_IP>.sslip.io/
#      - Grafana UI:        https://quant.<LB_IP>.sslip.io/grafana
#      - Logs UI (Loki):    https://quant.<LB_IP>.sslip.io/logs
#      - Jaeger UI:         https://quant.<LB_IP>.sslip.io/jaeger
#      - kagent Agent UI:   https://agent.<LB_IP>.sslip.io/
#      - Agent Registry UI: https://registry.<LB_IP>.sslip.io/
# ==============================================================================

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TF_PROD="${REPO_ROOT}/infra/terraform/environments/prod"
OBS_DIR="${REPO_ROOT}/infra/k8s/gke/observability"
VAULT_FILE="${REPO_ROOT}/infra/ansible/group_vars/vault.yml"
VAULT_PASS_DEFAULT="${HOME}/iac-secrets/ansible-vault-pass"
BASIC_USER="${INGRESS_BASIC_AUTH_USER:-quantadmin}"

GKE_CLUSTER="${GKE_CLUSTER:-$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_name 2>/dev/null || true)}"
GKE_ZONE="${GKE_ZONE:-$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_zone 2>/dev/null || true)}"
PROJECT_ID="${PROJECT_ID:-$(terraform -chdir="${TF_PROD}" output -raw project_id 2>/dev/null || gcloud config get-value project 2>/dev/null || true)}"
VM_INTERNAL_IP="${VM_INTERNAL_IP:-$(terraform -chdir="${TF_PROD}" output -raw vm_internal_ip 2>/dev/null || true)}"

for req_var in GKE_CLUSTER GKE_ZONE PROJECT_ID VM_INTERNAL_IP; do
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

BASIC_PASS="${INGRESS_BASIC_AUTH_PASSWORD:-$(read_vault_key vault_ingress_basic_auth_password)}"
test -n "${BASIC_PASS}" || { echo "[ERROR] Thiếu mật khẩu Basic Auth cho Ingress." >&2; exit 1; }

echo "==> [0/6] Preflight: kiểm tra các namespace nền (Batch B + Stack C)..."
MISSING_NS=()
for req_ns in quant-system kserve-inference kagent agentregistry; do
  if ! kubectl get ns "${req_ns}" >/dev/null 2>&1; then
    MISSING_NS+=("${req_ns}")
  fi
done
if [[ "${#MISSING_NS[@]}" -gt 0 ]]; then
  echo "[ERROR] Thiếu namespace nền trên GKE: ${MISSING_NS[*]}" >&2
  echo "        Hãy chạy Bước 2 (mục 4.4 trong docs/LLM_SERVING_RUNBOOK.md) trước:" >&2
  echo "          bash infra/iac/deploy-gke-demo.sh && bash infra/iac/deploy-llm-gateway-gke.sh && bash infra/iac/deploy-chatbot-ui-gke.sh" >&2
  echo "          make iac-deploy-rag-backend && make iac-deploy-stack-c && bash infra/iac/deploy-chatbot-ingress-gke.sh" >&2
  exit 1
fi

echo "==> [1/6] Kiểm tra ingress-nginx External Load Balancer (cài lại bằng Batch B nếu chưa có)..."
LB_IP="$(kubectl -n ingress-nginx get svc ingress-nginx-controller -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>/dev/null || true)"
if [[ -z "${LB_IP}" ]]; then
  bash "${REPO_ROOT}/infra/iac/deploy-chatbot-ingress-gke.sh"
  LB_IP="$(kubectl -n ingress-nginx get svc ingress-nginx-controller -o jsonpath='{.status.loadBalancer.ingress[0].ip}')"
fi
test -n "${LB_IP}" || { echo "[ERROR] Không tìm thấy External LB IP của ingress-nginx." >&2; exit 1; }
echo "    Using Single NGINX External LB IP: ${LB_IP}"

echo "==> [2/6] Triển khai namespace observability & các dịch vụ (OTel Collector, Jaeger, Loki, Promtail, Node Exporter, Prometheus, Grafana)..."
kubectl apply -f "${OBS_DIR}/namespace.yaml"
kubectl apply -f "${OBS_DIR}/otel-collector.yaml"
kubectl apply -f "${OBS_DIR}/jaeger.yaml"
kubectl apply -f "${OBS_DIR}/loki-promtail.yaml"
kubectl apply -f "${OBS_DIR}/node-exporter.yaml"
sed "s|__VM_INTERNAL_IP__|${VM_INTERNAL_IP}|g" "${OBS_DIR}/prometheus.yaml" | kubectl apply -f -
sed "s|__LB_IP__|${LB_IP}|g" "${OBS_DIR}/grafana.yaml" | kubectl apply -f -

echo "==> [3/6] Áp dụng NetworkPolicies bảo vệ /metrics (chỉ Prometheus được scrape) & cho phép OTel egress..."
kubectl apply -f "${REPO_ROOT}/infra/k8s/gke/networkpolicies_gke.yaml"

echo "==> [4/6] Chờ toàn bộ pod Observability đạt Ready..."
kubectl -n observability rollout status deploy/otel-collector --timeout=180s
kubectl -n observability rollout status deploy/jaeger --timeout=180s
kubectl -n observability rollout status deploy/loki --timeout=180s
kubectl -n observability rollout status deploy/prometheus --timeout=180s
kubectl -n observability rollout status deploy/grafana --timeout=180s
kubectl -n observability rollout status ds/promtail --timeout=180s
kubectl -n observability rollout status ds/node-exporter --timeout=180s

echo "==> [5/6] Tạo Multi-SAN Self-Signed TLS & đồng bộ Basic Auth Secret cho toàn bộ 4 UI namespaces..."
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

SAN="DNS:quant.${LB_IP}.sslip.io,DNS:agent.${LB_IP}.sslip.io,DNS:registry.${LB_IP}.sslip.io,DNS:grafana.${LB_IP}.sslip.io,DNS:jaeger.${LB_IP}.sslip.io,DNS:logs.${LB_IP}.sslip.io"
openssl req -x509 -nodes -days 30 -newkey rsa:2048 \
  -keyout "${TMP_DIR}/tls.key" -out "${TMP_DIR}/tls.crt" \
  -subj "/CN=quant.${LB_IP}.sslip.io/O=QuantEDAI" \
  -addext "subjectAltName=${SAN}" 2>/dev/null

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

for ns in quant-system observability kagent agentregistry; do
  if kubectl get ns "${ns}" >/dev/null 2>&1; then
    kubectl -n "${ns}" create secret tls quant-chatbot-tls \
      --key="${TMP_DIR}/tls.key" --cert="${TMP_DIR}/tls.crt" \
      --dry-run=client -o yaml | kubectl apply -f -
    kubectl -n "${ns}" create secret generic chatbot-basic-auth \
      --from-file=auth="${TMP_DIR}/auth" \
      --dry-run=client -o yaml | kubectl apply -f -
  fi
done

echo "==> [6/6] Mở rộng NGINX Ingress cho đủ 6 UI trên CÙNG 1 Load Balancer (${LB_IP})..."
sed "s|__LB_IP__|${LB_IP}|g" "${OBS_DIR}/ingress-all-uis.yaml" | kubectl apply -f -

echo ""
echo "[OK] Stage 4 Observability + Multi-UI NGINX Ingress đã sẵn sàng:"
echo "     1. Chatbot UI        : https://quant.${LB_IP}.sslip.io/"
echo "     2. Grafana UI        : https://quant.${LB_IP}.sslip.io/grafana"
echo "     3. Logs UI (Loki)    : https://quant.${LB_IP}.sslip.io/logs"
echo "     4. Jaeger UI         : https://quant.${LB_IP}.sslip.io/jaeger"
echo "     5. kagent Agent UI   : https://agent.${LB_IP}.sslip.io/"
echo "     6. Agent Registry UI : https://registry.${LB_IP}.sslip.io/"
echo "     Basic Auth User      : ${BASIC_USER}"
