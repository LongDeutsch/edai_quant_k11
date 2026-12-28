#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Safe Ingress & GCP Load Balancer Teardown (Run BEFORE iac-destroy)
# ==============================================================================
# Xóa quant-chatbot-ingress và gỡ Helm release ingress-nginx để GCP xóa sạch
# External Load Balancer / Forwarding Rule / External IP trước khi `terraform destroy`
# (tránh lỗi kẹt VPC hoặc tài nguyên mạng mồ côi phát sinh phí).
#
# Usage:
#   bash infra/iac/teardown-ingress-gke.sh
#   # sau đó mới chạy: make iac-destroy && make iac-cleanup-check
# ==============================================================================

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

if ! kubectl cluster-info >/dev/null 2>&1; then
  echo "==> Cluster không truy cập được (có thể đã destroy). Bỏ qua teardown Ingress."
  exit 0
fi

echo "==> [1/2] Xóa toàn bộ Ingress (Batch B + Stage 4 Multi-UI)..."
kubectl -n quant-system delete ingress quant-chatbot-ingress --ignore-not-found
kubectl -n observability delete ingress quant-observability-ingress quant-logs-redirect-ingress --ignore-not-found
kubectl -n kagent delete ingress quant-agent-ui-ingress --ignore-not-found
kubectl -n agentregistry delete ingress quant-registry-ui-ingress --ignore-not-found

echo "==> [2/2] Gỡ cài đặt Helm release ingress-nginx để GCP xóa External Load Balancer..."
if helm status ingress-nginx -n ingress-nginx >/dev/null 2>&1; then
  helm uninstall ingress-nginx -n ingress-nginx --wait
  kubectl delete namespace ingress-nginx --ignore-not-found
  echo "    Đợi 20s để GCP hoàn tất giải phóng Forwarding Rule & Load Balancer..."
  sleep 20
else
  echo "    (ingress-nginx không tồn tại — bỏ qua)"
fi

echo "[OK] Đã dọn sạch NGINX Ingress & Load Balancer. Giờ có thể chạy 'make iac-destroy' an toàn."
