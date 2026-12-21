#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — GCP Billable Resource Cleanup Check (Budget Guardrail <= $200)
# ==============================================================================
# Quét nhanh toàn bộ 9 nhóm tài nguyên có thể phát sinh chi phí nếu quên tắt:
#   1. GKE Clusters
#   2. Compute Engine VMs
#   3. Persistent Disks
#   4. Static / External IP Addresses
#   5. Custom Firewall Rules (bỏ qua default-*)
#   6. GCS Buckets (lưu ý: giữ lại bucket Terraform Remote State)
#   7. Forwarding Rules (NGINX Ingress Load Balancer)
#   8. Target Pools (Network LB của ingress-nginx)
#   9. Backend Services (HTTP(S) LB nếu có)
#
# Cách dùng:
#   bash scripts/ops/gcp_cleanup_check.sh
#   # hoặc: make iac-cleanup-check
# ==============================================================================

set -u

PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null || true)}"
PROJECT_ARG=()
if [[ -n "${PROJECT_ID}" && "${PROJECT_ID}" != "(unset)" && "${PROJECT_ID}" != "your-gcp-project-id" ]]; then
  PROJECT_ARG=(--project="${PROJECT_ID}")
  echo "=============================================================================="
  echo " GCP Cleanup Check — Project: ${PROJECT_ID}"
  echo "=============================================================================="
else
  echo "=============================================================================="
  echo " GCP Cleanup Check — Default gcloud project"
  echo "=============================================================================="
fi

echo ""
echo "=== 1. GKE Clusters (tính phí node & regional control plane) ==="
gcloud container clusters list "${PROJECT_ARG[@]}" || true

echo ""
echo "=== 2. Compute Engine VMs ==="
gcloud compute instances list "${PROJECT_ARG[@]}" || true

echo ""
echo "=== 3. Persistent Disks (vẫn tính phí nếu mồ côi sau khi xóa VM/GKE) ==="
gcloud compute disks list "${PROJECT_ARG[@]}" || true

echo ""
echo "=== 4. Static / Reserved External IP Addresses (tính phí nếu không gắn VM) ==="
gcloud compute addresses list "${PROJECT_ARG[@]}" || true

echo ""
echo "=== 5. Custom Firewall Rules (bỏ qua rule default-*) ==="
gcloud compute firewall-rules list "${PROJECT_ARG[@]}" --filter="NOT name~^default-" || true

echo ""
echo "=== 6. GCS Buckets (giữ lại bucket *-quant-tf-state để dùng cho lần sau) ==="
gcloud storage buckets list "${PROJECT_ARG[@]}" --format="table(name,location,storage_class,versioning.enabled)" || true

echo ""
echo "=== 7. Forwarding Rules (NGINX Ingress / GCP Load Balancer — Batch B) ==="
gcloud compute forwarding-rules list "${PROJECT_ARG[@]}" || true

echo ""
echo "=== 8. Target Pools (Network LB của ingress-nginx) ==="
gcloud compute target-pools list "${PROJECT_ARG[@]}" || true

echo ""
echo "=== 9. Backend Services (HTTP(S) Load Balancer nếu còn sót) ==="
gcloud compute backend-services list "${PROJECT_ARG[@]}" || true

echo ""
echo "[DONE] Nếu vẫn còn VM, GKE, Disk hoặc Load Balancer chạy sót, chạy 'make iac-teardown-ingress' rồi 'make iac-destroy'."
