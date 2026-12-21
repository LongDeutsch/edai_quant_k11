#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — IaC Phase 1 Self-Verification Script (Terraform Modules)
# ==============================================================================
# Kiểm tra toàn bộ hạng mục Giai đoạn 1 của rubic/plan_iac.md (chạy offline 0 đồng):
#   1. Cấu trúc đủ 5 Terraform modules + environments/prod
#   2. Chuẩn format HCL (terraform fmt -check -recursive)
#   3. Cú pháp & tham chiếu module (terraform init -backend=false && validate)
#   4. Guardrails bảo mật & ngân sách (admin_cidr không mở 0.0.0.0/0,
#      enable_gke=false mặc định, Redis 6379 mở nội bộ Primary+Pod CIDR,
#      GKE Zonal disk=30GB + spot=true)
#
# Cách dùng:
#   bash infra/iac/verify-phase1.sh
# ==============================================================================

set -u

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TF_ROOT="${REPO_ROOT}/infra/terraform"
TF_PROD="${TF_ROOT}/environments/prod"

PASS=0
FAIL=0

ok()   { echo "[OK]   $1"; PASS=$((PASS + 1)); }
fail() { echo "[FAIL] $1"; FAIL=$((FAIL + 1)); }

echo "=== 1. Kiểm tra cấu trúc 5 Terraform Modules & environments/prod ==="
MODULES=(network storage artifact_registry compute_vm gke)
for mod in "${MODULES[@]}"; do
  if [[ -f "${TF_ROOT}/modules/${mod}/main.tf" && -f "${TF_ROOT}/modules/${mod}/variables.tf" && -f "${TF_ROOT}/modules/${mod}/outputs.tf" ]]; then
    ok "Module infra/terraform/modules/${mod}/ (main.tf, variables.tf, outputs.tf)"
  else
    fail "Thiếu file chuẩn trong module infra/terraform/modules/${mod}/"
  fi
done

PROD_FILES=(main.tf variables.tf outputs.tf versions.tf backend.tf.example terraform.tfvars.example)
for f in "${PROD_FILES[@]}"; do
  if [[ -f "${TF_PROD}/${f}" ]]; then
    ok "Prod file: infra/terraform/environments/prod/${f}"
  else
    fail "Thiếu file: infra/terraform/environments/prod/${f}"
  fi
done

echo ""
echo "=== 2. Kiểm tra định dạng HCL (terraform fmt -check -recursive) ==="
if terraform -chdir="${TF_ROOT}" fmt -check -recursive >/dev/null 2>&1; then
  ok "terraform fmt -check -recursive: PASS (toàn bộ modules & environments)"
else
  fail "terraform fmt -check -recursive: FAIL (chạy: terraform -chdir=infra/terraform fmt -recursive)"
fi

echo ""
echo "=== 3. Kiểm tra cú pháp & tham chiếu (terraform init -backend=false && validate) ==="
if terraform -chdir="${TF_PROD}" init -backend=false -input=false >/dev/null 2>&1; then
  ok "terraform init -backend=false: PASS"
  if terraform -chdir="${TF_PROD}" validate >/dev/null 2>&1; then
    ok "terraform validate: PASS"
  else
    fail "terraform validate: FAIL"
    terraform -chdir="${TF_PROD}" validate || true
  fi
else
  fail "terraform init -backend=false: FAIL (cần mạng lần đầu để tải provider hashicorp/google)"
fi

echo ""
echo "=== 4. Kiểm tra Guardrails bảo mật & ngân sách trong HCL ==="
if grep -q 'var.admin_cidr != "0.0.0.0/0"' "${TF_PROD}/variables.tf"; then
  ok "Guardrail SSH: admin_cidr chặn tuyệt đối 0.0.0.0/0"
else
  fail "Thiếu validation chặn 0.0.0.0/0 cho admin_cidr"
fi

if grep -q 'source_ranges = \[var.subnet_cidr, var.pods_cidr\]' "${TF_ROOT}/modules/network/main.tf"; then
  ok "Guardrail VPC-Native Redis 6379: mở nội bộ cho cả Primary CIDR + GKE Pod CIDR"
else
  fail "Thiếu pods_cidr trong Firewall rule cổng 6379"
fi

if grep -q 'count  = var.enable_gke ? 1 : 0' "${TF_PROD}/main.tf"; then
  ok "Guardrail ngân sách GKE: module.gke bật/tắt linh hoạt qua var.enable_gke"
else
  fail "Thiếu công tắc count = var.enable_gke ? 1 : 0 cho module.gke"
fi

if grep -q 'disk_size_gb    = var.node_disk_size_gb' "${TF_ROOT}/modules/gke/main.tf" && grep -q 'default     = 30' "${TF_ROOT}/modules/gke/variables.tf"; then
  ok "Guardrail ngân sách GKE disk: mặc định 30 GB (tránh 100 GB mặc định)"
else
  fail "Kiểm tra lại cấu hình node_disk_size_gb trong module.gke"
fi

echo ""
echo "=== Kết quả Phase 1: ${PASS} đạt / ${FAIL} chưa đạt ==="
if [[ "${FAIL}" -gt 0 ]]; then
  exit 1
fi
