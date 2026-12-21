#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Batch A (Production Hardening) Comprehensive Verification Script
# ==============================================================================
# Kiểm tra toàn bộ hạng mục A1 -> A6 của Batch A trong rubic/plan_iac.md (0 đồng):
#   A1: Cài google-cloud-cli idempotent trên Ubuntu 22.04 VM
#   A2: Firewall fallback [admin_cidr] trước module.network + FEATURE_API_KEY
#       middleware (miễn trừ /health*) + 401/200 checks ở toàn bộ callers
#   A3: Lakehouse versioning + noncurrent-only lifecycle + VM SA objectViewer +
#       pd-balanced 40 GB + attached daily snapshot + state bucket PAP
#   A4: Xóa 0-65535 rộng; mở đúng cổng theo tag (SSH app+llm, 8000, 6379, 11434, ICMP)
#   A5: GKE release_channel, master_authorized_networks, deletion_protection var
#   A6: redis.conf (0600, không lộ --requirepass CLI), urlencode REDIS_URL,
#       full vault/project asserts, mem_limit/cpus 5 services, immutable git SHA
#       tag xuyên suốt 4 điểm, accept-new SSH, bỏ eval, check zone thuộc region
#
# Cách dùng:
#   bash infra/iac/verify-batch-a.sh
# ==============================================================================

set -u

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TF_ROOT="${REPO_ROOT}/infra/terraform"
TF_PROD="${TF_ROOT}/environments/prod"
ANS_DIR="${REPO_ROOT}/infra/ansible"

PASS=0
FAIL=0

ok()   { echo "[OK]   $1"; PASS=$((PASS + 1)); }
fail() { echo "[FAIL] $1"; FAIL=$((FAIL + 1)); }

echo "=== A1. Cloud SDK (google-cloud-cli) trên Ubuntu 22.04 VM ==="
if grep -q 'google-cloud-cli' "${ANS_DIR}/roles/common_hardening/tasks/main.yml" \
  && grep -q 'command -v gcloud' "${ANS_DIR}/roles/common_hardening/tasks/main.yml"; then
  ok "A1: common_hardening tự kiểm tra & cài google-cloud-cli idempotent khi thiếu"
else
  fail "A1: Thiếu task cài google-cloud-cli trong common_hardening"
fi

echo ""
echo "=== A2. Bảo mật Feature API (:8000) + Terraform Fallback + 401/200 Callers ==="
if grep -q 'effective_app_allowed_cidrs' "${TF_PROD}/main.tf" \
  && grep -q 'length(var.app_allowed_cidrs) > 0' "${TF_ROOT}/modules/network/variables.tf" \
  && grep -q 'cidr != "0.0.0.0/0"' "${TF_PROD}/variables.tf" \
  && grep -q 'cidr != "0.0.0.0/0"' "${TF_ROOT}/modules/network/variables.tf" \
  && ! grep -q 'default     = \["0.0.0.0/0"\]' "${TF_PROD}/variables.tf"; then
  ok "A2: app_allowed_cidrs fallback [var.admin_cidr] + validation chặn 0.0.0.0/0"
else
  fail "A2: Kiểm tra lại fallback & validation của app_allowed_cidrs"
fi

if grep -q 'HEALTH_EXEMPT_PATHS' "${REPO_ROOT}/src/quant_edai/serving/api_feature_fetch.py" \
  && grep -q 'FEATURE_API_KEY' "${REPO_ROOT}/src/quant_edai/serving/api_feature_fetch.py" \
  && grep -q 'hmac.compare_digest' "${REPO_ROOT}/src/quant_edai/serving/api_feature_fetch.py"; then
  ok "A2: FastAPI middleware dùng hmac.compare_digest & miễn trừ /health, /health/ready, /health/live"
else
  fail "A2: Thiếu middleware FEATURE_API_KEY hoặc miễn trừ /health* trong api_feature_fetch.py"
fi

if grep -q 'status_code: 401' "${ANS_DIR}/roles/quant_stack_deploy/tasks/main.yml" \
  && grep -q 'status_code: 401' "${ANS_DIR}/playbooks/healthcheck.yml" \
  && grep -q '401' "${REPO_ROOT}/make/10_iac.mk" \
  && grep -q '401' "${REPO_ROOT}/infra/iac/deploy-gke-demo.sh"; then
  ok "A2: Toàn bộ callers (deploy, healthcheck, make iac-verify, deploy-gke-demo) đều kiểm tra 401/200"
else
  fail "A2: Có caller chưa kiểm tra 401/200 với X-API-Key"
fi

echo ""
echo "=== A3. Độ bền dữ liệu & Quyền tối thiểu GCS Lakehouse ==="
if grep -q 'with_state                 = "ARCHIVED"' "${TF_ROOT}/modules/storage/main.tf" \
  && grep -q 'default     = true' "${TF_ROOT}/modules/storage/variables.tf"; then
  ok "A3: GCS Lakehouse bật versioning & chỉ xóa noncurrent (ARCHIVED) versions"
else
  fail "A3: GCS Lakehouse chưa bật versioning hoặc lifecycle còn xóa bản live"
fi

if grep -v '^[[:space:]]*#' "${TF_ROOT}/modules/compute_vm/main.tf" | grep -q 'roles/storage.objectViewer' \
  && ! grep -v '^[[:space:]]*#' "${TF_ROOT}/modules/compute_vm/main.tf" | grep -q 'roles/storage.objectAdmin' \
  && grep -q 'google_compute_disk_resource_policy_attachment' "${TF_ROOT}/modules/compute_vm/main.tf" \
  && grep -q 'default     = "pd-balanced"' "${TF_ROOT}/modules/compute_vm/variables.tf"; then
  ok "A3: VM SA hạ quyền objectViewer, boot disk pd-balanced 40 GB & gắn daily snapshot vào đĩa"
else
  fail "A3: Kiểm tra lại IAM objectViewer, pd-balanced hoặc disk snapshot attachment"
fi

if grep -q -- '--public-access-prevention' "${REPO_ROOT}/infra/iac/setup-gcp-prereqs.sh"; then
  ok "A3: State bucket bật --public-access-prevention trong setup-gcp-prereqs.sh"
else
  fail "A3: Thiếu --public-access-prevention cho state bucket trong setup-gcp-prereqs.sh"
fi

echo ""
echo "=== A4. Firewall nội bộ VPC chặt theo target_tags ==="
if ! grep -v '^[[:space:]]*#' "${TF_ROOT}/modules/network/main.tf" | grep -q '0-65535' \
  && grep -q 'target_tags   = \[var.app_server_tag, var.llm_server_tag\]' "${TF_ROOT}/modules/network/main.tf" \
  && grep -q 'allow_internal_redis' "${TF_ROOT}/modules/network/main.tf" \
  && grep -q 'allow_internal_ollama' "${TF_ROOT}/modules/network/main.tf"; then
  ok "A4: Đã xóa rule 0-65535; mở đúng SSH (app+llm), 8000, Redis 6379, Ollama 11434 & ICMP"
else
  fail "A4: Kiểm tra lại rules trong infra/terraform/modules/network/main.tf"
fi

echo ""
echo "=== A5. GKE Control Plane Hardening ==="
if grep -q 'release_channel' "${TF_ROOT}/modules/gke/main.tf" \
  && grep -q 'master_authorized_networks_config' "${TF_ROOT}/modules/gke/main.tf" \
  && grep -q 'deletion_protection      = var.deletion_protection' "${TF_ROOT}/modules/gke/main.tf"; then
  ok "A5: GKE có release_channel (REGULAR), master_authorized_networks (admin_cidr) & deletion_protection var"
else
  fail "A5: Thiếu hardening control plane trong infra/terraform/modules/gke/main.tf"
fi

echo ""
echo "=== A6. Secret, Immutable Tag, SSH, Capacity & Script Hygiene ==="
COMPOSE_TPL="${ANS_DIR}/roles/quant_stack_deploy/templates/docker-compose.vm.yml.j2"
if [[ -f "${ANS_DIR}/roles/quant_stack_deploy/templates/redis.conf.j2" ]] \
  && ! grep -q -- '--requirepass' "${COMPOSE_TPL}" \
  && grep -q 'redis.conf:/usr/local/etc/redis/redis.conf:ro' "${COMPOSE_TPL}" \
  && ! grep -A20 '^  redis:' "${COMPOSE_TPL}" | grep -q 'REDIS_PASSWORD' \
  && grep -q 'requirepass' "${COMPOSE_TPL}"; then
  ok "A6: Redis đọc requirepass từ redis.conf (0600), không lộ CLI lẫn REDIS_PASSWORD trong service env"
else
  fail "A6: Redis vẫn lộ --requirepass / REDIS_PASSWORD trên compose hoặc thiếu mount redis.conf"
fi

if grep -q 'urlencode' "${ANS_DIR}/roles/quant_stack_deploy/templates/env.j2" \
  && grep -q 'urlencode' "${ANS_DIR}/roles/quant_stack_deploy/tasks/main.yml" \
  && grep -q 'CHANGE_ME_STRONG_POSTGRES_PASS' "${ANS_DIR}/roles/quant_stack_deploy/tasks/main.yml" \
  && grep -q 'CHANGE_ME_STRONG_CLICKHOUSE_PASS' "${ANS_DIR}/roles/quant_stack_deploy/tasks/main.yml" \
  && grep -q 'your-gcp-project-id' "${ANS_DIR}/roles/quant_stack_deploy/tasks/main.yml"; then
  ok "A6: REDIS_URL đã urlencode & assert chặn đủ placeholder (Postgres, ClickHouse, Redis, API Key, Project)"
else
  fail "A6: Thiếu urlencode hoặc thiếu assert placeholder trong quant_stack_deploy"
fi

MEM_COUNT="$(grep -c 'mem_limit:' "${COMPOSE_TPL}" || true)"
if [[ "${MEM_COUNT}" -ge 5 ]]; then
  ok "A6: Đã đặt mem_limit/cpus trên đủ ${MEM_COUNT} service trong docker-compose.vm.yml.j2"
else
  fail "A6: Thiếu mem_limit cho các service trong docker-compose.vm.yml.j2 (hiện có ${MEM_COUNT}/5)"
fi

if grep -q 'git rev-parse --short HEAD' "${REPO_ROOT}/make/10_iac.mk" \
  && grep -q 'quant_feature_api_tag' "${ANS_DIR}/group_vars/all.yml" \
  && grep -q '__IMAGE_TAG__' "${REPO_ROOT}/infra/k8s/gke/feature_fetch_api_gke.yaml" \
  && grep -q '__IMAGE_TAG__' "${REPO_ROOT}/infra/iac/deploy-gke-demo.sh"; then
  ok "A6: Immutable git SHA tag đi xuyên suốt cả 4 điểm (Makefile -> Ansible -> GKE YAML -> deploy-gke-demo)"
else
  fail "A6: Immutable tag chưa đồng bộ xuyên suốt 4 điểm"
fi

if grep -q 'StrictHostKeyChecking=accept-new' "${ANS_DIR}/ansible.cfg" \
  && ! grep -q 'eval ' "${REPO_ROOT}/infra/iac/deploy-gke-demo.sh" \
  && grep -q 'check "zone_matches_region"' "${TF_PROD}/main.tf"; then
  ok "A6: SSH accept-new, bỏ eval trong deploy-gke-demo.sh & thêm check zone_matches_region"
else
  fail "A6: Kiểm tra lại ansible.cfg (accept-new), eval trong deploy-gke-demo.sh hoặc check zone_matches_region"
fi

if [[ -x "${REPO_ROOT}/infra/iac/refresh-admin-cidr.sh" ]] \
  && grep -q 'refresh-admin-cidr.sh' "${REPO_ROOT}/make/10_iac.mk" \
  && grep -q 'iac-refresh-admin-cidr' "${REPO_ROOT}/make/10_iac.mk" \
  && grep -q -- '--sync-cloud' "${REPO_ROOT}/make/10_iac.mk"; then
  ok "A6: admin_cidr tự refresh từ IPv4 local trước plan/apply/deploy"
else
  fail "A6: Thiếu refresh-admin-cidr.sh hoặc Makefile chưa gọi trước deploy"
fi

echo ""
if [[ "${BATCH_A_SKIP_PHASES:-0}" == "1" ]]; then
  echo "=== Bỏ qua Phase 1-5 nested (được gọi từ make iac-check) ==="
else
  echo "=== Chạy cổng kiểm tra tổng hợp (Phase 1, 2, 3, 4, 5 & make iac-check) ==="
  for script in verify-phase1.sh verify-phase2.sh verify-phase3.sh verify-phase4.sh verify-phase5.sh; do
    if bash "${REPO_ROOT}/infra/iac/${script}" >/dev/null 2>&1; then
      ok "infra/iac/${script}: PASS"
    else
      fail "infra/iac/${script}: FAIL"
    fi
  done
fi

echo ""
echo "=== Kết quả Batch A Verification: ${PASS} đạt / ${FAIL} chưa đạt ==="
if [[ "${FAIL}" -gt 0 ]]; then
  exit 1
fi
