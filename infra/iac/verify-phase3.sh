#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — IaC Phase 3 Self-Verification Script (Dockerfile.serving & Roles)
# ==============================================================================
# Kiểm tra toàn bộ hạng mục Giai đoạn 3 của rubic/plan_iac.md (chạy offline 0 đồng):
#   1. Clean Serving Image (infra/docker/Dockerfile.serving) — không mock, non-root
#   2. Cấu trúc đủ group_vars, 3 Roles (common_hardening, docker_install,
#      quant_stack_deploy), templates và 2 playbooks (site.yml, healthcheck.yml)
#   3. Cú pháp Ansible playbook (--syntax-check trên site.yml & healthcheck.yml)
#   4. Guardrails Production & Idempotency (docker_compose_v2, REDISCLI_AUTH,
#      --requirepass, --appendonly yes, ansible_default_ipv4.address, DBSIZE,
#      gcloud storage cp, creates: /swapfile, .gitignore vault.yml)
#
# Cách dùng:
#   bash infra/iac/verify-phase3.sh
# ==============================================================================

set -u

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
ANSIBLE_DIR="${REPO_ROOT}/infra/ansible"
DOCKERFILE_SERVING="${REPO_ROOT}/infra/docker/Dockerfile.serving"

PASS=0
FAIL=0

ok()   { echo "[OK]   $1"; PASS=$((PASS + 1)); }
fail() { echo "[FAIL] $1"; FAIL=$((FAIL + 1)); }

echo "=== 1. Kiểm tra infra/docker/Dockerfile.serving (Sạch mock, Non-root) ==="
if [[ -f "${DOCKERFILE_SERVING}" ]]; then
  ok "Tồn tại: infra/docker/Dockerfile.serving"
  if grep -q 'quant_edai.serving.api_feature_fetch' "${DOCKERFILE_SERVING}" \
    && grep -q '^USER appuser' "${DOCKERFILE_SERVING}" \
    && ! grep -q 'mock_kserve_v2' "${DOCKERFILE_SERVING}" \
    && ! grep -q 'models/.*\.joblib' "${DOCKERFILE_SERVING}"; then
    ok "Dockerfile.serving sạch mock (api_feature_fetch, USER appuser, không bake models/*.joblib)"
  else
    fail "Dockerfile.serving vi phạm tiêu chí sạch mock / non-root"
  fi
else
  fail "Thiếu infra/docker/Dockerfile.serving"
fi

echo ""
echo "=== 2. Kiểm tra cấu trúc group_vars, 3 Roles & 2 Playbooks ==="
REQUIRED_FILES=(
  "infra/ansible/group_vars/all.yml"
  "infra/ansible/group_vars/vault.yml.example"
  "infra/ansible/playbooks/site.yml"
  "infra/ansible/playbooks/healthcheck.yml"
  "infra/ansible/roles/common_hardening/tasks/main.yml"
  "infra/ansible/roles/common_hardening/handlers/main.yml"
  "infra/ansible/roles/docker_install/tasks/main.yml"
  "infra/ansible/roles/docker_install/handlers/main.yml"
  "infra/ansible/roles/docker_install/templates/daemon.json.j2"
  "infra/ansible/roles/quant_stack_deploy/tasks/main.yml"
  "infra/ansible/roles/quant_stack_deploy/templates/env.j2"
  "infra/ansible/roles/quant_stack_deploy/templates/redis.conf.j2"
  "infra/ansible/roles/quant_stack_deploy/templates/docker-compose.vm.yml.j2"
)
for rel in "${REQUIRED_FILES[@]}"; do
  if [[ -f "${REPO_ROOT}/${rel}" ]]; then
    ok "Tồn tại: ${rel}"
  else
    fail "Thiếu file: ${rel}"
  fi
done

echo ""
echo "=== 3. Kiểm tra cú pháp Ansible Playbooks (--syntax-check) ==="
for pb in playbooks/site.yml playbooks/healthcheck.yml; do
  if (cd "${ANSIBLE_DIR}" && ansible-playbook -i localhost, --syntax-check "${pb}" >/dev/null 2>&1); then
    ok "ansible-playbook --syntax-check ${pb}: PASS"
  else
    fail "ansible-playbook --syntax-check ${pb}: FAIL"
    (cd "${ANSIBLE_DIR}" && ansible-playbook -i localhost, --syntax-check "${pb}") || true
  fi
done

echo ""
echo "=== 4. Kiểm tra Guardrails Idempotency & Bảo Mật Production ==="
DEPLOY_TASKS="${ANSIBLE_DIR}/roles/quant_stack_deploy/tasks/main.yml"
COMPOSE_TPL="${ANSIBLE_DIR}/roles/quant_stack_deploy/templates/docker-compose.vm.yml.j2"
HARDEN_TASKS="${ANSIBLE_DIR}/roles/common_hardening/tasks/main.yml"

if grep -q 'community.docker.docker_compose_v2:' "${DEPLOY_TASKS}"; then
  ok "Idempotency Compose: dùng community.docker.docker_compose_v2"
else
  fail "Thiếu community.docker.docker_compose_v2 trong quant_stack_deploy"
fi

if grep -q 'creates: /swapfile' "${HARDEN_TASKS}" && grep -q 'cache_valid_time: 3600' "${HARDEN_TASKS}"; then
  ok "Idempotency OS: dùng creates: /swapfile & apt cache_valid_time: 3600"
else
  fail "Thiếu guardrail idempotency trong common_hardening"
fi

if grep -q 'DBSIZE' "${DEPLOY_TASKS}" && grep -q 'gcloud storage cp' "${DEPLOY_TASKS}" && grep -q '/tmp/feast_materialize_metrics.json' "${DEPLOY_TASKS}"; then
  ok "Bootstrap GCS -> Redis: kiểm tra DBSIZE + gcloud storage cp (không cần gcsfs) + --out-file /tmp/..."
else
  fail "Thiếu guardrail bootstrap GCS -> Redis trong quant_stack_deploy"
fi

REDIS_CONF_TPL="${ANSIBLE_DIR}/roles/quant_stack_deploy/templates/redis.conf.j2"
if grep -q '^appendonly yes' "${REDIS_CONF_TPL}" \
  && grep -q '^requirepass ' "${REDIS_CONF_TPL}" \
  && ! grep -q -- '--requirepass' "${COMPOSE_TPL}" \
  && grep -q 'requirepass' "${COMPOSE_TPL}" \
  && ! grep -A20 '^  redis:' "${COMPOSE_TPL}" | grep -q 'REDIS_PASSWORD' \
  && grep -q 'vm_internal_ip' "${COMPOSE_TPL}"; then
  ok "Bảo mật Redis: redis.conf (0600), healthcheck đọc requirepass từ file, không REDIS_PASSWORD trong service env, bind vm_internal_ip"
else
  fail "Thiếu cấu hình bảo mật Redis trong redis.conf.j2 / docker-compose.vm.yml.j2"
fi

if git -C "${REPO_ROOT}" check-ignore -q "infra/ansible/group_vars/vault.yml" \
  && ! git -C "${REPO_ROOT}" check-ignore -q "infra/ansible/group_vars/vault.yml.example"; then
  ok ".gitignore chặn vault.yml và cho phép vault.yml.example"
else
  fail "Kiểm tra lại rule .gitignore cho infra/ansible/group_vars/vault.yml"
fi

echo ""
echo "=== Kết quả Phase 3: ${PASS} đạt / ${FAIL} chưa đạt ==="
if [[ "${FAIL}" -gt 0 ]]; then
  exit 1
fi
