#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — IaC Phase 4 Self-Verification Script (Makefile & Cleanup Script)
# ==============================================================================
# Kiểm tra toàn bộ hạng mục Giai đoạn 4 của rubic/plan_iac.md (offline, 0 đồng):
#   1. Tồn tại make/10_iac.mk, đã include trong Makefile gốc
#   2. Tồn tại scripts/ops/gcp_cleanup_check.sh (executable + bash -n PASS)
#   3. Đủ 13 targets trong make/10_iac.mk (gồm alias Rubric M2-42 & M2-43)
#   4. Chạy thật make tf-validate, make ansible-lint và make iac-check
#
# Cách dùng:
#   bash infra/iac/verify-phase4.sh
# ==============================================================================

set -u

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
MK_FILE="${REPO_ROOT}/make/10_iac.mk"
ROOT_MK="${REPO_ROOT}/Makefile"
CLEANUP_SCRIPT="${REPO_ROOT}/scripts/ops/gcp_cleanup_check.sh"

PASS=0
FAIL=0

ok()   { echo "[OK]   $1"; PASS=$((PASS + 1)); }
fail() { echo "[FAIL] $1"; FAIL=$((FAIL + 1)); }

echo "=== 1. Kiểm tra file cấu hình Makefile & Cleanup Script ==="
if [[ -f "${MK_FILE}" ]]; then
  ok "Tồn tại: make/10_iac.mk"
else
  fail "Thiếu: make/10_iac.mk"
fi

if grep -q '10_iac.mk' "${ROOT_MK}"; then
  ok "Root Makefile đã include make/10_iac.mk"
else
  fail "Root Makefile CHƯA include make/10_iac.mk"
fi

if [[ -f "${CLEANUP_SCRIPT}" && -x "${CLEANUP_SCRIPT}" ]] && bash -n "${CLEANUP_SCRIPT}" >/dev/null 2>&1; then
  ok "scripts/ops/gcp_cleanup_check.sh tồn tại, executable & cú pháp bash PASS"
else
  fail "scripts/ops/gcp_cleanup_check.sh thiếu, chưa chmod +x hoặc lỗi cú pháp"
fi

echo ""
echo "=== 2. Kiểm tra đủ 13 target IaC trong make/10_iac.mk ==="
TARGETS=(
  tf-validate
  ansible-lint
  iac-check
  iac-init
  iac-plan
  iac-apply
  iac-push-image
  iac-seed-gcs
  iac-inventory
  iac-deploy
  iac-verify
  iac-destroy
  iac-cleanup-check
)
MISSING=0
for t in "${TARGETS[@]}"; do
  if ! grep -qE "^${t}:" "${MK_FILE}"; then
    fail "Thiếu target '${t}' trong make/10_iac.mk"
    MISSING=1
  fi
done
if [[ "${MISSING}" -eq 0 ]]; then
  ok "Đủ ${#TARGETS[@]}/${#TARGETS[@]} target IaC trong make/10_iac.mk"
fi

echo ""
echo "=== 3. Chạy thật các target kiểm tra offline (Rubric M2-42, M2-43 & Gitleaks) ==="
if (cd "${REPO_ROOT}" && make tf-validate >/dev/null 2>&1); then
  ok "make tf-validate (Rubric M2-42): PASS"
else
  fail "make tf-validate (Rubric M2-42): FAIL"
fi

if (cd "${REPO_ROOT}" && make ansible-lint >/dev/null 2>&1); then
  ok "make ansible-lint (Rubric M2-43): PASS"
else
  fail "make ansible-lint (Rubric M2-43): FAIL"
fi

if (cd "${REPO_ROOT}" && make iac-check >/dev/null 2>&1); then
  ok "make iac-check (tf-validate + ansible-lint + Gitleaks --staged): PASS"
else
  fail "make iac-check: FAIL (kiểm tra Docker daemon đã bật chưa)"
fi

echo ""
echo "=== Kết quả Phase 4: ${PASS} đạt / ${FAIL} chưa đạt ==="
if [[ "${FAIL}" -gt 0 ]]; then
  exit 1
fi
