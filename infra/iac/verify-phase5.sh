#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — IaC Phase 5 Self-Verification Script (GKE Manifest, Evidence & Docs)
# ==============================================================================
# Kiểm tra toàn bộ hạng mục Giai đoạn 5 của rubic/plan_iac.md (offline, 0 đồng):
#   1. Manifest GKE độc lập (infra/k8s/gke/feature_fetch_api_gke.yaml):
#      namespace kserve-inference, type: ClusterIP, secretKeyRef, non-root 10001
#   2. Scripts deploy-gke-demo.sh & collect-phase5-evidence.sh (executable + bash -n)
#   3. Tài liệu docs/IAC_GCP_ARCHITECTURE.md + link trong README.md gốc
#   4. Chạy thu thập evidence offline (collect-phase5-evidence.sh) & xác nhận output
#
# Cách dùng:
#   bash infra/iac/verify-phase5.sh
# ==============================================================================

set -u

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
GKE_YAML="${REPO_ROOT}/infra/k8s/gke/feature_fetch_api_gke.yaml"
DEPLOY_GKE="${REPO_ROOT}/infra/iac/deploy-gke-demo.sh"
COLLECT_EV="${REPO_ROOT}/infra/iac/collect-phase5-evidence.sh"
ARCH_DOC="${REPO_ROOT}/docs/IAC_GCP_ARCHITECTURE.md"
ROOT_README="${REPO_ROOT}/README.md"

PASS=0
FAIL=0

ok()   { echo "[OK]   $1"; PASS=$((PASS + 1)); }
fail() { echo "[FAIL] $1"; FAIL=$((FAIL + 1)); }

echo "=== 1. Kiểm tra Manifest riêng cho GKE (không sửa manifest Kind) ==="
if [[ -f "${GKE_YAML}" ]]; then
  ok "Tồn tại: infra/k8s/gke/feature_fetch_api_gke.yaml"
  if grep -q 'name: kserve-inference' "${GKE_YAML}" \
    && grep -q 'type: ClusterIP' "${GKE_YAML}" \
    && ! grep -q 'type: NodePort' "${GKE_YAML}" \
    && grep -q 'secretKeyRef:' "${GKE_YAML}" \
    && grep -q 'runAsNonRoot: true' "${GKE_YAML}"; then
    ok "GKE manifest chuẩn production (ClusterIP, kserve-inference, K8s Secret REDIS_URL, non-root)"
  else
    fail "GKE manifest thiếu 1 trong các guardrail (ClusterIP, kserve-inference, secretKeyRef, runAsNonRoot)"
  fi
else
  fail "Thiếu infra/k8s/gke/feature_fetch_api_gke.yaml"
fi

echo ""
echo "=== 2. Kiểm tra Scripts Giai đoạn 5 ==="
for s in "${DEPLOY_GKE}" "${COLLECT_EV}"; do
  if [[ -f "${s}" && -x "${s}" ]] && bash -n "${s}" >/dev/null 2>&1; then
    ok "Script executable & bash -n PASS: ${s#"${REPO_ROOT}/"}"
  else
    fail "Script thiếu, chưa chmod +x hoặc lỗi cú pháp: ${s#"${REPO_ROOT}/"}"
  fi
done

echo ""
echo "=== 3. Kiểm tra Tài liệu Kiến trúc & Liên kết README ==="
if [[ -f "${ARCH_DOC}" ]] && grep -q 'mermaid' "${ARCH_DOC}"; then
  ok "Tồn tại docs/IAC_GCP_ARCHITECTURE.md kèm sơ đồ Mermaid"
else
  fail "Thiếu docs/IAC_GCP_ARCHITECTURE.md hoặc thiếu sơ đồ kiến trúc"
fi

if grep -q 'docs/IAC_GCP_ARCHITECTURE.md' "${ROOT_README}"; then
  ok "README.md gốc đã gắn link tới docs/IAC_GCP_ARCHITECTURE.md"
else
  fail "README.md gốc CHƯA gắn link tới docs/IAC_GCP_ARCHITECTURE.md"
fi

echo ""
echo "=== 4. Chạy thu thập bằng chứng Offline (evidence/iac/) ==="
if bash "${COLLECT_EV}" >/dev/null 2>&1 \
  && [[ -f "${REPO_ROOT}/evidence/iac/phase5_offline_check.log" ]] \
  && [[ -f "${REPO_ROOT}/evidence/iac/phase5_evidence_summary.json" ]]; then
  ok "collect-phase5-evidence.sh (offline): PASS -> đã tạo evidence/iac/phase5_offline_check.log & summary JSON"
else
  fail "collect-phase5-evidence.sh (offline): FAIL"
fi

echo ""
echo "=== Kết quả Phase 5: ${PASS} đạt / ${FAIL} chưa đạt ==="
if [[ "${FAIL}" -gt 0 ]]; then
  exit 1
fi
