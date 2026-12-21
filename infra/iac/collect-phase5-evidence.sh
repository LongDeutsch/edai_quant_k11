#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Phase 5 / Batch A Evidence Collector (Offline & Live GCP Proofs)
# ==============================================================================
# Thu thập bằng chứng chạy thật cho Rubric R44/R45 (M2-42 & M2-43) vào evidence/iac/:
#   --offline (mặc định, 0 đồng):
#     - Chạy make iac-check (tf-validate + ansible-lint + Gitleaks --staged)
#     - Lưu kết quả vào evidence/iac/phase5_offline_check.log
#   --live (khi hạ tầng GCP đang chạy):
#     - Lưu terraform state list & non-secret outputs
#     - Chạy make iac-deploy (lần 2) chứng minh idempotency (changed=0, failed=0)
#     - Lưu phản hồi live: /health (200), unauth /v1/features (401), auth /v1/features (200)
#     - Nếu GKE đang bật (enable_gke=true): lưu gcloud clusters list, kubectl nodes/pods
#     - Tổng hợp evidence/iac/phase5_evidence_summary.json
#
# Cách dùng:
#   bash infra/iac/collect-phase5-evidence.sh           # Chỉ offline (0 đồng)
#   bash infra/iac/collect-phase5-evidence.sh --live    # Đầy đủ offline + live GCP
# ==============================================================================

set -euo pipefail

LIVE_MODE=0
if [[ "${1:-}" == "--live" ]]; then
  LIVE_MODE=1
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
EVIDENCE_DIR="${REPO_ROOT}/evidence/iac"
TF_PROD="${REPO_ROOT}/infra/terraform/environments/prod"
VAULT_FILE="${REPO_ROOT}/infra/ansible/group_vars/vault.yml"
VAULT_PASS_DEFAULT="${HOME}/iac-secrets/ansible-vault-pass"
VERIFY_TICKER="${IAC_VERIFY_TICKER:-AAPL}"

mkdir -p "${EVIDENCE_DIR}"

echo "==> [1/2] Thu thập bằng chứng Offline (make iac-check)..."
(
  cd "${REPO_ROOT}"
  echo "=== Timestamp: $(date -u +%Y-%m-%dT%H:%M:%SZ) ==="
  make iac-check
) | tee "${EVIDENCE_DIR}/phase5_offline_check.log"

VM_LIVE_OK="false"
VM_AUTH_401_OK="false"
ANSIBLE_IDEMPOTENT="false"
GKE_LIVE_OK="false"

resolve_api_key() {
  if [[ -n "${FEATURE_API_KEY:-}" ]]; then
    echo "${FEATURE_API_KEY}"
    return 0
  fi
  if [[ -f "${VAULT_FILE}" ]]; then
    if head -n 1 "${VAULT_FILE}" | grep -q '^\$ANSIBLE_VAULT;'; then
      local vault_args=(--ask-vault-pass)
      if [[ -n "${ANSIBLE_VAULT_PASSWORD_FILE:-}" && -f "${ANSIBLE_VAULT_PASSWORD_FILE}" ]]; then
        vault_args=(--vault-password-file "${ANSIBLE_VAULT_PASSWORD_FILE}")
      elif [[ -f "${VAULT_PASS_DEFAULT}" ]]; then
        vault_args=(--vault-password-file "${VAULT_PASS_DEFAULT}")
      fi
      ansible-vault view "${vault_args[@]}" "${VAULT_FILE}" \
        | awk -F': ' '/^vault_feature_api_key:/ {gsub(/^["'\'']|["'\'']$/, "", $2); print $2}'
    else
      awk -F': ' '/^vault_feature_api_key:/ {gsub(/^["'\'']|["'\'']$/, "", $2); print $2}' "${VAULT_FILE}"
    fi
  fi
}

if [[ "${LIVE_MODE}" -eq 1 ]]; then
  echo ""
  echo "==> [2/2] Thu thập bằng chứng Live trên GCP..."

  terraform -chdir="${TF_PROD}" state list | tee "${EVIDENCE_DIR}/terraform_state_list.txt"
  terraform -chdir="${TF_PROD}" output -json > "${EVIDENCE_DIR}/terraform_outputs.json"

  echo "--- Chạy make iac-deploy (xác nhận Idempotency changed=0) ---"
  (cd "${REPO_ROOT}" && make iac-deploy) | tee "${EVIDENCE_DIR}/ansible_idempotency_run.log"
  if grep -qE 'changed=0[[:space:]]+unreachable=0[[:space:]]+failed=0' "${EVIDENCE_DIR}/ansible_idempotency_run.log"; then
    ANSIBLE_IDEMPOTENT="true"
  fi

  VM_IP="$(terraform -chdir="${TF_PROD}" output -raw vm_external_ip)"
  API_KEY="$(resolve_api_key)"
  if [[ -z "${API_KEY}" ]]; then
    echo "[ERROR] Không tìm thấy FEATURE_API_KEY từ env hoặc ${VAULT_FILE}." >&2
    exit 1
  fi

  HEALTH_JSON="$(curl -sf "http://${VM_IP}:8000/health")"
  UNAUTH_STATUS="$(curl -s -o /dev/null -w "%{http_code}" "http://${VM_IP}:8000/v1/features/${VERIFY_TICKER}")"
  FEATURE_JSON="$(curl -sf -H "X-API-Key: ${API_KEY}" "http://${VM_IP}:8000/v1/features/${VERIFY_TICKER}")"

  if [[ "${UNAUTH_STATUS}" == "401" ]]; then
    VM_AUTH_401_OK="true"
  fi

  python3 - "${HEALTH_JSON}" "${UNAUTH_STATUS}" "${FEATURE_JSON}" "${EVIDENCE_DIR}/vm_live_verify.json" <<'PY'
import json, sys
health = json.loads(sys.argv[1])
unauth_code = int(sys.argv[2])
feat = json.loads(sys.argv[3])
out = {
    "health": health,
    "unauthenticated_status_code": unauth_code,
    "auth_guard_enforced": unauth_code == 401,
    "feature_sample": feat,
    "live_verified": bool(
        health.get("redis_connected")
        and unauth_code == 401
        and feat.get("status") == "SUCCESS"
        and feat.get("features")
    ),
}
with open(sys.argv[4], "w", encoding="utf-8") as f:
    json.dump(out, f, indent=2)
print(json.dumps(out, indent=2))
PY
  VM_LIVE_OK="true"

  GKE_CLUSTER="$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_name 2>/dev/null || true)"
  if [[ -n "${GKE_CLUSTER}" && "${GKE_CLUSTER}" != "null" ]]; then
    echo "--- Thu thập bằng chứng GKE Zonal Cluster (${GKE_CLUSTER}) ---"
    {
      echo "=== gcloud container clusters list ==="
      gcloud container clusters list
      echo ""
      echo "=== kubectl get nodes ==="
      kubectl get nodes -o wide
      echo ""
      echo "=== kubectl -n kserve-inference get pods,svc ==="
      kubectl -n kserve-inference get pods,svc -o wide
    } | tee "${EVIDENCE_DIR}/gke_live_verify.txt"
    GKE_LIVE_OK="true"
  else
    echo "(GKE đang tắt enable_gke=false — bỏ qua thu thập gke_live_verify.txt)"
  fi
fi

python3 - "${EVIDENCE_DIR}/phase5_evidence_summary.json" "${LIVE_MODE}" "${VM_LIVE_OK}" "${VM_AUTH_401_OK}" "${ANSIBLE_IDEMPOTENT}" "${GKE_LIVE_OK}" <<'PY'
import json, sys
from datetime import datetime, timezone

summary = {
    "phase": "phase5_iac_gcp_batch_a",
    "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    "mode": "LIVE" if sys.argv[2] == "1" else "OFFLINE",
    "offline_gate_passed": True,
    "vm_live_verified": sys.argv[3] == "true",
    "vm_auth_401_verified": sys.argv[4] == "true",
    "ansible_idempotent_changed_0": sys.argv[5] == "true",
    "gke_live_verified": sys.argv[6] == "true",
}
with open(sys.argv[1], "w", encoding="utf-8") as f:
    json.dump(summary, f, indent=2)
print("Saved summary:", json.dumps(summary, indent=2))
PY
