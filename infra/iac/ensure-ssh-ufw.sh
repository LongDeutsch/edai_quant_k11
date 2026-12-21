#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Reopen SSH when host UFW still allows only a previous admin IP
# ==============================================================================
# make iac-deploy updates the GCP firewall for the current admin_cidr, but UFW
# inside the VM is updated by Ansible over SSH. If UFW still blocks that SSH
# connection, this script installs a startup script that allows the current
# admin_cidr on port 22, reboots the VM so the script runs, and waits for SSH.
#
# The VM is rebooted only when TCP port 22 is unreachable.
# ==============================================================================

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TF_PROD="${REPO_ROOT}/infra/terraform/environments/prod"
TFVARS="${TF_PROD}/terraform.tfvars"
VM_NAME="${VM_NAME:-quant-edai-app-vm}"
ZONE="${ZONE:-asia-southeast1-b}"
WAIT_SECONDS="${SSH_RECOVERY_WAIT_SECONDS:-240}"

if [[ -z "${PROJECT_ID:-}" ]]; then
  PROJECT_ID="$(terraform -chdir="${TF_PROD}" output -raw project_id 2>/dev/null || true)"
fi
if [[ -z "${PROJECT_ID}" || "${PROJECT_ID}" == "your-gcp-project-id" ]]; then
  PROJECT_ID="$(gcloud config get-value project 2>/dev/null || true)"
fi

VM_IP="$(terraform -chdir="${TF_PROD}" output -raw vm_external_ip 2>/dev/null || true)"
if [[ -z "${VM_IP}" || "${VM_IP}" == "null" ]]; then
  echo "==> Chưa có IP của VM trong Terraform output, bỏ qua bước mở lại SSH."
  exit 0
fi

ADMIN_CIDR="${ADMIN_CIDR:-}"
if [[ -z "${ADMIN_CIDR}" && -f "${TFVARS}" ]]; then
  ADMIN_CIDR="$(awk -F'=' '/^[[:space:]]*admin_cidr[[:space:]]*=/ {
    gsub(/[[:space:]"]/, "", $2)
    sub(/#.*/, "", $2)
    print $2
    exit
  }' "${TFVARS}")"
fi

if [[ ! "${ADMIN_CIDR}" =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}/32$ || "${ADMIN_CIDR}" == "0.0.0.0/32" ]]; then
  echo "[ERROR] admin_cidr không hợp lệ để mở SSH trên UFW: '${ADMIN_CIDR}'." >&2
  exit 1
fi

port_open() {
  nc -z -G 5 "${VM_IP}" 22 >/dev/null 2>&1
}

if port_open; then
  echo "==> Cổng SSH 22 của ${VM_IP} đang kết nối được, không cần khởi động lại VM."
  exit 0
fi

if [[ -z "${PROJECT_ID}" || "${PROJECT_ID}" == "(unset)" ]]; then
  echo "[ERROR] Không xác định được PROJECT_ID để cập nhật startup script." >&2
  exit 1
fi

VM_STATUS="$(gcloud compute instances describe "${VM_NAME}" \
  --zone="${ZONE}" \
  --project="${PROJECT_ID}" \
  --format='value(status)' 2>/dev/null || true)"
if [[ "${VM_STATUS}" != "RUNNING" ]]; then
  echo "[ERROR] VM ${VM_NAME} không ở trạng thái RUNNING (status='${VM_STATUS:-không tìm thấy}')." >&2
  exit 1
fi

echo "==> Cổng SSH 22 của ${VM_IP} chưa kết nối được."
echo "    Ghi startup script cho phép UFW mở SSH từ ${ADMIN_CIDR}, rồi khởi động lại VM."

SCRIPT_FILE="$(mktemp)"
trap 'rm -f "${SCRIPT_FILE}"' EXIT
cat > "${SCRIPT_FILE}" <<EOF
#!/bin/bash
# Allow SSH from the current admin CIDR if host UFW is blocking it.
if command -v ufw >/dev/null 2>&1; then
  ufw allow from ${ADMIN_CIDR} to any port 22 proto tcp comment 'SSH admin CIDR'
fi
EOF

gcloud compute instances add-metadata "${VM_NAME}" \
  --zone="${ZONE}" \
  --project="${PROJECT_ID}" \
  --metadata-from-file=startup-script="${SCRIPT_FILE}"

gcloud compute instances reset "${VM_NAME}" \
  --zone="${ZONE}" \
  --project="${PROJECT_ID}"

echo "==> Đang đợi cổng SSH 22 mở lại (tối đa ${WAIT_SECONDS}s)..."
deadline=$((SECONDS + WAIT_SECONDS))
while (( SECONDS < deadline )); do
  if port_open; then
    echo "==> Cổng SSH 22 của ${VM_IP} đã kết nối được."
    exit 0
  fi
  sleep 5
done

echo "[ERROR] Cổng SSH 22 của ${VM_IP} vẫn chưa kết nối được sau khi khởi động lại VM." >&2
echo "        Kiểm tra log khởi động: gcloud compute instances get-serial-port-output ${VM_NAME} --zone=${ZONE} --project=${PROJECT_ID}" >&2
exit 1
