#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — IaC Phase 0: Idempotent GCP Prerequisites Bootstrap
# ==============================================================================
# Thực hiện 4 tác vụ chuẩn bị trên GCP theo rubic/plan_iac.md (Giai đoạn 0):
#   1. Bật 5 GCP APIs: compute, container, artifactregistry, storage, iam
#   2. Tạo Service Account quyền tối thiểu (roles/compute.viewer) cho Ansible
#      Dynamic Inventory và tải key JSON vào ~/iac-secrets/ (ngoài Git)
#   3. Kiểm tra / tạo mới cặp khóa SSH Ed25519 (~/.ssh/id_ed25519)
#   4. Tạo GCS Bucket cho Terraform Remote State (bật versioning + uniform access)
#
# Cách dùng:
#   source infra/iac/00-env.sh
#   bash infra/iac/setup-gcp-prereqs.sh
# ==============================================================================

set -euo pipefail

PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null || true)}"
REGION="${REGION:-asia-southeast1}"
ANSIBLE_SA_NAME="${ANSIBLE_SA_NAME:-quant-ansible-inv-sa}"
SA_KEY_PATH="${SA_KEY_PATH:-$HOME/iac-secrets/quant-ansible-inv-sa.json}"
SSH_KEY_PATH="${SSH_KEY_PATH:-$HOME/.ssh/id_ed25519}"
TF_STATE_BUCKET="${TF_STATE_BUCKET:-${PROJECT_ID}-quant-tf-state}"

if [[ -z "${PROJECT_ID}" || "${PROJECT_ID}" == "(unset)" || "${PROJECT_ID}" == "your-gcp-project-id" ]]; then
  echo "[ERROR] PROJECT_ID chưa hợp lệ. Hãy nạp infra/iac/00-env.sh hoặc chạy:" >&2
  echo "        gcloud config set project <YOUR_PROJECT_ID>" >&2
  exit 1
fi

SA_EMAIL="${ANSIBLE_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"

echo "=============================================================================="
echo " Quant EDAI — IaC Phase 0 GCP Bootstrap"
echo "   PROJECT_ID      : ${PROJECT_ID}"
echo "   REGION          : ${REGION}"
echo "   ANSIBLE_SA      : ${SA_EMAIL} (roles/compute.viewer)"
echo "   SA_KEY_PATH     : ${SA_KEY_PATH}"
echo "   SSH_KEY_PATH    : ${SSH_KEY_PATH}"
echo "   TF_STATE_BUCKET : gs://${TF_STATE_BUCKET}"
echo "=============================================================================="

echo ""
echo "[1/4] Bật 5 GCP APIs cần thiết..."
gcloud services enable \
  compute.googleapis.com \
  container.googleapis.com \
  artifactregistry.googleapis.com \
  storage.googleapis.com \
  iam.googleapis.com \
  --project="${PROJECT_ID}"

echo ""
echo "[2/4] Tạo Service Account quyền tối thiểu (roles/compute.viewer) cho Ansible Dynamic Inventory..."
if gcloud iam service-accounts describe "${SA_EMAIL}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  echo "  -> Service Account đã tồn tại: ${SA_EMAIL} (bỏ qua tạo mới)"
else
  gcloud iam service-accounts create "${ANSIBLE_SA_NAME}" \
    --display-name="Quant EDAI Ansible Dynamic Inventory (Read-Only)" \
    --project="${PROJECT_ID}"
fi

gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/compute.viewer" \
  --condition=None >/dev/null
echo "  -> Đã gắn role roles/compute.viewer cho ${SA_EMAIL}"

mkdir -p "$(dirname "${SA_KEY_PATH}")"
chmod 700 "$(dirname "${SA_KEY_PATH}")"
if [[ -f "${SA_KEY_PATH}" ]]; then
  echo "  -> Key JSON đã tồn tại tại ${SA_KEY_PATH} (bỏ qua để không tạo thừa key)"
else
  gcloud iam service-accounts keys create "${SA_KEY_PATH}" \
    --iam-account="${SA_EMAIL}" \
    --project="${PROJECT_ID}"
  chmod 600 "${SA_KEY_PATH}"
  echo "  -> Đã tạo key JSON (chmod 600): ${SA_KEY_PATH}"
fi

echo ""
echo "[3/4] Kiểm tra cặp khóa SSH Ed25519..."
if [[ -f "${SSH_KEY_PATH}.pub" ]]; then
  echo "  -> SSH Public Key đã tồn tại: ${SSH_KEY_PATH}.pub"
else
  mkdir -p "$(dirname "${SSH_KEY_PATH}")"
  chmod 700 "$(dirname "${SSH_KEY_PATH}")"
  ssh-keygen -t ed25519 -C "quant-edai-iac" -f "${SSH_KEY_PATH}" -N ""
  echo "  -> Đã tạo mới SSH key: ${SSH_KEY_PATH}.pub"
fi

echo ""
echo "[4/4] Tạo GCS Bucket cho Terraform Remote State (bật versioning + public_access_prevention)..."
if gcloud storage buckets describe "gs://${TF_STATE_BUCKET}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  echo "  -> Bucket đã tồn tại: gs://${TF_STATE_BUCKET}"
else
  gcloud storage buckets create "gs://${TF_STATE_BUCKET}" \
    --project="${PROJECT_ID}" \
    --location="${REGION}" \
    --uniform-bucket-level-access \
    --public-access-prevention
  echo "  -> Đã tạo bucket: gs://${TF_STATE_BUCKET}"
fi

gcloud storage buckets update "gs://${TF_STATE_BUCKET}" --versioning --public-access-prevention >/dev/null
echo "  -> Đã bật versioning & public_access_prevention trên gs://${TF_STATE_BUCKET}"

echo ""
echo "[DONE] Hoàn tất chuẩn bị GCP cho Giai đoạn 0."
echo "Bước tiếp theo: chạy kiểm tra với 'bash infra/iac/verify-phase0.sh --live'"
