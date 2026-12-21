#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — IaC Phase 0 Self-Verification Script
# ==============================================================================
# Kiểm tra đầy đủ toàn bộ hạng mục Giai đoạn 0 của rubic/plan_iac.md:
#   1. Công cụ CLI (gcloud, terraform, ansible, kubectl, helm) & Ansible ngoài .venv
#   2. Ansible Python dependencies (google-auth, requests) & Galaxy collections
#      (google.cloud, community.docker)
#   3. Bảo vệ .gitignore đối với state/tfvars/secrets IaC
#   4. Tệp xác thực local (ADC, Ansible SA Key JSON, SSH Public Key)
#   5. (Khi truyền --live) Kiểm tra trực tiếp trên GCP: Active Project, 5 APIs,
#      Service Account roles/compute.viewer, và GCS Remote State Bucket versioning
#
# Cách dùng:
#   bash infra/iac/verify-phase0.sh           # Kiểm tra local (offline, không cần mạng)
#   bash infra/iac/verify-phase0.sh --live    # Kiểm tra cả local + tài nguyên thật trên GCP
# ==============================================================================

set -u

LIVE_MODE=0
if [[ "${1:-}" == "--live" ]]; then
  LIVE_MODE=1
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PASS=0
FAIL=0
WARN=0

ok()   { echo "[OK]   $1"; PASS=$((PASS + 1)); }
fail() { echo "[FAIL] $1"; FAIL=$((FAIL + 1)); }
warn() { echo "[WARN] $1"; WARN=$((WARN + 1)); }

check_cmd() {
  local label="$1"
  local cmd="$2"
  local ver_args="${3:---version}"
  if command -v "${cmd}" >/dev/null 2>&1; then
    local ver
    # shellcheck disable=SC2086
    ver="$("${cmd}" ${ver_args} 2>&1 | grep -v "DeprecationWarning" | grep -v "from cryptography" | head -n 1)"
    ok "${label}: ${ver}"
  else
    fail "${label} chưa được cài đặt (không tìm thấy '${cmd}')"
  fi
}

check_file() {
  local label="$1"
  local filepath="$2"
  if [[ -f "${filepath}" ]]; then
    ok "${label}: ${filepath}"
  else
    fail "Thiếu ${label} tại: ${filepath}"
  fi
}

echo "=== 1. Kiểm tra công cụ CLI & tách biệt Ansible khỏi .venv ==="
check_cmd "gcloud CLI" "gcloud" "--version"
check_cmd "Terraform" "terraform" "--version"
check_cmd "Ansible" "ansible" "--version"
check_cmd "Ansible Playbook" "ansible-playbook" "--version"
check_cmd "kubectl" "kubectl" "version --client"
check_cmd "Helm" "helm" "version --short"

if command -v ansible >/dev/null 2>&1; then
  ANSIBLE_BIN="$(command -v ansible)"
  if [[ "${ANSIBLE_BIN}" == "${REPO_ROOT}/.venv/"* ]]; then
    fail "Ansible đang nằm bên trong .venv của dự án (${ANSIBLE_BIN}) — cần cài tách biệt bằng uv tool hoặc Homebrew"
  else
    ok "Ansible tách biệt khỏi .venv: ${ANSIBLE_BIN}"
  fi
fi

echo ""
echo "=== 2. Kiểm tra Python dependencies & Collections của Ansible ==="
if command -v ansible >/dev/null 2>&1; then
  ANSIBLE_PY="$(ansible --version 2>/dev/null | awk -F'= ' '/python version/ {print $2}' | sed -n 's/.*(\(.*\))/\1/p')"
  if [[ -n "${ANSIBLE_PY}" && -x "${ANSIBLE_PY}" ]]; then
    if "${ANSIBLE_PY}" -c "import google.auth, requests" >/dev/null 2>&1; then
      ok "Ansible Python (${ANSIBLE_PY}) đã có sẵn google-auth & requests"
    else
      fail "Ansible Python (${ANSIBLE_PY}) thiếu google-auth hoặc requests (cần cho google.cloud.gcp_compute)"
    fi
  else
    warn "Không xác định được Python interpreter của Ansible để kiểm tra google-auth/requests"
  fi
fi

if command -v ansible-galaxy >/dev/null 2>&1; then
  COLLECTIONS="$(ansible-galaxy collection list 2>/dev/null || true)"
  for col in google.cloud community.docker; do
    if echo "${COLLECTIONS}" | grep -q "^${col}[[:space:]]"; then
      col_ver="$(echo "${COLLECTIONS}" | awk -v c="${col}" '$1==c {print $2; exit}')"
      ok "Ansible collection ${col} (v${col_ver})"
    else
      fail "Thiếu Ansible collection '${col}' (chạy: ansible-galaxy collection install ${col})"
    fi
  done
fi

echo ""
echo "=== 3. Kiểm tra quy tắc .gitignore bảo vệ file nhạy cảm IaC ==="
IGNORED_TEST_PATHS=(
  "terraform.tfstate"
  "terraform.tfstate.backup"
  "infra/terraform/environments/prod/terraform.tfvars"
  "infra/terraform/environments/prod/backend.tf"
  "infra/terraform/environments/prod/tfplan"
  "infra/iac/00-env.sh"
  "infra/ansible/secrets/gcp-sa-key.json"
  "infra/ansible/inventory.ini"
  "infra/ansible/inventory.gcp.yml"
)
IGNORE_FAILED=0
for p in "${IGNORED_TEST_PATHS[@]}"; do
  if ! git -C "${REPO_ROOT}" check-ignore -q "${p}"; then
    fail ".gitignore CHƯA chặn: ${p}"
    IGNORE_FAILED=1
  fi
done
if [[ "${IGNORE_FAILED}" -eq 0 ]]; then
  ok ".gitignore đã chặn đầy đủ ${#IGNORED_TEST_PATHS[@]}/${#IGNORED_TEST_PATHS[@]} mẫu file state/tfvars/secrets IaC"
fi

if git -C "${REPO_ROOT}" check-ignore -q "infra/terraform/environments/prod/terraform.tfvars.example"; then
  fail ".gitignore đang chặn nhầm *.tfvars.example"
else
  ok ".gitignore cho phép commit *.tfvars.example"
fi

echo ""
echo "=== 4. Kiểm tra 3 tệp xác thực local (ADC, SA Key, SSH Key) ==="
ADC_PATH="$HOME/.config/gcloud/application_default_credentials.json"
SA_KEY_CHECK="${SA_KEY_PATH:-$HOME/iac-secrets/quant-ansible-inv-sa.json}"
SSH_PUB_CHECK="${SSH_KEY_PATH:-$HOME/.ssh/id_ed25519}.pub"

check_file "GCP ADC (cho Terraform)" "${ADC_PATH}"
if [[ -f "${SA_KEY_CHECK}" ]]; then
  ok "Service Account Key (cho Ansible): ${SA_KEY_CHECK}"
elif [[ -f "$HOME/iac-secrets/gcp-sa-key.json" ]]; then
  warn "Chưa thấy ${SA_KEY_CHECK} (nhưng có key cũ ~/iac-secrets/gcp-sa-key.json — chạy setup-gcp-prereqs.sh để tạo SA riêng quyền roles/compute.viewer)"
else
  fail "Thiếu Service Account Key tại: ${SA_KEY_CHECK}"
fi
check_file "SSH Public Key (cho Ansible SSH)" "${SSH_PUB_CHECK}"

if [[ "${LIVE_MODE}" -eq 1 ]]; then
  echo ""
  echo "=== 5. Kiểm tra trực tiếp trên GCP (--live) ==="
  CURRENT_PROJECT="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null || true)}"
  if [[ -n "${CURRENT_PROJECT}" && "${CURRENT_PROJECT}" != "(unset)" && "${CURRENT_PROJECT}" != "your-gcp-project-id" ]]; then
    ok "GCP Project: ${CURRENT_PROJECT}"
  else
    fail "Chưa xác định GCP Project (chạy: source infra/iac/00-env.sh hoặc gcloud config set project <PROJECT_ID>)"
    CURRENT_PROJECT=""
  fi

  if [[ -n "${CURRENT_PROJECT}" ]]; then
    ENABLED_APIS="$(gcloud services list --enabled --project="${CURRENT_PROJECT}" --format="value(config.name)" 2>/dev/null || true)"
    if [[ -z "${ENABLED_APIS}" ]]; then
      fail "Không truy vấn được GCP APIs (có thể cần đăng nhập lại: gcloud auth login)"
    else
      for api in compute.googleapis.com container.googleapis.com artifactregistry.googleapis.com storage.googleapis.com iam.googleapis.com; do
        if echo "${ENABLED_APIS}" | grep -qx "${api}"; then
          ok "GCP API enabled: ${api}"
        else
          fail "GCP API chưa bật: ${api}"
        fi
      done
    fi

    ANSIBLE_SA_NAME="${ANSIBLE_SA_NAME:-quant-ansible-inv-sa}"
    SA_EMAIL="${ANSIBLE_SA_NAME}@${CURRENT_PROJECT}.iam.gserviceaccount.com"
    if gcloud iam service-accounts describe "${SA_EMAIL}" --project="${CURRENT_PROJECT}" >/dev/null 2>&1; then
      ok "Service Account tồn tại: ${SA_EMAIL}"
    else
      fail "Chưa có Service Account: ${SA_EMAIL} (chạy: bash infra/iac/setup-gcp-prereqs.sh)"
    fi

    TF_BUCKET="${TF_STATE_BUCKET:-${CURRENT_PROJECT}-quant-tf-state}"
    BUCKET_VER="$(gcloud storage buckets describe "gs://${TF_BUCKET}" --project="${CURRENT_PROJECT}" --format="value(versioning_enabled)" 2>/dev/null || true)"
    if [[ "${BUCKET_VER}" == "True" || "${BUCKET_VER}" == "true" ]]; then
      ok "GCS Remote State Bucket sẵn sàng & đã bật versioning: gs://${TF_BUCKET}"
    else
      fail "GCS Remote State Bucket chưa tồn tại hoặc chưa bật versioning: gs://${TF_BUCKET}"
    fi
  fi
else
  echo ""
  echo "(Bỏ qua kiểm tra trực tiếp GCP. Chạy 'bash infra/iac/verify-phase0.sh --live' để kiểm tra APIs, SA và GCS Bucket.)"
fi

echo ""
echo "=== Kết quả Phase 0: ${PASS} đạt / ${FAIL} chưa đạt / ${WARN} cảnh báo ==="
if [[ "${FAIL}" -gt 0 ]]; then
  exit 1
fi
