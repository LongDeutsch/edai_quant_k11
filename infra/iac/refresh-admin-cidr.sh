#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Refresh admin_cidr from the current local public IPv4
# ==============================================================================
# Trước mỗi lần plan/apply/deploy:
#   1. Lấy IPv4 public của máy local (curl -4)
#   2. Ghi admin_cidr=<IPv4>/32 vào terraform.tfvars (gitignored)
#   3. Export TF_VAR_admin_cidr / ADMIN_CIDR cho Terraform & Ansible
#   4. Nếu --sync-cloud và IP đổi so với state: apply lại firewall + GKE API lock
#
# Usage:
#   bash infra/iac/refresh-admin-cidr.sh
#   bash infra/iac/refresh-admin-cidr.sh --sync-cloud
#   eval "$(bash infra/iac/refresh-admin-cidr.sh --export)"
# ==============================================================================

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TF_PROD="${REPO_ROOT}/infra/terraform/environments/prod"
TFVARS="${TF_PROD}/terraform.tfvars"
TF_CICD="${REPO_ROOT}/infra/terraform/environments/cicd"
TFVARS_CICD="${TF_CICD}/terraform.tfvars"
SYNC_CLOUD=0
EXPORT_ONLY=0

for arg in "$@"; do
  case "${arg}" in
    --sync-cloud) SYNC_CLOUD=1 ;;
    --export) EXPORT_ONLY=1 ;;
    *)
      echo "[ERROR] Unknown argument: ${arg}" >&2
      exit 1
      ;;
  esac
done

is_ipv4() {
  local ip="$1" o1 o2 o3 o4
  [[ "${ip}" =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}$ ]] || return 1
  IFS='.' read -r o1 o2 o3 o4 <<<"${ip}"
  for octet in "${o1}" "${o2}" "${o3}" "${o4}"; do
    [[ "$((10#${octet}))" -le 255 ]] || return 1
  done
}

detect_ipv4() {
  local ip=""
  ip="$(curl -4 -fsS --max-time 8 https://api.ipify.org 2>/dev/null | tr -d '[:space:]' || true)"
  if ! is_ipv4 "${ip}"; then
    ip="$(curl -4 -fsS --max-time 8 https://ifconfig.me 2>/dev/null | tr -d '[:space:]' || true)"
  fi
  if ! is_ipv4 "${ip}"; then
    return 1
  fi
  printf '%s' "${ip}"
}

read_tfvars_cidr() {
  local target_file="${1:-${TFVARS}}"
  if [[ -f "${target_file}" ]]; then
    awk -F'=' '/^[[:space:]]*admin_cidr[[:space:]]*=/ {
      gsub(/[[:space:]"]/, "", $2);
      sub(/#.*/, "", $2);
      print $2;
      exit
    }' "${target_file}"
  fi
}

upsert_tfvars_cidr() {
  local cidr="$1"
  local target_file="${2:-${TFVARS}}"
  if [[ ! -f "${target_file}" ]]; then
    return 0
  fi
  python3 - "${target_file}" "${cidr}" <<'PY'
from pathlib import Path
import re, sys
path = Path(sys.argv[1])
cidr = sys.argv[2]
text = path.read_text(encoding="utf-8")
pattern = re.compile(r'^(\s*admin_cidr\s*=\s*)"[^"]*"(.*)$', re.M)
if pattern.search(text):
    text = pattern.sub(rf'\1"{cidr}"\2', text, count=1)
else:
    text = text.rstrip() + f'\nadmin_cidr       = "{cidr}"\n'
path.write_text(text, encoding="utf-8")
PY
}

IPV4="$(detect_ipv4 || true)"
if [[ -z "${IPV4}" ]]; then
  echo "[ERROR] Không lấy được IPv4 public của máy local. Kiểm tra mạng rồi chạy lại." >&2
  exit 1
fi

NEW_CIDR="${IPV4}/32"
OLD_CIDR="$(read_tfvars_cidr "${TFVARS}" || true)"
OLD_CICD_CIDR="$(read_tfvars_cidr "${TFVARS_CICD}" || true)"
upsert_tfvars_cidr "${NEW_CIDR}" "${TFVARS}"
upsert_tfvars_cidr "${NEW_CIDR}" "${TFVARS_CICD}"

if [[ "${EXPORT_ONLY}" -eq 1 ]]; then
  printf 'export ADMIN_CIDR=%q\n' "${NEW_CIDR}"
  printf 'export TF_VAR_admin_cidr=%q\n' "${NEW_CIDR}"
  exit 0
fi

echo "==> admin_cidr local IPv4: ${NEW_CIDR}"
if [[ -n "${OLD_CIDR}" && "${OLD_CIDR}" != "${NEW_CIDR}" ]]; then
  echo "    prod/terraform.tfvars: đã đổi từ ${OLD_CIDR} -> ${NEW_CIDR}"
else
  echo "    prod/terraform.tfvars: giữ nguyên / đã khớp"
fi
if [[ -f "${TFVARS_CICD}" ]]; then
  if [[ -n "${OLD_CICD_CIDR}" && "${OLD_CICD_CIDR}" != "${NEW_CIDR}" ]]; then
    echo "    cicd/terraform.tfvars: đã đổi từ ${OLD_CICD_CIDR} -> ${NEW_CIDR}"
  else
    echo "    cicd/terraform.tfvars: giữ nguyên / đã khớp"
  fi
fi

if [[ "${SYNC_CLOUD}" -eq 1 ]]; then
  LIVE_VM="$(terraform -chdir="${TF_PROD}" output -raw vm_external_ip 2>/dev/null || true)"
  LIVE_CIDR="$(terraform -chdir="${TF_PROD}" output -raw admin_cidr 2>/dev/null || true)"
  if [[ -z "${LIVE_VM}" || "${LIVE_VM}" == "null" ]]; then
    echo "    Chưa có hạ tầng Terraform (bỏ qua sync cloud)."
  elif [[ -n "${LIVE_CIDR}" && "${LIVE_CIDR}" != "null" && "${LIVE_CIDR}" == "${NEW_CIDR}" ]]; then
    echo "    Firewall/GKE trên GCP đã khớp ${NEW_CIDR}."
  else
    if [[ -z "${LIVE_CIDR}" || "${LIVE_CIDR}" == "null" ]]; then
      echo "    State chưa có output admin_cidr. Đang apply lại khóa admin_cidr về ${NEW_CIDR}..."
    else
      echo "    IP đổi trên GCP (${LIVE_CIDR} -> ${NEW_CIDR}). Đang apply lại khóa admin_cidr..."
    fi
    APPLY_ARGS=(-auto-approve -var="admin_cidr=${NEW_CIDR}" -target=module.network)
    # Preserve jenkins_cidr in terraform.tfvars or env so syncing admin_cidr never locks out Jenkins VM
    SAVED_JENKINS_CIDR="${JENKINS_CIDR:-}"
    if [[ -z "${SAVED_JENKINS_CIDR}" && -f "${TFVARS}" ]]; then
      SAVED_JENKINS_CIDR="$(awk -F'=' '/^[[:space:]]*jenkins_cidr[[:space:]]*=/ {gsub(/[[:space:]"]/, "", $2); sub(/#.*/, "", $2); print $2; exit}' "${TFVARS}")"
    fi
    if [[ -n "${SAVED_JENKINS_CIDR}" ]]; then
      APPLY_ARGS+=(-var="jenkins_cidr=${SAVED_JENKINS_CIDR}")
      echo "    Giữ nguyên jenkins_cidr=${SAVED_JENKINS_CIDR} trong GKE master_authorized_networks."
    fi
    GKE_NAME="$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_name 2>/dev/null || true)"
    if [[ -n "${GKE_NAME}" && "${GKE_NAME}" != "null" ]]; then
      APPLY_ARGS+=(-target='module.gke[0]')
    fi
    terraform -chdir="${TF_PROD}" apply "${APPLY_ARGS[@]}"
    echo "    Đã cập nhật SSH/Feature API/GKE API về ${NEW_CIDR}."
  fi

  # Also sync Jenkins VM SSH firewall + .env.jenkins ADMIN_CIDR + Caddy if initialized & live
  if [[ -d "${TF_CICD}/.terraform" ]]; then
    LIVE_JENKINS="$(terraform -chdir="${TF_CICD}" output -raw jenkins_vm_name 2>/dev/null || true)"
    JENKINS_IP="$(terraform -chdir="${TF_CICD}" output -raw jenkins_external_ip 2>/dev/null || true)"
    if [[ -n "${LIVE_JENKINS}" && "${LIVE_JENKINS}" != "null" ]]; then
      LIVE_JENKINS_FW="$(gcloud compute firewall-rules describe quant-edai-allow-jenkins-ssh --format='value(sourceRanges)' 2>/dev/null || true)"
      if [[ "${LIVE_JENKINS_FW}" != *"${NEW_CIDR}"* ]]; then
        echo "    Đồng bộ SSH firewall cho Jenkins VM (${LIVE_JENKINS}: ${LIVE_JENKINS_FW:-unset} -> ${NEW_CIDR})..."
        terraform -chdir="${TF_CICD}" apply -auto-approve \
          -var="admin_cidr=${NEW_CIDR}" \
          -target=module.jenkins_vm.google_compute_firewall.allow_jenkins_ssh
      fi
      if [[ -n "${JENKINS_IP}" && "${JENKINS_IP}" != "null" ]]; then
        SSH_KEY="${SSH_KEY_PATH:-$HOME/.ssh/id_ed25519}"
        SSH_USER_VAL="${SSH_USER:-$(whoami)}"
        echo "    Đồng bộ ADMIN_CIDR=${NEW_CIDR} vào .env.jenkins & reload Caddy trên Jenkins VM (${JENKINS_IP})..."
        if ssh -i "${SSH_KEY}" -o BatchMode=yes -o ConnectTimeout=8 -o StrictHostKeyChecking=accept-new \
          "${SSH_USER_VAL}@${JENKINS_IP}" \
          "set -euo pipefail
           ENV_FILE=/opt/quant_jenkins/jenkins/.env.jenkins
           if [ -f \"\${ENV_FILE}\" ]; then
             if grep -q '^ADMIN_CIDR=' \"\${ENV_FILE}\"; then
               sed -i 's|^ADMIN_CIDR=.*|ADMIN_CIDR=${NEW_CIDR}|' \"\${ENV_FILE}\"
             else
               echo 'ADMIN_CIDR=${NEW_CIDR}' >> \"\${ENV_FILE}\"
             fi
             sudo ufw allow from '${NEW_CIDR}' to any port 22 proto tcp comment 'SSH Admin CIDR' >/dev/null 2>&1 || true
             cd /opt/quant_jenkins/jenkins && sudo docker compose -f docker-compose.jenkins.yml --env-file .env.jenkins up -d --force-recreate caddy
             echo '    [OK] Đã đồng bộ .env.jenkins ADMIN_CIDR=${NEW_CIDR} & reload Caddy.'
           else
             echo '    [SKIP] Chưa thấy .env.jenkins trên Jenkins VM.'
           fi"; then
          :
        else
          echo "    [WARN] Không SSH được tới Jenkins VM (${JENKINS_IP}) — có thể VM đang tắt."
        fi
      fi
    fi
  fi
fi

export ADMIN_CIDR="${NEW_CIDR}"
export TF_VAR_admin_cidr="${NEW_CIDR}"
