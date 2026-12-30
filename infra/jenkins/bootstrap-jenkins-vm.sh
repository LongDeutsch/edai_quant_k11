#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Idempotent Bootstrap for Jenkins CI/CD VM (Ubuntu 22.04 amd64)
# ==============================================================================
# Run once via SSH on quant-edai-jenkins-vm:
#   ADMIN_CIDR="<your-ip>/32" sudo -E bash infra/jenkins/bootstrap-jenkins-vm.sh
# ==============================================================================

set -euo pipefail

if [[ "$(id -u)" -ne 0 ]]; then
  echo "[ERROR] Run this script with sudo: ADMIN_CIDR=<ip>/32 sudo -E bash $0" >&2
  exit 1
fi

ADMIN_CIDR="${ADMIN_CIDR:-}"
if [[ -z "${ADMIN_CIDR}" || "${ADMIN_CIDR}" == "0.0.0.0/0" ]]; then
  echo "[ERROR] ADMIN_CIDR (/32) is required and must never be 0.0.0.0/0." >&2
  exit 1
fi

echo "==> [1/4] Installing Docker CE, Buildx plugin, Compose v2, and UFW..."
apt-get update -qq
apt-get install -y -qq ca-certificates curl gnupg lsb-release ufw jq git
install -m 0755 -d /etc/apt/keyrings
if [[ ! -f /etc/apt/keyrings/docker.gpg ]]; then
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg | gpg --dearmor -o /etc/apt/keyrings/docker.gpg
  chmod a+r /etc/apt/keyrings/docker.gpg
fi
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "${VERSION_CODENAME}") stable" \
  > /etc/apt/sources.list.d/docker.list
apt-get update -qq
apt-get install -y -qq docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin

echo "==> [2/4] Configuring Docker daemon log rotation..."
cat <<'EOF' > /etc/docker/daemon.json
{
  "log-driver": "json-file",
  "log-opts": {
    "max-size": "10m",
    "max-file": "3"
  }
}
EOF
systemctl enable --now docker
systemctl reload docker || systemctl restart docker
if [[ -n "${SUDO_USER:-}" && "${SUDO_USER}" != "root" ]]; then
  usermod -aG docker "${SUDO_USER}" || true
fi

echo "==> [3/4] Preparing persistent Buildx, HuggingFace, Pip, Trivy & Venv cache dirs (/var/cache/quant-edai)..."
mkdir -p \
  /var/cache/quant-edai/buildx \
  /var/cache/quant-edai/huggingface \
  /var/cache/quant-edai/pip \
  /var/cache/quant-edai/trivy \
  /var/cache/quant-edai/venv \
  /opt/quant_jenkins
# UID/GID 1000 matches the non-root 'jenkins' user inside jenkins/inbound-agent
chown -R 1000:1000 /var/cache/quant-edai
chmod 775 /var/cache/quant-edai /var/cache/quant-edai/buildx /var/cache/quant-edai/huggingface /var/cache/quant-edai/pip /var/cache/quant-edai/trivy /var/cache/quant-edai/venv

echo "==> [4/4] Hardening host UFW (SSH filtered /32 by GCP VPC Firewall, HTTPS 443, NEVER port 8080)..."
ufw default deny incoming
ufw default allow outgoing
ufw --force delete allow 8080/tcp >/dev/null 2>&1 || true
# Port 22 is strictly restricted to admin_cidr (/32) at GCP VPC Firewall level
# (quant-edai-allow-jenkins-ssh), avoiding UFW lockouts when admin home ISP IP rotates.
ufw allow 22/tcp comment 'SSH (filtered /32 by GCP VPC Firewall)'
ufw allow 443/tcp comment 'Caddy HTTPS Reverse Proxy'
if [[ "${ENABLE_HTTP_ACME:-0}" == "1" ]]; then
  ufw allow 80/tcp comment 'Caddy ACME HTTP-01'
fi
ufw --force enable

DOCKER_GID="$(stat -c %g /var/run/docker.sock)"
echo ""
echo "[OK] Jenkins VM bootstrap completed."
echo "     DOCKER_GID=${DOCKER_GID} (set this in .env.jenkins)"
echo "     Next: configure .env.jenkins and run docker compose up -d --build"
