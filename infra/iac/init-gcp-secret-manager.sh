#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Phase 1 One-Time Bootstrap: Seed 10 Secrets to GCP Secret Manager
# ==============================================================================
# Single Source of Truth for Jenkins CI/CD (zero plaintext printed to stdout).
# Reads 9 secrets from encrypted local `infra/ansible/group_vars/vault.yml` (or
# env vars) + `quant-mcp-api-key` (from env, existing GKE secret, or generated
# ONCE during initial bootstrap).
#
# Usage (from Admin workstation):
#   source infra/iac/00-env.sh
#   bash infra/iac/init-gcp-secret-manager.sh
# ==============================================================================

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
VAULT_FILE="${REPO_ROOT}/infra/ansible/group_vars/vault.yml"
VAULT_PASS_DEFAULT="${HOME}/iac-secrets/ansible-vault-pass"
PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null || true)}"

if [[ -z "${PROJECT_ID}" || "${PROJECT_ID}" == "(unset)" || "${PROJECT_ID}" == "your-gcp-project-id" ]]; then
  echo "[ERROR] PROJECT_ID chưa hợp lệ. Hãy chạy: source infra/iac/00-env.sh" >&2
  exit 1
fi

read_vault_key() {
  local key_name="$1"
  if [[ ! -f "${VAULT_FILE}" ]]; then
    return 0
  fi
  if head -n 1 "${VAULT_FILE}" | grep -q '^\$ANSIBLE_VAULT;'; then
    local vault_args=(--ask-vault-pass)
    if [[ -n "${ANSIBLE_VAULT_PASSWORD_FILE:-}" && -f "${ANSIBLE_VAULT_PASSWORD_FILE}" ]]; then
      vault_args=(--vault-password-file "${ANSIBLE_VAULT_PASSWORD_FILE}")
    elif [[ -f "${VAULT_PASS_DEFAULT}" ]]; then
      vault_args=(--vault-password-file "${VAULT_PASS_DEFAULT}")
    fi
    ansible-vault view "${vault_args[@]}" "${VAULT_FILE}" \
      | awk -F': ' -v k="^${key_name}:" '$0 ~ k {gsub(/^["'\'']|["'\'']$/, "", $2); print $2}'
  else
    awk -F': ' -v k="^${key_name}:" '$0 ~ k {gsub(/^["'\'']|["'\'']$/, "", $2); print $2}' "${VAULT_FILE}"
  fi
}

upsert_secret() {
  local secret_name="$1"
  local secret_value="$2"
  if [[ -z "${secret_value}" || "${secret_value}" == CHANGE_ME_* ]]; then
    echo "[ERROR] Thiếu giá trị thật cho secret '${secret_name}'." >&2
    exit 1
  fi
  if ! gcloud secrets describe "${secret_name}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
    gcloud secrets create "${secret_name}" \
      --project="${PROJECT_ID}" \
      --replication-policy="automatic" >/dev/null
    echo "  + Created secret: ${secret_name}"
  else
    echo "  = Exists secret : ${secret_name} (adding new version)"
  fi
  printf '%s' "${secret_value}" | gcloud secrets versions add "${secret_name}" \
    --project="${PROJECT_ID}" \
    --data-file=- >/dev/null
}

echo "==> [1/3] Enabling Secret Manager API on project ${PROJECT_ID}..."
gcloud services enable secretmanager.googleapis.com --project="${PROJECT_ID}"

echo "==> [2/3] Resolving 10 runtime secrets (env -> Ansible Vault)..."
POSTGRES_PASS="${POSTGRES_PASSWORD:-$(read_vault_key vault_postgres_password)}"
CLICKHOUSE_PASS="${CLICKHOUSE_PASSWORD:-$(read_vault_key vault_clickhouse_password)}"
REDIS_PASS="${REDIS_PASSWORD:-$(read_vault_key vault_redis_password)}"
FEATURE_KEY="${FEATURE_API_KEY:-$(read_vault_key vault_feature_api_key)}"
OPENAI_KEY="${OPENAI_API_KEY:-$(read_vault_key vault_openai_api_key)}"
GW_KEY="${GATEWAY_API_KEY:-$(read_vault_key vault_gateway_api_key)}"
ADMIN_KEY="${ADMIN_UI_API_KEY:-$(read_vault_key vault_admin_ui_api_key)}"
SESS_KEY="${SESSION_KEY:-$(read_vault_key vault_session_key)}"
INGRESS_PASS="${INGRESS_BASIC_AUTH_PASSWORD:-$(read_vault_key vault_ingress_basic_auth_password)}"

if [[ -n "${MCP_API_KEY:-}" ]]; then
  MCP_KEY="${MCP_API_KEY}"
elif gcloud secrets describe "quant-mcp-api-key" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  MCP_KEY="$(gcloud secrets versions access latest --secret="quant-mcp-api-key" --project="${PROJECT_ID}")"
else
  MCP_KEY="$(python3 -c 'import secrets; print("mcp-" + secrets.token_hex(24))')"
fi

echo "==> [3/3] Upserting all 10 secrets into GCP Secret Manager (values redacted)..."
upsert_secret "quant-postgres-password" "${POSTGRES_PASS}"
upsert_secret "quant-clickhouse-password" "${CLICKHOUSE_PASS}"
upsert_secret "quant-redis-password" "${REDIS_PASS}"
upsert_secret "quant-feature-api-key" "${FEATURE_KEY}"
upsert_secret "quant-openai-api-key" "${OPENAI_KEY}"
upsert_secret "quant-gateway-api-key" "${GW_KEY}"
upsert_secret "quant-admin-ui-api-key" "${ADMIN_KEY}"
upsert_secret "quant-session-key" "${SESS_KEY}"
upsert_secret "quant-mcp-api-key" "${MCP_KEY}"
upsert_secret "quant-ingress-basic-auth-password" "${INGRESS_PASS}"

echo ""
echo "[OK] All 10 runtime secrets are now stored in GCP Secret Manager (${PROJECT_ID})."
echo "     Verify list: gcloud secrets list --project=${PROJECT_ID} --filter='name:quant-'"
