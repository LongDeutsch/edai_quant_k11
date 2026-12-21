#!/usr/bin/env bash
# ==============================================================================
# Gitleaks Secret Scanner (Pinned Docker image zricethezav/gitleaks:v8.21.2)
# - Default mode: scans full Git history (all commits/branches/tags) with
#   redacted output saved to evidence/security/gitleaks_history_report.json.
# - --staged mode: pre-commit guard that blocks staged secrets (exit non-zero).
# ==============================================================================
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
IMAGE="zricethezav/gitleaks:v8.21.2"
REPORT_REL="evidence/security/gitleaks_history_report.json"

mkdir -p "${REPO_ROOT}/evidence/security"

if [[ "${1:-}" == "--staged" ]]; then
  echo "==> Running Gitleaks pre-commit guard on staged changes (${IMAGE})..."
  docker run --rm \
    -v "${REPO_ROOT}:/repo" \
    "${IMAGE}" protect --source /repo --staged --redact --config /repo/.gitleaks.toml
  echo "==> No secrets detected in staged changes."
  exit 0
fi

echo "==> Running Gitleaks full Git history scan (${IMAGE}, redacted)..."
docker run --rm \
  -v "${REPO_ROOT}:/repo" \
  "${IMAGE}" detect \
  --source /repo \
  --config /repo/.gitleaks.toml \
  --redact \
  --report-format json \
  --report-path "/repo/${REPORT_REL}" \
  --exit-code 0

echo "==> Redacted Gitleaks report written to ${REPORT_REL}"
python3 - "${REPO_ROOT}/${REPORT_REL}" <<'PY'
import json, sys
from collections import Counter
from pathlib import Path

p = Path(sys.argv[1])
data = json.loads(p.read_text(encoding="utf-8")) if p.exists() and p.stat().st_size > 0 else []
by_rule = Counter(item.get("RuleID", "unknown") for item in data)
by_commit = Counter(item.get("Commit", "working-tree")[:8] for item in data)
print(json.dumps({
    "total_findings": len(data),
    "findings_by_rule": dict(by_rule),
    "findings_by_commit": dict(by_commit),
    "all_redacted": all("REDACTED" in str(item.get("Secret", "")) or item.get("Secret", "") == "REDACTED" for item in data),
}, indent=2))
PY
