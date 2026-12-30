#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Release Tag Retag-Only Script (Build Once, Deploy Many)
# ==============================================================================
# Implements Phase 2 Stage 4 Release Tag flow (rubic/plan_cd_jenkins.md §2.3 & §4.2):
#   - Triggered ONLY on SemVer Git tags `v*.*.*`.
#   - Performs ZERO Docker builds and ZERO layer uploads.
#   - Verifies that all 5 cloud images at `:<GIT_SHORT_SHA>` already exist on GAR
#     (built & scanned on `main`) and resolves their immutable `sha256:...` digests.
#   - Adds the server-side release tag `:<RELEASE_TAG>` pointing to the exact
#     verified digest via `gcloud artifacts docker tags add`.
#   - Writes `reports/release-manifest.json` (`mode: "retag_only"`).
# ==============================================================================

set -euo pipefail

AR_REPO="${AR_REPO:?AR_REPO is required (e.g. asia-southeast1-docker.pkg.dev/<PROJECT_ID>/quant-edai)}"
GIT_SHA="${GIT_SHA:?GIT_SHA is required}"
GIT_SHORT_SHA="${GIT_SHORT_SHA:?GIT_SHORT_SHA (7-char short SHA) is required}"
RELEASE_TAG="${RELEASE_TAG:?RELEASE_TAG (e.g. v0.1.0) is required}"
BUILD_NUMBER="${BUILD_NUMBER:-0}"
REPORTS_DIR="${REPORTS_DIR:-reports}"

if [[ ! "${RELEASE_TAG}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+([-.+][0-9A-Za-z.]+)?$ ]]; then
  echo "[ERROR] Invalid RELEASE_TAG '${RELEASE_TAG}'. Expected SemVer format vX.Y.Z." >&2
  exit 1
fi

mkdir -p "${REPORTS_DIR}"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

IMAGES_NDJSON="${TMP_DIR}/retag_images.ndjson"
: > "${IMAGES_NDJSON}"

ALL_SERVICES="feature-api chatbot-ui mcp-features quant-retrieval quant-inference"

echo "==> [Stage 4 Retag-Only] Promoting verified images at :${GIT_SHORT_SHA} -> :${RELEASE_TAG}"
echo "    Registry: ${AR_REPO} (ZERO Docker rebuilds)"

for svc in ${ALL_SERVICES}; do
  SOURCE_REF="${AR_REPO}/${svc}:${GIT_SHORT_SHA}"
  echo "--> Verifying existing GAR digest for ${SOURCE_REF}..."
  DIGEST="$(gcloud artifacts docker images describe "${SOURCE_REF}" --format='value(image_summary.digest)' 2>/dev/null || true)"

  if [[ ! "${DIGEST}" =~ ^sha256:[0-9a-f]{64}$ ]]; then
    echo "[ERROR] Image ${SOURCE_REF} not found on Artifact Registry!" >&2
    echo "        Commit ${GIT_SHORT_SHA} must be built, Trivy-scanned, and pushed on 'main' before tagging '${RELEASE_TAG}'." >&2
    exit 1
  fi

  IMMUTABLE_REF="${AR_REPO}/${svc}@${DIGEST}"
  TARGET_REF="${AR_REPO}/${svc}:${RELEASE_TAG}"
  echo "--> Server-side retagging ${IMMUTABLE_REF} -> ${TARGET_REF}..."
  gcloud artifacts docker tags add "${IMMUTABLE_REF}" "${TARGET_REF}" --quiet
  echo "[OK] Retagged ${svc}: ${RELEASE_TAG} -> ${DIGEST}"

  python3 - "${svc}" "${AR_REPO}/${svc}" "${GIT_SHORT_SHA}" "${RELEASE_TAG}" "${DIGEST}" >> "${IMAGES_NDJSON}" <<'PY'
import json, sys
svc, repo, src_tag, rel_tag, digest = sys.argv[1:6]
print(json.dumps({
    "service": svc,
    "repository": repo,
    "source_tag": src_tag,
    "tag": rel_tag,
    "digest": digest,
    "immutable_ref": f"{repo}@{digest}",
    "pushed": False,
    "retagged": True,
}))
PY
done

python3 - "${IMAGES_NDJSON}" "${REPORTS_DIR}/release-manifest.json" "${GIT_SHA}" "${GIT_SHORT_SHA}" "${RELEASE_TAG}" "${BUILD_NUMBER}" <<'PY'
import datetime as dt
import json
import sys
from pathlib import Path

ndjson_path, out_path, git_sha, short_sha, rel_tag, build_number = sys.argv[1:7]
images = {}
for line in Path(ndjson_path).read_text(encoding="utf-8").splitlines():
    if line.strip():
        item = json.loads(line)
        images[item["service"]] = item

manifest = {
    "schema_version": "1.0",
    "mode": "retag_only",
    "generated_at_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "git_sha": git_sha,
    "source_image_tag": short_sha,
    "release_tag": rel_tag,
    "build_number": str(build_number),
    "images": images,
}
Path(out_path).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
print(f"\n[OK] Wrote retag-only release manifest: {out_path} ({len(images)} image(s) promoted to {rel_tag})")
PY
