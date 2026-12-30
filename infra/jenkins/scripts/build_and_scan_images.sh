#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Sequential 5-Image Build, Trivy CRITICAL Gate, SBOM & GAR Push
# ==============================================================================
# Implements Phase 2 Stage 4 (rubic/plan_cd_jenkins.md §4.2):
#   1. Builds requested cloud images SEQUENTIALLY on linux/amd64 (prevents OOM
#      on 16 GB e2-standard-4 Jenkins VM when building quant-retrieval).
#   2. Enforces blocking Trivy CRITICAL (--ignore-unfixed --exit-code 1) with
#      optional time-bounded waivers validated via trivy_waivers.py.
#   3. Generates non-blocking HIGH/MEDIUM HTML report + CycloneDX SBOM per image.
#   4. Pushes immutable :<short-sha> ONLY when PUSH_IMAGES=1 AND BRANCH_NAME=main
#      (PRs NEVER push to Artifact Registry).
#   5. Records git SHA, tags, and immutable @sha256:... digests into
#      reports/release-manifest.json.
# ==============================================================================

set -euo pipefail

AR_REPO="${AR_REPO:?AR_REPO is required (e.g. asia-southeast1-docker.pkg.dev/<PROJECT_ID>/quant-edai)}"
IMAGE_TAG="${IMAGE_TAG:?IMAGE_TAG (7-char short SHA) is required}"
GIT_SHA="${GIT_SHA:-${IMAGE_TAG}}"
BRANCH_NAME="${BRANCH_NAME:-unknown}"
BUILD_NUMBER="${BUILD_NUMBER:-0}"
PUSH_IMAGES="${PUSH_IMAGES:-0}"
SERVICES="${SERVICES:-feature-api chatbot-ui mcp-features quant-retrieval quant-inference}"
WAIVER_FILE="${WAIVER_FILE:-infra/jenkins/trivy-waivers.txt}"
REPORTS_DIR="${REPORTS_DIR:-reports}"
TRIVY_CACHE_DIR="${TRIVY_CACHE_DIR:-/var/cache/quant-edai/trivy}"

if [[ "${IMAGE_TAG}" == "latest" || "${IMAGE_TAG}" == "UNSET_IMMUTABLE_TAG" ]]; then
  echo "[ERROR] Mutable or unset tag '${IMAGE_TAG}' is strictly forbidden!" >&2
  exit 1
fi

# Defense-in-depth guardrail: PRs / non-main branches can NEVER push to Artifact Registry
if [[ "${PUSH_IMAGES}" == "1" && "${BRANCH_NAME}" != "main" ]]; then
  echo "[ERROR] Refusing to push images to Artifact Registry from non-main branch '${BRANCH_NAME}'!" >&2
  exit 1
fi

mkdir -p "${REPORTS_DIR}" "${TRIVY_CACHE_DIR}"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

TRIVY_IGNORE_FILE="${TMP_DIR}/.trivyignore"
python3 infra/jenkins/scripts/trivy_waivers.py \
  --waiver-file "${WAIVER_FILE}" \
  --output-ignorefile "${TRIVY_IGNORE_FILE}"

TRIVY_IGNORE_ARGS=()
if [[ -f "${TRIVY_IGNORE_FILE}" ]]; then
  TRIVY_IGNORE_ARGS=(--ignorefile "${TRIVY_IGNORE_FILE}")
fi

IMAGES_NDJSON="${TMP_DIR}/images.ndjson"
: > "${IMAGES_NDJSON}"

resolve_dockerfile() {
  case "$1" in
    feature-api)     echo "infra/docker/Dockerfile.serving" ;;
    chatbot-ui)      echo "infra/docker/Dockerfile.dashboard" ;;
    mcp-features)    echo "infra/docker/Dockerfile.mcp" ;;
    quant-retrieval) echo "infra/docker/Dockerfile.retrieval" ;;
    quant-inference) echo "infra/docker/Dockerfile.kserve" ;;
    *)
      echo "[ERROR] Unknown cloud service '$1'. Allowed: feature-api chatbot-ui mcp-features quant-retrieval quant-inference" >&2
      return 1
      ;;
  esac
}

for svc in ${SERVICES}; do
  DOCKERFILE="$(resolve_dockerfile "${svc}")"
  FULL_IMAGE="${AR_REPO}/${svc}:${IMAGE_TAG}"

  echo ""
  echo "========================================================================"
  echo "==> [Stage 4] Service: ${svc} | Dockerfile: ${DOCKERFILE}"
  echo "    Target : ${FULL_IMAGE} (PUSH_IMAGES=${PUSH_IMAGES})"
  echo "========================================================================"

  echo "--> [1/5] Building linux/amd64 image via Buildx (--load, host BuildKit cache)..."
  DOCKER_BUILDKIT=1 docker buildx build \
    --platform linux/amd64 \
    --load \
    -f "${DOCKERFILE}" \
    -t "${FULL_IMAGE}" \
    .

  echo "--> [2/5] Running BLOCKING Trivy CRITICAL scan (--ignore-unfixed --exit-code 1)..."
  trivy image \
    --cache-dir "${TRIVY_CACHE_DIR}" \
    --format table \
    --severity CRITICAL \
    --ignore-unfixed \
    --exit-code 1 \
    "${TRIVY_IGNORE_ARGS[@]}" \
    "${FULL_IMAGE}"

  echo "--> [3/5] Generating non-blocking HIGH/MEDIUM HTML report..."
  TRIVY_JSON="${TMP_DIR}/trivy-${svc}-hm.json"
  trivy image \
    --cache-dir "${TRIVY_CACHE_DIR}" \
    --format json \
    --severity HIGH,MEDIUM \
    --ignore-unfixed \
    --exit-code 0 \
    --output "${TRIVY_JSON}" \
    "${FULL_IMAGE}"
  python3 infra/jenkins/scripts/render_trivy_html.py \
    --input-json "${TRIVY_JSON}" \
    --output-html "${REPORTS_DIR}/trivy-${svc}-high-medium.html" \
    --image-ref "${FULL_IMAGE}" \
    --service "${svc}"

  echo "--> [4/5] Generating CycloneDX SBOM (${REPORTS_DIR}/sbom-${svc}.cdx.json)..."
  trivy image \
    --cache-dir "${TRIVY_CACHE_DIR}" \
    --format cyclonedx \
    --output "${REPORTS_DIR}/sbom-${svc}.cdx.json" \
    "${FULL_IMAGE}"

  DIGEST=""
  PUSHED_BOOL="false"
  if [[ "${PUSH_IMAGES}" == "1" ]]; then
    echo "--> [5/5] Pushing immutable image ${FULL_IMAGE} to Artifact Registry..."
    docker push "${FULL_IMAGE}"
    PUSHED_BOOL="true"

    REPO_DIGEST="$(docker inspect --format='{{range .RepoDigests}}{{println .}}{{end}}' "${FULL_IMAGE}" | grep "^${AR_REPO}/${svc}@sha256:" | sed -n '1p' || true)"
    if [[ -n "${REPO_DIGEST}" ]]; then
      DIGEST="${REPO_DIGEST#*@}"
    else
      DIGEST="$(gcloud artifacts docker images describe "${FULL_IMAGE}" --format='value(image_summary.digest)')"
    fi

    if [[ ! "${DIGEST}" =~ ^sha256:[0-9a-f]{64}$ ]]; then
      echo "[ERROR] Failed to resolve valid immutable sha256 digest for ${FULL_IMAGE} (got '${DIGEST}')." >&2
      exit 1
    fi
    echo "[OK] Pushed ${AR_REPO}/${svc}@${DIGEST}"
  else
    echo "--> [5/5] Dry-run mode (PUSH_IMAGES=0): skipping push to Artifact Registry."
  fi

  python3 - "${svc}" "${AR_REPO}/${svc}" "${IMAGE_TAG}" "${DIGEST}" "${PUSHED_BOOL}" "${DOCKERFILE}" >> "${IMAGES_NDJSON}" <<'PY'
import json, sys
svc, repo, tag, digest, pushed_s, dockerfile = sys.argv[1:7]
entry = {
    "service": svc,
    "repository": repo,
    "dockerfile": dockerfile,
    "tag": tag,
    "digest": digest,
    "immutable_ref": f"{repo}@{digest}" if digest else "",
    "pushed": pushed_s == "true",
    "sbom_artifact": f"reports/sbom-{svc}.cdx.json",
    "trivy_html_artifact": f"reports/trivy-{svc}-high-medium.html",
}
print(json.dumps(entry))
PY
done

python3 - "${IMAGES_NDJSON}" "${REPORTS_DIR}/release-manifest.json" "${GIT_SHA}" "${IMAGE_TAG}" "${BRANCH_NAME}" "${BUILD_NUMBER}" "${PUSH_IMAGES}" <<'PY'
import datetime as dt
import json
import sys
from pathlib import Path

ndjson_path, out_path, git_sha, image_tag, branch_name, build_number, push_images = sys.argv[1:8]
images = {}
for line in Path(ndjson_path).read_text(encoding="utf-8").splitlines():
    if line.strip():
        item = json.loads(line)
        images[item["service"]] = item

manifest = {
    "schema_version": "1.0",
    "mode": "build_and_push" if push_images == "1" else "dry_run",
    "generated_at_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "git_sha": git_sha,
    "image_tag": image_tag,
    "branch": branch_name,
    "build_number": str(build_number),
    "images": images,
}
Path(out_path).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
print(f"\n[OK] Wrote release manifest: {out_path} ({len(images)} image(s), mode={manifest['mode']})")
PY
