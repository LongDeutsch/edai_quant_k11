// ==============================================================================
// Quant EDAI — Jenkins Multibranch CI & Build Gate Pipeline (Phase 2: Stages 1–4)
// ==============================================================================
// Implements `rubic/plan_cd_jenkins.md` (§2.2, §2.3, §4.2 Stages 1–4, §6.1–6.2):
//   - Stage 1: Checkout, Real-COPY Change Detection & Attached GCP SA Verification
//   - Stage 2: Parallel Static, Security & Manifest Gates
//              (Gitleaks, Ruff + 8 DAG AST, Helm + Kustomize, Kubeconform,
//               AgentGateway v1.7.0 Schema, Hadolint + Shellcheck)
//   - Stage 3: Full Test Gate on `main` (or FORCE_FULL_CI=true)
//              (315 Unit Tests + make test-coverage >=90% + MCP 3-Tool Contract
//               + Hypothesis Idempotency, backed by cached venv & HF BGE model)
//   - Stage 4: Sequential 5-Image Buildx (`linux/amd64`) + Blocking Trivy CRITICAL
//              + Non-Blocking HIGH/MEDIUM HTML + CycloneDX SBOM + GAR Push (`main`)
//              OR Server-Side Retag-Only on SemVer Tags (`v*.*.*`, zero rebuilds)
//              (PRs NEVER push to Artifact Registry!)
//
// Phase 3 will append Stages 5–8 (Approval -> Ansible VM + GKE Push CD ->
// In-Cluster Smoke -> Atomic Pointer & Rollback).
// ==============================================================================

pipeline {
    agent {
        label 'quant-amd64'
    }

    parameters {
        booleanParam(
            name: 'FORCE_FULL_CI',
            defaultValue: false,
            description: 'Force Stage 3 (full 315 unit tests + >=90% coverage + MCP contract + idempotency) on PR or tag builds.'
        )
        booleanParam(
            name: 'FORCE_BUILD_ALL',
            defaultValue: false,
            description: 'Force Stage 4 dry-run build & Trivy scan for all 5 cloud images on PR/branch builds (PRs still NEVER push to GAR).'
        )
    }

    options {
        timestamps()
        ansiColor('xterm')
        disableConcurrentBuilds()
        buildDiscarder(logRotator(numToKeepStr: '20', daysToKeepStr: '14', artifactNumToKeepStr: '15'))
        timeout(time: 60, unit: 'MINUTES')
    }

    environment {
        AR_REGISTRY                = 'asia-southeast1-docker.pkg.dev'
        AR_REPOSITORY_NAME         = 'quant-edai'
        HF_HOME                    = '/var/cache/quant-edai/huggingface'
        SENTENCE_TRANSFORMERS_HOME = '/var/cache/quant-edai/huggingface'
        PIP_CACHE_DIR              = '/var/cache/quant-edai/pip'
        TRIVY_CACHE_DIR            = '/var/cache/quant-edai/trivy'
        JENKINS_VENV_DIR           = '/var/cache/quant-edai/venv'
        REPORTS_DIR                = 'reports'
    }

    stages {
        // ======================================================================
        // Stage 1: Checkout, Change Detection & Attached GCP SA Verification
        // ======================================================================
        stage('1. Checkout & Change Detection') {
            steps {
                script {
                    sh '''#!/usr/bin/env bash
                        set -euo pipefail
                        mkdir -p "${REPORTS_DIR}"
                        python3 infra/jenkins/scripts/detect_changes.py \
                            --branch "${BRANCH_NAME:-}" \
                            --change-id "${CHANGE_ID:-}" \
                            --change-target "${CHANGE_TARGET:-main}" \
                            --tag-name "${TAG_NAME:-}" \
                            --force-build-all "${FORCE_BUILD_ALL:-false}" \
                            --force-full-ci "${FORCE_FULL_CI:-false}" \
                            --output-env "${REPORTS_DIR}/change_flags.env" \
                            --output-json "${REPORTS_DIR}/change_flags.json"
                    '''

                    def rawEnv = readFile("${env.REPORTS_DIR}/change_flags.env")
                    for (String line : rawEnv.split('\\r?\\n')) {
                        def trimmed = line.trim()
                        if (trimmed && !trimmed.startsWith('#') && trimmed.contains('=')) {
                            def idx = trimmed.indexOf('=')
                            def k = trimmed.substring(0, idx)
                            def v = trimmed.substring(idx + 1)
                            if (v.length() >= 2 && v.startsWith("'") && v.endsWith("'")) {
                                v = v.substring(1, v.length() - 1)
                            }
                            switch (k) {
                                case 'GIT_SHA':                env.GIT_SHA = v; break
                                case 'IMAGE_TAG':              env.IMAGE_TAG = v; break
                                case 'RELEASE_TAG':            env.RELEASE_TAG = v; break
                                case 'PIPELINE_MODE':          env.PIPELINE_MODE = v; break
                                case 'IS_MAIN':                env.IS_MAIN = v; break
                                case 'IS_PR':                  env.IS_PR = v; break
                                case 'IS_RELEASE_TAG':         env.IS_RELEASE_TAG = v; break
                                case 'PUSH_IMAGES':            env.PUSH_IMAGES = v; break
                                case 'RUN_RETAG':              env.RUN_RETAG = v; break
                                case 'RUN_FULL_TEST_GATE':     env.RUN_FULL_TEST_GATE = v; break
                                case 'BUILD_SERVICES':         env.BUILD_SERVICES = v; break
                                case 'CHANGED_SERVING':        env.CHANGED_SERVING = v; break
                                case 'CHANGED_DASHBOARD':      env.CHANGED_DASHBOARD = v; break
                                case 'CHANGED_MCP':            env.CHANGED_MCP = v; break
                                case 'CHANGED_RETRIEVAL':      env.CHANGED_RETRIEVAL = v; break
                                case 'CHANGED_INFERENCE':      env.CHANGED_INFERENCE = v; break
                                case 'CHANGED_STACK_C_CONFIG': env.CHANGED_STACK_C_CONFIG = v; break
                                case 'CHANGED_OBS':            env.CHANGED_OBS = v; break
                            }
                        }
                    }

                    currentBuild.displayName = "#${env.BUILD_NUMBER} [${env.PIPELINE_MODE}] ${env.IMAGE_TAG}"
                }

                withCredentials([string(credentialsId: 'gcp-project-id', variable: 'GCP_PROJECT_ID')]) {
                    sh '''#!/usr/bin/env bash
                        set -euo pipefail
                        echo "==> Verifying Attached GCP Service Account (Zero JSON Key)..."
                        ACTIVE_ACCOUNT="$(gcloud auth list --filter=status:ACTIVE --format='value(account)')"
                        echo "    Active GCP Account : ${ACTIVE_ACCOUNT}"
                        echo "    Agent Architecture : $(uname -m) on ${NODE_NAME}"
                        test -n "${ACTIVE_ACCOUNT}" || { echo "[ERROR] No active GCP Attached SA!" >&2; exit 1; }
                        SECRET_LEN="$(gcloud secrets versions access latest --secret="quant-feature-api-key" --project="${GCP_PROJECT_ID}" | wc -c | tr -d ' ')"
                        test "${SECRET_LEN}" -gt 0 || { echo "[ERROR] Secret Manager access failed!" >&2; exit 1; }
                        echo "[OK] GCP Attached SA & Secret Manager connectivity verified."
                    '''
                }
            }
        }

        // ======================================================================
        // Stage 2: Parallel Static, Security & Manifest Validation
        // ======================================================================
        stage('2. Static, Security & Manifest Gates') {
            failFast false
            parallel {
                stage('2a. Gitleaks Secret Scan') {
                    steps {
                        sh '''#!/usr/bin/env bash
                            set -euo pipefail
                            echo "==> Running Gitleaks secret scan..."
                            gitleaks detect --config=.gitleaks.toml --source=. --no-git --redact --verbose
                            echo "[OK] Gitleaks: 0 secrets detected."
                        '''
                    }
                }

                stage('2b. Ruff Lint & 8 Airflow DAG AST') {
                    steps {
                        sh '''#!/usr/bin/env bash
                            set -euo pipefail
                            echo "==> Running Ruff static bug gate (src/ & tests/)..."
                            ruff check src/ tests/
                            echo "==> Validating all Airflow DAGs (AST + DAG definition)..."
                            python3 - <<'PY'
import ast, pathlib
dag_files = sorted(pathlib.Path("orchestration/dags").glob("dag_*.py"))
assert len(dag_files) >= 8, f"Expected >= 8 DAG files, found {len(dag_files)}"
for p in dag_files:
    src = p.read_text(encoding="utf-8")
    ast.parse(src, filename=str(p))
    assert "DAG(" in src or "@dag" in src, f"Missing DAG definition in {p}"
    print(f"[OK] DAG AST valid: {p}")
print(f"[OK] All {len(dag_files)} Airflow DAG files validated.")
PY
                        '''
                    }
                }

                stage('2c. Helm Lint, Digest Guard & Kustomize') {
                    steps {
                        sh '''#!/usr/bin/env bash
                            set -euo pipefail
                            echo "==> Linting Helm chart infra/helm/mcp-features..."
                            helm lint infra/helm/mcp-features

                            echo "==> Verifying Helm chart forbids mutable :latest tag..."
                            if helm template test-rel infra/helm/mcp-features --set image.tag=latest >/dev/null 2>&1; then
                                echo "[ERROR] Helm chart unexpectedly allowed image.tag=latest!" >&2
                                exit 1
                            fi

                            echo "==> Verifying Helm chart renders immutable @sha256:... digest..."
                            helm template test-rel infra/helm/mcp-features \
                                --set image.digest=sha256:0000000000000000000000000000000000000000000000000000000000000000 \
                                | grep -q '@sha256:'

                            echo "==> Verifying Kustomize base render & hashed AgentGateway ConfigMap..."
                            RENDERED="$(kubectl kustomize infra/k8s/gke/kustomize/base)"
                            CM_NAME="$(echo "${RENDERED}" | awk '/^  name: agentgateway-config-/{print $2; exit}')"
                            test -n "${CM_NAME}" || { echo "[ERROR] Hashed agentgateway-config-* ConfigMap not generated!" >&2; exit 1; }
                            echo "${RENDERED}" | grep -q "name: ${CM_NAME}"
                            echo "[OK] Helm + Kustomize validated (ConfigMap=${CM_NAME})."
                        '''
                    }
                }

                stage('2d. Kubeconform GKE Manifests') {
                    steps {
                        sh '''#!/usr/bin/env bash
                            set -euo pipefail
                            echo "==> Validating GKE Kubernetes manifests with kubeconform..."
                            kubeconform -strict -ignore-missing-schemas -summary \
                                -skip CustomResourceDefinition \
                                infra/k8s/gke/feature_fetch_api_gke.yaml \
                                infra/k8s/gke/streamlit_ui_gke.yaml \
                                infra/k8s/gke/agentgateway_stack_c_gke.yaml \
                                infra/k8s/gke/networkpolicies_gke.yaml \
                                infra/k8s/gke/rag_stack/ \
                                infra/k8s/gke/observability/

                            echo "==> Validating rendered Kustomize base manifests with kubeconform..."
                            kubectl kustomize infra/k8s/gke/kustomize/base \
                                | kubeconform -strict -ignore-missing-schemas -summary -skip CustomResourceDefinition
                            echo "[OK] Kubeconform validation passed."
                        '''
                    }
                }

                stage('2e. AgentGateway v1.7.0 Schema') {
                    steps {
                        sh '''#!/usr/bin/env bash
                            set -euo pipefail
                            echo "==> Validating Stack C AgentGateway v1.7.0 config schema..."
                            python3 - <<'PY' | docker run --rm -i \
                                -e SESSION_KEY=0000000000000000000000000000000000000000000000000000000000000000 \
                                -e ADMIN_UI_BIND_ADDR=127.0.0.1 \
                                -e ADMIN_UI_API_KEY=ci-admin \
                                -e GATEWAY_API_KEY=ci-gw \
                                -e LLM_ROUTE_NAME=gpt-4o-mini \
                                -e LLM_BASE_URL=https://api.openai.com/v1 \
                                -e LLM_UPSTREAM_MODEL=gpt-4o-mini \
                                -e LLM_CANARY_MODEL=gpt-4.1-mini \
                                -e LLM_UPSTREAM_API_KEY=sk-ci-dummy \
                                -e MCP_API_KEY=ci-mcp \
                                cr.agentgateway.dev/agentgateway:v1.7.0 --validate-only -f /dev/stdin
import pathlib, yaml
for doc in yaml.safe_load_all(pathlib.Path("infra/k8s/gke/agentgateway_stack_c_gke.yaml").read_text(encoding="utf-8")):
    if doc and doc.get("kind") == "ConfigMap":
        print(doc["data"]["config.yaml"])
PY
                            echo "[OK] AgentGateway v1.7.0 schema validation passed."
                        '''
                    }
                }

                stage('2f. Hadolint (5 Cloud Dockerfiles) & Shellcheck') {
                    steps {
                        sh '''#!/usr/bin/env bash
                            set -euo pipefail
                            echo "==> Linting 5 cloud Dockerfiles with hadolint (blocking on error)..."
                            for df in \
                                infra/docker/Dockerfile.serving \
                                infra/docker/Dockerfile.dashboard \
                                infra/docker/Dockerfile.mcp \
                                infra/docker/Dockerfile.retrieval \
                                infra/docker/Dockerfile.kserve; do
                                echo "  -> hadolint ${df}"
                                hadolint --failure-threshold error "${df}"
                            done

                            echo "==> Checking shell scripts syntax (bash -n & shellcheck -S error)..."
                            for s in infra/iac/*.sh infra/jenkins/bootstrap-jenkins-vm.sh infra/jenkins/scripts/*.sh; do
                                bash -n "${s}"
                            done
                            shellcheck -S error -x infra/iac/*.sh infra/jenkins/bootstrap-jenkins-vm.sh infra/jenkins/scripts/*.sh
                            echo "[OK] Hadolint, bash -n & shellcheck passed."
                        '''
                    }
                }
            }
        }

        // ======================================================================
        // Stage 3: Full Test Gate & >=90% Coverage (main or FORCE_FULL_CI=true)
        // ======================================================================
        stage('3. Full Test Gate & Coverage (>=90%)') {
            when {
                expression { env.RUN_FULL_TEST_GATE == '1' }
            }
            steps {
                sh '''#!/usr/bin/env bash
                    set -euo pipefail
                    mkdir -p "${REPORTS_DIR}" "${PIP_CACHE_DIR}" "${HF_HOME}" "${JENKINS_VENV_DIR}"

                    VENV_EXTRAS="dev,ci,rag,kfp"
                    PYPROJECT_HASH="$(sha256sum pyproject.toml | awk '{print $1}')"
                    VENV_CACHE_KEY="${PYPROJECT_HASH}:${VENV_EXTRAS}"
                    HASH_FILE="${JENKINS_VENV_DIR}/.pyproject.sha256"
                    VENV_PY="${JENKINS_VENV_DIR}/bin/python"
                    VENV_PIP="${JENKINS_VENV_DIR}/bin/pip"

                    if [[ ! -x "${VENV_PY}" || ! -f "${HASH_FILE}" || "$(cat "${HASH_FILE}")" != "${VENV_CACHE_KEY}" ]]; then
                        echo "==> Building/refreshing persistent Jenkins CI venv (${JENKINS_VENV_DIR}, extras=${VENV_EXTRAS})..."
                        python3 -m venv "${JENKINS_VENV_DIR}"
                        "${VENV_PIP}" install --upgrade pip setuptools wheel
                        # Install CPU-only PyTorch first to avoid ~2.5 GB CUDA wheels on e2-standard-4
                        "${VENV_PIP}" install --index-url https://download.pytorch.org/whl/cpu "torch>=2.5.0"
                        "${VENV_PIP}" install -e ".[${VENV_EXTRAS}]"
                        echo "${VENV_CACHE_KEY}" > "${HASH_FILE}"
                    else
                        echo "==> Reusing cached Jenkins CI venv (cache key unchanged: ${PYPROJECT_HASH:0:12})."
                        "${VENV_PIP}" install --no-deps --no-build-isolation -e . >/dev/null
                    fi

                    echo "==> Ensuring BAAI/bge-small-en-v1.5 is cached in ${HF_HOME}..."
                    "${VENV_PY}" - <<'PY'
import os
os.environ.pop("HF_HUB_OFFLINE", None)
os.environ.pop("TRANSFORMERS_OFFLINE", None)
from sentence_transformers import SentenceTransformer
m = SentenceTransformer("BAAI/bge-small-en-v1.5")
print(f"[OK] BGE model ready (dim={m.get_sentence_embedding_dimension()}).")
PY

                    echo "==> [3.1] Running full unit test suite (315+ tests, including RAG)..."
                    PYTHONPATH=src "${VENV_PY}" -m pytest tests/unit \
                        --junitxml="${REPORTS_DIR}/junit-unit.xml"

                    echo "==> [3.2] Running coverage gate (make test-coverage >= 90%)..."
                    make test-coverage PYTHON="${VENV_PY}"
                    PYTHONPATH=src "${VENV_PY}" -m coverage xml -o "${REPORTS_DIR}/coverage.xml"
                    if [[ -d evidence/verification/coverage_html ]]; then
                        rm -rf "${REPORTS_DIR}/coverage_html"
                        cp -r evidence/verification/coverage_html "${REPORTS_DIR}/coverage_html"
                    fi

                    echo "==> [3.3] Verifying MCP 3-tool contract & llm.agents exports..."
                    PYTHONPATH=src "${VENV_PY}" - <<'PY'
import asyncio
import quant_edai.llm.agents as llm_agents
from quant_edai.mcp_server.server import create_mcp_server

server = create_mcp_server()
tools = asyncio.run(server.list_tools())
names = sorted(t.name for t in tools)
expected = [
    "fetch_ticker_quant_features",
    "predict_ticker_direction",
    "search_filing_chunks",
]
assert names == expected, f"Expected {expected}, got {names}"
print(f"[OK] MCP 3-tool contract verified: {names}")
print(f"[OK] llm.agents exports: {llm_agents.__all__}")
PY

                    echo "==> [3.4] Running Hypothesis property-based idempotency suite..."
                    PYTHONPATH=src "${VENV_PY}" -m pytest tests/unit/test_idempotency.py \
                        -v --hypothesis-show-statistics \
                        --junitxml="${REPORTS_DIR}/junit-idempotency.xml"
                '''
            }
        }

        // ======================================================================
        // Stage 4: Build Sequential, Trivy CRITICAL Gate, SBOM & Push / Retag-Only
        // ======================================================================
        stage('4. Build, Trivy CRITICAL Gate, SBOM & GAR Push / Retag') {
            steps {
                withCredentials([string(credentialsId: 'gcp-project-id', variable: 'GCP_PROJECT_ID')]) {
                    sh '''#!/usr/bin/env bash
                        set -euo pipefail
                        AR_REPO="${AR_REGISTRY}/${GCP_PROJECT_ID}/${AR_REPOSITORY_NAME}"
                        gcloud auth configure-docker "${AR_REGISTRY}" --quiet

                        if [[ "${RUN_RETAG:-0}" == "1" ]]; then
                            echo "==> Mode: RELEASE TAG RETAG-ONLY (${RELEASE_TAG:-} @ ${IMAGE_TAG:-})"
                            AR_REPO="${AR_REPO}" \
                            GIT_SHA="${GIT_SHA:-}" \
                            GIT_SHORT_SHA="${IMAGE_TAG:-}" \
                            RELEASE_TAG="${RELEASE_TAG:-}" \
                            BUILD_NUMBER="${BUILD_NUMBER:-0}" \
                            REPORTS_DIR="${REPORTS_DIR}" \
                            bash infra/jenkins/scripts/retag_release.sh
                        elif [[ -n "${BUILD_SERVICES:-}" ]]; then
                            echo "==> Mode: SEQUENTIAL BUILD & TRIVY GATE (PUSH_IMAGES=${PUSH_IMAGES:-0})"
                            AR_REPO="${AR_REPO}" \
                            IMAGE_TAG="${IMAGE_TAG:-}" \
                            GIT_SHA="${GIT_SHA:-}" \
                            BRANCH_NAME="${BRANCH_NAME:-}" \
                            BUILD_NUMBER="${BUILD_NUMBER:-0}" \
                            PUSH_IMAGES="${PUSH_IMAGES:-0}" \
                            SERVICES="${BUILD_SERVICES}" \
                            WAIVER_FILE="infra/jenkins/trivy-waivers.txt" \
                            REPORTS_DIR="${REPORTS_DIR}" \
                            TRIVY_CACHE_DIR="${TRIVY_CACHE_DIR}" \
                            bash infra/jenkins/scripts/build_and_scan_images.sh
                        else
                            echo "==> Mode: ${PIPELINE_MODE:-unknown} — no cloud container paths changed; skipping Docker build & GAR push."
                            python3 - "${REPORTS_DIR}/release-manifest.json" "${GIT_SHA:-}" "${IMAGE_TAG:-}" "${BRANCH_NAME:-}" "${BUILD_NUMBER:-0}" "${PIPELINE_MODE:-unknown}" <<'PY'
import datetime as dt, json, sys
from pathlib import Path
out_path, git_sha, image_tag, branch, build_no, mode = sys.argv[1:7]
Path(out_path).parent.mkdir(parents=True, exist_ok=True)
Path(out_path).write_text(json.dumps({
    "schema_version": "1.0",
    "mode": f"{mode}_no_image_changes",
    "generated_at_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "git_sha": git_sha,
    "image_tag": image_tag,
    "branch": branch,
    "build_number": str(build_no),
    "images": {},
}, indent=2) + chr(10), encoding="utf-8")
PY
                        fi
                    '''
                }
            }
        }
    }

    post {
        always {
            junit(testResults: 'reports/junit-*.xml', allowEmptyResults: true)
            archiveArtifacts(artifacts: 'reports/**', allowEmptyArchive: true, fingerprint: true)
            cleanWs()
        }
        success {
            echo "[OK] Phase 2 CI & Build Gate PASSED | mode=${env.PIPELINE_MODE} | ref=${env.BRANCH_NAME} | sha=${env.IMAGE_TAG}"
        }
        failure {
            echo "[FAIL] Phase 2 CI & Build Gate FAILED | mode=${env.PIPELINE_MODE} | ref=${env.BRANCH_NAME} | sha=${env.IMAGE_TAG}"
        }
    }
}
