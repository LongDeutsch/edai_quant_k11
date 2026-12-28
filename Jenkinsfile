// ==============================================================================
// Quant EDAI — Jenkins Multibranch Pipeline (Phase 1 Connectivity Skeleton)
// ==============================================================================
// Phase 1 verifies end-to-end GitHub App Webhook -> Jenkins quant-amd64 Agent
// -> Toolchain & GCP Attached SA Readiness -> GitHub Checks Status return.
// Phase 2 & 3 will expand this pipeline with full Stages 1–8 (Test, Buildx,
// Trivy CRITICAL Gate, SBOM, Approval, Push CD, Smoke & Atomic Rollback).
// ==============================================================================

pipeline {
    agent {
        label 'quant-amd64'
    }

    options {
        timestamps()
        ansiColor('xterm')
        disableConcurrentBuilds(abortPrevious: true)
        buildDiscarder(logRotator(numToKeepStr: '15', daysToKeepStr: '14'))
        timeout(time: 15, unit: 'MINUTES')
    }

    stages {
        stage('1. Checkout & Metadata') {
            steps {
                script {
                    env.GIT_SHORT_SHA = sh(script: 'git rev-parse --short=7 HEAD', returnStdout: true).trim()
                    echo "Branch / Tag : ${env.BRANCH_NAME}"
                    echo "Commit SHA   : ${env.GIT_SHORT_SHA}"
                    echo "Change ID    : ${env.CHANGE_ID ?: 'none (branch/tag build)'}"
                    echo "Agent Node   : ${env.NODE_NAME}"
                }
            }
        }

        stage('2. Verify quant-amd64 Agent Toolchain') {
            steps {
                sh '''
                    set -euo pipefail
                    echo "==> Verifying Phase 1 CI/CD toolchain on linux/amd64 agent..."
                    uname -m
                    python3 --version
                    docker version --format 'Docker Client={{.Client.Version}} Server={{.Server.Version}}'
                    docker buildx version
                    gcloud version | head -n 2
                    kubectl version --client
                    helm version --short
                    terraform version | head -n 1
                    ansible-playbook --version | head -n 1
                    trivy --version | head -n 1
                    gitleaks version
                    kubeconform -v
                    shellcheck --version | head -n 2
                    hadolint --version
                    ruff --version
                    echo "[OK] All 14 required Phase 1 tools are available."
                '''
            }
        }

        stage('3. Verify Attached GCP Service Account (Zero JSON Key)') {
            steps {
                withCredentials([string(credentialsId: 'gcp-project-id', variable: 'GCP_PROJECT_ID')]) {
                    sh '''
                        set -euo pipefail
                        echo "==> Verifying GCP Attached Service Account identity..."
                        ACTIVE_ACCOUNT="$(gcloud auth list --filter=status:ACTIVE --format='value(account)')"
                        echo "Active GCP Account: ${ACTIVE_ACCOUNT}"
                        test -n "${ACTIVE_ACCOUNT}" || { echo "[ERROR] No active GCP account on Jenkins VM!" >&2; exit 1; }
                        echo "==> Verifying read-only Secret Manager metadata listing (zero values printed)..."
                        SECRET_COUNT="$(gcloud secrets list --project="${GCP_PROJECT_ID}" --filter="name:quant-" --format="value(name)" | wc -l | tr -d ' ')"
                        echo "Accessible quant-* secrets in Secret Manager: ${SECRET_COUNT}"
                    '''
                }
            }
        }
    }

    post {
        always {
            cleanWs()
        }
        success {
            echo "[OK] Phase 1 connectivity & toolchain smoke check PASSED (${env.BRANCH_NAME} @ ${env.GIT_SHORT_SHA})."
        }
        failure {
            echo "[FAIL] Phase 1 check FAILED (${env.BRANCH_NAME} @ ${env.GIT_SHORT_SHA}). Check console output."
        }
    }
}
