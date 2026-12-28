#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Stage 3a Backend: Qdrant + GCS Seed (733 pts) + Retrieval + KServe
# ==============================================================================
# Strict sequence (per plan_llm_serving.md Section 2.3 & 6.2):
#   1. Deploy Qdrant (:6333) in quant-system -> wait Ready
#   2. Run Qdrant GCS Seed Job -> download Gold chunks Parquet + metadata from GCS,
#      sync into financial_filings_en_v1, create alias financial_filings_en_active,
#      verify points_count == 733
#   3. Deploy Retrieval Service (:8001) -> wait /v1/retrieval/ready == 200 & query AAPL
#   4. Deploy KServe v2 ML Inference (:8080) in kserve-inference -> wait /v2/health/ready
# ==============================================================================

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TF_PROD="${REPO_ROOT}/infra/terraform/environments/prod"
RAG_DIR="${REPO_ROOT}/infra/k8s/gke/rag_stack"
EVIDENCE_DIR="${REPO_ROOT}/evidence/stack_c"
IMAGE_TAG="${IAC_IMAGE_TAG:-$(git -C "${REPO_ROOT}" rev-parse --short HEAD)}"

mkdir -p "${EVIDENCE_DIR}"

GKE_CLUSTER="${GKE_CLUSTER:-$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_name 2>/dev/null || true)}"
GKE_ZONE="${GKE_ZONE:-$(terraform -chdir="${TF_PROD}" output -raw gke_cluster_zone 2>/dev/null || true)}"
PROJECT_ID="${PROJECT_ID:-$(terraform -chdir="${TF_PROD}" output -raw project_id 2>/dev/null || gcloud config get-value project 2>/dev/null || true)}"
AR_REPO="${AR_REPO:-$(terraform -chdir="${TF_PROD}" output -raw artifact_repo_url 2>/dev/null || true)}"
LAKEHOUSE_BUCKET="${LAKEHOUSE_BUCKET:-$(terraform -chdir="${TF_PROD}" output -raw lakehouse_bucket 2>/dev/null || echo "${PROJECT_ID}-quant-lakehouse")}"
GKE_SA_EMAIL="${GKE_SA_EMAIL:-quant-edai-gke-sa@${PROJECT_ID}.iam.gserviceaccount.com}"
SKIP_PORT_FORWARD_SMOKE="${SKIP_PORT_FORWARD_SMOKE:-0}"

for req_var in GKE_CLUSTER GKE_ZONE PROJECT_ID AR_REPO LAKEHOUSE_BUCKET; do
  if [[ -z "${!req_var}" || "${!req_var}" == "null" ]]; then
    echo "[ERROR] Thiếu biến ${req_var}. Truyền qua env hoặc khởi tạo Terraform state trước." >&2
    exit 1
  fi
done

echo "==> [1/4] Kết nối GKE (${GKE_CLUSTER}) & triển khai Qdrant (:6333)..."
gcloud container clusters get-credentials "${GKE_CLUSTER}" --zone "${GKE_ZONE}" --project "${PROJECT_ID}"
kubectl create namespace quant-system --dry-run=client -o yaml | kubectl apply -f -
kubectl create namespace kserve-inference --dry-run=client -o yaml | kubectl apply -f -

kubectl apply -f "${RAG_DIR}/qdrant_gke.yaml"
kubectl -n quant-system rollout status deployment/qdrant --timeout=180s

echo "==> [2/4] Chạy Qdrant GCS Seed Job (financial_filings_en_v1 + alias + 733 points)..."
kubectl -n quant-system delete job qdrant-gcs-seed --ignore-not-found=true
sed \
  -e "s|__ARTIFACT_REPO_URL__|${AR_REPO}|g" \
  -e "s|__IMAGE_TAG__|${IMAGE_TAG}|g" \
  -e "s|__LAKEHOUSE_BUCKET__|${LAKEHOUSE_BUCKET}|g" \
  -e "s|__GKE_SA_EMAIL__|${GKE_SA_EMAIL}|g" \
  "${RAG_DIR}/qdrant_seed_job.yaml" | kubectl apply -f -

kubectl -n quant-system wait --for=condition=complete job/qdrant-gcs-seed --timeout=300s
SEED_POD="$(kubectl -n quant-system get pods -l job-name=qdrant-gcs-seed --field-selector=status.phase=Succeeded -o jsonpath='{.items[0].metadata.name}')"
kubectl -n quant-system logs "${SEED_POD}" | tee "${EVIDENCE_DIR}/qdrant_seed_job.log"

echo "==> [3/4] Triển khai Retrieval Service (:8001) & kiểm chứng query AAPL..."
sed \
  -e "s|__ARTIFACT_REPO_URL__|${AR_REPO}|g" \
  -e "s|__IMAGE_TAG__|${IMAGE_TAG}|g" \
  "${RAG_DIR}/retrieval_gke.yaml" | kubectl apply -f -

kubectl -n quant-system rollout status deployment/quant-retrieval --timeout=240s

if [[ "${SKIP_PORT_FORWARD_SMOKE}" != "1" ]]; then
  kubectl -n quant-system port-forward svc/quant-retrieval 18001:8001 >/tmp/ret_pf.log 2>&1 &
  RET_PID=$!
  trap 'kill "${RET_PID}" 2>/dev/null || true' EXIT
  sleep 3

  curl -sf http://127.0.0.1:18001/v1/retrieval/ready | python3 -m json.tool | tee "${EVIDENCE_DIR}/retrieval_ready.json"
  curl -sf -X POST http://127.0.0.1:18001/v1/retrieval/search \
    -H "Content-Type: application/json" \
    -d '{"query":"What are Apple key supply chain and macroeconomic risk factors?","ticker":"AAPL","top_k":2}' \
    | python3 -m json.tool | tee "${EVIDENCE_DIR}/retrieval_aapl_search.json"
  kill "${RET_PID}" 2>/dev/null || true
  trap - EXIT
else
  echo "    [CD] SKIP_PORT_FORWARD_SMOKE=1 -> bỏ qua port-forward 18001 (dùng verify-k8s-smoke.sh in-cluster)."
fi

echo "==> [4/4] Triển khai KServe v2 ML Inference (:8080) trong kserve-inference..."
sed \
  -e "s|__ARTIFACT_REPO_URL__|${AR_REPO}|g" \
  -e "s|__IMAGE_TAG__|${IMAGE_TAG}|g" \
  "${RAG_DIR}/inference_gke.yaml" | kubectl apply -f -

kubectl -n kserve-inference rollout status deployment/quant-inference --timeout=180s

echo "[OK] RAG & ML backends đã sẵn sàng trên GKE (Qdrant 733 pts + alias, Retrieval :8001, Inference :8080)."
