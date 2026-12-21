#!/usr/bin/env bash
# ==============================================================================
# Idempotent Kind MLOps Stack Setup (edai-cluster on macOS Apple Silicon)
# Installs pinned versions:
#   - Kubernetes node: kindest/node:v1.32.2 (native linux/arm64)
#   - cert-manager:    v1.17.1 (native linux/arm64)
#   - Knative Serving: v1.17.0 + net-kourier v1.17.0 (native linux/arm64)
#   - KServe:          v0.15.0 Serverless mode (native linux/arm64)
#   - KFP Standalone:  2.3.0 (hybrid arm64/amd64 via Docker Desktop Rosetta 2)
# Connects edai-cluster to Docker Compose `infra_default` (zero hardcoded IPs)
# and verifies DNS + TCP reachability from inside a Kubernetes pod.
# ==============================================================================
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CLUSTER_NAME="edai-cluster"
KIND_NODE_IMAGE="kindest/node:v1.32.2"
CERT_MANAGER_VER="v1.17.1"
KNATIVE_VER="v1.17.0"
KSERVE_VER="v0.15.0"
KFP_VER="2.4.0"

echo "==> [1/7] Preflight checks (Docker RAM, CLI tools, Kind cluster state)..."
for bin in docker kind kubectl; do
  command -v "$bin" >/dev/null 2>&1 || { echo "ERROR: missing required CLI '$bin'"; exit 1; }
done

MEM_BYTES="$(docker info --format '{{.MemTotal}}')"
MEM_GIB="$((MEM_BYTES / 1024 / 1024 / 1024))"
echo "    Docker VM RAM: ${MEM_GIB} GiB (Arch: $(docker info --format '{{.Architecture}}'))"
if (( MEM_GIB < 12 )); then
  echo "WARNING: Docker VM RAM is ${MEM_GIB} GiB (< 12 GiB). Increase Docker Desktop Memory to 16 GiB for stable KFP + KServe."
fi

# Recreate edai-cluster ONLY if missing or running a different K8s version
CREATE_CLUSTER=0
if ! kind get clusters 2>/dev/null | grep -qx "${CLUSTER_NAME}"; then
  CREATE_CLUSTER=1
else
  CUR_VER="$(kubectl --context "kind-${CLUSTER_NAME}" get node "${CLUSTER_NAME}-control-plane" -o jsonpath='{.status.nodeInfo.kubeletVersion}' 2>/dev/null || true)"
  echo "    Existing Kind cluster '${CLUSTER_NAME}' kubelet version: ${CUR_VER:-unknown}"
  if [[ "${CUR_VER}" != "v1.32.2" ]]; then
    echo "    Recreating single '${CLUSTER_NAME}' with pinned ${KIND_NODE_IMAGE} for KServe/Knative compatibility..."
    kind delete cluster --name "${CLUSTER_NAME}"
    CREATE_CLUSTER=1
  fi
fi

if (( CREATE_CLUSTER == 1 )); then
  kind create cluster \
    --name "${CLUSTER_NAME}" \
    --image "${KIND_NODE_IMAGE}" \
    --config "${REPO_ROOT}/infra/k8s/kind/kind-config.yaml" \
    --wait 120s
fi

kubectl config use-context "kind-${CLUSTER_NAME}" >/dev/null

echo "==> [2/7] Bridging Kind <-> Docker Compose 'infra_default' network (no hardcoded IPs)..."
if docker network inspect infra_default >/dev/null 2>&1; then
  docker network connect infra_default "${CLUSTER_NAME}-control-plane" 2>/dev/null || true
else
  echo "WARNING: Docker network 'infra_default' not found; start profile-core first."
fi

kubectl apply -f "${REPO_ROOT}/infra/k8s/networking/k8s_external_services.yaml"

# Verify DNS + TCP from inside Kind pod to quant_redis:6379 & quant_minio:9000
echo "    Verifying DNS + TCP connectivity from inside Kind pod..."
kubectl -n kserve-inference delete pod net-verify --ignore-not-found >/dev/null 2>&1 || true
kubectl -n kserve-inference run net-verify \
  --image=busybox:1.36 \
  --restart=Never \
  --rm -i --wait --timeout=60s -- \
  sh -c 'nc -zv -w 3 quant-redis 6379 && nc -zv -w 3 quant-minio 9000 && nc -zv -w 3 quant-iceberg-rest 8181'

echo "==> [3/7] Installing cert-manager ${CERT_MANAGER_VER}..."
kubectl apply -f "https://github.com/cert-manager/cert-manager/releases/download/${CERT_MANAGER_VER}/cert-manager.yaml"
kubectl -n cert-manager rollout status deployment/cert-manager --timeout=180s
kubectl -n cert-manager rollout status deployment/cert-manager-webhook --timeout=180s
kubectl -n cert-manager rollout status deployment/cert-manager-cainjector --timeout=180s

echo "==> [4/7] Installing Knative Serving ${KNATIVE_VER} + Kourier ${KNATIVE_VER}..."
kubectl apply -f "https://github.com/knative/serving/releases/download/knative-${KNATIVE_VER}/serving-crds.yaml"
kubectl apply -f "https://github.com/knative/serving/releases/download/knative-${KNATIVE_VER}/serving-core.yaml"
kubectl -n knative-serving rollout status deployment/controller --timeout=180s
kubectl -n knative-serving rollout status deployment/activator --timeout=180s
kubectl -n knative-serving rollout status deployment/webhook --timeout=180s

kubectl apply -f "https://github.com/knative/net-kourier/releases/download/knative-${KNATIVE_VER}/kourier.yaml"
kubectl -n kourier-system rollout status deployment/3scale-kourier-gateway --timeout=180s

kubectl patch configmap/config-network \
  --namespace knative-serving \
  --type merge \
  --patch '{"data":{"ingress-class":"kourier.ingress.networking.knative.dev"}}'

kubectl patch configmap/config-domain \
  --namespace knative-serving \
  --type merge \
  --patch '{"data":{"127.0.0.1.sslip.io":""}}'

kubectl patch configmap/config-deployment \
  --namespace knative-serving \
  --type merge \
  --patch '{"data":{"registries-skipping-tag-resolving":"kind.local,ko.local,dev.local,index.docker.io,docker.io"}}'

# Expose Kourier HTTP on NodePort 30080 (mapped to host :8088 in kind-config.yaml)
kubectl -n kourier-system patch svc kourier \
  --type merge \
  --patch '{"spec":{"type":"NodePort","ports":[{"name":"http2","port":80,"protocol":"TCP","targetPort":8080,"nodePort":30080},{"name":"https","port":443,"protocol":"TCP","targetPort":8443}]}}'

echo "==> [5/7] Installing KServe ${KSERVE_VER} (Serverless mode)..."
kubectl apply --server-side -f "https://github.com/kserve/kserve/releases/download/${KSERVE_VER}/kserve.yaml"
kubectl -n kserve rollout status deployment/kserve-controller-manager --timeout=180s
kubectl apply --server-side -f "https://github.com/kserve/kserve/releases/download/${KSERVE_VER}/kserve-cluster-resources.yaml" || true

echo "==> [6/7] Installing Kubeflow Pipelines Standalone ${KFP_VER}..."
kubectl apply -k "github.com/kubeflow/pipelines/manifests/kustomize/cluster-scoped-resources?ref=${KFP_VER}"
kubectl wait --for condition=established --timeout=60s crd/applications.app.k8s.io || true
kubectl apply -k "github.com/kubeflow/pipelines/manifests/kustomize/env/platform-agnostic?ref=${KFP_VER}"

# Expose KFP UI/API on NodePort 30888 (mapped to host :8888) and ensure ARM64-accessible images
kubectl -n kubeflow set image deployment/ml-pipeline-ui ml-pipeline-ui=ghcr.io/kubeflow/kfp-frontend:2.4.0 || true
kubectl -n kubeflow set image deployment/minio minio=pgsty/silo:RELEASE.2026-09-16T00-00-00Z || true
kubectl -n kubeflow set image deployment/workflow-controller workflow-controller=quay.io/argoproj/workflow-controller:v3.5.14 || true
kubectl -n kubeflow patch deployment workflow-controller --type='json' -p='[{"op":"replace","path":"/spec/template/spec/containers/0/args/3","value":"quay.io/argoproj/argoexec:v3.5.14"}]' || true
kubectl -n kubeflow patch svc ml-pipeline-ui \
  --type merge \
  --patch '{"spec":{"type":"NodePort","ports":[{"name":"http","port":80,"protocol":"TCP","targetPort":3000,"nodePort":30888}]}}' || true

echo "    Waiting for KFP API server & UI to become Ready (may take 2-4 min on first pull)..."
kubectl -n kubeflow rollout status deployment/ml-pipeline --timeout=300s || true
kubectl -n kubeflow rollout status deployment/ml-pipeline-ui --timeout=300s || true

echo "==> [7/7] Setup complete! Summary:"
kubectl get pods -n cert-manager --no-headers | head -n 5
kubectl get pods -n knative-serving --no-headers | head -n 6
kubectl get pods -n kserve --no-headers | head -n 5
kubectl get pods -n kubeflow --no-headers | head -n 15
echo "    Kourier Ingress: http://localhost:8088"
echo "    KFP v2 UI / API: http://localhost:8888"
echo "    Feature API:     http://localhost:8090"
