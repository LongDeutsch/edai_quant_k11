#!/usr/bin/env bash
# Fail closed unless the GKE node pool is Non-Spot and min_node_count >= 1.
# Source from Batch B deploy scripts after GKE_CLUSTER / GKE_ZONE / PROJECT_ID are set.

assert_gke_batch_b_nodes() {
  local pool_spot pool_min
  pool_spot="$(gcloud container node-pools describe quant-spot-pool --cluster="${GKE_CLUSTER}" --zone="${GKE_ZONE}" --project="${PROJECT_ID}" --format="value(config.spot)" 2>/dev/null || true)"
  pool_min="$(gcloud container node-pools describe quant-spot-pool --cluster="${GKE_CLUSTER}" --zone="${GKE_ZONE}" --project="${PROJECT_ID}" --format="value(autoscaling.minNodeCount)" 2>/dev/null || true)"

  if [[ "${pool_spot}" == "True" || "${pool_spot}" == "true" ]]; then
    echo "[ERROR] GKE node pool đang bật Spot (spot=true). Batch B yêu cầu gke_spot_nodes=false." >&2
    exit 1
  fi
  if [[ -z "${pool_min}" || "${pool_min}" -lt 1 ]]; then
    echo "[ERROR] GKE node pool có minNodeCount=${pool_min:-0}. Batch B yêu cầu gke_min_nodes>=1." >&2
    exit 1
  fi
}
