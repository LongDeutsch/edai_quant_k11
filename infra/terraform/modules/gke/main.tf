# ==============================================================================
# Module: gke — Zonal VPC-Native GKE Standard Cluster + Hardened Control Plane
# ==============================================================================
# Batch A Hardening:
#   - Explicit release_channel (REGULAR)
#   - master_authorized_networks_config restricted to var.admin_cidr (/32)
#   - Parameterized deletion_protection (default false for coursework teardown)
#   - Minimal temporary default-pool (e2-small, 30 GB) before removal
#   - Configurable spot_nodes & min_node_count (set false / 1 for persistent
#     workloads like AgentGateway in Batch B)
# ==============================================================================

resource "google_service_account" "gke_sa" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-gke-sa"
  display_name = "Quant EDAI GKE Node Service Account"
}

resource "google_artifact_registry_repository_iam_member" "gke_ar_reader" {
  project    = var.project_id
  location   = var.region
  repository = var.artifact_registry_repo_id
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${google_service_account.gke_sa.email}"
}

resource "google_project_iam_member" "gke_log_writer" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.gke_sa.email}"
}

resource "google_project_iam_member" "gke_metric_writer" {
  project = var.project_id
  role    = "roles/monitoring.metricWriter"
  member  = "serviceAccount:${google_service_account.gke_sa.email}"
}

resource "google_project_iam_member" "gke_monitoring_viewer" {
  project = var.project_id
  role    = "roles/monitoring.viewer"
  member  = "serviceAccount:${google_service_account.gke_sa.email}"
}

resource "google_storage_bucket_iam_member" "gke_lakehouse_viewer" {
  count  = length(trimspace(var.lakehouse_bucket_name)) > 0 ? 1 : 0
  bucket = var.lakehouse_bucket_name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.gke_sa.email}"
}

resource "google_service_account_iam_member" "gke_qdrant_seed_wi" {
  service_account_id = google_service_account.gke_sa.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project_id}.svc.id.goog[quant-system/qdrant-seed-sa]"
}

resource "google_container_cluster" "primary" {
  name     = "${var.name_prefix}-gke"
  project  = var.project_id
  location = var.zone

  network    = var.network_self_link
  subnetwork = var.subnet_self_link

  remove_default_node_pool = true
  initial_node_count       = 1
  deletion_protection      = var.deletion_protection
  datapath_provider        = var.enable_dataplane_v2 ? "ADVANCED_DATAPATH" : "DATAPATH_PROVIDER_UNSPECIFIED"

  release_channel {
    channel = var.release_channel
  }

  master_authorized_networks_config {
    cidr_blocks {
      cidr_block   = var.admin_cidr
      display_name = "admin-workstation"
    }

    dynamic "cidr_blocks" {
      for_each = var.extra_authorized_cidrs
      content {
        cidr_block   = cidr_blocks.value.cidr_block
        display_name = cidr_blocks.value.display_name
      }
    }
  }

  # Keep temporary bootstrap default-pool minimal (avoids 100GB disk & stockout before removal)
  node_config {
    machine_type = "e2-small"
    disk_type    = "pd-standard"
    disk_size_gb = 30
  }

  # VPC-native IP allocation using explicit secondary ranges from module.network
  ip_allocation_policy {
    cluster_secondary_range_name  = var.pods_range_name
    services_secondary_range_name = var.services_range_name
  }

  workload_identity_config {
    workload_pool = "${var.project_id}.svc.id.goog"
  }

  resource_labels = {
    project    = "quant-edai"
    managed_by = "terraform"
    env        = var.env
  }
}

resource "google_container_node_pool" "spot_pool" {
  name               = "quant-spot-pool"
  project            = var.project_id
  cluster            = google_container_cluster.primary.name
  location           = var.zone
  initial_node_count = var.initial_node_count

  autoscaling {
    min_node_count = var.min_node_count
    max_node_count = var.max_node_count
  }

  management {
    auto_repair  = true
    auto_upgrade = true
  }

  node_config {
    machine_type    = var.node_machine_type
    disk_type       = "pd-standard"
    disk_size_gb    = var.node_disk_size_gb
    spot            = var.spot_nodes
    service_account = google_service_account.gke_sa.email

    oauth_scopes = [
      "https://www.googleapis.com/auth/cloud-platform",
    ]

    labels = {
      project = "quant-edai"
      env     = var.env
    }

    tags = ["quant-gke-node"]
  }

  depends_on = [
    google_artifact_registry_repository_iam_member.gke_ar_reader,
  ]
}
