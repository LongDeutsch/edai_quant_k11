# ==============================================================================
# Quant EDAI — Production-Hardened GCP Infrastructure Composition (Batch A)
# ==============================================================================
# Orchestrates 5 reusable service modules:
#   1. network           (Custom VPC, VPC-native Subnet, Strict Firewall Rules)
#   2. storage           (GCS Lakehouse Bucket: versioning + noncurrent-only lifecycle)
#   3. artifact_registry (Docker Registry for linux/amd64 serving images)
#   4. compute_vm        (Ubuntu 22.04 VM + pd-balanced 40GB + attached snapshots + objectViewer SA)
#   5. gke               (Optional Zonal VPC-Native GKE Cluster via enable_gke)
# ==============================================================================

check "zone_matches_region" {
  assert {
    condition     = startswith(var.zone, "${var.region}-")
    error_message = "var.zone (${var.zone}) must belong to var.region (${var.region})."
  }
}

locals {
  lakehouse_bucket_name = (
    length(trimspace(var.lakehouse_bucket_name)) > 0
    ? var.lakehouse_bucket_name
    : "${var.project_id}-quant-lakehouse"
  )

  # Fallback BEFORE module.network so google_compute_firewall.source_ranges is never empty
  effective_app_allowed_cidrs = (
    length(var.app_allowed_cidrs) > 0
    ? var.app_allowed_cidrs
    : [var.admin_cidr]
  )
}

module "network" {
  source = "../../modules/network"

  project_id        = var.project_id
  region            = var.region
  name_prefix       = var.name_prefix
  admin_cidr        = var.admin_cidr
  app_allowed_cidrs = local.effective_app_allowed_cidrs
}

module "storage" {
  source = "../../modules/storage"

  project_id         = var.project_id
  region             = var.region
  bucket_name        = local.lakehouse_bucket_name
  env                = var.env
  versioning_enabled = var.lakehouse_versioning_enabled
  force_destroy      = var.lakehouse_force_destroy
}

module "artifact_registry" {
  source = "../../modules/artifact_registry"

  project_id    = var.project_id
  region        = var.region
  repository_id = var.artifact_registry_repo_id
  env           = var.env
}

module "compute_vm" {
  source = "../../modules/compute_vm"

  project_id                = var.project_id
  region                    = var.region
  zone                      = var.zone
  name_prefix               = var.name_prefix
  env                       = var.env
  machine_type              = var.vm_machine_type
  disk_type                 = var.vm_disk_type
  disk_size_gb              = var.vm_disk_size_gb
  spot_vm                   = var.spot_vm
  enable_disk_snapshot      = var.enable_disk_snapshot
  subnet_self_link          = module.network.subnet_self_link
  ssh_user                  = var.ssh_user
  ssh_pub_key_path          = var.ssh_pub_key_path
  extra_ssh_pub_key_paths   = var.extra_ssh_pub_key_paths
  artifact_registry_repo_id = module.artifact_registry.repository_id
  lakehouse_bucket_name     = module.storage.bucket_name
}

module "gke" {
  count  = var.enable_gke ? 1 : 0
  source = "../../modules/gke"

  project_id  = var.project_id
  region      = var.region
  zone        = var.zone
  name_prefix = var.name_prefix
  env         = var.env
  admin_cidr  = var.admin_cidr
  extra_authorized_cidrs = (
    length(trimspace(var.jenkins_cidr)) > 0
    ? [{ cidr_block = trimspace(var.jenkins_cidr), display_name = "jenkins-ci-cd" }]
    : []
  )
  release_channel           = var.gke_release_channel
  deletion_protection       = var.gke_deletion_protection
  network_self_link         = module.network.network_self_link
  subnet_self_link          = module.network.subnet_self_link
  pods_range_name           = module.network.pods_range_name
  services_range_name       = module.network.services_range_name
  artifact_registry_repo_id = module.artifact_registry.repository_id
  lakehouse_bucket_name     = module.storage.bucket_name
  node_machine_type         = var.gke_node_machine_type
  node_disk_size_gb         = var.gke_node_disk_size_gb
  min_node_count            = var.gke_min_nodes
  max_node_count            = var.gke_max_nodes
  spot_nodes                = var.gke_spot_nodes
  enable_dataplane_v2       = var.gke_enable_dataplane_v2
}
