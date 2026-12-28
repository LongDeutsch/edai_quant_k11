# ==============================================================================
# Quant EDAI — Isolated Terraform Root for Jenkins CI/CD (environments/cicd)
# ==============================================================================
# Prerequisite: `environments/prod` MUST be applied first so `quant-edai-vpc`
# and `quant-edai-subnet` already exist.
# ==============================================================================

check "zone_matches_region" {
  assert {
    condition     = startswith(var.zone, "${var.region}-")
    error_message = "var.zone (${var.zone}) must belong to var.region (${var.region})."
  }
}

locals {
  tf_state_bucket_name = (
    length(trimspace(var.tf_state_bucket_name)) > 0
    ? var.tf_state_bucket_name
    : "${var.project_id}-quant-tf-state"
  )
}

data "google_compute_network" "vpc" {
  name    = "${var.name_prefix}-vpc"
  project = var.project_id
}

data "google_compute_subnetwork" "primary" {
  name    = "${var.name_prefix}-subnet"
  region  = var.region
  project = var.project_id
}

module "jenkins_vm" {
  source = "../../modules/jenkins_vm"

  project_id                 = var.project_id
  region                     = var.region
  zone                       = var.zone
  name_prefix                = var.name_prefix
  network_name               = data.google_compute_network.vpc.name
  subnet_self_link           = data.google_compute_subnetwork.primary.self_link
  artifact_registry_repo_id  = var.artifact_registry_repo_id
  tf_state_bucket_name       = local.tf_state_bucket_name
  admin_cidr                 = var.admin_cidr
  ssh_user                   = var.ssh_user
  ssh_pub_key_path           = var.ssh_pub_key_path
  machine_type               = var.jenkins_machine_type
  disk_size_gb               = var.jenkins_disk_size_gb
  enable_http_acme_challenge = var.enable_http_acme_challenge
}
