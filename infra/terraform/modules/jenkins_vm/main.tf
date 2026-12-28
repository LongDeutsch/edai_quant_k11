# ==============================================================================
# Module: jenkins_vm — Dedicated Jenkins CI/CD VM (Phase 1, Production Minimal)
# ==============================================================================
# - Runs inside existing quant-edai-vpc (separate Terraform state: environments/cicd)
# - Machine: e2-standard-4 (4 vCPU, 16 GB RAM, linux/amd64) + 100 GB pd-balanced
# - Static External IP (for GitHub Webhook HTTPS & GKE authorized_cidrs)
# - Dedicated Daily Disk Snapshot policy (separate from Data VM)
# - Least-Privilege IAM (Zero JSON keys):
#     1) quant-jenkins-cd-sa (Attached to VM): AR writer, GKE clusterViewer
#        (write scoped via K8s RBAC), compute.viewer, Secret Manager accessor,
#        GCS state/releases objectAdmin.
#     2) quant-terraform-infra-sa (Impersonated ONLY by Jenkinsfile.infra):
#        infra admin roles; quant-jenkins-cd-sa holds serviceAccountTokenCreator
#        exclusively on this SA.
# - Firewall: SSH (22) locked to admin_cidr; HTTPS (443) for Caddy/NGINX proxy
#   (which restricts Jenkins UI strictly to admin_cidr and enforces HMAC on
#   /github-webhook/); port 8080 is NEVER exposed externally.
# ==============================================================================

resource "google_service_account" "jenkins_cd_sa" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-jenkins-cd-sa"
  display_name = "Quant EDAI Jenkins App CI/CD Service Account (Least-Privilege)"
}

resource "google_artifact_registry_repository_iam_member" "jenkins_ar_writer" {
  project    = var.project_id
  location   = var.region
  repository = var.artifact_registry_repo_id
  role       = "roles/artifactregistry.writer"
  member     = "serviceAccount:${google_service_account.jenkins_cd_sa.email}"
}

# Least-privilege GKE access: clusterViewer ONLY (NOT container.developer, which
# is additive with K8s RBAC and grants write across all namespaces). Namespace
# write permissions are granted via infra/k8s/gke/jenkins_cd_rbac.yaml.
resource "google_project_iam_member" "jenkins_gke_cluster_viewer" {
  project = var.project_id
  role    = "roles/container.clusterViewer"
  member  = "serviceAccount:${google_service_account.jenkins_cd_sa.email}"
}

resource "google_project_iam_member" "jenkins_compute_viewer" {
  project = var.project_id
  role    = "roles/compute.viewer"
  member  = "serviceAccount:${google_service_account.jenkins_cd_sa.email}"
}

resource "google_project_iam_member" "jenkins_secret_accessor" {
  project = var.project_id
  role    = "roles/secretmanager.secretAccessor"
  member  = "serviceAccount:${google_service_account.jenkins_cd_sa.email}"
}

resource "google_storage_bucket_iam_member" "jenkins_state_releases_admin" {
  bucket = var.tf_state_bucket_name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.jenkins_cd_sa.email}"
}

resource "google_project_iam_member" "jenkins_log_writer" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.jenkins_cd_sa.email}"
}

resource "google_project_iam_member" "jenkins_metric_writer" {
  project = var.project_id
  role    = "roles/monitoring.metricWriter"
  member  = "serviceAccount:${google_service_account.jenkins_cd_sa.email}"
}

# --- Dedicated Privileged Service Account for Jenkinsfile.infra (Impersonation) ---

resource "google_service_account" "terraform_infra_sa" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-tf-infra-sa"
  display_name = "Quant EDAI Terraform Infra Pipeline SA (Impersonated Only)"
}

resource "google_service_account_iam_member" "jenkins_can_impersonate_tf_infra" {
  service_account_id = google_service_account.terraform_infra_sa.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "serviceAccount:${google_service_account.jenkins_cd_sa.email}"
}

resource "google_project_iam_member" "tf_infra_roles" {
  for_each = toset([
    "roles/compute.admin",
    "roles/container.admin",
    "roles/storage.admin",
    "roles/artifactregistry.admin",
    "roles/iam.serviceAccountUser",
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.terraform_infra_sa.email}"
}

# --- Static IP & Dedicated Firewall Rules ---

resource "google_compute_address" "jenkins_static_ip" {
  name         = "${var.name_prefix}-jenkins-ip"
  project      = var.project_id
  region       = var.region
  address_type = "EXTERNAL"
  network_tier = "PREMIUM"
}

resource "google_compute_firewall" "allow_jenkins_ssh" {
  name        = "${var.name_prefix}-allow-jenkins-ssh"
  project     = var.project_id
  network     = var.network_name
  description = "Allow SSH (22) strictly from admin_cidr to Jenkins CI/CD VM"

  allow {
    protocol = "tcp"
    ports    = ["22"]
  }

  source_ranges = [var.admin_cidr]
  target_tags   = [var.jenkins_server_tag]
}

resource "google_compute_firewall" "allow_jenkins_https" {
  name        = "${var.name_prefix}-allow-jenkins-https"
  project     = var.project_id
  network     = var.network_name
  description = "Allow HTTPS (443) to Jenkins Reverse Proxy (UI locked to admin_cidr in Caddy; /github-webhook/ HMAC-verified)"

  allow {
    protocol = "tcp"
    ports    = var.enable_http_acme_challenge ? ["80", "443"] : ["443"]
  }

  source_ranges = var.https_source_ranges
  target_tags   = [var.jenkins_server_tag]
}

# --- Jenkins CI/CD Compute Engine VM ---

resource "google_compute_instance" "jenkins_vm" {
  name                      = "${var.name_prefix}-jenkins-vm"
  project                   = var.project_id
  machine_type              = var.machine_type
  zone                      = var.zone
  tags                      = [var.jenkins_server_tag]
  allow_stopping_for_update = true

  labels = {
    project    = "quant-edai"
    managed_by = "terraform"
    role       = "jenkins-cicd"
    env        = "cicd"
  }

  boot_disk {
    initialize_params {
      image = "ubuntu-os-cloud/ubuntu-2204-lts"
      size  = var.disk_size_gb
      type  = var.disk_type
    }
  }

  network_interface {
    subnetwork = var.subnet_self_link
    access_config {
      nat_ip       = google_compute_address.jenkins_static_ip.address
      network_tier = "PREMIUM"
    }
  }

  scheduling {
    preemptible         = false
    automatic_restart   = true
    on_host_maintenance = "MIGRATE"
  }

  metadata = {
    ssh-keys       = "${var.ssh_user}:${trimspace(file(pathexpand(var.ssh_pub_key_path)))}"
    enable-oslogin = "FALSE"
  }

  service_account {
    email  = google_service_account.jenkins_cd_sa.email
    scopes = ["https://www.googleapis.com/auth/cloud-platform"]
  }

  depends_on = [
    google_artifact_registry_repository_iam_member.jenkins_ar_writer,
    google_project_iam_member.jenkins_gke_cluster_viewer,
    google_project_iam_member.jenkins_secret_accessor,
  ]
}

# --- Dedicated Daily Disk Snapshot Policy (Separate from Data VM) ---

resource "google_compute_resource_policy" "jenkins_daily_snapshot" {
  count   = var.enable_disk_snapshot ? 1 : 0
  name    = "${var.name_prefix}-jenkins-daily-snapshot"
  project = var.project_id
  region  = var.region

  snapshot_schedule_policy {
    schedule {
      daily_schedule {
        days_in_cycle = 1
        start_time    = "03:00"
      }
    }
    retention_policy {
      max_retention_days    = 7
      on_source_disk_delete = "KEEP_AUTO_SNAPSHOTS"
    }
    snapshot_properties {
      storage_locations = [var.region]
      labels = {
        project    = "quant-edai"
        managed_by = "terraform"
        role       = "jenkins-cicd"
      }
    }
  }
}

resource "google_compute_disk_resource_policy_attachment" "jenkins_boot_snapshot" {
  count   = var.enable_disk_snapshot ? 1 : 0
  name    = google_compute_resource_policy.jenkins_daily_snapshot[0].name
  project = var.project_id
  disk    = google_compute_instance.jenkins_vm.name
  zone    = var.zone

  depends_on = [google_compute_instance.jenkins_vm]
}
