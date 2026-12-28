# ==============================================================================
# Module: compute_vm — Ubuntu 22.04 App VM + Least-Privilege SA + Disk Snapshots
# ==============================================================================
# Batch A Hardening:
#   - Lakehouse IAM downgraded from roles/storage.objectAdmin -> roles/storage.objectViewer
#   - Boot disk upgraded to pd-balanced 40 GB (higher IOPS for datastores)
#   - Daily snapshot policy created & attached directly to VM disk
#   - Standard VM by default (spot_vm = false); set spot_vm = true for short lab runs
# ==============================================================================

resource "google_service_account" "vm_sa" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-vm-sa"
  display_name = "Quant EDAI Compute VM Runtime Service Account"
}

# Least-privilege IAM: Pull images ONLY from the project Artifact Registry repo
resource "google_artifact_registry_repository_iam_member" "ar_reader" {
  project    = var.project_id
  location   = var.region
  repository = var.artifact_registry_repo_id
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${google_service_account.vm_sa.email}"
}

# Least-privilege IAM: Read-only access to the lakehouse GCS bucket (cannot delete Gold Parquet)
resource "google_storage_bucket_iam_member" "lakehouse_viewer" {
  bucket = var.lakehouse_bucket_name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.vm_sa.email}"
}

# Least-privilege IAM: Emit logs and metrics to Cloud Operations
resource "google_project_iam_member" "log_writer" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.vm_sa.email}"
}

resource "google_project_iam_member" "metric_writer" {
  project = var.project_id
  role    = "roles/monitoring.metricWriter"
  member  = "serviceAccount:${google_service_account.vm_sa.email}"
}

resource "google_compute_instance" "app_vm" {
  name                      = "${var.name_prefix}-app-vm"
  project                   = var.project_id
  machine_type              = var.machine_type
  zone                      = var.zone
  tags                      = [var.app_server_tag]
  allow_stopping_for_update = true

  # Labels matched by Ansible GCP Dynamic Inventory (inventory.gcp.yml)
  labels = {
    managed_by = "ansible"
    project    = "quant-edai"
    role       = "quant-app"
    env        = var.env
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
      # Ephemeral public IP (no idle static IP charges)
    }
  }

  scheduling {
    preemptible                 = var.spot_vm
    automatic_restart           = !var.spot_vm
    on_host_maintenance         = var.spot_vm ? "TERMINATE" : "MIGRATE"
    provisioning_model          = var.spot_vm ? "SPOT" : "STANDARD"
    instance_termination_action = var.spot_vm ? "STOP" : null
  }

  metadata = {
    ssh-keys = join("\n", [
      for p in concat([var.ssh_pub_key_path], var.extra_ssh_pub_key_paths) :
      "${var.ssh_user}:${trimspace(file(pathexpand(p)))}"
    ])
    enable-oslogin = "FALSE"
  }

  service_account {
    email  = google_service_account.vm_sa.email
    scopes = ["https://www.googleapis.com/auth/cloud-platform"]
  }

  depends_on = [
    google_artifact_registry_repository_iam_member.ar_reader,
    google_storage_bucket_iam_member.lakehouse_viewer,
  ]
}

# Daily Snapshot Schedule + Direct Attachment to VM Boot Disk (A3 Durability)
resource "google_compute_resource_policy" "daily_snapshot" {
  count   = var.enable_disk_snapshot ? 1 : 0
  name    = "${var.name_prefix}-vm-daily-snapshot"
  project = var.project_id
  region  = var.region

  snapshot_schedule_policy {
    schedule {
      daily_schedule {
        days_in_cycle = 1
        start_time    = "02:00"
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
        env        = var.env
      }
    }
  }
}

resource "google_compute_disk_resource_policy_attachment" "vm_boot_snapshot" {
  count   = var.enable_disk_snapshot ? 1 : 0
  name    = google_compute_resource_policy.daily_snapshot[0].name
  project = var.project_id
  disk    = google_compute_instance.app_vm.name
  zone    = var.zone

  depends_on = [google_compute_instance.app_vm]
}
