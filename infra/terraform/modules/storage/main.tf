# ==============================================================================
# Module: storage — GCS Lakehouse Bucket (Versioning + Noncurrent-Only Lifecycle)
# ==============================================================================
# Batch A Hardening:
#   - Object versioning ENABLED by default (prevents accidental Gold Parquet loss)
#   - Lifecycle rule deletes ONLY ARCHIVED (noncurrent) versions after N days,
#     never deleting live production Gold Parquet objects
# ==============================================================================

resource "google_storage_bucket" "lakehouse" {
  name                        = var.bucket_name
  project                     = var.project_id
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = var.force_destroy

  versioning {
    enabled = var.versioning_enabled
  }

  lifecycle_rule {
    condition {
      with_state                 = "ARCHIVED"
      days_since_noncurrent_time = var.noncurrent_lifecycle_days
    }
    action {
      type = "Delete"
    }
  }

  labels = {
    project    = "quant-edai"
    managed_by = "terraform"
    env        = var.env
    purpose    = "lakehouse"
  }
}
