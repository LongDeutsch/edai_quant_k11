# ==============================================================================
# Module: artifact_registry — Docker Repository + Cleanup Policy (Keep 5)
# ==============================================================================

resource "google_artifact_registry_repository" "docker_repo" {
  project       = var.project_id
  location      = var.region
  repository_id = var.repository_id
  description   = "Quant EDAI Docker images (linux/amd64 serving & data services)"
  format        = "DOCKER"

  cleanup_policy_dry_run = false

  cleanup_policies {
    id     = "keep-most-recent"
    action = "KEEP"
    most_recent_versions {
      keep_count = var.keep_count
    }
  }

  cleanup_policies {
    id     = "delete-old-untagged"
    action = "DELETE"
    condition {
      tag_state  = "UNTAGGED"
      older_than = "604800s" # 7 days
    }
  }

  labels = {
    project    = "quant-edai"
    managed_by = "terraform"
    env        = var.env
  }
}
