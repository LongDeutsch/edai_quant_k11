variable "project_id" {
  description = "GCP Project ID"
  type        = string

  validation {
    condition     = length(trimspace(var.project_id)) > 0 && var.project_id != "your-gcp-project-id"
    error_message = "project_id must be set to your real GCP Project ID."
  }
}

variable "region" {
  description = "GCP region (must match environments/prod)"
  type        = string
  default     = "asia-southeast1"
}

variable "zone" {
  description = "GCP zone (must belong to var.region)"
  type        = string
  default     = "asia-southeast1-b"
}

variable "name_prefix" {
  description = "Resource naming prefix matching environments/prod"
  type        = string
  default     = "quant-edai"
}

variable "admin_cidr" {
  description = "Admin workstation IPv4 CIDR (/32) allowed for SSH and Jenkins UI (never 0.0.0.0/0)"
  type        = string

  validation {
    condition = (
      can(cidrhost(var.admin_cidr, 0))
      && var.admin_cidr != "0.0.0.0/0"
      && tonumber(split("/", var.admin_cidr)[1]) >= 24
    )
    error_message = "admin_cidr must be a valid IPv4 CIDR with prefix >= 24 and never 0.0.0.0/0."
  }
}

variable "ssh_user" {
  description = "Linux username for SSH access"
  type        = string
}

variable "ssh_pub_key_path" {
  description = "Path to admin Ed25519 SSH public key"
  type        = string
  default     = "~/.ssh/id_ed25519.pub"
}

variable "artifact_registry_repo_id" {
  description = "Existing Artifact Registry Docker repository ID"
  type        = string
  default     = "quant-edai"
}

variable "tf_state_bucket_name" {
  description = "Optional override for Terraform state bucket (defaults to <project_id>-quant-tf-state)"
  type        = string
  default     = ""
}

variable "jenkins_machine_type" {
  description = "Jenkins VM machine type (e2-standard-4 = 4 vCPU, 16 GB RAM)"
  type        = string
  default     = "e2-standard-4"
}

variable "jenkins_disk_size_gb" {
  description = "Jenkins VM boot disk size in GB (100 GB recommended)"
  type        = number
  default     = 100
}

variable "enable_http_acme_challenge" {
  description = "Set true only if using Let's Encrypt HTTP-01 with a custom domain"
  type        = bool
  default     = false
}
