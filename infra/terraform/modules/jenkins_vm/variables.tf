variable "project_id" {
  description = "GCP Project ID"
  type        = string
}

variable "region" {
  description = "GCP region (must match quant-edai-vpc region)"
  type        = string
  default     = "asia-southeast1"
}

variable "zone" {
  description = "GCP zone for Jenkins VM"
  type        = string
  default     = "asia-southeast1-b"
}

variable "name_prefix" {
  description = "Resource naming prefix"
  type        = string
  default     = "quant-edai"
}

variable "network_name" {
  description = "Existing VPC network name (quant-edai-vpc)"
  type        = string
}

variable "subnet_self_link" {
  description = "Self-link of existing primary subnet (quant-edai-subnet)"
  type        = string
}

variable "artifact_registry_repo_id" {
  description = "Existing Artifact Registry Docker repository ID"
  type        = string
  default     = "quant-edai"
}

variable "tf_state_bucket_name" {
  description = "GCS bucket storing Terraform remote state & releases/last-good-release.json"
  type        = string
}

variable "admin_cidr" {
  description = "Admin IPv4 CIDR (/32) allowed for SSH and Jenkins Web UI (never 0.0.0.0/0)"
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

variable "https_source_ranges" {
  description = "Source CIDRs allowed to reach HTTPS (443) Reverse Proxy; Caddy restricts Jenkins UI strictly to admin_cidr while allowing HMAC-verified /github-webhook/"
  type        = list(string)
  default     = ["0.0.0.0/0"]
}

variable "enable_http_acme_challenge" {
  description = "Open port 80 alongside 443 ONLY when using Let's Encrypt HTTP-01 ACME with a custom domain"
  type        = bool
  default     = false
}

variable "jenkins_server_tag" {
  description = "Network tag attached to Jenkins VM (matched by quant-edai-allow-jenkins-internal-cd)"
  type        = string
  default     = "quant-jenkins-server"
}

variable "machine_type" {
  description = "Jenkins VM machine type (e2-standard-4 = 4 vCPU, 16 GB RAM for quant-retrieval builds)"
  type        = string
  default     = "e2-standard-4"
}

variable "disk_type" {
  description = "Boot disk type for Jenkins VM"
  type        = string
  default     = "pd-balanced"
}

variable "disk_size_gb" {
  description = "Boot disk size in GB for Jenkins VM (100 GB recommended for Docker Buildx cache)"
  type        = number
  default     = 100

  validation {
    condition     = var.disk_size_gb >= 80 && var.disk_size_gb <= 200
    error_message = "disk_size_gb for Jenkins VM must be between 80 and 200 GB."
  }
}

variable "enable_disk_snapshot" {
  description = "Attach dedicated daily snapshot policy to Jenkins VM boot disk"
  type        = bool
  default     = true
}

variable "ssh_user" {
  description = "Linux username for SSH access to Jenkins VM"
  type        = string
}

variable "ssh_pub_key_path" {
  description = "Path to admin Ed25519 SSH public key"
  type        = string
  default     = "~/.ssh/id_ed25519.pub"
}
