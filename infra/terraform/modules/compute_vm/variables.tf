variable "project_id" {
  description = "GCP Project ID"
  type        = string
}

variable "region" {
  description = "GCP region"
  type        = string
}

variable "zone" {
  description = "GCP zone for the Compute Engine VM"
  type        = string
}

variable "name_prefix" {
  description = "Prefix for VM and Service Account names"
  type        = string
}

variable "env" {
  description = "Environment label"
  type        = string
  default     = "prod"
}

variable "machine_type" {
  description = "Compute Engine machine type (e2-standard-2 = 2 vCPU, 8 GB RAM)"
  type        = string
  default     = "e2-standard-2"
}

variable "disk_type" {
  description = "Boot disk type (pd-balanced recommended for datastores IOPS)"
  type        = string
  default     = "pd-balanced"
}

variable "disk_size_gb" {
  description = "Boot disk size in GB"
  type        = number
  default     = 40
}

variable "spot_vm" {
  description = "Use Spot provisioning model (false = Standard VM for production stability; true = ~65% cheaper for short labs)"
  type        = bool
  default     = false
}

variable "enable_disk_snapshot" {
  description = "Create and attach a daily snapshot schedule policy to the VM disk"
  type        = bool
  default     = true
}

variable "subnet_self_link" {
  description = "Self-link of the custom VPC subnetwork"
  type        = string
}

variable "app_server_tag" {
  description = "Firewall target tag for the application VM"
  type        = string
  default     = "quant-app-server"
}

variable "ssh_user" {
  description = "Linux username for Ansible SSH access"
  type        = string
}

variable "ssh_pub_key_path" {
  description = "Path to SSH public key (Ed25519) attached to VM metadata"
  type        = string
  default     = "~/.ssh/id_ed25519.pub"
}

variable "extra_ssh_pub_key_paths" {
  description = "Optional additional SSH public key paths (e.g. Jenkins Ansible Ed25519 key) attached to VM metadata"
  type        = list(string)
  default     = []
}

variable "artifact_registry_repo_id" {
  description = "Artifact Registry repository ID to grant reader access"
  type        = string
}

variable "lakehouse_bucket_name" {
  description = "GCS lakehouse bucket name to grant read-only viewer access"
  type        = string
}
