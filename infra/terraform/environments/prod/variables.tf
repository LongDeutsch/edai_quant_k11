variable "project_id" {
  description = "GCP Project ID (e.g. from `gcloud config get-value project`)"
  type        = string

  validation {
    condition     = length(trimspace(var.project_id)) > 0 && var.project_id != "your-gcp-project-id"
    error_message = "project_id must be set to your real GCP Project ID."
  }
}

variable "region" {
  description = "GCP region (Singapore recommended for Vietnam latency)"
  type        = string
  default     = "asia-southeast1"
}

variable "zone" {
  description = "GCP zone for Compute Engine VM and Zonal GKE cluster (must belong to var.region)"
  type        = string
  default     = "asia-southeast1-b"

  validation {
    condition     = can(regex("^[a-z]+-[a-z]+[0-9]+-[a-z]$", var.zone))
    error_message = "zone must be a valid GCP zone (e.g. asia-southeast1-b)."
  }
}

variable "env" {
  description = "Environment name used for labels and resource prefixes"
  type        = string
  default     = "prod"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.env)
    error_message = "env must be one of: dev, staging, prod."
  }
}

variable "name_prefix" {
  description = "Resource naming prefix"
  type        = string
  default     = "quant-edai"
}

variable "admin_cidr" {
  description = "Your public IPv4 CIDR allowed to SSH (port 22) and access GKE API, e.g. 203.0.113.10/32. Never 0.0.0.0/0."
  type        = string

  validation {
    condition = (
      can(cidrhost(var.admin_cidr, 0))
      && var.admin_cidr != "0.0.0.0/0"
      && tonumber(split("/", var.admin_cidr)[1]) >= 24
    )
    error_message = "admin_cidr must be a valid IPv4 CIDR with prefix length >= 24 (prefer /32) and cannot be 0.0.0.0/0."
  }
}

variable "app_allowed_cidrs" {
  description = "IPv4 CIDRs allowed to reach FastAPI Feature Fetch API (port 8000). When empty, falls back to [var.admin_cidr] (never 0.0.0.0/0)."
  type        = list(string)
  default     = []

  validation {
    condition = alltrue([
      for cidr in var.app_allowed_cidrs :
      can(cidrhost(cidr, 0)) && cidr != "0.0.0.0/0" && tonumber(split("/", cidr)[1]) >= 24
    ])
    error_message = "app_allowed_cidrs entries must be valid IPv4 CIDRs with prefix length >= 24 and must never include 0.0.0.0/0."
  }
}

variable "ssh_user" {
  description = "Linux username for Ansible SSH access (must match ansible_user)"
  type        = string

  validation {
    condition     = can(regex("^[a-z_][a-z0-9_-]{0,31}$", var.ssh_user))
    error_message = "ssh_user must be a valid lowercase Linux username."
  }
}

variable "ssh_pub_key_path" {
  description = "Path to Ed25519 SSH public key"
  type        = string
  default     = "~/.ssh/id_ed25519.pub"
}

variable "extra_ssh_pub_key_paths" {
  description = "Optional additional SSH public key paths (e.g. Jenkins Ansible Ed25519 key)"
  type        = list(string)
  default     = []
}

variable "jenkins_cidr" {
  description = "Optional static IPv4 CIDR (/32) of the Jenkins CI/CD VM allowed to access GKE API alongside admin_cidr"
  type        = string
  default     = ""

  validation {
    condition = (
      length(trimspace(var.jenkins_cidr)) == 0
      || (
        can(cidrhost(var.jenkins_cidr, 0))
        && var.jenkins_cidr != "0.0.0.0/0"
        && tonumber(split("/", var.jenkins_cidr)[1]) >= 24
      )
    )
    error_message = "jenkins_cidr must be empty or a valid IPv4 CIDR with prefix length >= 24 (never 0.0.0.0/0)."
  }
}

variable "vm_machine_type" {
  description = "Compute Engine machine type for quant_edai VM (e2-standard-2 = 2 vCPU, 8 GB RAM)"
  type        = string
  default     = "e2-standard-2"
}

variable "vm_disk_type" {
  description = "VM boot disk type (pd-balanced recommended for datastore IOPS)"
  type        = string
  default     = "pd-balanced"

  validation {
    condition     = contains(["pd-standard", "pd-balanced", "pd-ssd"], var.vm_disk_type)
    error_message = "vm_disk_type must be one of: pd-standard, pd-balanced, pd-ssd."
  }
}

variable "vm_disk_size_gb" {
  description = "VM boot disk size in GB"
  type        = number
  default     = 40

  validation {
    condition     = var.vm_disk_size_gb >= 30 && var.vm_disk_size_gb <= 100
    error_message = "vm_disk_size_gb must be between 30 and 100 GB."
  }
}

variable "spot_vm" {
  description = "Run Compute Engine VM as Spot VM (false = Standard VM for production/demo stability; true = ~65% cheaper for short labs)"
  type        = bool
  default     = false
}

variable "enable_disk_snapshot" {
  description = "Create and attach a daily snapshot schedule policy to the VM boot disk"
  type        = bool
  default     = true
}

variable "lakehouse_bucket_name" {
  description = "Optional override for GCS Lakehouse bucket name (defaults to <project_id>-quant-lakehouse)"
  type        = string
  default     = ""
}

variable "lakehouse_versioning_enabled" {
  description = "Enable GCS object versioning on the lakehouse bucket"
  type        = bool
  default     = true
}

variable "lakehouse_force_destroy" {
  description = "Allow terraform destroy to delete non-empty lakehouse bucket (true for coursework teardown, false for strict production)"
  type        = bool
  default     = true
}

variable "artifact_registry_repo_id" {
  description = "Artifact Registry Docker repository ID"
  type        = string
  default     = "quant-edai"
}

variable "enable_gke" {
  description = "Toggle Zonal GKE cluster creation (default false to save budget when testing VM + Ansible)"
  type        = bool
  default     = false
}

variable "gke_release_channel" {
  description = "GKE release channel (RAPID, REGULAR, STABLE)"
  type        = string
  default     = "REGULAR"
}

variable "gke_deletion_protection" {
  description = "Enable GKE deletion protection (false for coursework teardown, true for strict production)"
  type        = bool
  default     = false
}

variable "gke_node_machine_type" {
  description = "GKE worker node machine type"
  type        = string
  default     = "e2-medium"
}

variable "gke_node_disk_size_gb" {
  description = "Disk size in GB per GKE node (30 GB avoids default 100 GB cost)"
  type        = number
  default     = 30

  validation {
    condition     = var.gke_node_disk_size_gb >= 20 && var.gke_node_disk_size_gb <= 60
    error_message = "gke_node_disk_size_gb must be between 20 and 60 GB."
  }
}

variable "gke_min_nodes" {
  description = "GKE autoscaler min_node_count (set >= 1 when running persistent gateways in Batch B)"
  type        = number
  default     = 0
}

variable "gke_max_nodes" {
  description = "GKE autoscaler max_node_count"
  type        = number
  default     = 2

  validation {
    condition     = var.gke_max_nodes >= 1 && var.gke_max_nodes <= 3
    error_message = "gke_max_nodes must be between 1 and 3 to stay within the $200 trial budget."
  }
}

variable "gke_spot_nodes" {
  description = "Use Spot VMs for GKE worker nodes (set false when running persistent gateways in Batch B)"
  type        = bool
  default     = true
}

variable "gke_enable_dataplane_v2" {
  description = "Enable GKE Dataplane V2 (ADVANCED_DATAPATH) for native NetworkPolicy enforcement on Cloud-C (Stage 3+)"
  type        = bool
  default     = false
}
