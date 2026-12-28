variable "project_id" {
  description = "GCP Project ID"
  type        = string
}

variable "region" {
  description = "GCP region"
  type        = string
}

variable "zone" {
  description = "GCP zone for Zonal GKE cluster (1st zonal cluster has free control plane)"
  type        = string
}

variable "name_prefix" {
  description = "Prefix for GKE cluster and Service Account names"
  type        = string
}

variable "env" {
  description = "Environment label"
  type        = string
  default     = "prod"
}

variable "admin_cidr" {
  description = "Admin IPv4 CIDR allowed to reach GKE Kubernetes API control plane"
  type        = string
}

variable "extra_authorized_cidrs" {
  description = "Additional IPv4 CIDRs (e.g. Jenkins CI/CD VM static IP /32) allowed to reach GKE Kubernetes API"
  type = list(object({
    cidr_block   = string
    display_name = string
  }))
  default = []

  validation {
    condition = alltrue([
      for item in var.extra_authorized_cidrs :
      can(cidrhost(item.cidr_block, 0)) && item.cidr_block != "0.0.0.0/0" && tonumber(split("/", item.cidr_block)[1]) >= 24
    ])
    error_message = "extra_authorized_cidrs entries must be valid IPv4 CIDRs with prefix length >= 24 and must never include 0.0.0.0/0."
  }
}

variable "release_channel" {
  description = "GKE release channel (RAPID, REGULAR, STABLE)"
  type        = string
  default     = "REGULAR"
}

variable "deletion_protection" {
  description = "Enable GKE deletion protection (false for coursework teardown, true for strict production)"
  type        = bool
  default     = false
}

variable "network_self_link" {
  description = "Self-link of the custom VPC network"
  type        = string
}

variable "subnet_self_link" {
  description = "Self-link of the custom VPC subnetwork"
  type        = string
}

variable "pods_range_name" {
  description = "Secondary IP range name for GKE pods"
  type        = string
}

variable "services_range_name" {
  description = "Secondary IP range name for GKE services"
  type        = string
}

variable "artifact_registry_repo_id" {
  description = "Artifact Registry repository ID to grant reader access to GKE nodes"
  type        = string
}

variable "node_machine_type" {
  description = "Machine type for GKE worker nodes"
  type        = string
  default     = "e2-medium"
}

variable "node_disk_size_gb" {
  description = "Disk size in GB per GKE node (30 GB avoids default 100 GB cost/quota)"
  type        = number
  default     = 30
}

variable "spot_nodes" {
  description = "Use Spot VMs for GKE worker nodes (set false when running persistent gateways in Batch B)"
  type        = bool
  default     = true
}

variable "initial_node_count" {
  description = "Initial node count when creating the node pool"
  type        = number
  default     = 1
}

variable "min_node_count" {
  description = "Minimum node count for cluster autoscaler (set >= 1 for persistent gateways in Batch B)"
  type        = number
  default     = 0
}

variable "max_node_count" {
  description = "Maximum node count for cluster autoscaler"
  type        = number
  default     = 2
}

variable "enable_dataplane_v2" {
  description = "Enable GKE Dataplane V2 (ADVANCED_DATAPATH) for native Kubernetes NetworkPolicy enforcement (requires cluster recreate)"
  type        = bool
  default     = false
}

variable "lakehouse_bucket_name" {
  description = "Optional GCS Lakehouse bucket name to grant least-privilege roles/storage.objectViewer to GKE nodes for Qdrant seeding"
  type        = string
  default     = ""
}
