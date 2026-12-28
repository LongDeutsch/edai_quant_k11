variable "project_id" {
  description = "GCP Project ID"
  type        = string
}

variable "region" {
  description = "GCP region for the subnet"
  type        = string
}

variable "name_prefix" {
  description = "Prefix for VPC, subnet, and firewall resource names"
  type        = string
}

variable "subnet_cidr" {
  description = "Primary IPv4 CIDR block for the subnet"
  type        = string
  default     = "10.10.0.0/20"
}

variable "pods_range_name" {
  description = "Secondary IP range name for GKE VPC-native pods"
  type        = string
  default     = "gke-pods-range"
}

variable "pods_cidr" {
  description = "Secondary IPv4 CIDR block for GKE VPC-native pods"
  type        = string
  default     = "10.20.0.0/16"
}

variable "services_range_name" {
  description = "Secondary IP range name for GKE VPC-native services"
  type        = string
  default     = "gke-services-range"
}

variable "services_cidr" {
  description = "Secondary IPv4 CIDR block for GKE VPC-native services"
  type        = string
  default     = "10.30.0.0/20"
}

variable "admin_cidr" {
  description = "Admin IPv4 CIDR allowed to SSH (port 22), e.g. 203.0.113.10/32"
  type        = string
}

variable "app_allowed_cidrs" {
  description = "Non-empty list of IPv4 CIDRs allowed to access FastAPI Feature Fetch API (port 8000)"
  type        = list(string)

  validation {
    condition     = length(var.app_allowed_cidrs) > 0
    error_message = "app_allowed_cidrs passed to module.network must not be empty (compute fallback [admin_cidr] before calling module)."
  }

  validation {
    condition = alltrue([
      for cidr in var.app_allowed_cidrs :
      can(cidrhost(cidr, 0)) && cidr != "0.0.0.0/0" && tonumber(split("/", cidr)[1]) >= 24
    ])
    error_message = "app_allowed_cidrs entries must be valid IPv4 CIDRs with prefix length >= 24 and must never include 0.0.0.0/0."
  }
}

variable "app_server_tag" {
  description = "Network tag attached to the Compute Engine application VM"
  type        = string
  default     = "quant-app-server"
}

variable "llm_server_tag" {
  description = "Network tag attached to the Compute Engine LLM serving VM (Batch B)"
  type        = string
  default     = "quant-llm-server"
}

variable "jenkins_server_tag" {
  description = "Network tag attached to the dedicated Jenkins CI/CD VM inside the VPC"
  type        = string
  default     = "quant-jenkins-server"
}
