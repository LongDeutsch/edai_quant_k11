variable "project_id" {
  description = "GCP Project ID"
  type        = string
}

variable "region" {
  description = "GCP region for Artifact Registry"
  type        = string
}

variable "repository_id" {
  description = "Artifact Registry repository ID"
  type        = string
  default     = "quant-edai"
}

variable "env" {
  description = "Environment label"
  type        = string
  default     = "prod"
}

variable "keep_count" {
  description = "Maximum number of recent image versions to retain"
  type        = number
  default     = 5
}
