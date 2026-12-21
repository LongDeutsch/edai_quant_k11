variable "project_id" {
  description = "GCP Project ID"
  type        = string
}

variable "region" {
  description = "GCP region for the GCS bucket"
  type        = string
}

variable "bucket_name" {
  description = "Globally unique GCS bucket name for lakehouse Gold Parquet and artifacts"
  type        = string
}

variable "env" {
  description = "Environment label (e.g. prod, staging)"
  type        = string
  default     = "prod"
}

variable "force_destroy" {
  description = "Allow terraform destroy to delete non-empty bucket (true for coursework teardown, false for strict production)"
  type        = bool
  default     = true
}

variable "versioning_enabled" {
  description = "Enable object versioning on the lakehouse bucket to protect Gold Parquet"
  type        = bool
  default     = true
}

variable "noncurrent_lifecycle_days" {
  description = "Auto-delete ARCHIVED (noncurrent) object versions older than this many days (live objects are never auto-deleted)"
  type        = number
  default     = 30
}
