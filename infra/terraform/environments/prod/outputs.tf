output "project_id" {
  description = "GCP Project ID"
  value       = var.project_id
}

output "vpc_name" {
  description = "Custom VPC network name"
  value       = module.network.network_name
}

output "subnet_name" {
  description = "Primary subnetwork name"
  value       = module.network.subnet_name
}

output "vm_external_ip" {
  description = "External IPv4 address of the Quant EDAI Compute Engine VM"
  value       = module.compute_vm.vm_external_ip
}

output "vm_internal_ip" {
  description = "Private VPC IPv4 address of the VM (used by GKE pods for Redis)"
  value       = module.compute_vm.vm_internal_ip
}

output "ssh_user" {
  description = "SSH username configured on the Compute Engine VM"
  value       = var.ssh_user
}

output "admin_cidr" {
  description = "Admin IPv4 CIDR allowed to SSH, Feature API :8000 fallback, and GKE API"
  value       = var.admin_cidr
}

output "vm_service_account" {
  description = "Dedicated least-privilege Service Account attached to the VM"
  value       = module.compute_vm.service_account_email
}

output "lakehouse_bucket" {
  description = "GCS Lakehouse bucket name (Gold Parquet cloud source of truth)"
  value       = module.storage.bucket_name
}

output "artifact_repo_url" {
  description = "Artifact Registry Docker repository URL for push/pull"
  value       = module.artifact_registry.repository_url
}

output "gke_cluster_name" {
  description = "GKE Zonal cluster name (null when enable_gke = false)"
  value       = var.enable_gke ? module.gke[0].cluster_name : null
}

output "gke_cluster_zone" {
  description = "GKE Zonal cluster location (null when enable_gke = false)"
  value       = var.enable_gke ? module.gke[0].cluster_location : null
}

output "gke_get_credentials_cmd" {
  description = "Command to configure kubectl for the GKE cluster (null when enable_gke = false)"
  value       = var.enable_gke ? module.gke[0].get_credentials_cmd : null
}
