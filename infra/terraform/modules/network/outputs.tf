output "network_id" {
  description = "ID of the custom VPC network"
  value       = google_compute_network.vpc.id
}

output "network_name" {
  description = "Name of the custom VPC network"
  value       = google_compute_network.vpc.name
}

output "network_self_link" {
  description = "Self-link of the custom VPC network"
  value       = google_compute_network.vpc.self_link
}

output "subnet_id" {
  description = "ID of the primary subnetwork"
  value       = google_compute_subnetwork.primary.id
}

output "subnet_name" {
  description = "Name of the primary subnetwork"
  value       = google_compute_subnetwork.primary.name
}

output "subnet_self_link" {
  description = "Self-link of the primary subnetwork"
  value       = google_compute_subnetwork.primary.self_link
}

output "subnet_cidr" {
  description = "Primary CIDR of the subnetwork"
  value       = var.subnet_cidr
}

output "pods_range_name" {
  description = "Secondary range name for GKE pods"
  value       = var.pods_range_name
}

output "pods_cidr" {
  description = "Secondary CIDR for GKE pods"
  value       = var.pods_cidr
}

output "services_range_name" {
  description = "Secondary range name for GKE services"
  value       = var.services_range_name
}
