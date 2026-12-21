output "cluster_name" {
  description = "Name of the GKE Zonal cluster"
  value       = google_container_cluster.primary.name
}

output "cluster_location" {
  description = "Zone of the GKE cluster"
  value       = google_container_cluster.primary.location
}

output "cluster_endpoint" {
  description = "Kubernetes API server endpoint"
  value       = google_container_cluster.primary.endpoint
}

output "service_account_email" {
  description = "Email of the dedicated GKE node Service Account"
  value       = google_service_account.gke_sa.email
}

output "get_credentials_cmd" {
  description = "gcloud command to configure kubectl context for this GKE cluster"
  value       = "gcloud container clusters get-credentials ${google_container_cluster.primary.name} --zone ${google_container_cluster.primary.location} --project ${var.project_id}"
}
