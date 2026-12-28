output "jenkins_vm_name" {
  description = "Name of the dedicated Jenkins CI/CD Compute Engine VM"
  value       = google_compute_instance.jenkins_vm.name
}

output "jenkins_external_ip" {
  description = "Static External IPv4 of Jenkins VM (use for GitHub webhook & GKE jenkins_cidr)"
  value       = google_compute_address.jenkins_static_ip.address
}

output "jenkins_cidr" {
  description = "Jenkins static public IP in /32 CIDR notation (pass to environments/prod var.jenkins_cidr)"
  value       = "${google_compute_address.jenkins_static_ip.address}/32"
}

output "jenkins_internal_ip" {
  description = "Private VPC IPv4 of Jenkins VM (add to Data VM UFW quant_allowed_cidrs)"
  value       = google_compute_instance.jenkins_vm.network_interface[0].network_ip
}

output "jenkins_internal_cidr" {
  description = "Jenkins private VPC IP in /32 CIDR notation"
  value       = "${google_compute_instance.jenkins_vm.network_interface[0].network_ip}/32"
}

output "jenkins_cd_service_account" {
  description = "Least-privilege Service Account attached to Jenkins VM"
  value       = google_service_account.jenkins_cd_sa.email
}

output "terraform_infra_service_account" {
  description = "Privileged Service Account impersonated ONLY by Jenkinsfile.infra"
  value       = google_service_account.terraform_infra_sa.email
}
