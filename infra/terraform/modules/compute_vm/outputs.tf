output "instance_name" {
  description = "Name of the Compute Engine VM"
  value       = google_compute_instance.app_vm.name
}

output "vm_external_ip" {
  description = "Ephemeral external IPv4 address of the VM"
  value       = google_compute_instance.app_vm.network_interface[0].access_config[0].nat_ip
}

output "vm_internal_ip" {
  description = "Private VPC IPv4 address of the VM (used by GKE pods for Redis)"
  value       = google_compute_instance.app_vm.network_interface[0].network_ip
}

output "vm_zone" {
  description = "Zone where the VM is deployed"
  value       = google_compute_instance.app_vm.zone
}

output "service_account_email" {
  description = "Email of the dedicated VM Service Account"
  value       = google_service_account.vm_sa.email
}
