output "jenkins_vm_name" {
  value = module.jenkins_vm.jenkins_vm_name
}

output "jenkins_external_ip" {
  value = module.jenkins_vm.jenkins_external_ip
}

output "jenkins_cidr" {
  value = module.jenkins_vm.jenkins_cidr
}

output "jenkins_internal_ip" {
  value = module.jenkins_vm.jenkins_internal_ip
}

output "jenkins_internal_cidr" {
  value = module.jenkins_vm.jenkins_internal_cidr
}

output "jenkins_cd_service_account" {
  value = module.jenkins_vm.jenkins_cd_service_account
}

output "terraform_infra_service_account" {
  value = module.jenkins_vm.terraform_infra_service_account
}
