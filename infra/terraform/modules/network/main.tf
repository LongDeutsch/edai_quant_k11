# ==============================================================================
# Module: network — Custom VPC, VPC-Native Subnet & Strict Firewall Rules
# ==============================================================================
# Batch A Hardening:
#   - Broad 0-65535 internal VPC rule REMOVED
#   - SSH (22) restricted to var.admin_cidr (/32) for app & LLM VM tags
#   - FastAPI (8000) restricted to non-empty var.app_allowed_cidrs (defaults to admin_cidr)
#   - Internal ports opened strictly by target_tags: Redis (6379), Ollama (11434), ICMP
# ==============================================================================

resource "google_compute_network" "vpc" {
  name                    = "${var.name_prefix}-vpc"
  project                 = var.project_id
  auto_create_subnetworks = false
}

resource "google_compute_subnetwork" "primary" {
  name                     = "${var.name_prefix}-subnet"
  project                  = var.project_id
  region                   = var.region
  network                  = google_compute_network.vpc.id
  ip_cidr_range            = var.subnet_cidr
  private_ip_google_access = true

  secondary_ip_range {
    range_name    = var.pods_range_name
    ip_cidr_range = var.pods_cidr
  }

  secondary_ip_range {
    range_name    = var.services_range_name
    ip_cidr_range = var.services_cidr
  }
}

# 1. SSH (22): Strictly restricted to var.admin_cidr (/32), targeting app & LLM VMs
resource "google_compute_firewall" "allow_ssh" {
  name        = "${var.name_prefix}-allow-ssh"
  project     = var.project_id
  network     = google_compute_network.vpc.name
  description = "Allow SSH exclusively from admin CIDR to tagged quant-edai VMs"

  allow {
    protocol = "tcp"
    ports    = ["22"]
  }

  source_ranges = [var.admin_cidr]
  target_tags   = [var.app_server_tag, var.llm_server_tag]
}

# 2. FastAPI Feature Fetch API (8000): Strictly restricted to var.app_allowed_cidrs
resource "google_compute_firewall" "allow_fastapi" {
  name        = "${var.name_prefix}-allow-fastapi-8000"
  project     = var.project_id
  network     = google_compute_network.vpc.name
  description = "Allow HTTP traffic on port 8000 for FastAPI Feature Fetch API from allowed CIDRs"

  allow {
    protocol = "tcp"
    ports    = ["8000"]
  }

  source_ranges = var.app_allowed_cidrs
  target_tags   = [var.app_server_tag]
}

# 3. Internal Redis (6379): Accessible ONLY from Primary Subnet CIDR + GKE Pod CIDR
resource "google_compute_firewall" "allow_internal_redis" {
  name        = "${var.name_prefix}-allow-internal-redis-6379"
  project     = var.project_id
  network     = google_compute_network.vpc.name
  description = "Allow internal VPC and GKE Pod traffic to Redis (6379) on app VM"

  allow {
    protocol = "tcp"
    ports    = ["6379"]
  }

  source_ranges = [var.subnet_cidr, var.pods_cidr]
  target_tags   = [var.app_server_tag]
}

# 4. Internal Ollama (11434): Ready for Batch B LLM VM (strictly internal VPC + GKE Pods)
resource "google_compute_firewall" "allow_internal_ollama" {
  name        = "${var.name_prefix}-allow-internal-ollama-11434"
  project     = var.project_id
  network     = google_compute_network.vpc.name
  description = "Allow internal VPC and GKE Pod traffic to Ollama (11434) on LLM VM"

  allow {
    protocol = "tcp"
    ports    = ["11434"]
  }

  source_ranges = [var.subnet_cidr, var.pods_cidr]
  target_tags   = [var.llm_server_tag]
}

# 5. Internal ICMP only (diagnostics within primary subnet & GKE pod range; NO 0-65535 rule)
resource "google_compute_firewall" "allow_internal_icmp" {
  name        = "${var.name_prefix}-allow-internal-icmp"
  project     = var.project_id
  network     = google_compute_network.vpc.name
  description = "Allow internal ICMP diagnostics within VPC subnet and GKE pod range"

  allow {
    protocol = "icmp"
  }

  source_ranges = [var.subnet_cidr, var.pods_cidr]
}

# 6. Internal Jenkins CI/CD -> Data VM SSH (22) & Feature API (8000) via VPC network tag
resource "google_compute_firewall" "allow_jenkins_internal_cd" {
  name        = "${var.name_prefix}-allow-jenkins-internal-cd"
  project     = var.project_id
  network     = google_compute_network.vpc.name
  description = "Allow internal VPC SSH (22) and Feature API (8000) from Jenkins CI/CD VM to app VMs"

  allow {
    protocol = "tcp"
    ports    = ["22", "8000"]
  }

  source_tags = [var.jenkins_server_tag]
  target_tags = [var.app_server_tag, var.llm_server_tag]
}
