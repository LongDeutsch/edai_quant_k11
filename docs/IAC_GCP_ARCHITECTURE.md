# Infrastructure as Code (IaC) on Google Cloud Platform (`quant_edai`)

Production-structured, budget-disciplined (**GCP Free Trial ≤ \$200**) Infrastructure as Code architecture combining **Terraform** (cloud provisioning) and **Ansible** (VM configuration & application deployment) with strict **Separation of Concerns**.

---

## 1. Architecture Overview

```mermaid
flowchart LR
  subgraph Local["Local Workstation / CI"]
    TF["Terraform CLI\n(5 Modules + GCS Remote State)"]
    ANS["Ansible CLI (outside .venv)\n(3 Idempotent Roles + Vault)"]
    DK["Docker Buildx\n(--platform linux/amd64)\nDockerfile.serving"]
  end

  subgraph GCP["Google Cloud Platform (asia-southeast1)"]
    AR["Artifact Registry\n(Docker Repo, Keep 5)"]
    GCS["GCS Buckets\n(TF State + Lakehouse Gold Parquet)"]
    subgraph VPC["Custom VPC + Strict Firewall"]
      VM["Compute Engine Spot VM (e2-standard-2)\nKafka, Postgres, ClickHouse (127.0.0.1)\nRedis (AOF + requirepass, Private IP :6379)\nFastAPI Feature API (:8000)"]
      GKE["GKE Zonal VPC-Native Cluster\n(enable_gke=true, Spot e2-medium, 30GB)\nPod: quant-feature-fetch-api (ClusterIP)"]
    end
  end

  TF -->|"Provision"| VPC
  TF -->|"Provision"| AR
  TF -->|"State & Provision"| GCS
  DK -->|"docker push"| AR
  ANS -->|"SSH (admin_cidr/32)\nGCP Dynamic Inventory"| VM
  GCS -->|"VM SA: gcloud storage cp\nfeast_manager materialize"| VM
  VM -->|"SA artifactregistry.reader\ndocker pull"| AR
  GKE -->|"kubectl apply\ndocker pull"| AR
  GKE -->|"VPC Internal Firewall (:6379)\nPod CIDR -> VM Private IP (REDIS_URL)"| VM
```

### Core Design Principles
- **Terraform = Cloud Provisioning:** Owns the entire lifecycle of GCP resources (`VPC`, `Subnet`, `Firewall`, `GCS`, `Artifact Registry`, `Service Accounts`, `Compute Engine VM`, `GKE Zonal Cluster`) with GCS Remote State (`versioning` + state locking).
- **Ansible = In-VM Configuration & Deployment:** Connects via SSH using **GCP Dynamic Inventory** (`google.cloud.gcp_compute` filtering `labels.managed_by == 'ansible'` & `labels.project == 'quant-edai'`) and configures the VM through 3 idempotent roles (`changed=0` on repeat runs). Never SSHs into managed GKE nodes.
- **Zero Mocks & Real Cloud Data Flow:** Dedicated multi-stage [`infra/docker/Dockerfile.serving`](../infra/docker/Dockerfile.serving) runs `quant_edai.serving.api_feature_fetch` as non-root `appuser` (UID `10001`), pulling real Gold Parquet features from GCS Lakehouse into password-protected Redis (`--appendonly yes --requirepass`).

---

## 2. Terraform Modular Design (`infra/terraform/`)

| Module | Location | Key Resources & Production Guardrails |
| :--- | :--- | :--- |
| **`network`** | `infra/terraform/modules/network/` | Custom VPC, VPC-native Subnet with explicit `secondary_ip_range` (`gke-pods-range`, `gke-services-range`), strict Firewall: SSH (`22`) locked to `var.admin_cidr/32` (validation rejects `0.0.0.0/0`), FastAPI (`8000`) on `quant-app-server`, Redis (`6379`) **internal-only** for Primary Subnet CIDR + GKE Pod CIDR |
| **`storage`** | `infra/terraform/modules/storage/` | GCS Lakehouse bucket with `uniform_bucket_level_access`, `public_access_prevention = "enforced"`, 30-day lifecycle auto-delete |
| **`artifact_registry`** | `infra/terraform/modules/artifact_registry/` | Docker registry with cleanup policy retaining at most 5 recent image versions and deleting untagged images after 7 days |
| **`compute_vm`** | `infra/terraform/modules/compute_vm/` | Dedicated least-privilege SA (`artifactregistry.reader` scoped to repo, `storage.objectAdmin` scoped to lakehouse bucket, Cloud Logging/Monitoring writers), Ubuntu 22.04 `e2-standard-2` Spot VM (30 GB disk), `labels = { managed_by = "ansible", project = "quant-edai" }` |
| **`gke`** | `infra/terraform/modules/gke/` | Toggleable via `enable_gke` (`count = var.enable_gke ? 1 : 0`, default `false`). Dedicated GKE SA, Zonal VPC-native cluster (free control plane), Spot autoscaling node pool (`e2-medium`, `disk_size_gb = 30`, `min = 0`, `max = 2`, `deletion_protection = false`) |

Composition entrypoint: [`infra/terraform/environments/prod/`](../infra/terraform/environments/prod/main.tf) with GCS Remote State template ([`backend.tf.example`](../infra/terraform/environments/prod/backend.tf.example)).

---

## 3. Ansible Roles & Serving Stack (`infra/ansible/`)

| Role | Location | Responsibilities & Idempotency Guarantees |
| :--- | :--- | :--- |
| **`common_hardening`** | `infra/ansible/roles/common_hardening/` | `apt` (`cache_valid_time: 3600`), 2 GB `/swapfile` (`creates: /swapfile` + `swapon --show` guard), `sysctl` (`vm.overcommit_memory=1`, `vm.swappiness=10`), baseline UFW |
| **`docker_install`** | `infra/ansible/roles/docker_install/` | Docker CE + Compose v2 plugin, `/etc/docker/daemon.json` log rotation (`10m × 3`), Artifact Registry auth via VM Service Account (`gcloud auth configure-docker`) |
| **`quant_stack_deploy`** | `infra/ansible/roles/quant_stack_deploy/` | Renders `.env` (`0600`, `no_log: true`) from Ansible Vault (`POSTGRES_PASSWORD`, `CLICKHOUSE_PASSWORD`, `REDIS_PASSWORD`) and `docker-compose.vm.yml`; binds Postgres/ClickHouse/Kafka to `127.0.0.1`; runs Redis with `--appendonly yes --requirepass` + `REDISCLI_AUTH` healthcheck bound to `127.0.0.1` & `ansible_default_ipv4.address`; deploys via `community.docker.docker_compose_v2`; runs `kafka-init` (`profiles: [init]`) only when topics are missing; downloads Gold Parquet via `gcloud storage cp` (VM SA) and materializes into Redis only when `DBSIZE == 0` (or `force_bootstrap=true`); verifies `/health` (`200`) & `/v1/features/AAPL` (`200`) |

---

## 4. Budget Discipline (GCP Free Trial ≤ \$200)

| Resource | Configuration | Est. Cost (20h across 5 demo sessions) |
| :--- | :--- | :---: |
| Custom VPC + Subnet + Firewall | 1 VPC, 1 subnet, strict tag rules | \$0.00 |
| GCS Buckets (TF State + Lakehouse) | Standard, `asia-southeast1`, 30d lifecycle | < \$0.10 |
| Artifact Registry | 1 Docker repo, keep-5 cleanup policy | < \$0.20 |
| Compute Engine VM | `e2-standard-2` Spot (2 vCPU, 8 GB RAM, 30 GB disk) | \$0.50 – \$1.50 |
| GKE Standard Cluster (Zonal) | 1st Zonal control plane (\$0), Spot `e2-medium` (0–2 nodes, 30 GB disk, no Cloud NAT) | \$0.50 – \$2.00 |
| Ephemeral External IP & Egress | Active only during demo window | < \$0.50 |
| **Total Estimated Spend (20h)** | **Protected by `make iac-destroy` + `make iac-cleanup-check`** | **~\$1.50 – \$4.30** |

---

## 5. Operations & Verification Commands

Full step-by-step runbook (Phases 0–5): [`infra/README.md`](../infra/README.md).

```bash
# Offline quality & security gates ($0 cost)
make tf-validate              # Terraform fmt + init -backend=false + validate
make ansible-lint             # Ansible syntax-check on site.yml & healthcheck.yml
make iac-check                # Full offline gate (Terraform + Ansible + Gitleaks --staged + Batch B)

# Live GCP provisioning, deployment & verification
source infra/iac/00-env.sh
make iac-init && make iac-plan && make iac-apply
make iac-push-image && make iac-seed-gcs
make iac-inventory
make iac-deploy               # Run 1: installs & bootstraps GCS -> Redis
make iac-deploy               # Run 2: verifies idempotency (changed=0, failed=0)
make iac-verify               # Verifies containers, /health (200) & /v1/features/AAPL (200)

# Optional GKE Zonal demo (connects GKE Pod -> Custom VPC :6379 -> VM Redis)
terraform -chdir=infra/terraform/environments/prod apply -var="enable_gke=true"
bash infra/iac/deploy-gke-demo.sh

# Collect evidence & immediately tear down billable resources
bash infra/iac/collect-phase5-evidence.sh --live
make iac-teardown-ingress     # no-op nếu Batch B chưa deploy Ingress
make iac-destroy
make iac-cleanup-check
```

---

## 6. Evidence Artifacts

- `evidence/iac/phase5_offline_check.log` — Offline `make iac-check` (`tf-validate` + `ansible-lint` + `Gitleaks --staged`)
- `evidence/iac/phase5_evidence_summary.json` — Structured verification summary
- `evidence/iac/terraform_state_list.txt` & `terraform_outputs.json` — Live Terraform state & outputs *(generated in `--live` mode)*
- `evidence/iac/ansible_idempotency_run.log` — Ansible 2nd-run `changed=0` proof *(generated in `--live` mode)*
- `evidence/iac/vm_live_verify.json` — Live VM `/health` & `/v1/features/AAPL` responses *(generated in `--live` mode)*
- `evidence/iac/gke_live_verify.txt` — Live GKE cluster, nodes, `1/1 Ready` pod & ClusterIP service *(generated in `--live` mode with `enable_gke=true`)*

---

## 7. Batch B Extension: Cloud LLM Gateway (`AgentGateway` → OpenAI) & Chatbot UI on GKE

- **Independent Cloud UI (`src/quant_edai/serving/dashboard/chatbot_app.py` + `infra/docker/Dockerfile.dashboard`):** Runs exclusively via HTTP against `AgentGateway` (`agentgateway.quant-system.svc.cluster.local:3000/v1`) and `Feature Fetch API` (`quant-feature-fetch-api.kserve-inference.svc.cluster.local:8000`) with zero `localhost` database dependencies and zero access to `OPENAI_API_KEY`.
- **AgentGateway v1.7.0 (`infra/k8s/gke/agentgateway_gke.yaml`):** Sole pod holding `OPENAI_API_KEY` (`LLM_UPSTREAM_API_KEY` via K8s Secret), routes `gpt-4o-mini` (`LLM_ROUTE_NAME` / `LLM_UPSTREAM_MODEL`), locks Admin UI (`:15001`) to `127.0.0.1`, and uses `replicas: 1` + `strategy: Recreate` for SQLite safety.
- **NGINX Ingress (`infra/k8s/gke/ingress_chatbot_gke.yaml`):** Self-Signed TLS (`quant.<LB_IP>.sslip.io`) by default on 1 Non-Spot `e2-medium` node (4 GB RAM, `gke_spot_nodes=false`, `gke_min_nodes=1`), Basic Auth, `limit-rps=30` (burst x3), HTTP 429 from Helm `limit-req-status-code="429"`, and WebSocket 180s timeout. Always run `make iac-teardown-ingress` before `make iac-destroy`. Set OpenAI spend limit **\$2** before demo (outside GCP Free Trial \$200).

