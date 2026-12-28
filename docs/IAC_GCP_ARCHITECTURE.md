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
    subgraph VPC["Custom VPC + Strict Firewall + Dataplane V2"]
      VM["Compute Engine Standard VM (e2-standard-2, pd-balanced 40 GB + Daily Snapshot)\nKafka, Postgres, ClickHouse (127.0.0.1)\nRedis (redis.conf 0600, Private IP :6379)\nFastAPI Feature API (:8000, X-API-Key + /metrics)"]
      GKE["GKE Zonal VPC-Native Cluster (Non-Spot, Cloud-A/B/C Profiles)\nCloud-C: e2-standard-4, 60 GB disk, Dataplane V2 (ADVANCED_DATAPATH)\nWorkloads: Feature API, AgentGateway (LLM/MCP/A2A/AB), MCP Helm, Qdrant (733 pts),\nkagent v0.7.2 (3+1 Agents + HPA), aregistry v0.5.0, HashiCorp Vault, Observability + 6-UI NGINX"]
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
- **Zero Mocks & Real Cloud Data Flow:** Dedicated multi-stage [`infra/docker/Dockerfile.serving`](../infra/docker/Dockerfile.serving) runs `quant_edai.serving.api_feature_fetch` as non-root `appuser` (UID `10001`) with `X-API-Key` auth and Prometheus `/metrics` (exempt from API key, protected by Dataplane V2 NetworkPolicy), pulling real Gold Parquet features from GCS Lakehouse into password-protected Redis configured via `redis.conf` (`0600`, no `--requirepass` on CLI).

---

## 2. Terraform Modular Design (`infra/terraform/`)

| Module | Location | Key Resources & Production Guardrails |
| :--- | :--- | :--- |
| **`network`** | `infra/terraform/modules/network/` | Custom VPC, VPC-native Subnet with explicit `secondary_ip_range` (`gke-pods-range`, `gke-services-range`), strict tag-based Firewall (no broad `0-65535`): SSH (`22`) locked to `var.admin_cidr/32`, FastAPI (`8000`) locked to `effective_app_allowed_cidrs` (fallback `[var.admin_cidr]`, rejects `0.0.0.0/0`), Redis (`6379`) & Ollama (`11434`) **internal-only** |
| **`storage`** | `infra/terraform/modules/storage/` | GCS Lakehouse bucket with `versioning = true`, `uniform_bucket_level_access`, `public_access_prevention = "enforced"`, lifecycle cleanup restricted to `ARCHIVED` noncurrent versions |
| **`artifact_registry`** | `infra/terraform/modules/artifact_registry/` | Docker registry (`feature-api`, `chatbot-ui`, `mcp-features`, `quant-retrieval`, `quant-inference`) with keep-5 cleanup policy and immutable `<git-sha>` tags |
| **`compute_vm`** | `infra/terraform/modules/compute_vm/` | Dedicated least-privilege SA (`artifactregistry.reader`, `storage.objectViewer` scoped to lakehouse bucket, Cloud Logging/Monitoring writers), Ubuntu 22.04 `e2-standard-2` Standard VM (`spot_vm = false`), `pd-balanced` **40 GB** boot disk with attached daily snapshot policy |
| **`gke`** | `infra/terraform/modules/gke/` | Toggleable via `enable_gke`. Dedicated GKE SA (`artifactregistry.reader`, `storage.objectViewer`, Workload Identity binding `roles/iam.workloadIdentityUser` for `quant-system/qdrant-seed-sa`), Zonal VPC-native cluster (`release_channel = REGULAR`, `master_authorized_networks_config`, `datapath_provider = "ADVANCED_DATAPATH"` Dataplane V2 on Cloud-C), Non-Spot node pool supporting **Cloud-A** (`e2-medium`, 30 GB), **Cloud-B** (`e2-standard-2`, 60 GB), and **Cloud-C** (`e2-standard-4`, 60 GB) |

Composition entrypoint: [`infra/terraform/environments/prod/`](../infra/terraform/environments/prod/main.tf) with GCS Remote State template ([`backend.tf.example`](../infra/terraform/environments/prod/backend.tf.example)) and `zone_matches_region` check block.

---

## 3. Ansible Roles & Serving Stack (`infra/ansible/`)

| Role | Location | Responsibilities & Idempotency Guarantees |
| :--- | :--- | :--- |
| **`common_hardening`** | `infra/ansible/roles/common_hardening/` | `apt` (`cache_valid_time: 3600`), idempotent `google-cloud-cli` installation, 2 GB `/swapfile` (`0600`), `sysctl` (`vm.overcommit_memory=1`, `vm.swappiness=10`), baseline UFW |
| **`docker_install`** | `infra/ansible/roles/docker_install/` | Docker CE + Compose v2 plugin, `/etc/docker/daemon.json` log rotation (`10m × 3`), Artifact Registry auth via VM Service Account (`gcloud auth configure-docker`) |
| **`quant_stack_deploy`** | `infra/ansible/roles/quant_stack_deploy/` | Renders `.env` (`0600`, `no_log: true`, URL-encoded `REDIS_URL`, `FEATURE_API_KEY`) and `redis.conf` (`0600`, `requirepass` inside file — never exposed on CLI or container env) from Ansible Vault; enforces `mem_limit`/`cpus` across all 5 Compose services; deploys via `community.docker.docker_compose_v2`; materializes Gold Parquet from GCS into Redis idempotently; verifies `/health` (`200`), unauthenticated `/v1/features/AAPL` (`401`), and authenticated `X-API-Key` (`200`) |

---

## 4. Budget Discipline & Cloud Profiles (Ephemeral Sessions, GCP Free Trial ≤ \$200)

| Profile | GKE Node & Disk | Dataplane | Used For | Est. 4h Session Cost |
| :--- | :--- | :--- | :--- | :---: |
| **Cloud-A** | 1 × `e2-medium` (4 GB), `30 GB` | Default | Stage 1 (Batch A + Batch B Chatbot/Ingress) | ~\$0.6 – \$1.0 |
| **Cloud-B** | 1 × `e2-standard-2` (8 GB), `60 GB` | Default | Stage 2 (HashiCorp Vault + Batch A/B) | ~\$0.9 – \$1.2 |
| **Cloud-C** | 1 × `e2-standard-4` (16 GB), `60 GB` | **Dataplane V2** | Stage 3–5 (Stack C + Observability + 6-UI NGINX + A/B Testing) | ~\$1.3 – \$2.0 |

All sessions are strictly ephemeral: teardown Helm/PVCs + `make iac-teardown-ingress` → `make iac-destroy` → `make iac-cleanup-check` (`0` billable resources remaining). Full step-by-step commands for Stages 1–5 are documented in [`docs/LLM_SERVING_RUNBOOK.md`](LLM_SERVING_RUNBOOK.md).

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

