# Kế Hoạch Xây Dựng & Tích Hợp IaC (Terraform + Ansible) Trên Google Cloud Cho `quant_edai`

---

## 1. Mục Tiêu & Đối Chiếu Rubric

Xây dựng hạ tầng Infrastructure as Code (IaC) trên Google Cloud Platform (GCP) cho hệ thống `quant_edai` theo chuẩn tách biệt trách nhiệm **Terraform (Provisioning) ↔ Ansible (Configuration & App Deployment)**, đạt mức production-ready ở quy mô coursework và đáp ứng trọn vẹn tiêu chí Rubric (`EDAI K11.xlsx` / `docs/plan/RUBRIC_TRACKER.md`):

| Hạng mục Rubric | Yêu cầu chi tiết | Cách thiết kế trong Plan này |
| :--- | :--- | :--- |
| **IaC — Terraform (R44 / M2-42)** | Dùng Terraform setup GKE hoặc các cloud services, chia folder theo từng service (modules), có ảnh/log chạy thật | Chia 5 modules theo từng dịch vụ GCP: `network`, `storage`, `artifact_registry`, `compute_vm`, `gke` + GCS Remote State (`backend.tf`), kèm target `make tf-validate` |
| **IaC — Ansible (R45 / M2-43)** | Dùng Ansible configure và deploy các service lên VM, chia thành các role cho code sạch | Chia 3 roles idempotent (`changed=0` ở lần chạy 2): `common_hardening`, `docker_install`, `quant_stack_deploy` (triển khai `trading-lite` có Redis `--requirepass` + `--appendonly yes`, FastAPI Feature Fetch API từ `Dockerfile.serving` trên Artifact Registry, và data bootstrap GCS → Redis), hỗ trợ Dynamic Inventory (`inventory.gcp.yml`) và Static fallback (`generate-inventory.sh`), kèm target `make ansible-lint` |
| **Bảo mật & Vận hành** | Không lộ secret lên Git (khớp Gitleaks hiện có), tối ưu chi phí | Custom VPC + GCP Firewall tối thiểu (lớp chặn chính tránh Docker bypass UFW; mở `6379` nội bộ chỉ cho GKE CIDR) + Redis `--requirepass` qua `REDIS_URL` & Ansible Vault + bind nội bộ cho DB/broker, Dedicated Service Account, `.gitignore` chặn `*.tfstate*`/`*.tfvars`/`backend.tf`/`secrets/*.json`, `gcp_cleanup_check.sh` |

---

## 2. Kiểm Soát Ngân Sách (GCP Free Trial ≤ $200)

> **Lưu ý ngân sách:** Ngân sách còn lại là **$200**. Nếu chạy GKE Regional + Cloud SQL + Managed Kafka 24/7 sẽ hết $200 trong ~1 tuần. Kiến trúc này áp dụng chiến lược **Hybrid On-Demand + Spot/Zonal + Auto-Teardown** để tổng chi phí thực tế suốt coursework chỉ khoảng **$5 – $15** (còn dư >$185 cho các phần sau như Stack C / NGINX / Observability).

### Bảng Ước Tính Chi Phí Thực Tế (`asia-southeast1` — Singapore)

| Tài nguyên GCP | Cấu hình tiết kiệm nhưng chuẩn Production | Đơn giá ước tính | Chi phí 20 giờ chạy thật (5 buổi × 4 giờ) | Ghi chú kiểm soát phí |
| :--- | :--- | :--- | :--- | :--- |
| **Custom VPC + Subnet + Firewall** | 1 VPC riêng, 1 subnet, firewall rules theo tag | `$0.00` | `$0.00` | Miễn phí |
| **GCS Buckets (State + Lakehouse)** | Standard, `asia-southeast1`, lifecycle 30 ngày | `~$0.02 / GB / tháng` | `< $0.10` | Bật `--versioning` cho bucket State |
| **Artifact Registry (Docker)** | 1 repo Docker lưu image `quant_edai` | Miễn phí 0.5 GB đầu | `< $0.20` | Cleanup policy tự xóa image cũ > 5 bản |
| **Compute Engine VM (Ansible target)** | `e2-standard-2` (2 vCPU, 8 GB RAM, 30 GB `pd-standard`), Spot VM (tùy chọn bật/tắt) | `~$0.025/giờ` (Spot) hoặc `~$0.075/giờ` (Standard) | `$0.50 – $1.50` | Đủ RAM chạy `trading-lite` (Kafka, Postgres, Redis, ClickHouse) + FastAPI |
| **GKE Standard Cluster (Zonal)** | 1 Zonal cluster (`asia-southeast1-b`, public nodes — không bật Cloud NAT); Node pool `e2-medium` (1 node, `disk_size_gb = 30`). Khi chỉ test Feature API: Spot (`~$0.013/giờ`, `min=0`); **khi chạy Batch B (Gateway + Chatbot + NGINX): Non-Spot (`~$0.04/giờ`, `min=1`)** | Control plane: `$0`; Node: `$0.013 – $0.04/giờ` | `$0.50 – $0.80` | Có biến `enable_gke = false/true` (mặc định `false`); set `disk_size_gb = 30` (kể cả `default-pool` tạm `e2-small`) để tránh mặc định 100 GB tốn phí/quota |
| **External IP & Egress** | Ephemeral IP khi VM/GKE bật | `~$0.005/giờ` | `< $0.50` | Không giữ Static IP nhàn rỗi; không dùng Cloud NAT (`~$0.045/giờ`) |
| **TỔNG CỘNG (20 giờ chạy thật)** | | | **`~$1.50 – $4.30`** | An toàn tuyệt đối trong mức $200 |

### 4 Lớp Bảo Vệ Ngân Sách Bắt Buộc
1. **GCP Billing Budget Alert**: Thiết lập cảnh báo email ở các mốc `$20` (10%), `$50` (25%), `$100` (50%).
2. **Zonal GKE miễn phí Control Plane + Public Nodes + Disk 30 GB**: Luôn dùng zone đơn trong `asia-southeast1` (mặc định `asia-southeast1-b` để tránh `GCE_STOCKOUT`), tuyệt đối không dùng Regional (`$0.10/giờ = $73/tháng`), không bật Private Cluster + Cloud NAT, và giới hạn `disk_size_gb = 30` cho GKE node pool.
3. **Biến công tắc `enable_gke`**: Mặc định `enable_gke = false` trong `terraform.tfvars.example` để test nhanh VM + Ansible (~45 giây); chỉ bật `enable_gke = true` khi demo/lấy evidence GKE (~5–7 phút).
4. **Quy trình `make iac-destroy` + `make iac-cleanup-check`**: Cuối mỗi phiên làm việc xóa sạch tài nguyên tính phí và quét xác nhận không còn cluster, VM, disk, external IP, Load Balancer / Forwarding Rule mồ côi.

---

## 3. Kiến Trúc Tổng Thể (Terraform ↔ Ansible Separation of Concerns)

- **Terraform** quản lý toàn bộ vòng đời hạ tầng GCP: Custom VPC, Firewall, GCS Buckets, Artifact Registry, Dedicated Service Accounts, Compute Engine VM, và GKE Zonal Cluster.
- **Artifact Registry** đóng vai trò cầu nối phân phối image sạch mock: tạo riêng **`infra/docker/Dockerfile.serving`** chuyên cho `api_feature_fetch` (chỉ cài dependencies tối thiểu FastAPI + Redis + Feast, chạy non-root `appuser`, `ENTRYPOINT ["python", "-m", "quant_edai.serving.api_feature_fetch"]`, **không** bake `models/*.joblib` local, **không** dính `mock_kserve_v2`), build với **`--platform linux/amd64`** → push lên Artifact Registry → cả **Compute Engine VM** (qua Ansible) và **GKE** (qua `infra/k8s/gke/feature_fetch_api_gke.yaml`) đều pull image từ đây.
- **Luồng dữ liệu thật end-to-end (GCS Lakehouse → Redis → FastAPI/GKE)**: đẩy Gold Parquet chuẩn lên GCS Lakehouse bucket (`gs://<lakehouse-bucket>/gold_features/...`) làm cloud source of truth → container one-shot trên VM (dùng VM SA) chạy `feast_manager` materialize vào Redis (`--requirepass` + `--appendonly yes`) → cả VM FastAPI và GKE Pod (nối qua Custom VPC Internal Firewall cổng `6379`) phục vụ dữ liệu thật qua `GET /v1/features/AAPL`.
- **Ansible** chỉ cấu hình & triển khai dịch vụ Docker bên trong Compute Engine VM (không SSH vào GKE nodes; GKE dùng `kubectl` / `helm` sẵn có của `quant_edai`).

```mermaid
flowchart LR
  subgraph Local["Local Workstation"]
    TF["Terraform CLI"]
    ANS["Ansible CLI (Homebrew)"]
    DK["Docker Buildx (--platform linux/amd64)\ninfra/docker/Dockerfile.serving"]
  end

  subgraph GCP["Google Cloud Platform (asia-southeast1)"]
    AR["Artifact Registry (Docker Repo)"]
    GCS["GCS Buckets (TF State + Lakehouse Gold Parquet)"]
    subgraph VPC["Custom VPC + Strict Firewall"]
      VM["Compute Engine VM (e2-standard-2, Spot)\nDocker Compose: Kafka, Postgres, ClickHouse,\nRedis (AOF + requirepass) + FastAPI (:8000)"]
      GKE["GKE Zonal Cluster (enable_gke=true)\ne2-medium Spot, disk=30GB\nPod: feature-api (ClusterIP)"]
    end
  end

  TF -->|"Provision Infra"| VPC
  TF -->|"Provision"| AR
  TF -->|"State & Provision"| GCS
  DK -->|"docker push"| AR
  ANS -->|"SSH (admin_cidr/32)\n3 Idempotent Roles"| VM
  GCS -->|"VM SA: Gold Parquet\nfeast_manager materialize"| VM
  VM -->|"SA artifactregistry.reader\ndocker pull"| AR
  GKE -->|"kubectl apply\ndocker pull"| AR
  GKE -->|"VPC Internal Firewall (:6379)\nREDIS_URL (auth)"| VM
```

---

## 4. Lộ Trình Triển Khai Từng Bước (6 Giai Đoạn)

### Giai đoạn 0: Chuẩn Bị Môi Trường Local & Xác Thực GCP

- **Cài đặt Ansible tách biệt khỏi `.venv` của dự án**:
  - Cài qua Homebrew (`brew install ansible`) hoặc `uv tool install ansible-core` thay vì cài vào `.venv` (tránh bị `make setup` / `uv sync --extra dev` ghi đè hoặc làm phình dependency của ứng dụng quant).
  - Cài đặt collections cần thiết: `ansible-galaxy collection install google.cloud community.docker`.
  - Cài `google-auth` và `requests` vào Python interpreter của Ansible (cho plugin `google.cloud.gcp_compute`).
- **Chuẩn bị xác thực GCP**:
  - Xác thực ADC cho Terraform: `gcloud auth application-default login`.
  - Bật các GCP APIs cần thiết: `compute.googleapis.com`, `container.googleapis.com`, `artifactregistry.googleapis.com`, `storage.googleapis.com`, `iam.googleapis.com`.
  - Tạo Service Account quyền tối thiểu cho Ansible Dynamic Inventory (`roles/compute.viewer`) và lưu key **ngoài Git** (`~/iac-secrets/gcp-sa-key.json`).
  - Kiểm tra SSH key `~/.ssh/id_ed25519` (tạo mới nếu chưa có).
  - Tạo 1 GCS Bucket làm Terraform Remote State (`gs://<project-id>-quant-tf-state`, bật `--versioning`).
- **Cập nhật `.gitignore` & kiểm tra Gitleaks**:
  - Chặn toàn bộ file nhạy cảm IaC: `*.tfstate`, `*.tfstate.*`, `*.tfvars`, `!*.tfvars.example`, `infra/terraform/**/backend.tf`, `.terraform/`, `tfplan`, `infra/ansible/secrets/*.json`, `infra/ansible/inventory.ini`, `infra/ansible/inventory.gcp.yml`, `*.retry`.
  - Tất cả file `*.example` dùng placeholder an toàn (không giống format secret thật) để `bash scripts/security/scan_secrets.sh --staged` (và kiểm tra `total_findings == 0`) luôn pass sạch.

### Giai đoạn 1: Xây Dựng Terraform Modules (Chia Theo Từng Service)

Tạo cấu trúc chuẩn production trong `infra/terraform/`, tách biệt `modules/` tái sử dụng và `environments/prod/`:

```text
infra/terraform/
├── modules/
│   ├── network/              # Custom VPC, Subnet (asia-southeast1), Firewall Rules (SSH admin_cidr/32, FastAPI 8000, Internal)
│   ├── storage/              # GCS Bucket cho Lakehouse/Artifacts (uniform access, lifecycle rule 30d)
│   ├── artifact_registry/    # Docker Artifact Registry repo + cleanup policy giữ tối đa 5 image
│   ├── compute_vm/           # Compute Engine VM (Ubuntu 22.04, Spot option, SSH metadata, labels managed_by=ansible, SA riêng)
│   └── gke/                  # GKE Zonal Cluster (remove_default_node_pool=true, public nodes) + Spot Autoscaling Node Pool (disk=30GB, min=0, max=2)
└── environments/
    └── prod/
        ├── main.tf                  # Gọi 5 modules (module.gke bật/tắt qua count = var.enable_gke ? 1 : 0)
        ├── variables.tf             # Biến có validation (region, machine_type, admin_cidr, enable_gke=false, spot_vm=true...)
        ├── outputs.tf               # Xuất vm_external_ip, vm_internal_ip, ssh_user, gke_cluster_name, gke_get_credentials_cmd, artifact_repo_url, lakehouse_bucket
        ├── versions.tf              # required_version >= 1.5, google provider ~> 5.0
        ├── backend.tf.example       # Mẫu GCS Remote Backend (copy -> backend.tf khi init)
        └── terraform.tfvars.example # Mẫu biến sạch (không chứa project_id hay IP thật)
```

**Điểm chuẩn Production & Bảo mật đã tinh chỉnh:**
- **GCP Firewall làm lớp chặn chính**: SSH (`22`) chỉ mở cho `var.admin_cidr` (`/32` của máy cá nhân — bắt buộc truyền, không đặt default `0.0.0.0/0` và có validation CIDR); App port (`8000` cho FastAPI Feature API) chỉ mở trên VM mang tag `quant-app-server`. **Tuyệt đối không mở** các cổng DB/broker (`5432`, `6379`, `8123`, `9009`, `9092`) ra internet (`0.0.0.0/0`); riêng cổng Redis `6379` chỉ mở **nội bộ Custom VPC** cho cả **Primary Subnet CIDR + GKE Secondary Pod CIDR** (vì GKE VPC-native cấp IP Pod từ `secondary_ip_range`, không phải Primary CIDR), kết hợp bắt buộc `--requirepass` để GKE Pod truy cập Redis trên VM an toàn mà không tốn phí Memorystore.
- **Dedicated Service Account**: VM và GKE Node sử dụng Service Account riêng có quyền tối thiểu (`roles/artifactregistry.reader`, `roles/storage.objectAdmin` giới hạn trên bucket lakehouse, `roles/logging.logWriter`, `roles/monitoring.metricWriter`).
- **Tối ưu GKE Zonal & VPC-Native**: Khai báo rõ `secondary_ip_range` (`pods` và `services`) trong subnet của `module.network` và truyền vào `ip_allocation_policy` của `module.gke`; set `disk_size_gb = 30` (thay vì mặc định 100 GB), `spot = true`, giữ public zonal nodes (không bật Cloud NAT), `enable_gke = false` mặc định.

### Giai đoạn 2: Xây Dựng Cầu Nối Terraform → Ansible

Hỗ trợ cả 2 cơ chế:
1. **Cách 1 (Khuyên dùng — Dynamic Inventory)**: `infra/ansible/inventory.gcp.yml` (kèm `inventory.gcp.yml.example`) dùng plugin `google.cloud.gcp_compute`, tự động tìm VM theo `labels.managed_by == 'ansible'` và `labels.project == 'quant-edai'`.
2. **Cách 2 (Fallback nhanh — Static Inventory)**: Script `infra/ansible/scripts/generate-inventory.sh` đọc trực tiếp `terraform -chdir=../../terraform/environments/prod output -raw vm_external_ip` để sinh `infra/ansible/inventory.ini` (đã được ignore trong Git).

### Giai đoạn 3: Xây Dựng Ansible Roles & Playbook Triển Khai `quant_edai`

Tạo thư mục `infra/ansible/` chia thành **3 Roles độc lập, đảm bảo Idempotency (`changed=0` ở lần chạy 2)**:

```text
infra/ansible/
├── ansible.cfg                       # roles_path = roles, pipelining = True, host_key_checking = False
├── inventory.gcp.yml.example         # Mẫu Dynamic Inventory theo GCP labels
├── group_vars/
│   ├── all.yml                       # Cấu hình chung (ports, app_dir=/opt/quant_edai, docker_log_max_size=10m, artifact_image)
│   └── vault.yml.example             # Mẫu biến mật khẩu (POSTGRES_PASSWORD, CLICKHOUSE_PASSWORD, REDIS_PASSWORD) dùng với ansible-vault
├── playbooks/
│   ├── site.yml                      # Playbook chính gọi lần lượt 3 roles bên dưới
│   └── healthcheck.yml               # Playbook riêng kiểm tra containers, /health & dữ liệu thật GET /v1/features/AAPL
├── scripts/
│   └── generate-inventory.sh         # Cầu nối đọc Terraform output -> inventory.ini
└── roles/
    ├── common_hardening/             # Role 1: apt (cache_valid_time=3600), cài curl/git/jq/python3-docker, bật swap 2GB (idempotent với creates: /swapfile), sysctl & UFW
    ├── docker_install/               # Role 2: Cài Docker CE + Docker Compose v2 plugin + daemon.json log rotation (10m x 3) + cấu hình Artifact Registry auth qua VM SA
    └── quant_stack_deploy/           # Role 3: Tạo /opt/quant_edai, render docker-compose.vm.yml (Redis AOF+requirepass bind VM internal IP, Postgres/ClickHouse/Kafka bind 127.0.0.1, FastAPI :8000 dùng REDIS_URL), render .env (mode 0600), triển khai bằng community.docker.docker_compose_v2, chạy one-shot bootstrap GCS -> Redis & verify /health + /v1/features/AAPL
```

**Chi tiết kỹ thuật quan trọng trong 3 Roles:**
- **Đảm bảo Idempotency tuyệt đối (`changed=0` ở lần chạy 2)**:
  - `common_hardening`: tạo `/swapfile` 2 GB dùng `creates: /swapfile` và kiểm tra `swapon --show` trước khi kích hoạt; `apt` dùng `cache_valid_time: 3600`.
  - `quant_stack_deploy`: dùng module `community.docker.docker_compose_v2` (không dùng `shell: docker compose up -d` vì `shell` luôn báo `changed=1`).
  - **Bootstrap GCS → Redis có điều kiện**: kiểm tra `DBSIZE` của Redis trước (với `changed_when: false`), chỉ chạy tải Parquet từ GCS và one-shot materialize khi `dbsize == 0` hoặc khi truyền `-e force_bootstrap=true` để lần chạy `make iac-deploy` thứ 2 giữ nguyên `changed=0`.
- **Khép kín luồng Image sạch mock & Dữ liệu thật (Artifact Registry + GCS → Redis → FastAPI)**:
  - Tạo riêng **`infra/docker/Dockerfile.serving`** chuyên cho `api_feature_fetch` (chỉ cài dependencies tối thiểu FastAPI + Redis + Feast, non-root `USER appuser`, `ENTRYPOINT ["python", "-m", "quant_edai.serving.api_feature_fetch"]`, **không** copy `models/*.joblib` local, **không** dính `mock_kserve_v2`), build bằng **`docker buildx build --platform linux/amd64 --push`** lên Artifact Registry (`<region>-docker.pkg.dev/<project>/quant-edai/feature-api:v1`).
  - Role `docker_install` cấu hình Docker credential helper cho Artifact Registry bằng binary nhẹ `docker-credential-gcr` (hoặc `gcloud auth configure-docker <region>-docker.pkg.dev --quiet` có sẵn trên GCP Ubuntu image) sử dụng trực tiếp Service Account gắn trên VM (`roles/artifactregistry.reader`), không cần chép key JSON lên VM.
  - Role `quant_stack_deploy` render file compose trên VM dựa trên `infra/docker-compose.trading-lite.yml` với 4 tinh chỉnh chuẩn production:
    1. **Bảo mật port nội bộ**: Bind Postgres, ClickHouse, Kafka về loopback (`127.0.0.1:5432:5432`, `127.0.0.1:8123:8123`, `127.0.0.1:9092:9092`); riêng Redis bind về **VM Private IP** (lấy trực tiếp từ Ansible fact `ansible_default_ipv4.address`: `{{ ansible_default_ipv4.address }}:6379:6379`) + `127.0.0.1:6379:6379` để cả container local lẫn GKE Pod trong cùng Custom VPC kết nối được qua Internal Firewall (tuyệt đối không lộ ra External IP).
    2. **Redis bền vững, có mật khẩu (`--requirepass`) & Healthcheck chuẩn**: Chạy `redis-server --appendonly yes --requirepass ${REDIS_PASSWORD}`, đổi healthcheck thành `REDISCLI_AUTH="$${REDIS_PASSWORD}" redis-cli ping | grep -q PONG` (tránh lỗi `NOAUTH` và không lộ mật khẩu trong process list), đưa `REDIS_PASSWORD` vào Ansible Vault (cùng `POSTGRES_PASSWORD`, `CLICKHOUSE_PASSWORD`), và truyền `REDIS_URL=redis://:${REDIS_PASSWORD}@redis:6379/0` cho FastAPI (tận dụng sẵn `redis.from_url(...)` trong `src/quant_edai/ml/feast/feast_manager.py`, **không cần sửa Python**).
    3. **Service `feature-api` sạch**: Pull image `Dockerfile.serving` từ Artifact Registry, chạy trực tiếp với `REDIS_URL`, publish cổng `8000:8000`.
    4. **Data bootstrap từ GCS Lakehouse bucket → Redis (không cần cài `gcsfs`)**: Trên host VM dùng `gcloud storage cp gs://<lakehouse-bucket>/gold_features/... /opt/quant_edai/data/` (xác thực tự động bằng VM Service Account) rồi mount `/opt/quant_edai/data` vào one-shot container (image `Dockerfile.serving`) chạy `python -m quant_edai.ml.feast.feast_manager --action materialize --source /data/... --out-file /tmp/feast_materialize_metrics.json` (ghi vào `/tmp` để tương thích non-root `appuser`). Chỉ chạy khi Redis `DBSIZE == 0` hoặc `force_bootstrap=true`.

### Giai đoạn 4: Tích Hợp Vào `Makefile` & Workflow Của `quant_edai`

Thêm module `make/10_iac.mk` và `include` vào `Makefile` gốc (nối tiếp `make/09_phases.mk`), đồng thời hỗ trợ đúng tên target đã khai báo trong `docs/plan/RUBRIC_TRACKER.md`:

| Lệnh `make` | Chức năng |
| :--- | :--- |
| `make tf-validate` | Alias Rubric M2-42: chạy `terraform -chdir=infra/terraform fmt -check -recursive` + `init -backend=false` + `validate` |
| `make ansible-lint` | Alias Rubric M2-43: chạy `ansible-playbook -i localhost, --syntax-check` (+ `ansible-lint` nếu đã cài) |
| `make iac-check` | Kiểm tra offline tổng hợp: `tf-validate` + `ansible-lint` + `scripts/security/scan_secrets.sh --staged` (và xác minh `total_findings == 0`; kiểm tra `docker info` trước để báo rõ nếu Docker đang tắt) |
| `make iac-init` | Chạy `terraform init` trong `infra/terraform/environments/prod` |
| `make iac-plan` | Chạy `terraform plan -out=tfplan` để review chi tiết trước khi tốn phí |
| `make iac-apply` | Dựng hạ tầng GCP (`terraform apply`) và in outputs |
| `make iac-push-image` | Build đa kiến trúc (`docker buildx build --platform linux/amd64 --push`) từ `infra/docker/Dockerfile.serving` lên Artifact Registry |
| `make iac-seed-gcs` | Đồng bộ Gold Parquet chuẩn lên GCS Lakehouse bucket (`gs://<lakehouse-bucket>/gold_features/...`) làm cloud source of truth |
| `make iac-inventory` | Chạy `generate-inventory.sh` hoặc kiểm tra `ansible-inventory --graph` |
| `make iac-deploy` | Chạy `ansible-playbook playbooks/site.yml` (tự nhận `ANSIBLE_VAULT_PASSWORD_FILE` ngoài Git hoặc fallback `--ask-vault-pass`) cấu hình VM, deploy stack & bootstrap GCS → Redis |
| `make iac-verify` | Chạy `playbooks/healthcheck.yml` + `curl http://<VM_IP>:8000/health` (`200 OK`) + **`curl http://<VM_IP>:8000/v1/features/AAPL`** (`200 OK` kèm dữ liệu feature thật từ Redis trên cloud) |
| `make iac-destroy` | Chạy `terraform destroy` xóa sạch tài nguyên tính phí |
| `make iac-cleanup-check` | Chạy `scripts/ops/gcp_cleanup_check.sh` quét GCP (clusters, instances, disks, external IPs, firewall-rules, buckets) đảm bảo không bỏ sót tài nguyên chạy ngầm |

### Giai đoạn 5: Kiểm Chứng Live, Thu Thập Evidence & Tài Liệu Rubric

1. **Kiểm chứng Offline (0 đồng)**: Chạy `make iac-check` (format toàn bộ `infra/terraform/` gồm cả `modules/`, validate, syntax-check, Gitleaks 0 leaks).
2. **Kiểm chứng Live trên GCP (~1–2 giờ chạy, tốn < $1)**:
   - Bước 1: Chạy với `enable_gke = false` → `make iac-apply` → `make iac-push-image` → `make iac-seed-gcs` → `make iac-inventory` → `make iac-deploy` **2 lần liên tiếp** để lưu log chứng minh idempotency (`changed=0, failed=0` ở lần 2) → `make iac-verify` (xác nhận cả `GET /health` và `GET /v1/features/AAPL` trả `200 OK` có dữ liệu feature thật từ Redis).
   - Bước 2: Bật `enable_gke = true` → `make iac-plan` & `make iac-apply` → lưu log `terraform state list`, `gcloud container clusters list`, `kubectl get nodes`; triển khai manifest riêng cho GKE (`infra/k8s/gke/feature_fetch_api_gke.yaml` — namespace `kserve-inference`, image `Dockerfile.serving` từ Artifact Registry, **`type: ClusterIP`** thay cho `NodePort` của Kind, và **`REDIS_URL` trỏ về VM Private IP** qua Custom VPC Internal Firewall cổng `6379` kèm K8s Secret cho `REDIS_PASSWORD`) để chứng minh Pod GKE đạt `1/1 Ready` (`/health/ready -> 200 OK`) và trả feature thật từ VM Redis qua Custom VPC.
   - Lưu bằng chứng log/JSON vào `evidence/iac/` và chụp ảnh vào `docs/screenshots/`.
3. **Dọn dẹp ngay sau khi lấy bằng chứng**: Chạy `make iac-destroy` và `make iac-cleanup-check`.
4. **Viết tài liệu chuẩn Rubric**: Tạo `docs/IAC_GCP_ARCHITECTURE.md` (kiến trúc modules/roles, sơ đồ Mermaid, bảng chi phí thực tế, kết quả kiểm chứng) và cập nhật trạng thái trong `docs/plan/RUBRIC_TRACKER.md`, `README.md`, `rubic/progress_report.md`.

---

## 5. Danh Sách File Dự Kiến Tạo / Chỉnh Sửa

- `[MODIFY]` `.gitignore` — Chặn `*.tfstate*`, `*.tfvars`, `infra/terraform/**/backend.tf`, `.terraform/`, `tfplan`, `infra/ansible/secrets/*.json`, `infra/ansible/inventory.ini`, `infra/ansible/inventory.gcp.yml`.
- `[MODIFY]` `Makefile` — Include `make/10_iac.mk`.
- `[NEW]` `infra/docker/Dockerfile.serving` — Multi-stage Dockerfile gọn nhẹ, sạch mock, non-root `appuser`, chuyên chạy `quant_edai.serving.api_feature_fetch` (không bake `models/*.joblib` local).
- `[NEW]` `make/10_iac.mk` — Tập lệnh vòng đời IaC (`tf-validate`, `ansible-lint`, `iac-check`, `iac-init/plan/apply/push-image/seed-gcs/inventory/deploy/verify/destroy/cleanup-check`).
- `[NEW]` `infra/terraform/modules/{network,storage,artifact_registry,compute_vm,gke}/*` — 5 Terraform modules chuẩn hóa (bao gồm Internal Firewall rule cổng `6379` từ GKE CIDR → VM).
- `[NEW]` `infra/terraform/environments/prod/{main.tf,variables.tf,outputs.tf,versions.tf,backend.tf.example,terraform.tfvars.example}` — Composition cho môi trường GCP.
- `[NEW]` `infra/ansible/{ansible.cfg,inventory.gcp.yml.example,group_vars/*,playbooks/*,roles/*,scripts/generate-inventory.sh}` — 3 Ansible roles (có Redis `--requirepass` + GCS→Redis bootstrap), playbooks & inventory bridges.
- `[NEW]` `infra/k8s/gke/feature_fetch_api_gke.yaml` — Manifest riêng cho GKE (namespace `kserve-inference`, `type: ClusterIP`, image từ Artifact Registry, `REDIS_URL` nối VM Private IP qua Custom VPC kèm K8s Secret) không ảnh hưởng manifest Kind.
- `[NEW]` `scripts/ops/gcp_cleanup_check.sh` — Script quét tài nguyên GCP chống quên tắt gây tốn tiền.
- `[NEW]` `docs/IAC_GCP_ARCHITECTURE.md` — Tài liệu kiến trúc, hướng dẫn chạy & bằng chứng Rubric R44–R45 (M2-42 & M2-43).

---

## 6. Kế Hoạch Xác Minh (Verification Plan)

### Kiểm thử tự động / Offline (Không tốn phí GCP)

```bash
# 1. Kiểm tra format toàn bộ infra/terraform (gồm cả modules/ và environments/) & validate
terraform -chdir=infra/terraform fmt -check -recursive
terraform -chdir=infra/terraform/environments/prod init -backend=false
terraform -chdir=infra/terraform/environments/prod validate

# 2. Kiểm tra cú pháp Ansible playbook & roles
ansible-playbook -i localhost, --syntax-check infra/ansible/playbooks/site.yml

# 3. Đảm bảo không lọt secret vào Git (yêu cầu Docker daemon đang bật; --staged trả exit code khác 0 nếu phát hiện leak)
bash scripts/security/scan_secrets.sh --staged
```

### Kiểm thử Live trên GCP (Khi chạy thật)

```bash
# 1. Provision hạ tầng (mặc định enable_gke=false để test VM + Ansible trước)
make iac-init && make iac-plan && make iac-apply

# 2. Build & push FastAPI image sạch mock (Dockerfile.serving, linux/amd64) lên Artifact Registry + seed Gold Parquet lên GCS
make iac-push-image
make iac-seed-gcs

# 3. Kiểm tra kết nối & chạy Ansible 2 lần liên tiếp để xác nhận idempotency + bootstrap GCS -> Redis
make iac-inventory
make iac-deploy
make iac-deploy   # Kỳ vọng: changed=0, failed=0

# 4. Xác nhận dịch vụ live & dữ liệu thật (/health -> 200 OK & /v1/features/AAPL -> 200 OK có feature thật)
make iac-verify

# 5. (Tùy chọn) Bật enable_gke=true để lấy evidence GKE + pod serving
# terraform -chdir=infra/terraform/environments/prod apply -var="enable_gke=true"

# 6. Dọn dẹp sạch toàn bộ tài nguyên tính phí
make iac-destroy
make iac-cleanup-check
```

---

## 7. Các Quyết Định Kỹ Thuật Đã Chốt

1. **Phạm vi hạ tầng**: Phương án **Hybrid** (Compute Engine VM + GKE Zonal với công tắc `enable_gke`, mặc định `false` trong `terraform.tfvars.example` để test VM trước, sau đó bật `true` lấy evidence GKE).
2. **Dịch vụ chạy trên VM & Image sạch mock**: `docker-compose.trading-lite.yml` (Kafka, Postgres, ClickHouse bind `127.0.0.1`; Redis bật `--appendonly yes --requirepass` bind VM Private IP cho nội bộ VPC) + container **FastAPI `api_feature_fetch`** build từ **`infra/docker/Dockerfile.serving`** (sạch mock, không bake `models/*.joblib`) pull từ **GCP Artifact Registry**, được nạp dữ liệu thật từ **GCS Lakehouse bucket** (không nhồi thêm MLflow/Streamlit vào VM `e2-standard-2`).
3. **Manifest GKE độc lập với Kind**: Dùng `infra/k8s/gke/feature_fetch_api_gke.yaml` (`type: ClusterIP`, `REDIS_URL` nối VM Private IP qua Custom VPC Internal Firewall cổng `6379`) thay vì sửa manifest Kind local.
4. **Cài đặt Ansible local**: Cài tách biệt ngoài `.venv` qua **Homebrew (`brew install ansible`)** (hoặc `uv tool install`) để không xung đột với `uv sync --extra dev` trong `make setup`.

---

## 8. Kế Hoạch Nâng Cấp Production-Ready (Đợt A: Hardening IaC Hiện Tại & Đợt B: LLM Gateway + Chatbot UI Trên GKE)

Phần này bổ sung toàn bộ các hạng mục rà soát bảo mật, độ ổn định lưu trữ, kiểm soát dung lượng VM (**Đợt A**) và mở rộng tầng **LLM Serving qua `AgentGateway v1.7.0` → OpenAI API (`gpt-4o-mini`) + Chatbot UI độc lập sau NGINX Ingress trên GKE** (**Đợt B**). Các thành phần nặng **MCP Server / Qdrant / `kagent` (Stack 8C)** được tách riêng sang **Đợt C** để giữ GKE 1 node `e2-medium` (4 GB RAM) ổn định không OOM và nằm gọn trong ngân sách **GCP Free Trial ≤ \$200 + \$2 OpenAI**.

---

### 8.1. Đợt A — Production Hardening Cho IaC Hiện Tại (Feature API & Data Stack)

| Nhóm | Vấn đề tồn đọng cần vá | Giải pháp chuẩn Production | File tác động |
| :--- | :--- | :--- | :--- |
| **A1. Cloud SDK trên VM (Cao)** | `compute_vm` dùng image `ubuntu-os-cloud/ubuntu-2204-lts` **không có sẵn** Cloud SDK (`gcloud`), nhưng `docker_install` (`gcloud auth configure-docker`) và `quant_stack_deploy` (`gcloud storage cp`) đều gọi `gcloud` | Thêm task idempotent trong `common_hardening`: kiểm tra `command -v gcloud`, nếu thiếu thì tự thêm Google Cloud apt repo và cài `google-cloud-cli` (`changed=0` khi đã cài); đảm bảo `/usr/bin` & `/snap/bin` có trong `PATH` của non-login root shell để cả `docker_install` và `quant_stack_deploy` chạy sạch trên VM mới tinh | `infra/ansible/roles/common_hardening/tasks/main.yml` |
| **A2. Bảo mật Feature API `:8000` (Cao)** | `app_allowed_cidrs` mặc định `["0.0.0.0/0"]`; `/v1/features/{ticker}` & `/v1/features/batch` chưa có xác thực; `source_ranges` của GCP Firewall không nhận list rỗng `[]`; các caller hiện gọi API không kèm header | **4 lớp đồng bộ:**<br>1. **Terraform Firewall Fallback:** Đặt `app_allowed_cidrs` mặc định `[]` ở `variables.tf`, tính `local.effective_app_allowed_cidrs = length(var.app_allowed_cidrs) > 0 ? var.app_allowed_cidrs : [var.admin_cidr]` **trước khi truyền vào `module.network`** (kèm `validation` cấm list rỗng trong `module.network`).<br>2. **FastAPI Auth + Miễn trừ Health Probes:** Thêm middleware kiểm tra `X-API-Key` / `Authorization: Bearer` khi `FEATURE_API_KEY` được set, **bắt buộc miễn trừ** `/health`, `/health/ready`, `/health/live` (để Docker healthcheck & GKE probes không bị `401`). Trên GCP bắt buộc fail-closed: `quant_stack_deploy` assert `vault_feature_api_key` không rỗng & không phải placeholder; GKE nạp `FEATURE_API_KEY` qua K8s Secret.<br>3. **Cập nhật toàn bộ caller kiểm chứng:** `quant_stack_deploy/tasks/main.yml`, `healthcheck.yml`, `make iac-verify`, `deploy-gke-demo.sh` và `collect-phase5-evidence.sh` đều truyền header `X-API-Key` (và kiểm tra `401` khi thiếu header, `200` khi đủ header).<br>4. **Nguồn lấy API key khi verify:** `healthcheck.yml` hiện không load vault — bắt buộc load `group_vars/vault.yml` (`no_log: true`) giống `site.yml` để lấy `vault_feature_api_key`. `make iac-verify` lấy key từ `FEATURE_API_KEY` nếu đã export, nếu không thì `ansible-vault view` từ vault (cùng cơ chế `ANSIBLE_VAULT_PASSWORD_FILE` / `~/iac-secrets/ansible-vault-pass` như `iac-deploy`). Fail ngay nếu không lấy được key | `infra/terraform/environments/prod/{variables.tf,main.tf}`, `infra/terraform/modules/network/variables.tf`, `src/quant_edai/serving/api_feature_fetch.py`, `infra/ansible/group_vars/vault.yml.example`, `infra/ansible/roles/quant_stack_deploy/`, `infra/ansible/playbooks/healthcheck.yml`, `make/10_iac.mk`, `infra/k8s/gke/feature_fetch_api_gke.yaml`, `infra/iac/{deploy-gke-demo.sh,collect-phase5-evidence.sh}` |
| **A3. Bảo vệ dữ liệu Stateful & GCS Lakehouse (Cao)** | `spot_vm = true`, đĩa `pd-standard` 30 GB dùng chung 4 datastore; Lakehouse tắt versioning, xóa object sau 30 ngày, `force_destroy = true` không tách biến, VM SA giữ `roles/storage.objectAdmin` (có quyền xóa Gold Parquet) | 1. **GCS Lakehouse:** Bật `versioning_enabled = true`; đổi lifecycle sang **chỉ xóa noncurrent versions** sau 30 ngày (không xóa bản live); tham số hóa `var.lakehouse_force_destroy` (`true` cho coursework teardown, `false` cho production); hạ quyền VM SA từ `roles/storage.objectAdmin` xuống **`roles/storage.objectViewer`**.<br>2. **State Bucket:** Thêm `--public-access-prevention` trong `setup-gcp-prereqs.sh`.<br>3. **VM Disk, Snapshot & Spot:** Đổi boot disk sang **`pd-balanced` 40 GB**; tạo `google_compute_resource_policy` (snapshot hằng ngày, giữ 7 ngày) và **gắn trực tiếp vào đĩa VM** qua `google_compute_disk_resource_policy_attachment` (bật mặc định `enable_disk_snapshot = true`); **đổi mặc định** `spot_vm = false` trong `variables.tf` **và** `terraform.tfvars.example` (Standard VM cho production/demo ổn định). Chỉ bật `spot_vm = true` khi cố ý chạy lab ngắn tiết kiệm phí — không chỉ ghi chú mà vẫn để default/`tfvars.example` là `true` | `infra/terraform/modules/storage/`, `infra/terraform/modules/compute_vm/`, `infra/terraform/environments/prod/{variables.tf,main.tf,terraform.tfvars.example}`, `infra/iac/setup-gcp-prereqs.sh` |
| **A4. Siết Firewall nội bộ VPC (Trung bình)** | `allow_internal_vpc` mở toàn bộ TCP/UDP `0-65535` không `target_tags`; SSH hiện chỉ target `quant-app-server` | Xóa hoàn toàn rule `0-65535` rộng; **chỉ mở đúng các cổng thực tế dùng trong kiến trúc** theo `target_tags` (không mở thừa cổng `3000` trên VM vì AgentGateway chạy `ClusterIP` trong GKE; không thêm CIDR Google LB vào VM):<br>• SSH (`22`) từ `var.admin_cidr` → `target_tags = ["quant-app-server", "quant-llm-server"]`<br>• FastAPI (`8000`) từ `local.effective_app_allowed_cidrs` → `target_tags = ["quant-app-server"]`<br>• Redis (`6379`) nội bộ từ `[subnet_cidr, pods_cidr]` → `target_tags = ["quant-app-server"]`<br>• Ollama (`11434`, giữ sẵn cho tùy chọn self-host LLM VM nếu nâng cấp Paid GPU; Đợt B chính dùng OpenAI HTTPS không cần mở cổng này) nội bộ từ `[subnet_cidr, pods_cidr]` → `target_tags = ["quant-llm-server"]`<br>• ICMP nội bộ trong `[subnet_cidr, pods_cidr]` | `infra/terraform/modules/network/{main.tf,variables.tf}` |
| **A5. GKE Control Plane & Node Pool (Trung bình)** | Thiếu `release_channel`, `master_authorized_networks`; `deletion_protection` hardcode `false`; node pool Spot + `min_node_count = 0` dễ làm rớt workload nền (như AgentGateway ở Đợt B) | Thêm `release_channel { channel = "REGULAR" }`, `master_authorized_networks_config` khóa K8s API về `var.admin_cidr`, tham số hóa `var.gke_deletion_protection` (mặc định `false` cho coursework). Giữ `workload_identity_config` sẵn ở cấp cluster (chỉ gắn KSA + IAM binding `workloadIdentityUser` khi workload thực sự gọi GCP API — Feature API hiện chỉ gọi Redis nên không gắn KSA hình thức). Khi chạy workload nền như AgentGateway ở Đợt B, chuyển `gke_spot_nodes = false` & `gke_min_nodes = 1` để tránh preempt/scale-to-zero. *(Lưu ý: `default-pool` tạm đã tối ưu xuống `e2-small` 30 GB.)* | `infra/terraform/modules/gke/`, `infra/terraform/environments/prod/{variables.tf,main.tf}` |
| **A6. Secret, Immutable Tag, SSH & Capacity Hygiene (TB + Thấp)** | Redis password lộ trong `command:` (`docker inspect`), `REDIS_URL` không encode, vault `assert` thiếu Postgres/ClickHouse/`quant_gcp_project`, tag `:v1` mutable ở cả Makefile/Ansible/GKE, thiếu `mem_limit`/`cpus`, `eval` trong `deploy-gke-demo.sh`, chưa check `zone` thuộc `region`, SA key JSON dài hạn | 1. **Redis Config File:** Render `/opt/quant_edai/redis.conf` (`chmod 0600`, `no_log: true`) chứa `requirepass` & `appendonly yes`, mount read-only vào Redis container và đổi `command` thành `redis-server /usr/local/etc/redis/redis.conf` (không truyền mật khẩu qua CLI). **Healthcheck đọc `requirepass` từ file conf** (ví dụ `redis-cli -a` lấy từ file, hoặc `redis-cli` với `--user` nếu dùng ACL) — **không** giữ `REDIS_PASSWORD` trong `environment:` của service Redis, vì `docker inspect` hiện cả biến môi trường. FastAPI vẫn nhận `REDIS_URL` đã `urlencode` từ `.env` mode `0600`. Verify bắt buộc: `docker inspect quant_redis` không còn `REDIS_PASSWORD` trong `Config.Env` lẫn `Config.Cmd`.<br>2. **URL Encode & Full Assert:** Dùng Jinja2 `\| urlencode` cho `REDIS_URL`; mở rộng `assert` chặn placeholder cho Postgres, ClickHouse, Redis, `FEATURE_API_KEY` và `quant_gcp_project != 'your-gcp-project-id'`.<br>3. **Container Capacity Plan:** Đặt `mem_limit`/`cpus` cho 5 service trong `docker-compose.vm.yml.j2` (Kafka `1.5G`, ClickHouse `1.5G`, Postgres `768M`, Redis `512M`, Feature API `512M` → tổng trần ~4.8 GB < 8 GB RAM).<br>4. **Immutable Image Tag xuyên suốt cả 4 điểm:** Mặc định `IAC_IMAGE_TAG ?= $(shell git rev-parse --short HEAD)` trong `make/10_iac.mk` → truyền vào `iac-push-image`, `iac-deploy` (`-e quant_feature_api_tag=$(IAC_IMAGE_TAG)`), `group_vars/all.yml` (`feature-api:{{ quant_feature_api_tag }}`), và `feature_fetch_api_gke.yaml` (`__IMAGE_TAG__`) + `deploy-gke-demo.sh` (không còn chỗ nào hardcode `:v1`).<br>5. **SSH & Script Hygiene:** Đổi `StrictHostKeyChecking=accept-new`, bỏ `eval` trong `deploy-gke-demo.sh` (gọi trực tiếp `gcloud container clusters get-credentials ...`), thêm `check` `startswith(var.zone, "${var.region}-")` trong Terraform, hỗ trợ tùy chọn `auth_kind: application` (ADC) cho `inventory.gcp.yml` giảm phụ thuộc SA key JSON dài hạn trên máy local | `infra/ansible/roles/quant_stack_deploy/`, `infra/ansible/group_vars/all.yml`, `infra/ansible/ansible.cfg`, `infra/ansible/inventory.gcp.yml.example`, `make/10_iac.mk`, `infra/k8s/gke/feature_fetch_api_gke.yaml`, `infra/iac/deploy-gke-demo.sh`, `infra/terraform/environments/prod/variables.tf` |

---

### 8.2. Đợt B — LLM Gateway (`AgentGateway v1.7.0` → OpenAI `gpt-4o-mini`), Chatbot UI Độc Lập & NGINX Ingress Trên GKE

> **Chiến lược tối ưu ngân sách & tốc độ production:** Thay vì dựng VM LLM riêng hay bị chặn GPU quota = 0 trên GCP Free Trial, **Đợt B dùng trực tiếp OpenAI API (`gpt-4o-mini`) đi qua `AgentGateway v1.7.0` trên GKE** (~\$0.00075/lượt chat → \$2 chạy được ~2,600 lượt ở tốc độ < 2s, **\$0 phí treo máy LLM**). Môi trường **local dev** vẫn giữ nguyên Ollama (`http://host.docker.internal:11434/v1`). **MCP Server & Qdrant** được tách khỏi phạm vi Đợt B (vì `server.py` mặc định `stdio`, `adapters.py` gọi `localhost:8000` trùng cổng Feature API, và Qdrant đang ở local) — sẽ gom sang **Đợt C** khi nâng GKE lên `e2-standard-2` (8 GB RAM).

#### Kiến trúc mở rộng Đợt B (Chỉ 4 Pod gọn nhẹ trên GKE)

```mermaid
flowchart LR
  USER["User Browser (HTTPS)"] -->|"TLS (Self-Signed default / Let's Encrypt)\nBasic Auth + Rate Limit (429)\nWebSocket timeout 180s"| ING["NGINX Ingress Controller\n(GCP External Load Balancer ~$0.025/hr)"]

  subgraph GKE["GKE Zonal Cluster (1 node e2-medium 4 GB, Non-Spot, min_nodes=1)"]
    UI["Quant Chatbot UI (namespace: quant-system)\nchatbot_app.py (entrypoint độc lập, không chạm DB localhost)\nDockerfile.dashboard (git SHA, non-root, :8501)\nSecrets: GATEWAY_API_KEY + FEATURE_API_KEY (KHÔNG có OPENAI_API_KEY)"]
    AGW["AgentGateway v1.7.0 (namespace: quant-system)\nClusterIP :3000 (Bearer Auth)\nAdmin UI :15001 (bind 127.0.0.1 only, không expose Service)\nSecret duy nhất giữ OPENAI_API_KEY (LLM_UPSTREAM_API_KEY)"]
    FAPI["Feature Fetch API (namespace: kserve-inference)\nClusterIP :8000 (X-API-Key)\nDNS: quant-feature-fetch-api.kserve-inference.svc.cluster.local:8000"]
  end

  subgraph VPC["Custom VPC (asia-southeast1)"]
    VM["Data VM (e2-standard-2, pd-balanced 40GB)\nPostgres, ClickHouse, Kafka (127.0.0.1)\nRedis (redis.conf 0600, Private IP :6379)"]
  end

  OAI["OpenAI API (HTTPS)\nmodel: gpt-4o-mini"]

  ING -->|"ClusterIP :8501"| UI
  UI -->|"http://agentgateway.quant-system.svc.cluster.local:3000/v1\nBearer GATEWAY_API_KEY"| AGW
  UI -->|"http://quant-feature-fetch-api.kserve-inference.svc.cluster.local:8000\nX-API-Key FEATURE_API_KEY"| FAPI
  FAPI -->|"VPC Internal Firewall (:6379)"| VM
  AGW -->|"HTTPS + OPENAI_API_KEY"| OAI
```

#### 5 Hạng mục triển khai & guardrails bắt buộc của Đợt B

1. **Tách Entrypoint Chatbot UI độc lập cho Cloud (tránh lỗi đỏ từ 4 trang local cũ):**
   - `app.py` và các trang 1–4 trong `src/quant_edai/serving/dashboard/pages/` hiện gọi trực tiếp ClickHouse/Postgres/Redis tại `localhost` (không mật khẩu) → sẽ lỗi khi chạy trên GKE.
   - **Giải pháp:** Tạo module độc lập `src/quant_edai/serving/dashboard/chatbot_app.py` (chỉ gọi HTTP tới `AGENTGATEWAY_URL` và `FEATURE_API_URL`, đọc `LLM_ROUTE_NAME` từ env, hoàn toàn không import/kết nối DB `localhost`). Cloud Deployment đặt `LLM_ROUTE_NAME=gpt-4o-mini`. Wrapper mỏng `pages/5_Quant_Research_Chatbot.py` gọi lại module này khi chạy local, với **default local riêng** (không dùng default cloud): `AGENTGATEWAY_URL=http://127.0.0.1:3000/v1`, `FEATURE_API_URL=http://127.0.0.1:8000`, `LLM_ROUTE_NAME=qwen2.5:7b`.
   - Đóng gói **`infra/docker/Dockerfile.dashboard`** (multi-stage, non-root `appuser` UID `10001`, chỉ cài `streamlit`, `httpx`, `pydantic`). Image **bắt buộc** `COPY src/quant_edai/serving/dashboard/chatbot_app.py` (và `__init__.py` tối thiểu nếu cần import package), đặt `PYTHONPATH=/app/src`, `USER appuser`, healthcheck `GET /_stcore/health` cổng `8501`. **Không** copy `app.py` và trang 1–4. Build `--platform linux/amd64` với **immutable git SHA tag** (`IAC_IMAGE_TAG`) đẩy lên Artifact Registry, `ENTRYPOINT ["streamlit", "run", "src/quant_edai/serving/dashboard/chatbot_app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true"]`.
2. **Tham số hóa `AgentGateway` đa môi trường (tách `LLM_ROUTE_NAME` vs `LLM_UPSTREAM_MODEL`) & cách ly Secret:**
   - Cập nhật đồng bộ **3 file** (không làm gãy local dev vốn map `qwen2.5:7b` → `qwen2.5:7b-ctx8k`):
     - `infra/agentgateway/config.yaml`: tách rõ `models[0].name: "${LLM_ROUTE_NAME}"` và `models[0].params.model: "${LLM_UPSTREAM_MODEL}"`, cùng `baseUrl: "${LLM_BASE_URL}"`, `apiKey: "$LLM_UPSTREAM_API_KEY"` (đúng cú pháp AgentGateway v1.7 cho provider key), và `ui_gateway.bindAddress: "${ADMIN_UI_BIND_ADDR:-127.0.0.1}"`.
     - `infra/docker-compose.agentgateway.yml`: thêm đủ default cho local (`LLM_ROUTE_NAME=${LLM_ROUTE_NAME:-qwen2.5:7b}`, `LLM_UPSTREAM_MODEL=${LLM_UPSTREAM_MODEL:-qwen2.5:7b-ctx8k}`, `LLM_BASE_URL=${LLM_BASE_URL:-http://host.docker.internal:11434/v1}`, `LLM_UPSTREAM_API_KEY=${LLM_UPSTREAM_API_KEY:-ollama-local}`, `ADMIN_UI_BIND_ADDR=${ADMIN_UI_BIND_ADDR:-0.0.0.0}`).
     - `.env.agentgateway.example`: bổ sung đầy đủ 5 biến mẫu sạch (không chứa key thật).
     - `[MODIFY]` `tests/integration/test_b2_5_handoff_hardening.py`: test hiện load YAML thô và assert `name == "qwen2.5:7b"` / `params.model == "qwen2.5:7b-ctx8k"`. Sau khi tham số hóa, test phải expand env (hoặc đọc default compose) rồi mới assert mapping local `qwen2.5:7b` → `qwen2.5:7b-ctx8k`, để Stack B không gãy.
   - **Khai báo tường minh cả Env thường lẫn K8s Secret trên Pod `AgentGateway` (`namespace: quant-system`):**
     - **Env không nhạy cảm (ConfigMap/Deployment env):** `LLM_BASE_URL=https://api.openai.com/v1`, `LLM_ROUTE_NAME=gpt-4o-mini`, `LLM_UPSTREAM_MODEL=gpt-4o-mini`, `ADMIN_UI_BIND_ADDR=127.0.0.1`.
     - **K8s Secret `agentgateway-secrets`:** `LLM_UPSTREAM_API_KEY` (ánh xạ từ `vault_openai_api_key`), `GATEWAY_API_KEY`, `ADMIN_UI_API_KEY`, `SESSION_KEY`.
   - **Tách bạch Secret cho Pod `Quant Chatbot UI` (`namespace: quant-system`):**
     - **Env không nhạy cảm:** `AGENTGATEWAY_URL=http://agentgateway.quant-system.svc.cluster.local:3000/v1`, `FEATURE_API_URL=http://quant-feature-fetch-api.kserve-inference.svc.cluster.local:8000`, `LLM_ROUTE_NAME=gpt-4o-mini`.
     - **K8s Secret `chatbot-ui-secrets`:** chỉ chứa `GATEWAY_API_KEY` và `FEATURE_API_KEY` — **tuyệt đối KHÔNG chứa `OPENAI_API_KEY`**.
   - **Manifest `infra/k8s/gke/agentgateway_gke.yaml` bắt buộc gồm:** Namespace `quant-system`; ConfigMap mount `infra/agentgateway/config.yaml` vào `/config/config.yaml`; volume `emptyDir` (hoặc PVC) ghi được tại `/config/data` cho SQLite `agentgateway.db`; Service `ClusterIP` `agentgateway:3000`. Không tạo Service cho cổng `15001`.
   - **Health Probes & SQLite Safety:**
     - `AgentGateway`: `replicas: 1`, `strategy: Recreate` (an toàn cho SQLite `/config/data/agentgateway.db`), gắn `readinessProbe`/`livenessProbe` (TCP socket `:3000`); Admin UI `15001` bind `127.0.0.1`, không mở Service.
     - `Quant Chatbot UI`: gắn `readinessProbe`/`livenessProbe` HTTP `GET /_stcore/health` cổng `8501`.
3. **Cài đặt NGINX Ingress Controller + Chốt TLS + Basic Auth + Rate Limit (`429`) + WebSocket:**
   - Cài **`ingress-nginx`** bằng Helm chart (`ingress-nginx/ingress-nginx`, namespace `ingress-nginx`) với `--set controller.config.limit-req-status-code="429"` (vì mặc định `ingress-nginx` trả `503` khi vượt rate limit — cấu hình này ép trả chuẩn **`429 Too Many Requests`**!).
   - Cấu hình `infra/k8s/gke/ingress_chatbot_gke.yaml`:
     - **Chốt TLS:**
       - *Mặc định cho demo trên 1 node `e2-medium` (4 GB):* Dùng **Self-Signed TLS Secret** (`openssl req -x509` cho `quant.<LB_IP>.sslip.io` — **0 MiB RAM thêm**, không bị Basic Auth chặn ACME, kiểm chứng HTTPS bằng `curl -k`).
       - *Tùy chọn Production (Let's Encrypt):* Cài thêm `cert-manager` (cộng thêm **~200 MiB RAM** cho 3 pod `cert-manager`, khuyến nghị node `e2-standard-2` 8 GB) và đặt `acme.cert-manager.io/http01-edit-in-place: "false"` để `cert-manager` tạo Ingress solver riêng cho `/.well-known/acme-challenge/*` **không bị Basic Auth chặn `401`**.
     - **Basic Auth:** K8s Secret `chatbot-basic-auth` (tạo từ `htpasswd`, không commit).
     - **Rate Limiting:** `nginx.ingress.kubernetes.io/limit-rps: "30"`, `limit-burst-multiplier: "3"` (burst ~90) để Streamlit tải HTML/JS/CSS và mở WebSocket không bị chặn; vẫn đủ để chống spam đốt hạn mức \$2 OpenAI. Nguồn chính trả `429` là Helm/ConfigMap controller `limit-req-status-code="429"`. Verify `429` bằng vòng `curl -k` vượt ngưỡng, không dựa vào việc mở UI bằng trình duyệt.
     - **WebSocket & LLM Timeout:** `proxy-http-version: "1.1"`, `proxy-read-timeout: "180"`, `proxy-send-timeout: "180"`.
4. **Capacity Plan GKE (`requests`/`limits`) & Thứ Tự Deploy Bắt Buộc:**
   - Khi chạy Batch B, bắt buộc bật GKE với **`gke_spot_nodes = false` & `gke_min_nodes = 1`** (tránh rớt Gateway/UI do Spot preempt hoặc scale-to-zero; script deploy fail sớm nếu chưa đạt).
   - Bảng phân bổ tài nguyên trên **1 node `e2-medium` (2 vCPU, 4 GB RAM)** *(dùng Self-Signed TLS mặc định; nếu thêm `cert-manager` cộng +200 MiB RAM)*:

     | Pod | Namespace | CPU Request / Limit | RAM Request / Limit |
     | :--- | :--- | :---: | :---: |
     | `ingress-nginx-controller` | `ingress-nginx` | `100m` / `300m` | `128Mi` / `256Mi` |
     | `quant-feature-fetch-api` | `kserve-inference` | `200m` / `1000m` | `256Mi` / `512Mi` |
     | `agentgateway` | `quant-system` | `150m` / `500m` | `192Mi` / `512Mi` |
     | `quant-chatbot-ui` | `quant-system` | `200m` / `500m` | `256Mi` / `512Mi` |
     | **Tổng 4 Pod + GKE System (~1 GB)** | | **`650m` req** | **`~1.85 GB` req < 4 GB** |

   - **Thứ tự Deploy End-to-End bắt buộc (không chạy ngược để tránh lỗi phụ thuộc):**
     1. **Batch A (Nền & Data):** `terraform apply -var="enable_gke=true" -var="gke_spot_nodes=false" -var="gke_min_nodes=1"` → `make iac-push-image` → `make iac-seed-gcs` → `make iac-inventory` → `make iac-deploy` (Redis trên VM đã có dữ liệu Gold + `FEATURE_API_KEY`).
     2. **Feature API trên GKE:** `bash infra/iac/deploy-gke-demo.sh` (`kserve-inference` sống `1/1 Ready`, nối VM Redis `:6379`).
     3. **AgentGateway trên GKE:** `bash infra/iac/deploy-llm-gateway-gke.sh` (`quant-system`, nối OpenAI `gpt-4o-mini`).
     4. **Chatbot UI trên GKE:** `make iac-push-dashboard` → `bash infra/iac/deploy-chatbot-ui-gke.sh` (`quant-system`, nối `AgentGateway` + `Feature API`).
     5. **NGINX Ingress + TLS + Basic Auth + Rate Limit:** `bash infra/iac/deploy-chatbot-ingress-gke.sh` (cài `ingress-nginx`, tạo TLS + Basic Auth Secret, apply `ingress_chatbot_gke.yaml`, in URL `https://quant.<LB_IP>.sslip.io`).
   - **Giới hạn mở rộng rõ ràng:** 1 node `e2-medium` (4 GB) chỉ vừa cho 4 pod trên. Khi sang **Đợt C** (thêm MCP Server, Qdrant, embedding, `kagent`, hoặc `cert-manager` + Observability), bắt buộc nâng `gke_node_machine_type = "e2-standard-2"` (8 GB RAM).
5. **Thứ tự Destroy an toàn & lộ trình mở rộng sau Batch B:**
   - **Thứ tự Destroy bắt buộc** (tránh kẹt External Load Balancer / Forwarding Rule / IP mồ côi trên GCP):
     1. `kubectl delete -f infra/k8s/gke/ingress_chatbot_gke.yaml --ignore-not-found`
     2. `helm uninstall ingress-nginx -n ingress-nginx` *(đợi ~30s để GCP xóa hẳn Load Balancer)*
     3. `make iac-destroy` → `make iac-cleanup-check`
   - **Mở rộng `scripts/ops/gcp_cleanup_check.sh`:** thêm quét Load Balancer của NGINX Ingress — `gcloud compute forwarding-rules list`, `gcloud compute target-pools list`, và `gcloud compute backend-services list` — để bắt Forwarding Rule / LB mồ côi nếu quên `helm uninstall ingress-nginx`.
   - **Hạn mức OpenAI:** trước khi demo, đặt usage/spend limit **\$2** trên tài khoản OpenAI (Billing → Limits). Khoản này nằm ngoài GCP Free Trial \$200.
   - **A/B Testing LLM (`gpt-4.1-nano`)** tách thành bước mở rộng riêng sau khi luồng chính `gpt-4o-mini` đã chạy ổn định và verified.

#### Ước tính chi phí bổ sung Đợt A + Đợt B (nằm gọn trong Trial ≤ \$200 + \$2 OpenAI)

| Cấu hình bổ sung | Đơn giá ước tính | Chi phí 20 giờ demo | Ghi chú |
| :--- | :--- | :---: | :--- |
| **Đợt A:** Đĩa VM `pd-balanced` 40 GB + Lakehouse versioning | ~\$0.006/giờ (đĩa) | ~\$0.12 | Tăng IOPS & độ bền dữ liệu |
| **Đợt B (GKE Non-Spot 1 node `e2-medium`):** | ~\$0.04/giờ | ~\$0.80 | Đủ cho 4 pod (NGINX, Feature API, Gateway, Chatbot UI) |
| **Đợt B (GCP External Load Balancer cho NGINX Ingress):** | ~\$0.025/giờ | ~\$0.50 | Bắt buộc xóa `ingress-nginx` trước `make iac-destroy` |
| **Đợt B (OpenAI API `gpt-4o-mini`):** | ~\$0.00075 / lượt chat | **< \$0.20** (~250 lượt) | Đặt spend limit \$2 trên OpenAI; \$0 phí treo máy LLM; khoản này ngoài GCP Trial \$200 |
| **Tổng cộng Full Stack (VM + GKE + LB + Gateway + Chatbot UI, 20h)** | | **~\$3.00 – \$5.00 GCP + < \$0.20 OpenAI** | Rẻ, nhanh < 2s & an toàn tuyệt đối trong Trial **\$200** |

---

### 8.3. Danh Sách File Dự Kiến Tạo / Chỉnh Sửa Cho Đợt A & Đợt B

**Đợt A (Hardening):**
- `[MODIFY]` `infra/terraform/modules/{network,storage,compute_vm,gke}/*` & `infra/terraform/environments/prod/{main.tf,variables.tf,terraform.tfvars.example}`
- `[MODIFY]` `infra/ansible/{ansible.cfg,inventory.gcp.yml.example,group_vars/all.yml,group_vars/vault.yml.example,playbooks/healthcheck.yml}`
- `[MODIFY]` `infra/ansible/roles/{common_hardening,quant_stack_deploy}/*` + `[NEW]` `infra/ansible/roles/quant_stack_deploy/templates/redis.conf.j2`
- `[MODIFY]` `src/quant_edai/serving/api_feature_fetch.py` *(optional `FEATURE_API_KEY` auth middleware — miễn trừ `/health*`, bắt buộc trên GCP)*
- `[MODIFY]` `make/10_iac.mk`, `infra/iac/{setup-gcp-prereqs.sh,deploy-gke-demo.sh,collect-phase5-evidence.sh}`, `infra/k8s/gke/feature_fetch_api_gke.yaml`

**Đợt B (LLM Gateway + OpenAI `gpt-4o-mini` + Chatbot UI độc lập + NGINX Ingress trên GKE):**
- `[MODIFY]` `infra/agentgateway/config.yaml`, `infra/docker-compose.agentgateway.yml`, `.env.agentgateway.example` *(tách `LLM_ROUTE_NAME` vs `LLM_UPSTREAM_MODEL` + `LLM_BASE_URL`, `LLM_UPSTREAM_API_KEY`, `ADMIN_UI_BIND_ADDR` — giữ mặc định local `qwen2.5:7b` → `qwen2.5:7b-ctx8k`)*
- `[MODIFY]` `tests/integration/test_b2_5_handoff_hardening.py` *(expand env / default compose trước khi assert mapping local `qwen2.5:7b` → `qwen2.5:7b-ctx8k`)*
- `[MODIFY]` `infra/ansible/group_vars/vault.yml.example` *(bổ sung `vault_openai_api_key`, `vault_gateway_api_key`, `vault_admin_ui_api_key`, `vault_session_key`, `vault_ingress_basic_auth_password`)*
- `[NEW]` `src/quant_edai/serving/dashboard/chatbot_app.py` *(entrypoint Chatbot độc lập cho Cloud — không phụ thuộc DB `localhost`)* & `pages/5_Quant_Research_Chatbot.py` *(wrapper local với default `127.0.0.1:3000` / `127.0.0.1:8000` / `qwen2.5:7b`)* & `tests/unit/test_chatbot_app.py`
- `[NEW]` `infra/docker/Dockerfile.dashboard` *(COPY `chatbot_app.py`, `PYTHONPATH=/app/src`, non-root `appuser` UID `10001`, healthcheck `/_stcore/health`, không copy trang 1–4, build `--platform linux/amd64` theo immutable git SHA tag)*
- `[NEW]` `infra/k8s/gke/{agentgateway_gke.yaml,streamlit_ui_gke.yaml,ingress_chatbot_gke.yaml}` *(Namespace `quant-system` + ConfigMap `config.yaml` + volume SQLite `/config/data` + ClusterIP + Env/K8s Secret tách bạch + NGINX Ingress Self-Signed TLS / Basic Auth / `limit-rps=30` / Rate Limit `429` / WebSocket 180s)*
- `[NEW]` `infra/iac/{deploy-llm-gateway-gke.sh,deploy-chatbot-ui-gke.sh,deploy-chatbot-ingress-gke.sh,teardown-ingress-gke.sh,verify-batch-b.sh}` *(đúng thứ tự deploy 5 bước, kiểm tra Non-Spot `min_nodes >= 1`, xóa Ingress/LB trước `make iac-destroy`)*
- `[MODIFY]` `scripts/ops/gcp_cleanup_check.sh` *(thêm quét forwarding-rules / target-pools / backend-services của NGINX Load Balancer)*
- `[MODIFY]` `make/10_iac.mk` *(thêm `iac-push-dashboard`, `iac-deploy-chatbot-gke`, `iac-verify-chatbot`, `iac-teardown-ingress`)*, `infra/README.md` *(thêm Mục 10 hướng dẫn Batch B)* & `docs/IAC_GCP_ARCHITECTURE.md`

### 8.4. Kế Hoạch Xác Minh Đợt A & Đợt B
- **Đợt A (Offline & Live):**
  - `make iac-check` + `pytest tests/unit/ -v` (xác nhận unit tests + `test_feature_api_auth.py` PASS, `api_feature_fetch.py` 100% coverage).
  - Xác nhận `GET /health` & `/health/ready` trả `200 OK` không cần header; `GET /v1/features/AAPL` không có header trả `401 Unauthorized`, có đúng `X-API-Key` trả `200 OK`. `healthcheck.yml` và `make iac-verify` lấy được key từ vault/env; thiếu key thì fail trước khi gọi API.
  - `docker inspect quant_redis` không còn `REDIS_PASSWORD` trong `Config.Env` lẫn `Config.Cmd`; Redis healthcheck vẫn `PONG` nhờ đọc mật khẩu từ `redis.conf`.
  - `variables.tf` và `terraform.tfvars.example` mặc định `spot_vm = false`; VM & GKE đều chạy đúng tag git SHA immutable; đĩa VM gắn `google_compute_disk_resource_policy_attachment`; chạy `make iac-deploy` lần 2 vẫn đạt `changed=0`.
- **Đợt B (Offline & Live khi `enable_gke=true`, `gke_spot_nodes=false`, `gke_min_nodes=1`):**
  - Xác nhận local `docker compose -f infra/docker-compose.agentgateway.yml config` resolve đủ default: `LLM_BASE_URL=http://host.docker.internal:11434/v1`, `LLM_ROUTE_NAME=qwen2.5:7b`, `LLM_UPSTREAM_MODEL=qwen2.5:7b-ctx8k`; `pytest tests/integration/test_b2_5_handoff_hardening.py` vẫn PASS sau khi `config.yaml` được tham số hóa; `Gitleaks` báo `0 leaks`.
  - Xác nhận trang local `5_Quant_Research_Chatbot.py` dùng default `AGENTGATEWAY_URL=http://127.0.0.1:3000/v1`, `FEATURE_API_URL=http://127.0.0.1:8000`, `LLM_ROUTE_NAME=qwen2.5:7b`.
  - Xác nhận `kubectl get pods -A` trên 1 node `e2-medium` (4 GB) đạt `Running / 1/1 Ready` cho cả 4 pod (`ingress-nginx-controller`, `quant-feature-fetch-api`, `agentgateway`, `quant-chatbot-ui`), không OOMKilled.
  - Xác nhận pod `quant-chatbot-ui` **không** có biến `OPENAI_API_KEY` trong env; pod `agentgateway` khóa Admin UI `15001` tại `127.0.0.1`, chặn `401` khi thiếu Bearer, và trả `200 OK` từ `gpt-4o-mini` khi đủ `GATEWAY_API_KEY`.
  - Xác nhận qua `https://quant.<LB_IP>.sslip.io` (dùng `curl -k` với Self-Signed TLS mặc định): thiếu Basic Auth trả `401`; vòng `curl -k` vượt `limit-rps=30` trả `429` (nhờ `limit-req-status-code="429"`); đăng nhập đúng mở được Chatbot UI trên trình duyệt (không bị `429` khi tải trang) và trả lời câu hỏi kèm dữ liệu thật của `AAPL` từ `Feature Fetch API` liên namespace (`kserve-inference`).
  - Xác nhận đã đặt OpenAI spend limit \$2 trước demo.
  - Xác nhận teardown sạch theo thứ tự: `make iac-teardown-ingress` → `make iac-destroy` → `make iac-cleanup-check` (`0` LB / Forwarding Rule / IP / VM / GKE mồ côi).

