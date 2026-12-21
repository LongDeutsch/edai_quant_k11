# Hướng Dẫn Hạ Tầng & IaC (`quant_edai` trên GCP)

> Tài liệu vận hành từng bước theo lộ trình [rubic/plan_iac.md](../rubic/plan_iac.md), viết theo phong cách thực hành từng lệnh kèm giải thích của `guide_iac`:
> - **Giai đoạn 0:** Chuẩn bị môi trường local (`terraform`, `ansible` ngoài `.venv`, collections) & xác thực GCP (`ADC`, Service Account quyền tối thiểu, SSH key, GCS Remote State bucket).
> - **Giai đoạn 1:** Xây dựng & vận hành **5 Terraform Modules** (`network`, `storage`, `artifact_registry`, `compute_vm`, `gke`) + composition `environments/prod/`.
> - **Giai đoạn 2 (Cách 1):** Cầu nối **Terraform → Ansible** bằng **GCP Dynamic Inventory** (`inventory.gcp.yml` lọc theo GCP labels `managed_by=ansible` & `project=quant-edai`).
> - **Giai đoạn 3:** Clean Serving Image (`Dockerfile.serving`) & **3 Ansible Roles** idempotent (`common_hardening`, `docker_install`, `quant_stack_deploy` + bootstrap GCS → Redis).
> - **Giai đoạn 4:** Tích hợp 13 lệnh vận hành thống nhất vào `Makefile` (`make/10_iac.mk`, khớp Rubric `M2-42`/`M2-43`) và script quét chống quên tắt tài nguyên GCP (`scripts/ops/gcp_cleanup_check.sh`).
> - **Giai đoạn 5:** Manifest riêng cho GKE (`infra/k8s/gke/feature_fetch_api_gke.yaml`), thu thập bằng chứng live vào `evidence/iac/`, dọn dẹp tài nguyên & tài liệu kiến trúc [`docs/IAC_GCP_ARCHITECTURE.md`](../docs/IAC_GCP_ARCHITECTURE.md).
> - **Batch A (Production Hardening):** Gia cố toàn diện A1–A6 (Cloud SDK tự cài trên Ubuntu 22.04, khóa cổng `8000` + `FEATURE_API_KEY` fail-closed miễn trừ `/health*`, GCS versioning + `objectViewer`, `pd-balanced` 40 GB + snapshot gắn đĩa, xóa firewall `0-65535`, GKE `REGULAR` + `master_authorized_networks`, `redis.conf` 0600, `mem_limit`, immutable git SHA tag).
> - **Batch B (LLM Gateway + Chatbot UI + NGINX Ingress):** Triển khai `AgentGateway v1.7.0` trên GKE → OpenAI API (`gpt-4o-mini`), Chatbot UI độc lập (`chatbot_app.py` / `Dockerfile.dashboard`) nối Feature API liên namespace, và `ingress-nginx` (HTTPS TLS + Basic Auth + Rate Limit `429` + WebSocket 180s).

---

## 1. Cấu Trúc Thư Mục `infra/` & Tích Hợp `Makefile` (Giai Đoạn 0 – 5 & Batch A)

```text
docs/IAC_GCP_ARCHITECTURE.md                   # Giai đoạn 5: Tài liệu kiến trúc IaC, bảng chi phí & bằng chứng
make/10_iac.mk                                 # Giai đoạn 4 & Batch A: 13 lệnh Makefile (immutable git SHA tag, 401/200 verify)
scripts/ops/gcp_cleanup_check.sh               # Giai đoạn 4: Quét 6 nhóm tài nguyên GCP chống phát sinh phí

infra/
├── README.md                                  # Tài liệu vận hành & kiểm tra IaC (file này)
├── iac/                                       # Scripts chuẩn bị, demo GKE, thu thập evidence & tự kiểm tra
│   ├── 00-env.sh.example                      # Mẫu biến môi trường dùng chung (copy -> 00-env.sh)
│   ├── setup-gcp-prereqs.sh                   # Giai đoạn 0: bật 5 APIs, SA, SSH key, GCS State bucket (+ public-access-prevention)
│   ├── deploy-gke-demo.sh                     # Giai đoạn 5 & Batch A: Deploy pod GKE (immutable tag, K8s Secret, no eval, 401/200)
│   ├── collect-phase5-evidence.sh             # Giai đoạn 5 & Batch A: Thu thập bằng chứng offline & live vào evidence/iac/
│   ├── verify-phase0.sh .. verify-phase5.sh   # Script tự kiểm tra từng giai đoạn
│   └── verify-batch-a.sh                      # Tự kiểm tra toàn bộ Batch A (A1-A6 + chạy gộp Phase 1-5)
├── k8s/gke/
│   └── feature_fetch_api_gke.yaml             # Giai đoạn 5: Manifest GKE riêng (ClusterIP, K8s Secret REDIS_URL)
├── terraform/                                 # Giai đoạn 1: 5 Terraform Modules & Prod Composition
│   ├── modules/{network,storage,artifact_registry,compute_vm,gke}/
│   └── environments/prod/
├── ansible/                                   # Giai đoạn 2 & 3: Dynamic Inventory, 3 Roles & Playbooks
│   ├── ansible.cfg                            # Trỏ mặc định tới inventory.gcp.yml, bật gcp_compute & pipelining
│   ├── inventory.gcp.yml.example              # Mẫu GCP Dynamic Inventory lọc theo labels
│   ├── group_vars/
│   │   ├── all.yml                            # Biến cấu hình không nhạy cảm (app_dir, log rotation, AR/GCS)
│   │   └── vault.yml.example                  # Mẫu mật khẩu Postgres/ClickHouse/Redis (dùng ansible-vault)
│   ├── playbooks/
│   │   ├── site.yml                           # Playbook chính gọi 3 roles theo thứ tự
│   │   └── healthcheck.yml                    # Kiểm tra containers, /health & /v1/features/AAPL
│   ├── roles/
│   │   ├── common_hardening/                  # Role 1: apt cache, swap 2GB, sysctl & UFW
│   │   ├── docker_install/                    # Role 2: Docker CE, Compose v2, log rotation, Artifact Registry auth
│   │   └── quant_stack_deploy/                # Role 3: .env (0600), Compose stack (Redis AOF+requirepass), GCS->Redis bootstrap
│   └── scripts/
│       └── render-gcp-inventory.sh            # Sinh inventory.gcp.yml từ 00-env.sh / gcloud / terraform output
├── docker/
│   ├── Dockerfile.serving                     # Giai đoạn 3: Multi-stage image sạch mock cho api_feature_fetch
│   └── ...                                    # Các Dockerfile hiện có (generator, flink, kserve, postgres-init)
├── k8s/                                       # Manifests Kind / KServe / KFP hiện có
├── agentgateway/                              # Cấu hình Stack 8B AgentGateway v1.7.0
├── docker-compose.yml                         # Full Data Platform Compose stack
├── docker-compose.trading-lite.yml            # Lightweight stack (Kafka, Postgres, Redis, ClickHouse)
└── docker-compose.datahub.yml                 # DataHub GMS + OpenSearch + Frontend
```

### Sơ đồ luồng vận hành Giai đoạn 0

```text
  [1] Cài Ansible ngoài .venv + Collections (google.cloud, community.docker)
        │
        ▼
  [2] Đăng nhập GCP (gcloud auth login + application-default login)
        │
        ▼
  [3] Nạp biến môi trường:  cp 00-env.sh.example 00-env.sh && source infra/iac/00-env.sh
        │
        ▼
  [4] Bootstrap GCP 1 lệnh: bash infra/iac/setup-gcp-prereqs.sh
        │   • Bật 5 APIs (compute, container, artifactregistry, storage, iam)
        │   • Tạo SA quant-ansible-inv-sa (roles/compute.viewer) -> ~/iac-secrets/
        │   • Kiểm tra / tạo ~/.ssh/id_ed25519
        │   • Tạo GCS Bucket gs://<project-id>-quant-tf-state (--versioning)
        ▼
  [5] Tự kiểm tra:          bash infra/iac/verify-phase0.sh --live
                            bash scripts/security/scan_secrets.sh --staged
```

---

## 2. Hướng Dẫn Triển Khai Từng Bước

### Bước 0.1: Cài Đặt Ansible Tách Biệt Khỏi `.venv` & Cài Collections

#### Mục đích
Cài `ansible-core` kèm `google-auth` và `requests` bên ngoài `.venv` của dự án `quant_edai` để tránh bị `uv sync --extra dev` ghi đè hoặc làm phình dependency ứng dụng quant. Sau đó cài 2 collections bắt buộc cho GCP Dynamic Inventory và Docker Compose v2.

#### Command
```bash
# Cách 1 (Khuyên dùng — nhanh, cô lập hoàn toàn, tự đóng gói google-auth + requests):
uv tool install --with google-auth --with requests ansible-core

# (Cách 2 thay thế qua Homebrew nếu muốn dùng bản full):
# brew install ansible

# Cài 2 Ansible Galaxy collections cần thiết cho Giai đoạn 2 & 3
ansible-galaxy collection install google.cloud community.docker

# Kiểm tra nhanh
which ansible
ansible --version | head -n 3
ansible-galaxy collection list | grep -E "google\.cloud|community\.docker"
```

#### Giải thích command
- `uv tool install --with google-auth --with requests ansible-core`: Cài `ansible-core` vào môi trường cô lập tại `~/.local/share/uv/tools/` và expose CLI ở `~/.local/bin/` (không chạm `.venv/` của repo). Cờ `--with` gắn sẵn `google-auth` + `requests` vào đúng Python interpreter của Ansible để plugin `google.cloud.gcp_compute` gọi được GCP API.
- `ansible-galaxy collection install google.cloud community.docker`: Tải collection `google.cloud` (Dynamic Inventory theo GCP labels) và `community.docker` (module `docker_compose_v2` đảm bảo idempotency `changed=0`).

---

### Bước 0.2: Xác Thực GCP Cho `gcloud` & Terraform (ADC)

#### Mục đích
Cấp quyền đăng nhập cho CLI `gcloud` và tạo tệp **Application Default Credentials (ADC)** để Terraform tự động gọi GCP REST API mà không cần hardcode mật khẩu hay key JSON trong code.

#### Command
```bash
# 1. Đăng nhập tài khoản Google Cloud (cần thiết nếu phiên cũ đã hết hạn)
gcloud auth login

# 2. Tạo/làm mới tệp ADC cho Terraform
gcloud auth application-default login

# 3. Kiểm tra Project ID hiện tại
gcloud config get-value project
# Nếu chưa chọn đúng project, đặt lại bằng:
# gcloud config set project <YOUR_PROJECT_ID>
```

#### Giải thích command
- `gcloud auth login`: Xác thực cho các lệnh `gcloud` (bật API, tạo SA, tạo bucket GCS).
- `gcloud auth application-default login`: Lưu token chuẩn tại `~/.config/gcloud/application_default_credentials.json` để Terraform tự đọc khi chạy `terraform plan` / `apply`.
- `gcloud config get-value project`: In ra `PROJECT_ID` đang active (chữ thường + số + dấu `-`, dùng xuyên suốt IaC).

---

### Bước 0.3: Cấu Hình & Nạp Biến Môi Trường (`00-env.sh`)

#### Mục đích
Gom toàn bộ thông số dùng chung (`PROJECT_ID`, `REGION`, `ZONE`, tên Service Account, đường dẫn key và tên GCS State Bucket) vào một file local duy nhất (file `infra/iac/00-env.sh` đã được `.gitignore` chặn commit).

#### Command
```bash
# 1. Tạo file biến local từ bản mẫu
cp infra/iac/00-env.sh.example infra/iac/00-env.sh

# 2. Mở infra/iac/00-env.sh và sửa PROJECT_ID thành Project ID của bạn
# (ví dụ: export PROJECT_ID="my-k8s-lab-2026-516613")

# 3. Nạp biến vào terminal hiện tại (dùng 'source', không dùng 'bash')
source infra/iac/00-env.sh
```

#### Giải thích command
- `cp ... 00-env.sh`: Tạo bản cấu hình riêng của máy bạn; chỉ commit `00-env.sh.example` lên Git.
- `source infra/iac/00-env.sh`: Nạp trực tiếp các biến `export` vào shell hiện tại để các script ở Bước 0.4 và 0.6 đọc được.

---

### Bước 0.4: Chuẩn Bị Tài Nguyên Nền Trên GCP (APIs, Least-Privilege SA, SSH Key, GCS State Bucket)

#### Mục đích
Chuẩn bị 4 điều kiện tiên quyết trên GCP với nguyên tắc **quyền tối thiểu** và **không tốn phí nhàn rỗi**:
1. Bật 5 GCP APIs (`compute`, `container`, `artifactregistry`, `storage`, `iam`).
2. Tạo Service Account `quant-ansible-inv-sa` **chỉ có quyền đọc (`roles/compute.viewer`)** cho Ansible Dynamic Inventory và lưu key ngoài Git (`~/iac-secrets/quant-ansible-inv-sa.json`, quyền `chmod 600`).
3. Kiểm tra / tạo mới cặp khóa SSH Ed25519 (`~/.ssh/id_ed25519`).
4. Tạo GCS Bucket `gs://<project-id>-quant-tf-state` tại `asia-southeast1` với `--uniform-bucket-level-access` và bật `--versioning` để lưu Terraform Remote State.

#### Command (Chạy tự động 1 lệnh — Idempotent)
```bash
source infra/iac/00-env.sh
bash infra/iac/setup-gcp-prereqs.sh
```

<details>
<summary>Xem chi tiết từng lệnh <code>gcloud</code> bên trong <code>setup-gcp-prereqs.sh</code> (nếu muốn chạy/hiểu từng bước rời)</summary>

```bash
# 1. Bật 5 GCP APIs
gcloud services enable \
  compute.googleapis.com \
  container.googleapis.com \
  artifactregistry.googleapis.com \
  storage.googleapis.com \
  iam.googleapis.com \
  --project="$PROJECT_ID"

# 2. Tạo Service Account quyền tối thiểu (roles/compute.viewer) cho Ansible Dynamic Inventory
gcloud iam service-accounts create "$ANSIBLE_SA_NAME" \
  --display-name="Quant EDAI Ansible Dynamic Inventory (Read-Only)" \
  --project="$PROJECT_ID"

gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:${ANSIBLE_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com" \
  --role="roles/compute.viewer"

mkdir -p ~/iac-secrets && chmod 700 ~/iac-secrets
gcloud iam service-accounts keys create "$SA_KEY_PATH" \
  --iam-account="${ANSIBLE_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com" \
  --project="$PROJECT_ID"
chmod 600 "$SA_KEY_PATH"

# 3. Kiểm tra / tạo SSH Key Ed25519
ls -la ~/.ssh/id_ed25519.pub || ssh-keygen -t ed25519 -C "quant-edai-iac" -f ~/.ssh/id_ed25519 -N ""

# 4. Tạo GCS Bucket cho Terraform Remote State & bật versioning
gcloud storage buckets create "gs://${TF_STATE_BUCKET}" \
  --project="$PROJECT_ID" \
  --location="$REGION" \
  --uniform-bucket-level-access
gcloud storage buckets update "gs://${TF_STATE_BUCKET}" --versioning
```

</details>

---

### Bước 0.5: Kiểm Tra Bảo Mật `.gitignore` & Gitleaks

#### Mục đích
Đảm bảo không bao giờ commit nhầm `*.tfstate*`, `*.tfvars`, `backend.tf`, `tfplan`, `00-env.sh`, `secrets/*.json`, `inventory.ini` hay `inventory.gcp.yml` lên Git, và xác nhận `Gitleaks` trả về `0 findings`.

#### Command
```bash
# 1. Kiểm tra .gitignore đã chặn đúng các file nhạy cảm chưa
git check-ignore -v \
  terraform.tfstate \
  infra/terraform/environments/prod/terraform.tfvars \
  infra/terraform/environments/prod/backend.tf \
  infra/iac/00-env.sh \
  infra/ansible/secrets/gcp-sa-key.json \
  infra/ansible/inventory.ini \
  infra/ansible/inventory.gcp.yml

# 2. Chạy Gitleaks trên các file đã stage (yêu cầu Docker daemon đang bật)
bash scripts/security/scan_secrets.sh --staged
```

#### Giải thích command
- `git check-ignore -v ...`: In ra đúng dòng trong `.gitignore` đang chặn từng file nhạy cảm.
- `scan_secrets.sh --staged`: Quét staged changes bằng `zricethezav/gitleaks:v8.21.2` và trả mã lỗi khác `0` nếu phát hiện bất kỳ chuỗi secret nào.

---

## 3. Tự Kiểm Tra Toàn Bộ Giai Đoạn 0 (Checklist)

Sau khi hoàn tất các bước trên, chạy script kiểm tra tự động:

```bash
# 1. Kiểm tra phần local (CLI, Ansible ngoài .venv, collections, .gitignore, 3 tệp xác thực)
bash infra/iac/verify-phase0.sh

# 2. Kiểm tra đầy đủ cả local + tài nguyên thật trên GCP (5 APIs, SA, GCS State Bucket versioning)
source infra/iac/00-env.sh
bash infra/iac/verify-phase0.sh --live
```

**Kết quả mong đợi:**
- Chế độ local (`verify-phase0.sh`): toàn bộ mục `[OK]`, `0 chưa đạt`.
- Chế độ live (`verify-phase0.sh --live`): tất cả 5 APIs, Service Account `quant-ansible-inv-sa`, và GCS Bucket `gs://<project-id>-quant-tf-state` (`versioning=True`) đều `[OK]`, `0 chưa đạt`.

> **Lưu ý chi phí:** Giai đoạn 0 chỉ bật APIs, tạo Service Account và 1 GCS Bucket rỗng — **chi phí thực tế = \$0.00**. Chưa có VM hay GKE nào được khởi tạo ở giai đoạn này.

---

## 4. Giai Đoạn 1: Xây Dựng & Vận Hành Terraform Modules (GCP Provisioning)

### Mục đích & Cách code Terraform vận hành

Thay vì nhét toàn bộ tài nguyên GCP vào 1 file `main.tf` duy nhất, `infra/terraform/` tách rạch ròi **5 Modules theo từng service** (`modules/`) và phần lắp ghép môi trường (`environments/prod/`):

```text
  environments/prod/main.tf
       ├──► module.network           (Custom VPC + Subnet + Secondary Pod/Service CIDR + Strict Firewall)
       ├──► module.storage           (GCS Lakehouse Bucket: uniform access + lifecycle 30 ngày)
       ├──► module.artifact_registry (Docker Repo + cleanup policy giữ tối đa 5 phiên bản)
       ├──► module.compute_vm        (Ubuntu 22.04 Spot VM + Dedicated SA + labels managed_by=ansible)
       └──► module.gke [count=0|1]   (Zonal VPC-Native GKE + Spot Node Pool 30GB — bật qua enable_gke=true)
```

**Điểm bảo mật & kiểm soát ngân sách tích hợp sẵn:**
- **SSH (`22`)** chỉ mở cho `admin_cidr` (`/32` của bạn) — `variables.tf` chặn cứng nếu điền `0.0.0.0/0`.
- **Redis (`6379`)** không bao giờ mở ra internet; chỉ mở nội bộ VPC cho cả **Primary Subnet CIDR + GKE Secondary Pod CIDR**.
- **`enable_gke = false` mặc định** giúp test nhanh VM + VPC + GCS + Artifact Registry (~45 giây) trước khi bật GKE (~5–7 phút).

---

### Bước 1.1: Kiểm Tra Offline Trước Khi Chạm GCP (Chi Phí \$0.00)

#### Mục đích
Xác minh toàn bộ 5 modules và `environments/prod/` đúng chuẩn định dạng HCL, không lỗi cú pháp/tham chiếu và giữ đủ guardrails bảo mật trước khi tạo bất kỳ tài nguyên GCP nào.

#### Command
```bash
# Chạy 1 lệnh tự kiểm tra toàn bộ Giai đoạn 1 (fmt + init -backend=false + validate + guardrails)
bash infra/iac/verify-phase1.sh
```

#### Giải thích command
- `terraform -chdir=infra/terraform fmt -check -recursive`: Kiểm tra format HCL chuẩn trên cả `modules/` và `environments/`.
- `terraform -chdir=infra/terraform/environments/prod init -backend=false`: Tải provider `hashicorp/google (~> 5.0)` mà chưa cần kết nối GCS Remote State.
- `terraform -chdir=infra/terraform/environments/prod validate`: Kiểm tra cú pháp, kiểu biến và liên kết output giữa 5 modules.

---

### Bước 1.2: Cấu Hình Remote State (`backend.tf`) & Biến (`terraform.tfvars`)

#### Mục đích
Tạo 2 file cấu hình local từ bản mẫu (cả 2 đều đã được `.gitignore` chặn commit lên Git) để trỏ về **GCS Remote State Bucket** vừa tạo ở Giai đoạn 0 và điền IP `/32` thật của bạn.

#### Command
```bash
cd infra/terraform/environments/prod

# 1. Tạo backend.tf từ bản mẫu và thay PROJECT_ID thật
cp backend.tf.example backend.tf
# Mở backend.tf sửa: bucket = "<YOUR_PROJECT_ID>-quant-tf-state"

# 2. Tạo terraform.tfvars từ bản mẫu
cp terraform.tfvars.example terraform.tfvars

# 3. Lấy nhanh các giá trị cần điền vào terraform.tfvars:
gcloud config get-value project      # -> điền vào project_id
whoami                               # -> điền vào ssh_user
# admin_cidr không cần điền tay: make iac-plan / iac-apply / iac-deploy
# sẽ tự lấy IPv4 local bằng curl -4 và ghi thành <IPv4>/32
```

#### Giải thích command
- `backend.tf`: Lưu `terraform.tfstate` tập trung trên GCS Bucket có versioning + state locking thay vì lưu local.
- `admin_cidr`: Mỗi lần `make iac-plan`, `make iac-apply`, `make iac-deploy` sẽ chạy `infra/iac/refresh-admin-cidr.sh` để lấy IPv4 public hiện tại của máy bạn và khóa SSH (`22`) / Feature API (`8000`) / GKE API về đúng `/32` đó.

---

### Bước 1.3: Chạy Vòng Đời Terraform (`init` → `plan` → `apply` → `output`)

#### Mục đích
Xem trước toàn bộ tài nguyên sắp tạo (`plan`), sau đó dựng hạ tầng thật trên GCP (`apply`) và kiểm tra các giá trị đầu ra (`output`) sẽ bàn giao cho Ansible ở Giai đoạn 2.

#### Command
```bash
cd infra/terraform/environments/prod

# 1. Khởi tạo provider & kết nối GCS Remote State
terraform init

# 2. Xem trước thay đổi và lưu kế hoạch (mặc định enable_gke = false -> dựng VPC, GCS, AR, Spot VM)
terraform plan -out=tfplan

# 3. Thực thi dựng hạ tầng (mất ~45–60 giây)
terraform apply tfplan

# 4. Xem toàn bộ outputs (IP public/private của VM, Lakehouse bucket, Artifact Registry URL...)
terraform output
terraform state list
```

#### Giải thích command
- `terraform plan -out=tfplan`: In danh sách tài nguyên `+` (tạo mới), `~` (sửa), `-` (xóa) và lưu snapshot kế hoạch vào `tfplan` để `apply` chạy đúng những gì bạn đã duyệt.
- `terraform output`: In các đầu ra quan trọng như `vm_external_ip`, `vm_internal_ip`, `artifact_repo_url`, `lakehouse_bucket`.
- `terraform state list`: Liệt kê mọi tài nguyên đang nằm trong GCS Remote State.

---

### Bước 1.4: (Tùy Chọn) Bật GKE Zonal Cluster Khi Cần Demo K8s

#### Mục đích
Bật thêm module `gke` (1 Zonal Cluster miễn phí control plane + Spot Node Pool `e2-medium`, disk 30 GB, autoscale `0..2`) mà không cần sửa file code nào.

#### Command
```bash
cd infra/terraform/environments/prod

# Xem trước & dựng thêm GKE Zonal Cluster (~5–7 phút)
terraform plan -var="enable_gke=true" -out=tfplan-gke
terraform apply tfplan-gke

# Lấy lệnh kết nối kubectl từ output và kiểm tra nodes
eval "$(terraform output -raw gke_get_credentials_cmd)"
kubectl get nodes
```

---

### Bước 1.5: Dọn Dẹp Tài Nguyên Ngay Sau Khi Kiểm Chứng (Tránh Trừ Tiền Trial)

#### Mục đích
Xóa sạch toàn bộ tài nguyên tính phí (VM, GKE, Firewall, VPC, Artifact Registry, Lakehouse Bucket) chỉ trong **1 lệnh** nhờ Terraform State.

#### Command
```bash
cd infra/terraform/environments/prod

# Xóa toàn bộ tài nguyên trong state
terraform destroy

# Kiểm tra lại trên GCP đảm bảo không còn VM hay GKE chạy sót
gcloud compute instances list
gcloud container clusters list
```

> **Lưu ý:** Lệnh `terraform destroy` chỉ xóa tài nguyên do `environments/prod` quản lý; **GCS Bucket lưu Terraform Remote State** (`gs://<project-id>-quant-tf-state` tạo ở Giai đoạn 0) vẫn được giữ nguyên (chi phí < \$0.01/tháng) để tái sử dụng cho các lần chạy sau.

---

## 5. Giai Đoạn 2: Cầu Nối Terraform → Ansible (Cách 1: GCP Dynamic Inventory)

### Mục đích & Cơ chế vận hành

Thay vì chép tay địa chỉ IP mỗi lần `terraform apply` tạo lại VM (Spot VM có Ephemeral IP thay đổi sau mỗi lần dựng), **GCP Dynamic Inventory** cho phép Ansible **tự động truy vấn GCP Compute API** bằng Service Account quyền chỉ đọc (`roles/compute.viewer`) và lọc đúng các VM mang 2 nhãn do Terraform đóng dấu:

```text
  [Terraform: module.compute_vm]
       │  Tạo VM + gắn SSH Public Key + gắn nhãn:
       │    labels = { managed_by = "ansible", project = "quant-edai" }
       ▼
  [GCP Compute Engine API]
       ▲
       │  Query tự động qua plugin google.cloud.gcp_compute
       │  (dùng ~/iac-secrets/quant-ansible-inv-sa.json — quyền compute.viewer)
       │
  [Ansible: infra/ansible/inventory.gcp.yml]
       │  • Lọc: status=RUNNING, labels.managed_by=ansible, labels.project=quant-edai
       │  • Gom nhóm: @quant_servers
       │  • Tự ánh xạ: ansible_host (External IP) & vm_internal_ip (Private IP)
       ▼
  [ansible-inventory --graph]  ──►  [ansible quant_servers -m ping]  ──►  PONG!
```

---

### Bước 2.1: Kiểm Tra Cấu Hình Offline (Chi Phí \$0.00)

#### Mục đích
Xác minh `ansible.cfg`, `inventory.gcp.yml.example`, plugin `google.cloud.gcp_compute`, sự khớp nhãn giữa Terraform ↔ Ansible, và quy tắc `.gitignore` trước khi kết nối GCP.

#### Command
```bash
bash infra/iac/verify-phase2.sh
```

#### Giải thích command
- `verify-phase2.sh`: Tự động kiểm tra cú pháp YAML/Bash, xác nhận `ansible.cfg` trỏ mặc định tới `inventory.gcp.yml`, plugin `google.cloud.gcp_compute` đã nạp, và labels giữa `module.compute_vm` ↔ `inventory.gcp.yml.example` khớp 100%.

---

### Bước 2.2: Sinh File `infra/ansible/inventory.gcp.yml` Từ Biến Môi Trường

#### Mục đích
Tạo file `infra/ansible/inventory.gcp.yml` thật trên máy local (file này đã bị `.gitignore` chặn commit) với đúng `PROJECT_ID`, `ZONE`, đường dẫn key SA `~/iac-secrets/quant-ansible-inv-sa.json` và `ssh_user` khớp với Terraform.

#### Command
```bash
# 1. Nạp biến môi trường đã cấu hình ở Giai đoạn 0
source infra/iac/00-env.sh

# 2. Sinh tự động infra/ansible/inventory.gcp.yml (chmod 600)
bash infra/ansible/scripts/render-gcp-inventory.sh
```

#### Giải thích command
- `render-gcp-inventory.sh`: Đọc `PROJECT_ID`, `ZONE`, `SA_KEY_PATH`, `SSH_KEY_PATH` từ `00-env.sh` và tự dò `ssh_user` từ `terraform output -raw ssh_user` (hoặc fallback `whoami`), sau đó tạo `infra/ansible/inventory.gcp.yml` với cú pháp Jinja2 chuẩn cho `ansible-core 2.22+`.

---

### Bước 2.3: Kiểm Tra Tự Động Nhận Diện VM & Kết Nối SSH (`ping`)

#### Mục đích
Xác nhận Ansible đã tự phát hiện VM do Terraform tạo vào nhóm `quant_servers` và có thể SSH vào VM không cần mật khẩu.

#### Command
```bash
cd infra/ansible

# 1. Xem cây nhóm host mà Ansible phát hiện trực tiếp từ GCP
ansible-inventory --graph

# 2. Xem chi tiết biến đã ánh xạ (ansible_host, vm_internal_ip, ansible_user)
ansible-inventory --list

# 3. Kiểm tra kết nối SSH + Python tới VM (đợi ~15-30s sau terraform apply để sshd khởi động xong)
ansible quant_servers -m ping
```

#### Giải thích command
- `ansible-inventory --graph`: Nếu VM đang chạy, sẽ in ra `@quant_servers` chứa `quant-edai-app-vm`. (Nếu VM chưa bật, danh sách sẽ trống nhưng **không báo lỗi xác thực**.)
- `ansible quant_servers -m ping`: SSH vào VM bằng `~/.ssh/id_ed25519` và trả về `"ping": "pong"` — xác nhận cầu nối Terraform → Ansible đã thông suốt 100%, sẵn sàng cho Giai đoạn 3 (Ansible Roles).

---

### Bước 2.4: Tự Kiểm Tra Toàn Bộ Giai Đoạn 2 (Live)

```bash
# Chạy kiểm tra đầy đủ cả cấu hình offline + truy vấn GCP API + SSH ping
bash infra/iac/verify-phase2.sh --live
```

> **Mẹo xử lý lỗi thường gặp khi chạy `--live`:**
> - **`Connection refused` / `Connection timed out`:** Chạy `make iac-refresh-admin-cidr` rồi `make iac-deploy` để khóa lại SSH theo IPv4 local hiện tại, hoặc đợi thêm 15–30 giây sau `terraform apply` để `sshd` trên Ubuntu 22.04 khởi động xong.
> - **`403 Forbidden` khi gọi `ansible-inventory --graph`:** Kiểm tra lại `~/iac-secrets/quant-ansible-inv-sa.json` đã được gắn quyền `roles/compute.viewer` ở Giai đoạn 0 (`bash infra/iac/setup-gcp-prereqs.sh`).

---

## 6. Giai Đoạn 3: Clean Serving Image & 3 Ansible Roles Triển Khai `quant_edai`

### Mục đích & Luồng vận hành

Giai đoạn 3 đưa toàn bộ stack nhẹ `quant_edai` (Kafka, Postgres, ClickHouse, Redis bền vững có mật khẩu + FastAPI `api_feature_fetch` sạch mock) lên Compute Engine VM một cách **idempotent 100%** (chạy lần 2 phải đạt `changed=0, failed=0`) kèm dữ liệu thật từ GCS Lakehouse bucket:

```text
  [1] Local: Build & Push infra/docker/Dockerfile.serving (--platform linux/amd64) -> Artifact Registry
  [2] Local: Upload Gold Parquet -> gs://<project-id>-quant-lakehouse/gold_features/...
  [3] Local: Tạo & mã hóa infra/ansible/group_vars/vault.yml (ansible-vault encrypt)
        │
        ▼
  [4] ansible-playbook playbooks/site.yml
        ├── Role 1: common_hardening    -> apt cache 1h, swap 2GB (creates: /swapfile), sysctl, UFW
        ├── Role 2: docker_install      -> Docker CE + Compose v2, log rotation (10m x 3), AR auth qua VM SA
        └── Role 3: quant_stack_deploy  -> render .env (0600) + docker-compose.vm.yml
                                           • Postgres/ClickHouse/Kafka bind 127.0.0.1
                                           • Redis: --appendonly yes --requirepass, bind 127.0.0.1 + VM Private IP
                                           • FastAPI (:8000): pull Dockerfile.serving, nối REDIS_URL
                                           • Kiểm tra DBSIZE -> nếu 0 thì gcloud storage cp + materialize vào Redis
                                           • Xác minh GET /health (200) & GET /v1/features/AAPL (200)
```

---

### Bước 3.1: Kiểm Tra Offline Trước Khi Deploy (Chi Phí \$0.00)

#### Mục đích
Xác minh `Dockerfile.serving`, cấu trúc 3 roles + templates, cú pháp `site.yml` & `healthcheck.yml` (`--syntax-check`) và các guardrail bảo mật/idempotency trước khi đụng VM thật.

#### Command
```bash
bash infra/iac/verify-phase3.sh
```

#### Giải thích command
- `verify-phase3.sh`: Chạy `ansible-playbook -i localhost, --syntax-check` trên cả 2 playbook và kiểm tra tự động các quy tắc bắt buộc (`Dockerfile.serving` không dính `mock_kserve_v2`/`models/*.joblib`, dùng `community.docker.docker_compose_v2`, Redis `--requirepass` + `REDISCLI_AUTH`, và kiểm tra `DBSIZE` để giữ `changed=0`).

---

### Bước 3.2: Build & Push Image `Dockerfile.serving` (`linux/amd64`) + Seed Gold Parquet Lên GCS

#### Mục đích
Đưa image `feature-api:v1` chuẩn kiến trúc `linux/amd64` lên Artifact Registry và đưa file Gold Parquet thật lên GCS Lakehouse bucket để VM kéo về bằng Service Account (không cần `gcsfs`).

#### Command
```bash
source infra/iac/00-env.sh
AR_REPO="${REGION}-docker.pkg.dev/${PROJECT_ID}/quant-edai"
LAKEHOUSE_BUCKET="${PROJECT_ID}-quant-lakehouse"

# 1. Cấu hình Docker local push lên Artifact Registry
gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet

# 2. Build đa kiến trúc (bắt buộc --platform linux/amd64 từ Mac Apple Silicon) & push
docker buildx build --platform linux/amd64 \
  -f infra/docker/Dockerfile.serving \
  -t "${AR_REPO}/feature-api:v1" \
  --push .

# 3. Upload Gold Parquet chuẩn lên GCS Lakehouse bucket (điều chỉnh đường dẫn local nếu cần)
# (Tìm nhanh file parquet hiện có: find /tmp/lakehouse_source data -name "feat_ticker_technical_indicators.parquet" 2>/dev/null)
gcloud storage cp <PATH_TO_LOCAL_GOLD_PARQUET> \
  "gs://${LAKEHOUSE_BUCKET}/gold_features/feat_ticker_technical_indicators.parquet"
```

#### Giải thích command
- `--platform linux/amd64`: Bắt buộc khi build từ Mac ARM64 đẩy lên GCP `e2-standard-2` (`x86_64`) để tránh lỗi `exec format error`.
- `gcloud storage cp`: Tải Gold Parquet lên bucket do `module.storage` tạo ở Giai đoạn 1.

---

### Bước 3.3: Tạo & Mã Hóa File Mật Khẩu Bằng `ansible-vault`

#### Mục đích
Tạo `infra/ansible/group_vars/vault.yml` (đã bị `.gitignore` chặn commit) chứa mật khẩu mạnh cho Postgres, ClickHouse và Redis, sau đó mã hóa bằng `ansible-vault`.

#### Command
```bash
# 1. Tạo file từ mẫu và điền mật khẩu mạnh thật (đổi hết các giá trị CHANGE_ME_...)
cp infra/ansible/group_vars/vault.yml.example infra/ansible/group_vars/vault.yml

# 2. Mã hóa file bằng Ansible Vault
ansible-vault encrypt infra/ansible/group_vars/vault.yml

# 3. (Tùy chọn) Lưu passphrase ngoài Git để chạy tự động không cần gõ lại
# echo "<your-vault-passphrase>" > ~/iac-secrets/ansible-vault-pass #nbhl2000 is vault pass
# chmod 600 ~/iac-secrets/ansible-vault-pass
```

---

### Bước 3.4: Chạy Playbook Triển Khai (2 Lần Liên Tiếp Chứng Minh Idempotency) & Kiểm Chứng Live

#### Mục đích
Chạy `site.yml` để harden VM, cài Docker CE, triển khai stack `quant_edai`, bootstrap dữ liệu GCS → Redis, sau đó chạy lại lần 2 để lấy bằng chứng **`changed=0, failed=0`** (Rubric R45) và xác nhận endpoint thật từ ngoài internet.

#### Command
```bash
source infra/iac/00-env.sh
cd infra/ansible

# 1. Chạy thử dry-run (--check) hoặc chạy triển khai lần 1
ansible-playbook playbooks/site.yml --ask-vault-pass
# (Nếu đã tạo ~/iac-secrets/ansible-vault-pass thì thay --ask-vault-pass bằng:
#  --vault-password-file ~/iac-secrets/ansible-vault-pass)

# 2. Chạy lại lần 2 ngay sau đó — kỳ vọng: changed=0, failed=0 (chứng minh Idempotency)
ansible-playbook playbooks/site.yml --ask-vault-pass

# 3. Chạy playbook healthcheck độc lập (containers + /health + /v1/features/AAPL)
ansible-playbook playbooks/healthcheck.yml

# 4. Kiểm chứng trực tiếp từ máy cá nhân qua External IP của VM
VM_IP="$(terraform -chdir=../terraform/environments/prod output -raw vm_external_ip)"
curl -s "http://${VM_IP}:8000/health" | jq .
curl -s "http://${VM_IP}:8000/v1/features/AAPL" | jq .
```

#### Giải thích command
- `site.yml` lần 2 ra `changed=0`: Chứng minh toàn bộ 3 roles (`apt cache_valid_time`, `creates: /swapfile`, `community.docker.docker_compose_v2`, kiểm tra `DBSIZE` trước khi bootstrap) đều lũy đẳng tuyệt đối.
- `curl http://${VM_IP}:8000/v1/features/AAPL`: Xác nhận hạ tầng không chỉ "sống vỏ" (`/health` = `200`) mà thực sự phục vụ dữ liệu feature thật đã materialize từ GCS vào Redis có mật khẩu.
- Nếu muốn ép nạp lại dữ liệu từ GCS khi Redis đã có key: thêm `-e force_bootstrap=true`.

---

## 7. Giai Đoạn 4: Vận Hành Thống Nhất Qua `Makefile` (`make/10_iac.mk`) & Quét Dọn Dẹp GCP

### Mục đích & Ý nghĩa

Thay vì phải `cd` qua lại giữa `infra/terraform/environments/prod` và `infra/ansible` rồi gõ tay các chuỗi cờ dài, Giai đoạn 4 gom toàn bộ vòng đời IaC vào [make/10_iac.mk](../make/10_iac.mk) (đã được include trong [Makefile](../Makefile) gốc) — chạy trực tiếp từ thư mục gốc `quant_edai/`, khớp đúng tên lệnh chấm điểm trong `docs/plan/RUBRIC_TRACKER.md` (`make tf-validate` cho **M2-42**, `make ansible-lint` cho **M2-43**).
B4 run: 
- gcloud auth login
- gcloud auth application-default login
- admin_cidr tự refresh: `make iac-refresh-admin-cidr` (hoặc để `make iac-deploy` tự chạy)
---

### Bảng Tra Cứu Nhanh 13 Lệnh `make` (Cheatsheet)

| Lệnh `make` | Nhóm | Chức năng | Mục đích / Ý nghĩa & Kết quả mang lại |
| :--- | :---: | :--- | :--- |
| `make tf-validate` | Terraform | Kiểm tra format HCL toàn bộ `infra/terraform/`, `init -backend=false` và `terraform validate` (0 đồng) | Chặn sớm lỗi cú pháp, sai biến/tham chiếu giữa 5 modules (VPC, GCS, AR, VM, GKE) trước khi gọi GCP API; kết quả là bộ code Terraform sạch, đúng chuẩn và sẵn sàng `plan`/`apply` |
| `make ansible-lint` | Ansible | Kiểm tra `--syntax-check` cho `site.yml` & `healthcheck.yml` (+ `ansible-lint` nếu có) (0 đồng) | Phát hiện lỗi YAML, sai tên role/task trong 3 roles cấu hình & triển khai VM trước khi SSH thật; kết quả là bộ playbook sạch lỗi, an toàn khi chạy lên server |
| `make iac-check` | Offline Gate | Chạy gộp `tf-validate` + `ansible-lint` + `scripts/security/scan_secrets.sh --staged` + `infra/iac/verify-batch-b.sh` | Làm cổng kiểm soát 1 lệnh trước khi commit/deploy, chặn tuyệt đối nguy cơ lọt mật khẩu/key lên Git; kết quả là toàn bộ IaC sẵn sàng chạy thật với `0 leaks` |
| `make iac-init` | Provision | Chạy `terraform init` kết nối GCS Remote State trong `infra/terraform/environments/prod` | Tải provider Google và gắn trạng thái hạ tầng lên GCS có versioning + state locking; kết quả là môi trường Terraform sẵn sàng lập kế hoạch, tránh xung đột state |
| `make iac-plan` | Provision | Refresh IPv4 local thành `admin_cidr`, rồi `terraform plan -out=tfplan` | Cho phép duyệt trước danh sách tài nguyên sắp tạo/sửa/xóa (`+`, `~`, `-`) với đúng IP máy bạn lúc plan |
| `make iac-apply` | Provision | Refresh IPv4 local, apply `tfplan` nếu còn khớp `admin_cidr`, rồi in `terraform output` | Khởi tạo hạ tầng GCP và khóa SSH/Feature API/GKE API về IPv4 local hiện tại |
| `make iac-push-image` | Artifact | Build `infra/docker/Dockerfile.serving` với `--platform linux/amd64` & push lên Artifact Registry | Đóng gói dịch vụ FastAPI sạch mock đúng kiến trúc `x86_64` cho GCP (tránh lỗi `exec format error` từ Mac ARM); kết quả là image `feature-api:v1` sẵn sàng cho VM & GKE pull |
| `make iac-seed-gcs` | Lakehouse | Tải Gold Parquet chuẩn lên GCS Lakehouse bucket (`IAC_GOLD_PARQUET=<path>` nếu muốn chỉ định tay) | Biến GCS thành nguồn dữ liệu chuẩn trên cloud thay cho thư mục local; kết quả là file Gold Parquet nằm sẵn trên `gs://<bucket>/gold_features/...` để VM bootstrap |
| `make iac-inventory` | Bridge | Sinh `infra/ansible/inventory.gcp.yml` và chạy `ansible-inventory --graph` | Tự động tìm IP Public/Private mới nhất của Spot VM qua GCP labels thay vì chép tay; kết quả là nhóm `@quant_servers` hiển thị đúng VM đang chạy |
| `make iac-deploy` | Deploy | Refresh IPv4 local, sync firewall nếu IP đổi, rồi chạy `ansible-playbook playbooks/site.yml` | Harden VM theo `admin_cidr` hiện tại, chạy stack `quant_edai` và nạp GCS → Redis; lần chạy 2 đạt `changed=0` |
| `make iac-verify` | Verify | Chạy `playbooks/healthcheck.yml` + `curl /health` & `curl /v1/features/AAPL` qua External IP của VM | Chứng minh hệ thống phục vụ dữ liệu thật end-to-end (không chỉ "sống vỏ"); kết quả là `200 OK` kèm feature thật của `AAPL` và latency thực tế |
| `make iac-destroy` | Cleanup | Teardown Ingress/LB trước, rồi `terraform destroy` xóa sạch tài nguyên GCP tính phí | Dừng toàn bộ máy ảo/GKE/Load Balancer ngay sau khi demo hoặc lấy evidence xong; kết quả là chi phí phát sinh về \$0, giữ an toàn ngân sách trial ≤ \$200 |
| `make iac-cleanup-check` | Budget Guard | Chạy [scripts/ops/gcp_cleanup_check.sh](../scripts/ops/gcp_cleanup_check.sh) quét 9 nhóm tài nguyên GCP (GKE, VM, Disk, External IP, Firewall, Bucket, Forwarding Rule, Target Pool, Backend Service) | Rà soát độc lập để phát hiện tài nguyên mồ côi (disk, IP tĩnh, VM, Load Balancer quên tắt) không nằm trong state; kết quả là bảng xác nhận sạch tài nguyên tính phí trên GCP |

---

### Bước 4.1: Tự Kiểm Tra Giai Đoạn 4 (Offline, Chi Phí \$0.00)

#### Command
```bash
# Kiểm tra đầy đủ make/10_iac.mk, gcp_cleanup_check.sh và chạy thật tf-validate, ansible-lint, iac-check
bash infra/iac/verify-phase4.sh
```

#### Giải thích command
- `verify-phase4.sh`: Xác nhận đủ 13 target trong `make/10_iac.mk`, đã include trong `Makefile` gốc, `gcp_cleanup_check.sh` có quyền thực thi, và chạy thật 3 gate `make tf-validate`, `make ansible-lint`, `make iac-check`.

---

### Bước 4.2: Quy Trình Chạy End-To-End Bằng `make` Từ Thư Mục Gốc `quant_edai/`

```bash
# 0. Kiểm tra offline trước khi chạm GCP (0 đồng)
make iac-check

# 1. Nạp biến môi trường & dựng hạ tầng GCP (mặc định enable_gke=false)
#    iac-plan / iac-apply tự refresh admin_cidr từ IPv4 local
source infra/iac/00-env.sh
make iac-init
make iac-plan
make iac-apply

# 2. Build/push clean serving image (linux/amd64) & đẩy Gold Parquet lên GCS
make iac-push-image
make iac-seed-gcs

# 3. Sinh Dynamic Inventory & triển khai 2 lần liên tiếp (lần 2 kỳ vọng changed=0)
make iac-inventory
make iac-deploy
make iac-deploy

# 4. Kiểm chứng live (containers + /health 200 + /v1/features/AAPL 200)
make iac-verify

# 5. Dọn dẹp sạch sau khi lấy xong evidence để bảo vệ ngân sách <= $200
#    make iac-destroy tự teardown Ingress/LB nếu Batch B đã deploy
make iac-destroy
make iac-cleanup-check
```

---

## 8. Giai Đoạn 5: Kiểm Chứng GKE, Thu Thập Bằng Chứng (`evidence/iac/`) & Dọn Dẹp Tài Nguyên

### Mục đích & Luồng kiểm chứng

Giai đoạn 5 khép kín toàn bộ vòng đời IaC từ kiểm chứng offline, triển khai pod trên **GKE Zonal Cluster** nối qua **Custom VPC Internal Firewall (`:6379`)** tới VM Redis có mật khẩu, xuất đầy đủ bằng chứng vào `evidence/iac/` để nộp bài, và **xóa sạch tài nguyên tính phí ngay sau khi thu thập xong**:

```text
  [1] Offline Gate (0 đồng):        bash infra/iac/verify-phase5.sh
  [2] Bật GKE Zonal (~5-7 phút):    terraform apply -var="enable_gke=true"
  [3] Deploy Pod GKE (ClusterIP):   bash infra/iac/deploy-gke-demo.sh
        └──► GKE Pod (1/1 Ready) ──(VPC :6379 + K8s Secret REDIS_URL)──► VM Redis ──► AAPL 200 OK
  [4] Xuất toàn bộ bằng chứng:      bash infra/iac/collect-phase5-evidence.sh --live
        └──► evidence/iac/{terraform_state_list.txt, ansible_idempotency_run.log, vm_live_verify.json, gke_live_verify.txt}
  [5] Dọn dẹp & chống quên tắt:     make iac-teardown-ingress && make iac-destroy && make iac-cleanup-check
```

---

### Bước 5.1: Kiểm Tra Offline & Xuất Bằng Chứng Offline (Chi Phí \$0.00)

#### Command
```bash
bash infra/iac/verify-phase5.sh
```

#### Giải thích command
- `verify-phase5.sh`: Kiểm tra `infra/k8s/gke/feature_fetch_api_gke.yaml` đúng chuẩn GKE (`ClusterIP`, `kserve-inference`, `secretKeyRef`, non-root `10001`), kiểm tra `docs/IAC_GCP_ARCHITECTURE.md` + link trong `README.md`, và chạy `collect-phase5-evidence.sh` chế độ offline tạo `evidence/iac/phase5_offline_check.log`.

---

### Bước 5.2: (Tùy Chọn) Bật GKE Zonal & Triển Khai Pod Nối VM Redis Qua Custom VPC

#### Mục đích
Chứng minh cụm **GKE Zonal VPC-Native** do Terraform tạo hoạt động thật, pull được image `Dockerfile.serving` từ Artifact Registry bằng GKE Service Account, và Pod GKE gọi xuyên **Custom VPC Internal Firewall (`:6379`)** đọc dữ liệu thật của `AAPL` từ Redis trên VM (không cần mở cổng `6379` ra internet và không tốn phí Memorystore).

#### Command
```bash
# 1. Bật GKE Zonal Cluster (mất ~5-7 phút; giữ nguyên VM đang chạy)
terraform -chdir=infra/terraform/environments/prod apply -var="enable_gke=true"

# 2. Deploy manifest GKE riêng (tạo namespace, K8s Secret REDIS_URL & pod ClusterIP) và tự kiểm chứng 1/1 Ready
bash infra/iac/deploy-gke-demo.sh
```

#### Giải thích command
- `deploy-gke-demo.sh`: Tự đọc `artifact_repo_url`, `vm_internal_ip`, `gke_get_credentials_cmd` từ Terraform output và giải mã `vault_redis_password` từ Ansible Vault để tạo K8s Secret `quant-redis-secret`, sau đó kiểm tra `/health/ready` và `/v1/features/AAPL` ngay từ bên trong GKE Pod.

---

### Bước 5.3: Thu Thập Toàn Bộ Bằng Chứng Live Vào `evidence/iac/`

#### Command
```bash
source infra/iac/00-env.sh
bash infra/iac/collect-phase5-evidence.sh --live
```

#### Giải thích command
- `collect-phase5-evidence.sh --live`: Tự động lưu `terraform_state_list.txt`, `terraform_outputs.json`, `ansible_idempotency_run.log` (chứng minh `changed=0, failed=0`), `vm_live_verify.json` (`/health` + `/v1/features/AAPL`), `gke_live_verify.txt` (`gcloud clusters`, `kubectl nodes/pods/svc`), và `phase5_evidence_summary.json`.

---

### Bước 5.4: Dọn Dẹp Sạch Tài Nguyên Ngay Sau Khi Lấy Bằng Chứng (Bắt Buộc)

#### Command
```bash
# Xóa Ingress/LB (nếu Batch B đã deploy), rồi GKE, VM, VPC, Firewall, Artifact Registry & Lakehouse Bucket
make iac-teardown-ingress
make iac-destroy

# Quét lại toàn bộ 9 nhóm tài nguyên GCP (kể cả Load Balancer) đảm bảo không còn tài nguyên chạy sót
make iac-cleanup-check
```

> **Kiểm tra tài liệu hoàn chỉnh:** Xem tổng quan kiến trúc, sơ đồ Mermaid và bảng chi phí tại [`docs/IAC_GCP_ARCHITECTURE.md`](../docs/IAC_GCP_ARCHITECTURE.md).

---

## 9. Batch A — Production Hardening: Kiểm Tra, Bật/Tắt Hạ Tầng & Destroy Trên GCP

### Mục đích & Tóm tắt những gì Batch A đã nâng cấp

Batch A gia cố toàn bộ hạ tầng từ mức lab sang mức **production nhỏ an toàn** mà vẫn giữ ngân sách GCP Trial ≤ \$200:
- **A1:** `common_hardening` tự cài `google-cloud-cli` (idempotent) trên Ubuntu 22.04 nếu thiếu.
- **A2:** Cổng `8000` mặc định chỉ mở cho `[admin_cidr]` (bỏ `0.0.0.0/0`); `FeatureFetchAPI` bắt buộc `X-API-Key` / `Bearer` trên Cloud (miễn trừ `/health`, `/health/ready`, `/health/live`).
- **A3:** Lakehouse bật `versioning` + chỉ xóa bản cũ (`ARCHIVED` sau 30 ngày), VM SA hạ quyền xuống `roles/storage.objectViewer`, boot disk `pd-balanced` 40 GB + gắn lịch snapshot hằng ngày, state bucket bật `--public-access-prevention`.
- **A4:** Xóa rule nội bộ `0-65535`; chỉ mở đích danh cổng theo tag (`22` cho `app+llm`, `8000`, `6379` Redis, `11434` Ollama, `ICMP`).
- **A5:** GKE bật `release_channel = REGULAR`, khóa `master_authorized_networks` về `admin_cidr`, tham số hóa `gke_deletion_protection`.
- **A6:** Redis đọc mật khẩu từ `/opt/quant_edai/redis.conf` (`0600`, ẩn khỏi `docker inspect`), `REDIS_URL` được `urlencode`, đặt `mem_limit`/`cpus` trên 5 container (~4.8 GB < 8 GB), immutable git SHA tag đi xuyên suốt 4 điểm, `StrictHostKeyChecking=accept-new`, bỏ `eval`, check `zone` thuộc `region`, hỗ trợ `ANSIBLE_GCP_AUTH_KIND=application` (ADC).

---

### Bước A.1: Kiểm Tra Tự Động Offline Toàn Bộ Batch A (Chi Phí \$0.00)

```bash
# 1. Tự kiểm tra tất cả guardrails A1 -> A6 và chạy gộp Phase 1 -> Phase 5 + Gitleaks
bash infra/iac/verify-batch-a.sh

# 2. Chạy unit test xác thực FEATURE_API_KEY (401/200 + miễn trừ /health*) & toàn bộ 229 unit tests
OMP_NUM_THREADS=1 .venv/bin/pytest tests/unit/test_feature_api_auth.py -v
OMP_NUM_THREADS=1 .venv/bin/pytest tests/unit/ -v
```

---

### Bước A.2: Cập Nhật File Bí Mật Local Trước Khi Bật GCP

Vì Batch A bổ sung `vault_feature_api_key` và siết `assert` chặn mọi mật khẩu mẫu `CHANGE_ME_*`, hãy cập nhật `vault.yml` (và mã hóa bằng `ansible-vault`):

```bash
# 1. Nếu vault.yml đang mã hóa -> mở sửa; nếu chưa mã hóa -> mở chỉnh trực tiếp rồi mã hóa
ansible-vault edit infra/ansible/group_vars/vault.yml
# (hoặc nếu chưa mã hóa: thêm dòng vault_feature_api_key: "<strong-random-key>" rồi chạy:)
# ansible-vault encrypt infra/ansible/group_vars/vault.yml

# 2. (Tùy chọn) Bật public-access-prevention cho bucket Terraform State đã tạo từ Giai đoạn 0
source infra/iac/00-env.sh
bash infra/iac/setup-gcp-prereqs.sh
```

---

### Bước A.3: Bật Các Module / Cấu Hình Hạ Tầng Liên Quan Trên GCP

Các module và chế độ vận hành trong `infra/terraform/environments/prod/` đều bật/tắt linh hoạt qua biến `-var` (không cần sửa code HCL):

| Kịch bản vận hành | Lệnh bật hạ tầng trên GCP | Ghi chú chi phí & bảo mật |
| :--- | :--- | :--- |
| **1. Production nhỏ — Chỉ VM + Data + Feature API (Khuyên dùng)** | `terraform -chdir=infra/terraform/environments/prod apply -var="enable_gke=false" -var="spot_vm=false"` | VM Standard (`e2-standard-2`, `pd-balanced` 40 GB + snapshot hằng ngày), cổng `8000` khóa về `admin_cidr` |
| **2. Test ngắn siêu tiết kiệm (Spot VM, không GKE)** | `terraform -chdir=infra/terraform/environments/prod apply -var="enable_gke=false" -var="spot_vm=true" -var="enable_disk_snapshot=false"` | Giảm ~65% phí VM khi chỉ test nhanh vài chục phút |
| **3. Bật thêm GKE Zonal (Feature API Pod trên K8s)** | `terraform -chdir=infra/terraform/environments/prod apply -var="enable_gke=true"` | GKE Control Plane Zonal miễn phí, khóa API về `admin_cidr`, `release_channel=REGULAR` |
| **4. GKE ổn định cho workload nền (sẵn cho Batch B AgentGateway)** | `terraform -chdir=infra/terraform/environments/prod apply -var="enable_gke=true" -var="gke_spot_nodes=false" -var="gke_min_nodes=1"` | Tránh Spot preempt hoặc scale về 0 làm gián đoạn Gateway |

Sau khi `apply` xong, triển khai & kiểm chứng end-to-end (dùng immutable git SHA tag tự động):

```bash
source infra/iac/00-env.sh

# 1. Build & push image theo git SHA hiện tại + đẩy Gold Parquet lên Lakehouse (có versioning)
make iac-push-image
make iac-seed-gcs

# 2. Sinh Dynamic Inventory (có thể thêm ANSIBLE_GCP_AUTH_KIND=application để dùng ADC không cần JSON key)
make iac-inventory

# 3. Triển khai lần 1 (cài Cloud SDK nếu thiếu, Docker, redis.conf 0600, mem_limit, FEATURE_API_KEY)
make iac-deploy

# 4. Chạy lại lần 2 -> kỳ vọng PLAY RECAP: changed=0, failed=0
make iac-deploy

# 5. Kiểm chứng live: /health (200 không cần key), /v1/features/AAPL không key (401) & có X-API-Key (200)
make iac-verify

# 6. Kiểm tra nhanh Redis không lộ mật khẩu trong `docker inspect` (kỳ vọng chỉ thấy redis.conf, không có mật khẩu)
cd infra/ansible && ansible quant_servers -b -m shell -a "docker inspect quant_redis --format '{{.Config.Cmd}}'" && cd ../..

# 7. (Nếu bật enable_gke=true) Deploy & verify GKE Pod (immutable git SHA + K8s Secret + 401/200)
bash infra/iac/deploy-gke-demo.sh
```

---

### Bước A.4: Destroy Toàn Bộ Hạ Tầng Khi Không Dùng (Bảo Vệ Ngân Sách ≤ \$200)

```bash
# 1. Xóa Ingress/LB nếu Batch B đã deploy, rồi xóa tài nguyên Terraform (GKE, VM, Disk, Snapshot Policy, Firewall, VPC, AR, Lakehouse Bucket)
#    (Lưu ý: nếu trước đó đặt -var="gke_deletion_protection=true" hoặc lakehouse_force_destroy=false,
#     cần đặt lại false trước khi destroy)
make iac-teardown-ingress
make iac-destroy

# 2. Quét xác nhận không còn VM, GKE, Disk, Static IP, Load Balancer hay Firewall chạy sót
make iac-cleanup-check

# 3. (Nếu có auto-snapshot đã phát sinh từ daily snapshot policy và muốn xóa sạch hẳn)
gcloud compute snapshots list --filter="labels.project=quant-edai"
# Xóa nếu không cần giữ:
# gcloud compute snapshots delete <SNAPSHOT_NAME> --quiet
```

---

## 10. Batch B — LLM Gateway (`AgentGateway` → OpenAI `gpt-4o-mini`), Chatbot UI & NGINX Ingress Trên GKE

### Mục đích & Kiến trúc (4 Pod gọn nhẹ trên 1 node GKE `e2-medium` 4 GB Non-Spot)

Batch B đưa **Quant Research Chatbot** lên GKE qua HTTPS có Basic Auth & Rate Limit (`429`), dùng `AgentGateway v1.7.0` gọi OpenAI `gpt-4o-mini` (\$0 phí treo máy LLM) và đọc dữ liệu live từ `Feature Fetch API`:
- **Cách ly tuyệt đối với 4 trang local cũ:** `Dockerfile.dashboard` chỉ chạy `src/quant_edai/serving/dashboard/chatbot_app.py` (không đụng DB `localhost`).
- **Cách ly Secret:** Chỉ pod `AgentGateway` giữ `OPENAI_API_KEY`; pod `quant-chatbot-ui` chỉ giữ `GATEWAY_API_KEY` & `FEATURE_API_KEY`.
- **Giữ nguyên local dev:** `infra/agentgateway/config.yaml` giữ route local `qwen2.5:7b` → `qwen2.5:7b-ctx8k` song song route cloud `gpt-4o-mini`.

---

### Bước B.1: Kiểm Tra Tự Động Offline Batch B (Chi Phí \$0.00)

```bash
# 1. Kiểm tra toàn bộ guardrails Batch B (AgentGateway local+cloud, chatbot_app, 3 GKE manifests, scripts, Makefile)
bash infra/iac/verify-batch-b.sh

# 2. Chạy unit tests cho Chatbot UI độc lập
OMP_NUM_THREADS=1 .venv/bin/pytest tests/unit/test_chatbot_app.py -v
```

---

### Bước B.2: Chuẩn Bị Bí Mật Batch B Trong `vault.yml`

Thêm 5 key Batch B vào `infra/ansible/group_vars/vault.yml` (xem mẫu [vault.yml.example](ansible/group_vars/vault.yml.example)) rồi mã hóa:
- `vault_openai_api_key` (`sk-proj-...`)
- `vault_gateway_api_key`, `vault_admin_ui_api_key`, `vault_session_key` (64 hex chars)
- `vault_ingress_basic_auth_password`

```bash
ansible-vault edit infra/ansible/group_vars/vault.yml
```

> **Hạn mức OpenAI:** trước khi demo, đặt usage/spend limit **\$2** trên tài khoản OpenAI (Billing → Limits). Khoản này nằm ngoài GCP Free Trial \$200.

---

### Bước B.3: Triển Khai Đúng Thứ Tự 5 Bước Trên GCP

```bash
source infra/iac/00-env.sh

# Bước 1 (Batch A nền): Dựng VM + GKE Non-Spot (min_nodes=1 bắt buộc cho Batch B) + seed GCS + deploy VM
terraform -chdir=infra/terraform/environments/prod apply \
  -var="enable_gke=true" -var="gke_spot_nodes=false" -var="gke_min_nodes=1"
make iac-seed-gcs
make iac-inventory
make iac-deploy

# Bước 2 -> 5: tự push image SHA rồi deploy Feature API -> AgentGateway -> Chatbot UI -> NGINX Ingress
make iac-deploy-chatbot-gke

# Kiểm tra live: pods Ready, cách ly Secret, UI -> Feature API AAPL, HTTPS 401/200/429
make iac-verify-chatbot
```

> **Kiểm chứng trên trình duyệt:** Mở URL `https://quant.<LB_IP>.sslip.io` do bước 5 in ra, đăng nhập bằng `quantadmin` + `vault_ingress_basic_auth_password`, và hỏi thử: *"Analyze AAPL current technical indicators (SMA, RSI, MACD)."* Page 5 local (`streamlit run`) mặc định gọi `http://127.0.0.1:3000/v1` và `http://127.0.0.1:8000` với route `qwen2.5:7b`; trên GKE các biến env cloud vẫn được giữ nguyên.

---

### Bước B.4: Thứ Tự Destroy An Toàn (BẮT BUỘC Xóa Ingress/LB Trước `make iac-destroy`)

```bash
# 1. Xóa Ingress & gỡ Helm ingress-nginx để GCP xóa External Load Balancer (~20-30s)
make iac-teardown-ingress

# 2. Xóa toàn bộ tài nguyên Terraform (GKE, VM, Disk, Firewall, VPC, AR, Lakehouse)
make iac-destroy

# 3. Quét xác nhận 0 tài nguyên tính phí chạy sót
make iac-cleanup-check
```







