# Quant EDAI — LLM Serving & Cloud Deployment Runbook

Tài liệu hướng dẫn vận hành thực tế (từng bước, kèm câu lệnh và ý nghĩa) để tự tay dựng lại, kiểm chứng và thu dọn hạ tầng LLM Serving trên Google Cloud Platform (GCP) theo [rubic/plan_llm_serving.md](../rubic/plan_llm_serving.md).

- **Kiến trúc tổng thể tầng LLM:** xem [docs/LLM_LAYER_ARCHITECTURE.md](LLM_LAYER_ARCHITECTURE.md)
- **Kiến trúc IaC GCP (Terraform + Ansible):** xem [docs/IAC_GCP_ARCHITECTURE.md](IAC_GCP_ARCHITECTURE.md)
- **Nguyên tắc chi phí:** Hạ tầng chạy theo phiên (ephemeral). Mỗi phiên bật lên → kiểm chứng → lưu evidence → **teardown sạch cuối buổi**, không để GKE/VM chạy qua đêm.

---

## Mục Lục

1. [Chặng 1 — Dựng Live Batch A + Batch B trên GCP (Cloud-A)](#chặng-1--dựng-live-batch-a--batch-b-trên-gcp-cloud-a)
   - [1.1. Kiến trúc & mục tiêu Chặng 1](#11-kiến-trúc--mục-tiêu-chặng-1)
   - [1.2. Điều kiện tiên quyết trước khi chạy](#12-điều-kiện-tiên-quyết-trước-khi-chạy)
   - [1.3. Bước 0 — Kiểm tra offline (0 đồng)](#13-bước-0--kiểm-tra-offline-0-đồng)
   - [1.4. Bước 1 — Dựng hạ tầng Cloud-A bằng Terraform](#14-bước-1--dựng-hạ-tầng-cloud-a-bằng-terraform)
   - [1.5. Bước 2 — Build/Push Image & Seed dữ liệu lên GCS](#15-bước-2--buildpush-image--seed-dữ-liệu-lên-gcs)
   - [1.6. Bước 3 — Triển khai & kiểm chứng VM (Batch A)](#16-bước-3--triển-khai--kiểm-chứng-vm-batch-a)
   - [1.7. Bước 4 — Triển khai & kiểm chứng GKE (Batch B)](#17-bước-4--triển-khai--kiểm-chứng-gke-batch-b)
   - [1.8. Bước 5 — Thu toàn bộ Evidence Live](#18-bước-5--thu-toàn-bộ-evidence-live)
   - [1.9. Bước 6 — Teardown & dọn sạch Cloud (Bắt buộc)](#19-bước-6--teardown--dọn-sạch-cloud-bắt-buộc)
   - [1.10. Xử lý sự cố thường gặp](#110-xử-lý-sự-cố-thường-gặp)
   - [1.11. Nhật ký kiểm chứng thực tế Chặng 1](#111-nhật-ký-kiểm-chứng-thực-tế-chặng-1)
2. [Chặng 2 — CI/CD trên GitHub + HashiCorp Vault trên GKE (Cloud-B)](#chặng-2--cicd-trên-github--hashicorp-vault-trên-gke-cloud-b)
   - [2.1. Kiến trúc & mục tiêu Chặng 2](#21-kiến-trúc--mục-tiêu-chặng-2)
   - [2.2. Bước 1 — Kiểm tra Unit Test Collection & Chốt Path Agent](#22-bước-1--kiểm-tra-unit-test-collection--chốt-path-agent)
   - [2.3. Bước 2 — Kiểm chứng 4 GitHub Actions CI Workflows](#23-bước-2--kiểm-chứng-4-github-actions-ci-workflows)
   - [2.4. Bước 3 — Nâng Profile Cloud-B & Dựng Hạ Tầng GCP](#24-bước-3--nâng-profile-cloud-b--dựng-hạ-tầng-gcp)
   - [2.5. Bước 4 — Triển khai Batch A/B nền & HashiCorp Vault trên GKE](#25-bước-4--triển-khai-batch-ab-nền--hashicorp-vault-trên-gke)
   - [2.6. Bước 5 — Dọn Vault PVC, Teardown Cloud-B & Quét Sạch GCP](#26-bước-5--dọn-vault-pvc-teardown-cloud-b--quét-sạch-gcp)
   - [2.7. Xử lý sự cố thường gặp Chặng 2](#27-xử-lý-sự-cố-thường-gặp-chặng-2)
   - [2.8. Nhật ký kiểm chứng thực tế Chặng 2](#28-nhật-ký-kiểm-chứng-thực-tế-chặng-2)

---

## Chặng 1 — Dựng Live Batch A + Batch B trên GCP (Cloud-A)

### 1.1. Kiến trúc & mục tiêu Chặng 1

Chặng 1 triển khai đầy đủ luồng dữ liệu thật và LLM Serving có bảo mật trên GCP profile **Cloud-A**:

```text
Người dùng (Browser / curl)
  │  HTTPS + Basic Auth + Rate Limit (429)
  ▼
NGINX Ingress Controller (GCP External Load Balancer :80/:443)
  │  ClusterIP :8501
  ▼
Quant Chatbot UI (Streamlit — KHÔNG giữ OPENAI_API_KEY)
  ├──► AgentGateway v1.7.0 (ClusterIP :3000, giữ OPENAI_API_KEY) ──► OpenAI gpt-4o-mini
  └──► Feature Fetch API trên GKE (ClusterIP :8000, X-API-Key)
         │  VPC Internal Firewall (:6379)
         ▼
       Data VM (e2-standard-2): Redis (redis.conf 0600) + Feature API (:8000) + trading-lite
         ▲
       GCS Lakehouse Bucket (Gold Parquet)
```

- **Batch A (Hardening):** VM + Redis không lộ mật khẩu trên CLI/env, Feature API yêu cầu `X-API-Key` (`401`/`200`), miễn `/health*`, Ansible chạy lần 2 đạt `changed=0`.
- **Batch B (LLM Gateway + Chatbot + NGINX):** 4 pod trên GKE (`ingress-nginx`, `quant-feature-fetch-api`, `agentgateway`, `quant-chatbot-ui`) đạt `1/1 Running`, tách biệt secret, HTTPS + Basic Auth (`401`/`200`) + Rate Limit (`429`), trả lời thật với dữ liệu `AAPL`.

---

### 1.2. Điều kiện tiên quyết trước khi chạy

Đảm bảo các yếu tố sau đã sẵn sàng trên máy local:

1. **Docker Desktop đang chạy** (cần cho Gitleaks và `docker buildx` build image `linux/amd64`).
2. **Xác thực GCP còn hiệu lực:**
   ```bash
   gcloud auth login
   ```
   - *Ý nghĩa:* Làm mới phiên đăng nhập `gcloud` CLI để cấp quyền cho `gcloud storage cp` (seed GCS), `gcloud container clusters get-credentials` (truy cập GKE) và Docker credential helper khi push image lên Artifact Registry.
   ```bash
   gcloud auth application-default login
   ```
   - *Ý nghĩa:* Cấp Application Default Credentials (ADC) cho Terraform gọi GCP API. (Chỉ cần chạy lại khi ADC hết hạn.)
3. **Cấu hình Cloud-A trong `infra/terraform/environments/prod/terraform.tfvars`** (file local, đã được `.gitignore`):
   ```hcl
   spot_vm               = false
   enable_gke            = true
   gke_node_machine_type = "e2-medium"
   gke_node_disk_size_gb = 30
   gke_min_nodes         = 1
   gke_spot_nodes        = false
   ```
4. **Secret đã mã hóa trong `infra/ansible/group_vars/vault.yml`** (mật khẩu lưu tại `~/iac-secrets/ansible-vault-pass`) gồm đủ 9 khóa: `vault_postgres_password`, `vault_clickhouse_password`, `vault_redis_password`, `vault_feature_api_key`, `vault_openai_api_key` (đặt spend limit OpenAI `$2`), `vault_gateway_api_key`, `vault_admin_ui_api_key`, `vault_session_key`, `vault_ingress_basic_auth_password`.

---

### 1.3. Bước 0 — Kiểm tra offline (0 đồng)

Luôn chạy bước này trước khi tạo tài nguyên cloud để phát hiện lỗi cú pháp, lỗi bảo mật hoặc lỗi code từ sớm:

```bash
make iac-check
```
- *Ý nghĩa:* Chạy cổng kiểm tra offline toàn diện gồm `terraform fmt/validate`, `ansible-playbook --syntax-check`, Gitleaks quét lộ secret, kiểm tra 15 tiêu chí Batch A và 20 tiêu chí Batch B.

```bash
.venv/bin/python -m pytest tests/unit/test_feature_api_auth.py tests/unit/test_chatbot_app.py -v
```
- *Ý nghĩa:* Chạy 11 unit test xác nhận middleware `FEATURE_API_KEY` (`401`/`200`, miễn `/health*`) và logic cách ly secret/endpoint của Chatbot UI hoạt động đúng.

```bash
PYTHONPATH=src .venv/bin/python -m pytest \
  tests/unit/test_ep_bva.py \
  tests/unit/test_phase4_mlops.py \
  tests/unit/test_mlops_workflow.py \
  tests/unit/test_quant_metrics.py \
  tests/unit/test_feature_api_auth.py \
  --cov --cov-report=term-missing \
  --cov-report=html:evidence/verification/coverage_html \
  --cov-fail-under=90
```
- *Ý nghĩa:* Xác nhận độ phủ code (coverage) vẫn đạt `>= 90%` sau khi thêm middleware xác thực API key và cập nhật báo cáo HTML vào `evidence/verification/coverage_html`.

```bash
make test-mutation
```
- *Ý nghĩa:* Chạy Mutmut mutation testing trên `api_feature_fetch.py` để xác nhận chất lượng bộ test (mục tiêu `> 80%` mutants bị tiêu diệt). Sau khi kiểm tra xong có thể xóa thư mục tạm `rm -rf mutants`.

---

### 1.4. Bước 1 — Dựng hạ tầng Cloud-A bằng Terraform

```bash
make iac-plan
```
- *Ý nghĩa:* Tự động cập nhật IPv4 public hiện tại của máy bạn vào biến `admin_cidr` (`/32`), xem trước toàn bộ 24 tài nguyên GCP sẽ được tạo (Custom VPC, Firewall, GCS Lakehouse, Artifact Registry, VM `e2-standard-2`, GKE Zonal Cluster `e2-medium`) và lưu kế hoạch vào `tfplan`.

```bash
make iac-apply
```
- *Ý nghĩa:* Thực thi file `tfplan` vừa tạo để dựng toàn bộ hạ tầng GCP (không hỏi xác nhận lại nếu `admin_cidr` không đổi). Quá trình tạo GKE Zonal Cluster và Node Pool mất khoảng **6–9 phút**.

---

### 1.5. Bước 2 — Build/Push Image & Seed dữ liệu lên GCS

```bash
make iac-push-image
```
- *Ý nghĩa:* Build Docker image sạch `infra/docker/Dockerfile.serving` cho kiến trúc `linux/amd64` gắn tag bất biến theo git SHA hiện tại (`feature-api:<git-sha>`) và push lên GCP Artifact Registry.

```bash
make iac-push-dashboard
```
- *Ý nghĩa:* Build Docker image độc lập `infra/docker/Dockerfile.dashboard` (`chatbot-ui:<git-sha>`, chạy non-root, chỉ chứa `chatbot_app.py`) cho `linux/amd64` và push lên Artifact Registry.

```bash
make iac-seed-gcs
```
- *Ý nghĩa:* Tải file dữ liệu Gold Parquet (`feat_ticker_technical_indicators.parquet`) lên GCS Lakehouse bucket để làm nguồn dữ liệu gốc cho VM materialize vào Redis.

```bash
make iac-inventory
```
- *Ý nghĩa:* Sinh file dynamic inventory `infra/ansible/inventory.gcp.yml` từ GCP Compute Engine và hiển thị sơ đồ host (`quant-edai-app-vm`) để Ansible biết địa chỉ VM cần kết nối.

---

### 1.6. Bước 3 — Triển khai & kiểm chứng VM (Batch A)

```bash
make iac-deploy
```
- *Ý nghĩa (lần 1):* Đồng bộ `admin_cidr`, đảm bảo cổng SSH mở, sau đó chạy Ansible playbook `site.yml` để hardening Ubuntu VM, cài Docker CE, triển khai stack `trading-lite` (Postgres, ClickHouse, Kafka, Redis đọc mật khẩu từ `redis.conf` quyền `0600`), kéo `feature-api:<git-sha>`, và tự động tải Gold Parquet từ GCS nạp vào Redis.

```bash
make iac-deploy
```
- *Ý nghĩa (lần 2 — Idempotency):* Chạy lại Ansible trên cùng VM để chứng minh tính bất biến của cấu hình — kết quả phải đạt `changed=0 unreachable=0 failed=0`. *(Lưu ý: lệnh thu evidence ở Bước 5 cũng tự chạy lại bước này và lưu log.)*

```bash
make iac-verify
```
- *Ý nghĩa:* Chạy playbook `healthcheck.yml` kiểm tra cả 5 container trên VM đều `healthy`, sau đó curl trực tiếp từ máy local tới `http://<VM_IP>:8000` để xác nhận `/health` trả `200`, `/v1/features/AAPL` thiếu key trả `401`, và có `X-API-Key` trả `200` với dữ liệu thật.

```bash
VM_IP=$(terraform -chdir=infra/terraform/environments/prod output -raw vm_external_ip)
ssh -o StrictHostKeyChecking=accept-new -i ~/.ssh/id_ed25519 <SSH_USER>@${VM_IP} \
  'docker inspect quant_redis --format "Cmd={{json .Config.Cmd}} Env={{json .Config.Env}}"'
```
- *Ý nghĩa:* Kiểm chứng bảo mật Redis trên VM: xác nhận container `quant_redis` chạy bằng `/usr/local/etc/redis/redis.conf` và không lộ `requirepass` hay `REDIS_PASSWORD` trên CLI/biến môi trường.

---

### 1.7. Bước 4 — Triển khai & kiểm chứng GKE (Batch B)

Chạy **đúng thứ tự 4 script** bên dưới (không deploy Ingress trước Gateway):

```bash
bash infra/iac/deploy-gke-demo.sh
```
- *Ý nghĩa:* Lấy credentials GKE, tạo namespace `kserve-inference` + Secret `quant-redis-secret`, deploy `quant-feature-fetch-api` (`ClusterIP :8000`), và kiểm chứng pod trên GKE kết nối được Redis trên VM qua Custom VPC (`:6379`) với auth `401`/`200`.

```bash
bash infra/iac/deploy-llm-gateway-gke.sh
```
- *Ý nghĩa:* Kiểm tra fail-fast node pool Non-Spot & `min_nodes >= 1`, tạo namespace `quant-system` + Secret `agentgateway-secrets` (duy nhất pod này giữ `OPENAI_API_KEY`), deploy AgentGateway v1.7.0 (`ClusterIP :3000`, khóa Admin UI tại `127.0.0.1`), và test gọi thật `gpt-4o-mini` (`401` khi thiếu Bearer, `200` khi đủ Bearer).

```bash
bash infra/iac/deploy-chatbot-ui-gke.sh
```
- *Ý nghĩa:* Tạo Secret `chatbot-ui-secrets` (chỉ chứa `GATEWAY_API_KEY` và `FEATURE_API_KEY`, **không** có `OPENAI_API_KEY`), deploy `quant-chatbot-ui` (`ClusterIP :8501`), và xác minh probe `/_stcore/health` trả `ok`.

```bash
bash infra/iac/deploy-chatbot-ingress-gke.sh
```
- *Ý nghĩa:* Cài NGINX Ingress Controller bằng Helm (pin version `4.15.1`, bật `limit-req-status-code=429`), chờ GCP cấp External Load Balancer IP, tạo Self-Signed TLS + Basic Auth secret, apply `quant-chatbot-ingress` trên domain `https://quant.<LB_IP>.sslip.io`, và tự động kiểm chứng `401` (thiếu Basic Auth) → `200` (đủ Basic Auth) → `429` (vượt ngưỡng rate limit `30 rps`).

```bash
make iac-verify-chatbot | tee evidence/iac/batch_b_live_verify.log
```
- *Ý nghĩa:* Chạy bộ kiểm chứng tổng hợp Batch B (20 tiêu chí offline + 6 tiêu chí live trên GKE: 4 pod Ready, cách ly `OPENAI_API_KEY`, Chatbot gọi Feature API liên namespace nhận `AAPL`, HTTPS `401`/`200`, rate limit `429`) và lưu log vào `evidence/iac/batch_b_live_verify.log`.

*(Tùy chọn mở UI trên trình duyệt)*: Truy cập URL `https://quant.<LB_IP>.sslip.io` in ra ở cuối lệnh `deploy-chatbot-ingress-gke.sh`, chấp nhận Self-Signed TLS, đăng nhập user `quantadmin` với mật khẩu `vault_ingress_basic_auth_password`, và hỏi thử về mã `AAPL`.

---

### 1.8. Bước 5 — Thu toàn bộ Evidence Live

```bash
bash infra/iac/collect-phase5-evidence.sh --live
```
- *Ý nghĩa:* Tự động thu thập toàn bộ bằng chứng live vào `evidence/iac/`, bao gồm:
  - `phase5_offline_check.log`: kết quả `make iac-check`
  - `terraform_state_list.txt` & `terraform_outputs.json`: danh sách tài nguyên GCP đang chạy
  - `ansible_idempotency_run.log`: log `make iac-deploy` lần 2 chứng minh `changed=0`
  - `vm_live_verify.json`: phản hồi live `/health`, `401` và `200` cho `AAPL`
  - `gke_live_verify.txt`: trạng thái cluster, nodes, pods trên GKE
  - `phase5_evidence_summary.json`: tổng hợp `mode: "LIVE"` với toàn bộ cờ kiểm chứng `true`

---

### 1.9. Bước 6 — Teardown & dọn sạch Cloud (Bắt buộc)

Luôn chạy đủ 3 lệnh sau vào cuối buổi để tránh rò rỉ Load Balancer mồ côi và phát sinh phí GCP:

```bash
make iac-teardown-ingress
```
- *Ý nghĩa:* Xóa Ingress `quant-chatbot-ingress` và gỡ Helm release `ingress-nginx` **trước khi chạy Terraform destroy**, đảm bảo GCP tự giải phóng External Load Balancer, Forwarding Rule và Target Pool (nếu xóa cluster trước, Load Balancer có thể bị kẹt lại và tiếp tục tính phí).

```bash
make iac-destroy
```
- *Ý nghĩa:* Hủy toàn bộ 24 tài nguyên GCP do Terraform quản lý (GKE Cluster, VM, Disk, Artifact Registry, GCS Lakehouse, VPC/Firewall). *(Nếu chạy tự động không cần gõ `yes`, có thể thay bằng `terraform -chdir=infra/terraform/environments/prod destroy -auto-approve` sau khi đã chạy `make iac-teardown-ingress`.)*

```bash
make iac-cleanup-check
```
- *Ý nghĩa:* Quét toàn bộ project GCP để xác nhận không còn sót GKE cluster, VM, Persistent Disk, External IP tĩnh, Forwarding Rule/Load Balancer hay Firewall rule nào phát sinh chi phí.

---

### 1.10. Xử lý sự cố thường gặp

| Triệu chứng | Nguyên nhân | Cách xử lý |
| :--- | :--- | :--- |
| `make iac-push-image` báo `gcloud.auth.docker-helper ... Reauthentication failed` hoặc `make iac-seed-gcs` hỏi mật khẩu | Phiên đăng nhập `gcloud` CLI đã hết hạn | Chạy `gcloud auth login` trong terminal rồi chạy lại lệnh. |
| SSH hoặc `kubectl` bị timeout sau khi đổi mạng Wi-Fi | IPv4 public của máy đã đổi khác với `admin_cidr` trên Firewall/GKE | Chạy `bash infra/iac/refresh-admin-cidr.sh --sync-cloud` để cập nhật lại IP mới lên GCP. |
| `make iac-destroy` báo lỗi không xóa được VPC / Subnet | Còn sót Load Balancer hoặc Forwarding Rule của `ingress-nginx` | Chạy `make iac-teardown-ingress`, chờ ~30 giây rồi chạy lại `make iac-destroy`. |
| `make iac-check` lỗi Docker daemon | Docker Desktop chưa mở nên không chạy được container Gitleaks | Mở Docker Desktop rồi chạy lại `make iac-check`. |

---

### 1.11. Nhật ký kiểm chứng thực tế Chặng 1

- **Ngày chạy live:** `2026-12-22` (image tag bất biến `b1305b8`, profile `Cloud-A`)
- **Offline gate:** `make iac-check` PASS (`15/15` Batch A, `20/20` Batch B, Gitleaks `0 leaks`); unit test auth/chatbot `11/11` PASS; Coverage `93.40%` (`api_feature_fetch.py` `100%`); Mutmut `91/107` killed (`85.05%`).
- **Batch A live:** Terraform apply `24 added`; Ansible lần 2 `ok=37 changed=0 unreachable=0 failed=0`; VM `/health` `200`, thiếu key `401`, đủ `X-API-Key` `200` (`AAPL`, `close_price=133.28`, latency `~1.0ms`); `quant_redis` chỉ dùng `redis.conf`, không lộ mật khẩu CLI/env.
- **Batch B live:** `make iac-verify-chatbot` PASS **`26/26`** — 4 pod Ready (`ingress-nginx`, `quant-feature-fetch-api`, `agentgateway`, `quant-chatbot-ui`), AgentGateway gọi thành công OpenAI `gpt-4o-mini`, Chatbot UI không chứa `OPENAI_API_KEY`, HTTPS `401`/`200`, rate limit `429`.
- **Evidence đã lưu:** `evidence/iac/phase5_evidence_summary.json` (`mode: LIVE`, toàn bộ cờ `true`), `evidence/iac/ansible_idempotency_run.log`, `evidence/iac/vm_live_verify.json`, `evidence/iac/gke_live_verify.txt`, `evidence/iac/redis_inspect_security.txt`, `evidence/iac/batch_b_live_verify.log`, `evidence/iac/batch_b_k8s_snapshot.txt`.

---

## Chặng 2 — CI/CD trên GitHub + HashiCorp Vault trên GKE (Cloud-B)

### 2.1. Kiến trúc & mục tiêu Chặng 2

Chặng 2 hoàn thiện tự động hóa kiểm thử (CI/CD) trên GitHub Actions cho toàn bộ các phần đã có source code và đưa quản lý secret runtime lên **HashiCorp Vault** trên GKE profile **Cloud-B** (`1 × e2-standard-2`, 8 GB RAM, disk `60 GB`):

```text
GitHub Push / PR
  ├──► .github/workflows/ci-rag-pipeline.yml     (RAG tests + DAG dag_rag_10k_gold + Gitleaks)
  ├──► .github/workflows/ci-stream-features.yml  (Kafka/Redis/Feast tests + pytest --collect-only + Gitleaks)
  ├──► .github/workflows/ci-mcp-agent.yml        (MCP 3 tools + Chatbot + Trivy image scan + Gitleaks)
  └──► .github/workflows/ci-iac.yml              (Terraform validate + Ansible syntax + bash -n + Gitleaks)

GKE Cloud-B (e2-standard-2, disk 60 GB)
  └──► Namespace vault: vault-0 (standalone non-dev, 1 GiB PVC) + vault-agent-injector
         │  Kubernetes Auth Method (SA JWT) + 3 Least-Privilege HCL Policies
         ├──► feature-api-sa  (feature-api-read)  ──► /vault/secrets/feature-api.env
         ├──► agentgateway-sa (agentgateway-read) ──► /vault/secrets/agentgateway.env (duy nhất giữ OpenAI key)
         └──► chatbot-ui-sa   (chatbot-ui-read)   ──► /vault/secrets/chatbot-ui.env   (bị chặn 403 nếu đọc agentgateway)
```

- **Không dùng `dev` mode / root token trong app:** Vault chạy chế độ standalone có PVC, khởi tạo & mở khóa bằng `vault operator init` / `unseal`, ứng dụng xác thực hoàn toàn bằng ServiceAccount JWT qua Kubernetes Auth Method.
- **Tách ranh giới secret:** Ansible Vault chỉ dùng để bootstrap VM & seed ban đầu; HashiCorp Vault quản lý runtime secret trên GKE; `configs/llm/model_config.yaml` đồng nhất sang `gpt-4o-mini` + `agentgateway-secrets`/`gateway_api_key`.

---

### 2.2. Bước 1 — Kiểm tra Unit Test Collection & Chốt Path Agent

```bash
PYTHONPATH=src .venv/bin/python -m pytest tests/unit --collect-only -q
```
- *Ý nghĩa:* Xác nhận `pytest` collect sạch toàn bộ unit tests trên máy sạch (không crash vì `tests/unit/test_idempotency.py` đã chuyển sang lazy-load LightGBM thay vì load lúc import).

```bash
make research-agent-status && make agent-coordinator
```
- *Ý nghĩa:* Xác nhận package mới `src/quant_edai/llm/agents/` đã import sạch, tái sử dụng contracts từ `src/quant_edai/research_agent/`, và trạng thái `OBSOLETE` trong `make/06_agents.mk` đã được gỡ bỏ.

---

### 2.3. Bước 2 — Kiểm chứng 4 GitHub Actions CI Workflows

4 workflow đã được tạo trong `.github/workflows/`:
- `ci-rag-pipeline.yml`: test RAG pipeline, research contracts, validate cú pháp DAG `dag_rag_10k_gold.py`, quét Gitleaks.
- `ci-stream-features.yml`: test streaming consumer Kafka → Redis/Feast, Feature API auth, schema Avro, `pytest --collect-only`, quét Gitleaks.
- `ci-mcp-agent.yml`: kiểm tra MCP Server đăng ký đúng 3 tools, test Chatbot UI, build & quét lỗ hổng **Trivy** cho `Dockerfile.serving` và `Dockerfile.dashboard`, quét Gitleaks (không chặn pass bởi Langfuse và chưa bắt `helm lint` ở Chặng 2).
- `ci-iac.yml`: `terraform fmt/validate`, `ansible-playbook --syntax-check`, kiểm tra cú pháp `infra/iac/*.sh`, quét Gitleaks.

Chạy kiểm chứng toàn bộ bộ test CI ở local trước khi push lên GitHub:

```bash
PYTHONPATH=src .venv/bin/python -m pytest \
  tests/unit/test_rag_pipeline.py \
  tests/unit/test_research_agent_contracts.py \
  tests/unit/test_feast_stream_consumer.py \
  tests/unit/test_intraday_vectorized_and_flink_redis.py \
  tests/unit/test_feature_api_auth.py \
  tests/unit/test_streaming_producer.py \
  tests/unit/test_schema_registry_and_avro.py \
  tests/unit/test_chatbot_app.py -v
```
- *Ý nghĩa:* Chạy trước toàn bộ 38 unit tests mà 3 workflow RAG, Streaming và MCP/Agent sẽ thực thi trên GitHub Actions.

```bash
bash scripts/security/scan_secrets.sh --staged
```
- *Ý nghĩa:* Quét Gitleaks đảm bảo không có bất kỳ secret thật nào bị lọt vào Git trước khi commit/push workflows lên GitHub.

---

### 2.4. Bước 3 — Nâng Profile Cloud-B & Dựng Hạ Tầng GCP

Cập nhật 2 dòng cấu hình node GKE trong `infra/terraform/environments/prod/terraform.tfvars` sang profile **Cloud-B**:

```hcl
gke_node_machine_type = "e2-standard-2"
gke_node_disk_size_gb = 60
```

Sau đó dựng hạ tầng GCP:

```bash
make iac-plan && make iac-apply
```
- *Ý nghĩa:* Đồng bộ `admin_cidr`, lập kế hoạch và tạo mới hạ tầng GCP profile **Cloud-B** (`e2-standard-2` 8 GB RAM, disk `60 GB` để đủ chỗ cho Batch A/B + HashiCorp Vault + Agent Injector).

```bash
make iac-push-image && make iac-push-dashboard
```
- *Ý nghĩa:* Build và push 2 image `feature-api:<git-sha>` và `chatbot-ui:<git-sha>` (kiến trúc `linux/amd64`) lên Artifact Registry.

```bash
make iac-seed-gcs && make iac-inventory
```
- *Ý nghĩa:* Tải dữ liệu Gold Parquet lên GCS Lakehouse bucket và sinh dynamic inventory `inventory.gcp.yml` cho VM mới tạo.

---

### 2.5. Bước 4 — Triển khai Batch A/B nền & HashiCorp Vault trên GKE

```bash
make iac-deploy
```
- *Ý nghĩa:* Cài Docker CE, hardening VM, chạy `trading-lite` (Redis dùng `redis.conf 0600`) và materialize dữ liệu từ GCS vào Redis. *(Nếu gặp cảnh báo `REMOTE HOST IDENTIFICATION HAS CHANGED` do GCP cấp lại IP cũ, chạy `ssh-keygen -R <VM_IP>` trước khi chạy lại.)*

```bash
bash infra/iac/deploy-gke-demo.sh && \
bash infra/iac/deploy-llm-gateway-gke.sh && \
bash infra/iac/deploy-chatbot-ui-gke.sh
```
- *Ý nghĩa:* Dựng 3 workload nền trên GKE (`quant-feature-fetch-api`, `agentgateway`, `quant-chatbot-ui`) sẵn sàng để Vault Agent Injector gắn vào.

```bash
make iac-deploy-vault
```
- *Ý nghĩa:* Chạy script `infra/iac/deploy-vault-gke.sh` thực hiện trọn gói 7 bước:
  1. Cài HashiCorp Vault Helm chart (`0.29.1`, standalone non-dev + 1 GiB PVC + Vault Agent Injector) bằng `infra/k8s/gke/vault/values-gke.yaml`.
  2. Khởi tạo (`vault operator init`) và mở khóa (`vault operator unseal`) `vault-0`; file init tạm trong `/tmp` tự động xóa khi kết thúc.
  3. Bật KV v2 tại `secret/` và nạp runtime secrets tách biệt cho 3 đường dẫn (`feature-api`, `agentgateway`, `chatbot-ui`).
  4. Bật **Kubernetes Auth Method**, nạp 3 least-privilege HCL policies (`infra/k8s/gke/vault/policies/*.hcl`), tạo 3 ServiceAccount và 3 Auth Role tương ứng.
  5. Patch 3 Deployment trên GKE gắn annotation Vault Agent Injector (không dùng `VAULT_TOKEN` hay root token trong pod).
  6. Xác minh cả 3 pod nhận secret từ Vault Agent Injector và chạy **negative test** chứng minh `chatbot-ui-role` bị từ chối `403 permission denied` khi thử đọc secret của `agentgateway`.
  7. Xuất toàn bộ evidence đã ẩn giá trị bí mật vào `evidence/vault/`.

---

### 2.6. Bước 5 — Dọn Vault PVC, Teardown Cloud-B & Quét Sạch GCP

```bash
helm uninstall vault -n vault && \
kubectl -n vault delete pvc --all --ignore-not-found=true && \
kubectl delete ns vault --ignore-not-found=true
```
- *Ý nghĩa:* Gỡ Helm release Vault và xóa PVC `data-vault-0` (1 GiB GCE Persistent Disk) **trước khi destroy cluster** để tránh để sót ổ đĩa tính phí mồ côi.

```bash
make iac-teardown-ingress && make iac-destroy && make iac-cleanup-check
```
- *Ý nghĩa:* Dọn Ingress/Load Balancer (nếu có), hủy toàn bộ 24 tài nguyên Terraform và quét lại toàn project GCP xác nhận `0` GKE, `0` VM, `0` Disk, `0` External IP, `0` Load Balancer sót.

---

### 2.7. Xử lý sự cố thường gặp Chặng 2

| Triệu chứng | Nguyên nhân | Cách xử lý |
| :--- | :--- | :--- |
| `Error acquiring the state lock` khi chạy `make iac-plan` | Có tiến trình `terraform` khác đang chạy hoặc chờ nhập `yes` ở terminal khác | Kiểm tra `ps aux \| grep terraform`, hoàn tất hoặc đóng tiến trình cũ rồi chạy lại. |
| `WARNING: REMOTE HOST IDENTIFICATION HAS CHANGED!` khi chạy `make iac-deploy` | GCP cấp lại một External IP cũ đã từng lưu trong `~/.ssh/known_hosts` | Chạy `ssh-keygen -R <VM_IP>` rồi chạy lại `make iac-deploy`. |
| Ansible báo `UNREACHABLE` giữa chừng khi đang deploy | IPv4 public của mạng Wi-Fi/ISP vừa đổi | Chạy lại `make iac-deploy` — script tự gọi `refresh-admin-cidr.sh --sync-cloud` để mở lại IP mới và tiếp tục idempotent. |

---

### 2.8. Nhật ký kiểm chứng thực tế Chặng 2

- **Ngày chạy live:** `2026-12-22` (profile **Cloud-B**: GKE `e2-standard-2`, disk `60 GB`)
- **Unit Test Collection & Path Agent:** `pytest tests/unit --collect-only` collect sạch **299 tests** (0 lỗi); package `src/quant_edai/llm/agents/` sẵn sàng; `make research-agent-status` & `make agent-coordinator` PASS.
- **CI/CD Workflows:** 4 workflows (`.github/workflows/ci-{rag-pipeline,stream-features,mcp-agent,iac}.yml`) hợp lệ YAML; chạy local toàn bộ 8 file test CI PASS **`38/38`**; MCP server xác nhận đúng 3 tools; Gitleaks **`0 leaks`**.
- **HashiCorp Vault Live trên GKE:** `vault-0` (`1/1 Running`, standalone non-dev, PVC `1Gi` Bound) & `vault-agent-injector` (`1/1 Running`); Kubernetes Auth + 3 least-privilege policies hoạt động; cả 3 workload (`quant-feature-fetch-api`, `agentgateway`, `quant-chatbot-ui`) inject secret thành công; `0` pod chứa `VAULT_TOKEN`; negative test xác nhận `chatbot-ui-role` bị chặn **`403 permission denied`** khi đọc `secret/quant-edai/agentgateway`.
- **Evidence đã lưu:** `evidence/ci/stage2_ci_local_verify.log`, `evidence/vault/vault_status.txt`, `evidence/vault/vault_k8s_auth_policies.txt`, `evidence/vault/vault_injection_verify.log`, `evidence/vault/vault_evidence_summary.json` (`live_verified: true`).
