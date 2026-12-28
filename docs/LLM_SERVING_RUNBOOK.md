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
3. [Chặng 3 — Stack C Multi-Agent trên GKE (Cloud-C + Dataplane V2)](#chặng-3--stack-c-multi-agent-trên-gke-cloud-c--dataplane-v2)
   - [3.1. Kiến trúc & mục tiêu Chặng 3](#31-kiến-trúc--mục-tiêu-chặng-3)
   - [3.2. Bước 0 — Kiểm tra Offline (Unit Tests, Helm Lint & IaC Check)](#32-bước-0--kiểm-tra-offline-unit-tests-helm-lint--iac-check)
   - [3.3. Bước 1 — Nâng Profile Cloud-C (Dataplane V2) & Dựng Hạ Tầng GCP](#33-bước-1--nâng-profile-cloud-c-dataplane-v2--dựng-hạ-tầng-gcp)
   - [3.4. Bước 2 — Seed GCS & Build/Push 5 Docker Images (`linux/amd64`)](#34-bước-2--seed-gcs--buildpush-5-docker-images-linuxamd64)
   - [3.5. Bước 3 — Triển khai Batch A/B Nền & RAG/ML Backend trên GKE](#35-bước-3--triển-khai-batch-ab-nền--ragml-backend-trên-gke)
   - [3.6. Bước 4 — Triển khai Stack C Multi-Agent (MCP, Gateway, kagent, aregistry, NetworkPolicy)](#36-bước-4--triển-khai-stack-c-multi-agent-mcp-gateway-kagent-aregistry-networkpolicy)
   - [3.7. Bước 5 — Kiểm chứng Live & Thu thập Evidence Stack C](#37-bước-5--kiểm-chứng-live--thu-thập-evidence-stack-c)
   - [3.8. Bước 6 — Dọn Helm/PVC, Teardown Cloud-C & Quét Sạch GCP](#38-bước-6--dọn-helmpvc-teardown-cloud-c--quét-sạch-gcp)
   - [3.9. Xử lý sự cố thường gặp Chặng 3](#39-xử-lý-sự-cố-thường-gặp-chặng-3)
   - [3.10. Nhật ký kiểm chứng thực tế Chặng 3](#310-nhật-ký-kiểm-chứng-thực-tế-chặng-3)
4. [Chặng 4 — Observability & Mở rộng NGINX Ingress trên GKE (Cloud-C + Dataplane V2)](#chặng-4--observability--mở-rộng-nginx-ingress-trên-gke-cloud-c--dataplane-v2)
   - [4.1. Kiến trúc & mục tiêu Chặng 4](#41-kiến-trúc--mục-tiêu-chặng-4)
   - [4.2. Bước 0 — Kiểm tra Offline (Unit Tests, Coverage >= 90%, Helm Lint & YAML)](#42-bước-0--kiểm-tra-offline-unit-tests-coverage--90-helm-lint--yaml)
   - [4.3. Bước 1 — Cấp phát Cloud-C, Seed GCS & Build/Push 5 Images có Telemetry](#43-bước-1--cấp-phát-cloud-c-seed-gcs--buildpush-5-images-có-telemetry)
   - [4.4. Bước 2 — Triển khai Batch A/B, Vault, RAG/ML (733 points), Stack C & Ingress](#44-bước-2--triển-khai-batch-ab-vault-ragml-733-points-stack-c--ingress)
   - [4.5. Bước 3 — Triển khai Stack Observability & Mở rộng NGINX cho đủ 6 UI](#45-bước-3--triển-khai-stack-observability--mở-rộng-nginx-cho-đủ-6-ui)
   - [4.6. Bước 4 — Kiểm chứng Live, Bảo vệ `/metrics` & Chụp 10 Ảnh Màn Hình](#46-bước-4--kiểm-chứng-live-bảo-vệ-metrics--chụp-10-ảnh-màn-hình)
   - [4.7. Bước 5 — Dọn Helm/PVC/Vault/Observability/Ingress, Hủy Cloud-C & Quét GCP](#47-bước-5--dọn-helmpvcvaultobservabilityingress-hủy-cloud-c--quét-gcp)
   - [4.8. Xử lý sự cố thường gặp Chặng 4](#48-xử-lý-sự-cố-thường-gặp-chặng-4)
   - [4.9. Nhật ký kiểm chứng thực tế Chặng 4](#49-nhật-ký-kiểm-chứng-thực-tế-chặng-4)
5. [Chặng 5 — Đóng CI Coordinator, A/B Testing (LLM & Agent), Verification & Đồng bộ Tài liệu](#chặng-5--đóng-ci-coordinator-ab-testing-llm--agent-verification--đồng-bộ-tài-liệu)
   - [5.1. Mục tiêu & kiến trúc A/B Testing Chặng 5](#51-mục-tiêu--kiến-trúc-ab-testing-chặng-5)
   - [5.2. Bước 1 — Kiểm chứng CI Coordinator (`.github/workflows/ci-coordinator.yml`)](#52-bước-1--kiểm-chứng-ci-coordinator-githubworkflowsci-coordinatoryml)
   - [5.3. Bước 2 — Chạy lại Bộ Verification (Coverage, Mutmut, Hypothesis & Locust có `X-API-Key`)](#53-bước-2--chạy-lại-bộ-verification-coverage-mutmut-hypothesis--locust-có-x-api-key)
   - [5.4. Bước 3 — Triển khai Live A/B LLM Weighted Routing & A/B Agent trên GKE](#54-bước-3--triển-khai-live-ab-llm-weighted-routing--ab-agent-trên-gke)
   - [5.5. Bước 4 — Teardown Cloud-C & Quét Sạch GCP](#55-bước-4--teardown-cloud-c--quét-sạch-gcp)
   - [5.6. Bước 5 — Đồng bộ Tài liệu Nộp Bài & Kiểm tra Cổng Offline Cuối](#56-bước-5--đồng-bộ-tài-liệu-nộp-bài--kiểm-tra-cổng-offline-cuối)
   - [5.7. Xử lý sự cố thường gặp Chặng 5](#57-xử-lý-sự-cố-thường-gặp-chặng-5)
   - [5.8. Nhật ký kiểm chứng thực tế Chặng 5](#58-nhật-ký-kiểm-chứng-thực-tế-chặng-5)
6. [Tổng hợp — Quy trình vận hành trọn gói từ Bước 1 đến Bước 5 (A→Z)](#tổng-hợp--quy-trình-vận-hành-trọn-gói-từ-bước-1-đến-bước-5-az)
   - [6.1. Bước 1 — Xác thực GCP, chuẩn bị lần đầu & kiểm tra offline](#61-bước-1--xác-thực-gcp-chuẩn-bị-lần-đầu--kiểm-tra-offline)
   - [6.2. Bước 2 — Cấp phát hạ tầng Cloud-C, Seed GCS & Push 5 Docker Images](#62-bước-2--cấp-phát-hạ-tầng-cloud-c-seed-gcs--push-5-docker-images)
   - [6.3. Bước 3 — Triển khai toàn bộ dịch vụ lên VM & GKE (Batch A/B, Vault, RAG, Stack C, Observability & 6-UI NGINX)](#63-bước-3--triển-khai-toàn-bộ-dịch-vụ-lên-vm--gke-batch-ab-vault-rag-stack-c-observability--6-ui-nginx)
   - [6.4. Bước 4 — Lấy URL, tài khoản/mật khẩu đăng nhập & kiểm tra Chatbot, Logs, Metrics, Traces, A/B](#64-bước-4--lấy-url-tài-khoảnmật-khẩu-đăng-nhập--kiểm-tra-chatbot-logs-metrics-traces-ab)
   - [6.5. Bước 5 — Dọn sạch toàn bộ service, hủy hạ tầng GCP & kiểm tra cleanup (Bắt buộc)](#65-bước-5--dọn-sạch-toàn-bộ-service-hủy-hạ-tầng-gcp--kiểm-tra-cleanup-bắt-buộc)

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

---

## Chặng 3 — Stack C Multi-Agent trên GKE (Cloud-C + Dataplane V2)

### 3.1. Kiến trúc & mục tiêu Chặng 3

Chặng 3 triển khai toàn bộ hệ thống **Multi-Agent Quant Serving (Stack C)** trên GKE profile **Cloud-C** (`e2-standard-4`, 16 GB RAM, disk 60 GB, **GKE Dataplane V2** bật sẵn Cilium eBPF NetworkPolicy):

```text
                       ┌───────────────────────────────────────────────┐
                       │  Agent Registry (aregistry v0.5.0, :12121)    │
                       │  Catalog công bố 3 Agents (ar.dev/v1alpha1)   │
                       └───────────────────────────────────────────────┘

Người dùng / Client A2A
  ▼
quant-coordinator-agent (kagent v0.7.2, replicas: 2, HPA 2→4)
  │  Mọi egress bị ép qua AgentGateway (Dataplane V2 NetworkPolicy)
  ▼
AgentGateway v1.7.0 (:3000, Bearer gateway_api_key)
  ├──► /v1/* (LLM)               ──► OpenAI gpt-4o-mini (giữ OPENAI_API_KEY)
  ├──► /a2a/quant-features-agent ──► quant-features-agent (Agent 1)
  ├──► /a2a/quant-research-agent ──► quant-research-agent (Agent 2)
  └──► /mcp  (MCP StreamableHTTP, tự tiêm x-api-key: MCP_API_KEY)
         ▼
       quant-mcp (Helm Chart --atomic, :8005, SSE/HTTP + MCPApiKeyMiddleware)
         ├──► Feature Fetch API (:8000, X-API-Key) ──► VM Redis (:6379, 0 secret Redis trong pod MCP)
         ├──► quant-retrieval (:8001, BGE-small)   ──► Qdrant (:6333, 733 points SEC 10-K)
         └──► quant-inference (:8080, KServe v2)   ──► LightGBM direction model (HTTP, không subprocess)
```

**Các tiêu chí kỹ thuật bắt buộc Chặng 3:**
- **Cloud-ready MCP Server (`:8005`):** Không dùng `subprocess.run` trên Linux, không nạp mật khẩu Redis vào pod MCP (gọi Feature API qua HTTP `X-API-Key`), đọc URL Retrieval/Qdrant/Inference qua biến môi trường, bắt buộc `MCP_API_KEY` (`401` khi thiếu key, miễn `/health*`), vẫn giữ `stdio` làm mặc định cho máy local.
- **Đóng gói chuẩn Helm Chart (`infra/helm/mcp-features/`):** Pass `helm lint` và triển khai bằng `helm upgrade --install --atomic`.
- **AgentGateway 3 trong 1 (LLM + MCP + A2A):** `gpt-4o-mini` giữ nguyên `agentgateway-secrets/gateway_api_key`, route `/mcp` tự tiêm `x-api-key` vào `quant-mcp`, route `/a2a/*` điều phối A2A tới 2 specialist agents.
- **kagent v0.7.2 + 3 Agents + HPA + Warm-up Pool:** Cài bản gọn (tắt toàn bộ 10 sample agent mặc định); `quant-features-agent`, `quant-research-agent`, `quant-coordinator-agent` (`replicas: 2` + HPA `2→4`); `AgentWarmupPool` & `QuantCoordinator` đặt trong `src/quant_edai/llm/agents/`.
- **Agent Registry (`aregistry` v0.5.0):** Cài trên GKE và publish catalog cả 3 agent qua `POST /v0/apply`.
- **Dataplane V2 NetworkPolicy thực chiến:** Chặn hoàn toàn traffic gọi thẳng từ agent pod sang MCP (`:8005`), Qdrant (`:6333`), Retrieval (`:8001`), Inference (`:8080`) và VM Redis (`:6379`), chỉ cho phép đi qua `AgentGateway:3000`.

---

### 3.2. Bước 0 — Kiểm tra Offline (Unit Tests, Helm Lint & IaC Check)

Chạy kiểm tra local (0 đồng) trước khi cấp phát Cloud-C:

```bash
PYTHONPATH=src .venv/bin/python -m pytest \
  tests/unit/test_mcp_cloud_adapters_and_auth.py \
  tests/unit/test_llm_agents.py \
  tests/unit/test_feature_api_auth.py \
  tests/unit/test_chatbot_app.py -v
```
- *Ý nghĩa:* Chạy 18 unit test xác nhận middleware `MCP_API_KEY` (`401`/`200`, miễn `/health*`), 3 cloud adapter (Feature API HTTP, KServe v2 HTTP, Retrieval DNS), cùng các thành phần `src/quant_edai/llm/agents/` (`GatewayA2AClient`, `AgentWarmupPool`, `QuantCoordinator`).

```bash
helm lint infra/helm/mcp-features
```
- *Ý nghĩa:* Kiểm tra cú pháp, schema `values.yaml` và template Helm chart của MCP Server đảm bảo 0 lỗi trước khi triển khai `--atomic` lên GKE.

```bash
make iac-check
```
- *Ý nghĩa:* Kiểm tra định dạng/tính hợp lệ Terraform (`enable_dataplane_v2`, Workload Identity IAM), cú pháp Ansible, quét secret Gitleaks (`0 leaks`) và cổng kiểm tra Batch A/B.

---

### 3.3. Bước 1 — Nâng Profile Cloud-C (Dataplane V2) & Dựng Hạ Tầng GCP

Cập nhật cấu hình profile **Cloud-C** trong `infra/terraform/environments/prod/terraform.tfvars`:

```hcl
spot_vm                 = false
enable_gke              = true
gke_enable_dataplane_v2 = true
gke_node_machine_type   = "e2-standard-4"
gke_node_disk_size_gb   = 60
gke_min_nodes           = 1
gke_spot_nodes          = false
```
- *Ý nghĩa:* Bật `datapath_provider = "ADVANCED_DATAPATH"` (GKE Dataplane V2 để thực thi NetworkPolicy bằng Cilium eBPF mà không cần bật Calico), chọn node `e2-standard-4` (4 vCPU, 16 GB RAM, 60 GB disk) đủ tài nguyên chạy đồng thời toàn bộ Stack C + RAG + ML Inference + Agent Registry. Terraform cũng tự gắn quyền Workload Identity (`roles/iam.workloadIdentityUser`) cho KSA `quant-system/qdrant-seed-sa` đọc GCS Lakehouse bucket.

Sau đó khởi tạo hạ tầng trên GCP:

```bash
make iac-plan && make iac-apply
```
- *Ý nghĩa:* Cập nhật `admin_cidr` theo IPv4 public hiện tại, xem trước kế hoạch Terraform (25 tài nguyên) và cấp phát hoàn chỉnh VPC, VM Data (`e2-standard-2`), GKE Cloud-C (`e2-standard-4`, Dataplane V2), Artifact Registry và GCS Lakehouse.

---

### 3.4. Bước 2 — Seed GCS & Build/Push 5 Docker Images (`linux/amd64`)

```bash
make iac-seed-gcs
```
- *Ý nghĩa:* Tải đồng thời 3 tệp nguồn sự thật lên GCS Lakehouse bucket: `feat_ticker_technical_indicators.parquet` (cho Feature Store trên VM), `feat_document_chunks.parquet` (733 đoạn SEC 10-K) và `gold_snapshot_metadata.json` (cho job seed Qdrant trên GKE).

```bash
make iac-push-image && \
make iac-push-dashboard && \
make iac-push-mcp && \
make iac-push-retrieval && \
make iac-push-kserve
```
- *Ý nghĩa:* Build và push đủ 5 Docker image kiến trúc `linux/amd64` gắn tag bất biến `<git-sha>` lên Artifact Registry:
  - `feature-api:<sha>`: Feature Fetch API (`:8000`).
  - `chatbot-ui:<sha>`: Streamlit Chatbot UI (`:8501`).
  - `mcp-features:<sha>`: MCP Server SSE/HTTP (`:8005`, tích hợp `MCPApiKeyMiddleware`).
  - `quant-retrieval:<sha>`: Retrieval Service (`:8001`, cài sẵn `torch==2.6.0+cpu`, cache sẵn model `BAAI/bge-small-en-v1.5` và `google-cloud-storage` cho job seed).
  - `quant-inference:<sha>`: KServe v2 ML Inference Service (`:8080`, nạp mô hình LightGBM).

---

### 3.5. Bước 3 — Triển khai Batch A/B Nền & RAG/ML Backend trên GKE

```bash
make iac-inventory && make iac-deploy
```
- *Ý nghĩa:* Sinh dynamic inventory GCP, cài Docker & hardening VM, khởi chạy `trading-lite` (Redis dùng `redis.conf 0600`) và nạp dữ liệu kỹ thuật của các mã chứng khoán (AAPL, NVDA, MSFT...) từ GCS vào Redis.

```bash
bash infra/iac/deploy-gke-demo.sh && \
bash infra/iac/deploy-llm-gateway-gke.sh && \
bash infra/iac/deploy-chatbot-ui-gke.sh
```
- *Ý nghĩa:* Triển khai 3 dịch vụ nền Batch B trên namespace `quant-system` (`quant-feature-fetch-api`, `agentgateway`, `quant-chatbot-ui`) cùng các Secret `agentgateway-secrets` và `quant-feature-api-secrets`.

```bash
make iac-deploy-rag-backend
```
- *Ý nghĩa:* Chạy script `infra/iac/deploy-rag-backend-gke.sh` thực hiện tuần tự:
  1. Dựng **Qdrant** (`:6333`) trong namespace `quant-system`.
  2. Chạy Kubernetes Job `qdrant-gcs-seed` (dùng ServiceAccount `qdrant-seed-sa` có Workload Identity) đọc `feat_document_chunks.parquet` từ GCS, tạo vector embedding `BAAI/bge-small-en-v1.5`, upsert **733 points** và gắn alias `financial_filings_en_active`.
  3. Triển khai **Retrieval Service** (`:8001`) và kiểm chứng truy vấn thực tế với từ khóa `AAPL` (trả về chunk SEC 10-K).
  4. Triển khai **KServe v2 Inference Service** (`:8080`) trong namespace `kserve-inference` và xác nhận `/v2/health/ready` trả về `200`.

---

### 3.6. Bước 4 — Triển khai Stack C Multi-Agent (MCP, Gateway, kagent, aregistry, NetworkPolicy)

```bash
make iac-deploy-stack-c
```
- *Ý nghĩa:* Chạy script `infra/iac/deploy-stack-c-gke.sh` thực hiện trọn gói 7 bước:
  1. Tạo/tái sử dụng `MCP_API_KEY` trong Secret `quant-mcp-secrets` (đồng bộ với `agentgateway-secrets`), chạy `helm lint` và triển khai `quant-mcp` bằng `helm upgrade --install --atomic` kèm `rollout restart` để đảm bảo khóa khớp 100%.
  2. Nâng cấp **AgentGateway v1.7.0** bằng `infra/k8s/gke/agentgateway_stack_c_gke.yaml` mở đủ 3 mặt phẳng: LLM (`/v1/*`), MCP (`/mcp` tự tiêm header `x-api-key: ${MCP_API_KEY}`) và A2A (`/a2a/quant-features-agent`, `/a2a/quant-research-agent`).
  3. Cài **kagent v0.7.2** (`kagent-crds` + `kagent`) với cấu hình gọn `infra/k8s/gke/kagent/values-gke.yaml` (tắt toàn bộ 10 sample agent mặc định).
  4. Cài **Agent Registry (`aregistry` v0.5.0)** trên namespace `agentregistry` với Postgres tích hợp và kiểm chứng giao diện/API `:12121` trả về HTTP `200`.
  5. Áp dụng `ModelConfig` (`gpt-4o-mini` qua `AgentGateway:3000/v1`), `RemoteMCPServer` (`STREAMABLE_HTTP` tới `AgentGateway:3000/mcp` kèm header `Authorization: Bearer ...`), triển khai 3 Agent (`quant-features-agent`, `quant-research-agent`, `quant-coordinator-agent` `replicas: 2`) và `HorizontalPodAutoscaler` (`minReplicas: 2`, `maxReplicas: 4`).
  6. Áp dụng 5 **NetworkPolicy** (`infra/k8s/gke/networkpolicies_gke.yaml`) trên cả `quant-system` và `kserve-inference` (siết chặt chiều `agent -> Gateway` và `MCP -> backend`).
  7. Publish catalog cả 3 agent lên `agentregistry` bằng `POST /v0/apply` (`Content-Type: application/yaml`, file `configs/llm/aregistry/agents_catalog.yaml`) và lưu danh sách xác minh từ `GET /v0/agents`.

---

### 3.7. Bước 5 — Kiểm chứng Live & Thu thập Evidence Stack C

```bash
make iac-verify-stack-c
```
- *Ý nghĩa:* Chạy script `infra/iac/verify-stack-c.sh` kiểm chứng end-to-end toàn bộ Stack C và lưu chứng cứ vào `evidence/stack_c/`:
  1. Xác nhận GKE Cloud-C có `datapathProvider: ADVANCED_DATAPATH`, `e2-standard-4`, disk `60 GB`, toàn bộ pod/CRD/HPA đều `Ready`.
  2. Xác nhận `quant-mcp:8005/sse` trả về **`401 Unauthorized`** khi không có `MCP_API_KEY`, trong khi `/health` miễn auth trả về `200`.
  3. Chạy `AgentWarmupPool` kiểm tra sẵn sàng Gateway LLM (`/v1/models`) + 2 A2A Agent Cards (`/a2a/*/.well-known/agent-card.json`) và xác nhận `/mcp` liệt kê đủ 3 tools (`fetch_ticker_quant_features`, `predict_ticker_direction`, `search_filing_chunks`).
  4. Chạy truy vấn thực tế **AAPL Investment Memo** qua `quant-coordinator-agent` và `QuantCoordinator` (A2A → Agent 1 + Agent 2 → AgentGateway → MCP → Feature API/Inference/Retrieval → `gpt-4o-mini`).
  5. Thực thi **Negative Test Dataplane V2 NetworkPolicy trực tiếp từ bên trong pod `quant-features-agent`** (`kubectl exec -i`): chứng minh kết nối tới `AgentGateway:3000` thành công (`ALLOWED`), còn gọi thẳng tới MCP (`:8005`), Qdrant (`:6333`), Retrieval (`:8001`), Inference (`:8080`) và VM Redis (`:6379`) đều bị chặn (`BLOCKED / timed out`).
  6. Lưu tổng hợp trạng thái vào `evidence/stack_c/stack_c_evidence_summary.json`.

*(Tùy chọn thu thêm log trace AgentGateway trước khi teardown)*:
```bash
kubectl -n quant-system logs deploy/agentgateway --tail=120 > evidence/stack_c/agentgateway_mcp_a2a_trace.log
```
- *Ý nghĩa:* Lưu vết log thực tế từ `agentgateway` cho thấy các request LLM, MCP (`tools/call` cho cả 3 tool) và A2A (`message/send` HTTP 200) đi qua Gateway.

---

### 3.8. Bước 6 — Dọn Helm/PVC, Teardown Cloud-C & Quét Sạch GCP

**Bắt buộc chạy ngay sau khi thu đủ evidence để tránh phát sinh chi phí:**

```bash
helm uninstall agentregistry -n agentregistry >/dev/null 2>&1 || true && \
kubectl -n agentregistry delete pvc --all --ignore-not-found=true && \
kubectl delete ns agentregistry --ignore-not-found=true && \
helm uninstall kagent -n kagent >/dev/null 2>&1 || true && \
helm uninstall kagent-crds -n kagent >/dev/null 2>&1 || true && \
kubectl delete ns kagent --ignore-not-found=true && \
helm uninstall mcp-features -n quant-system >/dev/null 2>&1 || true && \
kubectl -n quant-system delete pvc --all --ignore-not-found=true
```
- *Ý nghĩa:* Gỡ toàn bộ Helm releases (`agentregistry`, `kagent`, `kagent-crds`, `mcp-features`) và xóa sạch các PVC (như ổ đĩa Postgres của `agentregistry` và Qdrant nếu có) **trước khi hủy cluster GKE** nhằm ngăn GCE Persistent Disk mồ côi.

```bash
make iac-teardown-ingress && \
terraform -chdir=infra/terraform/environments/prod destroy -auto-approve
```
- *Ý nghĩa:* Thu hồi Ingress/Load Balancer (nếu có) rồi hủy toàn bộ 25 tài nguyên GCP do Terraform quản lý (GKE Cloud-C, VM Data, VPC, NAT, Firewall, Artifact Registry, GCS bucket).

```bash
make iac-cleanup-check | tee evidence/stack_c/gcp_cleanup_check.log
```
- *Ý nghĩa:* Quét toàn bộ project GCP xác nhận còn đúng **`0` GKE cluster, `0` VM, `0` Persistent Disk, `0` External IP, `0` Forwarding Rule / Load Balancer** và lưu bằng chứng vào `evidence/stack_c/gcp_cleanup_check.log`.

---

### 3.9. Xử lý sự cố thường gặp Chặng 3

| Triệu chứng | Nguyên nhân | Cách xử lý |
| :--- | :--- | :--- |
| Build `Dockerfile.retrieval` báo lỗi `PyTorch >= 2.6 required` | Phiên bản `transformers` mới yêu cầu PyTorch tối thiểu 2.6 | Đã chốt `torch==2.6.0+cpu` trong `infra/docker/Dockerfile.retrieval`; rebuild và push lại `make iac-push-retrieval`. |
| Job `qdrant-gcs-seed` lỗi HTTP `403` khi đọc GCS bucket | GKE bật Workload Identity nên pod dùng KSA `default` không thừa hưởng quyền IAM của Node SA | Terraform đã cấp `roles/iam.workloadIdentityUser` cho KSA `quant-system/qdrant-seed-sa` và `roles/storage.objectViewer` cho GKE Node SA; đảm bảo Job khai báo `serviceAccountName: qdrant-seed-sa`. |
| CRD `Agent` của `kagent v0.7.2` báo lỗi validation thiếu `tags` | Schema `kagent` yêu cầu mảng `spec.declarative.a2aConfig.skills[].tags` | Bổ sung `tags: [...]` trong cả 3 manifest `configs/llm/kagent/agent_*.yaml`. |
| AgentGateway `/mcp` trả về `401` sau khi chạy lại `deploy-stack-c-gke.sh` | Secret `quant-mcp-secrets` bị tạo lại key mới nhưng pod `quant-mcp` chưa restart | Script `deploy-stack-c-gke.sh` đã được sửa để tái sử dụng `mcp_api_key` hiện có và luôn chạy `kubectl rollout restart deploy/quant-mcp`. |
| Publish lên `agentregistry` lỗi `ModuleNotFoundError: yaml` hoặc `404` | Endpoint API v0.5.0 nhận trực tiếp multi-doc YAML tại `POST /v0/apply` | Gửi trực tiếp bằng `curl -sf -X POST -H "Content-Type: application/yaml" --data-binary @configs/llm/aregistry/agents_catalog.yaml http://127.0.0.1:12121/v0/apply`. |
| File `networkpolicy_live_proof.log` rỗng dù exit code `0` | Thiếu cờ `-i` trên lệnh `kubectl exec` khi truyền script Python qua heredoc stdin | Luôn dùng `kubectl -n quant-system exec -i "${AGENT_POD}" -- python3 - ...` (đã cập nhật trong `infra/iac/verify-stack-c.sh`). |

---

### 3.10. Nhật ký kiểm chứng thực tế Chặng 3

- **Ngày chạy live:** `2026-12-24` (profile **Cloud-C**: GKE `e2-standard-4`, 60 GB disk, `datapathProvider: ADVANCED_DATAPATH`, image tag `0dc5b41`)
- **RAG & ML Backends trên GKE:**
  - Job `qdrant-gcs-seed` (Workload Identity `qdrant-seed-sa`) nạp thành công **`733 points`** từ GCS + gắn alias `financial_filings_en_active`.
  - `quant-retrieval:8001` trả về kết quả truy vấn SEC 10-K thật cho `AAPL` (`AAPL_10-K_risk_factors_01_005`).
  - `quant-inference:8080` (`kserve-inference`) Ready và phục vụ KServe v2 HTTP inference.
- **Stack C Multi-Agent & Gateway:**
  - `quant-mcp` cài thành công bằng `helm upgrade --install --atomic` (`helm lint` 0 lỗi); `/sse` trả **`401`** khi thiếu `MCP_API_KEY`, `/health` trả `200`.
  - `agentgateway` v1.7.0 xác nhận cấu hình hợp lệ (`Configuration is valid!`), liệt kê đủ **3 MCP tools** (`fetch_ticker_quant_features`, `predict_ticker_direction`, `search_filing_chunks`) và định tuyến cả 2 A2A routes.
  - `kagent` v0.7.2 vận hành gọn đủ 3 Agent (`quant-features-agent` 1/1, `quant-research-agent` 1/1, `quant-coordinator-agent` **2/2 + HPA `2→4`**); `AgentWarmupPool` PASS **3/3 HTTP 200**.
  - `agentregistry` v0.5.0 chạy ổn định (UI HTTP `200`), publish thành công cả 3 agent qua `POST /v0/apply` và xác nhận qua `GET /v0/agents`.
  - **E2E AAPL Investment Memo:** Trả về bản phân tích thật kết hợp chỉ báo kỹ thuật (`AAPL` close `$133.28`, RSI `66.38`), dự báo ML (`DOWN`, xác suất `40.24% / 59.76%`) và trích dẫn SEC 10-K (`doc_AAPL_10-K_ef69b3dc4172` / `AAPL_10-K_risk_factors_01_005`); log trace `agentgateway` ghi nhận thực tế các lời gọi LLM, MCP (`tools/call` cho cả 3 tools) và A2A (`message/send` 200).
- **Dataplane V2 NetworkPolicy Live Proof (từ pod `quant-features-agent-864897c5fc-cdlmk`):**
  - `[PASS] ALLOWED: AgentGateway :3000 -> connected`
  - `[PASS] BLOCKED: Direct MCP :8005 -> blocked (timed out)`
  - `[PASS] BLOCKED: Direct Qdrant :6333 -> blocked (timed out)`
  - `[PASS] BLOCKED: Direct Retrieval :8001 -> blocked (timed out)`
  - `[PASS] BLOCKED: Direct Inference :8080 -> blocked (timed out)`
  - `[PASS] BLOCKED: Direct VM Redis :6379 -> blocked (timed out)`
- **Evidence đã lưu trong `evidence/stack_c/`:** `stack_c_cluster_profile.txt`, `qdrant_seed_job.log`, `retrieval_ready.json`, `retrieval_aapl_search.json`, `mcp_helm_lint.log`, `mcp_helm_atomic_deploy.log`, `aregistry_pre_publish_pods.txt`, `aregistry_ui_health.txt`, `aregistry_apply_response.json`, `aregistry_publish.json`, `warmup_and_gateway_verify.json`, `e2e_aapl_coordinator_memo.json`, `agentgateway_mcp_a2a_trace.log`, `networkpolicy_live_proof.log`, `stack_c_evidence_summary.json` (`live_verified: true`), `gcp_cleanup_check.log`.

---

## Chặng 4 — Observability & Mở rộng NGINX Ingress trên GKE (Cloud-C + Dataplane V2)

### 4.1. Kiến trúc & mục tiêu Chặng 4

Chặng 4 bổ sung đầy đủ 3 trụ cột quan sát (**Metrics**, **Logs**, **Traces**), **5 Alert Rules**, **Telemetry LLM/Agent/PII**, bảo vệ `/metrics` bằng **Dataplane V2 NetworkPolicy**, và gom toàn bộ **6 giao diện người dùng (UI)** đi qua **DUY NHẤT 1 NGINX Ingress External Load Balancer** trên GKE profile **Cloud-C** (`e2-standard-4`, 16 GB RAM, disk 60 GB, Dataplane V2):

```text
Người dùng / Trình duyệt
  │  HTTPS (Multi-SAN TLS) + Basic Auth (401/200) + Rate Limit (429)
  ▼
1 × NGINX Ingress Controller (1 GCP External LB duy nhất, 0 NodePort UI)
  ├──► https://quant.<LB_IP>.sslip.io/        ──► Chatbot UI (ClusterIP :8501)
  ├──► https://quant.<LB_IP>.sslip.io/grafana ──► Grafana (ClusterIP :3000, 4 Dashboards)
  ├──► https://quant.<LB_IP>.sslip.io/logs    ──► Centralized Logs UI (Grafana + Loki)
  ├──► https://quant.<LB_IP>.sslip.io/jaeger  ──► Jaeger UI (ClusterIP :16686)
  ├──► https://agent.<LB_IP>.sslip.io/        ──► kagent Agent UI (ClusterIP :8080)
  └──► https://registry.<LB_IP>.sslip.io/     ──► Agent Registry UI (ClusterIP :12121)
  (Public /metrics KHÔNG bao giờ được định tuyến qua Ingress!)

Namespace observability (bản gọn ~1.5 GB RAM):
  ├── Prometheus (:9090, 5 Alert Rules) ──► Scrape Feature API (:8000/metrics), MCP (:8005/metrics),
  │                                         AgentGateway (:15020/metrics), OTel Collector (:8889),
  │                                         Node Exporter (:9100), Kubernetes cAdvisor
  ├── OTel Collector (:4317/:4318)      ──► Nhận OTLP traces/metrics từ Feature API, MCP,
  │                                         AgentGateway, Chatbot → đẩy sang Jaeger & Prometheus
  ├── Jaeger (:16686)                   ──► Distributed traces xuyên suốt Gateway → MCP → API
  ├── Loki (:3100) + Promtail DaemonSet ──► Gom log tập trung mọi pod theo namespace/app
  └── Grafana (:3000)                   ──► 4 Dashboards dựng sẵn (Web API, Infra, LLM/Agent/PII, Logs)
```

**Các tiêu chí kỹ thuật bắt buộc Chặng 4:**
- **Instrumentation chuẩn hóa (`src/quant_edai/observability/`):**
  - `/metrics` trên `api_feature_fetch.py`, `drift_api.py` và `mcp_server/server.py` (xuất `ServerMetrics`, `quant_mcp_tool_*`, `quant_agent_*`, `quant_pii_safety_events_total`).
  - `/metrics` **miễn API key** nhưng bị khóa chặt bởi **Dataplane V2 NetworkPolicy** (chỉ pod `prometheus` trong namespace `observability` được scrape; pod agent hoặc truy cập từ ngoài Ingress đều bị chặn).
  - OpenTelemetry OTLP cho Feature API, Drift API, MCP, Chatbot UI và **AgentGateway** (`statsAddr: "0.0.0.0:15020"`, `tracing.otlpEndpoint: http://otel-collector.observability.svc.cluster.local:4317`).
  - Metric LLM (token prompt/completion, TTFT, RTT, lỗi 401/429/5xx), Metric Agent (invocations, tool calls, errors) và Metric PII/Safety (email, SSN, credit card, phone, prompt injection).
- **5 Alert Rules hoạt động trong Prometheus:** `QuantHighHTTP5xxRate`, `QuantFeatureAPIP95LatencyBreach`, `QuantPodCrashLooping`, `QuantRedisDown`, `QuantGateway429OrTimeoutSpike`.
- **NGINX Ingress thống nhất:** 100% UI giữ `ClusterIP`, dùng chung 1 External LB duy nhất, tất cả 6 UI đều kiểm chứng `401` khi thiếu Basic Auth, `200` khi đúng mật khẩu và `429` khi vượt rate limit.

---

### 4.2. Bước 0 — Kiểm tra Offline (Unit Tests, Coverage >= 90%, Helm Lint & YAML)

Chạy kiểm tra local (0 đồng) trước khi cấp phát Cloud-C:

```bash
PYTHONPATH=src .venv/bin/python -m pytest \
  tests/unit/test_observability.py \
  tests/unit/test_ep_bva.py \
  tests/unit/test_phase4_mlops.py \
  tests/unit/test_mlops_workflow.py \
  tests/unit/test_quant_metrics.py \
  tests/unit/test_feature_api_auth.py \
  tests/unit/test_chatbot_app.py \
  tests/unit/test_mcp_cloud_adapters_and_auth.py \
  tests/unit/test_llm_agents.py \
  --cov --cov-report=term-missing --cov-fail-under=90 -q
```
- *Ý nghĩa:* Chạy toàn bộ 111 unit tests xác nhận `/metrics` miễn API key trong khi `/v1/features/*` và `/sse` vẫn khóa `401`, kiểm tra Drift API metrics, MCP `ServerMetrics`, PII/safety scanner, LLM/Agent telemetry, và đảm bảo độ phủ code luôn `>= 90%`.

```bash
helm lint infra/helm/mcp-features && make iac-check
```
- *Ý nghĩa:* Kiểm tra cú pháp Helm chart MCP, Terraform validate, Ansible syntax, Gitleaks `0 leaks` và các cổng kiểm tra Batch A/B.

---

### 4.3. Bước 1 — Cấp phát Cloud-C, Seed GCS & Build/Push 5 Images có Telemetry

Đảm bảo `infra/terraform/environments/prod/terraform.tfvars` đang ở profile **Cloud-C** (`gke_node_machine_type = "e2-standard-4"`, `gke_node_disk_size_gb = 60`, `gke_enable_dataplane_v2 = true`, `gke_spot_nodes = false`, `gke_min_nodes = 1`):

```bash
make iac-plan && make iac-apply
```
- *Ý nghĩa:* Làm mới `admin_cidr` theo IPv4 hiện tại, lập kế hoạch và tạo mới toàn bộ 26 tài nguyên GCP (Data VM + GKE Cloud-C Dataplane V2 + Workload Identity + Artifact Registry + GCS Lakehouse).

```bash
make iac-seed-gcs
```
- *Ý nghĩa:* Tải dữ liệu Gold Parquet features và 733 đoạn SEC 10-K (`feat_document_chunks.parquet` + `gold_snapshot_metadata.json`) lên GCS Lakehouse bucket.

```bash
make iac-push-image && \
make iac-push-dashboard && \
make iac-push-mcp && \
make iac-push-kserve && \
make iac-push-retrieval
```
- *Ý nghĩa:* Build và push đủ 5 Docker image `linux/amd64` gắn tag `<git-sha>` đã tích hợp `prometheus-client` và `opentelemetry-*` (`Dockerfile.serving`, `Dockerfile.dashboard`, `Dockerfile.mcp`, `Dockerfile.kserve`, `Dockerfile.retrieval`).

---

### 4.4. Bước 2 — Triển khai Batch A/B, Vault, RAG/ML (733 points), Stack C & Ingress

```bash
make iac-inventory && make iac-deploy
```
- *Ý nghĩa:* Sinh dynamic inventory GCP, cài Docker/hardening VM, chạy Redis (`redis.conf 0600`) và nạp online features từ GCS vào Redis. *(Nếu GCP cấp lại IP cũ từng nằm trong `~/.ssh/known_hosts`, chạy `ssh-keygen -R <VM_IP>` trước.)*

```bash
bash infra/iac/deploy-gke-demo.sh && \
bash infra/iac/deploy-llm-gateway-gke.sh && \
bash infra/iac/deploy-chatbot-ui-gke.sh && \
make iac-deploy-vault
```
- *Ý nghĩa:* Dựng 3 workload nền Batch B trên GKE (`quant-feature-fetch-api`, `agentgateway`, `quant-chatbot-ui`) rồi cài HashiCorp Vault (Kubernetes Auth + Agent Injector) theo đúng thứ tự mục 7.2 của kế hoạch.

```bash
make iac-deploy-rag-backend && \
make iac-deploy-stack-c && \
bash infra/iac/deploy-chatbot-ingress-gke.sh
```
- *Ý nghĩa:* Dựng Qdrant + seed đủ **733 points** + Retrieval + Inference, triển khai Stack C (MCP Helm `--atomic`, AgentGateway bật `statsAddr: 0.0.0.0:15020` & OTel tracing, `kagent` v0.7.2, `agentregistry` v0.5.0, 3 Agents + HPA), và cài lại `ingress-nginx` (Helm `4.15.1`, bật `429`) cấp **1 GCP External Load Balancer duy nhất**.

---

### 4.5. Bước 3 — Triển khai Stack Observability & Mở rộng NGINX cho đủ 6 UI

> **Điều kiện bắt buộc:** Phải hoàn tất **Bước 2 (mục 4.4)** trước khi chạy lệnh này để các namespace nền (`quant-system`, `kserve-inference`, `kagent`, `agentregistry`) đã tồn tại. Script `deploy-observability-gke.sh` sẽ tự fail-fast nếu thiếu namespace thay vì cài dở `ingress-nginx`.

```bash
make iac-deploy-observability
```
- *Ý nghĩa:* Chạy script `infra/iac/deploy-observability-gke.sh` thực hiện trọn gói 6 bước:
  1. Lấy External LB IP của `ingress-nginx` (dùng chung đúng 1 Load Balancer).
  2. Triển khai toàn bộ 7 workload trong namespace `observability`: `otel-collector`, `jaeger` (`QUERY_BASE_PATH=/jaeger`), `loki` + `promtail` DaemonSet, `node-exporter` DaemonSet, `prometheus` (kèm 5 Alert Rules), và `grafana` (kèm 3 datasources + 4 dashboards dựng sẵn).
  3. Cập nhật 6 **Dataplane V2 NetworkPolicies** (`infra/k8s/gke/networkpolicies_gke.yaml`) bảo vệ `/metrics` (chỉ `observability/prometheus` được scrape Feature API `:8000` & MCP `:8005`; mở egress OTLP `:4317/:4318` cho OTel Collector).
  4. Chờ toàn bộ 7 pod/DaemonSet trong `observability` đạt `1/1 Running`.
  5. Tạo chứng chỉ **Multi-SAN Self-Signed TLS** bao phủ đủ các host `quant/agent/registry/grafana/jaeger/logs.<LB_IP>.sslip.io` và đồng bộ Secret `quant-chatbot-tls` + `chatbot-basic-auth` sang cả 4 namespace UI (`quant-system`, `observability`, `kagent`, `agentregistry`).
  6. Áp dụng `infra/k8s/gke/observability/ingress-all-uis.yaml` mở đủ 6 UI trên cùng 1 Load Balancer:
     - Chatbot UI: `https://quant.<LB_IP>.sslip.io/`
     - Grafana UI: `https://quant.<LB_IP>.sslip.io/grafana`
     - Centralized Logs UI (Loki): `https://quant.<LB_IP>.sslip.io/logs`
     - Jaeger UI: `https://quant.<LB_IP>.sslip.io/jaeger`
     - kagent Agent UI: `https://agent.<LB_IP>.sslip.io/`
     - Agent Registry UI: `https://registry.<LB_IP>.sslip.io/`

---

### 4.6. Bước 4 — Kiểm chứng Live, Bảo vệ `/metrics` & Chụp 10 Ảnh Màn Hình

```bash
make iac-verify-observability
```
- *Ý nghĩa:* Chạy script `infra/iac/verify-stage4-observability.sh` kiểm chứng end-to-end 7 hạng mục và lưu bằng chứng vào `evidence/observability/`:
  1. Sinh traffic thật xuyên suốt Feature API (`200` + `401`), Chatbot/AgentGateway (`gpt-4o-mini` → LLM tokens, TTFT, RTT, `429`), MCP 3 tools + PII/safety probe và Coordinator A2A.
  2. Kiểm tra Prometheus: xác nhận 7 scrape jobs UP (`agentgateway`, `kubernetes-cadvisor`, `node-exporter`, `otel-collector`, `prometheus`, `quant-feature-fetch-api`, `quant-mcp`), các metric Web API / Infra / LLM / Agent / PII đều có dữ liệu thật, và đủ **5 Alert Rules** hoạt động (`prometheus_targets_and_rules.json`, `prometheus_metrics_query.json`).
  3. Kiểm tra Loki: xác nhận log streams thực tế từ nhiều namespace (`loki_streams_verify.json`).
  4. Kiểm tra Jaeger: xác nhận distributed traces có spans xuyên suốt `agentgateway`, `quant-mcp-backend`, `quant-feature-fetch-api` (`jaeger_traces_verify.json`).
  5. Kiểm tra **NetworkPolicy `/metrics` LIVE** (`metrics_networkpolicy_proof.log`): pod `prometheus` scrape `:8000/metrics` và `:8005/metrics` trả `200`; pod `quant-features-agent` gọi thẳng `:8000`, `:8005`, `:6333`, VM Redis `:6379` đều bị chặn (`timed out`); gọi `https://quant.<LB_IP>.sslip.io/metrics` từ ngoài bị chặn `401` và không lộ dữ liệu Prometheus.
  6. Kiểm tra **NGINX 6 UIs** (`nginx_all_uis_verify.json`): xác nhận chỉ tồn tại **1 LoadBalancer duy nhất** (`ingress-nginx/ingress-nginx-controller`) và **0 NodePort UI**; cả 6 UI đều trả `401` khi thiếu Basic Auth và `200` khi đủ mật khẩu; burst vượt ngưỡng trả `HTTP 429`.
  7. Tự động chụp **10 ảnh màn hình PNG live** bằng Headless Chrome (kèm Basic Auth) vào `evidence/observability/screenshots/`: 4 Grafana dashboards, Jaeger trace list, kagent Agent UI (3 Agents), Agent Registry UI (tab Agents 3), Chatbot UI, Prometheus Alert Rules và Prometheus Targets.
  0. note lấy mật khẩu: ansible-vault view \
  --vault-password-file ~/iac-secrets/ansible-vault-pass \
  infra/ansible/group_vars/vault.yml \
  | awk -F': ' '/^vault_ingress_basic_auth_password:/ {gsub(/^["'\'']|["'\'']$/, "", $2); print $2}'
  
*(Tùy chọn lưu toàn cảnh trạng thái cluster trước khi teardown)*:
```bash
kubectl get pods,svc,ingress -A -o wide > evidence/observability/cluster_snapshot.txt
```
- *Ý nghĩa:* Ghi lại danh sách toàn bộ Pod, Service (`ClusterIP`) và Ingress đang chạy tại thời điểm kiểm chứng.

---

### 4.7. Bước 5 — Dọn Helm/PVC/Vault/Observability/Ingress, Hủy Cloud-C & Quét GCP

**Bắt buộc chạy ngay sau khi thu đủ evidence và ảnh màn hình để tránh phát sinh chi phí:**

```bash
helm uninstall agentregistry -n agentregistry >/dev/null 2>&1 || true && \
kubectl -n agentregistry delete pvc --all --ignore-not-found=true && \
kubectl delete ns agentregistry --ignore-not-found=true && \
helm uninstall kagent -n kagent >/dev/null 2>&1 || true && \
helm uninstall kagent-crds -n kagent >/dev/null 2>&1 || true && \
kubectl delete ns kagent --ignore-not-found=true && \
helm uninstall vault -n vault >/dev/null 2>&1 || true && \
kubectl -n vault delete pvc --all --ignore-not-found=true && \
kubectl delete ns vault --ignore-not-found=true && \
helm uninstall mcp-features -n quant-system >/dev/null 2>&1 || true && \
kubectl -n quant-system delete pvc --all --ignore-not-found=true && \
kubectl delete ns observability --ignore-not-found=true
```
- *Ý nghĩa:* Gỡ sạch toàn bộ Helm releases (`agentregistry`, `kagent`, `kagent-crds`, `vault`, `mcp-features`), xóa hết PVC (Vault `data-vault-0`, Postgres của `agentregistry`) và namespace `observability` trước khi hủy cluster để không sót ổ đĩa tính phí mồ côi.

```bash
make iac-teardown-ingress && \
terraform -chdir=infra/terraform/environments/prod destroy -auto-approve
```
- *Ý nghĩa:* Xóa toàn bộ 5 NGINX Ingress (Batch B + Stage 4) và gỡ `ingress-nginx` để GCP giải phóng External Load Balancer, sau đó hủy toàn bộ 26 tài nguyên GCP do Terraform quản lý.

```bash
make iac-cleanup-check | tee evidence/observability/gcp_cleanup_check.log
```
- *Ý nghĩa:* Quét toàn project GCP xác nhận còn đúng **`0` GKE cluster, `0` VM, `0` Persistent Disk, `0` External IP, `0` Forwarding Rule / Target Pool / Backend Service** và lưu bằng chứng vào `evidence/observability/gcp_cleanup_check.log`.

---

### 4.8. Xử lý sự cố thường gặp Chặng 4

| Triệu chứng | Nguyên nhân | Cách xử lý |
| :--- | :--- | :--- |
| `namespaces "quant-system" not found` khi chạy `make iac-deploy-observability` | Chạy nhảy cóc Bước 3 trên cluster GKE mới trước khi triển khai Bước 2 (Batch B + RAG/ML + Stack C) | Chạy đầy đủ **Bước 2 (mục 4.4)** trước (`deploy-gke-demo.sh` → `deploy-llm-gateway-gke.sh` → `deploy-chatbot-ui-gke.sh` → `make iac-deploy-rag-backend` → `make iac-deploy-stack-c` → `deploy-chatbot-ingress-gke.sh`), rồi chạy lại `make iac-deploy-observability`. |
| Admission webhook từ chối Ingress: `auth-realm contains invalid value` | `ingress-nginx` 4.15.1 cấm ký tự ngoặc đơn `(` `)` trong annotation `nginx.ingress.kubernetes.io/auth-realm` | Chỉ dùng chữ cái, số và khoảng trắng (ví dụ `"Quant EDAI Agent UI"` trong `infra/k8s/gke/observability/ingress-all-uis.yaml`). |
| Loki trả về `0 streams`, Promtail báo `promtail_targets_active_total 0` | Promtail lọc pod theo `HOSTNAME` mặc định là tên pod nếu không truyền `spec.nodeName` và relabel `__host__` | Đã bổ sung biến môi trường `HOSTNAME` từ `fieldRef: spec.nodeName`, relabel `__meta_kubernetes_pod_node_name -> __host__` và ghép đúng đường dẫn `/var/log/pods/<ns>_<pod>_<uid>/<container>/*.log` trong `loki-promtail.yaml`. |
| `curl` không có Auth vào `/logs` nhận `302` thay vì `401` | NGINX chạy `temporal-redirect` trước `auth_basic`, chuyển hướng `/logs` sang `/grafana/d/quant-logs/...` | Dùng `curl -L` theo redirect: đích `/grafana/d/quant-logs/...` lập tức trả `401` khi thiếu Basic Auth và `200` khi đủ mật khẩu. |
| Kiểm tra NodePort báo dư `kube-system/default-http-backend` | Dịch vụ hệ thống mặc định của GKE luôn có `type: NodePort` trong `kube-system` | Lọc bỏ namespace `kube-system` khi xác minh `0 NodePort` cho các UI ứng dụng. |
| Script bash dừng đột ngột với `Error 141` (`SIGPIPE`) | Dùng `set -o pipefail` kết hợp `wget -qO- ... \| grep -m 3` làm đóng pipe sớm | Lưu output `wget` vào biến trước rồi mới `grep ... \| head -n 3` (đã cập nhật trong `verify-stage4-observability.sh`). |

---

### 4.9. Nhật ký kiểm chứng thực tế Chặng 4

- **Ngày chạy live:** `2026-12-25` (profile **Cloud-C**: GKE `e2-standard-4`, 60 GB disk, `datapathProvider: ADVANCED_DATAPATH`, Single External LB IP `136.110.63.77`)
- **Prometheus & Alerting:**
  - 7 scrape jobs **UP** (`agentgateway`, `kubernetes-cadvisor`, `node-exporter`, `otel-collector`, `prometheus`, `quant-feature-fetch-api`, `quant-mcp`).
  - Toàn bộ **5 Alert Rules** active (`QuantHighHTTP5xxRate`, `QuantFeatureAPIP95LatencyBreach`, `QuantPodCrashLooping`, `QuantRedisDown`, `QuantGateway429OrTimeoutSpike`).
  - Dữ liệu live hiển thị đầy đủ trên Grafana: `784` Web API requests (p50 ~4ms, p95 ~9.8ms, Redis `HEALTHY`), Node CPU ~15–35%, RAM ~33%/16 GB, `29` MCP tool calls, `110` LLM tokens (`gpt-4o-mini` TTFT/RTT + HTTP 429), `29` Agent invocations, `8` PII/Safety events (`prompt_injection: 4`, `email: 4`, `clean: 25`).
- **Centralized Logs (Loki) & Distributed Traces (Jaeger):**
  - Loki thu thập thực tế **10–15 log streams** xuyên suốt các namespace `quant-system`, `kserve-inference`, `kagent`, `observability`.
  - Jaeger ghi nhận **20 traces** có distributed spans liên dịch vụ giữa `agentgateway`, `quant-mcp-backend` (`tools/list`, `tools/call`, `mcp.tool.search_filing_chunks`, `POST /v1/chat/completions`, `POST api.openai.com:443`) và `quant-feature-fetch-api`.
- **Bảo vệ `/metrics` bằng Dataplane V2 NetworkPolicy (LIVE):**
  - `[PASS] ALLOWED`: pod `prometheus` scrape Feature API `:8000/metrics` và MCP `:8005/metrics` trả `HTTP 200`.
  - `[PASS] BLOCKED`: pod `quant-features-agent` gọi thẳng Feature API `:8000`, MCP `:8005`, Qdrant `:6333`, VM Redis `:6379` đều bị chặn (`timed out`); chỉ `AgentGateway:3000` được phép.
  - `[PASS] BLOCKED`: truy cập public `https://quant.136.110.63.77.sslip.io/metrics` bị chặn `401` và không lộ dữ liệu Prometheus.
- **NGINX Ingress mở rộng (6 UIs trên 1 External LB duy nhất):**
  - `1` LoadBalancer duy nhất (`ingress-nginx/ingress-nginx-controller`), `0` NodePort UI.
  - Cả 6 UI (`chatbot_ui`, `grafana_ui`, `logs_ui_loki`, `jaeger_ui`, `kagent_agent_ui`, `aregistry_ui`) đều xác nhận `unauth_http: 401` và `auth_http: 200` qua HTTPS; rate limit trả **`32` phản hồi `HTTP 429`**.
- **Evidence & 10 Screenshots đã lưu trong `evidence/observability/`:**
  - Logs & JSON: `prometheus_targets_and_rules.json`, `prometheus_metrics_query.json`, `loki_streams_verify.json`, `jaeger_traces_verify.json`, `metrics_networkpolicy_proof.log`, `nginx_all_uis_verify.json`, `cluster_snapshot.txt`, `stage4_evidence_summary.json` (`live_verified: true`), `gcp_cleanup_check.log`.
  - 10 ảnh PNG live trong `evidence/observability/screenshots/`: `01_grafana_web_api_dashboard.png`, `02_grafana_infra_dashboard.png`, `03_grafana_llm_agent_dashboard.png`, `04_grafana_loki_logs_ui.png`, `05_jaeger_traces_ui.png`, `06_kagent_agent_ui.png`, `07_aregistry_ui.png`, `08_chatbot_ui.png`, `09_prometheus_alert_rules.png`, `10_prometheus_targets.png`.

---

## Chặng 5 — Đóng CI Coordinator, A/B Testing (LLM & Agent), Verification & Đồng bộ Tài liệu

### 5.1. Mục tiêu & kiến trúc A/B Testing Chặng 5

Chặng 5 hoàn thiện các hạng mục phụ thuộc Stack C và chốt bộ hồ sơ nộp bài khớp 100% giữa source code và evidence:

```text
1. A/B LLM Weighted Traffic Splitting (M2-51):
   Client ──► AgentGateway v1.7.0 (POST /ab/v1/chat/completions, apiKey: strict)
                ├── 50% weight ──► OpenAI gpt-4o-mini   (Prod)
                └── 50% weight ──► OpenAI gpt-4.1-mini  (Canary)

2. A/B Agent Multi-ModelConfig Comparison (M2-50):
   Evaluator ──► AgentGateway A2A
                   ├── /a2a/quant-features-agent        ──► ModelConfig: agentgateway-gpt-4o-mini
                   └── /a2a/quant-features-agent-canary ──► ModelConfig: agentgateway-gpt-4-1-mini
                 (Cả 2 cùng gọi chung MCP tool fetch_ticker_quant_features → Redis VM thật)
```

- **CI Coordinator (`M2-33`):** Workflow `.github/workflows/ci-coordinator.yml` chạy test trực tiếp trên `src/quant_edai/llm/agents/`, kiểm tra contract manifest `kagent`/`aregistry`, xác thực cấu hình AgentGateway A/B bằng `--validate-only` và quét Gitleaks.
- **Verification Gates (`M2-26..30`):** Chạy lại Coverage (`>= 90%`), Mutmut (`> 80%`), Hypothesis idempotency và Locust SLA (`> 300 req/s`, `p95 < 30ms`, `0% fail` khi bật `FEATURE_API_KEY`).
- **Đồng bộ tài liệu nộp bài:** Cập nhật thống nhất `RUBRIC_TRACKER.md`, `README.md`, `IAC_GCP_ARCHITECTURE.md`, `progress_report.md` và đánh dấu `curr_prob.md` là *historical*.

---

### 5.2. Bước 1 — Kiểm chứng CI Coordinator (`.github/workflows/ci-coordinator.yml`)

```bash
PYTHONPATH=src .venv/bin/python -m pytest \
  tests/unit/test_llm_agents.py \
  tests/unit/test_coordinator_ci.py \
  tests/unit/test_observability.py -v
```
- *Ý nghĩa:* Chạy 11 unit test kiểm chứng `QuantCoordinator` (tổng hợp memo, bảo toàn citation, suy giảm trung thực khi A2A lỗi một phần/toàn bộ), `AgentWarmupPool`, tính đồng nhất của 2 `ModelConfig` A/B và route weighted `/ab/v1` trong manifest AgentGateway.

```bash
.venv/bin/python -c "
import pathlib, yaml
for doc in yaml.safe_load_all(pathlib.Path('infra/k8s/gke/agentgateway_stack_c_gke.yaml').read_text()):
    if doc and doc.get('kind') == 'ConfigMap':
        print(doc['data']['config.yaml'])
" | docker run --rm -i \
  -e SESSION_KEY=0000000000000000000000000000000000000000000000000000000000000000 \
  -e ADMIN_UI_BIND_ADDR=127.0.0.1 \
  -e ADMIN_UI_API_KEY=ci-admin \
  -e GATEWAY_API_KEY=ci-gw \
  -e LLM_ROUTE_NAME=gpt-4o-mini \
  -e LLM_BASE_URL=https://api.openai.com/v1 \
  -e LLM_UPSTREAM_MODEL=gpt-4o-mini \
  -e LLM_CANARY_MODEL=gpt-4.1-mini \
  -e LLM_UPSTREAM_API_KEY=sk-ci-dummy \
  -e MCP_API_KEY=ci-mcp \
  cr.agentgateway.dev/agentgateway:v1.7.0 --validate-only -f /dev/stdin
```
- *Ý nghĩa:* Xác thực trực tiếp cấu hình AgentGateway Stack C + A/B weighted routing bằng chính binary `agentgateway:v1.7.0 --validate-only` (giống bước chạy trên GitHub Actions `ci-coordinator.yml`), đảm bảo trả về `Configuration is valid!`.

---

### 5.3. Bước 2 — Chạy lại Bộ Verification (Coverage, Mutmut, Hypothesis & Locust có `X-API-Key`)

```bash
PYTHONPATH=src .venv/bin/python -m pytest \
  tests/unit/test_observability.py \
  tests/unit/test_ep_bva.py \
  tests/unit/test_phase4_mlops.py \
  tests/unit/test_mlops_workflow.py \
  tests/unit/test_quant_metrics.py \
  tests/unit/test_feature_api_auth.py \
  tests/unit/test_chatbot_app.py \
  tests/unit/test_mcp_cloud_adapters_and_auth.py \
  tests/unit/test_llm_agents.py \
  tests/unit/test_coordinator_ci.py \
  --cov --cov-report=term-missing \
  --cov-report=html:evidence/verification/coverage_html \
  --cov-fail-under=90 -q | tee evidence/verification/coverage_summary.txt
```
- *Ý nghĩa:* Xác nhận độ phủ code sau khi đã thêm auth middleware, `/metrics` Prometheus và OpenTelemetry vẫn vượt ngưỡng `>= 90%`, đồng thời xuất lại báo cáo HTML vào `evidence/verification/coverage_html`.

```bash
make test-mutation | tee evidence/verification/mutmut_results.txt
```
- *Ý nghĩa:* Chạy Mutation Testing bằng `mutmut` trên `api_feature_fetch.py` đảm bảo tỷ lệ killed mutants đạt `> 80%`.

```bash
make test-property | tee evidence/verification/hypothesis_idempotency.log
```
- *Ý nghĩa:* Chạy bộ kiểm thử property-based bằng `Hypothesis` xác minh tính bất biến/idempotency cho PSI, KS, IC, Feature API và mô hình LightGBM.

```bash
docker run -d --rm --name quant-locust-redis -p 127.0.0.1:6379:6379 redis:7-alpine && \
FEATURE_API_KEY="locust-stage5-auth-key" LOCUST_USERS=80 LOCUST_SPAWN_RATE=20 make benchmark-load ; \
docker rm -f quant-locust-redis
```
- *Ý nghĩa:* Khởi chạy Redis tạm thời trên local, bật `FEATURE_API_KEY` để Locust (`tests/performance/locustfile.py`) kiểm tải thực tế luồng có xác thực `X-API-Key` với 80 concurrent users, xuất báo cáo `evidence/verification/locust_sla_report.html` và tự dọn container Redis sau khi xong.

---

### 5.4. Bước 3 — Triển khai Live A/B LLM Weighted Routing & A/B Agent trên GKE

*(Nếu cluster Cloud-C đang tắt, cấp phát lại bản gọn đủ cho A/B — chỉ cần push 2 image `feature-api` và `mcp-features`)*:

```bash
make iac-plan && make iac-apply && \
make iac-seed-gcs && \
make iac-push-image && \
make iac-push-mcp && \
make iac-inventory && \
make iac-deploy && \
bash infra/iac/deploy-gke-demo.sh && \
bash infra/iac/deploy-llm-gateway-gke.sh && \
make iac-deploy-stack-c
```
- *Ý nghĩa:* Dựng lại hạ tầng Cloud-C (`e2-standard-4`, 60 GB disk, Dataplane V2), nạp Redis trên VM, dựng Feature API, AgentGateway, MCP Helm `--atomic` và `kagent` v0.7.2. *(Nếu GCP cấp lại IP VM cũ, chạy `ssh-keygen -R <VM_IP>` trước `make iac-deploy`.)*

```bash
make iac-run-ab-test
```
- *Ý nghĩa:* Chạy script `infra/iac/run-ab-testing-gke.sh` thực thi trọn gói 2 thí nghiệm A/B live trên GKE:
  1. Cập nhật `agentgateway` với route weighted `/ab/v1` (`50% gpt-4o-mini` / `50% gpt-4.1-mini`) và route A2A canary `/a2a/quant-features-agent-canary`.
  2. Áp dụng `configs/llm/kagent/model_config_ab_canary.yaml` (`agentgateway-gpt-4-1-mini`) và `configs/llm/kagent/agent_features_ab_canary.yaml` (`quant-features-agent-canary`).
  3. **A/B LLM (M2-51):** Bắn 20 request thật tới `POST /ab/v1/chat/completions`, ghi nhận model thật OpenAI trả về, tính tỷ lệ phân phối %, p50/avg latency và tokens → lưu `evidence/ab_testing/ab_llm_gateway_report.{json,md}`.
  4. **A/B Agent (M2-50):** Chạy 6 lượt truy vấn A2A theo cặp trên `AAPL`, `NVDA`, `MSFT` so sánh Variant A (`quant-features-agent` / `gpt-4o-mini`) và Variant B (`quant-features-agent-canary` / `gpt-4.1-mini`) gọi chung MCP online features → lưu `evidence/ab_testing/ab_agent_comparison_report.{json,md}`.

---

### 5.5. Bước 4 — Teardown Cloud-C & Quét Sạch GCP

```bash
helm uninstall agentregistry -n agentregistry >/dev/null 2>&1 || true && \
kubectl -n agentregistry delete pvc --all --ignore-not-found=true && \
kubectl delete ns agentregistry --ignore-not-found=true && \
helm uninstall kagent -n kagent >/dev/null 2>&1 || true && \
helm uninstall kagent-crds -n kagent >/dev/null 2>&1 || true && \
kubectl delete ns kagent --ignore-not-found=true && \
helm uninstall mcp-features -n quant-system >/dev/null 2>&1 || true && \
kubectl -n quant-system delete pvc --all --ignore-not-found=true && \
make iac-teardown-ingress && \
terraform -chdir=infra/terraform/environments/prod destroy -auto-approve && \
make iac-cleanup-check | tee evidence/ab_testing/gcp_cleanup_check.log
```
- *Ý nghĩa:* Gỡ toàn bộ Helm releases/PVC/Ingress, hủy sạch toàn bộ 26 tài nguyên Terraform và quét GCP xác nhận `0` tài nguyên tính phí còn sót.

---

### 5.6. Bước 5 — Đồng bộ Tài liệu Nộp Bài & Kiểm tra Cổng Offline Cuối

```bash
make iac-check && helm lint infra/helm/mcp-features
```
- *Ý nghĩa:* Chạy cổng kiểm tra cuối cùng (Terraform fmt/validate, Ansible syntax, Gitleaks `0 leaks`, Batch A `15/15`, Batch B `20/20`, Helm lint `0 failed`) sau khi đã đồng bộ toàn bộ 5 file tài liệu nộp bài (`RUBRIC_TRACKER.md`, `README.md`, `IAC_GCP_ARCHITECTURE.md`, `progress_report.md`, `curr_prob.md`).

---

### 5.7. Xử lý sự cố thường gặp Chặng 5

| Triệu chứng | Nguyên nhân | Cách xử lý |
| :--- | :--- | :--- |
| Nhánh canary A/B LLM trả `HTTP 404` từ OpenAI | API key của project OpenAI hiện tại hỗ trợ `gpt-4.1-mini` nhưng chưa mở `gpt-4.1-nano` | Kiểm tra danh sách model khả dụng qua `GET https://api.openai.com/v1/models` và dùng `gpt-4.1-mini` làm canary (đã cập nhật đồng bộ trong toàn bộ manifests & script). |
| `quant-features-agent-canary` báo `RemoteMCPServer "quant-mcp-gateway" not found` | Tên `RemoteMCPServer` trên cluster là `agentgateway-mcp` | Dùng đúng `name: agentgateway-mcp` trong `configs/llm/kagent/agent_features_ab_canary.yaml`. |
| Locust `GET /v1/features/[ticker]` báo `404` hoặc dừng ở ~780 requests | `run_locust_sla.py` trước đây dùng sai prefix Redis key và giữ `stdout=PIPE` gây đầy buffer 64 KB của uvicorn | Đã sửa `run_locust_sla.py` dùng `mgr.get_redis_client()`, prefix `fv_ticker_technical_indicators:{sym}` và `stdout=DEVNULL`; kết quả đạt `577.75 req/s`, `p95 = 6ms`, `0% fail`. |

---

### 5.8. Nhật ký kiểm chứng thực tế Chặng 5

- **Ngày chạy live:** `2026-12-25` (profile **Cloud-C**: GKE `e2-standard-4`, 60 GB disk, Dataplane V2)
- **CI Coordinator (`M2-33`):** `.github/workflows/ci-coordinator.yml` hợp lệ YAML; `11/11` tests PASS; `agentgateway:v1.7.0 --validate-only` PASS (`evidence/ci/stage5_ci_coordinator_verify.log`).
- **Live A/B LLM Weighted Routing (`M2-51`):** `20/20` HTTP 200 qua `POST /ab/v1/chat/completions`:
  - `gpt-4o-mini`: **`10 requests (50.0%)`**, `p50 = 995.16ms`, `avg = 1033.41ms`, `300 tokens`.
  - `gpt-4.1-mini`: **`10 requests (50.0%)`**, `p50 = 1014.39ms`, `avg = 1057.30ms`, `300 tokens`.
- **Live A/B Agent Multi-ModelConfig (`M2-50`):** `6/6` SUCCESS với dữ liệu thật (`AAPL $133.28`, `NVDA $122.21`, `MSFT $299.35`):
  - Variant A (`quant-features-agent` / `agentgateway-gpt-4o-mini`): `3/3` grounded, avg **`4260.30ms`**, p50 **`4196.32ms`**.
  - Variant B (`quant-features-agent-canary` / `agentgateway-gpt-4-1-mini`): `3/3` grounded, avg **`3360.70ms`**, p50 **`3343.01ms`** (~21% nhanh hơn).
- **Refreshed Verification Gates (`M2-26..30`):**
  - Coverage: **`93.81%`** (`api_feature_fetch.py` 100%, `drift_api.py` 96%, `115/115` tests PASS — `evidence/verification/coverage_summary.txt`, `coverage_html/`).
  - Mutmut: **`85.05%`** (`91` killed / `16` survived — `evidence/verification/mutmut_results.txt`).
  - Hypothesis: **`5/5` PASS** (230 examples — `evidence/verification/hypothesis_idempotency.log`).
  - Locust (với `X-API-Key`): **`577.75 req/s`**, **`p50 = 3ms`**, **`p95 = 6ms`**, **`0.00%` fail** trên `11,461` requests (`evidence/verification/locust_sla_report.html`).
- **Evidence đã lưu:** `evidence/ci/stage5_ci_coordinator_verify.log`, `evidence/ab_testing/ab_llm_gateway_report.{json,md}`, `evidence/ab_testing/ab_agent_comparison_report.{json,md}`, `evidence/ab_testing/kagent_ab_resources.txt`, `evidence/ab_testing/gcp_cleanup_check.log`, `evidence/verification/{coverage_summary.txt,coverage_html/,mutmut_results.txt,hypothesis_idempotency.log,locust_sla_report.html,locust_sla_stats.csv}`.

---

## Tổng hợp — Quy trình vận hành trọn gói từ Bước 1 đến Bước 5 (A→Z)

Mục này gom toàn bộ lệnh cần chạy theo đúng thứ tự chuẩn để dựng **trọn bộ hệ thống Chặng 1 → Chặng 5** trên GCP (**Cloud-C**: `e2-standard-4`, 60 GB disk, Dataplane V2), mở đủ **6 Web UI qua HTTPS**, lấy tài khoản/mật khẩu đăng nhập, kiểm tra **Logs / Metrics / Traces / A/B**, và **hủy sạch toàn bộ tài nguyên GCP** ở cuối phiên.

---

### 6.1. Bước 1 — Xác thực GCP, chuẩn bị lần đầu & kiểm tra offline

**1.1. Đăng nhập tài khoản GCP (chạy trước mỗi phiên nếu phiên cũ đã hết hạn):**

```bash
gcloud auth login
```
- *Ý nghĩa:* Đăng nhập `gcloud` CLI bằng tài khoản Google Cloud để cấp quyền truy cập GCS (`gcloud storage cp`), GKE (`get-credentials`) và Artifact Registry (`docker push`).

```bash
gcloud auth application-default login
```
- *Ý nghĩa:* Tạo/làm mới Application Default Credentials (ADC) để Terraform có thể gọi GCP API tạo và hủy hạ tầng.

**1.2. Thiết lập lần đầu *(chỉ chạy 1 lần duy nhất khi dựng trên máy mới hoặc GCP Project mới)*:**

```bash
cp infra/iac/00-env.sh.example infra/iac/00-env.sh
# Mở infra/iac/00-env.sh điền PROJECT_ID của bạn, sau đó chạy:
source infra/iac/00-env.sh && bash infra/iac/setup-gcp-prereqs.sh
```
- *Ý nghĩa:* Bật các GCP API cần thiết (Compute, GKE, Artifact Registry, IAM), tạo GCS bucket lưu Terraform remote state (`*-quant-tf-state`), tạo Service Account cho Ansible dynamic inventory và sinh khóa SSH.

```bash
cp infra/terraform/environments/prod/backend.tf.example infra/terraform/environments/prod/backend.tf
cp infra/terraform/environments/prod/terraform.tfvars.example infra/terraform/environments/prod/terraform.tfvars
cp infra/ansible/group_vars/vault.yml.example infra/ansible/group_vars/vault.yml
```
- *Ý nghĩa:* Tạo 3 file cấu hình local (đã bị `.gitignore` chặn commit). Điền `project_id`, `ssh_user`, cấu hình Cloud-C (`enable_gke = true`, `gke_node_machine_type = "e2-standard-4"`, `gke_node_disk_size_gb = 60`, `gke_enable_dataplane_v2 = true`, `gke_spot_nodes = false`, `gke_min_nodes = 1`, `spot_vm = false`) vào `terraform.tfvars`, và điền đủ 9 mật khẩu/API key thật (bao gồm `vault_openai_api_key` đã đặt spend limit `$2`) vào `vault.yml`.

```bash
ansible-vault encrypt infra/ansible/group_vars/vault.yml --vault-password-file ~/iac-secrets/ansible-vault-pass
```
- *Ý nghĩa:* Mã hóa file `vault.yml` bằng AES-256 trước khi triển khai để không lưu mật khẩu dạng plaintext trên đĩa.

```bash
make iac-init
```
- *Ý nghĩa:* Khởi tạo Terraform backend trỏ vào GCS remote state bucket và tải provider Google Cloud.

**1.3. Kiểm tra offline trước khi cấp phát cloud (0 đồng):**

```bash
make iac-check && helm lint infra/helm/mcp-features
```
- *Ý nghĩa:* Kiểm tra toàn bộ cú pháp Terraform, Ansible, quét lộ secret bằng Gitleaks (`0 leaks`), kiểm tra cổng Batch A (`15/15`), Batch B (`20/20`) và cú pháp Helm chart MCP Server (`0 failed`).

---

### 6.2. Bước 2 — Cấp phát hạ tầng Cloud-C, Seed GCS & Push 5 Docker Images

```bash
make iac-plan && make iac-apply
```
- *Ý nghĩa:* Tự động cập nhật `admin_cidr` theo địa chỉ IPv4 public hiện tại, xem trước kế hoạch và tạo mới toàn bộ 26 tài nguyên GCP (VPC, Subnet, Firewall, Data VM `e2-standard-2`, GKE Cloud-C `e2-standard-4` Dataplane V2 + Workload Identity, Artifact Registry, GCS Lakehouse). *(Thời gian: ~10 phút.)*

```bash
make iac-seed-gcs
# Hoặc trên máy mới / sau khi /tmp bị xóa sạch:
AUTO_BUILD_DATA=1 make iac-seed-gcs
```
- *Ý nghĩa:* Chạy script `infra/iac/seed-gcs-gold.sh` tìm `feat_ticker_technical_indicators.parquet` (ưu tiên bản bền vững tại `data/lakehouse/gold/`, nếu thiếu và có `AUTO_BUILD_DATA=1` sẽ tự chạy `make lakehouse-offline` và lưu lại vào `data/lakehouse/gold/`), **kiểm tra tính toàn vẹn Parquet** (đọc hợp lệ, `row_count > 0`, đủ cột kỹ thuật bắt buộc & các mã `AAPL`, `NVDA`, `MSFT`, in SHA-256), rồi tải đủ 3 tệp Gold (features + 733 đoạn SEC 10-K + metadata) lên GCS Lakehouse bucket.

```bash
make iac-push-image
```
- *Ý nghĩa:* Build và push image `feature-api:<git-sha>` (`linux/amd64`, tích hợp `X-API-Key`, Prometheus `/metrics` và OpenTelemetry) lên Artifact Registry.

```bash
make iac-push-dashboard
```
- *Ý nghĩa:* Build và push image `chatbot-ui:<git-sha>` (`linux/amd64`, Streamlit độc lập không giữ `OPENAI_API_KEY`, tích hợp LLM/PII telemetry) lên Artifact Registry.

```bash
make iac-push-mcp
```
- *Ý nghĩa:* Build và push image `mcp-features:<git-sha>` (`linux/amd64`, MCP Server SSE `:8005` kèm `MCP_API_KEY`, `ServerMetrics` Prometheus và OTel) lên Artifact Registry.

```bash
make iac-push-kserve
```
- *Ý nghĩa:* Build và push image `quant-inference:<git-sha>` (`linux/amd64`, dịch vụ suy luận LightGBM chuẩn KServe v2 HTTP `:8080`) lên Artifact Registry.

```bash
make iac-push-retrieval
```
- *Ý nghĩa:* Build và push image `quant-retrieval:<git-sha>` (`linux/amd64`, `torch==2.6.0+cpu` + cache sẵn model embedding `BAAI/bge-small-en-v1.5` + `google-cloud-storage`) lên Artifact Registry.

---

### 6.3. Bước 3 — Triển khai toàn bộ dịch vụ lên VM & GKE (Batch A/B, Vault, RAG, Stack C, Observability & 6-UI NGINX)

```bash
ssh-keygen -R "$(terraform -chdir=infra/terraform/environments/prod output -raw vm_external_ip)" 2>/dev/null || true
```
- *Ý nghĩa:* Xóa host key SSH cũ trong `~/.ssh/known_hosts` phòng trường hợp GCP cấp lại đúng địa chỉ External IP VM của phiên trước (tránh lỗi `REMOTE HOST IDENTIFICATION HAS CHANGED`).

```bash
make iac-inventory
```
- *Ý nghĩa:* Sinh file dynamic inventory `infra/ansible/inventory.gcp.yml` (chmod `600`) và kiểm tra Ansible tìm thấy đúng VM `quant-edai-app-vm`.

```bash
make iac-deploy
```
- *Ý nghĩa:* Chạy Ansible playbook `site.yml` hardening VM (cài `gcloud`, 2 GB swap, Docker CE), triển khai `trading-lite` với Redis dùng `redis.conf 0600` và tự động nạp dữ liệu kỹ thuật từ GCS vào Redis. *(Chạy lại lần 2 nếu cần xác nhận idempotency `changed=0`.)*

```bash
make iac-verify
```
- *Ý nghĩa:* Kiểm chứng sống trên VM: `/health` trả `200`, gọi `/v1/features/AAPL` thiếu `X-API-Key` bị chặn `401`, và có `X-API-Key` trả dữ liệu `AAPL` `200`.

```bash
bash infra/iac/deploy-gke-demo.sh
```
- *Ý nghĩa:* Triển khai `quant-feature-fetch-api` (`ClusterIP :8000`) trong namespace `kserve-inference` kết nối vào Redis nội bộ trên VM qua VPC Firewall `:6379`.

```bash
bash infra/iac/deploy-llm-gateway-gke.sh
```
- *Ý nghĩa:* Tạo Secret `agentgateway-secrets` (chứa `OPENAI_API_KEY`, `GATEWAY_API_KEY`) và triển khai `AgentGateway v1.7.0` (`ClusterIP :3000`) trong namespace `quant-system`.

```bash
bash infra/iac/deploy-chatbot-ui-gke.sh
```
- *Ý nghĩa:* Triển khai `quant-chatbot-ui` (`ClusterIP :8501`) trong namespace `quant-system` (cách ly hoàn toàn `OPENAI_API_KEY`, chỉ kết nối HTTP tới AgentGateway và Feature API).

```bash
make iac-deploy-vault
```
- *Ý nghĩa:* Cài **HashiCorp Vault** (standalone non-dev + PVC 1 GiB + Kubernetes Auth + 3 least-privilege policies + Vault Agent Injector) trên namespace `vault` và gắn secret injection cho 3 dịch vụ Batch B.

```bash
make iac-deploy-rag-backend
```
- *Ý nghĩa:* Dựng **Qdrant** (`:6333`), chạy Job `qdrant-gcs-seed` (Workload Identity `qdrant-seed-sa`) nạp đủ **733 points** SEC 10-K + tạo alias `financial_filings_en_active`, rồi dựng **Retrieval** (`:8001`) và **KServe v2 Inference** (`:8080`).

```bash
make iac-deploy-stack-c
```
- *Ý nghĩa:* Triển khai trọn bộ **Stack C Multi-Agent**: cài `quant-mcp` bằng Helm `--atomic`, nâng cấp AgentGateway mở đủ 3 mặt phẳng (LLM + MCP + A2A + Weighted A/B + OTel/Prometheus), cài `kagent` v0.7.2, cài `agentregistry` v0.5.0, triển khai 3 Agents (`quant-features-agent`, `quant-research-agent`, `quant-coordinator-agent` `replicas: 2` + HPA `2→4`), áp dụng Dataplane V2 NetworkPolicies và publish đủ 3 agents lên Registry.

```bash
bash infra/iac/deploy-chatbot-ingress-gke.sh
```
- *Ý nghĩa:* Cài `ingress-nginx` (Helm `4.15.1`, bật trả mã `429` khi vượt rate limit), nhận **1 GCP External Load Balancer IP duy nhất**, tạo TLS + Basic Auth cho Chatbot UI và kiểm chứng `401 / 200 / 429`.

```bash
make iac-deploy-observability
```
- *Ý nghĩa:* Triển khai toàn bộ stack **Observability** (`otel-collector`, `jaeger`, `loki`, `promtail`, `node-exporter`, `prometheus` kèm 5 Alert Rules, `grafana` kèm 4 Dashboards), siết NetworkPolicy bảo vệ `/metrics` (chỉ Prometheus được scrape), đồng bộ Multi-SAN TLS + Basic Auth cho 4 namespace UI và mở đủ **6 UI qua HTTPS trên cùng 1 Load Balancer**.

---

### 6.4. Bước 4 — Lấy URL, tài khoản/mật khẩu đăng nhập & kiểm tra Chatbot, Logs, Metrics, Traces, A/B

**4.1. In ra danh sách đầy đủ 6 URL HTTPS đang hoạt động:**

```bash
LB_IP="$(kubectl -n ingress-nginx get svc ingress-nginx-controller -o jsonpath='{.status.loadBalancer.ingress[0].ip}')"
echo "1. Chatbot UI        : https://quant.${LB_IP}.sslip.io/"
echo "2. Grafana UI        : https://quant.${LB_IP}.sslip.io/grafana"
echo "3. Logs UI (Loki)    : https://quant.${LB_IP}.sslip.io/logs"
echo "4. Jaeger UI         : https://quant.${LB_IP}.sslip.io/jaeger"
echo "5. kagent Agent UI   : https://agent.${LB_IP}.sslip.io/"
echo "6. Agent Registry UI : https://registry.${LB_IP}.sslip.io/"
```
- *Ý nghĩa:* Lấy địa chỉ IP công khai của External Load Balancer và in chính xác 6 đường dẫn HTTPS để mở trực tiếp trên trình duyệt (chấp nhận cảnh báo Self-Signed Certificate khi trình duyệt hỏi).

**4.2. Lấy tài khoản và mật khẩu đăng nhập (Basic Auth) cho cả 6 Web UI:**

```bash
echo "Basic Auth Username: quantadmin"
ansible-vault view --vault-password-file ~/iac-secrets/ansible-vault-pass infra/ansible/group_vars/vault.yml \
  | grep -E '^vault_(ingress_basic_auth_password|feature_api_key|gateway_api_key):'
```
- *Ý nghĩa:* Giải mã tại chỗ (chỉ in ra màn hình, không ghi ra file) mật khẩu đăng nhập web (`vault_ingress_basic_auth_password` dùng cùng username `quantadmin`), kèm `vault_feature_api_key` và `vault_gateway_api_key` nếu cần test API bằng `curl`.

**4.3. Cách thao tác nhanh trên từng Web UI sau khi đăng nhập:**

| Web UI | Thao tác trên trình duyệt để xem kết quả |
| :--- | :--- |
| **Chatbot UI** (`/`) | Kiểm tra cột trái `Feature API: HTTP 200`, `Gateway Auth: Configured` → bấm 1 nút **Quick Prompts** (VD: `AAPL`) → mở mục `Live Feature Context` xem dữ liệu kỹ thuật thật từ Redis VM. |
| **kagent Agent UI** (`agent.<LB_IP>`) | Ở màn hình đầu tiên, bấm **`Skip wizard`** (góc dưới trái) → thấy thẻ các Agent (`quant-coordinator-agent`, `quant-features-agent`, `quant-research-agent`) → bấm vào `quant-coordinator-agent` để chat trực tiếp và xem A2A/MCP tool calls. |
| **Agent Registry UI** (`registry.<LB_IP>`) | Bấm sang tab **`Agents (3)`** ở thanh trên cùng để xem danh sách 3 agent đã publish chuẩn `ar.dev/v1alpha1`. |
| **Grafana UI** (`/grafana`) | Mở menu trái **`Dashboards` → `Quant EDAI`** để xem đủ 4 dashboard: *Web API & SLA*, *GKE Infrastructure (CPU/RAM/Disk/Net)*, *LLM/MCP/Agent & PII/Safety*, và *Centralized Logs (Loki)*. |
| **Logs UI** (`/logs`) | Tự động chuyển vào dashboard log tập trung của Loki; có thể vào **`Explore` → `Loki`** và lọc bằng `{app="agentgateway"}`, `{app="quant-mcp"}`, hoặc `{namespace="quant-system"} |= "ERROR"`. |
| **Jaeger UI** (`/jaeger`) | Ở cột trái chọn **`Service` → `agentgateway`** (hoặc `quant-mcp-backend`, `quant-feature-fetch-api`) → bấm **`Find Traces`** → bấm vào 1 trace xem waterfall timeline từng span. |

**4.4. Chạy bộ kiểm chứng tự động (sinh traffic thật + thu toàn bộ evidence & 10 ảnh màn hình):**

```bash
make iac-verify-stack-c
```
- *Ý nghĩa:* Kiểm chứng end-to-end Stack C: MCP auth `401`, AgentGateway liệt kê đủ 3 MCP tools, `AgentWarmupPool` `3/3`, gọi AAPL Investment Memo qua Coordinator + A2A + MCP + `gpt-4o-mini`, và chạy negative test Dataplane V2 NetworkPolicy trực tiếp từ pod agent (`6/6 PASS`).

```bash
make iac-verify-observability
```
- *Ý nghĩa:* Sinh traffic thật toàn hệ thống, xác nhận 7 Prometheus targets UP + 5 Alert Rules active, xác nhận Loki log streams và Jaeger traces, kiểm chứng NetworkPolicy bảo vệ `/metrics`, kiểm chứng cả 6 UI qua HTTPS (`401 / 200 / 429`), và tự động chụp 10 ảnh PNG vào `evidence/observability/screenshots/`.

```bash
make iac-run-ab-test
```
- *Ý nghĩa:* Triển khai nhánh canary `gpt-4.1-mini` (`ModelConfig` + `quant-features-agent-canary`), chạy thực nghiệm live **A/B LLM 50/50** (`20` requests tới `/ab/v1`) và **A/B Agent Multi-ModelConfig** (`6` lượt so sánh trên `AAPL`, `NVDA`, `MSFT`), lưu báo cáo vào `evidence/ab_testing/`.

**4.5. Các lệnh CLI kiểm tra nhanh trạng thái Pod, Logs, Metrics và Alerts:**

```bash
kubectl get pods,svc,ingress,hpa -A
```
- *Ý nghĩa:* Xem toàn cảnh mọi Pod (`Running`), Service (`ClusterIP`, duy nhất 1 `LoadBalancer` của `ingress-nginx`), 5 Ingress và HPA Coordinator trên toàn cluster.

```bash
kubectl -n quant-system logs deploy/agentgateway --tail=50
```
- *Ý nghĩa:* Đọc trực tiếp 50 dòng log mới nhất của AgentGateway để theo dõi request LLM (`/v1/chat/completions`), Weighted A/B (`/ab/v1`), MCP (`tools/call`) và A2A (`message/send`).

```bash
kubectl -n quant-system logs deploy/quant-mcp --tail=50
```
- *Ý nghĩa:* Đọc trực tiếp log thực thi của 3 MCP tools (`fetch_ticker_quant_features`, `predict_ticker_direction`, `search_filing_chunks`) kèm correlation ID và latency từng lần gọi.

```bash
kubectl -n observability port-forward svc/prometheus 9090:9090
```
- *Ý nghĩa:* Mở cổng tạm `http://127.0.0.1:9090/alerts` và `http://127.0.0.1:9090/targets` trên máy local để kiểm tra trực tiếp 5 Alert Rules và trạng thái UP của từng target trong Prometheus mà không cần expose Prometheus ra Internet. *(Nhấn `Ctrl+C` để đóng khi xem xong.)*

---

### 6.5. Bước 5 — Dọn sạch toàn bộ service, hủy hạ tầng GCP & kiểm tra cleanup (Bắt buộc)

**Luôn chạy đủ 3 lệnh dưới đây ngay sau khi demo/kiểm chứng xong để dừng phát sinh phí GCP:**

```bash
helm uninstall agentregistry -n agentregistry >/dev/null 2>&1 || true && \
kubectl -n agentregistry delete pvc --all --ignore-not-found=true && \
kubectl delete ns agentregistry --ignore-not-found=true && \
helm uninstall kagent -n kagent >/dev/null 2>&1 || true && \
helm uninstall kagent-crds -n kagent >/dev/null 2>&1 || true && \
kubectl delete ns kagent --ignore-not-found=true && \
helm uninstall vault -n vault >/dev/null 2>&1 || true && \
kubectl -n vault delete pvc --all --ignore-not-found=true && \
kubectl delete ns vault --ignore-not-found=true && \
helm uninstall mcp-features -n quant-system >/dev/null 2>&1 || true && \
kubectl -n quant-system delete pvc --all --ignore-not-found=true && \
kubectl delete ns observability --ignore-not-found=true
```
- *Ý nghĩa:* Gỡ sạch toàn bộ Helm releases (`agentregistry`, `kagent`, `kagent-crds`, `vault`, `mcp-features`) và xóa toàn bộ PVC (ổ đĩa Postgres của `agentregistry`, ổ đĩa 1 GiB `data-vault-0` của Vault) + namespace `observability` **trước khi hủy cluster** để không để sót GCE Persistent Disk mồ côi.

```bash
make iac-teardown-ingress && \
terraform -chdir=infra/terraform/environments/prod destroy -auto-approve
```
- *Ý nghĩa:* Xóa toàn bộ 5 NGINX Ingress và gỡ `ingress-nginx` để GCP giải phóng External Load Balancer / Forwarding Rule / External IP trước, sau đó hủy toàn bộ 26 tài nguyên Terraform (GKE Cloud-C, VM Data, VPC, Subnet, Firewall, Artifact Registry, GCS Lakehouse bucket). *(Thời gian: ~10–12 phút.)*

```bash
make iac-cleanup-check
```
- *Ý nghĩa:* Quét toàn bộ GCP Project xác nhận còn đúng **`0` GKE cluster, `0` VM, `0` Persistent Disk, `0` External IP, `0` Forwarding Rule / Target Pool / Backend Service** (chỉ giữ lại duy nhất bucket `*-quant-tf-state` không đáng kể phí để tái sử dụng cho lần sau).

***(Tùy chọn — kiểm định chất lượng local 0 đồng sau khi tắt cloud):***

```bash
make test-coverage && make test-mutation && make test-property
```
- *Ý nghĩa:* Chạy lại bộ kiểm thử local gồm Coverage (`>= 90%`), Mutation Testing (`> 80%`) và Hypothesis Idempotency để xác nhận mã nguồn luôn đạt chuẩn trước khi commit/nộp bài.
