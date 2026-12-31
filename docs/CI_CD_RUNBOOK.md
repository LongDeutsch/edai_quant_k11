# Sổ Tay Vận Hành CI/CD — Quant EDAI Platform (`CI_CD_RUNBOOK.md`)

- **Phạm vi hiện tại:**
  - **Phase 0 — Repo Hygiene & Refactor CD Tối Thiểu** (100% offline, `$0` GCP).
  - **Phase 1 — Jenkins VM (`environments/cicd`) + GCP Secret Manager + GitHub App & Multibranch Pipeline**.
  - **Phase 2 — Jenkins CI & Build Gate (`Stages 1–4`)**: Change Detection, Static/Security/Manifest Gates, Full 315 Unit Tests + `>=90%` Coverage, Sequential 5-Image Buildx, Blocking Trivy `CRITICAL`, CycloneDX SBOM, Push Artifact Registry (`main`) & Server-Side Retag-Only (`v*.*.*`).
- **Tài liệu thiết kế gốc:** [rubic/plan_cd_jenkins.md](../rubic/plan_cd_jenkins.md)
- **Kiến trúc CI/CD đã chốt:** Hybrid (**GitHub Actions** làm Fast PR Gate + **Jenkins trên GCP VM `e2-standard-4`** làm Heavy Build & Push-based CD cho Data VM + GKE Cloud-C).

---

## Mục Lục

1. [Mục Tiêu Của Phase 0 & Điều Kiện Tiên Quyết](#1-mục-tiêu-của-phase-0--điều-kiện-tiên-quyết)
2. [Bước 1 — Kiểm Tra Vệ Sinh Repo, `.dockerignore` & Quét Gitleaks](#2-bước-1--kiểm-tra-vệ-sinh-repo-dockerignore--quét-gitleaks)
3. [Bước 2 — Kiểm Chứng Bộ Test, Coverage `>=90%` & 8 Airflow DAGs](#3-bước-2--kiểm-chứng-bộ-test-coverage-90--8-airflow-dags)
4. [Bước 3 — Kiểm Chứng Helm Digest (`mcp-features`) & Kustomize Base](#4-bước-3--kiểm-chứng-helm-digest-mcp-features--kustomize-base)
5. [Bước 4 — Kiểm Chứng Terraform & Ansible Sẵn Sàng Cho Jenkins Nội VPC](#5-bước-4--kiểm-chứng-terraform--ansible-sẵn-sàng-cho-jenkins-nội-vpc)
6. [Bước 5 — Kiểm Chứng Scripts Deploy, Chốt Chặn `iac-destroy` & Smoke In-Cluster](#6-bước-5--kiểm-chứng-scripts-deploy-chốt-chặn-iac-destroy--smoke-in-cluster)
7. [Bước 6 — Commit, Push & Kích Hoạt 5 GitHub Actions PR Gate](#7-bước-6--commit-push--kích-hoạt-5-github-actions-pr-gate)
8. [Bảng Biến Môi Trường CD Chuẩn Hóa (Dùng Cho Jenkins Phase 1–3)](#8-bảng-biến-môi-trường-cd-chuẩn-hóa-dùng-cho-jenkins-phase-13)
9. [Xử Lý Sự Cố Nhanh (Troubleshooting)](#9-xử-lý-sự-cố-nhanh-troubleshooting)
10. [Phase 1 — Hướng Dẫn Dựng Jenkins VM, Secret Manager & Kết Nối GitHub](#10-phase-1--hướng-dẫn-dựng-jenkins-vm-secret-manager--kết-nối-github)
    - [10.0. Tổng quan kiến trúc và luồng vận hành Phase 1](#100-tổng-quan-kiến-trúc-và-luồng-vận-hành-phase-1)
    - [10.1. Chuẩn bị SSH Key Jenkins & Nạp 10 Secrets lên GCP Secret Manager](#101-chuẩn-bị-ssh-key-jenkins--nạp-10-secrets-lên-gcp-secret-manager)
    - [10.2. Dựng Jenkins VM Bằng Terraform Tách State (`environments/cicd`)](#102-dựng-jenkins-vm-bằng-terraform-tách-state-environmentscicd)
    - [10.3. Cập Nhật `jenkins_cidr` & SSH Key Vào `environments/prod` (và K8s RBAC)](#103-cập-nhật-jenkins_cidr--ssh-key-vào-environmentsprod-và-k8s-rbac)
    - [10.4. Bootstrap Docker, UFW & Khởi Chạy Jenkins + Agent + Caddy HTTPS Trên VM](#104-bootstrap-docker-ufw--khởi-chạy-jenkins--agent--caddy-https-trên-vm)
    - [10.5. Tạo GitHub App, Nạp 5 Credentials & Tạo Multibranch Pipeline](#105-tạo-github-app-nạp-5-credentials--tạo-multibranch-pipeline)
    - [10.6. Bật Branch Protection & Kiểm Chứng Mạch 2 Chiều GitHub ↔ Jenkins](#106-bật-branch-protection--kiểm-chứng-mạch-2-chiều-github--jenkins)
    - [10.7. Quy Trình Tắt / Bật Jenkins VM Tiết Kiệm Chi Phí GCP](#107-quy-trình-kiểm-tra-trạng-thái--tắt--bật-jenkins-vm-tiết-kiệm-chi-phí-gcp-máy-local)
11. [Phase 2 — Hướng Dẫn Dựng & Vận Hành CI + Build Gate (Stages 1–4)](#11-phase-2--hướng-dẫn-dựng--vận-hành-ci--build-gate-stages-14)
    - [11.0. Tổng quan kiến trúc & luồng vận hành Phase 2](#110-tổng-quan-kiến-trúc--luồng-vận-hành-phase-2)
    - [11.0.1. Chuẩn bị & Kiểm tra hệ thống trước khi chạy Phase 2 (Pre-flight Checklist)](#1101-chuẩn-bị--kiểm-tra-hệ-thống-trước-khi-chạy-phase-2-pre-flight-checklist)
    - [11.1. Cập nhật & Rebuild `quant-amd64-agent` trên Jenkins VM](#111-cập-nhật--rebuild-quant-amd64-agent-trên-jenkins-vm)
    - [11.2. Kiểm chứng Offline toàn bộ chốt chặn Phase 2 trên Máy Local](#112-kiểm-chứng-offline-toàn-bộ-chốt-chặn-phase-2-trên-máy-local)
    - [11.3. Kích hoạt & Nghiệm thu 3 Kịch bản Live (PR Dry-Run, `main` Push GAR, Tag `v*.*.*` Retag-Only)](#113-kích-hoạt--nghiệm-thu-3-kịch-bản-live-pr-dry-run-main-push-gar-tag-v-retag-only)
    - [11.4. Quản lý Trivy CVE Waiver Có Hạn Dùng](#114-quản-lý-trivy-cve-waiver-có-hạn-dùng)
    - [11.5. Xử lý sự cố thường gặp ở Phase 2](#115-xử-lý-sự-cố-thường-gặp-ở-phase-2)

---

## 1. Mục Tiêu Của Phase 0 & Điều Kiện Tiên Quyết

Phase 0 biến codebase từ trạng thái "chạy tay trên máy cá nhân" sang trạng thái **CI/CD-ready**:
- Không còn file rác, secret hay dữ liệu lớn lọt vào Git / Docker build context.
- 5 GitHub Actions workflows chặn được lỗ hổng `CRITICAL` (Trivy), quét đủ 5 cloud images (tách job riêng cho `quant-retrieval` và `quant-inference` tránh tràn disk runner), kiểm tra đủ 8 Airflow DAGs, `shellcheck` và `kubeconform`.
- Toàn bộ 5 cloud services (4 GKE apps qua Kustomize + `mcp-features` qua Helm + `feature-api` trên Data VM qua Ansible) đều hỗ trợ triển khai bằng **Image Digest bất biến (`@sha256:...`)** và cấm `:latest`.
- Các script deploy, Terraform và Ansible không còn phụ thuộc cứng vào file local (`vault.yml`, `terraform output`, 1 IP nhà duy nhất) và đã có sẵn script smoke test in-cluster (`verify-k8s-smoke.sh`).

### Kiểm tra công cụ cần có trên máy local

```bash
git --version && python3 --version && terraform -version | head -n 1 && helm version --short && kubectl version --client --short 2>/dev/null || kubectl version --client
```
- **Ý nghĩa:** Xác nhận máy local đã cài đủ các công cụ nền (`git`, `python3`, `terraform`, `helm`, `kubectl`) trước khi chạy kiểm chứng offline.

```bash
which gitleaks ansible-playbook
```
- **Ý nghĩa:** Kiểm tra máy đã có CLI `gitleaks` (quét rò rỉ secret nhanh không cần bật Docker) và `ansible-playbook` (kiểm tra cú pháp playbook/role).

---

## 2. Bước 1 — Kiểm Tra Vệ Sinh Repo, `.dockerignore` & Quét Gitleaks

### 2.1. Kiểm tra không còn file rác ở root & trạng thái Git

```bash
git status --short
```
- **Ý nghĩa:** Liệt kê toàn bộ file đang sửa hoặc mới tạo trong workspace, đảm bảo không có các file rác 0-byte (`=`, `CACHED`, `resolve`, `transferring`) hay thư mục tạm `.ansible-tmp-check/` (đã được chặn trong `.gitignore`).

### 2.2. Kiểm tra `.dockerignore` đã chặn secret & dữ liệu nặng

```bash
grep -E "^\.env|vault\.yml|infra/terraform|paper_trading|\*\.db|^data$|^mlruns$" .dockerignore
```
- **Ý nghĩa:** Xác nhận `.dockerignore` đã loại trừ các file nhạy cảm (`.env`, `vault.yml`, `infra/terraform`) và file dữ liệu lớn (`data/`, `mlruns/`, `*.db`) khỏi Docker build context — đồng thời vẫn giữ `models/` để `Dockerfile.kserve` đóng gói model bình thường.

### 2.3. Kiểm tra `HEALTHCHECK` của cả 5 production cloud Dockerfiles

```bash
grep -n "^HEALTHCHECK" infra/docker/Dockerfile.{serving,dashboard,mcp,retrieval,kserve}
```
- **Ý nghĩa:** Xác nhận toàn bộ 5 image triển khai lên cloud (`serving`, `dashboard`, `mcp`, `retrieval`, `kserve`) đều đã có lệnh `HEALTHCHECK` ở tầng Docker container.

### 2.4. Quét secret bằng Gitleaks

```bash
gitleaks protect --staged --config .gitleaks.toml --redact
```
- **Ý nghĩa:** Quét toàn bộ các thay đổi đã `git add` dựa trên quy tắc `.gitleaks.toml` (ẩn giá trị secret bằng `--redact`). Kết quả bắt buộc phải là **`no leaks found`** (exit code `0`) trước khi commit.

---

## 3. Bước 2 — Kiểm Chứng Bộ Test, Coverage `>=90%` & 8 Airflow DAGs

### 3.1. Chạy cổng độ phủ mã nguồn (`>=90%`)

```bash
make test-coverage
```
- **Ý nghĩa:** Chạy 5 bộ unit test trọng yếu (`test_ep_bva.py`, `test_feature_api_auth.py`, `test_phase4_mlops.py`, `test_mlops_workflow.py`, `test_quant_metrics.py`) đo độ phủ trên đủ 3 module khai báo trong `pyproject.toml` (`api_feature_fetch.py`, `drift_api.py`, `quant/metrics.py`). Lệnh tự động **fail** nếu tổng coverage dưới `90%`.

### 3.2. Chạy bộ test Coordinator, Idempotency (Hypothesis) & Observability

```bash
PYTHONPATH=src .venv/bin/python -m pytest tests/unit/test_coordinator_ci.py tests/unit/test_idempotency.py tests/unit/test_observability.py -v
```
- **Ý nghĩa:** Xác nhận các hợp đồng multi-agent (`kagent`, `aregistry`, `AgentGateway`), kiểm thử property-based idempotency (`test_idempotency.py` — vừa được bổ sung vào `ci-stream-features.yml`) và metrics/telemetry đều PASS 100%.

### 3.3. Kiểm tra cú pháp AST cho toàn bộ 8 Airflow DAGs

```bash
python3 -c '
import ast, pathlib
dags = sorted(pathlib.Path("orchestration/dags").glob("dag_*.py"))
assert len(dags) >= 8, f"Found only {len(dags)} DAGs"
for p in dags:
    src = p.read_text(encoding="utf-8")
    ast.parse(src, filename=str(p))
    assert "DAG(" in src or "@dag" in src
print(f"[OK] Validated {len(dags)} Airflow DAG files")
'
```
- **Ý nghĩa:** Kiểm tra cú pháp Python (AST) và khai báo `DAG` cho toàn bộ 8 file trong `orchestration/dags/dag_*.py` (khớp chính xác bước kiểm tra mới trong `.github/workflows/ci-rag-pipeline.yml`).

---

## 4. Bước 3 — Kiểm Chứng Helm Digest (`mcp-features`) & Kustomize Base

### 4.1. Kiểm tra `helm lint`, deploy bằng Digest và cơ chế chặn `:latest`

```bash
helm lint infra/helm/mcp-features
```
- **Ý nghĩa:** Kiểm tra cấu trúc chart, cú pháp Go template và `values.yaml` của MCP Server.

```bash
helm template mcp-features infra/helm/mcp-features \
  --set image.digest=sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef \
  | grep "image:"
```
- **Ý nghĩa:** Render thử manifest Helm khi truyền Digest — kết quả phải xuất ra đúng định dạng bất biến `...mcp-features@sha256:012345...` (dùng `@`, không dùng `:`).

```bash
! helm template mcp-features infra/helm/mcp-features --set image.tag=latest >/dev/null 2>&1 && echo "[OK] Helm đã chặn tag :latest"
```
- **Ý nghĩa:** Kiểm chứng cơ chế fail-closed: nếu ai đó cố tình truyền `--set image.tag=latest`, Helm lập tức báo lỗi và từ chối render.

### 4.2. Kiểm tra Kustomize Base (ConfigMap hash + Vault annotations + Digest)

```bash
kubectl kustomize infra/k8s/gke/kustomize/base > /tmp/kustomize_render.yaml
```
- **Ý nghĩa:** Render toàn bộ manifest ứng dụng GKE từ `infra/k8s/gke/kustomize/base` (gồm Feature API, Chatbot UI, Retrieval, Inference, AgentGateway và Dataplane V2 NetworkPolicies) ra file tạm mà **không dùng `sed`**.

```bash
grep -E "name: agentgateway-config-|serviceAccountName:|image: asia-southeast1" /tmp/kustomize_render.yaml
```
- **Ý nghĩa:** Xác nhận 3 điều kiện sống còn cho CD & Rollback:
  1. `ConfigMap` của AgentGateway có hậu tố hash (vd `agentgateway-config-mk926c5gk4`) **và** `Deployment/agentgateway` mount đúng tên hash đó (giúp rollback hoàn tác cả ConfigMap lẫn Pod).
  2. Các `serviceAccountName` (`feature-api-sa`, `chatbot-ui-sa`, `agentgateway-sa`) và Vault annotations nằm sẵn trong manifest nguồn.
  3. Cả 4 image đều sẵn sàng để Jenkins CD ghi đè sang `@sha256:...`.

```bash
rm -f /tmp/kustomize_render.yaml
```
- **Ý nghĩa:** Dọn file render tạm sau khi kiểm tra xong.

---

## 5. Bước 4 — Kiểm Chứng Terraform & Ansible Sẵn Sàng Cho Jenkins Nội VPC

### 5.1. Kiểm tra định dạng và tính hợp lệ Terraform (offline)

```bash
terraform -chdir=infra/terraform fmt -check -recursive
```
- **Ý nghĩa:** Đảm bảo toàn bộ file `.tf` trong `modules/{gke,network,compute_vm}` và `environments/prod` đúng chuẩn format HCL (khớp với `ci-iac.yml`).

```bash
terraform -chdir=infra/terraform/environments/prod init -backend=false -input=false >/dev/null
terraform -chdir=infra/terraform/environments/prod validate
```
- **Ý nghĩa:** Xác thực cú pháp, kiểu biến và validation rules của Terraform offline (`-backend=false`), bao gồm các biến mới `jenkins_cidr` (chặn `0.0.0.0/0`), `extra_authorized_cidrs` (GKE), rule firewall nội VPC `allow_jenkins_internal_cd` và `extra_ssh_pub_key_paths` (multi SSH keys).

### 5.2. Kiểm tra cú pháp Ansible Playbooks & Roles

```bash
(cd infra/ansible && ansible-playbook -i localhost, --syntax-check playbooks/site.yml && ansible-playbook -i localhost, --syntax-check playbooks/healthcheck.yml)
```
- **Ý nghĩa:** Kiểm tra cú pháp YAML, Jinja2 và cấu trúc role của `site.yml` và `healthcheck.yml` sau khi nâng cấp:
  - `common_hardening`: mở host UFW theo danh sách `quant_allowed_cidrs` (Admin + Jenkins internal IP) và kiểm tra thiếu bất kỳ CIDR nào.
  - `site.yml`: tự động bỏ qua `group_vars/vault.yml` nếu 4 biến mật khẩu đã truyền qua file tạm `-e @<file>`.
  - `group_vars/all.yml` & `quant_stack_deploy`: ưu tiên deploy Data VM bằng **Digest** (`quant_feature_api_digest` → `@sha256:...`), fallback về tag SHA khi chạy tay.

### 5.3. Kiểm tra chế độ Internal IP của GCP Dynamic Inventory (chỉ xem biến, không cần kết nối VM)

```bash
bash -n infra/ansible/scripts/render-gcp-inventory.sh
```
- **Ý nghĩa:** Xác nhận script sinh inventory `render-gcp-inventory.sh` (đã thêm cờ `ANSIBLE_USE_INTERNAL_IP=1` để xuất `ansible_host: networkInterfaces[0].networkIP`) không có lỗi cú pháp Bash.

---

## 6. Bước 5 — Kiểm Chứng Scripts Deploy, Chốt Chặn `iac-destroy` & Smoke In-Cluster

### 6.1. Kiểm tra cú pháp Bash toàn bộ scripts `infra/iac/*.sh`

```bash
for s in infra/iac/*.sh; do bash -n "$s"; done && echo "[OK] Tất cả script infra/iac/*.sh hợp lệ"
```
- **Ý nghĩa:** Kiểm tra lỗi cú pháp cho toàn bộ 28 script trong `infra/iac/` (bao gồm `verify-k8s-smoke.sh` mới tạo và các script `deploy-*-gke.sh`, `refresh-admin-cidr.sh` vừa cập nhật).

### 6.2. Kiểm tra Batch A offline verification (15 kiểm tra bảo mật & hardening)

```bash
BATCH_A_SKIP_PHASES=1 bash infra/iac/verify-batch-a.sh
```
- **Ý nghĩa:** Xác nhận các thay đổi của Phase 0 không làm hỏng bất kỳ tiêu chuẩn hardening Batch A nào (kỳ vọng `15 đạt / 0 chưa đạt`).

### 6.3. Kiểm tra chốt chặn `CD_MODE=1` của `deploy-vault-gke.sh`

```bash
! CD_MODE=1 bash infra/iac/deploy-vault-gke.sh 2>/dev/null && echo "[OK] deploy-vault-gke.sh đã chặn chạy lặp trong App CD"
```
- **Ý nghĩa:** Đảm bảo script bootstrap Vault 1 lần sẽ lập tức từ chối chạy nếu bị gọi nhầm trong pipeline App CD (`CD_MODE=1`).

### 6.4. Cách chạy Smoke Test In-Cluster (`verify-k8s-smoke.sh`) khi có cụm GKE đang sống

*(Không cần chạy ở bước offline; dùng khi đã bật GKE Cloud-C ở Phase 3 hoặc test live)*

```bash
FEATURE_API_KEY="<key>" \
GATEWAY_API_KEY="<key>" \
MCP_API_KEY="<key>" \
VM_INTERNAL_IP="<ip-noi-bo-data-vm>" \
INGRESS_BASIC_AUTH_PASSWORD="<pass>" \
bash infra/iac/verify-k8s-smoke.sh
```
- **Ý nghĩa:** Khởi tạo các pod Python tạm **ngay bên trong GKE** với đúng label được Dataplane V2 `NetworkPolicy` cho phép (`app=quant-mcp`, `app=agentgateway`, `quant-edai.io/role=agent`) để kiểm chứng: Feature API (`401/200`), Retrieval (`ready=200`), Qdrant (`733 points`), Inference (`ready=200`), MCP (`401/200`), AgentGateway (`401/200`), Chatbot UI (`zero OPENAI_API_KEY`), VM Feature API và Ingress HTTPS — **không dùng `kubectl port-forward` cổng cố định**.

---

## 7. Bước 6 — Commit, Push & Kích Hoạt 5 GitHub Actions PR Gate

Để kiểm chứng toàn bộ 5 GitHub Actions workflows vừa vá mà vẫn giữ nhánh `main` sạch, nên đẩy Phase 0 qua một nhánh riêng và mở Pull Request:

```bash
git checkout -b chore/phase0-jenkins-cd-prep
```
- **Ý nghĩa:** Tạo nhánh riêng cho Phase 0 từ `main` để mở PR kiểm thử 5 GitHub Actions workflows trước khi merge.

```bash
git add -A
git status --short
```
- **Ý nghĩa:** Đưa toàn bộ thay đổi Phase 0 vào staging area và rà soát nhanh danh sách file lần cuối (đảm bảo không có file thừa như `evidence/verification/coverage_html/`).

```bash
gitleaks protect --staged --config .gitleaks.toml --redact
```
- **Ý nghĩa:** Chạy chốt chặn secret lần cuối ngay trên các file sắp commit (phải trả về `no leaks found`).

```bash
git commit -m "chore(cicd): complete phase 0 repo hygiene, gha hardening, kustomize base and cd script prep"
git push -u origin chore/phase0-jenkins-cd-prep
```
- **Ý nghĩa:** Lưu commit Phase 0 và đẩy nhánh lên GitHub. Sau đó mở Pull Request vào `main` trên GitHub để xác nhận cả 5 workflow (`ci-iac`, `ci-mcp-agent`, `ci-rag-pipeline`, `ci-stream-features`, `ci-coordinator`) chạy xanh, rồi bấm Merge.

---

## 8. Bảng Biến Môi Trường CD Chuẩn Hóa (Dùng Cho Jenkins Phase 1–3)

Từ Phase 0 trở đi, toàn bộ scripts và Ansible đã hỗ trợ chạy sạch trên Jenkins mà **không cần file `vault.yml` hay `.terraform/` cục bộ**:

| Biến môi trường | Nơi sử dụng | Ý nghĩa |
| :--- | :--- | :--- |
| `CD_MODE=1` | `deploy-stack-c-gke.sh`, `deploy-vault-gke.sh` | Bật chế độ App CD: cấm tự sinh `MCP_API_KEY`, cấm chạy lại bootstrap Vault & bỏ qua bước xoay JWT của `aregistry` |
| `SKIP_PORT_FORWARD_SMOKE=1` | `deploy-rag-backend-gke.sh` | Bỏ qua `port-forward 18001` để tránh đụng cổng khi chạy song song; dùng `verify-k8s-smoke.sh` thay thế |
| `ANSIBLE_USE_INTERNAL_IP=1` | `render-gcp-inventory.sh` | Trỏ `ansible_host` về IP nội bộ VPC (`networkIP`) thay vì IP public |
| `ANSIBLE_GCP_AUTH_KIND=application` | `render-gcp-inventory.sh` | Dùng Attached Service Account (ADC) trên Jenkins VM, không cần file JSON key |
| `IAC_IMAGE_DIGEST=sha256:...` | Ansible `group_vars/all.yml` | Pin image Data VM (`feature-api@sha256:...`) đồng nhất 100% Digest với GKE |
| `MCP_IMAGE_DIGEST=sha256:...` | `deploy-stack-c-gke.sh` → Helm | Pin image MCP Server (`mcp-features@sha256:...`) khi chạy `helm upgrade --atomic` |
| `JENKINS_CIDR=<ip>/32` | `refresh-admin-cidr.sh`, Terraform `prod` | Giữ nguyên IP tĩnh của Jenkins VM trong `master_authorized_networks` mỗi khi admin đổi IP nhà |
| `FORCE_DESTROY_WITH_JENKINS=1` | `make iac-destroy` | Cờ xác nhận thủ công (mặc định `0` — chặn `iac-destroy` nếu phát hiện Jenkins VM đang gắn trên `quant-edai-vpc`) |

---

## 9. Xử Lý Sự Cố Nhanh (Troubleshooting)

| Triệu chứng | Nguyên nhân | Cách xử lý |
| :--- | :--- | :--- |
| `make iac-destroy` báo `[ERROR] Phát hiện Jenkins VM...` | Chốt chặn an toàn mới ngăn xóa nhầm VPC đang chứa Jenkins VM | Để tắt phiên demo an toàn: chạy `terraform -chdir=infra/terraform/environments/prod apply -var="enable_gke=false"` và `gcloud compute instances stop quant-edai-app-vm --zone=asia-southeast1-b` |
| `helm template` báo `Mutable tag 'latest' ... is forbidden` | Helm chart đã cấm tag mutable `:latest` | Truyền `--set image.digest=sha256:...` hoặc `--set image.tag=<git-short-sha>` |
| `git commit` bị chặn bởi Gitleaks | Có chuỗi giống API key hoặc key entropy cao trong file staged | Kiểm tra dòng bị báo; nếu là secret thật thì xóa ngay, nếu là dummy test thì đổi sang chuỗi entropy thấp (vd `0000...`) hoặc thêm `# gitleaks:allow` |
| `ansible-playbook` báo thiếu collection `community.docker` | Môi trường máy mới chưa cài Ansible Galaxy collections | Chạy `ansible-galaxy collection install "community.docker:>=3.8.0,<5.0.0" "google.cloud:>=1.3.0,<2.0.0"` |
| `ssh` / `scp` tới Jenkins VM bị treo im lặng | Jenkins VM đang tắt (`TERMINATED`) hoặc IPv4 nhà vừa đổi nên bị GCP Firewall/UFW chặn cổng 22 | Bấm `Ctrl+C`, kiểm tra trạng thái bằng `gcloud compute instances describe quant-edai-jenkins-vm --zone=asia-southeast1-b --format="value(status,networkInterfaces[0].accessConfigs[0].natIP)"`; nếu `TERMINATED` thì chạy `gcloud compute instances start quant-edai-jenkins-vm --zone=asia-southeast1-b`, sau đó chạy `bash infra/iac/refresh-admin-cidr.sh --sync-cloud` |
| Không thấy khung `-secret` trên Jenkins UI nhưng `.env.jenkins` còn `CHANGE_ME_AGENT_SECRET` | Container `quant_jenkins_agent` đã kết nối (`Agent is connected.`) bằng secret trong bộ nhớ, nhưng `.env.jenkins` chưa được lưu lại (sẽ lỗi nếu recreate container) | Chạy trên **`[Jenkins VM]`**: `ACTIVE_SECRET="$(sudo docker exec quant_jenkins_agent printenv JENKINS_SECRET)" && sed -i "s\|^JENKINS_AGENT_SECRET=.*\|JENKINS_AGENT_SECRET=${ACTIVE_SECRET}\|" /opt/quant_jenkins/jenkins/.env.jenkins` |
| `quant-amd64-agent` tự chuyển sang `(offline)` và build đứng chờ ở `Build Queue` | Ubuntu 22.04 trên GCP mặc định không có swap (`Free Swap Space: 0 B`) nên Jenkins Node Monitor tự đánh dấu node tạm offline (hoặc container agent đang dừng) | 1) Bấm vào **`quant-amd64-agent`** → bấm **`Bring this node back online`**, sau đó vào **`Manage Jenkins → Nodes → Configure Monitors`** bỏ tick **`Free Swap Space`** → **Save**.<br>2) Nếu container agent đang dừng, chạy trên **`[Jenkins VM]`**: `sudo docker compose -f /opt/quant_jenkins/jenkins/docker-compose.jenkins.yml --env-file /opt/quant_jenkins/jenkins/.env.jenkins up -d jenkins-agent` |

---

## 10. Phase 1 — Hướng Dẫn Dựng Jenkins VM, Secret Manager & Kết Nối GitHub

> **Quy ước nhãn nơi chạy lệnh trong Mục 10:**
> - **`[Máy local]`** — chạy trên terminal máy Mac/Linux cá nhân, đứng ở thư mục gốc repo `quant_edai`.
> - **`[Jenkins VM]`** — chạy bên trong phiên SSH của `quant-edai-jenkins-vm`.
> - **`[Trình duyệt]`** — thao tác click trực tiếp trên Web UI GitHub hoặc Jenkins.
>
> **Điều kiện bắt buộc trước khi chạy Phase 1:** `infra/terraform/environments/prod` phải đã được `apply` ít nhất phần VPC (`quant-edai-vpc` và `quant-edai-subnet`) vì Jenkins VM gắn trực tiếp vào VPC này.

---

### 10.0. Tổng quan kiến trúc và luồng vận hành Phase 1

Mục này giải thích **bức tranh tổng thể** để bạn hiểu rõ hệ thống vừa dựng ở Phase 1 vận hành như thế nào trước khi bước sang Phase 2–3, tách bạch rõ **Setup Flow** (làm 1 lần lúc dựng hạ tầng) và **Runtime Flow** (tự động chạy mỗi lần push/mở PR).

#### 10.0.1. Kiến trúc tổng quan

```mermaid
flowchart LR
    Local["May local (Admin)\ngit push / Terraform / refresh-admin-cidr"] --> GH["GitHub Repo\nLongDeutsch/edai_quant_k11"]
    GH -- "PR: path-filtered" --> GHA["GitHub Actions\n5 Fast PR Workflows"]
    GHA -- "PR Status" --> GH

    GH -- "GitHub App\nPOST /github-webhook/ (HMAC)" --> Caddy["Caddy HTTPS (:443)\nDefault-deny 403"]
    Local -- "HTTPS :443 Web UI\n(chi ADMIN_CIDR)" --> Caddy

    subgraph JenkinsVM["GCP Jenkins VM (e2-standard-4, 100 GB, tag: quant-jenkins-server)"]
        Caddy --> Ctrl["Jenkins Controller\nnumExecutors=0, 127.0.0.1:8080\nJCasC + RBAC"]
        Ctrl -- "WebSocket\n(JENKINS_AGENT_SECRET)" --> Agent["Jenkins Agent\nquant-amd64-agent\n14 tools + docker.sock"]
    end

    Ctrl -- "Checks API\n(GitHub App .pkcs8.pem)" --> GH

    subgraph GCP["GCP Project (quant-edai-vpc)"]
        Agent -- "Attached SA (Metadata 169.254.169.254)\nPhase 1: da hoat dong" --> GSM["GCP Secret Manager\n10 runtime secrets"]
        Agent -. "Phase 2: push :sha + digest" .-> AR["Artifact Registry\nquant-edai (5 cloud images)"]
        Agent -. "Phase 3: Ansible SSH noi VPC\n(jenkins_ansible_ed25519)" .-> DataVM["Data VM (e2-standard-2)\nRedis + Feature API"]
        Agent -. "Phase 3: kubectl/Helm\n(clusterViewer + K8s RBAC)" .-> GKE["GKE Cloud-C\n4 app namespaces"]
    end
```

*(Đường nét liền = **đã hoạt động live ở Phase 1**; đường nét đứt = **đã nối sẵn mạng/IAM/RBAC ở Phase 1, sẽ thực thi tự động ở Phase 2–3**.)*

| Thành phần | Trách nhiệm cốt lõi trong kiến trúc thực tế |
| :--- | :--- |
| **Máy local (Admin)** | Viết code, chạy `terraform apply` ban đầu (`prod` → `cicd`), đồng bộ IP nhà bằng `refresh-admin-cidr.sh --sync-cloud`, truy cập Jenkins UI. |
| **GitHub Repo & Branch Protection** | Kho mã nguồn chuẩn duy nhất (`main`), khóa merge bắt buộc check **`Jenkins (quant-edai-jenkins-ci)`** xanh, cấm force-push & xóa `main`. |
| **GitHub Actions (5 workflows)** | **Fast PR Gate** (lint, unit hẹp, Gitleaks, Trivy CRITICAL PR, Helm lint, `kubeconform`, 8 DAG AST) chạy miễn phí trên PR. |
| **GitHub App (`quant-edai-jenkins-ci`)** | Cầu nối xác thực 2 chiều dùng token ngắn hạn: gửi Webhook (ký HMAC-SHA256) sang Jenkins và nhận kết quả GitHub Checks trả về. |
| **Caddy (`:443`)** | Reverse Proxy HTTPS mặc định chặn `403`: chỉ mở `POST /github-webhook/*` cho GitHub và khóa toàn bộ Web UI Jenkins theo `ADMIN_CIDR`. Cổng `8080` đóng kín nội bộ. |
| **Jenkins Controller** | Điều phối pipeline (`numExecutors: 0`, quản lý bằng `casc.yaml` + RBAC 3 vai trò `admin`/`release-approver`/`developer`), **không tự chạy build** để bảo vệ `JENKINS_HOME`. |
| **Jenkins Agent (`quant-amd64-agent`)** | Container `linux/amd64` cài đủ 14 công cụ (`docker buildx`, `gcloud`, `kubectl`, `helm`, `terraform`, `ansible`, `trivy`, `gitleaks`, `kubeconform`, `ruff`...), gắn `/var/run/docker.sock` và thư mục cache `/var/cache/quant-edai`. |
| **GCP Secret Manager** | Kho bí mật chuẩn duy nhất (Single Source of Truth) chứa 10 runtime secrets `quant-*`. Agent đọc trực tiếp bằng Attached SA (0 file JSON key). |
| **Artifact Registry (`quant-edai`)** | Kho lưu 5 production cloud images theo immutable tag SHA & `@sha256:...` digest (sẽ push tự động ở Phase 2). |
| **Data VM & GKE Cloud-C** | Hai đích triển khai CD (Data VM qua Ansible internal IP; GKE qua `kubectl`/`helm --atomic` giới hạn trong 4 namespace app ở Phase 3). |

---

#### 10.0.2. Luồng Setup Phase 1 (Setup Flow — thực hiện 1 lần khi dựng hệ thống)

Mỗi bước tạo ra đầu ra (Output) làm đầu vào bắt buộc cho bước tiếp theo — **phải chạy đúng thứ tự**:

| Bước | Hành động chính | Input | Output tạo ra | Output được dùng ở bước nào? |
| :-: | :--- | :--- | :--- | :--- |
| **10.1** | Tạo SSH key Ansible & chạy `init-gcp-secret-manager.sh` | `00-env.sh`, `vault.yml` local | `jenkins_ansible_ed25519` (`.pub` + private key); **10 secrets `quant-*`** trên Secret Manager | `.pub` → Bước 10.3 (Data VM); private key → Bước 10.5 (Jenkins Credential); 10 secrets → Stage 3 `Jenkinsfile` & Phase 3 CD |
| **10.2** | `terraform apply` trong `environments/cicd` (state riêng `quant-edai/cicd`) | VPC `quant-edai-vpc` từ `prod`, `admin_cidr` | **Jenkins VM** (`e2-standard-4`, 100 GB), Static IP (`jenkins_cidr`), `quant-edai-jenkins-cd-sa`, `quant-edai-tf-infra-sa` | `jenkins_cidr` → Bước 10.3 (GKE authorized networks); Static IP → Bước 10.4 (SSH, `.env.jenkins`) & 10.5 (Webhook URL) |
| **10.3** | Cập nhật `environments/prod` & apply `jenkins_cd_rbac.yaml` | `jenkins_cidr`, `jenkins_ansible_ed25519.pub`, kubeconfig GKE | GKE cho phép IP Jenkins; Firewall `allow-jenkins-internal-cd`; Data VM nhận SSH key Jenkins; **5 Namespaces + 5 Role/RoleBinding** | Cho phép Jenkins Agent truy cập GKE API & Data VM nội VPC ở Phase 3 |
| **10.4** | Bootstrap VM, cấu hình `.env.jenkins`, chạy Controller + Caddy + Agent | `infra/jenkins/*`, Static IP, `ADMIN_CIDR`, `DOCKER_GID` | Jenkins HTTPS live; **`JENKINS_AGENT_SECRET`** (lấy 1 lần từ Controller); `quant-amd64-agent` **Online** | Agent Online sẵn sàng nhận job từ Bước 10.5 |
| **10.5** | Tạo GitHub App, đổi `.pkcs8.pem`, nạp Credentials & tạo Multibranch job | Webhook URL (`https://jenkins.<IP>.sslip.io/github-webhook/`), `Webhook secret`, `App ID`, `.pkcs8.pem`, `jenkins_ansible_ed25519` | GitHub App cài trên `edai_quant_k11`; 4–5 Credentials trên Jenkins + `Shared secret`; job `quant-edai-app-cicd` | Mạch 2 chiều GitHub ↔ Jenkins hoạt động tự động |
| **10.6** | Bật Branch Protection trên `main` & test Webhook giả | Check **`Jenkins (quant-edai-jenkins-ci)`** đã báo xanh từ Bước 10.5 | Nhánh `main` khóa merge khi Jenkins đỏ, chặn force-push/delete | Bảo vệ `main` xuyên suốt Phase 2–3 |

---

#### 10.0.3. Luồng Runtime (Runtime Flow — tự động chạy mỗi lần push / mở PR)

```mermaid
sequenceDiagram
    autonumber
    actor Dev as Developer (Local)
    participant GH as GitHub (edai_quant_k11)
    participant GHA as GitHub Actions (5 PR workflows)
    participant Caddy as Caddy HTTPS (:443)
    participant Ctrl as Jenkins Controller
    participant Agent as quant-amd64-agent
    participant GCP as GCP Metadata & Secret Manager

    Dev->>GH: git push / mo Pull Request
    par Fast PR Gate (neu trung path)
        GH->>GHA: Trigger workflow tuong ung
        GHA-->>GH: Tra PR Status Checks
    and Jenkins Webhook Flow
        GH->>Caddy: POST /github-webhook/ (chu ky HMAC-SHA256)
        Caddy->>Ctrl: Forward vao 127.0.0.1:8080 (path hop le)
        Ctrl->>Ctrl: Xac thuc HMAC bang github-webhook-secret
        Ctrl->>GH: Xin short-lived token (GitHub App .pkcs8.pem) & doc Jenkinsfile
        Ctrl->>Agent: Giao job qua WebSocket (label: quant-amd64)
        Agent->>Agent: Stage 1: Checkout SCM & lay GIT_SHORT_SHA
        Agent->>Agent: Stage 2: Verify 14 cong cu linux/amd64
        Agent->>GCP: Stage 3: Lay token Attached SA (169.254.169.254)
        Agent->>GCP: Doc do dai byte quant-feature-api-key (khong in gia tri)
        GCP-->>Agent: OK (bytes > 0)
        Agent->>Agent: Post: cleanWs() don sach workspace
        Agent-->>Ctrl: Bao ket qua SUCCESS
        Ctrl->>GH: Gui GitHub Check "Jenkins - Success"
        GH-->>Dev: Hien tich xanh Required & mo khoa Merge
    end
```

---

#### 10.0.4. Luồng xác thực và phân quyền (Keys, Credentials & Tham số)

| Thành phần / Tham số | Nguồn tạo | Nơi lưu trữ | Nơi sử dụng | Mục đích |
| :--- | :--- | :--- | :--- | :--- |
| **Admin SSH Key** (`~/.ssh/id_ed25519`) | `setup-gcp-prereqs.sh` (Phase 0) | Máy local (`~/.ssh/`); `.pub` gắn trên VM metadata | Máy local SSH vào Data VM & Jenkins VM; `refresh-admin-cidr.sh` | Quản trị máy chủ từ máy cá nhân Admin |
| **Jenkins Ansible SSH Key** (`jenkins_ansible_ed25519`) | `ssh-keygen` (Bước 10.1) | Private: `~/iac-secrets/` & Jenkins Credential `jenkins-ansible-ssh-key`; Public: metadata Data VM (`extra_ssh_pub_key_paths`) | Jenkins Agent chạy Ansible `site.yml` sang Data VM qua internal IP (Phase 3) | Tách riêng khóa SSH của CI/CD khỏi khóa cá nhân Admin |
| **GitHub App ID** (`6435841`) | GitHub tạo khi đăng ký App (Bước 10.5) | Jenkins Credential `github-app-quant-edai` | Jenkins Controller gọi GitHub API | Định danh GitHub App `quant-edai-jenkins-ci` |
| **GitHub App Private Key** (`.pkcs8.pem`) | Tải `.pem` từ GitHub → `openssl pkcs8` (Bước 10.5) | `~/iac-secrets/github-app-quant-edai.pkcs8.pem` (`0600`) & Jenkins Credential `github-app-quant-edai` | Jenkins Controller ký JWT xin Installation Token ngắn hạn (1h) | Clone repo & ghi GitHub Checks mà không dùng PAT dài hạn |
| **Webhook Secret** (64-hex) | `python3 secrets.token_hex(32)` (Bước 10.5) | Ô `Webhook secret` trên GitHub App & Jenkins Credential `github-webhook-secret` (*System → Shared secret*) | GitHub ký payload; Jenkins xác thực chữ ký HMAC-SHA256 | Chống request webhook giả mạo kích hoạt build trái phép |
| **Agent Secret** (`JENKINS_AGENT_SECRET`) | Jenkins Controller sinh 1 lần cho node `quant-amd64-agent` | `JENKINS_HOME` (volume đĩa 100 GB) & `/opt/quant_jenkins/jenkins/.env.jenkins` (`0600`) | Container `quant_jenkins_agent` kết nối WebSocket tới Controller | Đảm bảo chỉ đúng Agent hợp lệ được gắn vào Controller |
| **Attached SA & ADC** (`quant-edai-jenkins-cd-sa`) | Terraform `modules/jenkins_vm` (Bước 10.2) | Gắn trực tiếp vào VM trên GCP (zero JSON key) | Container `quant_jenkins_agent` gọi Metadata Server `169.254.169.254` (`gcloud`, `ansible` ADC) | Xác thực ngắn hạn (token RAM ~1h) không lưu key tĩnh trên đĩa |
| **SA Impersonation** (`quant-edai-tf-infra-sa`) | Terraform `modules/jenkins_vm` (Bước 10.2) | GCP IAM (`quant-edai-jenkins-cd-sa` có `serviceAccountTokenCreator` chỉ trên SA này) | Chỉ bật trong `Jenkinsfile.infra` qua `GOOGLE_IMPERSONATE_SERVICE_ACCOUNT` | Cô lập quyền hạ tầng đặc quyền khỏi App CD hằng ngày |
| **GCP IAM Roles** | Terraform `modules/jenkins_vm` | GCP Project / AR repo / GCS bucket | Mọi lệnh `gcloud` từ Jenkins Agent | Least-privilege: `artifactregistry.writer`, `container.clusterViewer` *(không dùng `developer`)*, `compute.viewer`, `secretmanager.secretAccessor`, `storage.objectAdmin` (bucket state/releases) |
| **Kubernetes RBAC** (`jenkins_cd_rbac.yaml`) | `kubectl apply` (Bước 10.3) | Trong cụm GKE (5 `Role` + 5 `RoleBinding`) | `kubectl` / `helm` từ Jenkins Agent | Giới hạn ghi đúng 4 namespace app (`kserve-inference`, `quant-system`, `observability`, `agentregistry`) + đọc Service `ingress-nginx`; cấm ghi `vault` & `kube-system` |
| **Network CIDRs & Tag** (`ADMIN_CIDR`, `jenkins_cidr`, `quant-jenkins-server`) | IP nhà (`api.ipify.org`) & Terraform `cicd` Static IP | `prod/terraform.tfvars`, `cicd/terraform.tfvars`, `.env.jenkins`, GCP Firewall | GCP Firewall (SSH/GKE/internal VPC) & Caddy (`@admin_ui`) | Cấm `0.0.0.0/0`; tách đường đi Admin UI khỏi Webhook; đồng bộ 1 lệnh qua `refresh-admin-cidr.sh --sync-cloud` |
| **`DOCKER_GID`** (`998`) | Hệ điều hành Ubuntu trên Jenkins VM (`stat -c '%g' /var/run/docker.sock`) | `/opt/quant_jenkins/jenkins/.env.jenkins` → `group_add` của `jenkins-agent` | User `jenkins` (non-root) trong container Agent | Cho phép Agent chạy `docker buildx` qua Docker Engine của VM mà không cần chạy root |

---

#### 10.0.5. Mối liên hệ với các Phase tiếp theo (Đã hoạt động vs Chưa triển khai)

| Hạng mục nền tảng từ Phase 1 | Trạng thái hiện tại (Phase 1) | Tái sử dụng ở Phase 2 (Heavy CI & Build/Push) | Tái sử dụng ở Phase 3 (CD Data VM + GKE + Rollback) |
| :--- | :---: | :--- | :--- |
| **GitHub App + Webhook + Branch Protection** | **Đã hoạt động live** (PR & `main` tự chạy, trả Check xanh) | Tự kích hoạt full CI/Build trên `main` và nhánh **Retag-only** cho tag `v*.*.*` | Báo trạng thái Deploy/Rollback về GitHub Commit Status |
| **`quant-amd64-agent` (14 tools + `DOCKER_GID` + `/var/cache/quant-edai`)** | **Đã hoạt động live** (verify đủ 14 công cụ) | Chạy full 315 unit tests + `make test-coverage` (`>=90%`), build tuần tự 5 images `linux/amd64` (tận dụng Buildx & HuggingFace cache trên đĩa 100 GB), Trivy CRITICAL blocking gate, sinh SBOM | Chạy `kubectl apply -k`, `helm upgrade --atomic`, `ansible-playbook` và `verify-k8s-smoke.sh` |
| **Attached SA + `artifactregistry.writer`** | **Đã cấp quyền & xác thực** *(chưa push image)* | `gcloud auth configure-docker` & push 5 images `:short-sha` lấy digest `@sha256:...` vào `release-manifest.json` | Đọc digest & retag server-side khi phát hành `v*.*.*` |
| **GCP Secret Manager (10 secrets) + `secretAccessor`** | **Đã hoạt động live** (verify đọc độ dài `quant-feature-api-key`) | Chưa dùng trong bước build | Nạp runtime secrets vào K8s Secrets & file tạm `chmod 600` (`-e @<file>`) cho Ansible Data VM |
| **GKE `jenkins_cidr` + `clusterViewer` + K8s RBAC + `jenkins_ansible_ed25519`** | **Đã cấu hình sẵn** *(chưa chạy deploy)* | Chưa dùng | Deploy Data VM qua internal IP (`ANSIBLE_USE_INTERNAL_IP=1`, Digest) và GKE theo đúng thứ tự runbook + Smoke in-cluster |
| **GCS State Bucket + `storage.objectAdmin` + `quant-edai-tf-infra-sa`** | **Đã cấp quyền sẵn** *(chưa chạy)* | Lưu artifact `release-manifest.json` | Lưu **Atomic Pointer** `gs://.../releases/last-good-release.json` cho Stage 8 Auto-Rollback và chạy `Jenkinsfile.infra` bằng SA Impersonation |
| **RBAC `release-approver` trong `casc.yaml`** | **Đã cấu hình sẵn** *(chưa có bước duyệt)* | Chưa dùng | Khóa cổng **Manual Approval (`input`)** trước khi đụng Data VM & GKE Cloud-C |

---

### 10.1. Chuẩn bị SSH Key Jenkins & Nạp 10 Secrets lên GCP Secret Manager `[Máy local]`

```bash
source infra/iac/00-env.sh
```
- **Ý nghĩa:** Nạp các biến nền (`PROJECT_ID`, `REGION`, `ZONE`, `TF_STATE_BUCKET`) vào phiên terminal hiện tại để các lệnh bên dưới không phải gõ lại thủ công.

```bash
mkdir -p "$HOME/iac-secrets" && chmod 700 "$HOME/iac-secrets"
ssh-keygen -t ed25519 -C "jenkins-cd@quant-edai" -f "$HOME/iac-secrets/jenkins_ansible_ed25519" -N ""
chmod 600 "$HOME/iac-secrets/jenkins_ansible_ed25519"
```
- **Ý nghĩa:** Tạo cặp khóa SSH Ed25519 **riêng biệt cho Jenkins Ansible** (tách hoàn toàn khỏi khóa cá nhân `~/.ssh/id_ed25519`), sinh ra 2 file trong `~/iac-secrets/`:
  - `~/iac-secrets/jenkins_ansible_ed25519.pub` (**Public key**) → gắn vào metadata Data VM ở Bước 10.3.
  - `~/iac-secrets/jenkins_ansible_ed25519` (**Private key**) → nạp vào Jenkins Credential `jenkins-ansible-ssh-key` ở Bước 10.5.

```bash
bash infra/iac/init-gcp-secret-manager.sh
```
- **Ý nghĩa:** Bật API `secretmanager.googleapis.com` và tự động nạp đủ **10 runtime secrets** (`quant-postgres-password`, `quant-clickhouse-password`, `quant-redis-password`, `quant-feature-api-key`, `quant-openai-api-key`, `quant-gateway-api-key`, `quant-admin-ui-api-key`, `quant-session-key`, `quant-mcp-api-key`, `quant-ingress-basic-auth-password`) từ `infra/ansible/group_vars/vault.yml` (hoặc biến môi trường) lên **GCP Secret Manager** mà không in mật khẩu ra màn hình.

```bash
gcloud secrets list --project="${PROJECT_ID}" --filter="name:quant-" --format="table(name,createTime)"
```
- **Ý nghĩa:** Xác nhận đủ 10 secret `quant-*` đã tồn tại trên GCP Secret Manager (Single Source of Truth cho Jenkins).

---

### 10.2. Dựng Jenkins VM Bằng Terraform Tách State (`environments/cicd`) `[Máy local]`

```bash
cp infra/terraform/environments/cicd/backend.tf.example infra/terraform/environments/cicd/backend.tf
cp infra/terraform/environments/cicd/terraform.tfvars.example infra/terraform/environments/cicd/terraform.tfvars
```
- **Ý nghĩa:** Tạo 2 file cấu hình cục bộ (đều đã được `.gitignore` chặn commit) cho state riêng `quant-edai/cicd`, tách độc lập khỏi vòng đời `environments/prod`.

**Cách điền 2 file vừa copy:**
1. Mở `infra/terraform/environments/cicd/backend.tf`: thay `your-gcp-project-id` bằng `PROJECT_ID` thật (giống hệt bucket trong `environments/prod/backend.tf`, chỉ khác `prefix = "quant-edai/cicd"`).
2. Mở `infra/terraform/environments/cicd/terraform.tfvars`: điền `project_id`, `ssh_user` (xem bằng `whoami`). Riêng `admin_cidr` không cần điền tay — chạy lệnh đồng bộ tự động ngay dưới đây:

```bash
make iac-refresh-admin-cidr
```
- **Ý nghĩa:** Tự lấy IPv4 public hiện tại qua `curl -4 -fsS https://api.ipify.org` và ghi đồng bộ `admin_cidr = "<IPv4>/32"` vào **cả `prod/terraform.tfvars` lẫn `cicd/terraform.tfvars`**.

```bash
terraform -chdir=infra/terraform/environments/cicd init
terraform -chdir=infra/terraform/environments/cicd plan -out=tfplan
terraform -chdir=infra/terraform/environments/cicd apply tfplan
terraform -chdir=infra/terraform/environments/cicd output
```
- **Ý nghĩa:** Khởi tạo state `quant-edai/cicd`, xem trước và dựng thật **Jenkins VM** (`e2-standard-4`, đĩa 100 GB, Static External IP, Daily Disk Snapshot riêng, 2 Service Account `quant-edai-jenkins-cd-sa` & `quant-edai-tf-infra-sa` có SA Impersonation, Firewall SSH/443). Ghi nhớ các giá trị in ra ở `output` (`jenkins_external_ip`, `jenkins_cidr`, `jenkins_internal_ip`).

---

### 10.3. Cập Nhật `jenkins_cidr`, SSH Key Vào `environments/prod` & Áp Dụng K8s RBAC `[Máy local]`

```bash
JENKINS_CIDR="$(terraform -chdir=infra/terraform/environments/cicd output -raw jenkins_cidr)"
echo "JENKINS_CIDR=${JENKINS_CIDR}"
```
- **Ý nghĩa:** Lấy IP tĩnh `/32` của Jenkins VM để cấp quyền gọi GKE API song song với `admin_cidr`.

**Thêm 2 dòng sau vào cuối `infra/terraform/environments/prod/terraform.tfvars`:**
```hcl
jenkins_cidr            = "<GIÁ_TRỊ_JENKINS_CIDR_Ở_TRÊN>"
extra_ssh_pub_key_paths = ["~/iac-secrets/jenkins_ansible_ed25519.pub"]
```

```bash
make iac-plan && make iac-apply
```
- **Ý nghĩa:** Cập nhật `environments/prod` để: (1) thêm IP tĩnh Jenkins vào `master_authorized_networks` của GKE, (2) kích hoạt firewall nội VPC `quant-edai-allow-jenkins-internal-cd` (cổng `22`/`8000` theo tag `quant-jenkins-server`), và (3) gắn thêm SSH public key của Jenkins vào Data VM.

```bash
gcloud container clusters get-credentials quant-edai-gke --zone="${ZONE}" --project="${PROJECT_ID}"
sed "s|__PROJECT_ID__|${PROJECT_ID}|g" infra/k8s/gke/jenkins_cd_rbac.yaml | kubectl apply -f -
kubectl get role,rolebinding -A | grep quant-jenkins-cd
```
- **Ý nghĩa:** *(Chạy khi cụm GKE đang bật)* Cập nhật kubeconfig trỏ vào cụm GKE mới nhất, tự tạo idempotent 5 namespace (`kserve-inference`, `quant-system`, `observability`, `agentregistry`, `ingress-nginx`), gắn 5 `Role` + 5 `RoleBinding` least-privilege cho `quant-edai-jenkins-cd-sa` (không chạm `vault` hay `kube-system`), và xác nhận đủ 5 cặp Role/RoleBinding.

---

### 10.4. Bootstrap Docker, UFW & Khởi Chạy Jenkins + Agent + Caddy HTTPS

#### Bước 1 `[Máy local]` — Copy thư mục `infra/jenkins/` và chạy bootstrap lên Jenkins VM

```bash
JENKINS_IP="$(terraform -chdir=infra/terraform/environments/cicd output -raw jenkins_external_ip)"
ADMIN_CIDR="$(curl -4 -fsS https://api.ipify.org)/32"
ssh -i ~/.ssh/id_ed25519 "$(whoami)@${JENKINS_IP}" "sudo mkdir -p /opt/quant_jenkins && sudo chown -R \$(whoami):\$(whoami) /opt/quant_jenkins"
scp -i ~/.ssh/id_ed25519 -r infra/jenkins "$(whoami)@${JENKINS_IP}:/opt/quant_jenkins/"
```
- **Ý nghĩa:** Tạo thư mục `/opt/quant_jenkins` với đúng quyền sở hữu user hiện tại (vì `/opt` mặc định thuộc `root`) và tải toàn bộ `infra/jenkins/` lên Jenkins VM.

```bash
ssh -i ~/.ssh/id_ed25519 "$(whoami)@${JENKINS_IP}" "ADMIN_CIDR='${ADMIN_CIDR}' sudo -E bash /opt/quant_jenkins/jenkins/bootstrap-jenkins-vm.sh"
```
- **Ý nghĩa:** Cài đặt tự động Docker CE, Buildx, Compose v2, log rotation, thêm user SSH vào nhóm `docker`, tạo `/var/cache/quant-edai` trên đĩa 100 GB và bật host UFW (`default deny`, mở cổng `22` được lọc `/32` tại GCP VPC Firewall `quant-edai-allow-jenkins-ssh` để tránh khóa UFW khi IP nhà đổi, mở HTTPS `443` và khóa hoàn toàn `8080`). Ghi lại giá trị **`DOCKER_GID`** in ở cuối lệnh (ví dụ `998` hoặc `999`; có thể kiểm tra lại bất cứ lúc nào trên VM bằng `stat -c '%g' /var/run/docker.sock`).

#### Bước 2 `[Jenkins VM]` — Tạo `.env.jenkins` và khởi chạy `jenkins-controller` + `caddy`

```bash
ssh -i ~/.ssh/id_ed25519 "$(whoami)@${JENKINS_IP}"
```
- **Ý nghĩa:** Mở phiên SSH vào Jenkins VM *(chạy từ máy local)*.

```bash
cd /opt/quant_jenkins/jenkins
cp .env.jenkins.example .env.jenkins && chmod 600 .env.jenkins
stat -c '%g' /var/run/docker.sock
nano .env.jenkins
```
- **Ý nghĩa:** Tạo file cấu hình `.env.jenkins` (quyền `0600`), kiểm tra `DOCKER_GID` thực tế và mở `nano` để điền đúng từng biến sau:

| Biến trong `.env.jenkins` | Lấy ở đâu / Điền giá trị gì |
| :--- | :--- |
| `JENKINS_HOST` | `jenkins.<JENKINS_IP>.sslip.io` — xem `<JENKINS_IP>` bằng `terraform -chdir=infra/terraform/environments/cicd output -raw jenkins_external_ip` *(trên `[Máy local]`)* hoặc `curl -4 -s https://api.ipify.org` *(chạy ngay bên trong `[Jenkins VM]`)* |
| `JENKINS_URL` | `https://jenkins.<JENKINS_IP>.sslip.io` |
| `ADMIN_CIDR` | `<IPv4-máy-bạn>/32` *(không có dấu ngoặc kép)* — xem trên `[Máy local]` bằng `echo "$(curl -4 -s https://api.ipify.org)/32"` hoặc đọc dòng `admin_cidr` trong `infra/terraform/environments/cicd/terraform.tfvars` *(Bước 3 sẽ tự động đồng bộ)* |
| `CADDY_TLS_DIRECTIVE` | `tls internal` *(nếu dùng `sslip.io` không mở port 80; để trống nếu dùng domain thật + Let's Encrypt)* |
| `JENKINS_ADMIN_USER` | `quantadmin` |
| `JENKINS_ADMIN_PASSWORD` | Tự đặt mật khẩu mạnh cho tài khoản quản trị Jenkins |
| `JENKINS_APPROVER_USER` | `release-approver` |
| `JENKINS_APPROVER_PASSWORD` | Tự đặt mật khẩu mạnh cho tài khoản duyệt Production |
| `JENKINS_AGENT_SECRET` | **Tạm giữ nguyên `CHANGE_ME_AGENT_SECRET`** — sẽ lấy từ Jenkins UI ở Bước 4 ngay sau khi Controller chạy |
| `DOCKER_GID` | Số GID in ra từ `stat -c '%g' /var/run/docker.sock` (thường là `998` hoặc `999`) |

```bash
sudo docker compose -f docker-compose.jenkins.yml --env-file .env.jenkins up -d --build jenkins-controller caddy
sudo docker exec quant_jenkins_controller curl -fsS http://127.0.0.1:8080/login >/dev/null && echo "[OK] Jenkins Controller is healthy"
```
- **Ý nghĩa:** Build image Jenkins Controller (cài sẵn plugin trong `plugins.txt` + nạp JCasC `casc.yaml` với `numExecutors: 0`, CSRF, RBAC 3 vai trò), bật Reverse Proxy HTTPS Caddy và kiểm tra Controller phản hồi nội bộ `200 OK`.

#### Bước 3 `[Máy local]` — Tự động đồng bộ `ADMIN_CIDR` lên `.env.jenkins` & reload Caddy

```bash
bash infra/iac/refresh-admin-cidr.sh --sync-cloud
```
- **Ý nghĩa:** *(Chạy trong thư mục repo `quant_edai` trên máy local — KHÔNG chạy trong SSH Jenkins VM)* Tự lấy IPv4 hiện tại qua `curl -4 https://api.ipify.org`, cập nhật `admin_cidr` cho `prod` + `cicd` + firewall SSH + `.env.jenkins` trên Jenkins VM và reload `caddy` để trình duyệt không bị `403 Forbidden`.

#### Bước 4 `[Trình duyệt → Jenkins VM]` — Lấy `JENKINS_AGENT_SECRET` (chỉ làm 1 lần duy nhất) & bật `quant-amd64-agent`

1. **`[Trình duyệt]`** Mở `https://jenkins.<JENKINS_IP>.sslip.io` *(nếu trình duyệt báo chứng chỉ tự ký, bấm **Advanced → Proceed**)*.
2. Đăng nhập bằng `quantadmin` + `JENKINS_ADMIN_PASSWORD` bạn đã đặt trong `.env.jenkins`.
3. Vào **`Manage Jenkins`** (biểu tượng bánh răng góc trên phải) → **`Nodes`**.
4. Bấm trực tiếp vào **chữ xanh `quant-amd64-agent`** ở cột `Name` *(không bấm bánh răng bên phải)*.
5. Trong khung **`Run from agent command line: (Unix)`**, copy **chuỗi 64 ký tự hex ngay sau chữ `-secret `** (ví dụ `0668e8c1...ecc0d1e7b`). *(Lưu ý: `JENKINS_HOME` lưu bền vững trên đĩa 100 GB nên chỉ cần lấy chuỗi này **đúng 1 lần duy nhất**; tắt/bật VM sau này không cần lấy lại. Nếu agent đã báo **`Agent is connected.`** nên không còn thấy khung `-secret` nhưng `.env.jenkins` vẫn còn `CHANGE_ME_AGENT_SECRET`, chạy trên `[Jenkins VM]`: `ACTIVE_SECRET="$(sudo docker exec quant_jenkins_agent printenv JENKINS_SECRET)" && sed -i "s|^JENKINS_AGENT_SECRET=.*|JENKINS_AGENT_SECRET=${ACTIVE_SECRET}|" /opt/quant_jenkins/jenkins/.env.jenkins`.)*
6. **`[Jenkins VM]`** Cập nhật chuỗi vừa copy vào `.env.jenkins` và build + bật `jenkins-agent`:

```bash
sed -i 's|^JENKINS_AGENT_SECRET=.*|JENKINS_AGENT_SECRET=<DÁN_CHUỖI_64_KÝ_TỰ_VÀO_ĐÂY>|' /opt/quant_jenkins/jenkins/.env.jenkins
sudo docker compose -f /opt/quant_jenkins/jenkins/docker-compose.jenkins.yml --env-file /opt/quant_jenkins/jenkins/.env.jenkins up -d --build jenkins-agent
sudo docker compose -f /opt/quant_jenkins/jenkins/docker-compose.jenkins.yml --env-file /opt/quant_jenkins/jenkins/.env.jenkins ps
```
- **Ý nghĩa:** Build image `Dockerfile.agent` (cài đủ 14 công cụ CI/CD `linux/amd64`) và kết nối `quant-amd64-agent` vào Controller qua WebSocket. Quay lại trang `Manage Jenkins → Nodes` trên trình duyệt bấm Refresh thấy dấu **X đỏ biến mất** (Agent Online) là hoàn tất!

---

### 10.5. Tạo GitHub App, Nạp 5 Credentials & Tạo Multibranch Pipeline

#### Bước 1 `[Máy local]` — Sinh chuỗi Webhook Secret (HMAC-SHA256)

```bash
python3 -c 'import secrets; print(secrets.token_hex(32))'
```
- **Ý nghĩa:** Tạo chuỗi ngẫu nhiên 64 ký tự hex làm khóa ký HMAC-SHA256 giữa GitHub và Jenkins. **Copy lưu tạm chuỗi này** để dán vào **2 nơi**: (1) ô `Webhook secret` khi tạo GitHub App, và (2) Jenkins Credential `github-webhook-secret`.

#### Bước 2 `[Trình duyệt — GitHub]` — Tạo và cài GitHub App *(tạo trong Account Settings, KHÔNG phải Repo Settings)*

1. Mở thẳng link **https://github.com/settings/apps/new** *(hoặc bấm Avatar góc trên phải → **Settings** → kéo xuống cuối menu trái chọn **Developer settings** → **GitHub Apps** → **New GitHub App**)*.
2. Điền chính xác từng trường:
   - **GitHub App name:** `quant-edai-jenkins-ci`
   - **Homepage URL:** `https://jenkins.<JENKINS_IP>.sslip.io`
   - **Redirect URI:** để trống
   - **Webhook:** giữ tick **Active**
     - **Webhook URL:** `https://jenkins.<JENKINS_IP>.sslip.io/github-webhook/` *(bắt buộc có dấu `/` ở cuối)*
     - **Webhook secret:** dán chuỗi 64-hex vừa sinh ở Bước 1
     - **SSL verification:** nếu Caddy đang dùng `tls internal` (tự ký) thì chọn **Disable SSL verification** *(khi nào dùng Let's Encrypt thật thì bật lại)*
   - **Repository permissions:**
     - `Contents`: **Read-only**
     - `Metadata`: **Read-only**
     - `Checks`: **Read and write**
     - `Commit statuses`: **Read and write**
     - `Pull requests`: **Read and write**
   - **Subscribe to events:** tick **`Pull request`**, **`Push`**, **`Release`**
   - **Where can this GitHub App be installed?:** chọn **`Only on this account`**
3. Bấm **`Create GitHub App`**.
4. Trên trang App vừa tạo:
   - Ghi lại **`App ID`** ngay dưới mục `About` (ví dụ `6435841`).
   - Bấm link xanh **`generate a private key`** trên thanh vàng (hoặc kéo xuống mục *Private keys* → **`Generate a private key`**) để tải file `.pem` về `~/Downloads/`.
5. Bấm tab **`Install App`** ở menu trái → chọn tài khoản GitHub của bạn → chọn **`Only select repositories`** → chọn đúng **`edai_quant_k11`** → bấm **`Install`**. *(Sau khi cài xong, GitHub tự chuyển sang trang `settings/installations/...` và nút `Save` bị mờ là đã lưu thành công.)*

#### Bước 3 `[Máy local]` — Đổi Private Key `.pem` sang định dạng PKCS#8 cho Jenkins

```bash
openssl pkcs8 -topk8 -inform PEM -outform PEM \
  -in ~/Downloads/quant-edai-jenkins-ci.*.private-key.pem \
  -out ~/iac-secrets/github-app-quant-edai.pkcs8.pem -nocrypt
chmod 600 ~/iac-secrets/github-app-quant-edai.pkcs8.pem
```
- **Ý nghĩa:** Plugin GitHub App trên Jenkins bắt buộc khóa Private Key ở định dạng PKCS#8; file kết quả lưu an toàn ngoài Git với quyền `0600`.

**Mẹo copy nội dung key lên clipboard trên macOS mà không in ra màn hình terminal:**
```bash
pbcopy < ~/iac-secrets/github-app-quant-edai.pkcs8.pem
```
- **Ý nghĩa:** Copy toàn bộ nội dung file khóa PEM PKCS#8 (từ dòng header mở đầu đến dòng footer kết thúc khối khóa) vào clipboard để `Cmd+V` thẳng vào Jenkins UI. *(Tương tự, khi nhập SSH key Ansible thì chạy `pbcopy < ~/iac-secrets/jenkins_ansible_ed25519`.)*

#### Bước 4 `[Trình duyệt — Jenkins]` — Nạp 5 Credentials & gắn Webhook Secret

> **Lưu ý quan trọng khi điền form trên Jenkins:**
> - Ô **`ID`** trên cùng **không phải mã bí mật lấy ở ngoài** — đó là **tên định danh bạn tự gõ chính xác từng chữ** theo cột 1 của bảng dưới đây để `Jenkinsfile` gọi đúng credential.
> - Nếu quên bất kỳ giá trị nào đã tạo trước đó:
>   - **Quên `App ID` hoặc mất file `.pem`:** mở lại `https://github.com/settings/apps/quant-edai-jenkins-ci` → xem `About → App ID`, hoặc kéo xuống **Private keys** bấm `Generate a private key` tải file mới rồi chạy lại lệnh `openssl pkcs8 ...` ở Bước 3.
>   - **Quên `Webhook secret`:** chạy lại `python3 -c 'import secrets; print(secrets.token_hex(32))'` sinh chuỗi mới → dán vào ô `Webhook secret` tại `https://github.com/settings/apps/quant-edai-jenkins-ci` (**Save changes**) → dán đúng chuỗi mới đó vào credential `github-webhook-secret` trên Jenkins.

Vào **`Manage Jenkins → Credentials → System → Global credentials (unrestricted) → + Add Credentials`**, tạo lần lượt các mục sau:

| Ô `ID` (tự gõ chính xác) | Kind (Loại) | Lấy giá trị ở đâu & Cách điền từng ô |
| :--- | :--- | :--- |
| `github-app-quant-edai` | **GitHub App** | - **App ID:** số `App ID` tại `https://github.com/settings/apps/quant-edai-jenkins-ci` (vd `6435841`).<br>- **Key:** bấm nút **`Add`**, chạy `pbcopy < ~/iac-secrets/github-app-quant-edai.pkcs8.pem` trên `[Máy local]` rồi dán toàn bộ vào ô Key.<br>- **GitHub organization to test against:** gõ tên tài khoản GitHub (vd `LongDeutsch`) → bấm **`Test Connection`** phải báo OK → bấm **`Create`**. |
| `github-webhook-secret` | **Secret text** | - **Secret:** dán chuỗi 64-hex (trùng khớp 100% với ô `Webhook secret` trên GitHub App). |
| `gcp-project-id` | **Secret text** | - **Secret:** điền `PROJECT_ID` thật (xem trên `[Máy local]` bằng `gcloud config get-value project`). |
| `jenkins-ansible-ssh-key` | **SSH Username with private key** | - **Username:** tên user Linux (xem trên `[Máy local]` bằng `whoami`, trùng `ssh_user` trong Terraform).<br>- **Private Key → Enter directly → Add:** chạy `pbcopy < ~/iac-secrets/jenkins_ansible_ed25519` trên `[Máy local]` rồi dán vào. |
| `slack-webhook-url` *(tùy chọn)* | **Secret text** | - **Secret:** Incoming Webhook URL của Slack (có thể bỏ qua nếu chưa dùng Slack). |

**Gắn `github-webhook-secret` để Jenkins xác thực chữ ký HMAC-SHA256:**
1. Vào **`Manage Jenkins → System`**, kéo xuống mục **`GitHub`**.
2. Tại **`GitHub Servers`** → bấm **`Advanced...`** → tích **`Specify another hook URL`** (nếu cần kiểm tra) và ở mục **`Shared secret`** chọn credential **`github-webhook-secret`**.
3. Bấm **`Save`**.

#### Bước 5 `[Trình duyệt — Jenkins]` — Tạo Multibranch Pipeline `quant-edai-app-cicd`

1. Từ trang chủ Jenkins, bấm **`+ New Item`** → nhập tên **`quant-edai-app-cicd`** → chọn **`Multibranch Pipeline`** → bấm **OK**.
2. Ở mục **`Branch Sources`**: bấm **`Add source`** → chọn **`GitHub`**:
   - **Credentials:** chọn `github-app-quant-edai`
   - **Repository HTTPS URL:** `https://github.com/LongDeutsch/edai_quant_k11.git`
   - **Behaviors:** giữ `Discover branches` (*Exclude branches that are also filed as PRs*), `Discover pull requests from origin` (*Merging the pull request with the current target branch revision*), và bấm **Add** chọn thêm **`Discover tags`**.
3. Ở mục **`Build Configuration`**: giữ `Mode: by Jenkinsfile`, `Script Path: Jenkinsfile`.
4. Ở mục **`Scan Multibranch Pipeline Triggers`**: **KHÔNG** bật polling mỗi phút (để GitHub Webhook kích hoạt tức thời; có thể đặt fallback `1 day`).
5. Bấm **`Save`** — Jenkins sẽ tự động quét repo và chạy thử `Jenkinsfile` khung Phase 1 trên `quant-amd64-agent` (kiểm tra đủ 14 công cụ + GCP Attached SA + Secret Manager).

---

### 10.6. Bật Branch Protection & Kiểm Chứng Mạch 2 Chiều GitHub ↔ Jenkins

#### Bước 1 `[Trình duyệt — GitHub]` — Bật Branch Protection cho `main`
1. Vào repo **`LongDeutsch/edai_quant_k11` → `Settings` → `Branches` → `Add classic branch protection rule`** (hoặc **Rulesets**).
2. **Branch name pattern:** `main`.
3. Tick **`Require status checks to pass before merging`** → gõ và chọn 5 checks của GitHub Actions (`ci-iac`, `ci-mcp-agent`, `ci-rag-pipeline`, `ci-stream-features`, `ci-coordinator`) + check của Jenkins (`continuous-integration/jenkins/...` sau khi job chạy lần đầu).
4. Không cần tick bắt buộc approval người khác vì repo làm một mình; giữ nguyên chặn **force pushes** và **deletions** → bấm **Create / Save changes**.

#### Bước 2 `[Máy local]` — Kiểm chứng bảo mật bề mặt Reverse Proxy & Webhook HMAC

```bash
JENKINS_IP="$(terraform -chdir=infra/terraform/environments/cicd output -raw jenkins_external_ip)"
curl -sk -o /dev/null -w "Invalid webhook POST (no HMAC) -> HTTP %{http_code}\n" \
  -X POST "https://jenkins.${JENKINS_IP}.sslip.io/github-webhook/" -d '{}'
```
- **Ý nghĩa:** Gửi thử 1 request Webhook giả không có chữ ký HMAC-SHA256 hợp lệ — Jenkins phải từ chối (không kích hoạt build), chứng minh endpoint `/github-webhook/` an toàn.

---

### 10.7. Quy Trình Kiểm Tra Trạng Thái & Tắt / Bật Jenkins VM Tiết Kiệm Chi Phí GCP `[Máy local]`

```bash
gcloud compute instances describe quant-edai-jenkins-vm --zone="${ZONE}" --project="${PROJECT_ID}" --format="value(status,networkInterfaces[0].accessConfigs[0].natIP)"
```
- **Ý nghĩa:** Kiểm tra nhanh Jenkins VM đang chạy (`RUNNING`) hay đang tắt (`TERMINATED`) và xác nhận Static External IP trước khi SSH (nếu thấy `TERMINATED` thì cần chạy lệnh `start` bên dưới trước khi `ssh`/`scp`).

```bash
gcloud compute instances stop quant-edai-jenkins-vm --zone="${ZONE}" --project="${PROJECT_ID}"
```
- **Ý nghĩa:** Tắt Jenkins VM khi không làm việc để đưa phí compute `e2-standard-4` về **`$0/giờ`** (toàn bộ `JENKINS_HOME`, JCasC, credentials, agent secret và Buildx cache vẫn được giữ nguyên trên ổ đĩa 100 GB).

```bash
gcloud compute instances start quant-edai-jenkins-vm --zone="${ZONE}" --project="${PROJECT_ID}"
bash infra/iac/refresh-admin-cidr.sh --sync-cloud
```
- **Ý nghĩa:** Bật lại Jenkins VM (Docker Compose `restart: unless-stopped` tự khởi chạy lại Controller, Agent và Caddy) và tự đồng bộ `ADMIN_CIDR` nếu IP nhà bạn đã đổi kể từ lần trước. *(Lưu ý: nếu có commit được push lên GitHub trong lúc VM đang tắt, vào job `quant-edai-app-cicd` trên Jenkins bấm **Scan Repository Now** một lần để đồng bộ.)*

---

## 11. Phase 2 — Hướng Dẫn Dựng & Vận Hành CI + Build Gate (Stages 1–4)

Phase 2 nâng cấp `Jenkinsfile` từ khung kết nối (Phase 1) thành **dây chuyền kiểm chứng chất lượng và sản xuất 5 container image chuẩn production (Stages 1–4)** — chưa đụng vào GKE Cluster hay Data VM (Stages 5–8 thuộc Phase 3).

---

### 11.0. Tổng quan kiến trúc & luồng vận hành Phase 2

```mermaid
flowchart TD
    Event["GitHub Event (PR / Merge main / Tag v*.*.*)"] --> S1["Stage 1: Checkout & Change Detection<br/>(detect_changes.py + GCP Attached SA)"]
    S1 --> S2["Stage 2: Parallel Static, Security & Manifest Gates<br/>Gitleaks | Ruff + 8 DAGs | Helm + Kustomize<br/>Kubeconform | AgentGateway v1.7.0 | Hadolint + Shellcheck"]

    S2 --> Branch{"Loại sự kiện?"}

    Branch -- "Pull Request<br/>(pr_dry_run)" --> S4PR["Stage 4 Dry-Run:<br/>Build + Trivy CRITICAL + SBOM<br/>CHỈ các service đổi code<br/>(KHÔNG push GAR)"]
    Branch -- "Push / Merge main<br/>(main_build_push)" --> S3["Stage 3: Full Test Gate<br/>315 Unit Tests + Coverage >=90%<br/>MCP 3-Tool + Hypothesis Idempotency"]
    S3 --> S4Main["Stage 4 Sequential Build & Push:<br/>5 Cloud Images -> Trivy CRITICAL Gate<br/>-> HIGH/MED HTML + CycloneDX SBOM<br/>-> Push GAR :short-sha + @sha256:..."]
    Branch -- "Release Tag v*.*.*<br/>(retag_only)" --> S4Tag["Stage 4 Retag-Only (0 rebuild):<br/>Verify 5 digests :short-sha trên GAR<br/>-> gcloud tags add :vX.Y.Z (~5s)"]

    S4PR --> Post["Post Actions: JUnit XML + Archive reports/**<br/>(release-manifest.json, sbom-*.cdx.json, trivy-*.html) + cleanWs()"]
    S4Main --> Post
    S4Tag --> Post
```

#### Bản đồ 5 Cloud Images & Luật Change Detection (`infra/jenkins/scripts/detect_changes.py`)

| # | Service GAR | Dockerfile | Đường dẫn kích hoạt rebuild (`COPY` thật) | Ghi chú |
| :-: | :--- | :--- | :--- | :--- |
| 1 | `feature-api` | `infra/docker/Dockerfile.serving` | `src/**`, `configs/feast/**`, `Dockerfile.serving` | Deploy lên Data VM + GKE |
| 2 | `chatbot-ui` | `infra/docker/Dockerfile.dashboard` | `src/quant_edai/observability/**`, `src/quant_edai/serving/dashboard/**`, `Dockerfile.dashboard` | Deploy lên GKE `quant-system` |
| 3 | `mcp-features` | `infra/docker/Dockerfile.mcp` | `src/quant_edai/mcp_server/**`, `src/quant_edai/research_agent/**`, `src/quant_edai/observability/**`, `Dockerfile.mcp`, `infra/helm/mcp-features/**` | Deploy qua Helm `--atomic` |
| 4 | `quant-retrieval` | `infra/docker/Dockerfile.retrieval` | `src/quant_edai/rag/**`, `src/quant_edai/research_agent/**`, `Dockerfile.retrieval` | Nặng (~2–3 GB PyTorch+BGE), **build tuần tự** |
| 5 | `quant-inference` | `infra/docker/Dockerfile.kserve` | `src/**`, `models/**`, `pyproject.toml`, `Dockerfile.kserve` | Gói sẵn `models/*.joblib` |

> **Quy tắc bất biến Phase 2:**
> - **Không bao giờ** build `Dockerfile.flink` hay `Dockerfile.generator` trong Cloud CD.
> - **Không bao giờ** push image lên Artifact Registry từ Pull Request (`PUSH_IMAGES=0` bị khóa 2 lớp ở `detect_changes.py` và `build_and_scan_images.sh`).
> - **Build tuần tự** 5 image trên `quant-amd64-agent` (`e2-standard-4`, 16 GB RAM) để tuyệt đối tránh OOM.
> - **Release Tag `v*.*.*`** tuân thủ *Build Once, Deploy Many*: không rebuild Docker, chỉ retag server-side trên GAR từ digest đã xác minh ở `main`.

#### Các file mới / cập nhật trong Phase 2

| Đường dẫn | Vai trò |
| :--- | :--- |
| `Jenkinsfile` | Pipeline Declarative Stages 1–4 đầy đủ (hỗ trợ 2 tham số thủ công `FORCE_FULL_CI`, `FORCE_BUILD_ALL`) |
| `infra/jenkins/scripts/detect_changes.py` | Phân loại mode (`pr_dry_run` / `main_build_push` / `retag_only`) và cờ thay đổi theo `COPY` thật |
| `infra/jenkins/scripts/build_and_scan_images.sh` | Build tuần tự `linux/amd64` → Trivy CRITICAL blocking → HTML HIGH/MED → CycloneDX SBOM → Push GAR + ghi `release-manifest.json` |
| `infra/jenkins/scripts/retag_release.sh` | Retag server-side cho Git tag `v*.*.*` qua `gcloud artifacts docker tags add`, fail ngay nếu commit chưa có digest trên GAR |
| `infra/jenkins/scripts/trivy_waivers.py` | Kiểm tra file miễn trừ CVE có hạn dùng (`infra/jenkins/trivy-waivers.txt`), **tự động fail pipeline nếu có waiver hết hạn** |
| `infra/jenkins/scripts/render_trivy_html.py` | Xuất báo cáo Trivy `HIGH,MEDIUM` sang file HTML độc lập, dễ đọc trực tiếp từ Jenkins Artifacts |
| `infra/jenkins/trivy-waivers.txt` | Danh sách CVE waiver có hạn dùng (mặc định trống — chặn cứng 100% CRITICAL có bản vá) |
| `infra/jenkins/Dockerfile.agent` | Bổ sung `libgomp1` (LightGBM), `make` (`make test-coverage`), `pyyaml` và 5 thư mục cache `/var/cache/quant-edai/{buildx,huggingface,pip,trivy,venv}` |
| `pyproject.toml` | Bổ sung `[tool.ruff]` và `[tool.ruff.lint]` (`E9`, `F63`, `F7`, `F82`) chặn lỗi cú pháp / biến chưa khai báo |
| `tests/unit/test_jenkins_phase2_scripts.py` | 8 unit tests kiểm chứng offline `detect_changes.py`, `trivy_waivers.py` và `render_trivy_html.py` |

---

### 11.0.1. Chuẩn bị & Kiểm tra hệ thống trước khi chạy Phase 2 (Pre-flight Checklist)

> **Lưu ý về chi phí & trạng thái sau khi shutdown ở Mục 10.7:**
> - **KHÔNG cần dựng lại hạ tầng Mục 10** (Terraform, Docker Compose, Secret Manager, GitHub App, Credentials) vì lệnh `gcloud compute instances stop` chỉ tắt nguồn VM chứ **không xóa ổ đĩa 100 GB** hay **Static IP**. Khi bật lại VM, Docker daemon và cả 3 container (`controller`, `agent`, `caddy` với `restart: unless-stopped`) sẽ tự khởi chạy lại nguyên vẹn.
> - **CHƯA cần bật GKE Cluster hay Data VM** trong Phase 2 — vì Phase 2 chỉ chạy CI, build 5 image, quét Trivy/SBOM và đẩy lên Artifact Registry (chỉ sang Phase 3 mới deploy).
> - Tuy nhiên, **bắt buộc kiểm tra `admin_cidr`** vì ISP cấp IP động: nếu IPv4 nhà thay đổi kể từ lần chạy trước, GCP Firewall (SSH `:22`) và Caddy (Jenkins UI `:443`) sẽ chặn kết nối cho đến khi đồng bộ lại.

#### Kiểm tra 1 `[Máy local]` — Xác nhận GCP CLI, SSH key & nhánh Git sạch

```bash
export PROJECT_ID="$(gcloud config get-value project)"
export ZONE="asia-southeast1-b"
export REGION="asia-southeast1"
echo "Project: ${PROJECT_ID}"
ls -l ~/.ssh/id_ed25519
git branch --show-current && git status --short
```
- **Ý nghĩa:** Đảm bảo `PROJECT_ID` không rỗng, có sẵn SSH private key `~/.ssh/id_ed25519` để kết nối Jenkins VM, và kiểm tra trạng thái nhánh Git hiện tại. *(Nếu thấy `M evidence/phase4/kserve_canary_routing.log` phát sinh từ lần chạy test trước, khôi phục bằng `git checkout -- evidence/phase4/kserve_canary_routing.log`.)*

#### Kiểm tra 2 `[Máy local]` — Trạng thái Jenkins VM, `admin_cidr` & Artifact Registry

```bash
gcloud compute instances list --project="${PROJECT_ID}" --filter="name=quant-edai-jenkins-vm"
echo "IPv4 hiện tại: $(curl -4 -s https://api.ipify.org)/32"
grep -E "^admin_cidr" infra/terraform/environments/cicd/terraform.tfvars
```
- **Ý nghĩa:** Kiểm tra `quant-edai-jenkins-vm` đang `RUNNING` hay `TERMINATED`, đồng thời đối chiếu IPv4 mạng nhà hiện tại với `admin_cidr` đang cấu hình.

```bash
gcloud compute instances start quant-edai-jenkins-vm --zone="${ZONE}" --project="${PROJECT_ID}"
sleep 20
bash infra/iac/refresh-admin-cidr.sh --sync-cloud
```
- **Ý nghĩa:** Bật lại Jenkins VM (nếu đang `TERMINATED`; nếu đã `RUNNING` lệnh vẫn an toàn/idempotent), đợi SSH sẵn sàng và tự đồng bộ `admin_cidr` mới lên GCP Firewall (`quant-edai-allow-jenkins-ssh`) + `.env.jenkins` + reload Caddy trên Jenkins VM.

```bash
gcloud artifacts repositories describe quant-edai \
  --location="${REGION}" --project="${PROJECT_ID}" \
  --format="value(name,format)"
```
- **Ý nghĩa:** Xác nhận kho Google Artifact Registry `quant-edai` (`DOCKER`) đã tồn tại sẵn sàng nhận 5 image từ Stage 4.

#### Kiểm tra 3 `[Máy local -> Jenkins VM]` — Trạng thái 3 container & dung lượng ổ đĩa 100 GB

```bash
JENKINS_IP="$(terraform -chdir=infra/terraform/environments/cicd output -raw jenkins_external_ip)"
ssh -i ~/.ssh/id_ed25519 "$(whoami)@${JENKINS_IP}" \
  "sudo docker ps --format 'table {{.Names}}\t{{.Status}}' && df -h /"
```
- **Ý nghĩa:** Xác nhận cả 3 container (`quant_jenkins_controller`, `quant_jenkins_agent`, `quant_jenkins_caddy`) đều đang `Up`/`healthy` và ổ đĩa `/` còn trống tối thiểu **> 25 GB** (đủ cho `quant-retrieval` + PyTorch + Buildx cache + 4 image còn lại).

#### Kiểm tra 4 `[Trình duyệt]` — Jenkins Agent Online & đã bật `Discover tags`

1. Mở `https://jenkins.<JENKINS_IP>.sslip.io` → **Manage Jenkins → Nodes** → xác nhận `quant-amd64-agent` ở trạng thái **Online / Idle**.
2. Vào job `quant-edai-app-cicd` → **Configure** → mục **Branch Sources → GitHub → Behaviors** → xác nhận đã có đủ 3 mục: **Discover branches**, **Discover pull requests from origin**, và **Discover tags** *(bắt buộc cho Kịch bản C: Release Tag `v0.1.0` Retag-Only; nếu chưa có thì bấm **Add → Discover tags → Save**)*.

---

### 11.1. Cập nhật & Rebuild `quant-amd64-agent` trên Jenkins VM

*(Chỉ cần làm **1 lần** khi chuyển từ Phase 1 lên Phase 2 để nạp `libgomp1`, `make`, `pyyaml` và cấp quyền thư mục cache cho user `jenkins` UID `1000`.)*

#### Bước 1 `[Máy local]` — Đảm bảo Jenkins VM đang chạy, đồng bộ IP & đẩy cấu hình `infra/jenkins/` mới lên VM

```bash
export PROJECT_ID="$(gcloud config get-value project)"
export ZONE="asia-southeast1-b"
gcloud compute instances start quant-edai-jenkins-vm --zone="${ZONE}" --project="${PROJECT_ID}"
```
- **Ý nghĩa:** Đọc `PROJECT_ID` hiện tại và đảm bảo `quant-edai-jenkins-vm` ở trạng thái `RUNNING` trước khi đồng bộ file.

```bash
bash infra/iac/refresh-admin-cidr.sh --sync-cloud
```
- **Ý nghĩa:** Cập nhật IPv4 nhà hiện tại vào GCP Firewall (`quant-edai-allow-jenkins-ssh`) và `.env.jenkins` / Caddy trên Jenkins VM để bạn SSH và mở Jenkins UI không bị chặn `403`.

```bash
JENKINS_IP="$(terraform -chdir=infra/terraform/environments/cicd output -raw jenkins_external_ip)"
scp -i ~/.ssh/id_ed25519 \
  infra/jenkins/Dockerfile.agent \
  infra/jenkins/bootstrap-jenkins-vm.sh \
  "$(whoami)@${JENKINS_IP}:/opt/quant_jenkins/jenkins/"
```
- **Ý nghĩa:** Chép riêng 2 file hạ tầng agent vừa cập nhật ở Phase 2 (`Dockerfile.agent` và `bootstrap-jenkins-vm.sh`) lên thư mục `/opt/quant_jenkins/jenkins/` trên Jenkins VM (giữ nguyên `.env.jenkins` đang có sẵn trên VM).

#### Bước 2 `[Jenkins VM]` — Tạo đủ 5 thư mục cache (quyền UID `1000`) & Rebuild container `quant_jenkins_agent`

```bash
ssh -i ~/.ssh/id_ed25519 "$(whoami)@${JENKINS_IP}"
```
- **Ý nghĩa:** Mở phiên SSH vào `quant-edai-jenkins-vm`.

```bash
sudo mkdir -p /var/cache/quant-edai/{buildx,huggingface,pip,trivy,venv}
sudo chown -R 1000:1000 /var/cache/quant-edai
sudo chmod 775 /var/cache/quant-edai /var/cache/quant-edai/{buildx,huggingface,pip,trivy,venv}
```
- **Ý nghĩa:** Tạo đủ 5 thư mục cache bền vững trên ổ đĩa 100 GB và chuyển chủ sở hữu về UID/GID `1000:1000` (trùng user `jenkins` bên trong container agent) để Stage 3–4 tạo được venv, tải model HuggingFace BGE và lưu cache Pip/Trivy mà không bị `Permission denied`.

```bash
cd /opt/quant_jenkins/jenkins
sudo docker compose -f docker-compose.jenkins.yml --env-file .env.jenkins up -d --build jenkins-agent
```
- **Ý nghĩa:** Build lại image `quant_jenkins_agent` với `libgomp1`, `make`, `pyyaml` mới và khởi động lại duy nhất container agent (không làm gián đoạn `jenkins-controller` hay `caddy`).

```bash
sudo docker exec quant_jenkins_agent sh -c 'make --version | sed -n "1p" && ldconfig -p | grep -m1 libgomp && ls -ld /var/cache/quant-edai/{venv,pip,trivy,huggingface}'
```
- **Ý nghĩa:** Xác nhận ngay bên trong `quant_jenkins_agent` đã có `make`, thư viện `libgomp.so.1` cho LightGBM và đủ các thư mục cache thuộc quyền `jenkins:jenkins`.

```bash
exit
```
- **Ý nghĩa:** Thoát phiên SSH về lại máy local.

---

### 11.2. Kiểm chứng Offline toàn bộ chốt chặn Phase 2 trên Máy Local

Chạy bộ lệnh sau trên `[Máy local]` trước khi push code lên GitHub để chắc chắn 100% logic Phase 2 sạch lỗi:

```bash
for s in infra/iac/*.sh infra/jenkins/bootstrap-jenkins-vm.sh infra/jenkins/scripts/*.sh; do bash -n "$s" || exit 1; done && echo "[OK] Tất cả script hợp lệ"
```
- **Ý nghĩa:** Kiểm tra cú pháp Bash cho toàn bộ script IaC và script Phase 2 mới (`build_and_scan_images.sh`, `retag_release.sh`).

```bash
.venv/bin/python -m pytest tests/unit/test_jenkins_phase2_scripts.py -v
```
- **Ý nghĩa:** Chạy 8 unit tests xác minh quy tắc Change Detection (`main` build 5 image + push, PR không push GAR, tag `v*.*.*` retag-only), cơ chế từ chối Trivy waiver hết hạn, và bộ xuất HTML Trivy.

```bash
make test-coverage PYTHON=.venv/bin/python
```
- **Ý nghĩa:** Chạy đúng chốt chặn coverage của Stage 3 (`--cov-fail-under=90` trên 3 module lõi `api_feature_fetch.py`, `drift_api.py`, `quant/metrics.py`).

```bash
PYTHONPATH=src .venv/bin/python -m pytest tests/unit/test_idempotency.py -v
```
- **Ý nghĩa:** Chạy bộ kiểm thử tính bất biến / idempotency bằng Hypothesis giống hệt bước `[3.4]` trên Jenkins.

```bash
helm lint infra/helm/mcp-features && kubectl kustomize infra/k8s/gke/kustomize/base | grep "name: agentgateway-config-"
```
- **Ý nghĩa:** Kiểm tra Helm chart `mcp-features` hợp lệ và xác nhận Kustomize base tự sinh ConfigMap AgentGateway kèm mã hash bất biến (giống Stage 2c).

```bash
for target in Jenkinsfile pyproject.toml infra/jenkins tests/unit/test_jenkins_phase2_scripts.py docs/CI_CD_RUNBOOK.md; do
  gitleaks detect --config=.gitleaks.toml --source="${target}" --no-git --redact
done
```
- **Ý nghĩa:** Quét Gitleaks toàn bộ các file mới và file sửa của Phase 2, đảm bảo **`0 leaks`** trước khi commit & push lên GitHub.

---

### 11.3. Kích hoạt & Nghiệm thu 3 Kịch bản Live (PR Dry-Run, `main` Push GAR, Tag `v*.*.*` Retag-Only)

#### Bảng đối chiếu nhanh 3 sự kiện & tiêu chí kiểm tra (Pass Criteria)

| Sự kiện (trong sơ đồ 11.0) | Kịch bản | Nơi kiểm tra trên Jenkins UI | Tiêu chí PASS bắt buộc |
| :--- | :---: | :--- | :--- |
| **`Pull Request (pr_dry_run)`** | **A** | `quant-edai-app-cicd` → tab **Pull Requests** → `PR-<số>` *(hoặc GitHub PR → tab **Checks**)* | Stage 1 báo `pr_dry_run`, `PUSH_IMAGES=0`; Stage 2 xanh **6/6**; Stage 3 **skip**; Stage 4 **KHÔNG push GAR** |
| **`Push / Merge main (main_build_push)`** | **B** | `quant-edai-app-cicd` → tab **Branches** → **`main`** | Cả **4 Stage xanh**; Stage 3 đủ 315+ unit & coverage `>=90%`; Stage 4 push đủ **5 image `:<short-sha>`** lên GAR + đủ **Build Artifacts** |
| **`Release Tag v*.*.* (retag_only)`** | **C** | `quant-edai-app-cicd` → tab **Tags** → **`v0.1.0`** *(cần bật `Discover tags`)* | Stage 1 báo `retag_only`, `BUILD_SERVICES=(none)`; Stage 4 **0 rebuild Docker**; 5 tag `:v0.1.0` trên GAR trùng 100% digest `sha256:...` với `:<short-sha>` |

#### Kịch bản A — Kiểm chứng Pull Request (Dry-Run, tuyệt đối KHÔNG push lên GAR) `[Máy local]` + `[Trình duyệt]`

```bash
git checkout -b feat/phase2-ci-build-gate
git add Jenkinsfile pyproject.toml infra/jenkins tests/unit/test_jenkins_phase2_scripts.py docs/CI_CD_RUNBOOK.md
git commit -m "feat(ci): implement Phase 2 Jenkins CI, Trivy CRITICAL gate, SBOM and GAR push"
git push -u origin feat/phase2-ci-build-gate
```
- **Ý nghĩa:** Tạo nhánh tính năng cho Phase 2, commit sạch các file và đẩy lên GitHub để mở Pull Request vào `main`.

> **Cách kiểm tra kết quả Kịch bản A:**
> 1. `[Trình duyệt — GitHub PR]` Mở Pull Request từ `feat/phase2-ci-build-gate` → `main`, quan sát **5 GitHub Actions** và **`Jenkins`** đều xanh.
> 2. `[Trình duyệt — Jenkins UI]` Vào `https://jenkins.<JENKINS_IP>.sslip.io/job/quant-edai-app-cicd/` → tab **Pull Requests** → chọn `PR-<số>` → mở build mới nhất, xác nhận:
>    - Tên build hiển thị `[pr_dry_run] <short-sha>` và Stage 1 in `Pipeline Mode : pr_dry_run`, `Push to GAR : False`.
>    - Stage 2 chạy song song đủ 6 gate (**2a → 2f**) đều xanh.
>    - Stage 3 tự động **skip** (vì 5 GHA đã chạy Fast PR Gate, trừ khi bạn bấm *Build with Parameters* bật `FORCE_FULL_CI=true`).
>    - Stage 4 chạy chế độ dry-run (`PUSH_IMAGES=0`) hoặc skip nếu không đổi file ảnh; **không có bất kỳ dòng `docker push` nào lên GAR**.
> 3. `[Máy local]` Kiểm chứng ngược trên GAR rằng commit SHA của PR **không bị push lọt lên registry**:

```bash
export PROJECT_ID="$(gcloud config get-value project)"
export AR_REPO="asia-southeast1-docker.pkg.dev/${PROJECT_ID}/quant-edai"
PR_SHA="$(git rev-parse --short=7 HEAD)"
gcloud artifacts docker images list "${AR_REPO}/feature-api" --include-tags --filter="tags:${PR_SHA}"
```
- **Ý nghĩa:** Lọc tag theo commit SHA của nhánh PR trên GAR — kết quả phải là **`Listed 0 items`** (chứng minh chốt chặn 2 lớp ngăn PR push GAR hoạt động đúng).

#### Kịch bản B — Merge vào `main` (Full CI 315 Tests + Build 5 Images + Trivy CRITICAL + SBOM + Push GAR) `[Trình duyệt]` + `[Máy local]`

1. `[Trình duyệt]` Khi PR xanh 100%, bấm **Merge pull request** vào `main` trên GitHub.
2. `[Trình duyệt]` Vào Jenkins job `quant-edai-app-cicd` → nhánh **`main`**, quan sát build tự chạy đủ **4 Stages**:
   - **Stage 1:** `PIPELINE_MODE=main_build_push`, `PUSH_IMAGES=1`, `RUN_FULL_TEST_GATE=1`, danh sách đủ **5 services**.
   - **Stage 2:** 6 cổng static/security/manifest song song xanh.
   - **Stage 3:** Tạo/tái sử dụng venv cache `/var/cache/quant-edai/venv` (PyTorch CPU), chạy đủ **315+ unit tests** (kèm RAG BGE cache), `make test-coverage` (`>=90%`), MCP 3-tool contract, và Hypothesis `test_idempotency.py`.
   - **Stage 4:** Build tuần tự 5 image `linux/amd64` → Trivy CRITICAL blocking → xuất 5 file HTML HIGH/MEDIUM → xuất 5 file SBOM CycloneDX → push đủ 5 image `:<short-sha>` lên GAR và ghi `reports/release-manifest.json`.
   - **Build Artifacts trên Jenkins UI:** Kiểm tra mục **Build Artifacts** chứa đầy đủ `reports/release-manifest.json`, 5 file `reports/sbom-*.cdx.json`, 5 file `reports/trivy-*-high-medium.html`, `reports/coverage.xml` và tab **Test Result** (JUnit).
3. `[Máy local]` Kiểm chứng 5 image đã lên Google Artifact Registry với đúng short Git SHA và digest `sha256:...`:

```bash
export PROJECT_ID="$(gcloud config get-value project)"
export AR_REPO="asia-southeast1-docker.pkg.dev/${PROJECT_ID}/quant-edai"
for svc in feature-api chatbot-ui mcp-features quant-retrieval quant-inference; do
  echo "=== ${svc} ==="
  gcloud artifacts docker images list "${AR_REPO}/${svc}" --include-tags --sort-by="~UPDATE_TIME" --limit=3
done
```
- **Ý nghĩa:** Liệt kê 3 phiên bản mới nhất của cả 5 cloud services trên Artifact Registry để xác nhận Jenkins trên `main` đã đẩy đủ 5 image kèm tag `:<short-sha>` và digest `sha256:...` bất biến.

#### Kịch bản C — Kiểm chứng Release Tag `v0.1.0` (Retag-Only, ZERO Rebuild Docker) `[Máy local]` + `[Trình duyệt]`

```bash
git checkout main && git pull origin main
git tag -a v0.1.0 -m "release(ci): Phase 2 verified 5-image baseline"
git push origin v0.1.0
```
- **Ý nghĩa:** Gắn SemVer tag `v0.1.0` lên đúng commit `main` vừa được build xanh ở Kịch bản B và đẩy tag lên GitHub để kích hoạt luồng Release Tag trên Jenkins.

> **Kiểm chứng trên `[Trình duyệt]` (Jenkins tab `Tags`) + `[Máy local]`:**
> - Trên Jenkins UI mục `quant-edai-app-cicd` → tab **Tags** → `v0.1.0`, xác nhận:
>   - Stage 1 in `PIPELINE_MODE=retag_only`, `RUN_RETAG=1`, `BUILD_SERVICES=(none)`.
>   - Stage 4 chạy `retag_release.sh` trong vài giây (**không có bước `docker buildx build`**) và lưu `reports/release-manifest.json` (`"mode": "retag_only"`).

```bash
SHORT_SHA="$(git rev-parse --short=7 v0.1.0)"
for svc in feature-api chatbot-ui mcp-features quant-retrieval quant-inference; do
  D_SHA="$(gcloud artifacts docker images describe "${AR_REPO}/${svc}:${SHORT_SHA}" --format='value(image_summary.digest)')"
  D_TAG="$(gcloud artifacts docker images describe "${AR_REPO}/${svc}:v0.1.0" --format='value(image_summary.digest)')"
  echo "${svc}: sha=${D_SHA} | v0.1.0=${D_TAG}"
  test "${D_SHA}" = "${D_TAG}"
done
echo "[OK] All 5 images share identical immutable digests between :${SHORT_SHA} and :v0.1.0!"
```
- **Ý nghĩa:** Đối chiếu digest `sha256:...` của cả 5 image giữa tag `:<short-sha>` và `:v0.1.0` trên GAR — chứng minh 100% nguyên tắc **Build Once, Deploy Many** (cùng 1 digest duy nhất, không rebuild).

---

### 11.4. Quản lý Trivy CVE Waiver Có Hạn Dùng

Khi Trivy chặn một lỗ hổng `CRITICAL` có bản vá nhưng bản vá chưa tương thích ngay, **tuyệt đối không tắt `--exit-code 1`**. Thay vào đó:

1. Mở [infra/jenkins/trivy-waivers.txt](../infra/jenkins/trivy-waivers.txt) và thêm đúng 1 dòng theo cú pháp `CVE-YYYY-NNNNN  YYYY-MM-DD  # lý do (tối đa 30 ngày)`.
2. Kiểm tra hợp lệ ngay tại máy local trước khi commit:

```bash
.venv/bin/python infra/jenkins/scripts/trivy_waivers.py \
  --waiver-file infra/jenkins/trivy-waivers.txt \
  --output-ignorefile /tmp/test.trivyignore && rm -f /tmp/test.trivyignore
```
- **Ý nghĩa:** Kiểm tra cú pháp và hạn dùng của toàn bộ CVE trong `trivy-waivers.txt`. Nếu có bất kỳ CVE nào quá hạn (so với ngày UTC hiện tại), script sẽ trả mã lỗi `1` ngay lập tức để ngăn waiver "quên gỡ".

---

### 11.5. Xử lý sự cố thường gặp ở Phase 2

| Triệu chứng trên Jenkins Console | Nguyên nhân gốc | Cách khắc phục chuẩn |
| :--- | :--- | :--- |
| `OSError: libgomp.so.1: cannot open shared object file` hoặc `make: command not found` ở Stage 3 | Chưa rebuild `quant_jenkins_agent` sau khi cập nhật `Dockerfile.agent` Phase 2 | Làm lại [Mục 11.1](#111-cập-nhật--rebuild-quant-amd64-agent-trên-jenkins-vm) (`scp` + `docker compose up -d --build jenkins-agent`). |
| `PermissionError: '/var/cache/quant-edai/venv'` | Thư mục cache trên host VM đang thuộc `root:root` | Chạy `sudo chown -R 1000:1000 /var/cache/quant-edai` trên Jenkins VM (Mục 11.1 Bước 2). |
| Stage 4 fail `CRITICAL vulnerability found` | Base image Python/Debian hoặc package có CVE `CRITICAL` đã có bản vá | Nâng version package / rebuild base image; nếu buộc phải tạm miễn trừ thì thêm 1 dòng có hạn dùng vào `infra/jenkins/trivy-waivers.txt`. |
| Stage 4 Retag-Only fail `Image ...:<sha> not found on Artifact Registry` | Đã gắn tag `v*.*.*` trên một commit chưa từng chạy xanh pipeline `main` | Đợi build `main` của commit đó push đủ 5 image lên GAR trước, sau đó bấm Replay/Scan lại tag trên Jenkins. |
| Stage 3 lần đầu chạy mất ~5–8 phút | Lần đầu tạo venv cache `/var/cache/quant-edai/venv` + tải model `BAAI/bge-small-en-v1.5` vào `/var/cache/quant-edai/huggingface` | Bình thường; từ lần build thứ 2 trở đi (khi `pyproject.toml` không đổi), Jenkins tái sử dụng cache nên Stage 3 rút xuống ~1–2 phút. |
