# Sổ Tay Vận Hành CI/CD — Quant EDAI Platform (`CI_CD_RUNBOOK.md`)

- **Phạm vi hiện tại:** **Phase 0 — Repo Hygiene & Refactor CD Tối Thiểu** (chạy kiểm chứng 100% offline, chi phí **`$0` GCP**).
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
