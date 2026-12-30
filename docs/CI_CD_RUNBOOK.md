# Sổ Tay Vận Hành CI/CD — Quant EDAI Platform (`CI_CD_RUNBOOK.md`)

- **Phạm vi hiện tại:**
  - **Phase 0 — Repo Hygiene & Refactor CD Tối Thiểu** (100% offline, `$0` GCP).
  - **Phase 1 — Jenkins VM (`environments/cicd`) + GCP Secret Manager + GitHub App & Multibranch Pipeline**.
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
    - [10.1. Chuẩn bị SSH Key Jenkins & Nạp 10 Secrets lên GCP Secret Manager](#101-chuẩn-bị-ssh-key-jenkins--nạp-10-secrets-lên-gcp-secret-manager)
    - [10.2. Dựng Jenkins VM Bằng Terraform Tách State (`environments/cicd`)](#102-dựng-jenkins-vm-bằng-terraform-tách-state-environmentscicd)
    - [10.3. Cập Nhật `jenkins_cidr` & SSH Key Vào `environments/prod` (và K8s RBAC)](#103-cập-nhật-jenkins_cidr--ssh-key-vào-environmentsprod-và-k8s-rbac)
    - [10.4. Bootstrap Docker, UFW & Khởi Chạy Jenkins + Agent + Caddy HTTPS Trên VM](#104-bootstrap-docker-ufw--khởi-chạy-jenkins--agent--caddy-https-trên-vm)
    - [10.5. Tạo GitHub App, Nạp 5 Credentials & Tạo Multibranch Pipeline](#105-tạo-github-app-nạp-5-credentials--tạo-multibranch-pipeline)
    - [10.6. Bật Branch Protection & Kiểm Chứng Mạch 2 Chiều GitHub ↔ Jenkins](#106-bật-branch-protection--kiểm-chứng-mạch-2-chiều-github--jenkins)
    - [10.7. Quy Trình Tắt / Bật Jenkins VM Tiết Kiệm Chi Phí GCP](#107-quy-trình-tắt--bật-jenkins-vm-tiết-kiệm-chi-phí-gcp)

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
- **Ý nghĩa:** Copy toàn bộ nội dung `-----BEGIN PRIVATE KEY----- ... -----END PRIVATE KEY-----` vào clipboard để `Cmd+V` thẳng vào Jenkins UI. *(Tương tự, khi nhập SSH key Ansible thì chạy `pbcopy < ~/iac-secrets/jenkins_ansible_ed25519`.)*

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
