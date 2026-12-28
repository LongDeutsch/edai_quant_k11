# Kế Hoạch Tích Hợp CI/CD Với Jenkins & GitHub

- **Dự án:** Quant EDAI Platform (`LongDeutsch/edai_quant_k11`)
- **Trạng thái:** **Lập kế hoạch (Chưa code)** — đã chốt 4 quyết định kiến trúc và đã khóa các lỗ hổng triển khai P0/P1 còn lại (mạng admin, Ansible, Secret Manager, rollback, RBAC).
- **Ngày lập / cập nhật:** `2026-12-28`
- **Phạm vi tài liệu:**
  1. Rà soát hiện trạng mã nguồn dưới góc nhìn CI/CD và Production Readiness.
  2. Kiến trúc CI/CD **GitHub + Jenkins** đã chốt, sát source `quant_edai`.
  3. Hướng dẫn chuẩn bị, cài đặt, bảo mật Jenkins + GitHub + GCP.
  4. Blueprint pipeline khớp thứ tự deploy thật trong `make/10_iac.mk` và `docs/LLM_SERVING_RUNBOOK.md`.
  5. Checklist chuẩn Production tối thiểu và lộ trình triển khai.

---

## Quyết Định Đã Chốt (2026-12-28)

| # | Hạng mục | Quyết định đã chốt | Hệ quả thiết kế |
| :-: | :--- | :--- | :--- |
| 1 | **Nơi chạy Jenkins** | **GCP VM riêng trong `quant-edai-vpc`**, `linux/amd64`, disk **100 GB**, state Terraform tách riêng (`environments/cicd`), snapshot đĩa riêng, tắt VM khi không dùng | Không dùng máy Mac local cho CD thật. Chốt **`e2-standard-4` (4 vCPU, 16 GB)** tránh OOM khi build `quant-retrieval`. Apply `environments/prod` (tạo VPC) trước `environments/cicd`. `make iac-destroy` bị chặn khi Jenkins VM còn tồn tại. |
| 2 | **Mô hình CD cho GKE** | **Jenkins Push-based CD** ở Phase 0–3: Jenkins chạy `kubectl` / `helm --atomic` / Ansible | Khớp đề bài Jenkins. Argo CD / ESO / Argo Rollouts để **Phase 4 tùy chọn**, không làm điều kiện nghiệm thu coursework. |
| 3 | **Quan hệ với 5 GitHub Actions** | **Hybrid:** GHA giữ Fast PR Gate; Jenkins làm Heavy Build + CD. **Bắt buộc vá GHA** (Trivy, path filter, retrieval/kserve, coverage) | Không giữ 5 workflow nguyên trạng. PR không deploy. Jenkins không chạy lại toàn bộ unit CI trên PR nếu GHA đã gate, trừ khi bật `FORCE_FULL_CI=true`. |
| 4 | **Staging / Production** | **Coursework: 1 cluster Cloud-C.** Merge `main` → build/push → **manual approval** → deploy cùng cluster → smoke in-cluster → auto-rollback nếu fail. **Production thật sau này:** 2 cluster hoặc 2 GCP project | Không tách 2 namespace trên cùng cluster. Vault role, NetworkPolicy, Helm release và RAM retrieval đang gắn cứng `quant-system` / `kserve-inference`. |

---

## Mục Lục

1. [Rà Soát Source Code Hiện Tại](#1-rà-soát-source-code-hiện-tại)
2. [Kiến Trúc CI/CD Đã Chốt](#2-kiến-trúc-cicd-đã-chốt)
3. [Chuẩn Bị & Setup](#3-chuẩn-bị--setup)
4. [Blueprint Pipeline](#4-blueprint-pipeline)
5. [Công Cụ CD Nâng Cao — Phase 4 Tùy Chọn](#5-công-cụ-cd-nâng-cao--phase-4-tùy-chọn)
6. [Checklist Production Tối Thiểu & Lộ Trình](#6-checklist-production-tối-thiểu--lộ-trình)

---

## 1. Rà Soát Source Code Hiện Tại

### 1.1. Tổng quan repo

| Hạng mục | Thực tế trong mã nguồn | Ghi chú cho CI/CD |
| :--- | :--- | :--- |
| **Git Remote & Branch** | `https://github.com/LongDeutsch/edai_quant_k11.git` — chỉ có `main` | Coursework giữ `main` + PR. Không bắt buộc tạo `develop` vì đã chốt 1 cluster. |
| **Ngôn ngữ & Packaging** | Python `>=3.11`, `pyproject.toml`, layout `src/quant_edai` | Extras: `dev`, `spark`, `kafka`, `ml`, `rag`, `ci`, `kfp` |
| **Bộ Test** | `tests/unit` **51 files**, `pytest --collect-only` hiện **315 tests**; `tests/integration` **23 files**; `tests/live` **10 files**; Locust trong `tests/performance/locustfile.py` | Coverage gate hiện tại là `make test-coverage`. Hypothesis: `make test-property`. Mutmut: `make test-mutation`. |
| **Coverage thực tế** | `pyproject.toml` đo 3 file: `api_feature_fetch.py`, `drift_api.py`, `quant/metrics.py`. `make/08_test.mk` chỉ chạy 4 file test (`test_ep_bva`, `test_phase4_mlops`, `test_mlops_workflow`, `test_quant_metrics`) với `--cov-fail-under=90` | Jenkins phải gọi đúng `make test-coverage`. Phase 0 nên mở rộng lệnh coverage cho khớp 3 module trong `pyproject.toml`. |
| **Container Registry** | `asia-southeast1-docker.pkg.dev/<PROJECT_ID>/quant-edai` | Tag bất biến theo short Git SHA (`IAC_IMAGE_TAG`). Cấm `:latest`. |
| **Đích CD** | 1) Data VM `e2-standard-2` qua Ansible<br>2) GKE Cloud-C (`e2-standard-4`, disk 60 GB, Dataplane V2) | Deploy hiện chạy tay qua `make/10_iac.mk` và **27** script `infra/iac/*.sh`. |
| **GKE API** | Cluster **public endpoint**, khóa `master_authorized_networks` = `admin_cidr` `/32` | Jenkins trong cùng VPC **vẫn phải** được thêm vào authorized networks. SSH/Feature API trên VM mới đi được private IP. |
| **Secret** | Local: `infra/ansible/group_vars/vault.yml` (gitignored). Runtime GKE: HashiCorp Vault standalone + K8s Auth + Agent Injector + K8s Secrets | Đã có `.gitleaks.toml`, `.pre-commit-config.yaml`, `scripts/security/scan_secrets.sh`. |

### 1.2. Kiểm kê image (`infra/docker/`)

| # | Dockerfile | Image GAR | Port / Health | Build | CI hiện tại | Đích CD |
| :-: | :--- | :--- | :--- | :--- | :---: | :--- |
| 1 | `Dockerfile.serving` | `feature-api` | `:8000` `/health/live`, `/health/ready` | Nhẹ | Có | VM Ansible + GKE `kserve-inference` |
| 2 | `Dockerfile.dashboard` | `chatbot-ui` | `:8501` `/_stcore/health` | Nhẹ | Có | GKE `quant-system` |
| 3 | `Dockerfile.mcp` | `mcp-features` | `:8005` `/health`, `/health/live`, `/health/ready` | Nhẹ | Có | GKE Helm `--atomic` |
| 4 | `Dockerfile.retrieval` | `quant-retrieval` | `:8001` `/v1/retrieval/health`, `/v1/retrieval/ready` | **Rất nặng (~2–3 GB)** | **Chưa** | Retrieval + Qdrant Seed Job |
| 5 | `Dockerfile.kserve` | `quant-inference` | `:8080` `/v2/health/live`, `/v2/health/ready` | Trung bình; copy `models/*.joblib` | **Chưa** | GKE `kserve-inference` |
| 6 | `Dockerfile.flink` | local | `:8081` | Nặng | Chưa | Local / data plane — **không** vào CD cloud |
| 7 | `Dockerfile.generator` | local | batch CLI | Nhẹ | Chưa | Local / batch — **không** vào CD cloud |

Cả 5 image cloud đã multi-stage, non-root UID 10001. `Dockerfile.kserve` chưa có `HEALTHCHECK` dù manifest `inference_gke.yaml` đã có probe.

**COPY thật — dùng cho change detection:**

| Image | COPY từ source |
| :--- | :--- |
| `feature-api` | `src/` **toàn bộ**, `configs/feast/` |
| `chatbot-ui` | `src/quant_edai/observability/`, `src/quant_edai/serving/dashboard/` |
| `mcp-features` | `mcp_server/`, `research_agent/`, `observability/` |
| `quant-retrieval` | `rag/`, `research_agent/` |
| `quant-inference` | `src/` **toàn bộ**, `models/*.joblib`, `pyproject.toml` |

### 1.3. Năm GitHub Actions hiện tại

| Workflow | Phạm vi hiện tại | Việc phải vá trong Hybrid |
| :--- | :--- | :--- |
| `ci-iac.yml` | Terraform fmt/validate, Ansible syntax, `bash -n`, Gitleaks | Thêm `shellcheck`. Chưa cần `terraform plan` trên PR vì chưa có credential cloud trên GHA. |
| `ci-mcp-agent.yml` | MCP contract, 4 file unit, Helm lint, build+Trivy 3 image | **Trivy `exit-code: "0"` phải đổi thành `"1"` cho CRITICAL.** Thêm job song song riêng cho `Dockerfile.kserve` (theo path `models/**`, `Dockerfile.kserve`). **Không** nhồi `Dockerfile.retrieval` chung job với 3 image này để tránh tràn disk runner (~14 GB). |
| `ci-rag-pipeline.yml` | 2 file unit RAG, cache BGE, AST 1 DAG | Validate AST cả 8 file `orchestration/dags/dag_*.py`. Thêm **job độc lập** build + Trivy CRITICAL cho `Dockerfile.retrieval` (kèm bước dọn disk runner + GHA Buildx cache), chỉ kích hoạt khi đổi `rag/**` hoặc `Dockerfile.retrieval`. Nếu runner ~14 GB vẫn hết disk, job GHA này được phép `continue-on-error`; **Jenkins trên `main` là cổng chặn bắt buộc** cho image này. |
| `ci-stream-features.yml` | collect-only + 5 file unit streaming | Path filter có `test_idempotency.py` nhưng job không chạy file này — bổ sung bước chạy. Chưa cần full 315 tests trên mọi PR. |
| `ci-coordinator.yml` | Coordinator/A2A/Observability, `agentgateway --validate-only` | File này **chưa được commit/push**. Thêm `kubeconform` cho `infra/k8s/gke/` nếu runner cài được; nếu không, để Jenkins làm. |
| **CD** | Chưa có | Jenkins đảm nhiệm. |

### 1.4. Điểm nghẽn bắt buộc xử lý trước Jenkins CD

1. **Workspace bẩn.** `git status`: 36 file sửa, 52 untracked. Còn 4 file 0-byte (`=`, `CACHED`, `resolve`, `transferring`) và `.ansible-tmp-check/`. `ci-coordinator.yml`, `Dockerfile.mcp`, `Dockerfile.retrieval`, Helm MCP, Stack C, observability **chưa lên GitHub**. Jenkins clone từ GitHub nên phải commit & push sạch trước.

2. **`.dockerignore` thiếu.** Hiện không chặn `.env`, `vault.yml`, `infra/terraform/`, `00-env.sh`, `data/`, `mlruns/`, `paper_trading.db` (~28 MB), `mutants/`. Phase 0 phải bổ sung, đồng thời thêm 4 file rác vào `.gitignore`.

3. **Mạng `/32`, Host UFW Data VM & Single SSH Key.** GKE API public + `admin_cidr`. Firewall SSH/8000 chỉ mở `admin_cidr`. Bên trong Data VM, role `common_hardening` bật **host UFW** chỉ cho duy nhất `quant_admin_cidr` vào port 22/8000, và điều kiện `when` **bỏ qua task nếu admin CIDR đã có trong `ufw status`**. `render-gcp-inventory.sh` đang trỏ `ansible_host` về `natIP`, mặc định `ANSIBLE_GCP_AUTH_KIND=serviceaccount` (tìm JSON key) và `SSH_KEY_PATH=~/.ssh/id_ed25519`. `compute_vm/main.tf` mới nhận 1 `ssh_pub_key_path`. `refresh-admin-cidr.sh --sync-cloud` apply `-var=admin_cidr` và `-target=module.gke[0]`. **Cấm Jenkins chạy script này.** Script admin phải giữ CIDR Jenkins khi refresh IP nhà. `ensure-ssh-ufw.sh` chỉ mở admin CIDR qua public IP; Jenkins CD không được gọi script này.

4. **Script deploy phụ thuộc máy local.**
   - `deploy-gke-demo.sh`, `deploy-llm-gateway-gke.sh`, `deploy-chatbot-ui-gke.sh` đã fallback env.
   - `deploy-stack-c-gke.sh`, `deploy-vault-gke.sh`, `deploy-rag-backend-gke.sh`, `deploy-observability-gke.sh` vẫn gọi thẳng `terraform output` và/hoặc `vault.yml`.
   - Jenkins workspace sạch cần: `terraform init` + backend GCS, **hoặc** truyền `PROJECT_ID`, `GKE_CLUSTER`, `GKE_ZONE`, `AR_REPO`, `VM_INTERNAL_IP`, `LAKEHOUSE_BUCKET`.

5. **Vault không idempotent.** `deploy-vault-gke.sh` thoát lỗi nếu `vault-0` đã init. `kubectl apply` manifest gốc sẽ làm mất patch injector. Tách **bootstrap 1 lần** khỏi **CD ứng dụng**. Đưa `serviceAccountName` + Vault annotations vào manifest nguồn.

6. **`sed` placeholder.** Ngoài `__IMAGE_TAG__` / `__ARTIFACT_REPO_URL__` / `__LB_IP__`, Qdrant seed còn `__LAKEHOUSE_BUCKET__` và `__GKE_SA_EMAIL__`. Chuẩn hóa Kustomize cho app manifests; giữ Helm cho MCP và chart bên thứ ba.

7. **port-forward cổng cố định.** `12121`, `13000`, `18001` sẽ đụng nhau nếu 2 job cùng agent. Smoke CD dùng pod tạm trong cluster.

8. **Hiện trạng chưa phải production đủ.** Chỉ có `environments/prod`. `gke_deletion_protection = false`, `lakehouse_force_destroy = true` (coursework). Hầu hết Deployment `replicas: 1`. Không có PDB. Coordinator đã HPA `minReplicas: 2`. Helm `mcp-features/values.yaml` còn `tag: "latest"`. AgentGateway dùng `strategy: Recreate` + SQLite.

9. **Feature API GKE phụ thuộc Redis trên Data VM.** Manifest đọc `quant-redis-secret`. CD GKE không chạy độc lập nếu VM/Redis chưa sẵn sàng.

10. **Thứ tự deploy thật dài hơn blueprint cũ.** Runbook: VM Redis → Feature API → Gateway/UI → Vault → Qdrant + seed 733 points → Retrieval → Inference → Stack C 7 bước → Observability/Ingress.

11. **Ansible vẫn phụ thuộc `vault.yml` và image tag.** `playbooks/site.yml` nạp `group_vars/vault.yml` nếu file tồn tại, rồi `quant_stack_deploy` assert `vault_postgres_password`, `vault_clickhouse_password`, `vault_redis_password`, `vault_feature_api_key`. `group_vars/all.yml` hiện ghép `feature-api:<tag>`, cần hỗ trợ thêm `quant_feature_api_digest` (`@sha256:...`) để đồng nhất 100% deploy bằng digest cả GKE lẫn Data VM.

12. **Hai khóa bị sinh lại mỗi lần chạy Stack C.** `deploy-stack-c-gke.sh` tự sinh `MCP_API_KEY` khi secret chưa có, và **luôn** sinh `JWT_KEY` mới cho `aregistry` (`config.jwtPrivateKey`). CD lặp lại không được xoay hai khóa này.

13. **AgentGateway ConfigMap gắn tên cố định.** Volume `config-vol` mount `agentgateway-config`. `configMapGenerator` chỉ rollback được nếu Deployment cũng đổi theo tên ConfigMap có hash.

---

## 2. Kiến Trúc CI/CD Đã Chốt

### 2.1. Luồng end-to-end

```mermaid
flowchart LR
    Dev["Developer PR / merge main"] --> GH["GitHub LongDeutsch/edai_quant_k11"]
    GH -- "PR: 5 GHA đã vá" --> GHA["GitHub Actions Fast PR Gate"]
    GH -- "push main / tag" --> JCtrl["Jenkins Controller trên GCP VM"]
    GHA -- "Checks" --> GH
    JCtrl -- "Commit Status" --> GH

    subgraph JenkinsVM["Jenkins VM e2-standard-4 trong quant-edai-vpc"]
        CI["CI còn lại + manifest validate"]
        Build["Build 5 image linux/amd64 + Trivy CRITICAL + SBOM"]
        Approve{"Manual Approval"}
        CD["Push CD: Ansible VM + GKE đúng thứ tự runbook"]
        Smoke["Smoke in-cluster + Auto-Rollback"]
    end

    JCtrl --> CI --> Build --> GAR["Artifact Registry :git-sha + digest"]
    Build --> Approve
    Approve --> CD --> Smoke
    CD --> VM["Data VM Redis + Feature API"]
    CD --> GKE["GKE Cloud-C 1 cluster"]
    Smoke --> Obs["Prometheus / Grafana / Ingress"]
```

### 2.2. Phân vai Hybrid

| Việc | Công cụ | Khi nào chạy |
| :--- | :--- | :--- |
| Lint, unit hẹp, Gitleaks, Helm lint, Trivy PR | **GitHub Actions đã vá** | Mọi PR và push `main` theo path filter đã mở rộng |
| Full CI còn thiếu trên GHA, build 5 image, Trivy gate, SBOM, push GAR | **Jenkins** | Push `main`, tag `v*.*.*`, hoặc `workflow` thủ công |
| Deploy VM + GKE, smoke, rollback | **Jenkins Push CD** | Sau approval trên `main` / tag |
| IaC Terraform + Ansible hạ tầng | **`Jenkinsfile.infra`** | Khi đổi `infra/terraform/**` hoặc `infra/ansible/**`, có approval |
| Nightly sâu | **`Jenkinsfile.nightly`** | Cron; nếu GKE đang tắt thì bỏ qua phần cluster, không fail giả |

Jenkins **không** thay 5 GHA trên PR. Jenkins **có** stage CI rút gọn trên `main` để không deploy khi GHA bị skip vì path filter.

### 2.3. Branching, tagging, promotion trên 1 cluster

| Sự kiện | GHA | Jenkins | Đích | Tag image |
| :--- | :--- | :--- | :--- | :--- |
| PR vào `main` | Fast gate đã vá | Không deploy. Có thể chạy dry-run build nếu muốn, **không push** | Không đụng cluster | Không push |
| Push / merge `main` | Chạy theo path | Full CI rút gọn + build + Trivy + SBOM + **push** `:short-sha` | Chưa deploy | `<short-sha>` |
| Approval trên Jenkins | — | Deploy VM nếu cần + GKE đúng thứ tự + smoke | **Cùng cluster Cloud-C** | Deploy bằng **digest** `sha256:...` |
| Smoke fail | — | Auto-rollback revision trước | Cùng cluster | Giữ digest cũ |
| Tag `v*.*.*` | — | **Không rebuild.** Retag digest đã verify thành `vX.Y.Z` → approval → deploy | Cùng cluster | `vX.Y.Z` trỏ cùng digest |
| Nightly 02:00 ICT | — | 315 unit + coverage + hypothesis; mutmut nếu đủ thời gian; Trivy re-scan nếu cluster sống | Report only | — |

Không dùng tag mutable `staging-latest` hay `prod-latest`. Không rebuild khi promote tag.

### 2.4. Host Jenkins đã chốt

| Hạng mục | Giá trị chốt |
| :--- | :--- |
| Vị trí | VM riêng trong `quant-edai-vpc`, cùng region `asia-southeast1` |
| Machine | **`e2-standard-4`**, Ubuntu 22.04, `linux/amd64` |
| Disk | **100 GB** `pd-balanced` (tối thiểu 80 GB) cho Docker layer + Buildx cache retrieval |
| IP | Static external IP cho GitHub webhook + GKE authorized network; SSH/Ansible đi **private IP** tới Data VM |
| Identity | Gắn `quant-jenkins-cd-sa` vào VM, **không** tải JSON key |
| Snapshot | Policy snapshot **riêng** cho đĩa Jenkins, giữ 7 ngày. Không dùng snapshot của Data VM |
| Tiết kiệm & Teardown | Tắt VM khi không demo; bật lại rồi scan Multibranch một lần nếu có commit lúc VM tắt. Jenkins nằm ở state `environments/cicd`. Kết thúc phiên: `enable_gke=false` + stop Data VM. `make iac-destroy` fail nếu Jenkins VM còn sống |
| Controller / Agent | Cùng VM được chấp nhận cho coursework: Controller `numExecutors: 0`, Agent label `quant-amd64` chạy job. Tách 2 VM nếu sau này chạy 24/7 |

Local Docker + Smee chỉ dùng để thử `Jenkinsfile` trên laptop, không phải môi trường CD.

---

## 3. Chuẩn Bị & Setup

### Bước 0 — Làm sạch repo (bắt buộc)

1. Xóa `=`, `CACHED`, `resolve`, `transferring`, `.ansible-tmp-check/`. Thêm các tên này vào `.gitignore`.
2. Bổ sung `.dockerignore`: `.env*`, `infra/ansible/group_vars/vault.yml`, `infra/terraform/`, `infra/iac/00-env.sh`, `data/`, `mlruns/`, `*.db`, `*.db-*`, `mutants/`, `rubic/`, `docs/`, `scratch/`, `evidence/`.
3. `bash scripts/security/scan_secrets.sh --staged` phải `0 leaks`.
4. Commit & push toàn bộ source Chặng 3–5 đang pending lên `origin/main`.
5. Sửa Helm `infra/helm/mcp-features/values.yaml` (bỏ `tag: "latest"`) **và** `templates/deployment.yaml` hỗ trợ `image.digest` (`@sha256:...`) để cả 5 cloud services đều deploy bằng digest bất biến.
6. Căn `make test-coverage` với 3 module trong `pyproject.toml`.
7. Thêm fallback env + bỏ phụ thuộc cứng `vault.yml` / `terraform output` cho:
   - `deploy-stack-c-gke.sh`
   - `deploy-vault-gke.sh` (chỉ dùng ở bootstrap)
   - `deploy-rag-backend-gke.sh`
   - `deploy-observability-gke.sh`
8. Đưa Vault `serviceAccountName` + annotations vào manifest Feature API / AgentGateway / Chatbot UI.
9. Thêm Kustomize `infra/k8s/gke/kustomize/base` render được với image digest, đồng thời dùng **`configMapGenerator`** cho `agentgateway-config` (tạo ConfigMap bất biến kèm hash suffix để rollback hoàn tác được cả ConfigMap lẫn Deployment). Chưa cần overlay staging/prod namespace.
10. Thêm `HEALTHCHECK` vào `Dockerfile.kserve`.
11. Viết `infra/iac/verify-k8s-smoke.sh` chạy bằng pod trong cluster, không dùng port-forward cố định.
12. Cập nhật Ansible & VM cho Jenkins nội VPC:
    - `infra/ansible/roles/common_hardening/tasks/main.yml`: hỗ trợ danh sách `quant_allowed_cidrs` (gồm `quant_admin_cidr` và `<JENKINS_INTERNAL_IP>/32`) cho UFW port `22` và `8000`. **Sửa luôn điều kiện `when`:** task phải chạy khi thiếu bất kỳ CIDR nào trong danh sách, không chỉ khi thiếu admin CIDR. Không xóa rule Admin khi Jenkins chạy `site.yml`.
    - `infra/ansible/scripts/render-gcp-inventory.sh`: thêm `ANSIBLE_USE_INTERNAL_IP=1` để xuất `ansible_host: networkInterfaces[0].networkIP`. Jenkins gọi script với `ANSIBLE_GCP_AUTH_KIND=application` và `SSH_KEY_PATH` trỏ private key Jenkins, không dùng JSON key và không dùng `~/.ssh/id_ed25519`.
    - `infra/terraform/modules/compute_vm/main.tf`: hỗ trợ danh sách SSH public keys (`ssh_pub_key_paths` — Admin key + Jenkins key).
    - `playbooks/site.yml` & `group_vars/all.yml`: nếu đã truyền đủ 4 biến `vault_*` qua `-e @<file>`, không nạp `vault.yml`; ưu tiên `quant_feature_api_digest` (`feature-api@sha256:...`) khi được truyền từ Jenkins, fallback về `:{{ quant_feature_api_tag }}` khi chạy tay `make iac-deploy`. Jenkins xóa `vault.yml` khỏi workspace trước khi chạy playbook.
13. Sửa `infra/iac/refresh-admin-cidr.sh`: khi ghi `terraform.tfvars` và khi `--sync-cloud`, chỉ cập nhật `admin_cidr`. Giữ nguyên `jenkins_cidr` / phần tử Jenkins trong `authorized_cidrs`. Không apply `-target=module.gke` theo cách làm mất IP Jenkins.
14. Sửa `make iac-destroy` trong `make/10_iac.mk`: trước `terraform destroy`, kiểm tra Jenkins VM (`quant-jenkins` hoặc output của `environments/cicd`). Nếu VM còn tồn tại thì fail và in lệnh stop Data VM + `enable_gke=false`. Cập nhật câu tương ứng trong `docs/LLM_SERVING_RUNBOOK.md`.
15. `deploy-stack-c-gke.sh`: lấy `MCP_API_KEY` từ Secret Manager hoặc secret đang chạy; **cấm** sinh key mới trên CD lặp lại. Tách cài `aregistry` ra bootstrap; CD app không truyền `config.jwtPrivateKey` lần hai.
16. Kustomize AgentGateway: `configMapGenerator` và volume `config-vol` cùng trỏ ConfigMap sinh ra (tên có hash). `kubectl kustomize` phải thấy Deployment mount đúng tên đó.

Không tạo nhánh `develop` trong phạm vi coursework đã chốt.

### Bước 1 — GCP IAM, mạng, secret

Tạo SA `quant-jenkins-cd-sa` với quyền tối thiểu (tránh bẫy cộng dồn IAM):

- `roles/artifactregistry.writer` trên repo `quant-edai`
- **`roles/container.clusterViewer`** ở tầng GCP IAM *(không dùng `roles/container.developer` vì quyền GCP IAM cộng dồn với K8s RBAC sẽ mở quyền ghi toàn cluster gồm cả `vault` và `kube-system`)* + cấp **Kubernetes `Role` / `RoleBinding`**:
  - Ghi: `kserve-inference`, `quant-system`, `observability`, `agentregistry` (Agent CR của kagent nằm trong `quant-system`, không cần quyền ghi namespace `kagent` cho CD app).
  - Đọc Service: `ingress-nginx` (lấy IP Load Balancer).
  - Không ghi `vault`, `kube-system`, `kagent` trên đường CD lặp lại. Bootstrap Helm kagent/ingress dùng job thủ công với quyền rộng hơn, rồi thu hồi.
- `roles/compute.viewer` để Ansible inventory
- **`roles/secretmanager.secretAccessor`** trên GCP Secret Manager (nguồn chuẩn duy nhất cho toàn bộ 10 app/infra secrets)
- Quyền GCS state (`roles/storage.objectAdmin` trên bucket state + prefix `releases/` lưu con trỏ `last-good-release.json`) chỉ cho pipeline CD / `Jenkinsfile.infra`

Gắn `quant-jenkins-cd-sa` vào Jenkins VM. Không tạo JSON key.

**Phân quyền tách biệt cho `Jenkinsfile.infra` (GCP Service Account Impersonation — zero JSON key):**
- Không nâng quyền quản trị hạ tầng trực tiếp cho `quant-jenkins-cd-sa` (tránh phá vỡ Least-Privilege của App CD).
- Tạo riêng **`quant-terraform-infra-sa`** có quyền hạ tầng cần cho Terraform (`compute.admin`, `container.admin`, `storage.admin`, `artifactregistry.admin`, `iam.serviceAccountUser` trong phạm vi project).
- Cấp quyền `roles/iam.serviceAccountTokenCreator` cho `quant-jenkins-cd-sa` **chỉ trên** `quant-terraform-infra-sa`.
- Chỉ riêng `Jenkinsfile.infra` (khóa RBAC `admin` + Manual Approval) mới bật `GOOGLE_IMPERSONATE_SERVICE_ACCOUNT=quant-terraform-infra-sa@<PROJECT_ID>.iam.gserviceaccount.com` để mượn short-lived token (1 giờ, có audit log riêng trên Cloud Audit Logs).

**Mạng — làm đúng với cluster public & Data VM UFW hiện tại:**

1. **Thứ tự apply:** `environments/prod` trước (tạo VPC, subnet, Data VM, GKE). Sau đó `environments/cicd` (module `jenkins_vm`, GCS state prefix `quant-edai/cicd`, `data` source tới `quant-edai-vpc`). Jenkins VM: `e2-standard-4`, disk 100 GB, static IP, tag `quant-jenkins-server`, snapshot riêng. Nếu apply `cicd` khi VPC chưa có thì fail.
2. GKE `master_authorized_networks_config`: danh sách `authorized_cidrs` = `admin_cidr` + `<JENKINS_PUBLIC_IP>/32`. Validation không cho `0.0.0.0/0` và không cho danh sách rỗng.
3. Firewall SSH `:22` & Feature API `:8000`: rule `source_tags = ["quant-jenkins-server"]` tới Data VM. Host UFW mở `<JENKINS_INTERNAL_IP>/32` song song với `quant_admin_cidr`. Jenkins Ansible dùng `ANSIBLE_USE_INTERNAL_IP=1`.
4. **Tách bề mặt Jenkins Webhook và Admin UI (Caddy, NGINX hoặc Cloudflare Tunnel):**
   - Mặc định từ chối mọi path.
   - Chỉ `/github-webhook/` nhận HTTPS 443 và **bắt buộc HMAC-SHA256** bằng secret `github-webhook-secret`. Request sai chữ ký bị 401, không vào Jenkins.
   - UI (`/`, `/login`, `/manage`, `/script`) chỉ cho `admin_cidr` (hoặc IAP/VPN). Không mở `8080` ra internet.
5. SSH key Ansible riêng cho Jenkins; public key vào metadata Data VM cùng Admin key; private key trong Jenkins Credentials.
6. **Cấm** pipeline Jenkins gọi `refresh-admin-cidr.sh` và `ensure-ssh-ufw.sh`. Máy admin vẫn chạy `refresh-admin-cidr.sh` sau khi script đã giữ CIDR Jenkins.
7. `make iac-destroy` chặn destroy khi Jenkins VM còn sống. Teardown phiên demo: `enable_gke=false` + stop Data VM.

**Single Source of Truth cho Secrets:** Lưu 10 runtime secrets vào **GCP Secret Manager**. Jenkins đọc bằng Attached SA (`gcloud secrets versions access`). Không copy `vault.yml` vào workspace. `backend.tf` và `terraform.tfvars` chỉ tồn tại tạm lúc chạy `Jenkinsfile.infra`, rồi xóa.

**Khởi tạo Secret Manager (một lần, trước CD):**

1. Đọc `infra/ansible/group_vars/vault.yml` trên máy admin (9 khóa trong `vault.yml.example`).
2. Tạo version đầu cho 9 secret tương ứng. `quant-mcp-api-key` lấy từ secret `quant-mcp-secrets` đang chạy, hoặc tạo một lần nếu cluster chưa có MCP. CD sau này chỉ đọc, không sinh lại.
3. `aregistry` JWT chỉ ghi lúc bootstrap Helm, không đưa vào 10 secret app và không truyền lại ở mỗi lần upgrade.
4. Ánh xạ khi chạy Ansible: ghi 4 biến (`vault_postgres_password`, `vault_clickhouse_password`, `vault_redis_password`, `vault_feature_api_key`) từ Secret Manager ra file tạm `chmod 600` (có `trap 'rm -f ...' EXIT`) rồi truyền `-e @<temp-vars-file>` (không truyền plaintext secret trực tiếp qua CLI `-e key=value` để tránh lộ trong `ps aux` / `/proc`).

### Bước 2 — Cài Jenkins

- Controller + Agent trên VM đã chốt.
- JCasC: `infra/jenkins/casc.yaml`, plugin pin trong `infra/jenkins/plugins.txt`.
- Agent image/tool: JDK 21, Python 3.11, Docker Buildx, gcloud + `gke-gcloud-auth-plugin`, kubectl 1.31.x, Helm 3.16+, Terraform 1.9.8, ansible-core `>=2.16,<2.19`, Trivy, Gitleaks, kubeconform, shellcheck, hadolint.
- HTTPS bằng Caddy hoặc NGINX + Let’s Encrypt, hoặc Cloudflare Tunnel.
- Build **tuần tự** 5 image trên 1 agent; không song song `quant-retrieval` với pytest RAG/torch.
- Buildx cache đặt trên disk 100 GB, ví dụ `/var/cache/quant-edai/buildx`.

Hardening tối thiểu: tắt signup, RBAC `admin` / `developer` / `release-approver`, CSRF, Agent-to-Controller Access Control, `numExecutors: 0` trên controller, snapshot `JENKINS_HOME`.

Repo làm một mình: branch protection **không bắt buộc 1 approval người khác**. Vẫn bật required status checks, cấm force push, cấm xóa `main`.

### Bước 3 — GitHub App + Multibranch

Giữ nguyên hướng GitHub App trong bản plan trước: Checks, short-lived token, cài vào đúng 1 repo. Multibranch `quant-edai-app-cicd`, không poll mỗi phút.

GHA required checks sau khi vá:

- `ci-iac`
- `ci-mcp-agent` (gồm Trivy CRITICAL)
- `ci-rag-pipeline`
- `ci-stream-features`
- `ci-coordinator`

Jenkins check bắt buộc trên `main` trước khi được bấm deploy: build + Trivy + SBOM thành công.

### Bước 4 — Credentials Jenkins (Gọn nhẹ nhờ GCP Secret Manager)

Nhờ dùng **Attached SA + GCP Secret Manager** cho 10 app/infra secrets (gồm `postgres`, `clickhouse`, `admin_ui_api_key`, `session_key`), Jenkins Credentials lưu các mục điều khiển sau:

| ID | Loại | Dùng cho |
| :--- | :--- | :--- |
| `github-app-quant-edai` | GitHub App | Checkout + Checks |
| `github-webhook-secret` | Secret text | HMAC webhook `/github-webhook/` |
| `gcp-project-id` | Secret text | gcloud / GAR / GKE / Secret Manager |
| `jenkins-ansible-ssh-key` | SSH key | Ansible Data VM qua internal IP |
| `slack-webhook-url` | Secret text, tùy chọn | Thông báo trạng thái CI/CD & yêu cầu duyệt |

*(Ghi chú: Nếu tạm thời chưa bật GCP Secret Manager ở giai đoạn thử nghiệm, phải khai báo **đủ cả 10** runtime secrets trong Jenkins Credentials gồm: `quant-postgres-password`, `quant-clickhouse-password`, `quant-redis-password`, `quant-feature-api-key`, `quant-openai-api-key`, `quant-gateway-api-key`, `quant-admin-ui-api-key`, `quant-session-key`, `quant-mcp-api-key`, `quant-ingress-basic-auth` — tuyệt đối không bỏ sót `postgres`/`clickhouse` vì Ansible `quant_stack_deploy` sẽ assert fail, và không bỏ sót `admin_ui_api_key`/`session_key` cho `agentgateway-secrets`.)*

Không lưu JSON SA nếu VM đã gắn attached SA.

---

## 4. Blueprint Pipeline

### 4.1. Ba pipeline

1. **`Jenkinsfile`** — CI còn lại + build/push + approval + CD app trên `main`/tag.
2. **`Jenkinsfile.infra`** — `terraform plan` → approval (RBAC `admin`) → `apply`, chạy bằng **SA Impersonation** (`GOOGLE_IMPERSONATE_SERVICE_ACCOUNT=quant-terraform-infra-sa@...`). Không chạy `destroy` trừ tham số xác nhận kép. Không gọi `refresh-admin-cidr.sh`.
3. **`Jenkinsfile.nightly`** — test sâu + báo cáo. Nếu `enable_gke=false` hoặc cluster không tới được thì skip phần Trivy/runtime, vẫn chạy unit local trên agent.

### 4.2. Stages `Jenkinsfile`

#### Stage 1 — Checkout & change detection

- `IMAGE_TAG=$(git rev-parse --short=7 HEAD)`
- Đổi path theo **COPY thật**:

| Cờ | Path kích hoạt rebuild |
| :--- | :--- |
| `CHANGED_SERVING` | `src/**`, `configs/feast/**`, `infra/docker/Dockerfile.serving` |
| `CHANGED_DASHBOARD` | `src/quant_edai/observability/**`, `src/quant_edai/serving/dashboard/**`, `Dockerfile.dashboard` |
| `CHANGED_MCP` | `mcp_server/**`, `research_agent/**`, `observability/**`, `Dockerfile.mcp`, `infra/helm/mcp-features/**` |
| `CHANGED_RETRIEVAL` | `rag/**`, `research_agent/**`, `Dockerfile.retrieval` |
| `CHANGED_INFERENCE` | `src/**`, `models/**`, `pyproject.toml`, `Dockerfile.kserve` |
| `CHANGED_STACK_C_CONFIG` | `configs/llm/**`, `infra/k8s/gke/**` |
| `CHANGED_OBS` | `infra/k8s/gke/observability/**` |

- **Nhánh `main` hoặc đổi `pyproject.toml`:** build cả 5 image cloud (tuần tự) và push `:<short-sha>`.
- **Nhánh Git Tag `v*.*.*` (Release):** **không rebuild image** (giữ nguyên nguyên tắc *Build Once, Deploy Many*). Stage 4 bỏ qua bước Docker build, chỉ xác minh digest đã được build & scan từ commit tương ứng rồi retag server-side sang `:vX.Y.Z`.
- Không build Flink/Generator trong CD cloud.

#### Stage 2 — Static / security / manifest *(song song, nhẹ)*

1. Gitleaks fail nếu leak.
2. `ruff check src/ tests/`
3. AST cả 8 DAG.
4. `helm lint infra/helm/mcp-features`
5. `kubeconform -strict -ignore-missing-schemas` trên `infra/k8s/gke/` (bỏ CRD kagent nếu chưa có schema).
6. `agentgateway:v1.7.0 --validate-only` với config Stack C.
7. `hadolint` 5 Dockerfile cloud; `shellcheck infra/iac/*.sh`; `bash -n`.

#### Stage 3 — Test gate trên Jenkins (`main`)

GHA đã chạy PR. Trên `main`, Jenkins vẫn chạy tối thiểu:

1. `pytest tests/unit --junitxml=reports/junit-unit.xml` — đủ 315 tests, gồm RAG.
2. `make test-coverage` — fail nếu `< 90%`.
3. MCP 3 tools contract.
4. `pytest tests/unit/test_idempotency.py`

Không chạy integration/live/Locust trong pipeline deploy. Để nightly hoặc job thủ công.

Cache HuggingFace `BAAI/bge-small-en-v1.5` trên disk agent.

#### Stage 4 — Build tuần tự, Trivy, SBOM, Push (trên `main`) / Retag-Only (trên Tag `v*.*.*`)

- **Khi chạy trên nhánh `main` (hoặc PR dry-run):** với mỗi image cần build:
  1. `docker buildx build --platform linux/amd64 --load`
  2. `trivy image --severity CRITICAL --ignore-unfixed --exit-code 1`
  3. Xuất HTML HIGH/MEDIUM, không chặn
  4. SBOM CycloneDX
  5. Push `:IMAGE_TAG` **chỉ trên `main`** (PR không push GAR)
  6. Ghi digest `sha256:...` vào artifact `release-manifest.json`
- **Khi chạy trên Release Tag `v*.*.*` (Build Once, Retag-Only):**
  1. **Bỏ qua hoàn toàn bước Docker build.**
  2. Lấy digest `sha256:...` đã verified của commit tương ứng trên GAR (từ `release-manifest.json` hoặc `gcloud artifacts docker images describe <AR_REPO>/<svc>:<short-sha>`). Nếu commit chưa từng được build/verify trên `main` thì **fail ngay**.
  3. Retag server-side trong ~1 giây (không pull/push lại layer):
     `gcloud artifacts docker tags add <AR_REPO>/<svc>@<digest> <AR_REPO>/<svc>:<TAG_NAME>`
  4. Đi thẳng sang Stage 5 Approval → Deploy bằng đúng digest đó.

CVE CRITICAL có bản vá thì fail. Nếu phải waive, ghi file `infra/jenkins/trivy-waivers.txt` có hạn dùng, không tắt gate toàn cục.

#### Stage 5 — Approval rồi deploy đúng thứ tự runbook

`lock(resource: 'quant-edai-cloudc-deploy')`.

**Approval trước khi đụng cluster đang demo:**

- `input` ngoài block `agent`
- `submitter: "release-approver,admin"`
- timeout 30 phút
- Thông báo commit, digest, Trivy, kết quả test

**Điều kiện tiên quyết:** Data VM đang chạy, Redis healthy, GKE Cloud-C đã bootstrap Vault/Qdrant lần đầu. Nếu cluster trống, job fail với thông báo chạy bootstrap, không tự init Vault.

**Thứ tự CD ứng dụng (không bootstrap lại Vault/kagent/ingress trừ khi thiếu):**

1. Preflight: `gcloud container clusters get-credentials`; kiểm tra node Cloud-C non-spot; kiểm tra Redis VM `:6379` từ trong VPC.
2. Nếu `CHANGED_SERVING` hoặc image Feature API mới: render inventory với `ANSIBLE_USE_INTERNAL_IP=1`, `ANSIBLE_GCP_AUTH_KIND=application`, `SSH_KEY_PATH` = Jenkins key. Xóa `vault.yml` nếu có trên workspace. Đọc `admin_cidr` hiện hành từ Terraform state (`terraform output -raw admin_cidr` hoặc firewall rule `quant-edai-allow-ssh`, không hardcode) để ghép `quant_allowed_cidrs` (Admin + Jenkins internal IP). Ghi 4 secret (`vault_postgres_password`, `vault_clickhouse_password`, `vault_redis_password`, `vault_feature_api_key`) từ Secret Manager ra file tạm `chmod 600` (`trap` xóa sau khi chạy) rồi gọi `site.yml` với `-e @<temp-vars-file>`, `-e quant_feature_api_digest=<sha256:...>` (đồng nhất deploy bằng digest cả VM lẫn GKE), `-e quant_feature_api_tag=<IMAGE_TAG>`, rồi `healthcheck.yml`. Không gọi `refresh-admin-cidr.sh` hay `ensure-ssh-ufw.sh`.
3. Deploy `quant-feature-fetch-api` bằng digest; `rollout status`. Secret Redis/API key lấy từ GCP Secret Manager, không từ `vault.yml`.
4. Nếu retrieval image hoặc RAG manifest đổi: đảm bảo Qdrant Ready; chạy lại seed job **idempotent** với digest retrieval mới; đợi `points_count == 733`.
5. Deploy `quant-retrieval` digest; đợi `/v1/retrieval/ready`.
6. Deploy `quant-inference` digest; đợi `/v2/health/ready`.
7. `helm upgrade --install mcp-features --atomic --set image.repository=<repo> --set image.digest=<sha256:...>` (sau khi đã vá template `deployment.yaml` ở Phase 0 hỗ trợ `@sha256:...`, không dùng `latest`).
8. Apply AgentGateway Stack C bằng `kubectl apply -k` (ConfigMap hash và volume `config-vol` cùng tên) + Chatbot UI; giữ Vault annotations đã nằm trong manifest. Không chạy lại bước Helm `aregistry` có `--set config.jwtPrivateKey`.
9. Apply kagent agents + HPA nếu config đổi; đợi 3 deployment Ready.
10. Apply NetworkPolicy.
11. Nếu observability/ingress đổi hoặc smoke cần HTTPS: chạy bước observability đã fallback env; lấy LB IP từ Service, không hardcode.
12. aregistry publish: dùng `kubectl exec` hoặc pod tạm, không `port-forward 12121`, và không xoay JWT.

Bootstrap lần đầu (Vault init, cài kagent/aregistry/ingress-nginx, seed GCS gold) nằm ở job thủ công / `Jenkinsfile.infra`, không nằm trong mỗi lần merge app.

#### Stage 6 — Smoke in-cluster

Chạy `infra/iac/verify-k8s-smoke.sh` bằng pod tạm có label được NetworkPolicy cho phép (MCP chỉ nhận ingress từ AgentGateway; inference chỉ nhận MCP; smoke gọi service đúng hướng đó, không giả định mọi pod đều gọi được mọi cổng):

1. Feature API: ready 200; không key → 401; có key + `AAPL` → 200.
2. Chatbot UI: `/_stcore/health` 200; pod không có `OPENAI_API_KEY`.
3. AgentGateway: không Bearer → 401; có Bearer → 200.
4. MCP: không key → 401; có key → đủ 3 tools.
5. Retrieval ready 200 và Qdrant `points_count == 733`.
6. Inference `/v2/health/ready` 200.
7. VM Feature API 401/200 nếu Stage 5 có đụng Ansible.
8. Ingress HTTPS 401/200 nếu Ingress đang bật.

Fail bất kỳ bước nào → Stage 8 rollback.

#### Stage 7 — Ghi nhận release & cập nhật con trỏ nguyên tử (Atomic Pointer)

- Lưu artifact trên Jenkins: Git SHA, digest từng image, approver, thời gian, kết quả smoke (`release-manifest.json`). Không rebuild.
- **Chỉ sau khi Stage 6 Smoke PASS — cập nhật 2 bước theo mô hình Atomic Pointer (tránh lệch bản giữa JSON và YAML):**
  1. Upload bất biến bản manifest Kustomize đã render theo SHA: **`gs://<tf-state-bucket>/releases/<git-sha>/manifests.yaml`** (kèm tính `sha256sum`).
  2. Sau khi bước 1 thành công hoàn toàn, mới ghi đè **duy nhất 1 object con trỏ nguyên tử** **`gs://<tf-state-bucket>/releases/last-good-release.json`** (bucket bật versioning) chứa: Git SHA, digest 5 image (dùng chung cho cả GKE lẫn Ansible VM), `manifests_uri: "gs://.../releases/<git-sha>/manifests.yaml"`, `manifests_sha256`, tên ConfigMap AgentGateway đã render, và Helm revision `mcp-features`.

#### Stage 8 — Rollback & cleanup

Khi fail sau lúc đã đổi cluster, đọc con trỏ nguyên tử `gs://<tf-state-bucket>/releases/last-good-release.json`, tải đúng `manifests_uri` (verify khớp `manifests_sha256`) và **apply lại bản tốt gần nhất** (không render lại Kustomize từ workspace đang ở commit lỗi và không dùng `kubectl rollout undo` làm nguồn chính):

- GKE: `kubectl apply -f <downloaded-manifests.yaml>` (hoàn tác trọn vẹn digest cũ cho Feature API, Chatbot UI, Retrieval, Inference **và** cả ConfigMap hash + Deployment `Recreate` của AgentGateway). `helm upgrade --install mcp-features` với digest cũ (hoặc `helm rollback` đúng revision ghi trong `last-good-release.json`).
- Qdrant seed: job idempotent; trả image retrieval về digest cũ, không xóa collection nếu `points_count` vẫn là 733.
- Ansible VM: nếu bước này đã đổi VM, chạy lại `site.yml` (dùng file tạm `-e @<temp-vars-file>` và `admin_cidr` hiện hành) với `quant_feature_api_digest` (`@sha256:...`) trong `last-good-release.json`, rồi `healthcheck.yml`.
- Đợi Ready; lấy `kubectl logs --tail=50 --previous` khi có.
- `cleanWs()` luôn chạy.
- Cập nhật GitHub status.

Lần deploy đầu tiên chưa có `last-good-release.json`: rollback dừng ở mức fail rõ ràng, không giả vờ undo thành công.

### 4.3. File cần tạo / sửa khi sang pha code

| Thao tác | Đường dẫn | Mục đích |
| :---: | :--- | :--- |
| Tạo | `Jenkinsfile`, `Jenkinsfile.infra`, `Jenkinsfile.nightly` | 3 pipeline |
| Tạo | `infra/jenkins/*` | Compose lab, agent, JCasC, plugins |
| Tạo | `infra/terraform/modules/jenkins_vm/`, `infra/terraform/environments/cicd/` | VM Jenkins, disk 100 GB, static IP, snapshot riêng, tách state khỏi `environments/prod` |
| Sửa | `infra/terraform/modules/gke/` | `authorized_cidrs` gồm admin + Jenkins |
| Sửa | `infra/terraform/modules/network/` | SSH/8000 từ tag Jenkins nội VPC |
| Sửa | `infra/terraform/modules/compute_vm/` | Hỗ trợ danh sách SSH public keys (Admin + Jenkins) |
| Sửa | `infra/ansible/roles/common_hardening/`, `playbooks/site.yml`, `group_vars/all.yml`, `scripts/render-gcp-inventory.sh` | UFW theo danh sách CIDR và điều kiện `when` đủ CIDR; bỏ qua `vault.yml` khi đã có `-e @<file>`; hỗ trợ `quant_feature_api_digest` (`@sha256:...`); inventory internal IP + ADC + SSH key Jenkins |
| Tạo | `infra/k8s/gke/kustomize/base/` | Image digest; ConfigMap AgentGateway có hash và volume mount cùng tên |
| Tạo | `infra/iac/verify-k8s-smoke.sh` | Smoke in-cluster |
| Sửa | `.dockerignore`, `.gitignore` | Chặn secret, data, file rác |
| Sửa | 4 script deploy còn phụ thuộc local | Fallback env |
| Sửa | Manifest app + Vault annotations | CD apply không mất injector |
| Sửa | `Dockerfile.kserve` | `HEALTHCHECK` |
| Sửa | `infra/helm/mcp-features/{values.yaml,templates/deployment.yaml}` | Bỏ `latest`, hỗ trợ `image.digest` (`@sha256:...`) |
| Sửa | `make/08_test.mk`, `make/10_iac.mk`, `infra/iac/refresh-admin-cidr.sh` | Coverage khớp 3 module; destroy bị chặn khi Jenkins còn sống; refresh admin giữ CIDR Jenkins |
| Sửa | 5 file `.github/workflows/*.yml` | Vá Hybrid PR gate (tách job riêng cho `retrieval` và `kserve` tránh tràn disk runner) |
| Sửa | `deploy-vault-gke.sh`, `deploy-stack-c-gke.sh` | Tách bootstrap Vault/aregistry; CD không sinh lại MCP key hoặc JWT |

---

## 5. Công Cụ CD Nâng Cao — Phase 4 Tùy Chọn

Phase 0–3 **không** phụ thuộc các công cụ này. Chúng vẫn hữu ích sau khi Jenkins Push CD đã chạy ổn.

| Công cụ | Việc giải quyết | Khi nào làm |
| :--- | :--- | :--- |
| **Kustomize** | Thay `sed`, pin digest | **Đã đưa vào Phase 0**, vì Jenkins Push CD cần manifest render được |
| **Argo CD** | Pull-based, self-heal, bỏ kubeconfig khỏi Jenkins | Phase 4, khi cluster chạy dài và chấp nhận thêm ~500 MiB RAM |
| **External Secrets Operator** | Vault/Secret Manager → K8s Secret declarative | Phase 4 |
| **Argo Rollouts** | Canary theo Prometheus | Phase 4; hiện AgentGateway đang Recreate + SQLite nên chưa gắn Rollouts vào Gateway |
| **Flux / Cloud Deploy / GHA+WIF** | Phương án thay Jenkins | Không chọn, vì đã chốt Jenkins |
| **Atlantis** | Plan Terraform trên PR | Tùy chọn, không bắt buộc |

Không dùng 2 namespace staging/prod trên cùng Cloud-C. Khi cần production thật: cluster hoặc project riêng, lúc đó mới làm overlay Kustomize `prod`.

---

## 6. Checklist Production Tối Thiểu & Lộ Trình

### 6.1. Checklist

| Nhóm | Chuẩn tối thiểu | Hiện tại | Mục tiêu Phase 0–3 |
| :--- | :--- | :--- | :--- |
| **Artifact** | Build once, tag SHA, deploy 100% digest, cấm `:latest` | Makefile dùng SHA; Helm values còn `latest`; CD chưa pin digest | Push SHA trên `main`; CD dùng **100% digest** (cả GKE lẫn Data VM); tag `v*.*.*` chỉ retag server-side, không rebuild |
| **Security gate** | Gitleaks + Trivy CRITICAL fail + non-root + SA tối thiểu | Gitleaks/non-root đạt; Trivy GHA không chặn; chưa scan retrieval/kserve | GHA và Jenkins đều chặn CRITICAL có bản vá; SBOM |
| **Secret** | Không plaintext trong Git/Jenkinsfile/log; Single Source of Truth | Vault có; script CD còn đọc file local | GCP Secret Manager (đủ 10 secrets) qua Attached SA; script fallback env |
| **Test** | Unit + coverage >=90% + contract + manifest validate | GHA chạy một phần | GHA vá PR (tách job `retrieval`/`kserve`); Jenkins chạy đủ 315 unit + `make test-coverage` trên `main` |
| **Deploy safety** | Approval trước khi đụng môi trường demo; lock; probes | Probes có; Helm atomic chỉ MCP; deploy tay | Approval RBAC → deploy 1 cluster → smoke → rollback |
| **Rollback** | Tự động khi smoke fail, con trỏ nguyên tử không lệch bản | Thủ công | Atomic Pointer: `releases/<sha>/manifests.yaml` + con trỏ `last-good-release.json` (`manifests_uri` + `manifests_sha256`); hoàn tác cả GKE, AgentGateway ConfigMap & Ansible VM digest |
| **Network & IAM** | Không `0.0.0.0/0`; tách Webhook & Jenkins UI; tách SA App CD vs Infra | Khóa admin `/32`; UFW 1 CIDR | App CD dùng `roles/container.clusterViewer` + K8s RBAC per-namespace; `Jenkinsfile.infra` dùng **SA Impersonation** (`quant-terraform-infra-sa`); Proxy chỉ mở `/github-webhook/` (HMAC) & khóa UI theo `admin_cidr`; UFW + Inventory internal IP; tách state `environments/cicd` |
| **HA app** | Coordinator đã `replicas>=2` | Phần lớn `replicas: 1`, không PDB | Coursework giữ nguyên replica hiện tại, **ghi rõ caveat**. Production thật mới nâng replicas + PDB + deletion_protection |
| **Vault** | Không init lại mỗi lần CD | Standalone, 1 key share, TLS tắt, init 1 lần | Bootstrap tách khỏi CD; coursework chấp nhận Vault hiện tại; production thật mới KMS unseal |
| **Audit** | Lưu SHA, digest, approver, smoke | Evidence tay | Jenkins artifact + GitHub status |

Coursework **không** tự nhận đã đạt HA production. Các mục replicas/PDB/deletion_protection/KMS được ghi là **production thật**, không chặn nghiệm thu Jenkins CD.

### 6.2. Lộ trình

| Phase | Việc | Done khi |
| :--- | :--- | :--- |
| **0. Repo + refactor CD tối thiểu** | Làm sạch Git, vá GHA, fallback script, Kustomize (ConfigMap hash + volume), Helm digest, smoke script có NetworkPolicy, coverage Makefile, Vault annotations, UFW `when`, inventory ADC/internal IP, multi SSH key, `refresh-admin-cidr` giữ Jenkins CIDR, chặn `iac-destroy`, MCP/JWT không sinh lại | `git status` sạch trên `main`; `kubectl kustomize` mount đúng ConfigMap hash; UFW task chạy khi thiếu Jenkins CIDR; refresh admin không xóa Jenkins khỏi `authorized_cidrs`; `make iac-destroy` fail khi Jenkins VM còn sống |
| **1. Jenkins VM + GitHub** | Terraform Jenkins VM, mạng, HTTPS, GitHub App, Multibranch, RBAC | PR kích hoạt GHA; merge `main` kích hoạt Jenkins; Checks trả về GitHub |
| **2. CI + build gate** | Jenkins Stage 1–4 | `main` push ra 5 image SHA; Trivy CRITICAL chặn; SBOM lưu artifact; PR không push GAR |
| **3. CD + smoke + rollback** | Approval → deploy đúng thứ tự runbook → smoke → rollback | Demo 1 lần deploy xanh và 1 lần cố ý fail readiness để rollback về digest trước |
| **4. Tùy chọn** | Argo CD / ESO / Rollouts | Chỉ làm sau Phase 3; không bắt buộc để đóng kế hoạch này |

### 6.3. Quyết định — đã đóng

Không còn mục mở. Mọi thay đổi sau này phải sửa bảng **Quyết Định Đã Chốt** ở đầu tài liệu trước khi code.

### 6.4. Việc cố ý chưa làm trong Phase 0–3

- Không dựng Jenkins trên laptop làm CD chính.
- Không tách namespace `quant-staging`.
- Không đưa Argo CD vào đường đi nghiệm thu.
- Không bật `deletion_protection` / `force_destroy=false` trên project coursework đang teardown theo phiên.
- Không nâng toàn bộ Deployment lên `replicas: 2` trên Cloud-C 16 GB.
- Không rebuild image khi gắn tag `vX.Y.Z`.
- Nếu GHA hết disk khi build `quant-retrieval`, cổng chặn image đó nằm ở Jenkins trên `main`, không chặn merge PR chỉ vì runner GitHub.
- Jenkins VM tắt thì webhook lúc merge bị lỡ; bật lại phải scan Multibranch trước khi coi pipeline đã chạy.
