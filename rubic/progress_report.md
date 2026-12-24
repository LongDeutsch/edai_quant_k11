# Báo Cáo Tiến Độ EDAI K11 (Rà Soát Thực Tế Từ Source Code & Evidence)

- **Nguồn chuẩn đối chiếu:** `rubic/plan_iac.md`, `docs/plan/RUBRIC_TRACKER.md` (mapping `EDAI K11.xlsx`), `rubic/curr_prob.md`.
- **Ngày rà soát:** 2026-12-21.
- **Nguyên tắc đánh giá:** Kiểm tra trực tiếp source, config, Makefile, evidence trên đĩa. Không cộng điểm rubric khi chỉ có code mà thiếu log/live proof. Phiên này **không** chạy lại GCP live (`gcloud`/`kubectl`); trạng thái cloud hiện tại chỉ suy ra từ file evidence và `terraform.tfvars` local.
- **Commit gần nhất:** `b1305b8` (2026-12-21) — *feat: add IaC GCP deployment, chatbot serving, and security hardening*. Working tree `main` sạch, khớp `origin/main`.

---

## 1. Tổng Quan Tiến Độ Nhanh

| Module | Trọng số | Hoàn thành vững (Code + Live Evidence) | Xong một phần (Còn giới hạn) | Chưa triển khai | Ước tính điểm thực tế hiện tại | So với 2026-12-13 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **EDAI-1 (`edai-1`)** | 50% (100đ) | ~79 / 100đ | ~21 / 100đ | 0 / 100đ | **~93 – 96 / 100đ** *(46.5% – 48.0%)* | Không đổi |
| **EDAI-2 (`edai-2`)** | 50% (100đ) | ~40 / 100đ | ~6 / 100đ | ~54 / 100đ | **~44 – 47 / 100đ** *(22.0% – 23.5%)* | **+2 – 3đ** |
| **TỔNG CỘNG** | **100%** | **~119 / 200đ** | **~27 / 200đ** | **~54 / 200đ** | **~68.5% – 71.5% / 100%** | **+1.0 – 1.5%** |

> **Tóm tắt ngắn gọn:**
> - **EDAI-1 giữ nguyên mức gần hoàn thiện (~93–96%).** Source Data Platform không đổi so với lần rà 2026-12-13. Phần còn thiếu vẫn là scale ≥100GB, ảnh ERD tool ngoài, ảnh Airflow sau login.
> - **EDAI-2 đã có thêm IaC thật:** Terraform 5 modules + Ansible 3 roles + Makefile `make/10_iac.mk`. Offline gate hôm nay PASS. Live evidence IaC trên đĩa vẫn là bản **2026-12-17**, trước Batch A/B, nên chỉ cộng chắc **+2đ IaC (M2-42/M2-43)** ở mức “đã có code + log live cũ + offline mới”.
> - **Batch A (hardening) và Batch B (Gateway + Chatbot + NGINX) đã viết xong trong source**, `make iac-check` ngày 2026-12-21 báo Batch A `15/15` và Batch B `20/20` offline. **Chưa có** `evidence/iac/` cho Batch B live (HTTPS `401/200/429`, 4 pod Ready, chat AAPL).
> - **Phần tồn đọng lớn nhất (~54đ, toàn bộ EDAI-2)** vẫn là Stack C: `kagent`, `aregistry`, MCP Helm `--atomic`, Agent 1/2/Coordinator, MCP/A2A Gateway, Warm-up, CI/CD, Observability, HashiCorp Vault, A/B LLM/Agent, và phần NGINX rubric còn lại (Grafana/Kibana/Jaeger/Registry UI).

---

## 2. Đối Chiếu `plan_iac.md` Với Source Hiện Tại

### 2.1. Giai đoạn 0–5 (IaC nền)

| Hạng mục plan | Trạng thái source | Evidence | Ghi chú |
| :--- | :--- | :--- | :--- |
| `.gitignore` chặn tfstate/tfvars/vault/inventory | **Xong** | `git check-ignore` xác nhận `terraform.tfvars`, `vault.yml`, `tfplan*` | `vault.yml` local đã mã hóa `$ANSIBLE_VAULT;1.1;AES256` |
| 5 Terraform modules + `environments/prod` | **Xong** | `infra/terraform/modules/{network,storage,artifact_registry,compute_vm,gke}` | Có `backend.tf.example`, `versions.tf`, validation `admin_cidr` |
| Ansible 3 roles + playbooks | **Xong** | `common_hardening`, `docker_install`, `quant_stack_deploy` | Dynamic inventory qua `render-gcp-inventory.sh` (plan ghi `generate-inventory.sh`; source dùng tên khác, chức năng tương đương) |
| `Dockerfile.serving` sạch mock | **Xong** | `infra/docker/Dockerfile.serving` | Image Feature API, non-root |
| `make/10_iac.mk` + cleanup script | **Xong** | Root `Makefile` include `10_iac.mk` | Có `tf-validate`, `ansible-lint`, `iac-check`, lifecycle apply/deploy/verify/destroy |
| Manifest GKE Feature API | **Xong** | `infra/k8s/gke/feature_fetch_api_gke.yaml` | `ClusterIP`, immutable tag, `FEATURE_API_KEY` qua Secret |
| `docs/IAC_GCP_ARCHITECTURE.md` | **Một phần** | File tồn tại | Mục 1–4 vẫn mô tả Spot VM / `objectAdmin` / disk 30GB; mục 7 đã thêm Batch B |
| Live VM + GKE Feature API | **Có evidence cũ** | `vm_live_verify.json`, `gke_live_verify.txt`, `ansible_idempotency_run.log` ngày **2026-12-17** | `/health` + `/v1/features/AAPL` 200; Ansible lần 2 `changed=0`; GKE pod `1/1`. **Chưa** có 401, redis.conf, Non-Spot |
| Offline hôm nay | **Xong** | `evidence/iac/phase5_offline_check.log` 2026-12-21 13:56 | `terraform validate` + Ansible syntax + Gitleaks staged + Batch A/B |
| `phase5_evidence_summary.json` | **Lệch** | Cùng timestamp 2026-12-21, `mode=OFFLINE` | `vm_live_verified=false`, `gke_live_verified=false` dù file live 12-17 vẫn còn trên đĩa |

### 2.2. Batch A — Hardening (A1–A6)

| ID | Yêu cầu plan | Source | Offline 2026-12-21 | Live sau hardening |
| :--- | :--- | :--- | :---: | :---: |
| **A1** | Cài `google-cloud-cli` idempotent trên Ubuntu 22.04 | **Xong** trong `common_hardening` | PASS | Chưa có log VM mới |
| **A2** | Khóa `:8000` về `admin_cidr` + `FEATURE_API_KEY` + miễn trừ `/health*` + caller 401/200 | **Xong** (`api_feature_fetch.py`, Terraform fallback, Ansible, Makefile, GKE YAML) | PASS | `vm_live_verify.json` 12-17 **không** có bước 401 |
| **A3** | Lakehouse versioning, `objectViewer`, `pd-balanced` 40GB, snapshot, `spot_vm=false` | **Xong** trong modules + `tfvars.example` | PASS | `terraform_state_list.txt` 12-17 vẫn ghi `lakehouse_admin` và chưa có snapshot attachment |
| **A4** | Xóa firewall `0-65535`, mở đúng cổng theo tag | **Xong** trong `modules/network/main.tf` | PASS | State list 12-17 vẫn còn `allow_internal_vpc` |
| **A5** | GKE `REGULAR`, `master_authorized_networks`, deletion protection var | **Xong** | PASS | `gke_live_verify.txt` 12-17 vẫn là node `quant-spot-pool` |
| **A6** | `redis.conf` 0600, urlencode, mem_limit, git SHA tag, SSH `accept-new` | **Xong** | PASS | Chưa có `docker inspect quant_redis` sau hardening |

**Kết luận Batch A:** code và offline gate đã đủ. Cần **apply lại Terraform + `make iac-deploy` lần 2 + `make iac-verify`** rồi thu evidence mới. Evidence 12-17 không dùng để chứng minh Batch A.

### 2.3. Batch B — Gateway + Chatbot UI + NGINX trên GKE

| Hạng mục plan | Source | Offline | Live |
| :--- | :--- | :---: | :---: |
| Tách `LLM_ROUTE_NAME` / `LLM_UPSTREAM_MODEL`, giữ local `qwen2.5:7b` | **Xong** (`config.yaml`, compose, `.env.agentgateway.example`) | PASS | Local Stack B evidence cũ vẫn còn trong `evidence/stack_b/` |
| `chatbot_app.py` độc lập, page 5 wrapper, không giữ `OPENAI_API_KEY` | **Xong** | PASS | Chưa có log GKE |
| `Dockerfile.dashboard` non-root, chỉ copy chatbot | **Xong** | PASS | Chưa có image push log Batch B |
| Manifest `agentgateway_gke.yaml`, `streamlit_ui_gke.yaml`, `ingress_chatbot_gke.yaml` | **Xong** | PASS | Chưa có `kubectl get pods -A` 4 pod |
| Scripts deploy đúng thứ tự + fail-fast Non-Spot/`min_nodes>=1` | **Xong** | PASS | `terraform.tfvars` local hiện `enable_gke=true`, `gke_spot_nodes=false`, `gke_min_nodes=1` — sẵn sàng Batch B, nhưng phiên này không xác nhận cluster đang chạy |
| Ingress TLS + Basic Auth + `limit-rps=30` + WebSocket 180s | **Xong** | PASS | Chưa có curl `401/429` hay screenshot HTTPS |
| `verify-batch-b.sh --live`, teardown Ingress trước destroy, cleanup LB | **Xong** | PASS | Chưa có evidence live |
| Unit test `tests/unit/test_chatbot_app.py` | **Xong** (7 test) | Có file | Phiên này không chạy lại pytest |

**Kết luận Batch B:** implementation trong repo đã khớp plan. Điểm rubric NGINX **chưa cộng verified** vì thiếu live proof. Chatbot UI cũng **không thay** kagent Agent UI / `aregistry` UI của Stack C.

### 2.4. Việc plan cố ý để sang Đợt C

Các mục sau **chưa có trong source**, đúng như `plan_iac.md` mục 8: MCP Server trên GKE, Qdrant, `kagent`, embedding, `cert-manager`, Observability. `mcp_server/server.py` mặc định `stdio` (có thêm `sse` cổng `8005`). `adapters.py` vẫn default `RETRIEVAL_SERVICE_URL=http://localhost:8000` và **không gửi** `X-API-Key` — sẽ gãy nếu gọi Feature API đã bật `FEATURE_API_KEY`.

---

## 3. Chi Tiết Tiến Độ EDAI-1 (`edai-1` — 100 điểm)

EDAI-1 không phải trọng tâm thay đổi từ 2026-12-13. Source và evidence phase 1–6 vẫn còn. Phiên này không chạy lại Spark/Flink/Airflow live.

| Nhóm | Đầu mục Rubric | Điểm | Trạng thái | Source & bằng chứng | Tồn đọng |
| :--- | :--- | :---: | :---: | :--- | :--- |
| **Fundamentals** | Docker & Docker Compose | 2.0 | **Xong** | `infra/docker-compose.yml`, secret qua `.env`, Gitleaks | — |
| **Fundamentals** | Optimize Dockerfile (multistage) | 3.0 | **Xong** | `Dockerfile.generator`, benchmark `3,181.66 MB → 709.66 MB` | — |
| **Data Generator (Offline)** | Skew, Schema Evolution, Duplicates, MinIO | 8.0 | **Một phần (gần xong)** | `data_generator.py`, `faults_injector.py` | Pilot scale, chưa ≥100GB |
| **Data Generator (Online)** | Late arrivals + streaming duplicates | 4.0 | **Xong** | `streaming_producer.py` | — |
| **Spark Jobs** | Baseline, Skew, Schema Evolution, Dedup, Airflow | 13.0 | **Một phần (gần xong)** | PySpark jobs + Airflow `spark_pool` | Benchmark skew còn tập nhỏ |
| **Flink Jobs** | Baseline, Watermark, RocksDB, windows | 10.0 | **Xong** | `pyflink_streaming_job.py`, live regression audit | — |
| **Storage Opt** | Iceberg `rewrite_data_files` | 3.0 | **Xong** | `iceberg_compaction.py`, metrics LIVE | — |
| **Storage Opt** | ClickHouse indexing | 3.0 | **Xong** | `schema_quant.sql` | — |
| **Orchestration** | Airflow DP1–DP3 | 12.0 | **Xong (lưu ý nhỏ)** | DAGs + GX reports | Ảnh Airflow nên chụp lại sau login |
| **Data Governance** | DataHub DP1–DP3 | 12.0 | **Xong** | `datahub_emitter.py`, lineage proof | — |
| **Schema Design** | Zones, SCD2, `feat_`, FK, naming | 10.0 | **Xong (lưu ý nhỏ)** | DDL + `scd2_builder.py` | Ảnh ERD tool ngoài nếu reviewer đòi |
| **Novel Ideas** | Backtester + Paper Trading | 20.0 | **Xong** | `backtester.py`, `paper_trading.py` | Sharpe âm là số liệu thật, không phải bug rubric |

---

## 4. Chi Tiết Tiến Độ EDAI-2 (`edai-2` — 100 điểm)

| Nhóm | Đầu mục Rubric | Điểm | Trạng thái | Source & bằng chứng | Tồn đọng |
| :--- | :--- | :---: | :---: | :--- | :--- |
| **LLM Platform & Gateway** | Deploy LLM + Custom model + AgentGateway + Benchmark | 7.0 | **Xong (local Stack B)** | Ollama `qwen2.5:7b-ctx8k` + `agentgateway:v1.7.0` | Batch B thêm route cloud `gpt-4o-mini` trên GKE nhưng **chưa live-verify**. Rubric local đã đủ; cloud là mở rộng vận hành |
| **Global Model Config** | Global `ModelConfig` qua AgentGateway | 2.0 | **Một phần** | `configs/llm/model_config.yaml` (`kagent.dev/v1alpha2`) | Validate offline; **chưa** `kubectl apply` cùng `kagent` |
| **Agent Registry** | Deploy `aregistry` + UI | 2.0 | **Chưa làm** | — | Chưa Helm `agentregistry` |
| **RAG Pipeline** | Airflow RAG + DataHub | 4.0 | **Xong** | `dag_rag_10k_gold.py`, Qdrant, DataHub RAG | — |
| **Feature Store** | Materialize + streaming push | 4.0 | **Xong** | Feast Redis + Kafka consumer | Cloud path GCS → Redis đã có trong Ansible, live Batch A chưa refresh |
| **ML Pipelines** | KFP 4 steps + MLflow registry | 4.0 | **Xong** | Kind live run + MLflow aliases | — |
| **ML Inference** | KServe `model-inside-image` | 2.0 | **Xong** | Kind Knative canary/rollback | GKE hiện chỉ chạy Feature API, chưa đưa KServe lên GCP |
| **Web API & Healthcheck** | FastAPI + Async | 2.0 | **Xong** | `api_feature_fetch.py` + probe Kind | Đã thêm auth optional; health vẫn miễn trừ |
| **MCP K8s & Agent 1** | Helm `--atomic` + Agent 1 | 6.0 | **Chưa làm** | MCP 3 tools local (`stdio`/`sse`) | Chưa Helm, chưa `kagent` |
| **Agent 2** | Agent 2 + Sandbox + Registry | 8.0 | **Chưa làm** | — | Stack C |
| **MCP & A2A Gateway** | AgentGateway MCP + A2A | 4.0 | **Chưa làm** | `config.yaml` chỉ có LLM routes | Chưa `mcp:` / `a2a:` |
| **Coordinator & Warm-up** | Coordinator + Warm-up | 6.0 | **Chưa làm** | — | Stack C |
| **Validation & Verification** | Coverage, EP/BVA, Mutmut, Hypothesis, Locust | 9.0 | **Xong trên evidence 12-13/14, cần chạy lại** | Coverage HTML **93%** (2026-12-14); Mutmut **85.05%**; Locust **134 req/s, p95=12ms, 0% fail** | Coverage/mutmut **trước** middleware `FEATURE_API_KEY`. Locustfile chưa gửi `X-API-Key`. Tracker M2-30 ghi `>300 req/s` trong khi evidence thật là `134 req/s` (p95 vẫn < 30ms). Phiên này `pytest --collect-only` bị segfault khi load LightGBM trong sandbox |
| **CI/CD** | 4 pipeline CI/CD | 8.0 | **Chưa làm** | Không có `.github/workflows/` hay Jenkinsfile | Làm được ngay trên GitHub, không cần GKE |
| **External Routing (NGINX)** | Ẩn UI + Auth/Rate limit + HTTPS | 13.0 | **Một phần (code Batch B, chưa live)** | `ingress_chatbot_gke.yaml` + Helm script | Chatbot HTTPS/Basic Auth/429 mới phủ một phần M2-38/40/41. Grafana/Kibana/Jaeger/Registry UI chưa có nên M2-35/36/37/39 vẫn 0 |
| **IaC** | Terraform + Ansible roles | 2.0 | **Xong code + offline; live evidence cũ** | 5 modules, 3 roles, `make tf-validate` / `ansible-lint` | Refresh live sau Batch A để reviewer không bắt lỗi state 12-17 |
| **Observability** | Metrics, Prom/Grafana, Logs, Traces, LLM/Agent telemetry | 8.0 | **Chưa làm** | Metric in-memory cục bộ | Feature API chưa có `/metrics` Prometheus |
| **A/B Testing** | Agent + LLM versions | 2.0 | **Chưa làm** | KServe 80/20 đã có, chưa phải LLM/Agent | Plan để A/B `gpt-4.1-nano` sau khi `gpt-4o-mini` live ổn |
| **Security** | HashiCorp Vault | 1.0 | **Một phần nhỏ** | `.env` + Ansible Vault + Gitleaks | Ansible Vault **không** thay HashiCorp Vault của rubric |
| **Repository Design** | README + docs + docstring | 2.0 | **Xong (docs lệch)** | README đã link `docs/IAC_GCP_ARCHITECTURE.md` | `README.md` vẫn ghi Stack 8C gồm IaC là **Planned**. `RUBRIC_TRACKER.md` vẫn **16/100** Module 2. `IMPLEMENTATION_STATUS.md` và `domain/quant/03_llm_agent_platform.md` còn bản thiết kế cũ |
| **Novel Ideas (EDAI-2)** | Drift API + Alpha Synthesis | 4.0 | **Xong** | `drift_api.py`, `alpha_synthesis.py` | — |

---

## 5. Lệch Tài Liệu Cần Biết Khi Nộp

| File | Đang ghi | Thực tế source 2026-12-21 |
| :--- | :--- | :--- |
| `rubic/progress_report.md` (bản 12-13) | IaC / NGINX / CI/CD đều chưa làm | IaC + Batch A/B code đã có |
| `docs/plan/RUBRIC_TRACKER.md` | Module 2 verified **16.0 / 100**; M2-26..30 và M2-42/43 Unverified | Verification đã có evidence; IaC đã có code + offline + live cũ |
| `README.md` | Stack 8C Planned gồm IaC | IaC không còn Planned |
| `docs/IAC_GCP_ARCHITECTURE.md` mục 1–4 | Spot VM, objectAdmin, disk 30GB | Batch A đã đổi Standard VM, objectViewer, 40GB, snapshot |
| `docs/plan/IMPLEMENTATION_STATUS.md` | Audit tháng 11 | Lỗi thời toàn bộ |
| `domain/quant/03_llm_agent_platform.md` | “repository has no LLM server…” | Stack A/B local đã có |
| `rubic/curr_prob.md` | 14 bug ngày 12-12, “chưa sửa” | Phần lớn P0/P1 đã xử lý ở các vòng sau; file này không còn là danh sách bug hiện tại |
| `evidence/iac/terraform_state_list.txt` | `lakehouse_admin`, `allow_internal_vpc` | Source Terraform hiện tại đã đổi tên/quyền; evidence chưa thu lại |

`terraform.tfvars` local (không commit) đang bật `enable_gke=true`. Nếu cluster/VM còn sống mà không demo, cần teardown để giữ ngân sách trial. Phiên rà soát này không gọi GCP nên **không kết luận** tài nguyên đang chạy hay đã xóa.

---

## 6. Hướng Triển Khai Tiếp Theo (Khớp Source Hiện Tại)

Thứ tự dưới đây bám đúng dependency trong `plan_iac.md` và source đã có. Không nhảy sang Stack C khi Batch B chưa có live proof, và không nhồi MCP/Qdrant/`kagent` lên 1 node `e2-medium` 4GB.

### Bước 0 — Đóng evidence, chưa viết thêm feature (0.5–1 ngày, có phí GCP ngắn)

1. Offline lại: `make iac-check` và unit test hẹp `tests/unit/test_feature_api_auth.py tests/unit/test_chatbot_app.py`.
2. Chạy lại coverage gate + mutmut **sau** middleware auth; cập nhật `locustfile.py` gửi `X-API-Key` nếu bật key.
3. Nếu cần demo cloud: apply đúng `tfvars` hiện tại → `iac-push-image` → `iac-seed-gcs` → `iac-deploy` **2 lần** → `iac-verify` (200/401/200) → `docker inspect quant_redis`.
4. Batch B live đúng thứ tự plan: Feature API → AgentGateway → Chatbot UI → Ingress. Chạy `make iac-verify-chatbot`. Lưu log `401/200/429`, 4 pod Ready, UI không có `OPENAI_API_KEY`, chat AAPL.
5. Chụp screenshot HTTPS chatbot. Đặt OpenAI spend limit **$2** trước demo.
6. `bash infra/iac/collect-phase5-evidence.sh --live` để summary JSON khớp file live mới.
7. Hết phiên: `make iac-teardown-ingress` → `make iac-destroy` → `make iac-cleanup-check`.
8. Đồng bộ tài liệu: `RUBRIC_TRACKER.md`, `README.md`, mục 1–4 `IAC_GCP_ARCHITECTURE.md`, đánh dấu `curr_prob.md` là historical.

Bước này **không cộng thêm nhiều điểm mới**, nhưng biến IaC +2đ và phần NGINX Batch B từ “code có” thành “nộp được”.

### Bước 1 — Điểm nhẹ, ít RAM, không phụ thuộc Stack C (+9đ)

Làm ngay trên GitHub / Kind, song song hoặc ngay sau Bước 0:

1. **CI/CD +8đ (M2-31..34):** thêm `.github/workflows/` cho RAG, streaming feature jobs, MCP server hiện có, và một workflow coordinator **placeholder chỉ khi** agent đã có entrypoint. Ưu tiên 2 workflow chạy được ngay: RAG + streaming jobs. Hai workflow Agent/Coordinator chỉ xanh thật sau Stack C; có thể scaffold nhưng đừng claim verified sớm.
2. **HashiCorp Vault +1đ (M2-52):** Helm Vault dev trên Kind, inject secret vào Feature API. Ansible Vault trên GCP giữ nguyên cho IaC; rubric đòi HashiCorp Vault riêng.

Không đưa Observability/NGINX full vào bước này: Grafana/Loki/Jaeger chưa tồn tại thì route Ingress ẩn chúng chưa có đối tượng.

### Bước 2 — Stack C trên Kind trước, GKE sau (+ khoảng 35–40đ phần agent/registry/gateway)

Kind `edai-cluster` đã từng chạy KFP/KServe, phù hợp để dựng control plane trước khi tốn GKE 8GB.

Thứ tự bắt buộc theo domain spec:

1. Nâng tài nguyên: local Kind đủ RAM; nếu đưa lên GCP thì đổi `gke_node_machine_type=e2-standard-2` **trước** khi cài thêm pod.
2. Đóng gói MCP Server hiện có thành Helm chart, deploy `--atomic` (**+2đ**). Sửa adapter: URL Feature API/Retrieval tách cổng, truyền `X-API-Key`, không default chung `localhost:8000`. Bật transport HTTP/SSE trong cluster (`stdio` không đi qua Gateway).
3. Cài `kagent` + `kubectl apply` `model_config.yaml` trỏ `http://agentgateway.quant-system.svc.cluster.local:3000/v1` (**+2đ**). Batch B đã tạo đúng DNS Service này.
4. Cài `aregistry` Helm + UI (**+2đ**). Chỉ publish agent sau khi UI sống.
5. Agent 1 (features) → Agent 2 (research/RAG) → Coordinator A2A một chiều, kèm Sandbox/HPA (**+18đ**).
6. Thêm route MCP + A2A trên AgentGateway (**+4đ**). Giữ nguyên route LLM Batch B.
7. Warm-up / WorkerPool (**+2đ**).
8. A/B LLM: thêm route `gpt-4.1-nano` cạnh `gpt-4o-mini` trên Gateway đã live (**+1–2đ**). Làm sau khi chat chính ổn.

Chatbot `chatbot_app.py` giữ làm UI demo HTTPS. UI rubric Agent/Registry vẫn phải là kagent/`aregistry`, không lấy Streamlit thay thế.

### Bước 3 — Observability rồi mới hoàn tất NGINX 13đ

1. Prometheus metrics trên Feature API (`/metrics`) + Grafana (**M2-44**).
2. Node exporter / cAdvisor (**M2-45**).
3. Loki hoặc EFK (**M2-46**).
4. OpenTelemetry + Jaeger trên FastAPI và agent (**M2-47**).
5. LLM telemetry từ AgentGateway (token, TTFT, 401/429) (**M2-48**).
6. Agent telemetry / Langfuse (**M2-49**), gắn luôn vào CI/CD MCP nếu rubric đòi prompt management.
7. Mở rộng Ingress Batch B: thêm host/path cho Grafana, logs, Jaeger, Agent UI, Registry UI, giữ Basic Auth + 429 + TLS (**phần còn lại của 13đ**).

Trên GKE, bước này cần `e2-standard-2`. `cert-manager` chỉ thêm khi còn RAM; demo coursework tiếp tục Self-Signed + `curl -k` như plan.

### Việc không nên làm tiếp theo

- Không viết lại Data Platform EDAI-1 để đuổi 100GB trên laptop.
- Không đưa Qdrant/MCP/`kagent` lên node 4GB đang dành cho 4 pod Batch B.
- Không dùng Ansible Vault để claim điểm HashiCorp Vault.
- Không cập nhật `RUBRIC_TRACKER.md` lên Verified cho Batch B/NGINX khi `evidence/iac/` chưa có log `--live`.
- Không chạy GKE 24/7; `tfvars` đang `enable_gke=true`, cần chủ động teardown sau mỗi lần lấy evidence.

---

## 7. Việc Làm Ngay Trong Phiên Kế

1. Chạy Bước 0 (evidence live Batch A rồi Batch B, rồi destroy).
2. Đồng bộ 4 file tài liệu lệch ở mục 5.
3. Mở CI/CD RAG + streaming và Vault trên Kind.
4. Chỉ sau đó mới lập plan chi tiết Stack C / Đợt C trên Kind, với điều kiện nâng GKE lên 8GB nếu deploy cloud.
