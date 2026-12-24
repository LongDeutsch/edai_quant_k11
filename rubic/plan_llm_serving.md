# Kế Hoạch Triển Khai Tiếp Theo — LLM Serving, CI/CD, Stack C & Observability

- **Ngày lập / cập nhật:** 2026-12-21
- **Căn cứ:** source hiện tại, `rubic/progress_report.md`, `rubic/plan_iac.md`, `docs/plan/RUBRIC_TRACKER.md`
- **Điểm xuất phát:** tổng điểm ước tính **~68.5–71.5%**. EDAI-1 gần xong. EDAI-2 đã có Stack A/B local, MLOps, Verification, và code IaC + Batch A/B. Phần còn lại nằm ở live evidence cloud, CI/CD, Vault, multi-agent, observability và NGINX đầy đủ.
- **Nguyên tắc:** mỗi chặng chỉ đóng khi có evidence trên đĩa. Không cộng điểm rubric khi mới có code.
- **Môi trường chạy chính:** GCP. VM giữ data plane. GKE giữ serving, gateway, agent, Vault, quan sát và Ingress. Local chỉ dùng để sửa code, chạy unit test và CI.

---

## 1. Bức Tranh Tổng Thể

Source đã có sẵn nền để đi tiếp:

| Đã có trong repo | Còn thiếu để lấy điểm |
| :--- | :--- |
| Ollama local + AgentGateway v1.7.0 + MCP 3 tools + RAG/Qdrant | Live Batch A/B trên GCP |
| Terraform + Ansible + Chatbot UI + Ingress manifests | CI/CD GitHub Actions |
| `model_config.yaml` chuẩn `kagent.dev/v1alpha2` | HashiCorp Vault trên GKE |
| Feature API, Feast, KServe, Drift API | `kagent`, `aregistry`, 3 agents, MCP/A2A routes trên GKE |
| Offline `make iac-check` PASS | Prometheus/Grafana/Loki/Jaeger + NGINX bọc đủ UI trên GKE |

Thứ tự chặng đi theo dependency thật của source, lấy cloud làm nơi chạy và lấy evidence:

```text
Chặng 1  Live Đợt A + Đợt B trên GCP          [Cloud-A: e2-medium, disk 30 GB]
   ↓
Chặng 2  CI/CD trên GitHub + HashiCorp Vault trên GKE   [Cloud-B: e2-standard-2, disk 60 GB]
   ↓
Chặng 3  Stack C trên GKE: MCP → kagent/aregistry → 3 agents   [Cloud-C: e2-standard-4, disk 60 GB, Dataplane V2]
   ↓
Chặng 4  Observability + mở rộng NGINX trên cùng Ingress GKE   [Cloud-C: e2-standard-4, disk 60 GB, Dataplane V2]
   ↓
Chặng 5  Đóng CI Coordinator, A/B Agent, đồng bộ tài liệu nộp bài
```

**Mục tiêu thực tế sau 5 chặng:** khoảng **82–90%** tổng điểm. Mốc 90–95% chỉ tới nếu reviewer chấp nhận đủ screenshot và các hạng mục câu chữ chặt như Kibana, Agent UI, Locust `>300 req/s`.

Local vẫn giữ Ollama, unit test và CI. Evidence nộp bài của Vault, MCP, agent, quan sát và UI lấy trên GKE.

---

## 2. Cấu Hình Hạ Tầng Cloud Đề Xuất

Hạ tầng không chạy thường xuyên. Mỗi phiên bật lên, làm việc, lấy evidence, rồi teardown. Cấu hình dưới đây đủ dùng cho coursework, không cần HA regional hay chạy 24/7.

### 2.1. Giữ nguyên từ IaC hiện tại

| Thành phần | Cấu hình | Lý do |
| :--- | :--- | :--- |
| Region / zone | `asia-southeast1` / `asia-southeast1-b` | Đã dùng trong Terraform |
| Data VM | `e2-standard-2`, Standard, `pd-balanced` 40 GB, snapshot hằng ngày | Đủ Redis/Kafka/Postgres/ClickHouse |
| GKE | Zonal, public nodes, Non-Spot, `min_nodes=1` | Đúng Batch B, tránh preempt |
| GKE disk | Cloud-A `30 GB`; Cloud-B/C `60 GB`, `pd-standard` như module hiện tại | 30 GB đủ 4 pod Batch B; 60 GB tránh `DiskPressure` khi kéo image nặng |
| GKE dataplane | Cloud-A/B giữ dataplane mặc định. Từ Chặng 3 bật **Dataplane V2** (`datapath_provider = "ADVANCED_DATAPATH"`) | `NetworkPolicy` chỉ enforce khi cluster có dataplane hỗ trợ |
| Lakehouse | GCS versioning, VM SA `objectViewer` | Đã hardening Batch A |
| LLM cloud | OpenAI `gpt-4o-mini` qua AgentGateway | Không cần GPU GCP |
| Ingress | `ingress-nginx` + Self-Signed TLS + Basic Auth | Đủ demo HTTPS, không cần `cert-manager` |

### 2.2. Profile theo chặng

| Profile | Khi dùng | GKE node & disk | Dataplane | Thành phần chạy cùng lúc | Ước tính 4 giờ |
| :--- | :--- | :--- | :--- | :--- | :---: |
| **Cloud-A** | Chặng 1 Batch A/B | 1 × `e2-medium` (4 GB), disk `30 GB` | mặc định | VM + Feature API + Gateway + Chatbot + Ingress | ~`$0.6–1.0` |
| **Cloud-B** | Chặng 2 Vault | 1 × `e2-standard-2` (8 GB), disk `60 GB` | mặc định | Cloud-A + HashiCorp Vault (Kubernetes Auth + Injector) | ~`$0.9–1.2` |
| **Cloud-C** | Chặng 3 Stack C & Chặng 4 Observability + đủ UI | 1 × `e2-standard-4` (16 GB, 4 vCPU), disk `60 GB` | Dataplane V2 | Cloud-B + MCP + Retrieval (BGE) + Qdrant + inference + `kagent` + `aregistry` + 4 pod agent (+ Prometheus/Grafana/Loki/Jaeger bản gọn ở Chặng 4) | ~`$1.3–2.0` |

**Khuyến nghị mặc định:**

- Chặng 1 giữ **Cloud-A**. `e2-medium` đủ cho 4 pod Batch B. Disk `30 GB`. Chưa bật Dataplane V2 để giữ RAM node 4 GB cho Batch B.
- Chặng 2 (cài Vault) nâng lên **Cloud-B**: `e2-standard-2`, `gke_node_disk_size_gb = 60`.
- Từ **Chặng 3 (Stack C full)** trở đi, nâng lên **Cloud-C**: `1 × e2-standard-4`, 16 GB RAM, 4 vCPU, disk `60 GB`. Cloud-C giải quyết RAM/CPU khi Retrieval (BGE/PyTorch) + Qdrant + Vault + `kagent` + `aregistry` + 4 pod agent chạy cùng lúc. Disk `60 GB` giải quyết dung lượng khi kéo nhiều image nặng. `e2-standard-4` chỉ thêm khoảng `$0.25–0.40` cho 1 phiên 4 giờ.
- Chặng 4 vẫn **Cloud-C**. Stack quan sát giữ bản gọn như mục 7.2 để vừa 16 GB.
- Không cần 2 node, Regional GKE, Cloud SQL, Memorystore, Cloud NAT hay GPU.

`gke_max_nodes` giữ `2` để còn chỗ scale tạm. Node pool vẫn Non-Spot.

### 2.3. Điểm chốt trước khi bắt đầu triển khai

Các giá trị dưới đây đã khóa. Khi apply, dùng đúng một giá trị, không để khoảng hay phương án mở.

| Hạng mục | Giá trị đã chốt | Ghi chú vận hành |
| :--- | :--- | :--- |
| Disk Cloud-A | `gke_node_disk_size_gb = 30` | Đủ 4 pod Batch B |
| Disk Cloud-B / Cloud-C | `gke_node_disk_size_gb = 60` | Nằm trong validation Terraform `20–60`. Truyền đúng số lúc `iac-apply` |
| Machine Chặng 3–4 | `gke_node_machine_type = e2-standard-4` | Cloud-C từ lúc bật Stack C |
| Dataplane V2 | Bật từ lần **tạo cluster mới** của Chặng 3 | `datapath_provider` không sửa được trên cluster đang chạy. Plan đã destroy mỗi phiên nên recreate là đủ |
| Terraform khi bật DPv2 | Chỉ thêm `datapath_provider = "ADVANCED_DATAPATH"` trong `infra/terraform/modules/gke/main.tf` | Không thêm block `network_policy` hay `addons_config.network_policy_config`. GKE từ chối nếu gắn Calico addon cùng Dataplane V2 |
| Evidence NetworkPolicy | Lệnh gọi thật bị chặn | `kubectl apply` NetworkPolicy chưa đủ. Phải chứng minh agent không gọi thẳng Redis / Qdrant / MCP |
| Seed Qdrant đường chính | Gold Parquet `data/lakehouse/gold/feat_document_chunks.parquet` + `gold_snapshot_metadata.json` | File local ~2.1 MB, 733 dòng, đã có embedding 384 chiều. Dùng `qdrant_sync.sync_from_gold_parquet()` |
| Seed Qdrant đường phụ | Snapshot Qdrant | Chỉ dùng nếu đã có snapshot cùng version Qdrant. Repo hiện không chứa snapshot |
| Object GCS cần có trước Chặng 3 | `gs://<lakehouse>/gold/feat_document_chunks.parquet` và `gs://<lakehouse>/gold/gold_snapshot_metadata.json` | `make iac-seed-gcs` hiện chỉ upload ticker parquet. Phải mở rộng trước khi seed Qdrant |
| Quyền đọc GCS cho seed | Cấp đọc lakehouse cho job seed trên GKE | GKE node SA hiện chưa có `roles/storage.objectViewer`. Có thể cấp quyền tối thiểu cho job, hoặc copy file vào pod rồi sync nội bộ |
| Alias Qdrant | `financial_filings_en_active` → `financial_filings_en_v1` | Retrieval mặc định đọc alias `financial_filings_en_active` |
| Điều kiện seed xong | `points_count = 733`, rồi Retrieval Ready, rồi 1 query `AAPL` có citation | Retrieval readiness fail nếu collection có `0 points` |
| Iceberg REST trên GKE | Không dựng lại cho demo search | Search vẫn chạy khi đã có 733 points. `snapshot_consistent` có thể `false` nếu catalog local không sống |
| Thứ tự seed mỗi phiên Chặng 3–4 | Qdrant Ready → seed Gold Parquet → tạo alias → kiểm 733 points → Retrieval Ready | Làm lại sau mỗi lần `destroy` vì Qdrant trên GKE bị xóa sạch |

### 2.4. Nhịp bật / tắt mỗi phiên

1. `make iac-apply` với đúng profile của chặng (`gke_node_machine_type`, `gke_node_disk_size_gb`). Từ Chặng 3, cluster mới phải được tạo với Dataplane V2.
2. Seed GCS → Redis (`make iac-seed-gcs`). Từ Chặng 3, upload thêm Gold chunks Parquet + snapshot metadata lên GCS.
3. Deploy VM, deploy GKE theo thứ tự chặng.
4. Từ Chặng 3 trở đi: Qdrant Ready → seed `financial_filings_en_v1` từ Gold Parquet trên GCS → tạo alias `financial_filings_en_active` → xác nhận `733 points`.
5. Làm việc và lưu evidence.
6. Cuối phiên: `make iac-teardown-ingress` → `make iac-destroy` → `make iac-cleanup-check`.

Phiên sau bật lại từ Terraform + script deploy. Không giữ cluster qua đêm.

Khi chuyển profile, apply lại Terraform với machine type và disk mới trước khi cài thêm pod. Đổi `datapath_provider` hoặc disk size thì tạo lại cluster, không update tại chỗ.

---

## 3. Contract Cloud Đã Chốt

Các giá trị dưới đây là chuẩn cho GKE. Local được giữ route Ollama riêng.

| Hạng mục | Giá trị cloud |
| :--- | :--- |
| AgentGateway DNS | `agentgateway.quant-system.svc.cluster.local:3000` |
| Secret Gateway | `agentgateway-secrets` |
| Key Gateway | `gateway_api_key` |
| Model / route LLM | `gpt-4o-mini` |
| Feature API DNS | `quant-feature-fetch-api.kserve-inference.svc.cluster.local:8000` |
| MCP DNS | `quant-mcp.quant-system.svc.cluster.local:8005` |
| Retrieval DNS | `quant-retrieval.quant-system.svc.cluster.local:8001` |
| Qdrant DNS | `qdrant.quant-system.svc.cluster.local:6333` |
| Qdrant collection | `financial_filings_en_v1` |
| Qdrant alias đọc | `financial_filings_en_active` |
| Inference DNS | `quant-inference.kserve-inference.svc.cluster.local:8080` |
| ModelConfig secret | cùng `agentgateway-secrets` / `gateway_api_key` |
| ModelConfig model | `gpt-4o-mini` |

Local vẫn dùng:

- AgentGateway Compose `:3000`
- route `qwen2.5:7b` → `qwen2.5:7b-ctx8k`
- MCP `stdio` cho test hiện có

Không ép một model name cho cả laptop và GKE. Chỉ đồng nhất Secret name/key trên cloud.

---

## 4. Chặng 1 — Chốt Live Đợt A + Đợt B Trên GCP

**Thời lượng:** 1 buổi  
**Hạ tầng:** profile **Cloud-A** (`e2-medium`, disk `30 GB`, dataplane mặc định)  
**Chi phí:** khoảng `$1–3` GCP nếu destroy ngay trong buổi, cộng `< $0.20` OpenAI  
**Điểm mới kỳ vọng:** **+3 đến +4đ** nếu chưa làm A/B LLM; **+3 đến +5đ** nếu kịp A/B  
**Điểm được khóa lại:** **+2đ IaC** đã có code, cần live log mới để reviewer không bắt evidence 2026-12-17

### 4.1. Mục đích / ý nghĩa

Chặng này biến phần IaC và LLM serving trên cloud từ “đã viết xong” thành “đã chạy thật và nộp được”.

Đợt A chứng minh Feature API trên VM/GKE lấy dữ liệu Redis thật, có `FEATURE_API_KEY`, Redis không lộ mật khẩu, Ansible chạy lại không đổi hạ tầng. Đợt B chứng minh người dùng vào Chatbot qua HTTPS, đi qua AgentGateway, gọi `gpt-4o-mini`, và đọc feature `AAPL` từ Feature API. Đây cũng là nền DNS và secret mà các chặng sau dùng lại.

### 4.2. Việc cần làm

Làm đúng thứ tự 5 bước trong `rubic/plan_iac.md`. Không bỏ bước, không deploy Ingress trước Gateway.

1. Offline trước khi tốn phí:
   - `make iac-check`
   - `pytest tests/unit/test_feature_api_auth.py tests/unit/test_chatbot_app.py`
   - Chạy lại coverage và mutmut sau middleware `FEATURE_API_KEY`
2. Chuẩn bị secret Batch B trong `infra/ansible/group_vars/vault.yml`: OpenAI key, Gateway key, Basic Auth. Đặt spend limit OpenAI **`$2`**.
3. Bật GKE profile Cloud-A: `enable_gke=true`, `gke_spot_nodes=false`, `gke_min_nodes=1`, `gke_node_machine_type=e2-medium`, `gke_node_disk_size_gb=30`.
4. Deploy nền:
   - `make iac-apply`
   - `make iac-push-image`
   - `make iac-seed-gcs`
   - `make iac-inventory`
   - `make iac-deploy` lần 1, rồi lần 2 để lấy `changed=0`
   - `make iac-verify`: `/health` = 200, thiếu key = 401, đủ `X-API-Key` = 200
5. Deploy Batch B:
   - `bash infra/iac/deploy-gke-demo.sh`
   - `bash infra/iac/deploy-llm-gateway-gke.sh`
   - `make iac-push-dashboard`
   - `bash infra/iac/deploy-chatbot-ui-gke.sh`
   - `bash infra/iac/deploy-chatbot-ingress-gke.sh`
6. Verify live: `make iac-verify-chatbot`
7. A/B LLM là **tùy chọn, không chặn đóng buổi**:
   - Chỉ làm sau khi `gpt-4o-mini` đã trả lời ổn định
   - Phải có weighted traffic splitting thật trên AgentGateway v1.7.0, không chỉ khai báo 2 tên model
   - Thêm route `gpt-4.1-nano` cạnh `gpt-4o-mini`
   - Lưu báo cáo phân phối request vào `evidence/iac/`
   - Nếu chưa kịp, destroy cloud rồi làm A/B ở Chặng 5 trên GKE khi bật lại Gateway
8. Thu evidence: `bash infra/iac/collect-phase5-evidence.sh --live`
9. Đóng buổi:
   - `make iac-teardown-ingress`
   - `make iac-destroy`
   - `make iac-cleanup-check`

### 4.3. Kết quả kỳ vọng

| Kết quả | Cách nhận biết |
| :--- | :--- |
| Batch A live | Ansible lần 2 `changed=0`; `/v1/features/AAPL` 401 khi thiếu key và 200 khi đủ key; `docker inspect quant_redis` không còn mật khẩu trên CLI/env |
| 4 pod Batch B Ready | `ingress-nginx`, `quant-feature-fetch-api`, `agentgateway`, `quant-chatbot-ui` đều `1/1`, không OOM |
| Secret tách đúng | Pod Chatbot không có `OPENAI_API_KEY`; chỉ AgentGateway giữ key OpenAI |
| Ingress đúng rubric một phần | HTTPS; thiếu Basic Auth trả `401`; vượt rate limit trả `429`; mở UI và hỏi được `AAPL` |
| Evidence mới | `evidence/iac/` có log live Batch A/B, không còn dựa vào file 2026-12-17 |
| Cloud sạch | `make iac-cleanup-check` không còn VM, GKE, disk, IP, Load Balancer sót |

**Điểm rubric chặng này có thể lấy:** M2-40 (+2), M2-41 (+1), M2-38 nếu reviewer chấp nhận Chatbot là UI demo (+0 đến +2), M2-51 nếu có báo cáo A/B LLM (+0 đến +1). Live Batch A khóa lại M2-42/M2-43.

**Điều kiện sang Chặng 2:** evidence live đã lưu, cloud đã destroy, unit test auth/chatbot vẫn xanh.

---

## 5. Chặng 2 — CI/CD Phần Đã Có + HashiCorp Vault Trên GKE

**Thời lượng:** 1–2 buổi  
**Hạ tầng:** CI trên GitHub (`$0`). Vault lấy evidence trên GKE profile **Cloud-B** (`e2-standard-2`, disk `60 GB`) vì Vault cần thêm RAM so với 4 pod Batch B.  
**Điểm mới kỳ vọng:** **+5 đến +7đ** lúc này; thêm **+2đ** CI Coordinator ở Chặng 5

### 5.1. Mục đích / ý nghĩa

Chặng này đưa các phần đã chạy vào quy trình kiểm tra tự động, và đưa secret runtime lên HashiCorp Vault trên cloud.

CI chạy trên GitHub, không phụ thuộc cluster. Vault chạy trên GKE để khớp môi trường nộp bài. Ansible Vault vẫn dùng để bootstrap VM. Không thêm GCP Secret Manager ở giai đoạn này.

### 5.2. Việc cần làm

1. Sửa lỗi collect test trước khi bật CI:
   - `tests/unit/test_idempotency.py` đang load LightGBM ngay lúc import và có thể làm pytest chết.
   - CI phải collect được toàn bộ `tests/unit` trên máy sạch.
2. Chốt path agent trước khi mở Chặng 3:
   - Runtime: `kagent` CRD
   - Code hỗ trợ: tạo `src/quant_edai/llm/agents/`
   - Tái sử dụng contracts trong `src/quant_edai/research_agent/`
   - Cập nhật `make/06_agents.mk`, bỏ trạng thái `OBSOLETE` cho multi-agent coursework
3. Tạo `.github/workflows/` cho các phần **đã có source**:
   - `ci-rag-pipeline.yml`: test RAG, chunking, validate DAG `dag_rag_10k_gold`
   - `ci-stream-features.yml`: test consumer Kafka → Redis/Feast và schema feature
   - `ci-mcp-agent.yml`: test MCP 3 tools và đóng gói image. Langfuse **không** là điều kiện pass bản đầu
4. CI Chặng 2 chạy:
   - checkout, dependency, pytest phần liên quan, Gitleaks
   - Trivy cho image thật sự build ở chặng này: `Dockerfile.serving`, `Dockerfile.dashboard`
   - workflow IaC thêm `terraform validate` và `ansible-playbook --syntax-check`
   - **`helm lint` chưa bắt buộc ở Chặng 2** vì repo chưa có Helm chart. Thêm `helm lint` vào CI sau khi chart MCP có ở Chặng 3
5. Chưa tạo workflow Coordinator như pipeline lấy điểm.
6. Bật lại cloud profile **Cloud-B** (`e2-standard-2`, `gke_node_disk_size_gb=60`), deploy lại Batch A/B, rồi cài HashiCorp Vault bằng Helm trên GKE:
   - Kubernetes Auth Method
   - least-privilege Policy
   - Vault Agent Injector
   - không dùng `dev` mode / root token trong app
7. Inject secret vào Feature API, AgentGateway và Chatbot. Cập nhật `configs/llm/model_config.yaml` sang Secret cloud `agentgateway-secrets` / `gateway_api_key`. `configs/llm/agentgateway_secret.yaml` không còn giữ giá trị tĩnh.
8. Lưu log: Vault status, Kubernetes Auth + Policy, secret inject thành công, pod đọc được key, Git không chứa secret thật.

### 5.3. Kết quả kỳ vọng

| Kết quả | Cách nhận biết |
| :--- | :--- |
| CI RAG xanh | GitHub Actions chạy `ci-rag-pipeline.yml` thành công |
| CI streaming xanh | Workflow feature consumer/schema pass |
| CI MCP chạy được | Test 3 tools + Trivy pass; Langfuse chưa có thì ghi partial |
| Unit test collect được | `pytest tests/unit --collect-only` không crash |
| Path agent đã chốt | Có thư mục `src/quant_edai/llm/agents/` hoặc quyết định ghi rõ trong plan/source |
| Vault sống trên GKE | `vault status` healthy; Kubernetes Auth + Policy hoạt động; pod lấy secret qua injector |
| Git sạch secret | Gitleaks `0 leaks` |

**Điểm rubric chặng này có thể lấy:** M2-31 (+2), M2-34 (+2), M2-32 (+1 đến +2 tùy Langfuse), M2-52 (+1).

**Điều kiện sang Chặng 3:** 2 workflow RAG + streaming xanh, Vault trên GKE inject được 1 secret thật, pytest unit collect không lỗi, path agent đã chốt.

Cuối chặng teardown cloud nếu không làm tiếp Stack C trong cùng ngày.

---

## 6. Chặng 3 — Stack C Multi-Agent Trên GKE

**Thời lượng:** 3–5 buổi  
**Hạ tầng:** profile **Cloud-C**, GKE `1 × e2-standard-4` (16 GB), `gke_node_disk_size_gb=60`, cluster mới bật Dataplane V2 (`ADVANCED_DATAPATH`)  
**Chi phí:** khoảng `$1.3–2.0` mỗi phiên 4 giờ nếu teardown cuối buổi  
**Điểm mới kỳ vọng:** **+26 đến +30đ**

### 6.1. Mục đích / ý nghĩa

Đây là phần điểm lớn nhất còn lại của EDAI-2. Stack A đã có tool. Stack B đã có cổng LLM trên GKE. Chặng này gắn 3 agent vào đúng kiến trúc domain trên cùng cluster cloud:

- Agent features lấy feature kỹ thuật qua MCP
- Agent research dự đoán hướng giá và trả lời 10-K có citation
- Coordinator gọi 2 agent qua A2A, viết một memo

Mọi lời gọi model, tool và agent đi qua AgentGateway. `kagent` là control plane. `aregistry` là nơi publish agent. Chatbot Streamlit vẫn dùng để demo HTTPS. UI rubric của agent và registry là UI của `kagent` / `aregistry`.

### 6.2. Việc cần làm

Trước khi `apply` Chặng 3:

1. Cập nhật `infra/terraform/modules/gke/main.tf`: thêm `datapath_provider = "ADVANCED_DATAPATH"`. Không thêm `network_policy` / Calico addon.
2. Mở rộng seed GCS: upload `feat_document_chunks.parquet` và `gold_snapshot_metadata.json`.
3. Chốt cách job seed đọc GCS: quyền đọc lakehouse tối thiểu, hoặc copy file vào pod.
4. Tạo cluster mới profile **Cloud-C** (`e2-standard-4`, disk `60 GB`). Không update cluster Cloud-B cũ để bật Dataplane V2.

Sau đó deploy lại Batch A/B + Vault, rồi làm tuần tự. Không publish agent khi Registry UI chưa mở được.

**Bước 3a — MCP Server vào GKE (+2đ)**

- Giữ `stdio` cho test local.
- Trên GKE chạy SSE cổng `8005`.
- Gắn `MCP_API_KEY` cho MCP. Chỉ AgentGateway giữ và gửi key này.
- Sửa `src/quant_edai/mcp_server/adapters.py` trước khi đóng Helm chart:
  - `RETRIEVAL_SERVICE_URL` trỏ DNS Retrieval cổng `8001`
  - `QDRANT_URL` trỏ DNS Qdrant cổng `6333`
  - Feature: MCP gọi Feature API HTTP kèm `X-API-Key`. Không đưa Redis password vào pod MCP trên GKE. `REDIS_URL` chỉ còn fallback local
  - Inference: MCP gọi inference HTTP v2. Không `subprocess.run` trong container Linux. `subprocess` chỉ giữ cho test Darwin
- Deploy Retrieval, Qdrant và inference Deployment từ `Dockerfile.kserve` trên GKE. Chưa cần full Knative nếu không cần thiết. Retrieval lắng nghe cổng `8001` trên GKE.
- Seed Qdrant theo mục 2.3:
  1. Chờ pod Qdrant Ready
  2. Lấy Gold Parquet + metadata từ GCS
  3. Chạy `sync_from_gold_parquet()` vào `financial_filings_en_v1`
  4. Tạo alias `financial_filings_en_active` → `financial_filings_en_v1`
  5. Xác nhận `points_count = 733`
  6. Chờ Retrieval Ready, gọi thử `search_filing_chunks` với `AAPL` và lưu citation
- Viết Helm chart `infra/helm/mcp-features/`, `helm lint` pass, deploy `helm upgrade --install --atomic`
- Thêm `helm lint` + Trivy image MCP vào CI
- Lưu log Helm `--atomic` và gọi thử 3 tools trong cluster qua Gateway

**Bước 3b — AgentGateway trên GKE là gateway chính**

- Batch B đã có Gateway `ClusterIP` trên GKE. Chặng này dùng lại, không đưa Gateway về Docker host.
- `configs/llm/agentgateway_service.yaml` chỉ còn ý nghĩa local/`ExternalName`. Manifest cloud dùng `infra/k8s/gke/agentgateway_gke.yaml`.
- Đồng nhất Secret: `agentgateway-secrets` / `gateway_api_key`
- ModelConfig cloud dùng `gpt-4o-mini`
- Thêm route MCP trên Gateway, Gateway gửi `MCP_API_KEY` khi gọi MCP

**Bước 3c — `kagent` + ModelConfig + `aregistry` (+4đ)**

- Cài `kagent` **v0.7.2**, CRD `kagent.dev/v1alpha2`
- Apply `configs/llm/model_config.yaml` đã khớp Secret/model cloud, `baseUrl` trỏ AgentGateway
- Cài Helm `aregistry`, mở UI qua ClusterIP trước, Ingress để Chặng 4
- Chưa publish agent ở bước này

**Bước 3d — 3 agents + MCP/A2A + NetworkPolicy + Warm-up (+21đ)**

- Implement agent tại `src/quant_edai/llm/agents/`, runtime trên `kagent`
- Agent 1: `fetch_ticker_quant_features` qua MCP route của AgentGateway; Sandbox/SecurityContext
- Agent 2: `predict_ticker_direction` và `search_filing_chunks` qua MCP Gateway; Sandbox
- Thêm route MCP và A2A trên AgentGateway; giữ route LLM `gpt-4o-mini`
- NetworkPolicy tối thiểu trên GKE đã bật Dataplane V2:
  - Agent chỉ egress tới AgentGateway `:3000`
  - AgentGateway được gọi MCP `:8005` và HTTPS ra OpenAI
  - MCP được gọi Feature API `:8000`, Retrieval `:8001`, Qdrant `:6333`, inference
  - Agent không gọi thẳng Redis / Qdrant / KServe / MCP
- Evidence NetworkPolicy: từ pod agent, gọi thẳng Redis / Qdrant / MCP phải thất bại; gọi qua Gateway vẫn thành công
- Coordinator gọi Agent 1 và Agent 2 theo A2A một chiều
- Coordinator `replicas >= 2` + HPA trên GKE Cloud-C
- Bật warm standby / WorkerPool
- Publish 3 agent lên `aregistry` sau khi UI sống
- A/B Agent để Chặng 5

### 6.3. Kết quả kỳ vọng

| Kết quả | Cách nhận biết |
| :--- | :--- |
| Cluster Chặng 3 đúng profile | Node `e2-standard-4`, disk `60 GB`, Dataplane V2 đang bật |
| Qdrant có dữ liệu thật | Collection `financial_filings_en_v1` có `733 points`; alias `financial_filings_en_active` trỏ đúng collection |
| Retrieval sống | Pod Ready; query `AAPL` trả hit có citation |
| MCP trên GKE | Helm `--atomic` thành công; 3 tools gọi được qua Gateway; MCP `:8005` có auth |
| Backend cloud đúng DNS | MCP không còn gọi `localhost:8000` / `localhost:6333` / `localhost:6379` |
| ModelConfig live | Secret/model khớp Gateway cloud; agent gọi `gpt-4o-mini` qua Gateway |
| Registry UI sống | Mở được UI `aregistry` trước khi publish |
| Agent 1 / Agent 2 / Coordinator chạy | Có trace tool call, citation, và memo tổng hợp |
| NetworkPolicy | Lệnh gọi tắt từ agent tới Redis/Qdrant/inference/MCP bị chặn; MCP vẫn gọi được backend của nó |
| 3 agent trên registry | Screenshot UI có đủ 3 agent |

**Điểm rubric chặng này có thể lấy:** M2-16 (+2), M2-05 (+2), M2-06 (+2), M2-17 đến M2-25 (+22).

**Điều kiện sang Chặng 4:** trên GKE, Qdrant còn `733 points`, 3 agent trả lời được một câu hỏi `AAPL` end-to-end, registry đã có agent, Gateway route được LLM + MCP + A2A, NetworkPolicy đã có log gọi bị chặn.

---

## 7. Chặng 4 — Observability + Mở Rộng NGINX Trên GKE

**Thời lượng:** 2–3 buổi  
**Hạ tầng:** profile **Cloud-C** (`1 × e2-standard-4`, 16 GB, `gke_node_disk_size_gb=60`, Dataplane V2) để chạy đồng thời Stack C + Observability bản gọn + đủ UI.  
**Điểm mới kỳ vọng:** **+14 đến +17đ**

### 7.1. Mục đích / ý nghĩa

Chặng này làm hệ thống trên cloud quan sát được và đưa mọi UI vào Ingress Batch B đã có. GKE Load Balancer đã mở `80/443`, nên không dựng Load Balancer riêng cho từng UI và không recreate Kind để lấy cổng Ingress.

Làm sau Stack C vì Agent UI, Registry UI và agent telemetry chỉ tồn tại khi `kagent` và `aregistry` đã sống.

### 7.2. Việc cần làm

1. Tạo lại cloud profile **Cloud-C** (`gke_node_machine_type=e2-standard-4`, `gke_node_disk_size_gb=60`, Dataplane V2).
2. Deploy lại Batch A/B, Vault, Stack C, rồi seed lại Qdrant theo mục 2.3 đến khi đủ `733 points`.
3. Cài lại `ingress-nginx` bằng script Batch B. Không giả định Ingress Chặng 1 còn sống sau `destroy`.
4. Gắn instrumentation:
   - `/metrics` trên `api_feature_fetch.py` và `drift_api.py`
   - `/metrics` **miễn `FEATURE_API_KEY`**, NetworkPolicy chỉ cho Prometheus scrape, Ingress public không route `/metrics`
   - Cập nhật `Dockerfile.serving` thêm `prometheus-client` / `opentelemetry-*`, rebuild, push Artifact Registry
   - OpenTelemetry cho Feature API, Drift API, MCP, AgentGateway, agents
   - Xuất `ServerMetrics` của MCP sang Prometheus
   - Metric LLM: token, TTFT, RTT, 401/429
   - Metric agent: số lần gọi, tool calls, lỗi
   - Metric PII/safety
5. Cài stack quan sát bản gọn trên GKE:
   - Prometheus + Grafana
   - Loki + Promtail
   - Jaeger + OpenTelemetry Collector
   - Node exporter / cAdvisor
   - 3–5 alert rules: HTTP 5xx > 5%, Feature API p95 vượt SLA, pod restart bất thường, Redis down, AgentGateway 429/timeout spike
6. Mở rộng Ingress Batch B:
   - Basic Auth, rate limit `429`, TLS
   - Route Grafana, Logs UI, Jaeger, Agent UI, Registry UI, Chatbot UI
   - Không expose NodePort/Load Balancer riêng cho từng UI
7. Log UI: dùng Loki vì nhẹ và đủ rubric “centralized logging”. Khi nộp có screenshot log stream. Chỉ đổi sang Kibana/EFK nếu reviewer bắt đúng tên Kibana.
8. Chụp screenshot dashboard, alert rules và curl Ingress trên URL `https://quant.<LB_IP>.sslip.io`.

### 7.3. Kết quả kỳ vọng

| Kết quả | Cách nhận biết |
| :--- | :--- |
| Qdrant còn dữ liệu sau khi bật lại | `733 points` trước khi demo search / agent |
| Web API có metric | Grafana thấy req/s, latency, error; Prometheus scrape `/metrics` = 200 |
| `/metrics` được bảo vệ | Prometheus scrape được; gọi từ ngoài Ingress hoặc từ pod không phải Prometheus bị chặn |
| Alerting cơ bản | 3–5 rule active |
| Hạ tầng có metric | Grafana thấy CPU/RAM/disk/network của node GKE và VM nếu scrape được |
| Log / trace | Loki có stream; Jaeger có span UI/API → Gateway → MCP |
| LLM + Agent telemetry | Dashboard token/TTFT/RTT và dashboard agent calls |
| NGINX đủ UI | Grafana, Logs, Jaeger, Agent UI, Registry UI, Chatbot mở qua cùng Ingress, có Basic Auth |
| Không lộ UI trần | Các UI chỉ có ClusterIP, vào bằng Ingress |

**Điểm rubric chặng này có thể lấy:** M2-44 đến M2-49 (+8), M2-35 đến M2-39 (+10). Cộng Auth/HTTPS Chặng 1, nhóm NGINX có thể đủ 13đ.

**Điều kiện sang Chặng 5:** có screenshot Grafana, log UI, Jaeger, Agent UI, Registry UI đi qua Ingress GKE.

---

## 8. Chặng 5 — Đóng Các Hạng Mục Phụ Thuộc Stack C

**Thời lượng:** 1 buổi  
**Hạ tầng:** CI trên GitHub; A/B chạy trên GKE khi Gateway đang sống. Nếu bật lại GKE thì dùng profile Cloud-C, disk `60 GB`, Dataplane V2, và seed lại Qdrant nếu demo cần `search_filing_chunks`.  
**Điểm mới kỳ vọng:** **+3 đến +5đ**

### 8.1. Mục đích / ý nghĩa

Một số điểm chỉ lấy được sau khi agent đã chạy trên cloud. Chặng này đóng CI Coordinator, A/B Agent, A/B LLM nếu Chặng 1 chưa làm, và đồng bộ tài liệu nộp bài.

### 8.2. Việc cần làm

1. Thêm `ci-coordinator.yml` trên code Coordinator thật tại `src/quant_edai/llm/agents/`.
2. Bật lại GKE nếu cluster đang tắt. A/B Agent: 2 `ModelConfig`, chia traffic, lưu log so sánh.
3. Nếu chưa có A/B LLM: thêm weighted route `gpt-4.1-nano` trên AgentGateway GKE, lưu báo cáo phân phối.
4. Đồng bộ tài liệu:
   - `docs/plan/RUBRIC_TRACKER.md`
   - `README.md`
   - `docs/IAC_GCP_ARCHITECTURE.md`
   - `rubic/progress_report.md`
   - `rubic/curr_prob.md` đánh dấu historical
5. Chạy lại coverage, mutmut, Locust. Locust gửi `X-API-Key` nếu API đang bật key.
6. Teardown cloud sau khi đã lưu evidence.

### 8.3. Kết quả kỳ vọng

| Kết quả | Cách nhận biết |
| :--- | :--- |
| CI Coordinator xanh | Workflow chạy trên Coordinator thật |
| A/B Agent có số liệu | 2 ModelConfig + báo cáo phân phối |
| A/B LLM có số liệu nếu chưa làm ở Chặng 1 | Báo cáo traffic `gpt-4o-mini` / `gpt-4.1-nano` |
| Tài liệu khớp source | Tracker, README, progress report cùng trạng thái |
| Verification còn hiệu lực | Coverage > 90%, mutmut > 80%, Locust HTML còn đọc được |

**Điểm rubric chặng này có thể lấy:** M2-33 (+2), M2-50 (+1), M2-51 nếu chưa lấy ở Chặng 1 (+1).

---

## 9. Bảng Điểm Theo Chặng

Điểm dưới đây là **điểm mới kỳ vọng**, đã trừ phần trùng. Đây là ước tính để xếp việc, không phải điểm đã verified.

| Chặng | Việc chính | Hạ tầng | Điểm mới kỳ vọng | Tổng điểm cộng dồn ước tính |
| :--- | :--- | :--- | :---: | :---: |
| Hiện tại | Source + evidence đã có | — | — | **~68.5–71.5%** |
| 1 | Live Đợt A/B, HTTPS, 401/429 | Cloud-A | +3 đến +5 | **~70–74%** |
| 2 | CI RAG/streaming/MCP + Vault GKE | GitHub + Cloud-B | +5 đến +7 | **~73–78%** |
| 3 | MCP, kagent, registry, 3 agents trên GKE | Cloud-C + Dataplane V2 | +26 đến +30 | Thực tế thấp hơn nếu evidence agent chưa đủ |
| 4 | Observability + NGINX đủ UI trên GKE | Cloud-C + Dataplane V2 | +14 đến +17 | Phụ thuộc screenshot |
| 5 | CI Coordinator, A/B, đồng bộ docs | GitHub + GKE ngắn | +3 đến +5 | **Mục tiêu nộp: ~82–90%** |

Không cộng dồn máy móc các cột trên thành 100%. Một số điểm Chặng 3–4 chỉ lấy được khi demo live trên cloud và có ảnh UI.

---

## 10. Việc Không Làm Trong Các Chặng Này

- Không viết lại Data Platform EDAI-1 để đuổi dữ liệu 100GB trên laptop.
- Không nhồi MCP, Qdrant, `kagent`, Vault, Observability lên GKE `e2-medium` 4 GB.
- Không lấy Kind làm nơi lấy evidence chính cho Vault, Stack C, Observability, Ingress.
- Không dùng Chatbot Streamlit để thay Agent UI hoặc Registry UI khi claim điểm Stack C.
- Không dùng Ansible Vault để claim điểm HashiCorp Vault.
- Không đưa Redis password vào pod MCP trên GKE.
- Không đổi default MCP từ `stdio` sang SSE nếu việc đó làm gãy test local hiện có.
- Không đánh dấu Verified trên tracker khi chưa có log/screenshot trong `evidence/`.
- Không để GKE chạy qua đêm. Hết phiên phải teardown Ingress rồi destroy.
- Không bật Dataplane V2 bằng cách update cluster đang chạy. Phải tạo cluster mới.
- Không gắn Calico `network_policy` addon cùng Dataplane V2.
- Không bỏ seed Qdrant sau mỗi lần destroy nếu buổi đó cần `search_filing_chunks`.
- Không dựng Iceberg REST trên GKE chỉ để demo search 10-K.

---

## 11. Việc Làm Ngay Ở Phiên Kế

1. Chạy Chặng 1 trên profile Cloud-A (`e2-medium`, disk `30 GB`): live Đợt A, rồi Đợt B, lưu evidence, destroy cloud.
2. Sửa collect test LightGBM, mở CI RAG + streaming, chốt path `src/quant_edai/llm/agents/`.
3. Bật lại cloud profile Cloud-B (`e2-standard-2`, disk `60 GB`), cài Vault trên GKE, lấy log inject secret.
4. Trước Chặng 3: thêm Dataplane V2 vào Terraform GKE, mở rộng seed GCS cho Gold chunks, chốt quyền đọc GCS của job seed.
5. Tạo cluster mới profile **Cloud-C** (`e2-standard-4`, disk `60 GB`, Dataplane V2), seed Qdrant đến `733 points`, rồi làm Stack C theo thứ tự MCP → Gateway routes → kagent/registry → 3 agents.
6. Trên cùng profile Cloud-C, cài Observability bản gọn và mở rộng Ingress GKE cho toàn bộ UI.
