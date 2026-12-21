# Kế hoạch tích hợp LLM layer

Phạm vi: **39 điểm** trên sheet `edai-2` của `rubic/EDAI K11.xlsx` (M2-01 đến M2-08 và M2-16 đến M2-25). Mười hai điểm Feast, Kubeflow, MLflow, KServe và FastAPI feature đã verified. Lớp LLM chỉ bọc chúng thành tool, không viết lại.

Chuẩn kiến trúc: [`domain/quant/03_llm_agent_platform.md`](../../domain/quant/03_llm_agent_platform.md).

Trong repo hiện chưa có LLM server, agent gateway, agent registry, MCP server hay vector index. Tài liệu single-agent và tin synthetic không phải ràng buộc tích hợp. `src/quant_edai/research_agent/` là type chưa gắn adapter. Có thể tái sử dụng `Citation`, `Freshness`, `ResearchError` khi payload tool cần. Coordinator không bắt buộc đi qua `FinancialDataPort` hay `NewsMetadataPort`.

`raw_financial_news` và `fact_market_news` là fixture của data platform cho feature sentiment. Lớp LLM không đọc và không embed hai bảng này. Giữ hay xóa chúng không thuộc kế hoạch này.

Mỗi phase chỉ mở khi phase trước xanh, và các test cũ của Feast, KServe, paper trading vẫn xanh. Chưa có số latency production. Cổng kiểm thử là hành vi đúng và bằng chứng chạy được.

## Quyết định kiến trúc

Ba agent trên kagent. Một model dùng chung. Mọi lời gọi LLM, MCP và A2A đi qua agentgateway.

| Agent | Vai trò | Tool, chỉ qua MCP gateway |
|---|---|---|
| Agent features | Feature kỹ thuật online của một ticker | `fetch_ticker_quant_features` |
| Agent research | Dự đoán hướng giá và trả lời từ 10-K, có citation | `predict_ticker_direction`, `search_filing_chunks` |
| Coordinator | Lập kế hoạch một lượt, gọi hai agent qua A2A, viết một memo nhiều phần | Không có MCP tool |

| Lớp | Sản phẩm | Quy tắc |
|---|---|---|
| Điều phối | kagent | Control plane duy nhất. Không deploy LangGraph. |
| Phục vụ model | llm-d, backend vLLM | Một model id cho mọi agent: `Qwen2.5-7B-Instruct`, bật `--enable-auto-tool-choice` và `--tool-call-parser hermes`. |
| Cấu hình model | một `ModelConfig` của kagent | `provider: OpenAI`. `baseUrl` là route LLM của agentgateway, không phải IP pod. |
| Cửa vào | agentgateway | Auth, rate limit, và policy tool theo từng caller. |
| Registry | aregistry | Helm, Service expose, Web UI mở được, rồi mới publish agent và prompt. |
| Warm standby | kagent Agent Substrate | WorkerPool giữ worker sẵn. Actor rảnh thì snapshot. Model server `minReplicas: 1`. |

A2A một chiều: coordinator được gọi hai worker. Hai worker không gọi nhau và không gọi ngược coordinator.

Chat không ghi bảng `paper_*`. Retrieval hồ sơ không dùng split IS/OOS/TRADING của OHLCV.

```mermaid
flowchart TB
  UI["kagent UI"] --> Coord["Coordinator"]
  Coord --> A2A["agentgateway A2A"]
  A2A --> A1["Agent features"]
  A2A --> A2["Agent research"]
  A1 --> MCP["agentgateway MCP"]
  A2 --> MCP
  MCP --> Feat["MCP Feast features"]
  MCP --> Rag["MCP filing search"]
  MCP --> Pred["MCP KServe predict"]
  Feat --> Redis[("Feast Redis theo ticker")]
  Rag --> Catalog[("quant_dw.doc_chunk_catalog")]
  Pred --> KServe["KServe v2"]
  Coord --> MC["ModelConfig quant-llm-global"]
  A1 --> MC
  A2 --> MC
  MC --> LGW["agentgateway LLM"]
  LGW --> LLMD["llm-d router"]
  LLMD --> VLLM["vLLM Qwen2.5-7B-Instruct"]
  Reg["aregistry"] -.-> Coord
  Reg -.-> A1
  Reg -.-> A2
```

Policy trên agentgateway:

- LLM: API key, rate limit, timeout, retry. Upstream là llm-d. Client chỉ thấy `/v1/chat/completions` và `/v1/models`.
- MCP: agent features chỉ được tool feature. Agent research được predict và search. Coordinator không có MCP tool.
- A2A: chỉ coordinator gọi hai agent.
- NetworkPolicy: pod agent chỉ ra gateway. Pod model server chỉ nhận traffic từ llm-d router và gateway.

## Dữ liệu

Corpus là text section của 10-K, có `filed_at` thật. Seed nằm ngoài repo: năm file `AAPL`, `NVDA`, `MSFT`, `AMZN`, `GOOGL`, **638** chunk. Key trong JSON chỉ có `ticker`, `form`, `business`, `risk_factors`, `mda`. Không có ngày nộp. Năm in trong câu “2026 Form 10-K” không được dùng làm `filed_at`.

Manifest bắt buộc trước khi embed: `ticker`, `form`, `filed_at` có timezone, `source_uri`, `content_sha256`.

| Đối tượng | Grain | Ai đọc |
|---|---|---|
| `lakehouse.bronze.raw_sec_filing_sections` | Một section của một filing | Airflow ingest |
| `lakehouse.silver.stg_filing_sections` | Section đã validate | Airflow |
| `lakehouse.gold.feat_document_chunks` | Một chunk. `event_timestamp` = `filed_at`. `created` = lúc embed | Feast offline, sổ ghi |
| `quant_dw.doc_chunk_catalog` | Cùng chunk, `ORDER BY (ticker_symbol, chunk_id)` | MCP search |

Chunk theo section: 200 từ, overlap 20, prefix `Ticker | Section | Content`. Version chunker và id model embedding là cột trên dòng feature.

`META` và `TSLA` không có filing trong seed. Ticker không có dòng trong catalog trả `NOT_FOUND`.

## Retrieval: ba thao tác khác nhau

`get_online_features` chỉ tải dòng theo entity key. Với chunk, key là `chunk_id`. Feast không có `WHERE ticker_symbol = 'AAPL'` và không có similarity trên Redis. Không dựng secondary index hay Redis Query Engine lên layout key của Feast.

### Ghi

Airflow ghi `feat_document_chunks` lên Iceberg và đăng ký Feast, entity `chunk_id`. DataHub ghi lineage của đường này. Materialize Redis chỉ điền điểm đọc theo id. Bước materialize không phải search index.

### Tìm

Cùng DAG, sau khi Feast apply thành công, đồng bộ sang ClickHouse:

```sql
CREATE TABLE IF NOT EXISTS quant_dw.doc_chunk_catalog (
    chunk_id String,
    ticker_symbol LowCardinality(String),
    section_key LowCardinality(String),
    chunk_index UInt32,
    document_id String,
    chunk_text String,
    embedding Array(Float32),
    embedding_model LowCardinality(String),
    embedding_dim UInt16,
    event_timestamp DateTime64(3, 'UTC'),
    created DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(created)
ORDER BY (ticker_symbol, chunk_id);
```

`search_filing_chunks` chỉ làm các bước sau:

1. Từ chối lời gọi không có ticker. Coordinator xác định ticker trước khi gọi tool.
2. Lấy danh sách ứng viên bằng câu lệnh store thực thi được:

```sql
SELECT chunk_id, embedding, embedding_model, chunk_text,
       document_id, section_key, event_timestamp, created
FROM quant_dw.doc_chunk_catalog
WHERE ticker_symbol = {ticker:String}
```

3. Kết quả rỗng thì trả `NOT_FOUND`. Không tìm ticker khác.
4. Embed câu hỏi bằng `embedding_model` ghi trên các dòng đó.
5. Cosine trong process của MCP, chỉ trên danh sách vừa lấy. Trả top k từ chính kết quả đó, kèm `chunk_id`, snippet và freshness (`published_at` = `event_timestamp`, `ingested_at` = `created`).

Test phải thấy kết quả SQL trước khi chấm điểm, và phải thấy search không gọi `get_online_features`.

Đây là exact search trên một partition ticker, khoảng 100 đến 160 chunk với corpus seed. Index xấp xỉ, nếu thêm sau, vẫn được nuôi từ catalog này và vẫn trả `chunk_id`. Index đó không thay sổ ghi Feast và không chạy trong Feast Redis.

### Điểm đọc

`get_chunk(chunk_id)` gọi `get_online_features` với đúng một key. Caller đã biết id. Đường này không tìm lân cận và không lọc ticker.

Feature kỹ thuật vẫn dùng Feast theo entity ticker. View đó vốn thiết kế theo ticker. Đó không phải vector search.

## Cái mang từ agent_e2e

Nguồn đối chiếu: `/Users/nguyenbuihoanglong/Desktop/FSDS/edai10/phase2/l1_llm_rag/agent_e2e`.

| Mẫu trong agent_e2e | Quyết định | Chỗ đứng trong quant_edai |
|---|---|---|
| Chunk theo section, overlap, prefix Ticker \| Section | Giữ thuật toán | Job trong DAG, version ghi trên `feat_document_chunks` |
| Qdrant + Tantivy + RRF, fallback đọc file JSON | Không dùng làm đường search | ClickHouse catalog liệt kê `chunk_id`, cosine trong MCP. Lỗi trả `ResearchError` |
| MCP stdio và Yahoo Finance | Không mang sang | Feast Redis theo ticker và KServe đã có |
| LangGraph fan-out, required và optional | Giữ luật điều phối | Prompt coordinator trên kagent |
| A2A JSON-RPC cổng 9999 | Không deploy | A2A qua agentgateway, một chiều từ coordinator |
| LLM factory Ollama, Groq, OpenAI, FakeList | Mock chỉ ở unit test | `ModelConfig` trỏ gateway, upstream là llm-d |

## Probe

Theo [Kubernetes pod probes](https://kubernetes.io/docs/concepts/workloads/pods/probes/): `startupProbe` tắt liveness và readiness cho đến khi container khởi động xong. Readiness quyết định pod có nằm trong Service hay không. Liveness chỉ restart khi process treo.

| Workload | Probe | Tín hiệu | Việc probe bảo vệ |
|---|---|---|---|
| vLLM / llm-d | startupProbe | `/health`, `failureThreshold` đủ cho lần tải weight | Kubelet không giết pod khi model chưa vào bộ nhớ |
| vLLM / llm-d | readinessProbe | `/v1/models` chứa model đã chọn | Rolling update không cắt traffic khi pod chưa sẵn sàng |
| vLLM / llm-d | livenessProbe | `/health`, chu kỳ dài | Chỉ restart khi process treo |
| agentgateway | readinessProbe | Upstream cluster healthy | Gateway không nhận request khi llm-d chưa ready |
| MCP FastAPI | livenessProbe | `/health`, không gọi Redis | Process sống |
| MCP FastAPI | readinessProbe | `/ready` kiểm tra Feast, KServe hoặc ClickHouse catalog | `helm upgrade --atomic` rollback nếu dependency chết |
| aregistry | readinessProbe | HTTP UI cổng 12121 trả trang catalog | Service expose xong mới tính là registry đã lên |
| kagent worker | readinessProbe | Endpoint ready của WorkerPool | Actor mới được đặt lên worker đã sẵn |

Helm MCP và agent dùng `maxUnavailable: 0`, `maxSurge: 1`, và `helm upgrade --atomic --wait`. Readiness không lên trong timeout thì release cũ được giữ.

## Mười ba phase

Điểm cộng lại: 4 + 6 + 1 + 2 + 2 + 2 + 2 + 4 + 8 + 6 + 2 = 39. L0 và L1 là cổng chặn, 0 điểm.

### L0 — Khóa hợp đồng (0 điểm)

Đã thực hiện trên tài liệu. `domain/quant/03_llm_agent_platform.md` là chuẩn bắt buộc. README, blueprint, tracker và implementation plan không còn ghi gateway, A2A, registry là optional.

- Cổng vào: chưa có runtime LLM.
- Xong khi: tài liệu mô tả Coordinator + 2 worker, search đọc ClickHouse catalog, Feast chỉ get theo `chunk_id`.
- Dừng nếu: tài liệu vẫn mô tả một agent, hoặc vẫn bắt tích hợp theo `research_agent` và tin synthetic.

### L1 — Đưa 10-K vào lakehouse (0 điểm, điều kiện của M2-07)

- Cổng vào: L0 xong. Corpus seed 5 file, 638 chunk, không có `filed_at`.
- Việc làm: tạo `raw_sec_filing_sections` và `stg_filing_sections`. Manifest có `ticker`, `form`, `filed_at`, `source_uri`, `sha256`. Không ghi body vào `fact_market_news`.
- Xong khi: ticker thuộc `dim_companies`, text section không rỗng, timestamp có timezone, hash trùng thì một dòng, `fact_market_news` và `paper_*` không đổi số dòng.
- Dừng nếu: đoán `filed_at` từ chữ trong thân bài, hoặc nhét 10-K vào bảng news.

### L2 — Feast ghi, ClickHouse tìm (4 điểm, M2-07, M2-08)

- Cổng vào: L1 có section hợp lệ và `filed_at` thật.
- Việc làm: chunker 200 từ, overlap 20. Iceberg `feat_document_chunks` đăng ký Feast, entity `chunk_id`. Redis chỉ để điểm đọc theo `chunk_id`. Cùng DAG đổ `quant_dw.doc_chunk_catalog`. Lineage DataHub từ bronze tới Feast.
- Xong khi: `SELECT WHERE ticker` trả đúng danh sách `chunk_id` trước khi cosine. Search không gọi `get_online_features`. `get_chunk(chunk_id)` mới gọi `get_online_features`. Ticker lạ trả rỗng và không quét ticker khác.
- Dừng nếu: search cosine trên Redis của Feast, hoặc không có câu SQL nào liệt kê `chunk_id`.

### L3 — llm-d và model riêng (6 điểm, M2-01, M2-02, M2-04)

Nguồn: [llm-d quickstart](https://llm-d.ai/docs/getting-started/quickstart).

- Cổng vào: cluster có Helm, kubectl, và CRD Gateway API Inference Extension.
- Việc làm: llm-d standalone router và vLLM. Model chung `Qwen2.5-7B-Instruct`, bật auto tool choice và parser `hermes`. Profile CPU là upstream khác phía sau cùng API.
- Xong khi: startupProbe chịu thời gian tải weight. `/v1/models` có đúng model. Một chat completion và một tool call. Có báo cáo tokens/s và TTFT đo được.
- Dừng nếu: `FakeListChatModel` hoặc Ollama trên Mac được dùng làm bằng chứng chấm.

Quickstart llm-d mặc định `Qwen3-32B`. Model đó chỉ được thay vào sau một lần đo riêng với parser tool của đúng bản vLLM. `ModelConfig` vẫn là một tên.

### L4 — Gateway trước LLM (1 điểm, M2-03)

Nguồn: [agentgateway](https://agentgateway.dev/).

- Cổng vào: L3 sẵn sàng sau probe.
- Việc làm: route OpenAI-compatible tới llm-d. API key, rate limit, timeout, retry. NetworkPolicy chặn gọi thẳng pod vLLM.
- Xong khi: thiếu key thì 401, vượt ngưỡng thì 429, đi qua gateway thì 200 và có access log. Gọi ClusterIP model server từ namespace agent thì bị từ chối.
- Dừng nếu: `ModelConfig` trỏ thẳng IP vLLM.

### L5 — Một ModelConfig (2 điểm, M2-05)

Nguồn: [kagent BYO OpenAI](https://kagent.dev/docs/kagent/supported-providers/byo-openai).

kagent luôn gửi `tools` với `tool_choice: auto`. vLLM thiếu hai cờ tool-call sẽ trả 400 cho mọi lượt agent.

- Cổng vào: L4 là URL duy nhất của LLM. Controller kagent đã có trong cluster vì `ModelConfig` là CR của kagent.
- Việc làm: một CR `quant-llm-global`, `provider: OpenAI`, `baseUrl` là gateway.
- Xong khi: ba tên agent dự kiến resolve cùng model và cùng `baseUrl`. Access log gateway thấy request.
- Dừng nếu: mỗi agent một `baseUrl` hoặc một model id khác nhau.

### L6 — Deploy aregistry (2 điểm, M2-06)

Nguồn: [aregistry](https://aregistry.ai/).

- Cổng vào: cluster đã có Helm. kagent controller đã cài từ L5.
- Việc làm:

```bash
helm install agentregistry \
  oci://ghcr.io/agentregistry-dev/agentregistry/charts/agentregistry \
  --namespace agentregistry --create-namespace
```

Expose Service. UI cổng **12121**. Registry MCP cổng **31313**.

- Xong khi: Helm release deployed, `kubectl get svc` thấy Service, HTTP tới UI trả trang catalog kể cả catalog rỗng, có ảnh chụp UI, `arctl get runtimes` có `kubernetes-default`.
- Dừng nếu: chỉ ghi port-forward trong ghi chú mà không có Service, hoặc UI không mở được.

Publish ba agent và prompt pin theo tag nằm ở L9, L10, L11. MLflow vẫn là registry của model tabular.

### L7 — Ba MCP server (2 điểm, M2-16)

- Cổng vào: Feast online và KServe v2 đã chạy. L2 trả `chunk_id` từ ClickHouse.
- Việc làm: `fetch_ticker_quant_features`, `predict_ticker_direction`, `search_filing_chunks`. FastAPI async, Pydantic, `/health` và `/ready`. Helm `maxUnavailable: 0`, `helm upgrade --atomic`. Search làm đúng mục tìm ở trên.
- Xong khi: ticker lạ trả `NOT_FOUND` và không bịa số. Spy xác nhận search không gọi `get_online_features`. Image hỏng thì Helm rollback.
- Dừng nếu: tool đọc file JSON local, nuốt exception, hoặc cosine trên Redis.

Nguồn deploy: [probes](https://kubernetes.io/docs/concepts/workloads/pods/probes/) và rolling update với `--atomic`.

### L8 — MCP gateway (2 điểm, M2-21)

- Cổng vào: L7 ba server healthy.
- Việc làm: một endpoint MCP phía trước ba server. Policy tool như mục kiến trúc.
- Xong khi: tool được phép thì 200, tool bị cấm thì deny, gọi Service MCP trực tiếp từ pod agent thì NetworkPolicy chặn.
- Dừng nếu: manifest agent còn URL MCP nội bộ.

### L9 — Agent features (4 điểm, M2-17, M2-18, M2-19)

- Cổng vào: L5, L6 và L8 xong. UI registry đã mở.
- Việc làm: kagent Agent, ít nhất 2 replica, KEDA, sandbox gVisor của Agent Substrate. Prompt lấy từ aregistry, pin theo tag. Publish blueprint.
- Xong khi: trace có một lần gọi MCP feature qua gateway, UI registry có agent, có scale-up khi tải tăng, sandbox không mở egress ngoài gateway.
- Dừng nếu: prompt hard-code trong image, hoặc một replica được coi là xong.

Nguồn scale: [KEDA](https://keda.sh/). Sandbox theo [Agent Substrate](https://kagent.dev/docs/kagent/1.x/about/architecture/agent-substrate/). Link `kagent.dev/docs/kagent/examples/agent-sandbox` trong Excel hiện trả 404. Chỗ đang có tài liệu là trang Agent Substrate. MCP Deployment vẫn cần `securityContext` riêng: non-root, read-only root, drop capability.

### L10 — Agent research (8 điểm, M2-20)

- Cổng vào: L9 đã chứng minh mẫu deploy.
- Việc làm: cùng mẫu replica, KEDA, sandbox, registry. Hai tool: KServe predict và search filing. Câu trả lời kèm citation và freshness.
- Xong khi: query fixture trả đúng `chunk_id`. Retrieval rỗng thì `ResearchError`, không bịa đoạn 10-K. Predict đúng schema KServe v2.
- Dừng nếu: câu trả lời không có citation, hoặc trộn headline synthetic vào ngữ cảnh 10-K.

### L11 — A2A và coordinator (6 điểm, M2-22, M2-23, M2-24)

- Cổng vào: L9 và L10 đã đăng ký và trả lời độc lập.
- Việc làm: coordinator nhiều replica, KEDA, cùng `ModelConfig`. A2A chỉ coordinator tới hai agent. Memo nhiều phần.
- Xong khi: một câu hỏi tạo hai nhánh A2A. Agent features chết thì memo ghi thiếu dữ liệu và không điền số. Registry có coordinator.
- Dừng nếu: LangGraph trong pod là control plane, hoặc còn A2A JSON-RPC cổng 9999.

### L12 — Substrate warmup (2 điểm, M2-25)

Nguồn: [Agent Substrate](https://kagent.dev/docs/kagent/1.x/about/architecture/agent-substrate/).

- Cổng vào: L11 trả memo trên gateway.
- Việc làm: WorkerPool giữ worker sẵn. Actor rảnh thì snapshot và nhường chỗ. Model server `minReplicas: 1` để weight ở lại bộ nhớ.
- Xong khi: số session đồng thời lớn hơn số worker đang chạy. Session sau resume từ snapshot. Log cho thấy weight đã load trước request người dùng.
- Dừng nếu: một script Python preload được tính là warm standby của rubric.

## Ngoài 39 điểm này

CI, NGINX ingress, Terraform, Ansible, Prometheus, A/B hai model và Vault nằm ở phần sau của sheet `edai-2`. L3 và L11 cần để lại metric token, TTFT, số lần gọi agent và số lần tool lỗi, để phần observability khỏi phải đục lại sau.

UI chấm điểm của agent là kagent UI, sau khi aregistry đã expose và mở được. Streamlit có thể gọi coordinator qua gateway ở một việc sau, không thay bề mặt chấm điểm.
