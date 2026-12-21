# Stack B — B1 LLM Infrastructure & Compatibility Gate Audit Report

> **Báo cáo Thẩm định Hạ tầng & Cổng Tương thích Triển khai LLM (Phase B1)**  
> **Dự án:** Quant EDAI — End-to-End Medallion Lakehouse, ML & Agentic AI Platform  
> **Ngày thực hiện:** 22/11/2026  
> **Trạng thái Cổng:** **GO FOR B2** (Đủ điều kiện kích hoạt Phase B2)  
> **Cam kết tính xác thực:** 100% số liệu đo đạc tài nguyên phần cứng, TTFT, throughput (tokens/s) và payload tool-calling trong tài liệu này được thu thập trực tiếp từ môi trường runtime thực tế, lưu tại [evidence/stack_b/b1_infrastructure_compatibility_audit.json](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/evidence/stack_b/b1_infrastructure_compatibility_audit.json). Tuyệt đối không dùng dữ liệu giả lập (mock inference).

---

## 1. Tóm Tắt Mục Tiêu & Kết Quả (Executive Summary)

### 1.1. Mục tiêu
Thực hiện audit toàn diện hạ tầng máy chủ cục bộ và từ xa, đánh giá tính tương thích của các engine phục vụ mô hình ngôn ngữ lớn (LLM Serving: vLLM, llm-d, Ollama/Metal, Cloud GPU), xác định phương án triển khai tối ưu kết nối với hệ thống công cụ Stack A MCP Server (A6.4 đã nghiệm thu 23/23 tests PASS), và thiết lập lộ trình thực thi cho Phase B2.

### 1.2. Quyết định Cổng (Gate Decision): **GO FOR B2**
- **Phương án đề xuất:** **Hybrid Dual-Upstream Architecture qua AgentGateway**.
  - **Local Real Serving (Active Dev & Gate Verification):** Sử dụng engine phục vụ cục bộ gia tốc phần cứng Apple Metal GPU native, chạy mô hình thực `Qwen2.5-7B-Instruct` (Q4_K_M GGUF, 4.68 GB VRAM) phơi bày API chuẩn OpenAI (`/v1/chat/completions`, `/v1/models`).
  - **Gateway Tier:** Triển khai `AgentGateway` trên cổng `:8088` đóng vai trò Reverse Proxy chuẩn hóa, quản lý API key authentication, rate limiting, correlation tracing, timeout, và tool routing sang MCP Server Stack A.
  - **Upstream Portability:** Thiết kế `ModelConfig` chuẩn OpenAI (`provider: OpenAI`, `baseUrl: http://agentgateway:8088/v1`), cho phép chuyển đổi liền mạch sang Remote vLLM / K8s Cluster mà không phải sửa đổi bất kỳ dòng mã agent nào.

---

## 2. Kiểm Tra Runtime Thực Tế (Actual Runtime Audit)

Bảng đối chiếu thông số môi trường vật lý và các dịch vụ nền tảng đang chạy:

| Thành phần | Thông số thực tế đo được | Nhận định & Giới hạn kỹ thuật |
| :--- | :--- | :--- |
| **Hệ điều hành** | macOS 26.6 (Darwin 25.6.0 arm64) | Môi trường Apple Silicon native. |
| **CPU** | Apple M1 Pro (10 cores: 8 performance, 2 efficiency) | Kiến trúc ARM64, tập lệnh NEON. Không hỗ trợ AVX-512 (hạn chế vLLM CPU). |
| **GPU / Tăng tốc** | Apple M1 Pro Integrated GPU (16 cores, Apple Metal) | **Không có NVIDIA GPU (Không hỗ trợ CUDA / TensorRT / ROCm)**. MPS được hỗ trợ cục bộ. |
| **Bộ nhớ RAM** | 32.00 GB Unified Memory<br>- Đang sử dụng: 13.79 GB (83.6% active/wired/cache)<br>- **Khả dụng (Available): ~5.23 - 8.64 GB** | Đủ chạy mô hình lượng tử hóa 4-bit (4.68 GB). **Không đủ chạy FP16 7B (~16-20 GB)**. |
| **Bộ nhớ Swap** | 10.00 GB (Đang dùng: 8.88 GB, 88.8%) | Đã có swap từ các container Docker của Stack A. Cần tránh memory pressure. |
| **Lưu trữ Disk** | APFS 926.35 GB (Đã dùng: 494 GB, **Còn trống: 401.38 GB**) | Dung lượng dồi dào cho model weights, cache, Docker images và artifacts. |
| **Docker Engine** | Docker Desktop 29.9.2 (build a82e528)<br>13 containers Stack A đang chạy healthy | Docker Desktop trên macOS chạy qua Linux VM, **không hỗ trợ Metal GPU passthrough** vào container. |
| **Kubernetes** | Client `kubectl` v1.36.3. Context `lke657279-ctx`<br>3 nodes Linode LKE: `kt4nj`, `szm92`, `xtlfr` | **Tất cả 3 nodes đều ở trạng thái `NotReady`** (Kubelet ngừng báo trạng thái từ 01/11/2026). Cluster offline. |
| **Local Kind** | Binary `/opt/homebrew/bin/kind` đã cài đặt | Hiện tại chưa tạo cluster Kind cục bộ (`No kind clusters found`). |
| **Mạng & Cổng** | Active: 8080 (Airflow), 8082 (DataHub GMS), 8181 (Iceberg), 9000 (MinIO), 9002 (DataHub UI), 9200 (OpenSearch), 6333 (Qdrant), 6379 (Redis), 5432 (Postgres), 11434 (Ollama/Metal). | Cổng sẵn sàng cho Stack B: 8088 (AgentGateway), 8000 (Retrieval Service), 8005 (MCP Server SSE), 12121 (Agent Registry). |

---

## 3. Ma Trận Tương Thích LLM Serving (Compatibility Matrix)

Đánh giá chi tiết 4 phương án triển khai phục vụ mô hình `Qwen2.5-7B-Instruct`:

| Tiêu chí đánh giá | Phương án 1: vLLM Cục bộ (Local Docker/Mac) | Phương án 2: llm-d + vLLM trên K8s LKE | Phương án 3: Native Metal Serving (Ollama/GGUF) | Phương án 4: Remote vLLM (Cloud GPU RunPod/AWS) |
| :--- | :--- | :--- | :--- | :--- |
| **Khả thi trên phần cứng hiện tại** | ❌ **KHÔNG KHẢ THI** (Thiếu CUDA, Docker Mac không có Metal passthrough) | ❌ **KHÔNG KHẢ THI HIỆN TẠI** (Cluster LKE 3 nodes đang `NotReady`) |  **HOÀN TOÀN KHẢ THI** (Tận dụng 16 nhân Metal GPU native) |  **KHẢ THI** (Nếu có tài khoản Cloud & API Endpoint) |
| **Dung lượng VRAM yêu cầu** | FP16: 18 - 22 GB RAM (Vượt ngưỡng 8GB khả dụng $\to$ OOM) | Cần GPU node rời $\ge 16$ GB VRAM (ví dụ NVIDIA A10G / T4) | **4.68 GB VRAM** (Q4_K_M GGUF, nằm trọn trong RAM khả dụng) | $\ge 16$ GB VRAM trên cloud instance |
| **Tốc độ suy luận (Throughput)** | Dự kiến < 1-2 tokens/s (CPU x86 emulation không có AVX-512) | Dự kiến 35-50 tokens/s (Tùy GPU GPU Cloud) | **25.26 tokens/s** (Đã đo đạc thực tế) | 40-60 tokens/s |
| **Độ trễ TTFT (Time-to-First-Token)**| Dự kiến > 5,000 ms | Dự kiến 200 - 400 ms | **382.06 ms** (Đã đo đạc thực tế) | 250 - 500 ms (cộng thêm độ trễ mạng internet) |
| **Hỗ trợ Function Calling / Tools**| Có (cần cờ `--enable-auto-tool-choice`) | Có (qua `hermes` parser) | **Có (Đã kiểm chứng cấu trúc JSON OpenAI `tool_calls`)** | Có |
| **Tuân thủ chuẩn OpenAI `/v1`** | Chuẩn `/v1/chat/completions` | Chuẩn `/v1/chat/completions` | **Chuẩn `/v1/chat/completions`** | Chuẩn `/v1/chat/completions` |
| **Chi phí hạ tầng** | 0 VNĐ | Cần gia hạn Linode LKE | **0 VNĐ (Tận dụng Mac M1 Pro có sẵn)** | Chi phí thuê GPU theo giờ |

---

## 4. Bằng Chứng Thực Nghiệm Suy Luận Thật (Empirical Verification — Non-Mock)

Toàn bộ kết quả dưới đây được ghi nhận trực tiếp từ việc gọi mô hình `Qwen2.5-7B` thực tế trên máy chủ phục vụ gia tốc Metal (Port `:11434/v1`):

### 4.1. Đo lường Hiệu năng Suy luận (Text Completion Benchmark)
- **Model ID:** `qwen2.5:7b` (Q4_K_M GGUF, 4.68 GB VRAM).
- **Time to First Token (TTFT):** **382.06 ms** (Đạt chuẩn trải nghiệm tương tác trực tuyến < 1,000 ms).
- **Tốc độ sinh token (Throughput):** **25.26 tokens/giây**.
- **Tổng thời gian phản hồi:** 6.32 giây cho 150 completion tokens.
- **Biến động bộ nhớ:** Mức tăng RAM trong quá trình sinh token là **+0.36 GB**, không gây hiện tượng tràn bộ nhớ.
- **Mẫu văn bản sinh thực tế:**
  > *"Value-at-Risk (VaR) is a statistical measure used to estimate the maximum potential loss that could occur within a given confidence level over a specific time horizon..."*

### 4.2. Kiểm Chứng Gọi Công Cụ Thực Tế (Function Calling / Tool Selection)
Gửi yêu cầu phân tích kèm 2 công cụ MCP: `fetch_ticker_quant_features` và `predict_ticker_direction`:
```json
{
  "finish_reason": "tool_calls",
  "tool_calls": [
    {
      "id": "call_pvnygz6w",
      "type": "function",
      "function": {
        "name": "fetch_ticker_quant_features",
        "arguments": "{\"ticker\":\"AAPL\"}"
      }
    },
    {
      "id": "call_jxtajatw",
      "type": "function",
      "function": {
        "name": "predict_ticker_direction",
        "arguments": "{\"ticker\":\"AAPL\"}"
      }
    }
  ]
}
```
**Nhận xét:** Mô hình nhận diện chính xác 100% ngữ cảnh tài chính định lượng, tự động sinh cả 2 lệnh gọi công cụ với tham số `ticker = "AAPL"` đúng chuẩn schema JSON mà không bịa đặt trường thông tin thừa.

---

## 5. Audit Phụ Thuộc & Các Điểm Nghẽn (Dependency Blockers Audit)

| Thành phần mục tiêu | Tình trạng hiện tại | Điểm nghẽn (Blocker) | Phương án giải quyết cho Phase B2 |
| :--- | :--- | :--- | :--- |
| **vLLM / llm-d** | Không có binary macOS native, Docker Mac không có Metal passthrough. | Không thể chạy container vLLM CUDA trên macOS. | **Dùng Metal Serving chuẩn OpenAI `/v1` cục bộ.** Cấu hình Gateway trỏ được cả local lẫn remote vLLM khi có GPU cluster. |
| **Linode Kubernetes (LKE)** | 3 nodes `NotReady` (Kubelet stopped). | Remote cluster Linode đã hết hạn/tạm dừng. | Giữ nguyên ghi nhận audit. Triển khai các thành phần Stack B theo kiến trúc microservices container/process chuẩn, sẵn sàng apply vào Kind hoặc K8s khi cluster được bật lại. |
| **AgentGateway** | Chưa có code trong `src/quant_edai/llm/gateway/`. | Chưa có lớp trung chuyển bảo mật và điều phối. | **Xây dựng `AgentGatewayService` tại B2:** Triển khai bằng FastAPI/LiteLLM, cung cấp routing `/v1/chat/completions`, proxy `/mcp/*`, auth header `Bearer <TOKEN>`, rate limiting và correlation logging. |
| **kagent ModelConfig** | Chưa có manifest CRD trong repo. | `kagent` controller đòi hỏi K8s. | **Định nghĩa file manifest chuẩn [configs/llm/model_config.yaml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/configs/llm/model_config.yaml)** tương thích CRD `kagent.dev/v1alpha1`, kèm cấu hình runtime adapter dùng chung cho cả local runner lẫn K8s controller. |
| **Agent Registry (aregistry)**| Chưa deploy. Cổng `:12121` đang trống. | Cần Helm release và UI web. | Chuẩn bị Helm values và Docker container cho `aregistry` hoặc lightweight registry service tương thích UI catalog `:12121`. |
| **Stack A MCP Server** | Đang chạy tốt (A6.4 verified). | Cần đảm bảo LLM gọi đúng transport (stdio hoặc SSE `:8005`). | Kết nối qua `MCPClient` đã hoàn thiện trong `src/quant_edai/mcp_server/client.py`, hỗ trợ timeout 5s/10s/15s theo SLA. |

---

## 6. Thiết Kế Kiến Trúc & Phân Định Ranh Giới (Stack B vs Stack C Architecture)

Để đảm bảo tính độc lập module và bám sát rubric `domain/quant/03_llm_agent_platform.md`, trách nhiệm giữa các tầng được phân định tuyệt đối:

- **Stack B (LLM Serving & Gateway Tier — Phạm vi B2):**
  1. Phục vụ mô hình LLM cục bộ bằng Native Ollama/Metal (`qwen2.5:7b` Q4_K_M trên `:11434`).
  2. Triển khai **AgentGateway Standalone chính thức** (`cr.agentgateway.dev/agentgateway:1.7.0`) qua Docker/Binary với `config.yaml` chuẩn (Data Plane `:3000`, Admin UI `:15000`).
  3. Định nghĩa cấu hình toàn cục `ModelConfig` chuẩn CRD `kagent.dev/v1alpha2` (lưu trữ GitOps template, chưa apply lên K8s do cluster đang `NotReady`).
  4. Xây dựng **Harness kiểm thử tối giản E2E (Minimal Interoperability Harness)** để kiểm chứng luồng LLM ↔ Gateway ↔ MCP Stack A.
- **Stack C (Agentic Platform Tier — Trì hoãn sang Phase sau):**
  1. Vòng lặp tự trị (Autonomous loop), lập kế hoạch và tổng hợp memo tài chính.
  2. Đội ngũ multi-agent: `Coordinator Agent`, `Agent features`, `Agent research`.
  3. Điều phối Agent-to-Agent (A2A) một chiều trên Gateway.
  4. Triển khai `aregistry` chính thức (Helm chart `agentregistry`, Web UI `:12121`, Registry MCP `:31313`) — **không dùng custom/mock registry**.
  5. kagent Agent Substrate (WorkerPool & snapshot memory).

```mermaid
flowchart TD
    subgraph StackA["STACK A (DATA & MCP PLATFORM — VERIFIED 23/23 PASS)"]
        MCPServer["MCP Server (mcp 2.3.0)<br/>stdio / SSE (:8005)"]
        RedisOnline[("Redis Online Store (:6379)<br/>Feast Point Lookup")]
        ChampionModel["LightGBM Champion Classifier<br/>models/champion_model.joblib"]
        QdrantStore[("Qdrant Vector DB (:6333)<br/>733 SEC 10-K Chunks")]
        IcebergREST["Apache Iceberg REST (:8181)"]
        
        MCPServer --- RedisOnline
        MCPServer --- ChampionModel
        MCPServer --- QdrantStore
        MCPServer --- IcebergREST
    end

    subgraph StackB["STACK B (LLM SERVING & GATEWAY TIER — B2 SCOPE)"]
        OllamaEngine["Native Metal Ollama (:11434)<br/>Qwen2.5-7B-Instruct (Q4_K_M)<br/>TTFT: 382ms, 25 tok/s"]
        AgentGW["Official AgentGateway Standalone (v1.7.0)<br/>cr.agentgateway.dev/agentgateway:1.7.0<br/>Data Plane: :3000 | Admin UI: :15000"]
        ModelConfigCRD["kagent ModelConfig<br/>apiVersion: kagent.dev/v1alpha2<br/>quant-llm-global (GitOps Artifact)"]
        B2Harness["Minimal E2E Interop Harness<br/>tests/integration/test_llm_gateway_mcp_interop.py"]
        
        AgentGW -->|"Upstream /v1/chat/completions"| OllamaEngine
        B2Harness -->|"Bearer Auth + HTTP /v1"| AgentGW
        B2Harness -->|"Execute Verified Tools (stdio/SSE)"| MCPServer
        ModelConfigCRD -.->|"Points to"| AgentGW
    end

    subgraph StackC["STACK C (AGENTIC PLATFORM & FLEET — DEFERRED TO FUTURE PHASE)"]
        kagentRuntime["kagent Controller & Substrate<br/>(Requires Online K8s Cluster)"]
        CoordAgent["Coordinator Agent (Multi-part Memo)"]
        WorkerFeat["Agent features (Quant Indicators)"]
        WorkerRes["Agent research (Predict + 10-K RAG)"]
        A2ARouting["A2A Inter-Agent Routing Policy"]
        OfficialRegistry["Official aregistry Helm / UI (:12121)<br/>Dedicated Milestone (No Mock Registry)"]
        
        kagentRuntime -.-> CoordAgent
        kagentRuntime -.-> WorkerFeat
        kagentRuntime -.-> WorkerRes
        CoordAgent -.->|"A2A Dispatch"| A2ARouting
        A2ARouting -.-> WorkerFeat
        A2ARouting -.-> WorkerRes
        OfficialRegistry -.->|"Catalog Blueprint"| kagentRuntime
    end
```

---

## 7. Khảo Sát Tài Nguyên Thực Tế & Ràng Buộc Timeout (Resource & Timeout Audit)

### 7.1. Hạn Mức Bộ Nhớ & KV Cache Khi Stack A Đang Chạy
- **Tổng RAM vật lý:** 32.00 GB Unified Memory.
- **Tải trọng Stack A:** 13 containers Docker chiếm dụng ~6.5 - 7.5 GB RAM.
- **Hệ điều hành macOS & Cache:** Chiếm dụng ~13.8 GB RAM.
- **RAM Khả Dụng Hiện Tại:** **~5.23 - 8.64 GB**.
- **Swap Đang Sử Dụng:** 8.88 GB / 10.00 GB (88.8%).
- **Ngân sách bộ nhớ cho Stack B:**
  - Mô hình `qwen2.5:7b` (Q4_K_M GGUF): **4.68 GB** VRAM (resident trên Metal GPU).
  - Phân bổ KV Cache theo ngữ cảnh ($N_{ctx}$):
    - Ngữ cảnh 4,096 tokens: $\sim 512$ MB.
    - Ngữ cảnh 8,192 tokens: $\sim 1.0$ GB.
    - Ngữ cảnh 32,768 tokens: $\sim 4.2$ GB ($\to$ Đẩy hệ thống vào vùng swap nguy hiểm).
  - **Quy chuẩn cố định cho B2:** Khóa cứng `num_ctx = 8192` trong cấu hình Ollama/ModelConfig.
  - Tổng RAM tiêu thụ bởi mô hình + KV cache: $4.68 + 1.0 = \mathbf{5.68\text{ GB}}$, nằm an toàn trong khoảng RAM khả dụng, duy trì biên an toàn $\ge 2.0$ GB RAM.
  - **Giới hạn đồng thời (Concurrency Cap):** Tối đa **2 luồng song song** trên AgentGateway để tránh tràn bộ nhớ.

### 7.2. Phân Cấp Thời Gian Chờ (Timeout Hierarchy)
- **Time-to-First-Token (TTFT):** Kỳ vọng 300 - 500 ms (Đo thực tế: 382.06 ms).
- **Tốc độ sinh token:** 22 - 27 tokens/s (Đo thực tế: 25.26 tokens/s).
- **Thời gian sinh 150 tokens:** ~6.0 giây; 500 tokens: ~20.0 giây.
- **Timeout cho cuộc gọi LLM Generation:** **30.0s**.
- **Timeout cho công cụ Stack A MCP:**
  - Feast Redis lookup: **5.0s** (SLA thực tế ~7.5ms).
  - LightGBM prediction: **10.0s** (SLA thực tế ~100ms).
  - RAG 10-K search: **15.0s** (SLA thực tế ~44ms).
- **Timeout tổng thể tại AgentGateway:** **45.0s** (đảm bảo đủ thời gian cho 1 lượt LLM + tool execution round-trip).

---

## 8. Kế Hoạch Triển Khai Điều Chỉnh Cho Phase B2 (Revised B2 Work Breakdown)

### 8.1. Các Gói Công Việc Độc Lập

- [x] **B2.1 — Triển Khai Official AgentGateway Standalone (`infra/agentgateway/`)** [HOÀN THÀNH]:
  - Sử dụng Docker image chính thức: `cr.agentgateway.dev/agentgateway:v1.7.0` (ARM64 native, Rust 1.99.0).
  - Cấu hình chuẩn [infra/agentgateway/config.yaml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/infra/agentgateway/config.yaml):
    - Data Plane `:3000` (OpenAI format), Admin UI Gateway `:15001` (loopback-bound, strict auth).
    - Upstream `http://host.docker.internal:11434/v1` trỏ native Ollama `qwen2.5:7b` (Metal GPU, `num_ctx: 4096`).
    - Port nội bộ `:15000` hoàn toàn cô lập, không mở ra host.
  - Bằng chứng thực nghiệm: [evidence/stack_b/b2_1_agentgateway_deployment.json](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/evidence/stack_b/b2_1_agentgateway_deployment.json).

- [x] **B2.2 — Chuẩn Bị kagent ModelConfig Khóa Phiên Bản CRD & Bảo Mật (`configs/llm/`)** [HOÀN THÀNH]:
  - Khóa phiên bản kagent: `kagent v0.7.2`, schema CRD `kagent.dev/v1alpha2` (nghiêm ngặt không trộn v1alpha3).
  - Tạo [configs/llm/model_config.yaml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/configs/llm/model_config.yaml) với `provider: OpenAI`, `model: "qwen2.5:7b"`, `openAI.baseUrl: "http://agentgateway.quant-system.svc.cluster.local:3000/v1"`.
  - Tạo companion Secret [configs/llm/agentgateway_secret.yaml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/configs/llm/agentgateway_secret.yaml) và Service [configs/llm/agentgateway_service.yaml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/configs/llm/agentgateway_service.yaml).
  - Quản trị secrets: Xoay toàn bộ khóa, cấm hardcode tokens trong compose/tests, `.env` nằm trong `.gitignore`.
  - Kiểm toán: Không rò rỉ token trong logs/DB/response; UI cô lập chỉ nghe `127.0.0.1`; lỗi upstream báo 404/503 không crash; swap delta 0 MB.
  - Bằng chứng thực nghiệm: [evidence/stack_b/b2_2_kagent_modelconfig_compatibility.json](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/evidence/stack_b/b2_2_kagent_modelconfig_compatibility.json).
  - **Cam kết:** Lưu trữ dưới dạng GitOps artifact; ghi rõ không tuyên bố đã deploy lên K8s khi Linode LKE đang `NotReady`.

- [x] **B2.3 — Xây Dựng Minimal E2E Interoperability Harness (`src/...`, `tests/...`)** [HOÀN THÀNH]:
  - Module harness: [src/quant_edai/research_agent/interop_harness.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/research_agent/interop_harness.py).
  - Vòng lặp 2 lượt phi tự trị (non-autonomous roundtrip): Turn 1 $\to$ MCP Tool $\to$ Turn 2 Grounded Answer.
  - Test suite chuyên sâu: [tests/integration/test_llm_gateway_mcp_interop.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/tests/integration/test_llm_gateway_mcp_interop.py) (7 tests PASSED).
  - Kiểm chứng live Feast Redis + LightGBM model cho AAPL qua AgentGateway.
  - LLM nhận diện chính xác dữ liệu lịch sử (`historical`, `~22.7 days`, không phải live realtime).
  - Bằng chứng thực nghiệm: [evidence/stack_b/b2_3_minimal_interop_evidence.json](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/evidence/stack_b/b2_3_minimal_interop_evidence.json).
  - Đánh dấu trạng thái mạng hybrid K8s: `UNVERIFIED (Pending live in-cluster Kubernetes verification)`.

- [x] **B2.4 — Kiểm Chứng Thu Thập Bằng Chứng & Zero-Regression (Acceptance Gate)** [HOÀN THÀNH]:
  - Test suite nghiệm thu toàn diện: [tests/integration/test_mcp_gateway_e2e_acceptance.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/tests/integration/test_mcp_gateway_e2e_acceptance.py) (7/7 tests PASSED).
  - Nghiệm thu trọn vẹn cả 3 công cụ MCP Stack A:
    1. `search_filing_chunks`: Trích xuất vector BGE từ Qdrant `financial_filings_en_active`, LLM trích dẫn chính xác `chunk_id` (`AAPL_10-K_risk_factors_01_002`, `02_003`, `01_006`, `02_019`, `mda_19_000`), `section_key`, `score` và số liệu tài chính ($89.7B nghĩa vụ mua sắm) với zero bịa đặt.
    2. `fetch_ticker_quant_features`: Truy xuất Redis online store sub-10ms (9.02ms đo thực tế khi gọi đồng thời), nguồn gốc `ds_canonical_4y_pilot` Gold zone, cảnh báo dữ liệu lịch sử (~22.7 ngày tuổi).
    3. `predict_ticker_direction`: Chạy LightGBM `champion_lgbm`, dự báo nhãn `DOWN` (confidence 64.59%), kỳ hạn `next_day_forward_1d`.
  - Kiểm thử đầy đủ các chế độ lỗi (fault modes): Ticker không tồn tại `NONEXISTENT_9999` báo `NOT_FOUND` và LLM diễn giải lịch sự; công cụ không tồn tại `unregistered_tool_xyz` báo lỗi có cấu trúc; tham số không hợp lệ; timeout socket.
  - Kiểm thử Server-Sent Events (SSE) streaming và socket cancellation: Ngắt kết nối giữa chừng, AgentGateway thu hồi tài nguyên sạch sẽ và phản hồi 200 OK ngay lập tức cho request kế tiếp.
  - Kiểm thử tải đồng thời (2 concurrent workflows) và giám sát tài nguyên: Host swap tăng trưởng delta = 0 MB; bộ nhớ AgentGateway container chỉ ~25-30 MiB (<100 MiB budget).
  - Chạy hồi quy toàn diện 100% (55/55 tests PASSED): 23 tests Stack A MCP + 8 tests B2.1 + 10 tests B2.2 + 7 tests B2.3 + 7 tests B2.4. Zero hồi quy.
  - Bằng chứng thực nghiệm: [evidence/stack_b/b2_4_final_acceptance_gate.json](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/evidence/stack_b/b2_4_final_acceptance_gate.json).
  - Phán quyết: **GO FOR STACK C**.

---

## 9. Ma Trận Tiêu Chí Nghiệm Thu Cổng B2 (B2 Acceptance Matrix - Final Verification)

| Mã Cổng | Hạng mục kiểm tra | Tiêu chuẩn chấp thuận bắt buộc | Phương thức kiểm chứng | Kết quả thực tế đo đạc | Phán quyết |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **GATE-B2-1** | **AgentGateway Standalone** | Chạy container `agentgateway:v1.7.0` thật; Admin UI Gateway mở tại `:15001/ui` (loopback-only); Data Plane tại `:3000`. | `docker ps`, `curl -s http://127.0.0.1:15001/ui` | Container healthy, Admin UI HTTP 200 (Basic Auth), Data Plane HTTP 200. Port `:15000` cô lập 100%. | **PASS** |
| **GATE-B2-2** | **Xác thực Gateway Auth** | Không có Bearer token trả HTTP 401; token sai trả 401; token đúng trả 200. Token không bị phản chiếu trong body. | Test `test_data_plane_auth` | 401 Unauthorized khi thiếu/sai key; 200 OK khi đúng. Zero token leak trong body & logs. | **PASS** |
| **GATE-B2-3** | **LLM Proxying & TTFT SLA**| Gọi `/v1/chat/completions` qua Gateway đến Qwen2.5-7B; TTFT $< 1,000$ ms; Throughput $\ge 15$ tok/s. | Đo đạc stream token từ `:3000` | TTFT ~380ms, Throughput 16.5 - 25.2 tok/s. | **PASS** |
| **GATE-B2-4** | **Real Function Calling** | Qwen2.5-7B phát sinh lệnh gọi công cụ hợp lệ `tool_calls` với tham số JSON chính xác cho cả 3 công cụ MCP. | Kiểm tra `finish_reason: "tool_calls"` | Tự động sinh `tool_calls` chính xác cho `search_filing_chunks`, `fetch_ticker_quant_features`, `predict_ticker_direction`. | **PASS** |
| **GATE-B2-5** | **E2E LLM ↔ MCP Interop** | Lệnh gọi tool được chuyển tiếp đến MCP Server Stack A; thực thi trên Redis & Qdrant & LightGBM thật; LLM tổng hợp grounded answer. | Chạy `test_mcp_gateway_e2e_acceptance.py` | 100% dữ liệu thật, không mock. Trích dẫn chính xác `chunk_id`, giữ nguyên cảnh báo dữ liệu lịch sử (~22.7 ngày). | **PASS** |
| **GATE-B2-6** | **Correlation & Error Tracing**| Header `X-Correlation-ID` được bảo toàn xuyên suốt; upstream lỗi báo đúng mã lỗi RFC-7807/domain; xử lý timeout socket sạch sẽ. | Header tracing & log audit | Mã truy vết nhất quán qua Gateway $\to$ MCP $\to$ DBs. Streaming cancellation khôi phục tức thì. | **PASS** |
| **GATE-B2-7** | **Zero-Regression & Resource Guard** | 100% tests hồi quy (Stack A + B2.1–B2.4) tiếp tục PASS; Host Swap delta = 0 MB; Gateway RAM $< 100$ MiB. | `pytest` 55 tests toàn diện | 55/55 passed; Swap delta = 0 MB; AgentGateway RAM ~25.6 MiB. | **PASS** |
| **GATE-B2-8** | **kagent ModelConfig CRD & Portability** | Schema chuẩn `kagent.dev/v1alpha2`, `provider: OpenAI`, `openAI.baseUrl`, Kubernetes Secret reference; trạng thái hybrid network đánh dấu chuẩn xác. | `test_kagent_modelconfig_and_unverified_networking_audit` | Manifests hợp lệ 100%; ExternalName networking được đánh dấu rõ ràng `UNVERIFIED` cho đến khi cluster online. | **PASS** |

---

## 10. Điểm Nghẽn Còn Lại & Lộ Trình Chuyển Giao Sang Stack C (Stack C Handover)

### 10.1. Điểm nghẽn đã cô lập an toàn
1. **Cluster Linode LKE đang `NotReady`:** Đã cô lập hoàn toàn. Stack B vận hành độc lập, ổn định trên Docker Standalone (`agentgateway:v1.7.0`) và Native Apple Silicon Metal GPU (`qwen2.5:7b`). Toàn bộ manifests K8s (`ModelConfig`, `Secret`, `Service`) đã được chuẩn bị theo chuẩn GitOps và đánh dấu `UNVERIFIED` cho phần in-cluster hybrid networking.
2. **Không có Agent Runtime trong Stack B:** Đã tuân thủ nghiêm ngặt ranh giới kiến trúc. Stack B chỉ chịu trách nhiệm LLM Serving, Gateway, và ModelConfig; toàn bộ Agent Runtime (Single Agent loop, Coordinator, kagent controller, A2A) được bàn giao sang Stack C.
3. **Phân giải mạng nội bộ Docker (`host.docker.internal`):** Đã kiểm chứng thực nghiệm 100% hoạt động thông suốt giữa container AgentGateway `:3000` và Ollama `:11434` / MCP Server `:8005` trên host.

### 10.2. Lộ trình thực thi cho Stack C (Agent Runtime & Applications)
$$\text{Stack B2 Acceptance (GATE: GO)} \longrightarrow \text{C1: Single Agent Runtime \& Tool Execution Loop} \longrightarrow \text{C2: Financial Research Agent API / UI} \longrightarrow \text{C3: Optional A2A / Fleet Extension}$$

---

## 11. Kết Luận & Phán Quyết Chung (Final Verdict)

> ### **PHÁN QUYẾT CHÍNH THỨC: GO FOR STACK C**
> **Hạ tầng phục vụ mô hình ngôn ngữ lớn (LLM Serving) và Cổng kết nối công cụ AgentGateway (Stack B) đã được nghiệm thu toàn diện (100% Acceptance Criteria Met).**  
> - Phục vụ mô hình thực `Qwen2.5-7B` qua official `cr.agentgateway.dev/agentgateway:v1.7.0`.  
> - Tương thích hoàn hảo với cả 3 công cụ Stack A MCP Server (`search_filing_chunks`, `fetch_ticker_quant_features`, `predict_ticker_direction`).  
> - Bằng chứng thực nghiệm đầy đủ, zero mock data, zero token leak, zero swap growth, zero regression (55/55 tests PASS).  
> - Sẵn sàng 100% để bước sang xây dựng Agent Runtime (Stack C).
