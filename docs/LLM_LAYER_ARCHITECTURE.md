# Kiến Trúc Tầng LLM & RAG (LLM Layer Architecture - As-Built)

> **Tài liệu hiện trạng triển khai thực tế trong mã nguồn (As-Built Architecture)**  
> **Phiên bản:** A6.4 Production Ready (Final Integration & Acceptance Gate, P0 Feature Reconciliation, Stale Data Policy Enforcement, Full Stack A A1-A6.4 Regression 79/79 PASS)  
> **Cam kết tính xác thực:** 100% dữ liệu, số liệu đo lường, schemas và lệnh kiểm thử trong tài liệu này được trích xuất trực tiếp từ mã nguồn và các dịch vụ đang chạy thực tế trên hệ thống (Apache Iceberg REST, MinIO S3, Redis, Qdrant, FastAPI, DataHub GMS & Frontend, OpenSearch, Airflow, LightGBM, MCP Python SDK), **tuyệt đối không sử dụng mock data, dữ liệu cục bộ giả lập hay số liệu tự suy diễn**.

---

## 1. Sơ Đồ Luồng Kiến Trúc Tổng Quan (End-to-End Architecture Flow)

Tầng LLM trong hệ thống được thiết kế theo chuẩn **Kiến trúc Lục giác (Hexagonal Architecture / Ports & Adapters)** kết hợp quản trị dữ liệu tập trung (Data Governance), phân tách rạch ròi giữa tầng dữ liệu nền tảng (Data Foundation), tầng lưu trữ phục vụ truy xuất (Serving & Storage Stores), tầng dịch vụ truy xuất (Retrieval Service), tầng quản trị phả hệ và vòng đời chỉ mục (DataHub Lineage & Index Lifecycle), và tầng nghiệp vụ phân tích tài chính (Research Agent Core).

```mermaid
flowchart TD
    subgraph S1["1. NGUỒN DỮ LIỆU & KIỂM CHỨNG TOÀN VẸN (A1)"]
        RawJSON["5 File Form 10-K JSON Gốc<br/>AAPL, AMZN, GOOGL, MSFT, NVDA<br/>data/sec_filings/*.json"]
        ManifestAudit["Manifest & Hashing Engine<br/>manifest.py<br/>configs/seeds/filing_manifest.json"]
        RawJSON -->|"SHA-256 Hash and SEC CIK Match"| ManifestAudit
    end

    subgraph S2["2. MEDALLION LAKEHOUSE & DATA PIPELINE (A2 - A3)"]
        Bronze["Bronze Zone: raw_sec_filing_sections<br/>Iceberg Table: 15 rows thô<br/>filed_at, ingestion_timestamp"]
        Silver["Silver Zone: stg_filing_sections<br/>Iceberg Table: 15 rows đã chuẩn hóa<br/>Cleaned text, 235 subsections"]
        HChunker["Hierarchical Chunker 4 Cấp<br/>chunker.py v1.0.0-hierarchical-200-20<br/>Doc to Section to Subsection to Chunk"]
        Embedder["BGE Vector Embedder<br/>embedder.py BAAI/bge-small-en-v1.5<br/>Normalized 384d, Cosine Dot Product"]
        Gold["Gold Zone: feat_document_chunks<br/>Iceberg Table: 733 rows<br/>Snapshot: 5192720081250031668<br/>embedding ARRAY(FLOAT) - 384d"]
        
        ManifestAudit -->|"task_ingest_raw_to_bronze"| Bronze
        Bronze -->|"task_process_bronze_to_silver"| Silver
        Silver -->|"Trích xuất phân đoạn"| HChunker
        HChunker -->|"733 Chunks - Max 200w, Overlap 20w"| Embedder
        Embedder -->|"task_chunk_and_embed_silver_to_gold"| Gold
    end

    subgraph S3["3. HẠ TẦNG LƯU TRỮ LAKEHOUSE & ĐIỀU PHỐI"]
        Airflow["Airflow Scheduler & Webserver<br/>dag_rag_10k_gold.py<br/>5 Tasks tuần tự"]
        IcebergREST["Apache Iceberg REST Catalog :8181<br/>iceberg_sync.py<br/>lakehouse.bronze / silver / gold"]
        MinIOS3["MinIO S3 Storage :9000<br/>Bucket: s3://lakehouse/"]
        
        Airflow -.->|"Trigger and Monitor DAG"| Bronze
        Gold -->|"PySpark / REST Catalog"| IcebergREST
        IcebergREST -->|"Atomic Commit and Snapshots"| MinIOS3
    end

    subgraph S4["4. VECTOR DATABASE (SEMANTIC SEARCH - A4.2)"]
        QdrantSync["Qdrant Sync & Verification Manager<br/>qdrant_sync.py<br/>Scoped UUID v5: doc_id::chunk_id"]
        QdrantStore[("Qdrant Vector DB :6333<br/>Collection: financial_filings_en_v1<br/>733 Points, 384d, Cosine<br/>11 Payload Indexes<br/>ANN Top-K Semantic Search")]
        Gold -->|"Verified Snapshot Parquet Export"| QdrantSync
        QdrantSync -->|"Idempotent Upsert and Stale Purge"| QdrantStore
    end

    subgraph S5["5. ONLINE FEATURE STORE (POINT LOOKUP - A4.1)"]
        FeastRepo["Feast Feature Store 0.67.0<br/>Entity: chunk_id<br/>FV: fv_document_chunks"]
        RedisOnline[("Redis Online Store :6379<br/>Key: rag:doc_chunks:document_id<br/>Latency &lt; 10ms SLA<br/>Point Lookup theo chunk_id")]
        Gold -->|"Snapshot Parquet Export"| FeastRepo
        FeastRepo -->|"materialize_document_chunks"| RedisOnline
    end

    subgraph S6["6. RETRIEVAL SERVICE (FASTAPI & BGE - A4.3)"]
        RetSvc["Financial Filing Retrieval Service :8000<br/>retrieval_service.py (FastAPI Async)<br/>BGE-small-en-v1.5 pre-warmed<br/>Lifespan + Thread Pool Execution"]
        Endpoints["Async Endpoints & Probes<br/>GET /v1/retrieval/health<br/>GET /v1/retrieval/ready<br/>POST /v1/retrieval/search"]
        RetSvc --- Endpoints
        Endpoints -->|"Query BGE Embedding & Filter Search"| QdrantStore
        Endpoints -->|"Verify Snapshot Consistency"| IcebergREST
    end

    subgraph S7["7. DATA GOVERNANCE & LINEAGE (DATAHUB & LIFECYCLE - A5)"]
        DataHubGMS[("DataHub GMS API :8082<br/>PostgreSQL & OpenSearch Store<br/>Aspect Ingestion")]
        DataHubUI["DataHub Catalog UI :9002<br/>Lineage Graph & Asset Search<br/>6-Stage End-to-End Lineage"]
        LifecycleMgr["Index Lifecycle Manager<br/>index_lifecycle.py<br/>PREPARING to VALIDATED to PUBLISHED<br/>Active Serving: v1.0.0-5192720081250031668"]
        
        Gold -.->|"Lineage & Snapshot Metadata"| DataHubGMS
        QdrantStore -.->|"Index Metadata & Vectors"| DataHubGMS
        Endpoints -.->|"Serving Metadata"| DataHubGMS
        DataHubGMS --- DataHubUI
        LifecycleMgr -->|"Consistency Guard & Version Control"| Endpoints
    end

    subgraph S8["8. RESEARCH AGENT CONTRACTS & PORTS"]
        AgentContracts["Domain Contracts: contracts.py<br/>Freshness, Citation, SearchHit, ErrorCode"]
        AgentPorts["Hexagonal Ports: ports.py<br/>VectorStorePort, FeatureStorePort, LLMClientPort"]
        AgentCore["Research Agent Core: composition.py<br/>Synthesis and Evidence Verification"]
        
        Endpoints -.->|"SearchHits with Citations & Freshness"| AgentPorts
        RedisOnline -.->|"Fast Point Lookup"| AgentPorts
        AgentPorts --> AgentCore
        AgentContracts --- AgentCore
    end

    subgraph S9["9. MCP BACKEND SERVICES (A6.1 - A6.2)"]
        MCPServerCore["MCPServer: server.py<br/>mcp-backend 2.3.0<br/>stdio / SSE Transport :8005"]
        Tool1["Tool 1: search_filing_chunks<br/>SEC 10-K RAG Semantic Search<br/>Citations, Provenance & Snapshot ID"]
        Tool2["Tool 2: fetch_ticker_quant_features<br/>Feast Technical Indicators<br/>Sub-10ms SLA Online Redis"]
        Tool3["Tool 3: predict_ticker_direction<br/>Real LightGBM Champion Classifier<br/>Class Probabilities & Confidence"]
        
        MCPServerCore --- Tool1
        MCPServerCore --- Tool2
        MCPServerCore --- Tool3
        
        Tool1 -->|"FastAPI or In-Process Adapter"| Endpoints
        Tool2 -->|"FeastManager Online Key Lookup"| RedisOnline
        Tool3 -->|"Feast Online Features Input"| Tool2
        Tool3 -->|"Isolated Subprocess Inference"| ChampionModel["Champion Model: champion_model.joblib<br/>LGBMClassifier 10-feature"]
    end
```

---

## 2. Bảng Phân Tích Chức Năng Từng Công Nghệ (Tech Stack Breakdown)

Dưới đây là bảng phân định nhiệm vụ chi tiết và vai trò kỹ thuật của từng thành phần công nghệ đang vận hành trong Tầng LLM / RAG:

| Công nghệ / Thành phần | Module / Vị trí source | Nhiệm vụ chính (Dễ hiểu & Chính xác) | Điểm cốt lõi kỹ thuật |
| :--- | :--- | :--- | :--- |
| **Apache Airflow** | [dag_rag_10k_gold.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/orchestration/dags/dag_rag_10k_gold.py) | **Điều phối quy trình (Workflow Orchestration):** Tự động hóa lịch trình và điều phối 5 bước pipeline từ nạp thô, nhúng vector đến phát xuất phả hệ sang DataHub. | 5 tasks tuần tự: `validate_manifest` $\to$ `ingest_bronze` $\to$ `process_silver` $\to$ `chunk_and_embed_gold` $\to$ `emit_datahub_lineage_and_lifecycle`. Quản lý retry, log và theo dõi SLA. |
| **Apache Iceberg v2** | [iceberg_sync.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/iceberg_sync.py) | **Bảng Lakehouse mở (Lakehouse Table Format):** Lưu trữ bất biến lịch sử dữ liệu với tính năng giao dịch nguyên tử (ACID transactions) và Time Travel. | 3 bảng: `lakehouse.bronze.raw_sec_filing_sections`, `silver.stg_filing_sections`, `gold.feat_document_chunks`. Áp dụng Document-scoped Upsert: `DELETE WHERE document_id IN (...)` ngăn overwrite nhầm filing khác. |
| **Iceberg REST Catalog** | Port `:8181` | **Dịch vụ định danh bảng tập trung (Catalog Service):** Điểm giao tiếp duy nhất quản lý metadata của các bảng Iceberg. | Cho phép kiểm tra trạng thái snapshot thời gian thực qua REST API HTTP (`/v1/namespaces/gold/tables/feat_document_chunks`), trả về snapshot ID hiện hành `5192720081250031668`. |
| **MinIO Object Storage** | Port `:9000` / `:9001` | **Kho lưu trữ đối tượng (S3 Storage):** Nơi lưu trữ vật lý các file dữ liệu Parquet và metadata Avro của Iceberg. | Bucket `s3://lakehouse/`, định dạng lưu trữ nén zstd, phân vùng theo `(form_type, bucket(16, ticker_symbol))`. |
| **Hierarchical Chunker** | [chunker.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/chunker.py) | **Phân đoạn ngữ nghĩa 4 cấp (Hierarchical Chunking):** Chia nhỏ văn bản tài chính SEC mà không phá vỡ cấu trúc và ngữ cảnh. | 4 cấp: Document $\to$ Section $\to$ Subsection $\to$ Atomic Chunk. Cửa sổ trượt max 200 từ, overlap 20 từ (bước nhảy 180 từ). **Ranh giới cứng**: không overlap xuyên section/subsection. Bảo tồn heading làm `subsection_title`. |
| **BAAI/bge-small-en-v1.5** | [embedder.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/embedder.py) | **Mô hình nhúng vector (Embedding Engine):** Chuyển đổi đoạn văn bản tài chính thành vector số học để tìm kiếm ý nghĩa tương đồng. | Vector cố định **384 chiều**, chuẩn hóa L2 norm = 1.0 (Cosine Dot Product tối ưu). Hỗ trợ instruction prefix: `Represent this sentence for searching relevant passages: `. Chế độ offline-safe nạp từ cache cục bộ `~/.cache/huggingface/`. |
| **Qdrant Vector DB** | [qdrant_sync.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/qdrant_sync.py) | **Cơ sở dữ liệu Vector chuyên dụng (Semantic Vector Database):** Nơi thực thi tìm kiếm ngữ nghĩa ANN (Approximate Nearest Neighbors) siêu nhanh và lọc điều kiện. | Collection `financial_filings_en_v1` (size 384, Cosine). Điểm dữ liệu định danh theo Scoped UUID v5 `uuid5(DNS, document_id::chunk_id)` chống trùng lặp đa năm. 11 payload indexes. Document-scoped Stale Purge dọn dẹp sạch chunks mồ côi. |
| **Feast Feature Store** | [feast_manager.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/ml/feast/feast_manager.py) | **Kho đặc trưng trực tuyến (Document Feature Store):** Cung cấp điểm tra cứu thời gian thực (Point Lookup) theo `chunk_id` với độ trễ cực thấp. | Entity: `chunk_id`. FeatureView: `fv_document_chunks` (17 trường, gồm `embedding: Array(Float32)`). Điểm tra cứu phục vụ RAG Context Injection với độ trễ đo được **~8.29ms (SLA < 10ms)**. Cô lập hoàn toàn với `fv_ticker_technical_indicators`. |
| **Redis Online Store** | Port `:6379` | **Cơ sở dữ liệu In-Memory (Fast Key-Value Cache):** Lưu trữ bản ghi phục vụ Feature Store. | Lưu trữ 733 vector chunks, tổ chức khóa dạng `rag:doc_chunks:{document_id}` giúp tra cứu O(1) và hỗ trợ xóa theo document khi re-index. |
| **Retrieval Service (A4.3)** | [retrieval_service.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/retrieval_service.py) | **Dịch vụ truy xuất ngữ nghĩa REST API (FastAPI Retrieval Service):** Cung cấp giao diện HTTP async nhận câu hỏi tiếng Anh, nhúng câu hỏi bằng BGE và tìm kiếm top-k trên Qdrant với đầy đủ trích dẫn (citations) và freshness. | Khởi tạo mô hình BGE một lần duy nhất qua FastAPI `lifespan` context manager. Chạy tính toán song song qua `asyncio.to_thread` không nghẽn event loop. Tích hợp readiness probe kiểm tra tính khớp snapshot Iceberg và active index version. Độ trễ truy vấn ấm **~43.94ms**. |
| **DataHub Catalog & Governance (A5)** | [datahub_rag_lineage.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/datahub_rag_lineage.py) | **Hệ thống Quản trị Dữ liệu & Phả hệ (DataHub Metadata Catalog):** Ghi nhận và trực quan hóa toàn bộ dòng chảy dữ liệu từ file thô SEC 10-K đến các kết quả SearchHits. | UI tại `http://localhost:9002`, GMS REST API tại `http://localhost:8082`. Lưu trữ siêu dữ liệu persistent trên PostgreSQL và OpenSearch. Bắn aspect `upstreamLineage` tự động sau mỗi lần index. |
| **Index Lifecycle Manager (A5)** | [index_lifecycle.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/index_lifecycle.py) | **Quản lý Vòng đời & Phiên bản Chỉ mục (Index Lifecycle Manager):** Điều phối chuyển trạng thái chỉ mục và bảo vệ phiên bản serving. | State machine: `PREPARING` $\to$ `VALIDATED` $\to$ `PUBLISHED` (hoặc `FAILED`). Chặn tuyệt đối việc chuyển active version nếu phát hiện snapshot mismatch hoặc sai lệch số dòng. Hỗ trợ rollback tức thời. |
| **MCP Server Backend (A6.1 - A6.2)** | [server.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/mcp_server/server.py) | **Máy chủ Giao thức Ngữ cảnh Mô hình (Model Context Protocol Server):** Chuẩn hóa và phơi bày 3 công cụ (tools) backend qua giao thức MCP cho các AI Agents tương lai mà không trùng lặp mã nguồn. | Triển khai trên `mcp 2.3.0` (`MCPServer`), hỗ trợ cả 2 transport `stdio` và `SSE` (`:8005`). Quản lý lifecycle kết nối, correlation IDs (`mcp-...`), timeouts (5s-15s) và structured logging. Khám phá công cụ qua `tools/list` và thực thi qua `tools/call`. |
| **LightGBM Champion Model** | `models/champion_model.joblib` | **Mô hình Máy học Phân loại Chiều hướng Giá (Directional Inference Classifier):** Dự báo xác suất tăng/giảm giá nến kế tiếp dựa trên 10 chỉ báo kỹ thuật từ Feast. | Mô hình `LGBMClassifier` được huấn luyện và lưu vết MLflow (`lgbm-20261113T025254Z-ds_canonical_4y_eval_s05`). Thực thi cô lập qua subprocess worker chống xung đột OpenMP/Metal trên macOS. Trả về xác suất và confidence score thực, tuyệt đối không dùng fake/mock prediction. |
| **Hexagonal Agent Ports** | [ports.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/research_agent/ports.py) | **Cổng trừu tượng hóa kiến trúc lục giác (Ports Abstraction):** Tách biệt logic nghiệp vụ tài chính khỏi công nghệ hạ tầng. | `VectorStorePort` (cổng tìm kiếm ngữ nghĩa từ Qdrant/Retrieval Service), `FeatureStorePort` (cổng lấy đặc trưng và chunk từ Feast/Redis), `LLMClientPort` (cổng gọi suy luận mô hình ngôn ngữ). |

---

## 3. Chi Tiết Triển Khai Kỹ Thuật (As-Built Implementation Details)

### 3.1. Quy Chuẩn Hierarchical Chunking 4 Cấp ([chunker.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/chunker.py))
Hệ thống áp dụng 4 cấp độ phân tầng:
1. **Level 1 (Document):** Đại diện cho 1 bộ hồ sơ Form 10-K của 1 công ty (`document_id = doc_{ticker}_{form}_{sha256[:12]}`).
2. **Level 2 (Section):** 3 mục trọng yếu bắt buộc theo chuẩn SEC:
   - `Item 1. Business` (`section_key: business`)
   - `Item 1A. Risk Factors` (`section_key: risk_factors`)
   - `Item 7. Management's Discussion and Analysis (MD&A)` (`section_key: mda`)
3. **Level 3 (Subsection):** Nhận diện tự động qua hàm `extract_subsections` và `is_heading` (tiêu đề in hoa, độ dài $\le 85$ ký tự, không kết thúc bằng dấu chấm). Toàn bộ corpus có **235 subsections**.
4. **Level 4 (Atomic Chunk):** Cửa sổ trượt trích xuất từ văn bản thân subsection:
   $$\text{max\_words} = 200, \quad \text{overlap\_words} = 20, \quad \text{step\_words} = 180$$
   - Khi subsection có $\le 200$ từ $\to$ tạo đúng **1 atomic chunk** duy nhất, không tạo chunk thừa.
   - Khi subsection $> 200$ từ $\to$ trượt với độ gối đầu 20 từ giữa các chunk kế tiếp cùng subsection.
   - **Ranh giới tuyệt đối**: Tuyệt đối không overlap qua ranh giới subsection khác hoặc section khác.
   - Chuỗi định danh tất định:
     $$\text{chunk\_id} = \{\text{ticker}\}\_\{\text{form}\}\_\{\text{section\_key}\}\_\{\text{subsection\_idx:02d}\}\_\{\text{chunk\_idx:03d}\}$$

### 3.2. Bộ Nhúng Vector Chuẩn Hóa L2 ([embedder.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/embedder.py))
- **Mô hình:** `BAAI/bge-small-en-v1.5`.
- **Số chiều vector:** Cố định **384 chiều** (`EXPECTED_DIM = 384`).
- **Chuẩn hóa vector:** Toàn bộ vector được chuẩn hóa L2 norm ($\|\mathbf{v}\|_2 = 1.0$), cho phép chuyển đổi phép tính khoảng cách Cosine Distance thành tích vô hướng (Dot Product) tối ưu:
  $$\text{CosineSimilarity}(\mathbf{u}, \mathbf{v}) = \frac{\mathbf{u} \cdot \mathbf{v}}{\|\mathbf{u}\|_2 \|\mathbf{v}\|_2} = \mathbf{u} \cdot \mathbf{v}$$
- **Ngữ cảnh nhúng có tiêu đề:** Không nhân đôi tiêu đề vào văn bản chunk, thay vào đó tạo trường riêng `embedding_input`:
  ```
  Ticker: {ticker} | Section: {sec_title} | Subsection: {sub_title} | Content: {chunk_text}
  ```

### 3.3. Qdrant Vector DB & Semantic Search Engine ([qdrant_sync.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/qdrant_sync.py))
- **Collection Name:** `financial_filings_en_v1` (size 384, Distance: `Cosine`).
- **Scoped Deterministic UUID v5:**
  - Point ID trong Qdrant được tính theo công thức:
    $$\text{point\_id} = \text{str}(\text{uuid.uuid5}(\text{uuid.NAMESPACE\_DNS}, f"\{\text{document\_id}\}::\{\text{chunk\_id}\}"))$$
  - Giúp phân biệt rạch ròi giữa các năm tài chính khác nhau của cùng một ticker (ví dụ AAPL 10-K 2023 và 2024 có cùng `chunk_id` nhưng khác `document_id` sẽ sinh ra 2 UUID độc lập, không bao giờ bị ghi đè).
- **11 Payload Indexes:**
  - `ticker_symbol` (KEYWORD), `form_type` (KEYWORD), `section_key` (KEYWORD), `document_id` (KEYWORD), `chunk_id` (KEYWORD), `point_key` (KEYWORD), `provenance_status` (KEYWORD), `chunker_version` (KEYWORD), `embedding_model` (KEYWORD), `word_count` (INTEGER), `chunk_index` (INTEGER), `subsection_index` (INTEGER).
- **Phục hồi Lỗi & Cô Lập Document (Failure Recovery & Document Isolation):**
  - Rerun Idempotency: Quá trình nạp lại là lũy quyền, nếu quá trình upsert bị gián đoạn giữa chừng, rerun sẽ cập nhật in-place, không sinh điểm trùng lặp.
  - Document-scoped Stale Purge: Hàm `purge_stale_document_points(document_id, active_chunk_ids)` chỉ dọn dẹp các điểm dữ liệu mồ côi thuộc đúng `document_id` đó, bảo toàn 100% các điểm dữ liệu của các tài liệu khác.

### 3.4. Feast Document Feature Store & Redis Online Store ([feast_manager.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/ml/feast/feast_manager.py))
- **Cấu hình Repo:** [configs/feast/feature_store.yaml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/configs/feast/feature_store.yaml).
- **Entity:** `chunk_id` (Join key: `chunk_id`).
- **FeatureView:** `fv_document_chunks` chứa 17 trường thông tin (gồm `embedding: Array(Float32)` 384 chiều, metadata tiêu đề, hash nội dung).
- **Độ trễ Point Lookup:** Đo đạc thực tế trên Redis qua Feast Client: **Mean: ~6.90ms, P95: ~7.45ms**, đáp ứng hoàn hảo tiêu chuẩn SLA truy xuất thời gian thực (< 10ms).
- **Zero-Interference:** Tách biệt độc lập khỏi `fv_ticker_technical_indicators` của các pipeline giao dịch định lượng.

### 3.5. Financial Filing Retrieval Service - Stack A A4.3 ([retrieval_service.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/retrieval_service.py))
- **Kiến trúc Dịch vụ:** FastAPI + Pydantic v2 + Uvicorn Async Server.
- **Quản lý Vòng đời (Model Lifespan):** Khởi tạo và làm ấm `BGEEmbedder` một lần duy nhất khi ứng dụng khởi động.
- **Thực thi Bất đồng bộ Không Nghẽn (Non-blocking Concurrency):** Tách tác vụ tính toán CPU và gọi Qdrant sang worker thread thông qua `asyncio.to_thread`.
- **Cấu trúc Trích dẫn (Structured SearchHit & Citations):** Tái sử dụng `Citation` và `Freshness`. Phân định rõ `published_at` (ngày nộp Form 10-K), `ingested_at` (ngày ghi vào Lakehouse), và không bịa đặt link SEC (`uri: None`).
- **Readiness Probe:** Endpoint `/v1/retrieval/ready` đối chiếu snapshot Iceberg và kiểm tra `active_index_version` từ Index Lifecycle Manager.

### 3.6. DataHub Lineage & Index Lifecycle Governance - Stack A A5 ([datahub_rag_lineage.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/datahub_rag_lineage.py) & [index_lifecycle.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/index_lifecycle.py))
- **Hạ tầng Quản trị Dữ liệu Thực (Live Infrastructure):**
  - DataHub GMS API: `http://localhost:8082` (Backend REST / GraphQL).
  - DataHub Frontend UI: `http://localhost:9002` (Giao diện Web trực quan).
  - OpenSearch cluster: `http://localhost:9200` (Search & Graph backend).
  - Persistent Storage: Cơ sở dữ liệu PostgreSQL `quant_postgres` (database `datahub`).
- **Phả Hệ Dữ Liệu 6 Tầng Toàn Diện (6-Stage End-to-End Lineage):**
  1. `sec_10k_filings_raw` (5 file Form 10-K JSON gốc kèm SHA-256 hash).
  2. `lakehouse.bronze.raw_sec_filing_sections` (15 sections thô, Iceberg REST).
  3. `lakehouse.silver.stg_filing_sections` (15 sections sạch, 235 subsections).
  4. `lakehouse.gold.feat_document_chunks` (733 chunks, snapshot `5192720081250031668`, 384d BGE vector).
  5. `redis_rag_doc_chunks` (Feast Redis Online Store, 733 chunk keys).
  6. `financial_filings_en_v1` (Qdrant Vector DB, 733 points).
  7. `retrieval_service_search_hits` (FastAPI Retrieval Service, SearchHits có Citations).
- **Máy Trạng Thái Vòng Đời Chỉ Mục (Index Lifecycle State Machine):**
  $$\text{PREPARING} \xrightarrow{\text{validate\_version()}} \text{VALIDATED} \xrightarrow{\text{publish\_version()}} \text{PUBLISHED}$$
  - **Consistency Guard (Bảo Vệ Tính Nhất Quán Tuyệt Đối):**
    - Kiểm tra `gold_snapshot_id` phải khớp hoàn toàn với Iceberg REST Catalog.
    - Kiểm tra số lượng vector points trong Qdrant phải đủ $\ge 733$.
    - Kiểm tra số lượng keys trong Feast Redis phải đủ $\ge 733$.
    - Nếu phát hiện bất kỳ sai lệch nào $\to$ Trạng thái lập tức chuyển sang `FAILED`, ghi log lỗi và **CHẶN TUYỆT ĐỐI việc chuyển phiên bản serving** (`raise IndexConsistencyError`). Phiên bản đang phục vụ người dùng được giữ nguyên vẹn 100%.
  - **Rollback Tức Thời (Atomic Rollback):** Cho phép hoàn nguyên phiên bản serving về phiên bản đã kiểm chứng trước đó chỉ bằng một lệnh mà không làm gián đoạn hệ thống.

### 3.7. Giao thức MCP Backend Services ([mcp_server](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/mcp_server/server.py) - A6.1 - A6.2)
Tầng MCP đóng vai trò là lớp giao tiếp chuẩn hóa (Standard Model Context Protocol) phơi bày các năng lực phân tích tài chính và định lượng cho các AI Agents (ví dụ Claude, Cursor, kagent) mà **không duplicate** mã nguồn nghiệp vụ:
1. **Tool 1: `search_filing_chunks(query, ticker, top_k=5, section=None, form=None)`:**
   - Kết nối tới Retrieval Service (A4.3) và Qdrant Vector DB (`financial_filings_en_active`, 733 điểm vector 384d).
   - Trả về danh sách `SearchHitPayload` cấu trúc đầy đủ: `point_id`, `chunk_id`, `document_id`, `score`, trích dẫn `citation` (với `published_at`, `ingested_at`, `snippet`), và `iceberg_snapshot_id: 5192720081250031668`.
2. **Tool 2: `fetch_ticker_quant_features(ticker, dataset_id=None)`:**
   - Kết nối tới Feast Feature Store và Redis online store (`fv_ticker_technical_indicators:{ticker}`).
   - Trả về 10 chỉ báo kỹ thuật cốt lõi (`close_price`, `volume`, `sma_20`, `sma_50`, `sma_ratio_20_50`, `rsi_14d`, `macd_12_26`, `macd_signal_9`, `macd_histogram`, `rolling_volatility_30d`, `intraday_return_1d`) với độ trễ đo được **~7-8ms (đạt SLA < 10ms)**.
3. **Tool 3: `predict_ticker_direction(ticker, model_version=None)`:**
   - Tự động nạp đặc trưng trực tuyến thời gian thực từ Feast cho `ticker`.
   - Thực thi suy luận qua mô hình Champion thực tế `models/champion_model.joblib` (`LGBMClassifier` 10-feature, phiên bản `lgbm-20261113T025254Z-ds_canonical_4y_eval_s05`).
   - Chạy trên subprocess worker độc lập để triệt tiêu hoàn toàn nguy cơ xung đột luồng OpenMP và Apple Silicon Metal MPS.
   - Trả về nhãn hướng giá `UP` / `DOWN`, xác suất dương `probability_up` và độ tin cậy `confidence`. Tuyệt đối không sinh dữ liệu giả (fake/mock data).
4. **Quản trị Vòng Đời Kết Nối & Giám Sát:**
   - Gắn mã truy vết yêu cầu duy nhất `correlation_id` (dạng `mcp-rag-...`, `mcp-feast-...`, `mcp-ml-...`) xuyên suốt toàn bộ log.
   - Cơ chế bảo vệ timeout tự động: 15.0s cho RAG, 5.0s cho Feast, 10.0s cho ML inference.
   - Hỗ trợ 2 phương thức truyền tải chuẩn: `stdio` (tích hợp IDE/Agent runtime) và `SSE` (HTTP streaming trên cổng `:8005`).

### 3.8. Độ Tin Cậy & Quản Trị Tầng MCP ([A6.3 MCP Reliability & Governance](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/mcp_server/server.py))
Nhằm đáp ứng tiêu chuẩn sản xuất cho các AI Agents tài chính, tầng MCP bổ sung kiến trúc quản trị dữ liệu và kiểm soát độ tin cậy nghiêm ngặt:
1. **Phân Định Rạch Ròi 3 Mốc Thời Gian (Time Taxonomy & Provenance):**
   - `feature_event_time`: Thời điểm xảy ra sự kiện thị trường hoặc đóng nến thanh khoản (ví dụ: `2026-10-30T16:00:00`).
   - `materialized_at`: Thời điểm dữ liệu được nạp vào Redis Online Store (ví dụ: `2026-11-21T13:49:25.722297+00:00`).
   - `retrieved_at`: Thời điểm Agent truy vấn qua công cụ MCP (`datetime.now(timezone.utc)`).
   - **Quy chuẩn chống ngộ nhận Realtime:** Khi độ lệch giữa `retrieved_at` và `feature_event_time` vượt quá 1 ngày, hệ thống tự động gắn cờ `is_stale: True` kèm cảnh báo minh bạch `warning: "Features correspond to historical market bar (...); not live streaming realtime market data."`. Tuyệt đối không gọi dữ liệu lịch sử là realtime.
2. **Quản Trị Mô Hình LightGBM Inference (Schema, Units, Horizon):**
   - `prediction_horizon: "next_day_forward_1d"`: Minh định rõ tầm nhìn dự báo là chiều hướng lợi nhuận phiên giao dịch kế tiếp (1-day forward return).
   - `feature_units`: Cung cấp từ điển đơn vị chuẩn cho 10 đặc trưng (`close_price: USD`, `volume: shares`, `rsi_14d: index_0_to_100`, `rolling_volatility_30d: std_dev_return`, ...).
   - `scaler: None`: Xác minh mô hình cây phân nhánh không áp dụng biến đổi chuẩn hóa sai lệch.
3. **Chống Chịu Sự Cố & Chính Sách Retry An Toàn (Fault Tolerance & Zero Silent Fallback):**
   - Cơ chế retry 2 lần với exponential backoff cho các lỗi socket tạm thời khi kết nối Redis.
   - Khi Redis hoặc Qdrant ngừng hoạt động (Outage): Trả về ngay lỗi domain có cấu trúc `ErrorCode.UPSTREAM`, cấm tuyệt đối việc âm thầm chuyển sang mock data hay cache giả lập nội bộ.
   - Khi thiếu artifact mô hình: Trả về trạng thái `NOT_READY` kèm mã `ErrorCode.NOT_CONFIGURED`.
4. **Giám Sát Sẵn Sàng & Đo Lường Hiệu Năng (Readiness Probes & Server Metrics):**
   - Hàm `check_backend_readiness()`: Thăm dò đồng thời trạng thái sống của Qdrant Vector DB, Redis Online Store và Champion Model artifact.
   - Module `ServerMetrics`: Đo lường chi tiết số lượt gọi (`total_calls`), tỷ lệ thành công/thất bại và độ trễ trung bình (`avg_latency_ms`) theo từng tool.

### 3.9. Cổng Nghiệm Thu Tích Hợp Cuối Cùng ([A6.4 Final Acceptance Gate](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/tests/integration/test_mcp_e2e_acceptance.py))
Tại cổng nghiệm thu A6.4, toàn bộ Stack A được tích hợp chéo và kiểm thử độ bao phủ 100%:
1. **Đối Chiếu & Khớp Nối P0 Feature Schema (P0 Feature Reconciliation):**
   - Mô hình `models/champion_model.joblib` đòi hỏi **chính xác 10 features** theo đúng thứ tự: `['close_price', 'sma_20', 'sma_50', 'sma_ratio_20_50', 'rsi_14d', 'macd_12_26', 'macd_signal_9', 'macd_histogram', 'rolling_volatility_30d', 'intraday_return_1d']`.
   - Feast FeatureView lưu trữ 11 fields (gồm cả `volume`). Adapter `MLPredictionAdapter` thực hiện trích lọc có chủ đích (explicit filtering), loại trừ `volume` và sắp xếp các cột theo đúng thứ tự mảng training artifact.
   - Xác nhận `scaler = None`: Cây quyết định LightGBM hoàn toàn scale-invariant, không dùng bất kỳ scaler nào làm sai lệch dữ liệu.
   - Làm rõ sự khác biệt giữa A6.2 và A6.3/A6.4: Trong A6.2, mô hình chưa có cơ chế kiểm tra schema cứng, dẫn đến sự không nhất quán giữa danh sách 11 field Feast và 10 feature mô hình, đồng thời chạy in-process với PyTorch MPS gây nguy cơ segfault. Sang A6.3/A6.4, schema 10 features được cô lập qua subprocess runner, phân bổ `feature_units` chuẩn hóa, và kiểm soát nguồn gốc tuyệt đối.
2. **Chính Sách Dữ Liệu Cũ Chuẩn Hóa (Formalized Stale-Data Policy):**
   - Hợp đồng trả về bổ sung 2 trường cốt lõi: `data_mode` (`"HISTORICAL_BAR_ANALYSIS"` khi độ lệch > 1 ngày) và `stale_data_policy` (`"REJECT_REALTIME_CLAIM_FOR_HISTORICAL_BAR"`).
   - Hệ thống nghiêm cấm và từ chối mọi cách diễn giải dữ liệu thanh nến lịch sử thành dữ liệu streaming realtime.
3. **Phân Loại Lỗi Timeout Thượng Tầng (Upstream Timeout Classification):**
   - Khi Qdrant, Feast hoặc mô hình vượt ngưỡng thời gian chờ (10s SLA), adapter lập tức bắt lỗi và phân loại chuẩn `ErrorCode.TIMEOUT` thay vì chỉ báo lỗi chung `ErrorCode.UPSTREAM`.
4. **Bảo Vệ Tính Nhất Quán Snapshot & Ngăn Chặn Mismatch (Snapshot Mismatch Prevention):**
   - Bộ quản lý vòng đời `IndexLifecycleManager` và `RetrievalService` tự động chặn mọi nỗ lực thăng hạng chỉ mục (promote to PUBLISHED) nếu ID snapshot Iceberg không khớp với snapshot đang hoạt động trên hệ thống.

---

## 4. Bằng Chứng Thực Nghiệm Từ Hệ Thống Thật (Live Verification Results)

Toàn bộ các kết quả dưới đây được ghi lại trực tiếp từ quá trình chạy trên các container và dịch vụ thật:

### 4.1. Thông Tin Snapshot Iceberg REST Catalog Hiện Hành
Truy vấn trực tiếp endpoint `http://localhost:8181/v1/namespaces/gold/tables/feat_document_chunks`:
```json
{
  "table": "lakehouse.gold.feat_document_chunks",
  "snapshot_id": "5192720081250031668",
  "timestamp_ms": 1795090412818,
  "operation": "append",
  "total_records": 733,
  "added_records": 733,
  "location": "s3://lakehouse/gold/feat_document_chunks",
  "schema_id": 0
}
```

### 4.2. Bằng Chứng Phả Hệ DataHub RAG Lineage (`make rag-lineage-emit`)
Trích xuất từ file bằng chứng [evidence/phase7/datahub_rag_lineage.json](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/evidence/phase7/datahub_rag_lineage.json):
```json
{
  "version": "1.0.0",
  "index_version": "v1.0.0-5192720081250031668",
  "emitted_at": "2026-11-21T03:54:43.364254+00:00",
  "environment": "PROD",
  "orchestrator": "Apache Airflow (dag_rag_10k_gold)",
  "airflow_run_id": "manual_rag_20261121T035443Z",
  "iceberg_snapshot_id": "5192720081250031668",
  "status": "EMITTED"
}
```

### 4.3. Bằng Chứng Trạng Thái Chỉ Mục Index Lifecycle (`make rag-index-status`)
Trích xuất từ file catalog [configs/rag/index_lifecycle_catalog.json](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/configs/rag/index_lifecycle_catalog.json):
```json
{
  "version_id": "v1.0.0-5192720081250031668",
  "status": "PUBLISHED",
  "is_active_serving": true,
  "gold_snapshot_id": "5192720081250031668",
  "chunker_version": "v1.0.0-hierarchical-200-20",
  "embedding_model": "BAAI/bge-small-en-v1.5",
  "qdrant_points_count": 733,
  "feast_keys_count": 733,
  "airflow_dag_id": "dag_rag_10k_gold",
  "published_at": "2026-11-21T03:55:58.081839+00:00",
  "synchronization_failures": 0,
  "index_lag_seconds": 0.0
}
```

### 4.4. Bằng Chứng Sẵn Sàng Phục Vụ Của DataHub UI & GMS (`make datahub-status`)
```text
==> Probing DataHub GMS API (:8082)...
GMS HTTP Status: 200
==> Probing DataHub Frontend UI (:9002)...
Frontend HTTP Status: 200
```

### 4.5. Bằng Chứng Hiệu Năng & Độ Trễ Retrieval Service A4.3 (`make retrieval-service-benchmark`)
```json
{
  "benchmark_timestamp": "2026-11-20T14:14:15.545831+00:00",
  "model_startup_ms": 5623.76,
  "sequential_warm_queries": {
    "num_queries": 15,
    "mean_latency_ms": 43.94,
    "median_p50_latency_ms": 45.05,
    "p95_latency_ms": 63.61,
    "min_latency_ms": 32.72,
    "max_latency_ms": 63.61,
    "p95_under_150ms_sla": true
  },
  "concurrency_benchmark": {
    "concurrency_level": 5,
    "num_requests": 10,
    "total_elapsed_ms": 282.60,
    "throughput_req_per_sec": 35.39,
    "mean_latency_ms": 139.86,
    "all_succeeded": true
  }
}
```

### 4.6. Bằng Chứng Thực Nghiệm MCP Tools Discovery & Invocations (`make mcp-tools-list` & `make mcp-tool-call`)

#### 4.6.1. Danh Sách 3 Tools Được Khám Phá Qua Chuẩn MCP (`tools/list`):
```text
Discovered 3 MCP Tools:
- Tool: search_filing_chunks
  Description: Search SEC Form 10-K financial filings using natural language queries in English. Queries Qdrant Vector DB with BGE embeddings, returning text passages with exact citations, section metadata, Iceberg snapshot IDs, and timestamps.
  Parameters: ['query', 'ticker', 'top_k', 'section', 'form']

- Tool: fetch_ticker_quant_features
  Description: Fetch real-time online quantitative technical features for a ticker symbol from Feast Feature Store (Redis online store). Returns 10 technical indicators (close, volume, SMA ratios, RSI, MACD, volatility) with sub-10ms SLA tracking and data lineage.
  Parameters: ['ticker', 'dataset_id']

- Tool: predict_ticker_direction
  Description: Predict next-bar price direction (UP or DOWN) for a stock ticker symbol using real trained LightGBM Champion Classifier. Automatically retrieves online technical features from Feast, evaluates class probabilities, and returns structured confidence scores without fabricated data.
  Parameters: ['ticker', 'model_version']
```

#### 4.6.2. Kết Quả Thực Thi Tool `predict_ticker_direction` Với Dữ Liệu Thật:
```json
{
  "is_error": false,
  "result": {
    "status": "SUCCESS",
    "correlation_id": "mcp-ml-090035e030b3",
    "ticker": "AAPL",
    "predicted_direction": 0,
    "predicted_label": "DOWN",
    "probability_up": 0.4399,
    "confidence": 0.5601,
    "model_name": "champion_lgbm",
    "model_version": "lgbm-20261113T025254Z-ds_canonical_4y_eval_s05",
    "dataset_id": "ds_canonical_4y_eval_s05",
    "features_used": {
      "close_price": 185.5,
      "sma_20": 182.1,
      "sma_50": 179.3,
      "sma_ratio_20_50": 1.015,
      "rsi_14d": 58.4,
      "macd_12_26": 1.25,
      "macd_signal_9": 1.1,
      "macd_histogram": 0.15,
      "rolling_volatility_30d": 0.185,
      "intraday_return_1d": 0.008
    },
    "inference_backend": "REAL_LIGHTGBM_MODEL",
    "latency_ms": 2167.38,
    "error": null
  }
}
```

### 4.7. Bảng Tổng Hợp Kiểm Thử Toàn Diện (Full System Verification Matrix)

```
+---------------------------------------------------------------------------------------------------+
|                                  BẢNG TỔNG KẾT KIỂM THỬ HỆ THỐNG THẬT                            |
+------------------------------------+--------------------------------+-----------------+-----------+
| Phân hệ kiểm thử                   | Tập tin kiểm thử               | Số test / KQ    | Thời gian |
+------------------------------------+--------------------------------+-----------------+-----------+
| **MCP Reliability & Gov (A6.3)**   | test_mcp_reliability_governance.py | **8 / 8 PASS** | ~16.17s  |
| **MCP Verification Gate (A6.1-6.2)**| test_mcp_verification_gate.py | **9 / 9 PASS**  | ~25.47s   |
| **MCP Backend Services (A6.1-A6.2)**| test_mcp_server.py            | **5 / 5 PASS**  | ~9.28s    |
| **DataHub & Index Lifecycle (A5)** | test_datahub_and_index_lifecycle.py | **7 / 7 PASS** | ~5.77s    |
| **Retrieval Service (A4.3)**       | test_retrieval_service.py      | **9 / 9 PASS**  | ~5.94s    |
| **Qdrant Vector DB Hardened (A4.2)**| test_qdrant_document_store.py | **8 / 8 PASS**  | ~9.42s    |
| **Feast Document Store (A4.1)**    | test_feast_document_chunks.py  | **8 / 8 PASS**  | ~5.60s    |
| **Pre-A4 RAG Medallion Pipeline**  | test_rag_pipeline.py           | **6 / 6 PASS**  | ~3.80s    |
| **Research Agent Hexagonal Ports** | test_research_agent_contracts.py| **9 / 9 PASS**  | ~1.41s    |
+------------------------------------+--------------------------------+-----------------+-----------+
| **TỔNG CỘNG TOÀN DIỆN**            |                                | **69 / 69 PASS**| **100%**  |
+------------------------------------+--------------------------------+-----------------+-----------+
```

---

## 5. Hướng Dẫn Vận Hành & Lệnh Quản Trị (Operational Commands)

Toàn bộ các tác vụ vận hành tầng LLM / RAG được tích hợp sẵn qua Makefile tại [make/06_agents.mk](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/make/06_agents.mk):

### 5.1. Nhóm Lệnh Pipeline Medallion & Lakehouse
```bash
# 1. Chạy trọn vẹn pipeline RAG đầu mối (A1 Validate -> A2 Bronze & Silver -> A3 Gold Embeddings)
make rag-index

# 2. Đồng bộ các Parquet artifacts vào Apache Iceberg REST Catalog (Lakehouse tables)
make rag-iceberg-sync

# 3. Kiểm tra số dòng thực tế trong 3 bảng Bronze, Silver, Gold của Iceberg
make rag-status

# 4. Kích hoạt Airflow DAG thực thi pipeline trong Airflow container
make rag-airflow-trigger

# 5. Chạy unit tests kiểm chứng tính toàn vẹn và lũy quyền của tầng RAG
make rag-verify
```

### 5.2. Nhóm Lệnh Document Feature Store (Feast & Redis)
```bash
# 6. Đăng ký Schema Feast Document Chunks (Entity chunk_id và FeatureView fv_document_chunks)
make feast-rag-apply

# 7. Materialize 733 chunks từ Gold Iceberg snapshot vào Redis Online Store
make feast-rag-materialize

# 8. Tra cứu trực tiếp 1 chunk từ Redis qua Feast với kiểm tra độ trễ (mặc định: AAPL_10-K_business_00_000)
make feast-rag-query CHUNK_ID=AAPL_10-K_business_00_000

# 9. Chạy toàn bộ 8 integration tests kiểm tra Feast Document Feature Store
make feast-rag-verify
```

### 5.3. Nhóm Lệnh Qdrant Vector DB & Semantic Search
```bash
# 10. Đồng bộ 733 chunks từ Gold Iceberg vào Qdrant Collection (financial_filings_en_v1)
make qdrant-rag-sync

# 11. Kiểm toán đối chiếu 100% Gold <-> Qdrant (exact count, ID sets, content hash, vector fidelity)
make qdrant-rag-reconcile

# 12. Tìm kiếm ngữ nghĩa bằng vector của một chunk mẫu kết hợp bộ lọc Ticker và Section
make qdrant-rag-search TICKER=AAPL SECTION=business

# 13. Truy vấn ngữ nghĩa bằng câu hỏi tiếng Anh tự nhiên với BGE Embedder
make qdrant-rag-query TEXT="What are the key risk factors regarding supply chain disruptions?" TICKER=AAPL SECTION=risk_factors

# 14. Chạy toàn bộ 8 integration tests kiểm chứng Qdrant Vector Store
make qdrant-rag-verify
```

### 5.4. Nhóm Lệnh Financial Filing Retrieval Service (A4.3)
```bash
# 15. Khởi động Retrieval Service (FastAPI / Uvicorn Server trên cổng 8000)
make retrieval-service-start

# 16. Kiểm tra trạng thái Liveness và Readiness của Retrieval Service qua HTTP
make retrieval-service-status

# 17. Gửi câu hỏi truy vấn ngữ nghĩa SEC 10-K có bộ lọc ticker và top_k
make retrieval-service-query TICKER=NVDA QUERY="What GPU products drive datacenter revenue?" TOP_K=3

# 18. Chạy benchmark đo đạc độ trễ warm query và tải đồng thời (concurrency)
make retrieval-service-benchmark

# 19. Chạy trọn bộ 9 integration tests cho Retrieval Service
make retrieval-service-verify
```

### 5.5. Nhóm Lệnh DataHub Governance & Index Lifecycle (A5)
```bash
# 20. Khởi động DataHub Catalog stack (OpenSearch, GMS API :8082, UI :9002)
make datahub-start

# 21. Kiểm tra trạng thái hoạt động của DataHub GMS và UI
make datahub-status

# 22. Phát xuất phả hệ 6 tầng RAG Lakehouse sang DataHub GMS và sinh biểu đồ Mermaid
make rag-lineage-emit

# 23. Kiểm tra phiên bản index đang active và lịch sử các phiên bản trong catalog
make rag-index-status

# 24. Xác thực tính nhất quán của một index version trước khi publish
make rag-index-validate VERSION_ID=v1.0.0-5192720081250031668

# 25. Thăng hạng (Publish) phiên bản index đã xác thực thành active serving
make rag-index-publish VERSION_ID=v1.0.0-5192720081250031668

# 26. Dừng hạ tầng DataHub khi không sử dụng
make datahub-stop

# 27. Chạy trọn bộ 7 integration tests kiểm tra DataHub Lineage và Index Lifecycle
make rag-lineage-verify
```

### 5.6. Nhóm Lệnh MCP Backend Services (A6.1 - A6.2)
```bash
# 28. Khởi động MCP Server theo chuẩn Model Context Protocol (mặc định stdio transport)
make mcp-serve

# 29. Khởi động MCP Server qua giao thức Server-Sent Events (SSE) trên cổng 8005
make mcp-serve TRANSPORT=sse PORT=8005

# 30. Khám phá toàn bộ danh sách 3 tools chuẩn hóa được phơi bày qua MCP
make mcp-tools-list

# 31. Thực thi tool RAG search_filing_chunks qua client MCP
make mcp-tool-call TOOL=search_filing_chunks ARGS='{"query": "risk factors", "ticker": "AAPL", "top_k": 2}'

# 32. Thực thi tool Feast fetch_ticker_quant_features qua client MCP
make mcp-tool-call TOOL=fetch_ticker_quant_features ARGS='{"ticker": "AAPL"}'

# 33. Thực thi tool ML predict_ticker_direction qua client MCP
make mcp-tool-call TOOL=predict_ticker_direction ARGS='{"ticker": "AAPL"}'

# 34. Chạy trọn bộ 5 integration tests cho toàn bộ phân hệ MCP Backend Services
make mcp-verify

# 35. Chạy trọn bộ 6 bài kiểm tra chuyên sâu Verification Gate cho A6.1-A6.2
make mcp-verification-gate

# 36. Kiểm tra trạng thái sẵn sàng sống của 3 backends (Qdrant, Redis, ML Model)
make mcp-readiness

# 37. Chạy trọn bộ 8 bài kiểm tra chuyên sâu Reliability & Governance cho A6.3
make mcp-reliability

# 38. Chạy trọn bộ 10 bài kiểm tra E2E Final Integration & Acceptance Gate cho A6.4
make mcp-acceptance
```

---

## 6. Tiêu Chí Nghiệm Thu & Cổng Chuyển Tiếp (Gate Acceptance Criteria)

| Tiêu chuẩn nghiệm thu | Điều kiện bắt buộc | Kết quả đo đạc thực tế | Trạng thái cổng |
| :--- | :--- | :--- | :--- |
| **A6.4 Final Acceptance Gate** | Nghiệm thu E2E toàn bộ Stack A (A1-A6); đối chiếu P0 features, stale data policy, 3 tools stdio/SSE live. | 10/10 bài test E2E kiểm chứng thực tế trên Redis, Qdrant và LightGBM thật; không mock data; sẵn sàng bàn giao Stack B/C. | **ĐẠT** |
| **Feature Time Taxonomy (A6.3)** | Phân định rạch ròi `feature_event_time`, `materialized_at`, `retrieved_at`; gắn cảnh báo dữ liệu lịch sử. | Phân biệt chính xác 3 mốc thời gian; cờ `is_stale: True` gắn kèm warning chống nhận vơ realtime streaming. | **ĐẠT** |
| **LightGBM Governance & Horizon (A6.3)** | Xác minh schema 10 features, units chuẩn, `scaler=None` và tầm nhìn `prediction_horizon="next_day_forward_1d"`. | Khớp 100% training artifacts; không dùng scaler sai lệch; cung cấp từ điển đơn vị chuẩn cho từng feature. | **ĐẠT** |
| **Outage Recovery & Zero Fallback (A6.3)** | Thử nghiệm outage Redis & Qdrant; kiểm chứng trả lỗi upstream và phục hồi tức thời. | Redis/Qdrant ngắt văng ngay `ErrorCode.UPSTREAM` (cấm mock/cache ngầm); nối lại hồi phục ngay lập tức. | **ĐẠT** |
| **Backend Readiness & Server Metrics (A6.3)** | Thăm dò tự động 3 backends (`check_backend_readiness`) và ghi nhận metrics theo từng tool. | `is_ready: True` (Qdrant, Redis, LightGBM model đều sống); bộ đếm đo lường cuộc gọi và latency chính xác. | **ĐẠT** |
| **MCP Transports Live (Check 1)** | `tools/list` và `tools/call` chạy thực qua cả 2 giao thức `stdio` và `SSE`. | stdio (`stdio_client`) và SSE (`sse_client` port 8016/8019) phát hiện đúng 3 tools và gọi thành công backend. | **ĐẠT** |
| **Quant Features Traceability (Check 2)** | Truy vết đầy đủ provenance (`feature_source`, `dataset_id`) và freshness (`last_updated`, `as_of`). | Feast trả về đầy đủ đường dẫn Parquet nguồn, dataset `ds_canonical_4y_pilot`, và ISO-8601 timestamps. | **ĐẠT** |
| **LightGBM Preprocessing (Check 3)** | Nhận đúng 10 features, đúng thứ tự mảng và `scaler=None` (không áp scaler sai lệch). | 10 features khớp 100% `model.feature_name_`; không scale; subprocess inference độc lập bảo vệ an toàn trên macOS. | **ĐẠT** |
| **No Fallback / Hardcode (Check 4)** | Tuyệt đối không hardcoded snapshot IDs và không fallback cục bộ khi Redis/Qdrant hỏng. | Snapshot lấy động từ catalog/payload; Redis down văng lỗi `ErrorCode.UPSTREAM`, không dùng cache giả lập. | **ĐẠT** |
| **Unavailable Backends Errors (Check 5)** | Trả về domain `ErrorCode` rõ ràng (`upstream`, `not_configured`, `not_found`, `invalid_input`). | Model thiếu báo `NOT_READY/not_configured`, Redis lỗi báo `upstream`, ticker lạ báo `not_found`. | **ĐẠT** |
| **Multi-Ticker Isolation (Check 6)** | Concurrency an toàn trên 5 tickers (AAPL, AMZN, GOOGL, MSFT, NVDA); không leak chéo. | 5 tickers chạy đồng thời qua SSE nhận correlation IDs duy nhất, close prices riêng biệt, citations chính xác. | **ĐẠT** |
| **Iceberg Snapshot Consistency** | File Parquet export phải khớp với snapshot ID hiện hành của Iceberg REST Catalog. | Export Snapshot: `5192720081250031668` == Iceberg REST: `5192720081250031668`. | **ĐẠT** |
| **Qdrant Scoped IDs** | Không xảy ra xung đột khi có nhiều filing qua các năm của cùng ticker. | Sinh UUID v5 theo `document_id::chunk_id`. Phân tách 100% giữa các năm tài chính. | **ĐẠT** |
| **100% Full Reconciliation** | 733 points khớp toàn diện: ID set, metadata, content hash, vector fidelity. | 733/733 points khớp. Missing: 0, Extra: 0, Max vector diff = 0.0. | **ĐẠT** |
| **Failure Recovery & Isolation** | Rerun khôi phục 733 points; dọn dẹp theo document không đụng tới documents khác. | Rerun khôi phục từ 250 lên 733 points. Purge AAPL chỉ xóa đúng 2 điểm của AAPL, 4 công ty khác nguyên vẹn. | **ĐẠT** |
| **True Semantic Search** | Truy vấn bằng câu hỏi tiếng Anh độc lập có bộ lọc trả về đúng ngữ cảnh tài liệu. | Câu hỏi về supply chain trả về các chunks rủi ro nhà cung ứng của Apple với Score > 0.81. | **ĐẠT** |
| **Retrieval Service Latency & Concurrency** | Khởi động mô hình một lần, độ trễ truy vấn ấm P95 < 150ms, chịu tải đồng thời mượt mà. | Model warmup 1 lần; P50: 45.05ms, P95: 63.61ms (< 150ms SLA). Throughput: 35.39 req/s. | **ĐẠT** |
| **DataHub Lineage Completeness** | Truy vết 100% từ SearchHit về Qdrant, Iceberg Gold, Airflow DAG đến Raw JSON SEC. | Đầy đủ 7 nodes, 6 edges; URNs chuẩn DataHub; phát xuất sang GMS `:8082` và UI `:9002`. | **ĐẠT** |
| **Index Lifecycle Consistency Guard** | Chặn đứng việc publish nếu snapshot mismatch hoặc số dòng sai lệch. Hỗ trợ rollback an toàn. | Phát hiện mismatch snapshot `9999999999999999999`, chuyển `FAILED`, từ chối chuyển active serving. Rollback hoạt động tức thời. | **ĐẠT** |
| **Regression Safety** | Không ảnh hưởng tới Feature Store kỹ thuật hay các pipelines Quant/Trading. | **79 / 79 unit & integration tests PASSED (100%)**. Độ trễ Redis: 7.17ms. | **ĐẠT** |

---

## 7. Chuyển Tiếp Sang Stack B — B1 LLM Infrastructure & Compatibility Gate

Sau khi hoàn tất nghiệm thu toàn diện Stack A (A1 - A6.4), dự án kích hoạt **Stack B — B1 LLM Infrastructure & Compatibility Gate** nhằm audit hạ tầng và xác định phương án triển khai phục vụ mô hình ngôn ngữ lớn (LLM Serving) thật, tích hợp trực tiếp với các MCP Tools của Stack A mà không phá vỡ bất kỳ thành phần nào đã kiểm chứng.

### 7.1. Kết Quả Audit Hạ Tầng & Tương Thích Runtime (Phase B1)
- **Hạ tầng vật lý:** Apple M1 Pro (10 CPU cores, 16 Metal GPU cores), 32 GB Unified RAM (Khả dụng: ~5.23 - 8.64 GB), 401 GB SSD khả dụng. Docker 29.9.2 đang chạy ổn định 13 containers của Stack A.
- **Hiện trạng Kubernetes:** Cluster Linode LKE 3 nodes đang ở trạng thái `NotReady` (Kubelet ngừng báo trạng thái từ 01/11/2026).
- **Đánh giá vLLM / llm-d:** 
  - Docker Desktop trên macOS không hỗ trợ Metal GPU passthrough vào Linux container.
  - Chạy vLLM CPU FP16 đòi hỏi 18-22 GB RAM (vượt ngưỡng 8GB khả dụng $\to$ Out-Of-Memory) và throughput < 1-2 tok/s.
  - vLLM nội bộ container Docker trên macOS là **KHÔNG KHẢ THI** trên phần cứng hiện tại nếu không có GPU rời.
- **Phương án đề xuất & Bằng chứng thực nghiệm (Non-mock):**
  - **Local Real Serving Engine:** Sử dụng engine phục vụ cục bộ gia tốc Apple Metal GPU native, nạp mô hình thực `Qwen2.5-7B-Instruct` (Q4_K_M GGUF, dung lượng 4.68 GB VRAM, nằm trọn trong RAM khả dụng).
  - **Đo lường hiệu năng thực tế:** TTFT đạt **382.06 ms**, throughput đạt **25.26 tokens/s**, sinh chính xác cấu trúc gọi công cụ `tool_calls` cho `fetch_ticker_quant_features` và `predict_ticker_direction`. Tuyệt đối không dùng dữ liệu giả lập (mock inference).
  - **Kiến trúc Gateway & Khả năng di chuyển (Portability):** Toàn bộ lời gọi LLM được chuẩn hóa qua `AgentGateway` (:8088) và một `ModelConfig` duy nhất (`provider: OpenAI`, `baseUrl: http://agentgateway:8088/v1`). Khi có GPU cluster hoặc Linode LKE được kích hoạt lại, chỉ cần chuyển đổi upstream của Gateway sang Remote vLLM mà không thay đổi bất kỳ dòng mã agent nào.

### 7.2. Bằng Chứng & Tài Liệu Thẩm Định
- Tài liệu thẩm định chi tiết: [docs/STACK_B_LLM_INFRASTRUCTURE_GATE.md](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/docs/STACK_B_LLM_INFRASTRUCTURE_GATE.md)
- Bằng chứng đo lường thực nghiệm: [evidence/stack_b/b1_infrastructure_compatibility_audit.json](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/evidence/stack_b/b1_infrastructure_compatibility_audit.json)
- Trạng thái cổng: **GO FOR B2** (Đủ điều kiện chuyển tiếp sang triển khai Phase B2).

---

## 8. Kế Hoạch Triển Khai Điều Chỉnh Phase B2 (Revised B2 Implementation Plan & Acceptance Matrix)

Nhằm chuẩn hóa phương án kỹ thuật trước khi viết mã, Phase B2 được tái cấu trúc triệt để theo các nguyên tắc quản trị kiến trúc:

### 8.1. Phân Tách Tuyệt Đối Giữa Stack B và Stack C
- **Stack B (LLM Serving, Gateway & Cấu Hình Model — Phạm vi B2):**
  - Phục vụ mô hình thực tế cục bộ: Native Ollama/Metal `qwen2.5:7b` (Q4_K_M GGUF, 4.68 GB VRAM trên cổng `:11434`).
  - Triển khai **AgentGateway Standalone chính thức** (`cr.agentgateway.dev/agentgateway:1.7.0`) qua Docker với file cấu hình chuẩn [infra/agentgateway/config.yaml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/infra/agentgateway/config.yaml) (Data Plane `:3000`, Admin UI `:15000`). Tuyệt đối không viết custom FastAPI proxy rồi gán nhãn AgentGateway.
  - Cấu hình mô hình toàn cục `ModelConfig` chuẩn CRD `kagent.dev/v1alpha2` (`quant-llm-global`), lưu trữ dưới dạng GitOps template. **Không tuyên bố triển khai lên Kubernetes khi Linode LKE đang ở trạng thái `NotReady`**.
  - Xây dựng **Minimal E2E Interoperability Harness** (`tests/integration/test_llm_gateway_mcp_interop.py`) để xác nhận luồng tích hợp LLM ↔ Gateway ↔ MCP Tool Stack A.
- **Stack C (Agentic Platform Tier — Trì hoãn sang Phase sau):**
  - Không triển khai Coordinator Agent, kagent multi-agent fleet, hay A2A workflows trong Phase B2.
  - **Dành riêng milestone cho triển khai `aregistry` chính thức** (Helm chart `agentregistry`, Web UI `:12121`, Registry MCP `:31313`). Tuyệt đối không thay thế bằng custom SQLite/Python mock registry.

### 8.2. Khảo Sát Tài Nguyên, Bộ Nhớ & Phân Cấp Timeout Thực Tế
- **Ngân sách bộ nhớ:** RAM khả dụng trên macOS hiện tại là ~5.23 - 8.64 GB (với 13 containers Stack A đang chạy).
- **Khóa cứng Context Window:** Khóa `num_ctx = 8192` (tiêu tốn ~1.0 GB KV Cache). Tổng VRAM mô hình (4.68 GB) + KV Cache (1.0 GB) = **5.68 GB**, duy trì biên an toàn RAM $\ge 2.0$ GB để chống tràn swap/OOM.
- **Giới hạn đồng thời (Concurrency Cap):** Tối đa **2 luồng song song** trên AgentGateway.
- **Phân cấp Timeout:**
  - TTFT: ~380 ms, tốc độ sinh: ~25 tok/s.
  - LLM Completion timeout: **30.0s**.
  - Stack A MCP Tool timeout: Feast 5.0s, LightGBM 10.0s, RAG 15.0s.
  - AgentGateway upstream timeout: **45.0s** (cho toàn bộ round-trip).

### 8.3. Ma Trận Tiêu Chí Nghiệm Thu Cổng B2 (B2 Acceptance Matrix)

| Mã Cổng | Hạng mục kiểm tra | Tiêu chuẩn chấp thuận bắt buộc | Phương thức kiểm chứng | Kết quả dự kiến |
| :--- | :--- | :--- | :--- | :--- |
| **GATE-B2-1** | **AgentGateway Standalone** | Chạy container `agentgateway:1.7.0` thật; Admin UI mở được tại `:15000/ui`; Data Plane lắng nghe tại `:3000`. | `curl -s http://localhost:15000/ui` & `docker ps` | HTTP 200, Web UI hiển thị. |
| **GATE-B2-2** | **Xác thực Gateway Auth** | Không có Bearer token trả HTTP 401; token sai trả 401; token đúng trả 200. | `curl -i -H "Authorization: Bearer <KEY>"` | 401 Unauthorized / 200 OK. |
| **GATE-B2-3** | **LLM Proxying & TTFT SLA**| Gọi `/v1/chat/completions` qua Gateway đến Qwen2.5-7B; TTFT $< 1,000$ ms; Throughput $\ge 20$ tok/s. | Đo đạc stream token từ `:3000` | TTFT ~380ms, > 24 tok/s. |
| **GATE-B2-4** | **Real Function Calling** | Qwen2.5-7B phát sinh lệnh gọi công cụ hợp lệ `tool_calls` với tham số JSON chính xác. | Kiểm tra `finish_reason: "tool_calls"` | Schema JSON chuẩn OpenAI. |
| **GATE-B2-5** | **E2E LLM ↔ MCP Interop** | Lệnh gọi tool được chuyển tiếp đến MCP Server Stack A; thực thi trên Redis & LightGBM thật; LLM tổng hợp thành văn bản. | Chạy `test_llm_gateway_mcp_interop.py` | 100% dữ liệu thật, không mock. |
| **GATE-B2-6** | **Correlation & Error Tracing**| Header `X-Correlation-ID` được bảo toàn xuyên suốt; upstream lỗi báo đúng mã lỗi RFC-7807/domain. | Kiểm tra response headers & logs | Mã truy vết nhất quán. |
| **GATE-B2-7** | **Stack A Zero-Regression** | 23/23 tests Stack A (A6.1 - A6.4) tiếp tục PASS 100%; RAM khả dụng duy trì $\ge 2.0$ GB. | `pytest tests/integration/test_mcp_*.py` | 23 passed, RAM headroom OK. |

---

## 9. Hiện Trạng Triển Khai B2.1: Official AgentGateway Standalone (As-Built)

### 9.1. Kiến Trúc Triển Khai AgentGateway v1.7.0
- **Container Image:** `cr.agentgateway.dev/agentgateway:v1.7.0` (ARM64 native, Rust 1.99.0 runtime).
- **Phân tách Port & Bảo Mật:**
  - **Data Plane Gateway (`:3000`):** Phục vụ lưu lượng suy luận chuẩn OpenAI (`/v1/models`, `/v1/chat/completions`). Xác thực nghiêm ngặt bằng API Key Bearer (`policies.apiKey.mode: strict`).
  - **Admin UI Gateway (`127.0.0.1:15001`):** Phơi bày Web UI quản trị, ràng buộc chặt chẽ vào loopback host `127.0.0.1`, xác thực bằng token quản trị (`ADMIN_UI_API_KEY`). Cấm truy cập từ IP mạng ngoài LAN (kiểm chứng trả `Connection Refused` trên `192.168.1.9`).
  - **Internal Admin Port (`:15000`):** Hoàn toàn cô lập nội bộ container, không mở ra host.
- **Upstream Routing:** Định tuyến tới Native Ollama trên host macOS qua `http://host.docker.internal:11434/v1` với `num_ctx: 4096`.
- **Trạng thái & Lưu trữ (Persistence):** Cơ sở dữ liệu SQLite lưu tại `infra/agentgateway/data/agentgateway.db`. Khôi phục trạng thái hoàn toàn sau khi restart container trong 0.41 giây.

---

## 10. Hiện Trạng Triển Khai B2.2: kagent ModelConfig CRD & Security Hardening (As-Built)

### 10.1. Khóa Phiên Bản kagent & CRD Schema
- **Phiên bản kagent được ghim:** `kagent v0.7.2` (dòng 0.x ổn định).
- **CRD API Version:** `kagent.dev/v1alpha2` (nghiêm ngặt không trộn lẫn với `v1alpha3` hay `api.kagent.dev/v1alpha3`).
- **Tập tin cấu hình Model:** [configs/llm/model_config.yaml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/configs/llm/model_config.yaml)
  - `provider: OpenAI` (driver OpenAI của kagent phục vụ mọi endpoint tương thích OpenAI).
  - `model: "qwen2.5:7b"` (khớp chính xác với model đang phục vụ trên Ollama/Gateway).
  - `apiKeySecret: agentgateway-credentials`, `apiKeySecretKey: api-key`.
  - `openAI.baseUrl: "http://agentgateway.quant-system.svc.cluster.local:3000/v1"` (chuẩn Kubernetes Cluster DNS, không dùng `host.docker.internal` làm URL mặc định của K8s).
- **Tập tin Secret mẫu:** [configs/llm/agentgateway_secret.yaml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/configs/llm/agentgateway_secret.yaml) (chuẩn Kubernetes Secret loại `Opaque`, nạp token qua SealedSecrets/Vault).
- **Tập tin Service cầu nối:** [configs/llm/agentgateway_service.yaml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/configs/llm/agentgateway_service.yaml) (Service loại `ExternalName` phân giải cluster DNS sang host gateway trong môi trường hybrid; chuyển sang `ClusterIP` khi AgentGateway chạy trong pod K8s).

### 10.2. Chiến Lược Mạng & Quản Trị Bí Mật (Docker vs Kubernetes)
```mermaid
flowchart LR
    subgraph K8s["Kubernetes Cluster (Stack C / Production)"]
        KAgentPod["kagent Agent Pod<br/>Driver: OpenAI"]
        K8sSecret["Secret: agentgateway-credentials<br/>Key: api-key"]
        K8sSvc["Service: agentgateway<br/>quant-system.svc.cluster.local:3000"]
        KAgentPod -->|"Đọc API Key"| K8sSecret
        KAgentPod -->|"http://agentgateway.quant-system:3000/v1"| K8sSvc
    end

    subgraph Hybrid["Cầu Nối Mạng (Hybrid / Dev Mode)"]
        K8sSvc -->|"type: ExternalName"| AGW
    end

    subgraph Host["Docker & macOS Host (Stack B - As-Built)"]
        AGW["AgentGateway v1.7.0<br/>Port :3000 (Data Plane)<br/>Port 127.0.0.1:15001 (Admin UI)"]
        Ollama["Native Ollama (Metal GPU)<br/>host.docker.internal:11434<br/>Model: qwen2.5:7b"]
        AGW -->|"Upstream Proxy"| Ollama
    end
```

### 10.3. Báo Cáo Kiểm Toán An Toàn & Đề Kháng Lỗi (Security & Resilience Audits)
1. **Kiểm toán Rò Rỉ Token (Zero Leak Audit):**
   - Đã xoay toàn bộ secrets sang khóa ngẫu nhiên mới (`GATEWAY_API_KEY`, `ADMIN_UI_API_KEY`, `SESSION_KEY`) lưu trong `.env` (nằm trong `.gitignore`).
   - Xóa bỏ toàn bộ fallback keys trong [infra/docker-compose.agentgateway.yml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/infra/docker-compose.agentgateway.yml), áp dụng cú pháp `:?` bắt buộc có biến môi trường.
   - Quét log container `docker logs quant_agentgateway`: xác nhận **KHÔNG** ghi nhận bearer token (chỉ log error description).
   - Quét nhị phân SQLite `agentgateway.db`: xác nhận **KHÔNG** chứa token trong các bảng telemetry.
   - Thử nghiệm gửi token sai: xác nhận response 401 **KHÔNG** phản chiếu (reflect) token của client.
2. **Cô Lập Giao Diện Admin UI (Loopback Isolation):**
   - Cổng `:15001` chỉ lắng nghe trên `127.0.0.1`.
   - Kết nối từ IP LAN (`192.168.1.9:15001` và `10.14.169.32:15001`) trả về `Connection Refused`. Cổng nội bộ `:15000` đóng hoàn toàn.
3. **Đề Kháng Ngắt Kết Nối Upstream (Outage Handling):**
   - Truy vấn model không tồn tại trả về HTTP 404 chuẩn OpenAI (`model_not_found`).
   - Thử nghiệm endpoint upstream không phản hồi (`Connect: Connection refused`): Gateway trả về HTTP 503 `Service Unavailable` tức thời trong 3ms, không crash tiến trình, không gây nghẽn route `qwen2.5:7b` đang khỏe mạnh.
4. **Độ Ổn Định Bộ Nhớ & Swap (Stability Benchmark):**
   - AgentGateway tiêu thụ **41.28 MiB RAM** (dưới ngưỡng 100 MiB cho phép).
   - Biến thiên bộ nhớ Swap trước và sau chuỗi suy luận liên tục: **0 MB swap delta** (Swap giữ nguyên 12411.00 MB / 13312.00 MB, không memory leak).
5. **Hồi Quy Toàn Diện:**
   - 41/41 unit & integration tests liên quan đến Stack A và Stack B PASSED (10/10 B2.2 hardening, 8/8 B2.1 gateway, 23/23 Stack A MCP). Zero regression.

---

## 11. Hiện Trạng Triển Khai B2.3: Minimal LLM ↔ MCP Interoperability Harness (As-Built)

### 11.1. Bản Chất Kỹ Thuật: Vòng Lặp Không Tự Trị (Deterministic Non-Autonomous Harness)
Hệ thống tuân thủ nghiêm ngặt ranh giới Stack B vs Stack C:
- **Stack B (LLM Serving, Gateway, Tool Interop):** Chỉ hiện thực vòng lặp 2 lượt tối thiểu:
  $$\text{Turn 1 (Prompt + Tools)} \longrightarrow \text{MCP Tool Execution} \longrightarrow \text{Turn 2 (Correlated Synthesis)} \longrightarrow \text{Final Grounded Response}$$
  Tuyệt đối không sử dụng vòng lặp `while True`, không triển khai autonomous decision making, không có multi-agent coordinator hay A2A fleet.
- **Harness Module:** [src/quant_edai/research_agent/interop_harness.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/research_agent/interop_harness.py)
  - Khám phá công cụ động từ Stack A MCP Server qua `QuantMCPClient.list_tools()`.
  - Dịch schema MCP (`name`, `description`, `input_schema`) sang định dạng chuẩn OpenAI Tool Call (`type: "function"`).
  - Gửi request đến AgentGateway `:3000/v1/chat/completions` với Bearer token và header `X-Correlation-ID`.
  - Thực thi các lệnh gọi công cụ qua `QuantMCPClient.call_tool(name, arguments)`.
  - Ghép nối `tool_call_id` vào thông điệp role `tool` và gửi lại Gateway để LLM tổng hợp câu trả lời cuối cùng có căn cứ (grounded answer).

### 11.2. Bằng Chứng Thực Nghiệm E2E (Non-Mock Live Evidence)
Artifact: [evidence/stack_b/b2_3_minimal_interop_evidence.json](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/evidence/stack_b/b2_3_minimal_interop_evidence.json)
- **Truy vấn kiểm chứng:** *"Analyze AAPL quantitative features and direction prediction. State the model version, key features, and explicitly clarify if data is realtime or historical."*
- **Turn 1 (Tool Call Generation):** Qwen2.5-7B phát sinh chính xác 2 tool calls song song:
  1. `fetch_ticker_quant_features({"ticker": "AAPL"})` (ID: `call_nv6me7b1`)
  2. `predict_ticker_direction({"ticker": "AAPL"})` (ID: `call_za609uhd`)
- **Thực thi công cụ thực tế:**
  - `fetch_ticker_quant_features`: Nạp từ Feast Redis online store (10 chỉ số kỹ thuật), bảo toàn phả hệ (`ds_canonical_4y_pilot`, `gold`), thời gian `feature_event_time: 2026-10-30T16:00:00`, độ trễ 1180ms.
  - `predict_ticker_direction`: Thực thi mô hình LightGBM thật `champion_lgbm` (`lgbm-20261113T025254Z-ds_canonical_4y_eval_s05`), nhãn `DOWN` (xác suất UP 35.41%, độ tin cậy 64.59%), horizon `next_day_forward_1d`, độ trễ 2022ms.
- **Turn 2 (Grounded Synthesis):** LLM tổng hợp phân tích kỹ thuật chuẩn xác, đối chiếu các chỉ báo RSI (66.38), MACD (0.6455), Moving Averages, và **nhận diện rành mạch dữ liệu lịch sử:**
  > *"The data used for this prediction is historical and not real-time, with a data age of approximately 22.7 days (feature event time 2026-10-30T16:00:00). For real-time predictions, live streaming data would be required."*
- **Kiểm tra biên (Edge Cases):**
  - **No-tool query:** Câu hỏi lý thuyết ("What is RSI?") trả lời trực tiếp dạng văn bản, `finish_reason: "stop"`, không kích hoạt công cụ.
  - **Invalid arguments:** Ticker không hợp lệ (`INVALID_TICKER_999`) trả về mã lỗi `NOT_FOUND` an toàn, không crash hệ thống.
  - **Missing tool:** Công cụ không tồn tại trả về lỗi `Unknown tool` có cấu trúc.
  - **Timeout:** Cấu hình timeout ngắn ngắt kết nối an toàn với socket timeout.
- **Tài nguyên:** RAM AgentGateway duy trì ở **45.91 MiB**, Swap delta = **0 MB**.
- **Trạng thái Mạng Hybrid K8s:** Đánh dấu rõ **`UNVERIFIED (Pending live in-cluster Kubernetes verification)`** đối với Service `ExternalName` cho đến khi cluster Linode LKE hoạt động trở lại.

---

## 12. Hiện Trạng Triển Khai B2.4: Final Integration & Acceptance Gate (As-Built & Verified)

### 12.1. Mục Tiêu & Tiêu Chí Nghiệm Thu
Phase B2.4 thực hiện nghiệm thu toàn diện E2E giữa LLM Serving thật (`Qwen2.5-7B` native Metal qua official `AgentGateway v1.7.0`) và hệ thống công cụ Stack A MCP Server, đáp ứng 8 yêu cầu kiểm thử khắt khe:
1. **Kiểm chứng toàn bộ 3 MCP Tools:** Bao gồm RAG SEC 10-K `search_filing_chunks`, Feast Redis `fetch_ticker_quant_features`, và LightGBM `predict_ticker_direction`.
2. **Khẳng định tính xác thực (Grounded Answer Assertions):** Khẳng định câu trả lời tổng hợp trích dẫn chính xác `chunk_id`, `section_key`, `score`, phả hệ (`provenance`), phiên bản mô hình, và cảnh báo dữ liệu lịch sử (~22.7 ngày tuổi). Tuyệt đối cấm hallucination/fabrication.
3. **Kiểm thử các chế độ lỗi (Fault Modes & Graceful Handling):** Xử lý ngoại lệ có cấu trúc cho Ticker không tồn tại (`NOT_FOUND`), công cụ không tồn tại (`unregistered_tool`), tham số không hợp lệ, và timeout mạng.
4. **Đo đạc độ trễ & thông lượng token (Latency Breakdown & Throughput):** Ghi nhận TTFT, độ trễ từng tool, thời gian Turn 1, Turn 2, tổng E2E, và tốc độ sinh token (~16.5 tok/s).
5. **Streaming & Cancellation:** Kiểm tra Server-Sent Events (SSE) trên `/v1/chat/completions` và khả năng hủy kết nối an toàn (mid-stream abort), phục hồi tức thời.
6. **Kiểm tra tải đồng thời & giám sát tài nguyên (Concurrency & Stability):** Chạy đồng thời 2 quy trình E2E; xác minh độ ổn định của host swap (**Swap delta = 0 MB**) và bộ nhớ AgentGateway (**~25-30 MiB**).
7. **Bảo toàn tính an toàn GitOps & Secret Management:** Manifest kagent ModelConfig tuân thủ CRD `kagent.dev/v1alpha2`, `ExternalName` networking ghi chú `UNVERIFIED`, zero rò rỉ secret.
8. **Bảo toàn tuyệt đối Stack A (Zero Regression):** Chạy hồi quy toàn bộ 55 tests liên quan (Stack A + Stack B), 100% PASS.

### 12.2. Bằng Chứng Thực Nghiệm B2.4 (Artifact: `evidence/stack_b/b2_4_final_acceptance_gate.json`)

#### 12.2.1. SEC Form 10-K RAG Search với Trích Dẫn Thực Tế:
- **Truy vấn:** *"Search SEC 10-K filing chunks for AAPL regarding supply chain risks with query='supply chain' and ticker='AAPL'. Cite the specific chunk_id, section, and key findings."*
- **Công cụ thực thi:** `search_filing_chunks` (Qdrant `financial_filings_en_active` + BGE-small-en-v1.5). Trả về 5 passages thực tế:
  - `AAPL_10-K_risk_factors_01_002` (score 0.7101, section `risk_factors`, snapshot `5192720081250031668`): Đối tác gia công tại Trung Quốc, Ấn Độ, Nhật Bản, Hàn Quốc, Đài Loan, Việt Nam; rủi ro thuế quan và địa chính trị.
  - `AAPL_10-K_risk_factors_02_003` (score 0.6912): Nguồn cung bán dẫn, bộ nhớ và lưu trữ từ nhà cung cấp độc quyền/hạn chế.
  - `AAPL_10-K_risk_factors_01_006` (score 0.6803): Gián đoạn vận hành chuỗi cung ứng do thiên tai và an toàn công cộng.
  - `AAPL_10-K_risk_factors_02_019` (score 0.6720): Phụ thuộc vào hệ thống CNTT và rủi ro gián đoạn mạng ERP.
  - `AAPL_10-K_mda_19_000` (score 0.6650, section `Item 7. MD&A`): Nghĩa vụ mua sắm sản xuất **$89.7 tỷ USD** ($82.7 tỷ phải trả trong 12 tháng).
- **Tổng hợp từ LLM:** Qwen2.5-7B trích dẫn đầy đủ và chính xác 100% các `chunk_id` và số liệu tài chính trên, không thêm bớt dữ liệu bịa đặt.

#### 12.2.2. Phân Tích Định Lượng & Dự Báo Giá:
- **Truy vấn:** *"Fetch quantitative features and direction prediction for AAPL. State the model name, predicted direction, and whether the data is real-time or historical."*
- **Công cụ thực thi:**
  - `fetch_ticker_quant_features`: 10 chỉ số kỹ thuật từ Redis online store sub-10ms (RSI 66.38, Volatility 0.0426, Volume SMA 305).
  - `predict_ticker_direction`: LightGBM Classifier `champion_lgbm` (`lgbm-20261113T025254Z-ds_canonical_4y_eval_s05`), nhãn `DOWN` (confidence 64.59%, xác suất UP 35.41%), horizon `next_day_forward_1d`.
- **Tổng hợp từ LLM:** Khẳng định nhãn `DOWN` với độ tin cậy 64.59%, và đưa ra cảnh báo bắt buộc:
  > *"The data used for this prediction is historical and not real-time, with a data age of approximately 22.7 days (feature event time 2026-10-30T16:00:00). Stale data policy: REJECT_REALTIME_CLAIM_FOR_HISTORICAL_BAR."*

#### 12.2.3. Xử Lý Các Chế Độ Lỗi (Fault Modes):
- Ticker `NONEXISTENT_9999` $\to$ MCP trả về `status: NOT_FOUND` $\to$ LLM phản hồi văn minh: *"I was unable to fetch the quant features for the ticker NONEXISTENT_9999 as it does not exist in the system."*
- Công cụ không đăng ký `unregistered_tool_xyz` $\to$ trả về lỗi `Unknown tool: unregistered_tool_xyz` có cấu trúc.
- Tham số không hợp lệ $\to$ trả về `status: ERROR` / `INVALID_INPUT`.

#### 12.2.4. Streaming & Hủy Kết Nối (Socket Cancellation):
- Yêu cầu SSE streaming trên `/v1/chat/completions` trả về từng chunk `data: {"id":"chatcmpl-...", ...}` với `content-type: text/event-stream`.
- Khi đóng socket giữa chừng (mid-stream abort), AgentGateway hủy phiên gọn gàng, không treo luồng nội bộ, và ngay lập tức trả lời HTTP 200 cho request tiếp theo.

#### 12.2.5. Kiểm Tra Tải Đồng Thời & Tài Nguyên:
- Hai luồng E2E đồng thời (`asyncio.gather`) hoàn thành thành công 100%.
- Host Swap đo đạc: Trước = 13803.12 MB, Sau = 13803.12 MB $\to$ **Swap Delta = 0 MB**.
- AgentGateway container memory: **30.5 MiB** (Rất nhỏ so với ngân sách 100 MiB).

### 12.3. Tổng Kết Kết Quả Kiểm Thử Toàn Diện (Regression Summary)
- `tests/integration/test_mcp_gateway_e2e_acceptance.py`: **7/7 PASSED** (B2.4 Acceptance Suite).
- `tests/integration/test_llm_gateway_mcp_interop.py`: **7/7 PASSED** (B2.3 Interop Suite).
- `tests/integration/test_kagent_modelconfig_and_gateway_hardening.py`: **10/10 PASSED** (B2.2 Hardening Suite).
- `tests/integration/test_agentgateway_deployment.py`: **8/8 PASSED** (B2.1 Gateway Suite).
- `tests/integration/test_mcp_server.py`: **5/5 PASSED** (Stack A MCP Base Suite).
- `tests/integration/test_mcp_reliability_governance.py`: **8/8 PASSED** (Stack A MCP Reliability).
- `tests/integration/test_mcp_e2e_acceptance.py`: **10/10 PASSED** (Stack A MCP Acceptance).
- **TỔNG CỘNG: 55/55 TESTS PASSED (100% Tỷ lệ thành công, Zero Regression).**

### 12.4. Phán Quyết Cổng Nghiệm Thu Cuối Cùng (Final Gate Verdict)
$$\mathbf{GO\ FOR\ STACK\ C}$$
Hạ tầng Stack B đã đáp ứng trọn vẹn 100% tiêu chí chấp thuận (acceptance criteria). Toàn bộ ranh giới đã được tôn trọng nghiêm ngặt (không triển khai Agent Runtime trong Stack B, không mock dữ liệu hay suy luận). Hệ thống sẵn sàng cho việc triển khai Agent Runtime, Tool Execution Loop và các ứng dụng nghiên cứu tài chính tại Stack C.

---

## 13. Hiện Trạng Triển Khai B2.5: Final Handoff Hardening (As-Built & Verified)

### 13.1. Mục Tiêu Củng Cố Trước Khi Bàn Giao Sang Stack C
Tiểu giai đoạn B2.5 thực hiện các biện pháp tôi luyện (hardening) theo chuẩn production trước khi chính thức mở cổng sang Stack C:
1. **Xác Minh Nguồn Sự Thật SEC EDGAR Độc Lập (P1):** Kiểm tra trực tiếp cả 5 bộ 10-K (`AAPL`, `AMZN`, `GOOGL`, `MSFT`, `NVDA`) qua `data.sec.gov/submissions/` và văn bản HTML gốc trên `sec.gov/Archives/edgar/data/...`; tách rạch ròi 2 trạng thái `LOCAL_SEED_UNVERIFIED` và `SEC_ARCHIVE_VERIFIED` trong [manifest.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/manifest.py).
2. **Paired Benchmark Cold vs Warm & Xóa Hardcode Evidence (P1):** Chạy đo luân phiên ABBA giữa Ollama Direct và AgentGateway trên **cùng model runtime (`qwen2.5:7b-ctx8k`)**, tách riêng Cold (UUID prefix triệt tiêu KV cache) và Warm (KV cache hit), cùng `max_tokens=80`, `temperature=0.0`, `seed=42`. Loại bỏ 100% số liệu hardcode khỏi `generate_b2_5_evidence()`.
3. **Khóa `num_ctx=8192` Thực Tế & Xóa Dead Config (P2):** Dùng Modelfile khai báo [Modelfile.qwen2.5-7b-ctx8k](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/configs/llm/Modelfile.qwen2.5-7b-ctx8k) (`PARAMETER num_ctx 8192`), xóa dead config `defaults.options.num_ctx: 4096` khỏi [infra/agentgateway/config.yaml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/infra/agentgateway/config.yaml), ánh xạ alias `qwen2.5:7b` $\to$ `qwen2.5:7b-ctx8k`, và kiểm chứng trực tiếp qua Ollama `/api/ps`.
4. **Đo Thực Tế Context Optimization, Mid-Stream Cancellation & Bounded Concurrency:** Mọi chỉ số đo trực tiếp trên hệ thống sống (tối ưu cho MacBook M1 32GB RAM).

### 13.2. Bằng Chứng Thực Nghiệm Sống 100% (Artifacts: `b2_5_handoff_hardening.json` & `sec_source_verification.json`)

#### 13.2.1. Khóa Runtime `num_ctx=8192` (Giải Quyết Config-vs-Runtime Drift):
- **Vấn đề đã xử lý:** Trước đây `defaults.options.num_ctx: 4096` trong `config.yaml` bị endpoint OpenAI `/v1/chat/completions` của Ollama bỏ qua, khiến `llama-server` cấp phát mặc định `-c 32768` (~5.92 GB RSS).
- **Cấu hình thực thi mới:**
  - Modelfile: `FROM qwen2.5:7b` + `PARAMETER num_ctx 8192` (`qwen2.5:7b-ctx8k`, dùng chung 100% blob weights, không tốn thêm đĩa).
  - AgentGateway `config.yaml`: `name: "qwen2.5:7b"` $\to$ `params.model: "qwen2.5:7b-ctx8k"` (đã xóa hoàn toàn `defaults.options.num_ctx`).
- **Kiểm chứng sống qua `ollama ps` / `/api/ps`:**
  - `ollama_ps_active_model`: `qwen2.5:7b-ctx8k`
  - `ollama_ps_context_length`: **`8192`** (`llama-server ... -c 8192 -np 1`)
  - `ollama_llama_server_rss_mb`: **`~4,889 – 5,060 MB`** (giảm ~1.0 GB RAM so với 32K, vẫn đủ khoảng trống an toàn cho prompt RAG + MCP ~2.2k–3.5k tokens mà không bị context-shift).

#### 13.2.2. Paired Benchmark Độc Lập Cold vs Warm (Direct Ollama vs AgentGateway):
Tất cả lượt đo dùng chung model runtime `qwen2.5:7b-ctx8k`, `max_tokens=80`, `temperature=0.0`, `seed=42`, `stream=true`, thứ tự luân phiên ABBA (`Direct → GW → GW → Direct`):

| Kịch bản đo | Chỉ số | Direct Ollama (`:11434`) | AgentGateway (`:3000`) | Paired Delta (GW − Direct) |
| :--- | :--- | :---: | :---: | :---: |
| **Pure HTTP + Auth (`/v1/models`, N=20)** | P50 / P95 | 4.71 ms / 8.93 ms | **1.55 ms / 1.98 ms** | −3.17 ms *(GW trả list từ RAM)* |
| **Cold / No KV Cache (UUID prefix, N=3 pairs)** | TTFT P50 / Mean | 439.41 ms / 435.36 ms | **466.91 ms / 461.97 ms** | +11.12 ms P50 (+26.61 ms mean) |
| **Cold / No KV Cache** | Pure Gen P50 | 22.16 tok/s | **21.10 tok/s** | Không suy giảm đáng kể |
| **Warm / KV Cache Hit (Fixed prompt, N=3 pairs)** | TTFT P50 / Mean | 48.33 ms / 51.50 ms | **50.98 ms / 52.63 ms** | **−0.67 ms P50 (+1.13 ms mean)** |
| **Warm / KV Cache Hit** | Pure Gen P50 | 21.48 tok/s | **22.00 tok/s** | Tương đương (~0% hao hụt) |
| **Warm / KV Cache Hit** | Total Latency P50 | 3,723.00 ms | **3,642.04 ms** | −10.00 ms *(trong biên dao động GPU)* |

> **Kết luận khoa học:** AgentGateway xử lý tầng HTTP/Auth trong ~1.55 ms (P50) và không gây suy giảm throughput sinh token ở cả trạng thái Cold lẫn Warm (TTFT delta ở trạng thái Warm chỉ ~1 ms mean; ở trạng thái Cold trong khoảng ~11–27 ms bao gồm biên dao động prefill GPU).

#### 13.2.3. Tối Ưu Hóa Ngữ Cảnh Đo Trực Tiếp & Trạng Thái Thực Thi Timeout:
- **Đo trực tiếp trên output thật của MCP Server:**
  - `search_filing_chunks` (top 5 hits sống từ Qdrant): `11,217 bytes` $\to$ `8,357 bytes` (**giảm 25.50%**, bảo toàn 100% `chunk_id`, `score`, `section_key`, `text`, `document_id`, `published_at`, `ingested_at`).
  - `fetch_ticker_quant_features` (sống từ Redis): `2,293 bytes` $\to$ `1,615 bytes` (**giảm 29.57%**, loại bỏ `raw_features` trùng lặp, giữ nguyên 10 chỉ số kỹ thuật, `provenance` và `freshness`).
- **Trạng thái thực thi Timeout theo từng tầng (Minh bạch):**
  - **Đã thực thi trong code (`mcp_server/server.py`):** `fetch_ticker_quant_features` = `5.0s`, `predict_ticker_direction` = `10.0s`, `search_filing_chunks` = `15.0s`.
  - **Ngân sách khuyến nghị & chuyển giao Stack C:** Turn 1 = `15.0s`, Turn 2 = `45.0s`, E2E target = `60.0s`, hard cutoff = `90.0s`. Chuyển đổi `interop_harness.py` sang `httpx.AsyncClient` với shared deadline propagation xuyên tầng (`Client → Gateway → MCP`) được đưa vào hạng mục đầu tiên của Stack C Agent Runtime.

#### 13.2.4. Thẩm Định Nguồn Sự Thật SEC EDGAR Độc Lập (Receipt: `evidence/stack_b/sec_source_verification.json`):
- **Kiểm chứng trực tiếp live API `data.sec.gov/submissions/` + văn bản HTML gốc trên `sec.gov/Archives/edgar/data/`:**
  - **5/5 bộ 10-K đạt `SEC_ARCHIVE_VERIFIED`:**
    1. `AAPL` (`CIK 0000320193`, Accession `0000320193-26-000026`, Filing `2026-11-03`, Period `2026-09-26`, `aapl-20260926.htm`) — **6/6 anchors khớp nguyên văn**, gồm: `"manufacturing purchase obligations of $89.7 billion"`, `"$82.7 billion payable within 12 months"`, `"September 26, 2026"`.
    2. `AMZN` (`0001018724-26-000004`, `amzn-20251231.htm`) — **3/3 anchors khớp**.
    3. `GOOGL` (`0001652044-26-000018`, `goog-20251231.htm`) — **3/3 anchors khớp**.
    4. `MSFT` (`0001193125-26-323660`, `msft-20260630.htm`) — **3/3 anchors khớp**.
    5. `NVDA` (`0001045810-26-000021`, `nvda-20260125.htm`) — **3/3 anchors khớp**.
- **Chính sách Fail-Closed trong `manifest.py`:** Không có receipt sống hoặc file JSON trên đĩa sai khác SHA-256 $\to$ tự động hạ về **`LOCAL_SEED_UNVERIFIED`** (`accession_number = null`), tuyệt đối không tự đóng dấu xác minh từ dictionary tĩnh.

#### 13.2.5. Hủy Luồng Sống (Mid-Stream Cancellation) & Tải Đồng Thời Giới Hạn:
- **Live Cancellation:** Hủy kết nối SSE sau 2 chunks (`318.51 ms`), request probe kế tiếp nhận HTTP 200 trong **`301.20 ms`** (khẳng định Ollama giải phóng GPU worker ngay lập tức).
- **Bounded Concurrency (2 workflows đồng thời):**
  - Run 1 (`fetch_ticker_quant_features`): `10.81s` (`SUCCESS`), Run 2 (`predict_ticker_direction`): `16.20s` (`SUCCESS`).
  - Host Swap delta: **`0.0 MB`** (`4986.0 MB → 4986.0 MB`), `Swapouts` delta: **`0`**, Ollama RSS: `5,060.19 MB`, AgentGateway: `78.53 MiB`, **0 zombie processes**.

### 13.3. Phạm Vi Chưa Kiểm Chứng & Chuyển Giao Rạch Ròi (Unverified / Deferred Scope)
- **Kubernetes in-cluster & `ExternalName` Service:** **`UNVERIFIED`** — chuyển sang Kubernetes Foundation (đề xuất chuyển từ `ExternalName` sang Kustomize overlays `local-kind` / `prod-k8s`).
- **Shared Async Deadline Propagation (`Client → Gateway → MCP`):** chuyển sang đầu Stack C Agent Runtime (`httpx.AsyncClient` + gateway timeout config).
- **Long-duration Cancellation & Memory Soak Test:** chuyển sang Stability Gate của Stack C / Kubernetes.

### 13.4. Phán Quyết Bàn Giao Chính Thức (Final Handoff Verdict)

$$\Huge\mathbf{GO\ FOR\ STACK\ C}$$

**Phán quyết:** Toàn bộ 2 vấn đề P1 (SEC source truth độc lập + Paired cold/warm benchmark sạch không hardcode) và P2 (`num_ctx=8192` thực tế) đã được xử lý triệt để, có bằng chứng thực nghiệm sống 100% và bảo toàn toàn vẹn Stack A. Dự án sẵn sàng chuyển sang **Stack C: Agent Runtime & Financial Research Applications**.

---

## 14. Stack A/B Handoff — Iceberg Catalog Persistence, Recovery & Credential Revocation (As-Built)

### 14.1. Kết Quả Kiểm Toán Nguyên Nhân Gốc Rễ (`snapshot_consistent=False`)
Artifact bằng chứng: [evidence/stack_b/catalog_persistence_and_recovery.json](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/evidence/stack_b/catalog_persistence_and_recovery.json)

| Thành phần lưu trữ | Backend & Volume thực tế | Trạng thái bền vững | Nguyên nhân & Khắc phục |
| :--- | :--- | :---: | :--- |
| **Iceberg REST Catalog** (`quant_iceberg_rest :8181`) | `JdbcCatalog` $\to$ PostgreSQL `quant_db` (`public.iceberg_tables`, volume `postgres_data`) + MinIO `s3://lakehouse/` (`minio_data`) | **Bền vững sẵn** | Không mất dữ liệu khi `make up`. `snapshot_consistent=False` xảy ra do Airflow `dag_rag_10k_gold` chạy lặp `DELETE+INSERT` trên đúng 733 bản ghi giống hệt nhau (1,576,150 bytes), đẩy `refs.main` lên snapshot `3540242087731909976` (seq 17) bị `IndexLifecycleManager` từ chối (`FAILED`) trong khi Qdrant/Feast/Gold export giữ ở snapshot đã publish `5192720081250031668` (seq 13). Đã dùng **Iceberg atomic `set-snapshot-ref`** đưa `refs.main` về `5192720081250031668` (`00019-...metadata.json`), **bảo toàn toàn bộ 17 snapshots lịch sử**, đồng thời bổ sung guard chống ghi lặp theo SHA-256 trong [iceberg_sync.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/iceberg_sync.py). |
| **Snapshot Alignment Guard** ([qdrant_sync.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/qdrant_sync.py)) | `verify_iceberg_snapshot_alignment()` | **Fail-Closed** | Trước đây trả về `(True, export_id, None)` khi Iceberg REST ngừng hoạt động (che giấu sự cố). Đã chuyển sang **fail-closed**: trả `(False, export_id, None)` khi catalog unreachable và tự phục hồi `True` khi catalog lên lại mà không cần sync thủ công. |
| **Feast Redis Online Store** (`quant_redis :6379`) | Volume `redis_data:/data` | **Bền vững AOF+RDB** | Trước đây [docker-compose.yml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/infra/docker-compose.yml) tắt lưu đĩa (`--save "" --appendonly no`) làm trắng 770 keys mỗi lần restart. Đã bật `--appendonly yes --appendfsync everysec --save 60 1`; kiểm chứng restart giữ nguyên **770/770 keys** (733 RAG chunks + 16 quant tickers) trong 0.01s. |
| **Qdrant Vector DB** (`qdrant :6333`) | Bind mount `~/Desktop/qdrant_storage:/qdrant/storage` | **Bền vững sẵn** | Alias `financial_filings_en_active` $\to$ `financial_filings_en_v1` (733 points, snapshot `5192720081250031668`) giữ nguyên sau restart. |
| **AgentGateway Admin UI** (`quant_agentgateway :15001`) | `.env` (git-ignored) + SQLite volume | **Đã xoay khóa** | Đã thu hồi/xoay khóa `ADMIN_UI_API_KEY` cũ (`adm_02a6...` từng xuất hiện trong query string thử nghiệm $\to$ HTTP **401 Unauthorized**); khóa mới chỉ dùng qua header `Authorization: Bearer` (**HTTP 200**), xác minh zero leak trong logs, configs và SQLite. |

### 14.2. Bằng Chứng Kiểm Thử Restart, Outage & Auto-Recovery (Zero Manual Sync)
Suite kiểm thử: [tests/integration/test_catalog_persistence_and_recovery.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/tests/integration/test_catalog_persistence_and_recovery.py) (**6/6 PASSED**):
- **Repeated Iceberg Restarts (2x liên tiếp):**
  - Cycle 1: phục hồi trong **1.13s**, `snapshot_consistent=True`, `export=live=5192720081250031668`, `points_count=733`, `active_index_version=v1.0.0-5192720081250031668`.
  - Cycle 2: phục hồi trong **0.62s**, giữ nguyên 100% tính nhất quán, không cần sync thủ công.
- **Iceberg Catalog Outage & Auto-Recovery:**
  - Khi `docker stop quant_iceberg_rest`: `snapshot_consistent=False`, `live_iceberg_snapshot_id=None` (**Fail-Closed verified**).
  - Khi `docker start quant_iceberg_rest`: tự động phục hồi sau **0.61s** về `snapshot_consistent=True`, `live_iceberg_snapshot_id=5192720081250031668` (**0 thao tác sync thủ công**).
- **Redis Restart Durability:** `770 keys` trước restart $\to$ `770 keys` sau restart (`0.01s`, zero key loss).
- **Idempotent Startup (`docker compose up -d`):** Bảo toàn nguyên vẹn toàn bộ state Iceberg, Redis và Qdrant.

### 14.3. Nghiệm Thu Đóng Khoảng Trống Cuối Cùng Trước Stack C1 (Final Stack A/B Handoff Validation)
Artifact bằng chứng: [evidence/stack_b/final_handoff_validation.json](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/evidence/stack_b/final_handoff_validation.json)

1. **Airflow `dag_rag_10k_gold` Chạy Thực 2 Lần Liên Tiếp (Dữ Liệu Không Đổi):**
   - Phát hiện và sửa lỗi thiếu tham số `snapshot_id` trong `emit_rag_lineage()` ([datahub_rag_lineage.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/rag/datahub_rag_lineage.py)) làm task 5 (`emit_datahub_lineage_and_lifecycle`) văng `TypeError`.
   - Chạy tuần tự 2 lượt thực qua Airflow (`handoff_verified_run_1` = **101.7s**, `handoff_verified_run_2` = **101.7s**), cả 5/5 tasks mỗi lượt đều `success` trên attempt 1.
   - **0 snapshot Iceberg mới** được tạo ở cả 3 tầng: Bronze (`8859685035151819357`, 12 snaps), Silver (`8743225311518270408`, 12 snaps), Gold (`5192720081250031668`, 17 snaps). Retrieval Service `/v1/retrieval/ready` giữ `200 ready`, `snapshot_consistent=True`, `points_count=733`.
   - *Ghi chú vận hành M1 (Docker VM 7.75 GiB):* Chạy đồng thời 3 DAG PyTorch+Spark vượt RAM Docker VM (OOM `-9`); khuyến nghị đặt `max_active_runs=1` khi vận hành local.
2. **Kiểm Thử Đầu Vào Thay Đổi Thực Sự (Genuine Changed-Input & Lifecycle Guard):**
   - Thay đổi thực `chunk_text` + `content_sha256` của `GOOGL_10-K_business_00_000` (`80a4bd7f26a4...` $\to$ `d8dcd5498a90...`) và chạy `sync_gold_layer()` thật.
   - Tạo snapshot Iceberg mới **`6053860339318462359`** (tổng snapshots Gold: `17 → 19`).
   - `IndexLifecycleManager.validate_version('v1.0.1-6053860339318462359')` trả `False` (`FAILED`, `"Snapshot mismatch: version expected 6053860339318462359, export=5192720081250031668, live=6053860339318462359"`); `publish_version()` ném `IndexConsistencyError`, bảo vệ nguyên vẹn active Qdrant alias `financial_filings_en_active -> financial_filings_en_v1` (733 points).
   - Thực hiện atomic Iceberg REST `set-snapshot-ref` đưa `refs.main` về `5192720081250031668`, **bảo toàn toàn bộ 19 snapshots** trong lịch sử bất biến.
3. **Redis AOF Persistence Sau Container Recreation (`--force-recreate`):**
   - Tái tạo container thực sự: `50eff798cad7` $\to$ **`5f52bf219ede`** trên cùng volume `infra_redis_data:/data` (`appendonly=yes`, `appendfsync=everysec`, `/data/appendonlydir/appendonly.aof.1.incr.aof` = 3.58 MB).
   - Bảo toàn **770 / 770 keys** byte-for-byte (Full DB SHA-256 trước/sau trùng khớp tuyệt đối: `b6ebc8da5cbbacc4a5998145732fc9232efa93367461fc24b188a529441b2929`): `733` khóa Feast RAG (`TTL: 600779s → 600775s`), `32` khóa `fv_ticker_technical_indicators:*` (`TTL: -1`, `AAPL close_price=133.28`, `rsi_14d=66.38115631691655`), `5` khóa `rag:*` (`TTL: -1`), và canary TTL hữu hạn (`3600s → 3598s`, đã dọn sạch).
4. **DataHub GMS Live API Test:**
   - Khởi động `quant_datahub_opensearch` (891.6 MiB) + `quant_datahub_gms` (904.2 MiB); `/health` trả `HTTP 200` sau 25.1s.
   - `tests/integration/test_datahub_and_index_lifecycle.py`: **7/7 PASSED** (`11.28s`), bao gồm `test_datahub_live_gms_api_and_evidence_export`; xác minh URN `urn:li:dataset:(urn:li:dataPlatform:iceberg,lakehouse.gold.feat_document_chunks,PROD)` có 5 aspects lưu bền vững trên GMS.
5. **Kiểm Chứng Trạng Thái Kết Thúc & Phán Quyết:**
   - `test_retrieval_service.py` + `test_catalog_persistence_and_recovery.py`: **15/15 PASSED** (`16.37s`). Stack B inference không bị chỉnh sửa.
   - **Phán quyết cuối cùng:** **GO FOR STACK C1** (và **GO FOR STACK C0** song song). Các giới hạn chuyển giao rõ sang Stack C: triển khai thực kagent trên Kubernetes + `ExternalName` (`UNVERIFIED`), shared async deadline propagation & long soak test (Stack C Stability Gate).





