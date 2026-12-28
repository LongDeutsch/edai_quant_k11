# [HISTORICAL ARCHIVE — 2026-12-12] Danh Sách Vấn Đề & Bug Cũ (`curr_prob.md`)

> **⚠️ TRẠNG THÁI TÀI LIỆU: HISTORICAL (LƯU TRỮ LỊCH SỬ — ĐÃ XỬ LÝ)**
> Tài liệu này ghi lại ảnh chụp rà soát ngày **2026-12-12** trước khi hoàn thiện Phase 4 MLOps, IaC Batch A/B và 5 Chặng LLM Serving / Stack C / Observability. Toàn bộ các hạng mục P0/P1/P2 trọng yếu (#1–#14) đã được xử lý và kiểm chứng trong source hiện tại (cập nhật 2026-12-25):
> - **P0 (#1–#6):** Đã chuẩn hóa MinIO credentials qua `.env`, bỏ public bucket policy, fail-closed Redis pool + auto-reconnect (`503` khi Redis down), KFP v2 `@dsl.pipeline` + MLflow Model Registry binary/aliases, KServe v0.15 `model-inside-image` canary/rollback, và HashiCorp Vault + Ansible Vault + Gitleaks `0 leaks`.
> - **P1 (#7–#11):** Đã sửa `/health` trả `503` khi degraded, `get_running_loop()`, tail-open PSI, Kafka→Feast streaming consumer (`FeastStreamFeatureConsumer`), live Iceberg `rewrite_data_files`, live DataHub GMS HTTP ingestion, `max_active_runs=1`, và `httpx.AsyncClient` deadline propagation.
> - **P2 (#12–#14):** Đã sửa `pyproject.toml` (`httpx[http2]`), chuẩn hóa logging, và đồng bộ toàn bộ `README.md`, `RUBRIC_TRACKER.md`, `IAC_GCP_ARCHITECTURE.md`, `progress_report.md`, `LLM_SERVING_RUNBOOK.md`.
>
> **Xem trạng thái hiện hành tại:** `docs/plan/RUBRIC_TRACKER.md`, `rubic/progress_report.md` và `docs/LLM_SERVING_RUNBOOK.md`.

---

> **Mục tiêu (bản gốc 2026-12-12):** Đảm bảo hệ thống đạt mức **vận hành production chấp nhận được cho coursework** (dữ liệu thật, không fallback giả âm thầm, healthcheck đúng chuẩn, bảo mật cơ bản ổn, test/evidence khớp code).  
> **Ngày rà soát gốc:** 2026-12-12 | **Trạng thái gốc:** Chỉ rà soát, chưa chỉnh sửa source code.

---

## P0 — Bug Chức Năng, Sai Lệch Dữ Liệu & Bảo Mật Cần Sửa Sớm

### 1. Sai thông tin đăng nhập MinIO trong Airflow DP2 (âm thầm fail khi đọc Iceberg snapshot)
- **Vị trí:** [orchestration/dags/dag_dp2_silver_gold.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/orchestration/dags/dag_dp2_silver_gold.py#L92-L93) vs [infra/docker-compose.yml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/infra/docker-compose.yml#L15-L16)
- **Vấn đề:** DP2 hardcode `quant_admin / quant_minio_password`, trong khi MinIO trong Compose chạy với `minioadmin / minioadmin`. Khối `except Exception` nuốt lỗi nên snapshot Iceberg không được ghi nhận đúng.
- **Hướng xử lý:** Đọc `MINIO_ACCESS_KEY` / `MINIO_SECRET_KEY` từ Airflow Connection hoặc biến môi trường đồng nhất với `docker-compose.yml`.

### 2. `FeastFeatureStoreManager` mặc định tắt Redis và không bao giờ reconnect sau 1 lần lỗi
- **Vị trí:** [src/quant_edai/ml/feast/feast_manager.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/ml/feast/feast_manager.py#L89-L92), [L131-L155](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/ml/feast/feast_manager.py#L131-L155)
- **Vấn đề:**
  1. `REDIS_ENABLED` mặc định `"0"` → khi khởi chạy [api_feature_fetch.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/serving/api_feature_fetch.py) không set env, API sẽ **không kết nối Redis** mà trả dữ liệu seed giả (`AAPL close_price = 185.5`).
  2. `_redis_checked = True` được cache vĩnh viễn: nếu Redis chập chờn lúc boot (đặc biệt trên K8s), service kẹt ở chế độ fallback mãi mãi không tự phục hồi.
  3. Timeout 50ms (`socket_connect_timeout=0.05`) quá gắt cho mạng container/K8s.
- **Hướng xử lý:** Mặc định kết nối Redis thật ở chế độ serving (fail-closed `503` khi Redis down thay vì trả giá giả), bỏ cờ `_redis_checked` vĩnh viễn (dùng connection pool + retry nhẹ), nâng timeout lên `0.5s–1.0s`.

### 3. `mock_kserve_v2.py` trả dự đoán ngẫu nhiên khi thiếu model & KServe YAML sai schema
- **Vị trí:** [src/quant_edai/serving/mock_kserve_v2.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/serving/mock_kserve_v2.py#L147-L150), [L171-L173](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/serving/mock_kserve_v2.py#L171-L173), [infra/k8s/kserve/inference_service.yaml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/infra/k8s/kserve/inference_service.yaml#L16-L44)
- **Vấn đề:**
  1. Khi file model thiếu/lỗi load, `predict()` tự sinh `random.uniform(0.4, 0.65)` và `/v2/health/ready` vẫn trả `200 ready`.
  2. File `inference_service.yaml` dùng field `spec.canary` **không tồn tại** trong CRD `serving.kserve.io/v1beta1` (KServe chỉ hỗ trợ `canaryTrafficPercent` giữa revision mới/cũ) và dùng `storageUri` thay vì pattern `model-inside-image` theo rubric.
- **Hướng xử lý:** Trả `503 Service Unavailable` nếu model chưa load; sửa `inference_service.yaml` đúng chuẩn KServe v1beta1 + đóng gói `model-inside-image` khi triển khai K8s.

### 4. KFP Pipeline chưa dùng KFP SDK và chạy lặp dư thừa (4x load data, 2x train model)
- **Vị trí:** [src/quant_edai/ml/kfp/pipeline.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/ml/kfp/pipeline.py#L34-L105)
- **Vấn đề:** Không import `kfp`, bỏ qua tham số `mode="k8s"`; trong 1 lần `run_pipeline()`, cả 4 step đều tự load lại toàn bộ dataset từ đĩa và `run_step_3` lẫn `run_step_4` đều gọi lại `self.trainer.train_models(...)` (train model 2 lần liền nhau).
- **Hướng xử lý:** Chuyển sang `@dsl.component` / `@dsl.pipeline` của Kubeflow Pipelines thật (truyền artifact giữa các step) và giữ runner local dùng lại output giữa các bước.

### 5. `trainer.py` không lưu model artifact lên MLflow Model Registry và thiếu data versioning
- **Vị trí:** [src/quant_edai/ml/trainer.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/ml/trainer.py#L344-L400)
- **Vấn đề:** Tham số `champion_model` được truyền vào `_log_to_mlflow()` nhưng **không hề được dùng** — không có `mlflow.lightgbm.log_model` / `mlflow.sklearn.log_model` hay `registered_model_name`, nên MLflow chỉ lưu metrics/tags chứ không quản lý được model binary để CI/CD kéo về deploy.
- **Hướng xử lý:** Gọi `mlflow.sklearn.log_model` / `log_artifact` + đăng ký vào MLflow Model Registry với alias `production`/`latest`, và ghi kèm Iceberg snapshot ID / hash dữ liệu training.

### 6. Lộ mật khẩu mặc định trong Compose/Source & bucket MinIO mở quyền đọc công khai
- **Vị trí:** [infra/docker-compose.yml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/infra/docker-compose.yml#L15-L43), [L198-L200](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/infra/docker-compose.yml#L198-L200), [L346](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/infra/docker-compose.yml#L346); [infra/docker-compose.datahub.yml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/infra/docker-compose.datahub.yml#L37-L60); cùng 6 file Python trong `src/` (`paper_db.py`, `s3_uploader.py`, `spark_session.py`, `clickhouse_sync.py`, `market_data_service.py`, `dashboard_service.py`).
- **Vấn đề:**
  - `minio-init` gắn bucket policy `Principal: "*"` (`s3:GetObject`) công khai cho `external-source`.
  - Mật khẩu DB/MinIO/ClickHouse/Airflow secret key bị hardcode rải rác thay vì nạp từ `.env` (hoặc Vault ở Stack C).
- **Hướng xử lý:** Xóa policy public `*` trên MinIO; gom toàn bộ credentials vào `.env` (có `.env.example`) và tham chiếu `${VAR:?}` trong Compose (tương tự cách đã làm sạch cho `docker-compose.agentgateway.yml`); bước K8s thì tích hợp HashiCorp Vault.

---

## P1 — Vấn Đề Tin Cậy Vận Hành & Sai Lệch Bằng Chứng (Nên Sửa Trước Khi Chấm)

### 7. Healthcheck trả `HTTP 200` cả khi backend hỏng & lỗi toán học / fallback trong `drift_api.py`
- **Vị trí:**
  - [src/quant_edai/serving/api_feature_fetch.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/serving/api_feature_fetch.py#L84-L106)
  - [src/quant_edai/ml/drift_api.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/ml/drift_api.py#L63-L81), [L148-L162](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/ml/drift_api.py#L148-L162), [L221-L230](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/ml/drift_api.py#L221-L230)
- **Vấn đề:**
  1. `/health` của cả `api_feature_fetch.py` (`DEGRADED`) và `drift_api.py` (`reference_loaded=False`) đều trả **HTTP 200** → Kubernetes readinessProbe vẫn đẩy traffic vào pod hỏng.
  2. `api_feature_fetch.py:104` dùng `asyncio.get_event_loop()` (deprecated trên Python 3.11+); `drift_api.py` dùng endpoint đồng bộ `def` thay vì `async def`.
  3. `drift_api.py:162` mặc định `allow_synthetic_reference=True` → nếu thiếu file reference sẽ so sánh dữ liệu thật với `np.random.normal(0, 1)` gây báo động drift giả.
  4. `calculate_psi()` chỉ lấy bin edges trong `[min(expected), max(expected)]`, làm **rơi hoàn toàn** các giá trị `actual` vượt biên (chính là vùng drift mạnh nhất!) thay vì đặt biên ngoài `[-inf, ..., +inf]`.
- **Hướng xử lý:** Trả `HTTP 503` cho readiness khi thiếu Redis/reference; sửa `get_running_loop()`, chuyển `drift_api` sang `async def` + `allow_synthetic_reference=False` mặc định ở API; dùng `-np.inf` và `+np.inf` làm biên đầu/cuối cho `np.histogram` trong `calculate_psi()`.

### 8. Thiếu consumer đẩy streaming features (`market.features.5m`) vào Feast & lệch schema FeatureView
- **Vị trí:** [src/quant_edai/processing/flink/pyflink_streaming_job.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/processing/flink/pyflink_streaming_job.py#L480-L507), [src/quant_edai/ml/feast/feature_views.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/ml/feast/feature_views.py#L32-L52)
- **Vấn đề:** PyFlink mới đẩy `market.features.5m` vào Kafka, chưa có job/consumer đẩy tiếp vào Feast Offline (Iceberg) & Online (Redis) — `sink_features_to_redis()` chỉ nằm trong file simulation `streaming_job.py`. Ngoài ra, `fv_ticker_technical_indicators` trong `feature_views.py` thiếu 3 trường streaming (`rolling_vwap_5m`, `rolling_volatility_5m`, `intraday_vwap_spread`) so với `FeastFeatureStoreManager.FEATURE_COLUMNS`.
- **Hướng xử lý:** Thêm 1 consumer nhẹ đọc `market.features.5m` và đẩy qua `FeatureStore.push(..., to=PushMode.ONLINE_AND_OFFLINE)` (hoặc ghi Redis + Iceberg) và đồng bộ schema trong `feature_views.py`.

### 9. Evidence / Benchmark còn hardcode hoặc dùng bản `sim` cũ lệch thực tế
- **Vị trí:**
  - [src/quant_edai/processing/flink/streaming_job.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/processing/flink/streaming_job.py#L210) & [evidence/phase2/flink_streaming_audit.json](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/evidence/phase2/flink_streaming_audit.json)
  - [src/quant_edai/benchmark/docker_benchmark.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/benchmark/docker_benchmark.py#L44-L61)
  - [src/quant_edai/processing/spark/iceberg_compaction.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/processing/spark/iceberg_compaction.py#L111-L163)
  - [src/quant_edai/quality/datahub_emitter.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/quality/datahub_emitter.py#L123-L135)
- **Vấn đề:**
  1. `streaming_job.py:210` hardcode `"late_ticks_recovered_ratio": "100.0%"` khiến `flink_streaming_audit.json` ghi nhận 100% dù có tới **21,355 / 21,680 ticks bị đẩy vào DLQ** (chỉ 5 ticks hợp lệ).
  2. `docker_benchmark.py` hardcode kích thước image (`1184.2 MB → 194.6 MB`) thay vì lấy từ `docker image inspect`.
  3. `iceberg_compaction.py` báo cáo `procedure: rewrite_data_files` nhưng thực chất chỉ gọi `df.coalesce().write.parquet()` vào thư mục local (và file evidence hiện lưu `engine: "sim"`).
  4. `datahub_emitter.py` cho DP1–DP3 chỉ ghi JSON/Mermaid tĩnh cục bộ, chưa đẩy HTTP API lên DataHub GMS như `datahub_rag_lineage.py`.
- **Hướng xử lý:** Tính tỷ lệ recovery thật trong `streaming_job.py` và chạy lại audit; đo kích thước Docker thật qua CLI; chạy `CALL lakehouse.system.rewrite_data_files(...)` thật trên Iceberg; bổ sung hàm HTTP POST lên DataHub GMS cho `datahub_emitter.py`.

### 10. Lỗi cấu hình Airflow & giới hạn RAM cục bộ
- **Vị trí:** [orchestration/dags/dag_rag_10k_gold.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/orchestration/dags/dag_rag_10k_gold.py#L195-L203), [orchestration/dags/dag_dp1_raw_ingestion.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/orchestration/dags/dag_dp1_raw_ingestion.py#L30)
- **Vấn đề:**
  1. `dag_rag_10k_gold` không đặt `max_active_runs=1`; khi scheduler chạy bù 3 lượt PyTorch + PySpark đồng thời đã bị Linux OOM killer (`exit code -9`) trên Docker VM 7.75 GiB.
  2. `dag_dp1_raw_ingestion.py:30` dùng type hint `Any` nhưng thiếu `from typing import Any` (lỗi nếu chạy `typing.get_type_hints`).
  3. Các DAG chưa sử dụng Airflow Variables / Connections để chia sẻ cấu hình chuẩn giữa các pipeline theo yêu cầu rubric.
- **Hướng xử lý:** Thêm `max_active_runs=1` cho `dag_rag_10k_gold` (và các DAG Spark nặng), thêm import `Any`, và đọc config chung từ Airflow Variables/Connections có fallback env.

### 11. `interop_harness.py` dùng `urllib` đồng bộ trong hàm `async` & chưa truyền deadline xuyên tầng
- **Vị trí:** [src/quant_edai/research_agent/interop_harness.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/research_agent/interop_harness.py#L68-L104)
- **Vấn đề:** `_call_gateway_api()` dùng `urllib.request.urlopen` đồng bộ (chặn event loop khi chạy concurrent trong môi trường agent runtime) và chưa tính remaining deadline xuyên tầng `Client → Gateway → MCP`.
- **Hướng xử lý:** Chuyển sang `httpx.AsyncClient` dùng chung + truyền shared deadline khi xây Stack C Agent Runtime.

---

## P2 — Vệ Sinh Mã Nguồn, Packaging & Tài Liệu (Nên Dọn Trước Khi Nộp)

### 12. Lỗi khai báo dependency trong `pyproject.toml`
- **Vị trí:** [pyproject.toml](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/pyproject.toml#L45)
- **Vấn đề:** Khai báo `"httpx2>=2.0.0"` trong extra `ml` (rất dễ là lỗi gõ nhầm từ `httpx[http2]` / `h2`, gây lỗi khi `pip install -e .[ml]` trên môi trường sạch).
- **Hướng xử lý:** Kiểm tra và sửa thành `"h2>=4.0.0"` hoặc `"httpx[http2]>=0.27.0"`.

### 13. Tài liệu & Tracker lệch đáng kể so với thực tế source code
- **Vị trí:** [docs/plan/RUBRIC_TRACKER.md](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/docs/plan/RUBRIC_TRACKER.md), [README.md](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/README.md)
- **Vấn đề:**
  - `RUBRIC_TRACKER.md` ghi M1-09/10 `1,210s → 3.03s` (số cũ) và M1-37 `Sharpe 2.65` trong khi `backtest_summary.json` thật là `Sharpe -16.38`; đồng thời ghi M2-01..M2-08 là `Unverified` dù Stack A/B đã hoàn thành.
  - `README.md` vẫn ghi Stack 8 là `PLANNED`, dung lượng dài (~38.8 KB) và toàn bộ `docs/` chưa có ảnh chụp màn hình UI (chỉ có 3 biểu đồ backtest PNG).
  - ~25% class (36/130) và public function (138/559) chưa có docstring.
- **Hướng xử lý:** Đồng bộ lại `README.md` (ngắn gọn, link sang `docs/`), cập nhật `RUBRIC_TRACKER.md` khớp evidence thật, bổ sung screenshot UI vào `docs/` và hoàn thiện docstring cho các module chính.

### 14. Ghi file log đồng bộ không lock & rác artifact trong Git workspace
- **Vị trí:** [src/quant_edai/serving/mock_kserve_v2.py](file:///Users/nguyenbuihoanglong/Desktop/FSDS/edai_11/quant_edai/src/quant_edai/serving/mock_kserve_v2.py#L222), root repo (`mlflow.db`, `paper_trading.db`, `rubic/~$EDAI K11.xlsx`, `scratch/`, hàng chục file `evidence/phase1/ds_*` tạm từ các lần test).
- **Vấn đề:** Mở/ghi file trực tiếp trong HTTP handler không an toàn khi concurrent và phình đĩa vô hạn; các file DB nhị phân/tạm làm bẩn git repo.
- **Hướng xử lý:** Dùng `logging` chuẩn (stdout/rotating file) thay cho `open(..., "a")` trong request handler; thêm `~$*`, `scratch/`, `*.db` vào `.gitignore` và dọn bớt file evidence test trùng lặp trước khi nộp.
