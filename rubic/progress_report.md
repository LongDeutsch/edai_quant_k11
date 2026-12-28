# Báo Cáo Tiến Độ Cuối Cùng EDAI K11 (Hoàn Tất 5 Chặng LLM Serving & Cloud)

- **Nguồn chuẩn đối chiếu:** `rubic/plan_llm_serving.md`, `docs/plan/RUBRIC_TRACKER.md`, `docs/LLM_SERVING_RUNBOOK.md`.
- **Ngày cập nhật cuối:** `2026-12-25` (sau khi hoàn tất trọn vẹn **Chặng 1 → Chặng 5** và thu đủ live evidence trên GCP + teardown sạch).
- **Nguyên tắc đánh giá:** Mọi hạng mục đánh dấu **Hoàn thành (Verified)** đều có mã nguồn, log thực thi live, JSON báo cáo và/hoặc ảnh chụp màn hình thật lưu trong `evidence/`.

---

## 1. Tổng Quan Tiến Độ Sau 5 Chặng

| Module | Trọng số | Evidence-Backed Verified | Ước tính thực tế (tính cả caveats coursework) | Tiến bộ so với 2026-12-21 |
| :--- | :---: | :---: | :---: | :---: |
| **EDAI-1 (`edai-1`)** | 50% (100đ) | **100.0 / 100đ** | **~93 – 96 / 100đ** *(pilot scale)* | Giữ vững |
| **EDAI-2 (`edai-2`)** | 50% (100đ) | **100.0 / 100đ** | **~88 – 95 / 100đ** | **+44 đến +48đ** |
| **TỔNG CỘNG** | **100%** | **200.0 / 200đ** | **~90.5% – 95.5% / 100%** | **+22% đến +24%** |

---

## 2. Kết Quả Từng Chặng Triển Khai (Chặng 1 → Chặng 5)

| Chặng | Phạm vi & Profile Cloud | Kết quả Live Verification | Thư mục Evidence |
| :--- | :--- | :--- | :--- |
| **Chặng 1** | Live Batch A (Hardening) + Batch B (Gateway + Chatbot + NGINX) — **Cloud-A** (`e2-medium`, 30 GB) | Ansible lần 2 `changed=0`, `redis.conf 0600`, Feature API `401/200`, 4 pod Batch B `1/1`, HTTPS Basic Auth `401/200` + Rate Limit `429`, Chatbot tách sạch `OPENAI_API_KEY`, hỏi thật `AAPL`. | `evidence/iac/` |
| **Chặng 2** | 4 GitHub Actions CI Workflows + HashiCorp Vault trên GKE — **Cloud-B** (`e2-standard-2`, 60 GB) | `pytest --collect-only` 299 tests sạch, 4 CI workflows PASS (`38/38` + Gitleaks `0 leaks`), HashiCorp Vault standalone non-dev + K8s Auth + 3 least-privilege policies + Agent Injector + negative test `403 permission denied`. | `evidence/ci/`, `evidence/vault/` |
| **Chặng 3** | Stack C Multi-Agent trên GKE — **Cloud-C** (`e2-standard-4`, 60 GB, **Dataplane V2**) | Qdrant seed từ GCS đạt **733 points** + alias `financial_filings_en_active`, MCP Helm `--atomic` + `MCP_API_KEY` `401`, AgentGateway LLM+MCP+A2A, `kagent` v0.7.2 + 3 Agents + Coordinator `2/2` HPA `2→4` + `AgentWarmupPool` `3/3`, `aregistry` v0.5.0 publish 3 agents, Dataplane V2 NetworkPolicy live `6/6 PASS`, live AAPL Investment Memo. | `evidence/stack_c/` |
| **Chặng 4** | Lean Observability + Mở rộng NGINX cho đủ 6 UI trên 1 LB — **Cloud-C** (Dataplane V2) | Prometheus 7 targets UP + **5 Alert Rules**, Grafana **4 Dashboards**, Loki multi-namespace logs, Jaeger **20 distributed traces** (`agentgateway` → `quant-mcp-backend` → `quant-feature-fetch-api`), `/metrics` NetworkPolicy isolated (Prometheus `200`, Agent pod `BLOCKED`, external `401`), 6 UI trên **1 External LB duy nhất** (`0` NodePort UI, `401/200/429`), **10 ảnh chụp PNG live**. | `evidence/observability/` |
| **Chặng 5** | CI Coordinator + Live A/B LLM & A/B Agent + Verification Gates + Đồng bộ Tài liệu | `.github/workflows/ci-coordinator.yml` (`11/11` tests + `agentgateway --validate-only`), **A/B LLM** 20/20 HTTP 200 chia đúng **50.0% `gpt-4o-mini` / 50.0% `gpt-4.1-mini`**, **A/B Agent** 6/6 grounded (`gpt-4.1-mini` nhanh hơn ~21%: `3360.7ms` vs `4260.3ms`), Coverage **`93.81%`**, Mutmut **`85.05%`**, Hypothesis **`5/5`**, Locust **`577.75 req/s`**, **`p95 = 6ms`**, **`0.00%` fail** (có `X-API-Key`), đồng bộ toàn bộ tài liệu & teardown sạch `0` tài nguyên GCP. | `evidence/ab_testing/`, `evidence/ci/`, `evidence/verification/` |

---

## 3. Lưu Ý Minh Bạch Khi Chấm Bài (Coursework Caveats)

1. **EDAI-1 Pilot Scale:** Tập dữ liệu chạy trên máy local (pilot scale) thay vì cụm phân tán ≥100 GB; cơ chế Skew Salting, Watermark, RocksDB Dedup, Iceberg `rewrite_data_files` và DataHub GMS đều chạy live thật.
2. **Centralized Logging (M2-36 / M2-46):** Dùng **Loki + Promtail + Grafana Logs Dashboard** (nhẹ, vừa 16 GB Cloud-C) thay vì Elasticsearch/Kibana.
3. **LLM/Agent Telemetry (M2-32 / M2-49):** Dùng **Prometheus + OpenTelemetry Collector + Grafana** thay vì triển khai thêm server Langfuse.
4. **TLS Certificate (M2-41):** Dùng **Multi-SAN Self-Signed TLS** qua `*.<LB_IP>.sslip.io` phù hợp mô hình bật/tắt theo phiên không duy trì tên miền tĩnh trả phí.
5. **Kỷ luật chi phí GCP:** Sau mỗi chặng đều teardown Helm/PVC/Ingress → `terraform destroy` → `make iac-cleanup-check` xác nhận **`0` GKE, `0` VM, `0` Disk, `0` External IP, `0` Load Balancer**.

---

## 4. Đồng Bộ Tài Liệu Nộp Bài (Đã Hoàn Tất)

- [docs/plan/RUBRIC_TRACKER.md](../docs/plan/RUBRIC_TRACKER.md) — Khớp 100% evidence thực tế Chặng 1–5.
- [README.md](../README.md) — Cập nhật kiến trúc đầy đủ Stack 8C, 5 CI workflows, số liệu verification mới nhất và ảnh UI cloud.
- [docs/IAC_GCP_ARCHITECTURE.md](../docs/IAC_GCP_ARCHITECTURE.md) — Cập nhật mục 1–4 theo Batch A/B & Cloud-A/B/C Dataplane V2.
- [docs/LLM_SERVING_RUNBOOK.md](../docs/LLM_SERVING_RUNBOOK.md) — Sổ tay vận hành chi tiết kèm giải thích từng lệnh cho trọn bộ 5 chặng.
- [rubic/curr_prob.md](curr_prob.md) — Đã đánh dấu **[HISTORICAL ARCHIVE — 2026-12-12]** kèm tóm tắt trạng thái khắc phục.
