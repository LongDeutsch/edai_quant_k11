# Quant AI Engineering Platform

[![Domain: Quant Finance](https://img.shields.io/badge/Domain-Quant%20Finance-blue.svg)](domain/quant/01_data_platform.md)
[![Architecture: Medallion Iceberg](https://img.shields.io/badge/Architecture-Medallion%20Iceberg-teal.svg)](docs/STORAGE_AND_LAKEHOUSE.md)
[![Serving: ClickHouse OLAP](https://img.shields.io/badge/Serving-ClickHouse%20OLAP-yellow.svg)](docs/STORAGE_AND_LAKEHOUSE.md)
[![MLOps: Feast + KFP v2 + MLflow + KServe](https://img.shields.io/badge/MLOps-Feast%20%7C%20KFP%20v2%20%7C%20MLflow%20%7C%20KServe-orange.svg)](domain/quant/02_ml_platform.md)
[![Stack 8: Stack A & B Verified | Stack C Planned](https://img.shields.io/badge/Stack%208-A%20%26%20B%20Verified%20%7C%20C%20Planned-purple.svg)](domain/quant/03_llm_agent_platform.md)
[![Rubric: EDAI K11](https://img.shields.io/badge/Rubric-EDAI%20K11-green.svg)](docs/plan/RUBRIC_TRACKER.md)

End-to-end **Data Engineering, MLOps, Quantitative Alpha Research, Event-Driven Paper Trading, and RAG/LLM Research Platform** for US Equities (S&P 500 + 7 Mega-Cap Tech tickers: `AAPL`, `NVDA`, `MSFT`, `AMZN`, `GOOGL`, `META`, `TSLA`).

---

## Table of Contents

1. [System Architecture](#1-system-architecture)
2. [Platform Stacks & Implementation Status](#2-platform-stacks--implementation-status)
3. [Repository Structure](#3-repository-structure)
4. [Quickstart & Secret Configuration](#4-quickstart--secret-configuration)
5. [Verification & Evidence](#5-verification--evidence)
6. [Documentation Index](#6-documentation-index)

---

## 1. System Architecture

```mermaid
flowchart TD
    subgraph S1["1. Data Platform & Medallion Lakehouse"]
        DG["Tick Generator (Scale & Fault Injection)"] --> MinIO["MinIO S3 (Private Buckets)"]
        DG --> Kafka["Apache Kafka (market.ticks / features.5m)"]
        MinIO --> Spark["PySpark (Dedup, Salting+AQE, Resample, Iceberg rewrite_data_files)"]
        Spark --> Iceberg["Apache Iceberg REST Catalog (Bronze / Silver / Gold)"]
        Kafka --> Flink["PyFlink (RocksDB Dedup, Watermark, 1m Tumble & 5m Hop)"]
        Flink --> Kafka
    end

    subgraph S2["2. OLAP & Feature Serving"]
        Iceberg --> CH["ClickHouse OLAP (ReplacingMergeTree)"]
        Iceberg --> Feast["Feast Online (Redis) + Offline Store"]
        Kafka -->|"FeastStreamFeatureConsumer"| Feast
    end

    subgraph S3["3. MLOps & Governance"]
        Airflow["Apache Airflow (DP1-DP4, RAG, Feast, Drift)"] --> Spark
        Airflow --> DataHub["DataHub GMS Lineage & GX Assertions"]
        Feast --> KFP["Kubeflow Pipelines v2 (4-Step Walk-Forward)"]
        KFP --> MLflow["MLflow Model Registry (Binary + SHA-256 + Snapshot)"]
        MLflow --> KServe["KServe v2 (Model-Inside-Image, 80/20 Canary, Fail-Closed)"]
        Feast --> DriftAPI["Async Drift API (KS + Tail-Open PSI)"]
    end

    subgraph S4["4. Quant Research, Paper Trading & Stack 8 RAG/LLM"]
        CH --> Backtester["Walk-Forward Backtester & Paper Trading ACID Ledger"]
        Backtester --> UI["Streamlit Quant Terminal"]
        Iceberg -->|"SEC 10-K Chunks + BGE-small"| Qdrant["Qdrant Vector Store"]
        Qdrant --> MCP["Stack A Retrieval & Quant MCP Server"]
        Feast --> MCP
        MCP --> Gateway["Stack B AgentGateway v1.7.0 + Ollama qwen2.5:7b-ctx8k"]
    end
```

---

## 2. Platform Stacks & Implementation Status

| Stack | Scope | Status | Key Entrypoints |
|---|---|---|---|
| **Stack 1 — Data Platform** | Synthetic ticks (skew/schema evolution/dups/late), PySpark Batch, PyFlink Stream, Iceberg REST (`rewrite_data_files`), Airflow DP1–DP4, DataHub GMS | **Implemented & Live Verified** | `src/quant_edai/processing/`, `orchestration/dags/`, `src/quant_edai/quality/datahub_emitter.py` |
| **Stack 2 — Analytical OLAP** | ClickHouse `ReplacingMergeTree` historical + intraday sync & dataset isolation | **Implemented & Live Verified** | `sql/clickhouse/schema_quant.sql`, `src/quant_edai/serving/clickhouse_sync.py` |
| **Stack 3 — MLOps Platform** | Feast Online (Redis pool + auto-reconnect + fail-closed) + Kafka `market.features.5m` consumer, KFP v2 IR YAML, MLflow Model Registry (binary + aliases + SHA-256 + Iceberg snapshot), KServe v1beta1 (`model-inside-image`), async Feature & Drift APIs | **Implemented & Live Verified** | `src/quant_edai/ml/`, `src/quant_edai/serving/`, `infra/k8s/kserve/`, `infra/k8s/kfp/` |
| **Stack 4–6 — Quant & Paper Trading** | Walk-forward alpha backtester, multi-alpha synthesis, event-driven paper trading with PostgreSQL/SQLite ACID ledger | **Implemented & Verified** | `src/quant_edai/quant/` |
| **Stack 7 — Quant Terminal** | Interactive multi-page Streamlit terminal (candlesticks, signals, PM controls, replay) | **Implemented** | `src/quant_edai/serving/dashboard/` |
| **Stack 8A — RAG & MCP Server** | SEC 10-K Medallion Iceberg pipeline (`dag_rag_10k_gold`), Qdrant 384d BGE index, Feast chunk store, DataHub RAG lineage, Retrieval Service & Quant MCP Server | **Implemented & Live Verified** | `src/quant_edai/rag/`, `src/quant_edai/mcp_server/` |
| **Stack 8B — LLM Gateway & Interop** | Ollama Metal `qwen2.5:7b-ctx8k`, official `agentgateway:v1.7.0` (Bearer auth + loopback Admin UI), async `LLMToMCPInteropHarness` with cross-layer deadline propagation | **Implemented & Live Verified** | `infra/agentgateway/`, `src/quant_edai/research_agent/interop_harness.py` |
| **Stack 8C — K8s Multi-Agent & Ops** | Multi-agent `kagent` fleet, `aregistry`, MCP/A2A Gateway routes, NGINX Ingress, Observability stack, CI/CD, IaC, Vault | **Planned** | `domain/quant/03_llm_agent_platform.md` |

---

## 3. Repository Structure

```text
quant_edai/
├── configs/                 # Feast, Spark, Flink, GX suites, LLM/AgentGateway & seed manifests
├── docs/                    # Architecture blueprint, lakehouse schema, runbooks & RUBRIC_TRACKER.md
├── domain/quant/            # Domain design specs (Data Platform, ML Platform, LLM/Agent Platform)
├── evidence/                # Verifiable live execution proofs (phase1–phase7, stack_b)
├── infra/                   # Docker Compose stacks, multi-stage Dockerfiles, KServe & KFP K8s specs
├── make/                    # Modular Makefile targets (00_env.mk .. 09_phases.mk)
├── orchestration/dags/      # Airflow DAGs (DP1–DP4, RAG, Feast, Drift, Master E2E) + shared airflow_config.py
├── sql/                     # Apache Iceberg & ClickHouse DDLs
├── src/quant_edai/          # Python package (common, generator, ingestion, processing, ml, serving, quant, rag, mcp_server, research_agent)
└── tests/                   # Unit, integration, and live acceptance test suites
```

---

## 4. Quickstart & Secret Configuration

### 4.1 Environment & Secrets (Required)

Never commit secrets to Git. Copy the template and populate credentials before starting Docker Compose or Python services:

```bash
cp .env.example .env
# Edit .env with strong values for MinIO, Postgres, ClickHouse, Airflow, DataHub, and AgentGateway
```

### 4.2 Install Package

```bash
uv venv && source .venv/bin/activate
uv pip install -e ".[dev,spark,kafka,ml,kfp]"
```

### 4.3 Start Infrastructure (Resource-Bounded Execution Profiles)

```bash
make profile-core        # MinIO (private buckets), Postgres, Redis, Iceberg REST
make profile-streaming   # Core + Kafka + Schema Registry + PyFlink
make profile-airflow     # Core + ClickHouse + Airflow Webserver/Scheduler
make airflow-init-vars   # Seed Airflow Variables, Connections & Pools (spark_pool, rag_embed_pool, serving_sync_pool)
make profile-datahub     # DataHub OpenSearch + GMS + Frontend
make profile-mlops-kind  # Pause unused Compose services before starting Kind MLOps stack
make kind-mlops-up       # Provision Kind edai-cluster (cert-manager, Knative/Kourier, KServe v0.15, KFP v2)
make kind-mlops-verify   # Verify live KServe 80/20 canary + rollback, K8s probes (200->503->200) & KFP 4-step run
```

### 4.4 Security, Reliability & Operations

```bash
.venv/bin/python scripts/security/rotate_credentials.py --verify  # Verify rotated credentials & legacy rejection
bash scripts/security/scan_secrets.sh                             # Gitleaks v8.21.2 full Git history scan (redacted)
bash scripts/ops/backup_restore.sh                                # Isolated Postgres/MinIO/Redis backup & restore verify
bash scripts/ops/run_clean_e2e.sh                                 # Clean Python venv Lightweight Live E2E verification
make feast-stream-consumer                                        # Kafka market.features.5m -> Redis (monotonic) + Iceberg upsert
```

---

## 5. Verification, Evidence & Live UI Gallery

- **Unit Regression Suite (`225/225 PASSED, 0 failed, 0 skipped`):** `OMP_NUM_THREADS=1 .venv/bin/pytest tests/unit/ -v`
- **Live Reliability & Integration Tests:**
  - Kafka → Redis + Iceberg upsert & monotonic guard: `.venv/bin/pytest tests/integration/test_stream_consumer_live_reliability.py -v`
  - Crash recovery, Redis AOF restart & idempotency: `.venv/bin/pytest tests/integration/test_p1_reliability_and_recovery.py -v`
  - Sequential PyFlink live regression (`1,500` smoke → `21,680` corpus, `20/20` DLQ exact match): `PYTHONPATH=src .venv/bin/python scripts/benchmarks/run_flink_regression.py` (`evidence/phase2/flink_live_regression_audit.json`)
  - Live Kind KServe 80/20 canary (`75/25`) + rollback, K8s probes (`200→503→200`) & KFP v2 4-step run (`SUCCEEDED`): `evidence/phase4/k8s_kserve_canary_rollback.json`, `evidence/phase4/k8s_probe_and_deadline_audit.json`, `evidence/phase4/kfp_kind_live_run.json`
  - Clean venv Lightweight Live E2E: `evidence/e2e/clean_e2e_verification.json`
  - Multi-stage Docker CLI benchmark (`3,181.66 MB -> 709.66 MB`, `-77.7%`): `evidence/docker_benchmark.json`
  - Live Iceberg `rewrite_data_files`: `evidence/phase2/iceberg_compaction_metrics.json`

### Live Platform UI Screenshots

| Airflow Orchestration | DataHub Governance & Lineage |
|---|---|
| ![Airflow UI](docs/screenshots/01_airflow_dags.png) | ![DataHub UI](docs/screenshots/02_datahub_lineage.png) |

| Apache Flink Streaming UI | Spark History Server |
|---|---|
| ![Flink Dashboard](docs/screenshots/03_flink_dashboard.png) | ![Spark History](docs/screenshots/04_spark_history.png) |

| MLflow Model Registry | Kubeflow Pipelines v2 (Kind) |
|---|---|
| ![MLflow Registry](docs/screenshots/05_mlflow_registry.png) | ![KFP v2 Run](docs/screenshots/06_kfp_pipeline_run.png) |

| Quant Terminal (Streamlit) |
|---|
| ![Streamlit Quant Terminal](docs/screenshots/07_streamlit_quant_terminal.png) |

---

## 6. Documentation Index

- [Architecture Blueprint](docs/ARCHITECTURE_BLUEPRINT.md)
- [Getting Started & Runbook](docs/GETTING_STARTED.md)
- [Storage & Medallion Lakehouse DDL](docs/STORAGE_AND_LAKEHOUSE.md)
- [Streaming & Batch Processing](docs/STREAMING_AND_BATCH.md)
- [Quant Alpha & Paper Trading](docs/PAPER_TRADING_SIMULATION.md)
- [Verification & Testing Guide](docs/VERIFICATION_AND_TESTING.md)
- [GCP Infrastructure as Code (Terraform + Ansible)](docs/IAC_GCP_ARCHITECTURE.md)
- [LLM Serving & Cloud Deployment Runbook](docs/LLM_SERVING_RUNBOOK.md)
- [Rubric Verification Scorecard](docs/plan/RUBRIC_TRACKER.md)
