# Verification, Testing & System Quality Assurance

## 1. Quality Assurance Strategy & Matrix

The platform implements a multi-tier testing and verification framework to guarantee production stability, data consistency, and low-latency performance.

```mermaid
flowchart TD
    subgraph CodeQuality["1. Code Quality & Unit Verification"]
        UT["Pytest Suite (Coverage >= 90%)"]
        EP["Equivalence Partitioning & Boundary Value"]
        Mock["Mock Fixtures (Feast, KServe, Kafka)"]
    end

    subgraph DataQuality["2. Data Quality & Pipeline Verification"]
        GE["Great Expectations Checkpoints"]
        ScaleTest["Scale Validation (--scale 0.1 vs 1.0)"]
        Recovery["Fault & Recovery Testing (Kafka/Flink)"]
    end

    subgraph OperationalQuality["3. Operational SLA & Performance"]
        Locust["Locust Load Testing (Throughput & Latency SLA)"]
        DockerOpt["Multi-Stage Docker Image Optimization"]
    end
```

---

## 2. Docker Image Optimization (Multi-Stage Builds)

Containerized services that exist today (Data Generator, Feature Fetch API, Drift API, KServe mock) use Dockerfiles under `infra/docker/`. There is **no** MCP Tools image in this repository yet. MCP servers are mandatory in `domain/quant/03_llm_agent_platform.md` and are not built.

### Optimization Techniques
1. **Stage 1 (Builder)**: Installs build tools (`gcc`, `g++`, `libpq-dev`), builds Python wheels, and compiles native extensions.
2. **Stage 2 (Runtime)**: Copies only compiled wheels into a slim base image (`python:3.11-slim`), running under an unprivileged non-root user.
3. **Layer Caching**: Copies `requirements.txt` independently of source code to prevent cache invalidation on code updates.

### Image Size Comparison

| Container Service | Base / Unoptimized Image Size | Optimized Multi-Stage Image Size | Size Reduction |
|---|---|---|---|
| **Data Generator** | 1.18 GB | 215 MB | See `evidence/phase1/docker_image_size.txt` when present |
| **FastAPI MCP Tools** | — | — | **Not built** — mandatory later, no image or source yet |
| **Drift Detection API**| 1.34 GB | 280 MB | Design figure; confirm against local image if rebuilt |
| **PySpark Worker** | 2.45 GB | 810 MB | Design figure |

---

## 3. Unit Testing & Coverage (Pytest)

```mermaid
flowchart LR
    subgraph TestSuites["Automated Test Suites (tests/unit/*) - 72 Core Tests"]
        T1["Alpha Research & Catalog<br>(test_alpha_catalog.py, test_alpha_lifecycle.py)"]
        T2["Event-Driven Trading Engine<br>(test_paper_trading.py, test_replay_simulation_modes.py)"]
        T3["Data Processing & Strict Gates<br>(test_strict_gold_quality_gates.py, test_spark_salting.py)"]
        T4["Intraday Indicators & Streaming<br>(test_intraday_vectorized_and_flink_redis.py, test_chart_signals.py)"]
    end

    subgraph CI["CI/CD Validation Pipeline"]
        Runner["Pytest Runner (.venv/bin/pytest)"]
        Assert["Zero Look-Ahead & Math Conservation Assertions"]
        Report["Coverage & Evidence Generation (evidence/phase*)"]
    end

    TestSuites --> Runner
    Runner --> Assert
    Assert --> Report
```

- **Coverage Requirement**: Target **>90%** on Quant/ML/processing modules. `tests/unit/test_research_agent_contracts.py` covers unwired types only. LLM, RAG, MCP, gateway, and registry have **no** runtime tests because those modules are **not implemented**.
- **Core Test Suites (72 Passing Tests)**:
  1. `test_strict_gold_quality_gates.py`: Validates fail-fast enforcement in DP2/DP3 quality gates, verifying that missing Gold tables abort immediately rather than falling back to Silver or Bronze.
  2. `test_intraday_vectorized_and_flink_redis.py`: Verifies zero look-ahead bias on intraday vectorized indicators (Wilder's RSI, SMA 20/50, MACD, volatility) across 1m, 5m, 10m, 15m timeframes, and verifies Flink's direct sink to Redis (`sink_features_to_redis`).
  3. `test_chart_signals.py`: Verifies market chart data formatting, marker alignments, and indicator bindings.
  4. `test_replay_simulation_modes.py`: Verifies Single Alpha Mode vs Approved Ensemble Mode isolation and session freezing.
  5. `test_paper_trading.py`: Verifies execution logic, slippage, commission, Stop-Loss, Take-Profit, and Circuit Breakers.
  6. `test_alpha_catalog.py`: Verifies all 10 alpha strategies and strict scoring logic.
- **Equivalence Partitioning (EP) & Boundary Value Analysis (BVA)** applied to:
  - Technical indicator calculations (RSI boundaries: 0, 30, 70, 100; SMA division by zero).
  - Time-series walk-forward date splits (leap years, market holidays, weekend gaps).
  - Price tick validity (negative prices, zero volumes, bid > ask violations).
- **Mocks & Fixtures**: Uses `unittest.mock` and `pytest-mock` to isolate Feast online store, Kafka producer/consumer, and KServe inference endpoints.

---

## 4. Data Quality Validation (Great Expectations & Strict Quality Gates)

Integrated as automated gates within Airflow DAGs (`DP1`, `DP2`, `DP3`):

### Ingest Checkpoint Suite (`suite_raw_market_data`)
```python
expectations = [
    # Non-null assertions
    {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "ticker_symbol"}},
    {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "timestamp"}},
    
    # Range & Domain constraints
    {"type": "expect_column_values_to_be_between", "kwargs": {"column": "open_price", "min_value": 0.01}},
    {"type": "expect_column_values_to_be_between", "kwargs": {"column": "close_price", "min_value": 0.01}},
    {"type": "expect_column_values_to_be_between", "kwargs": {"column": "volume", "min_value": 0}},
    
    # Set inclusion
    {"type": "expect_column_values_to_be_in_set", "kwargs": {"column": "exchange", "value_set": ["NASDAQ", "NYSE", "BATS"]}}
]
```

### Strict Gold Quality Gate in DP2 (`task_quality_gate_gold`)
- **Daily Suite**: Runs Great Expectations checkpoint against `gold_market_bars_daily`.
- **Intraday Suite**: Validates that `gold_market_bars_1m` exists, contains row count $> 0$, and includes the required `split_id` column.
- **Fail-Fast Rule**: If either condition is not met, the task fails immediately. Silent fallback from Gold to Silver (`stg_market_ohlcv`) or Bronze (`raw_market_ohlcv`) is strictly prohibited. Airflow DAG marks the step as `FAILED`, preventing bad data from entering DP3.
If any expectation fails, the Airflow task aborts downstream execution and reports the failure event to DataHub.

---

## 5. Load Testing & SLA Verification (Locust)

**Status: UNVERIFIED / not implemented.** `make benchmark-load` exits with "scheduled for Phase 8". There is no `tests/performance/locustfile.py` and no MCP endpoint `/mcp/predict_ticker_direction` in source.

The table below was previously published as measured results. It is a **design target only**, not evidence:

| Metric | Target SLA | Previously claimed | Audit |
|---|---|---|---|
| Throughput (req/s) | > 300 req/s | 542 req/s | **UNVERIFIED** |
| Median Latency (p50) | < 15 ms | 8.4 ms | **UNVERIFIED** |
| 95th Percentile (p95)| < 30 ms | 18.2 ms | **UNVERIFIED** |
| 99th Percentile (p99)| < 50 ms | 31.5 ms | **UNVERIFIED** |
| Error Rate | < 0.1% | 0.00% | **UNVERIFIED** |

Do not treat MCP load numbers as production proof. Feature Fetch (`api_feature_fetch.py`) is a Stack 3 FastAPI service, not an MCP server.

---

## 7. Mathematical Consistency Auditing (Tick-to-Bar Conservation)

To ensure that resampling raw market ticks into OHLCV bars introduces zero financial distortion or data loss, the platform executes a deterministic audit:

### Mathematical Conservation Invariants
1. **Volume Conservation**: For every ticker and trade date:
   $$\sum_{i \in \text{bars}_{1m}} \text{volume}_i = \text{volume}_{\text{daily}}$$
2. **Trade Count Conservation**: Total number of trades in intraday 1m buckets must exactly equal the daily trade count:
   $$\sum_{i \in \text{bars}_{1m}} \text{trade\_count}_i = \text{trade\_count}_{\text{daily}}$$
3. **Price Bounds Envelope**:
   $$\min_{i \in \text{bars}_{1m}} (\text{low}_i) = \text{low}_{\text{daily}} \quad \text{and} \quad \max_{i \in \text{bars}_{1m}} (\text{high}_i) = \text{high}_{\text{daily}}$$
4. **First/Last Boundaries**: Open price of the first 1m bar equals daily open; close price of the final 1m bar equals daily close.

### Audit Evidence
- **Automated Test**: `tests/unit/test_tick_resample_and_silver.py`
- **Audit Artifact**: `evidence/phase2/tick_consistency_audit.json`
- **Result**: 1,874 (ticker, date) bar pairs verified across 3-year historical dataset with **100.0% volume conservation**, **100.0% trade count conservation**, and **100.0% price bounds consistency** (0 violations).

1. **Dual-Scale Execution** (`SCALE` = online tick row budget, not OHLCV volume multiplier):
   - `SCALE=0.1`: smoke offline daily window + smaller online tick corpus (`make generate-data`); suitable for CI and Airflow DP1–DP3 smoke.
   - `SCALE=1.0`: ~10× tick rows vs `0.1` under `raw_market_ticks_online/` for Spark/Flink density benches; daily OHLCV row counts stay window-driven.
   - Windows are contiguous and disjoint: offline `2022-11-01`→`2025-10-31`, online `2025-11-01`→`2026-11-10`. `make stream-test` replays the prebuilt corpus.
2. **Fault Recovery Testing**:
   - **Kafka Duplicates**: 1.5% duplicate messages injected; verified that Flink's RocksDB deduplication filter eliminates 100% of duplicate entries before sinking to downstream serving stores.
   - **Flink TaskManager Failure**: TaskManager pod killed mid-stream; verified that the job resumes from the latest RocksDB savepoint without data loss.
   - **Airflow Task Retry**: Simulated MinIO connection drops; verified that Airflow exponential backoff retries successfully without corrupting Bronze zone files.
