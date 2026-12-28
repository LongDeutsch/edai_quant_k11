# ==============================================================================
# Module: 08_test.mk - Automated Testing & Rubric Verification
# ==============================================================================

# --- [ Verification & Testing ] ---

test: test-unit ## Run primary automated test suite

test-unit: ## Run fast Pytest unit tests with mock fixtures
	@echo "==> Running Pytest Unit Tests..."
	$(PYTHON) -m pytest tests/unit -v

test-p0: ## Run P0 hardening tests (dataset isolation, execution status)
	@echo "==> Running P0 tests..."
	PYTHONPATH=src $(PYTHON) -m pytest tests/integration -m p0 -v

test-p1: ## Run P1 hardening tests (ClickHouse, ML provenance, trader pipeline, Spark/Flink consistency)
	@echo "==> Running P1 tests..."
	PYTHONPATH=src $(PYTHON) -m pytest tests/integration -m p1 -v

test-p2: ## Run P2 benchmark smoke test
	@echo "==> Running P2 tests..."
	PYTHONPATH=src $(PYTHON) -m pytest tests/integration -m p2 -v

test-live-e2e: ## Run comprehensive live closed-loop E2E test suite across all 8 steps
	@echo "==> Running Comprehensive Live Closed-Loop E2E Integration Suite..."
	PYTHONPATH=src $(PYTHON) -m pytest tests/live -v

consistency-spark-flink: ## Spark-vs-Flink OHLCV consistency harness (SIMULATED) -> evidence/consistency/{dataset_id}/
	PYTHONPATH=src $(PYTHON) -m quant_edai.processing.consistency.spark_flink_ohlcv --dataset-id $${DATASET_ID:-synthetic_consistency}

test-coverage: ## Run Web API & Core unit tests with >=90% coverage + HTML report
	@echo "==> Running Coverage Gate (>=90%) on Web API & Core Modules..."
	PYTHONPATH=src $(PYTHON) -m pytest \
		tests/unit/test_ep_bva.py \
		tests/unit/test_feature_api_auth.py \
		tests/unit/test_phase4_mlops.py \
		tests/unit/test_mlops_workflow.py \
		tests/unit/test_quant_metrics.py \
		--cov --cov-report=term-missing \
		--cov-report=html:evidence/verification/coverage_html \
		--cov-fail-under=90

test-property: ## Run Hypothesis property-based idempotency tests
	@echo "==> Running Hypothesis Property-Based Idempotency Suite..."
	PYTHONPATH=src $(PYTHON) -m pytest tests/unit/test_idempotency.py -v --hypothesis-show-statistics

test-mutation: ## Run Mutmut mutation testing on Web API module (>80% target)
	@echo "==> Running Mutmut Mutation Testing (api_feature_fetch.py)..."
	rm -rf mutants
	PYTHONPATH=src .venv/bin/mutmut run --max-children 4
	.venv/bin/mutmut results --all true

benchmark-load: ## Run Locust load test against local Feature Fetch API -> HTML SLA report
	@echo "==> Running Locust Load Test (30 users, 20s) -> evidence/verification/locust_sla_report.html..."
	PYTHONPATH=src $(PYTHON) scripts/benchmarks/run_locust_sla.py \
		--users $${LOCUST_USERS:-30} \
		--spawn-rate $${LOCUST_SPAWN_RATE:-5} \
		--run-time $${LOCUST_TIME:-20s} \
		--html evidence/verification/locust_sla_report.html \
		--csv-prefix evidence/verification/locust_sla

verify-rubric: ## Check rubric scorecard status in docs/plan/RUBRIC_TRACKER.md
	@echo "==> Rubric Tracker Status:"
	@head -n 28 docs/plan/RUBRIC_TRACKER.md

.PHONY: test-p0 test-p1 test-p2 consistency-spark-flink test test-unit test-coverage test-property test-mutation benchmark-load verify-rubric
