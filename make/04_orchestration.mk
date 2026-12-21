# ==============================================================================
# Module: 04_orchestration.mk - Apache Airflow & DataHub Governance (Phase 3)
# ==============================================================================

# --- [ Orchestration & Governance ] ---

verify-schema-registry: ## Verify Confluent Schema Registry v1/v2 compatibility & breaking changes (HTTP 409)
	@echo "==> Verifying Schema Registry compatibility..."
	$(PYTHON) -m quant_edai.governance.verify_schema_evolution --registry-url $(SCHEMA_REGISTRY_URL)

spike-iceberg-rest: ## Spike Apache Iceberg REST Catalog endpoint and warehouse configuration
	@echo "==> Spiking Iceberg REST Catalog..."
	$(PYTHON) -m quant_edai.governance.spike_iceberg_rest --catalog-url $(ICEBERG_REST_URL)

sync-schema-iceberg: ## Promote Avro schema evolution to Iceberg lakehouse tables unidirectionally
	@echo "==> Synchronizing Avro schema evolution to Iceberg..."
	$(PYTHON) -m quant_edai.governance.schema_sync --source-dir $(OUT_DIR) --engine $(ENGINE)

test-governance: verify-schema-registry spike-iceberg-rest sync-schema-iceberg ## Run all schema governance & lakehouse pre-flight checks
	@echo "==> Governance pre-flight checks completed successfully."

airflow-up: ## Start Apache Airflow orchestrator and ClickHouse serving layer
	@echo "==> Starting Airflow and ClickHouse services..."
	$(COMPOSE) up -d clickhouse airflow-init airflow-webserver airflow-scheduler
	@echo "Airflow Web UI: http://localhost:8080 (admin/admin)"
	@echo "ClickHouse HTTP: http://localhost:8123"

airflow-down: ## Stop Airflow and ClickHouse containers
	@echo "==> Stopping Airflow and ClickHouse services..."
	$(COMPOSE) stop airflow-webserver airflow-scheduler clickhouse

airflow-init-vars: ## Provision shared Airflow Variables, Connections & Resource Pools from .env (idempotent)
	@echo "==> Provisioning Airflow Variables, Connections & Pools..."
	@set -a && [ -f .env ] && . ./.env && set +a; \
	docker exec quant_airflow_scheduler airflow variables set OUT_DIR "$${OUT_DIR:-/tmp/lakehouse_source}" && \
	docker exec quant_airflow_scheduler airflow variables set ICEBERG_REST_URL "$${ICEBERG_REST_URL:-http://iceberg-rest:8181}" && \
	docker exec quant_airflow_scheduler airflow variables set MINIO_ENDPOINT "$${MINIO_ENDPOINT:-http://minio:9000}" && \
	docker exec quant_airflow_scheduler airflow variables set DATAHUB_GMS_URL "$${DATAHUB_GMS_URL:-http://quant_datahub_gms:8080}" && \
	docker exec quant_airflow_scheduler airflow pools set spark_pool 1 "Serialize heavy PySpark/Iceberg jobs to prevent local JVM OOM" && \
	docker exec quant_airflow_scheduler airflow pools set rag_embed_pool 1 "Serialize PyTorch BGE embedding and 10-K RAG jobs" && \
	docker exec quant_airflow_scheduler airflow pools set serving_sync_pool 2 "Bound concurrent ClickHouse, Feast, and DataHub sync tasks" && \
	(docker exec quant_airflow_scheduler airflow connections delete minio_default 2>/dev/null || true) && \
	docker exec quant_airflow_scheduler airflow connections add minio_default \
		--conn-type aws \
		--conn-login "$$MINIO_ROOT_USER" \
		--conn-password "$$MINIO_ROOT_PASSWORD" \
		--conn-extra "{\"endpoint_url\": \"$${MINIO_ENDPOINT:-http://minio:9000}\"}" && \
	(docker exec quant_airflow_scheduler airflow connections delete postgres_quant 2>/dev/null || true) && \
	docker exec quant_airflow_scheduler airflow connections add postgres_quant \
		--conn-type postgres \
		--conn-host postgres \
		--conn-port 5432 \
		--conn-schema "$${POSTGRES_DB:-quant_db}" \
		--conn-login "$${POSTGRES_USER:-quant}" \
		--conn-password "$$POSTGRES_PASSWORD"

airflow-trigger-dp1: ## Trigger Airflow DAG DP1 (Raw Ingestion & Great Expectations)
	@echo "==> Triggering Airflow DAG DP1: Raw Ingestion & Quality Gate..."
	$(PYTHON) -m quant_edai.orchestration.airflow_trigger --dag dag_dp1_raw_ingestion --engine $(ENGINE)

airflow-trigger-dp2: ## Trigger Airflow DAG DP2 (Silver & Gold Lakehouse Processing)
	@echo "==> Triggering Airflow DAG DP2: Silver/Gold Processing & Compaction..."
	$(PYTHON) -m quant_edai.orchestration.airflow_trigger --dag dag_dp2_silver_gold --engine $(ENGINE)

airflow-trigger-dp3: ## Trigger Airflow DAG DP3 (Technical Features, Lineage & Serving)
	@echo "==> Triggering Airflow DAG DP3: Quant Features & Lineage..."
	$(PYTHON) -m quant_edai.orchestration.airflow_trigger --dag dag_dp3_features --engine $(ENGINE)

clickhouse-sync: ## Synchronize Gold tables to ClickHouse ReplacingMergeTree tables
	@echo "==> Synchronizing Lakehouse Gold datasets to ClickHouse OLAP..."
	$(PYTHON) -m quant_edai.serving.clickhouse_sync --source-dir $(OUT_DIR) --engine $(ENGINE)

datahub-lineage: ## View and verify DataHub pipeline lineage
	@echo "==> Emitting and verifying DataHub metadata and lineage..."
	$(PYTHON) -m quant_edai.quality.datahub_emitter --out-json evidence/phase3/lineage_proof.json --out-md evidence/phase3/lineage_proof.md

.PHONY: verify-schema-registry spike-iceberg-rest sync-schema-iceberg test-governance airflow-up airflow-down airflow-init-vars airflow-trigger-dp1 airflow-trigger-dp2 airflow-trigger-dp3 clickhouse-sync datahub-lineage
