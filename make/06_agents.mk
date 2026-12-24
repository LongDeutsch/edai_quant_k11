# ==============================================================================
# Module: 06_agents.mk - Financial Research Agent (Stack 8)
# ==============================================================================
# Implementation A: contracts, ports, composition root only.
# LLM client, RAG, MCP server, Agent Runtime, and chatbot UI are not implemented.
# Unimplemented targets MUST fail (exit 1). They must not print a success banner.

research-agent-status: ## Print Stack 8 foundation & Stack C multi-agent status
	@echo "==> Stack 8 Financial Research & Multi-Agent Platform"
	@echo "    IMPLEMENTED : contracts/ports (research_agent), RAG/Qdrant, MCP 3 tools, AgentGateway v1.7.0, llm/agents package"
	@echo "    IN PROGRESS : Stack C multi-agent runtime on GKE (kagent v0.7.2 + aregistry + Agent 1/2/Coordinator)"
	PYTHONPATH=src $(PYTHON) -c "import quant_edai.research_agent as ra, quant_edai.llm.agents as la; print('    import', ra.__name__, '&', la.__name__, 'OK')"

# Default parameters for MCP targets
MCP_TRANSPORT ?= stdio
MCP_PORT ?= 8005
TOOL ?= fetch_ticker_quant_features
ARGS ?= {"ticker":"AAPL"}

mcp-serve: ## Start the Quant EDAI MCP Server (TRANSPORT=stdio or sse, PORT=8005)
	@echo "==> Starting Quant EDAI MCP Server (transport: $(or $(TRANSPORT),$(MCP_TRANSPORT)))..."
	PYTHONPATH=src $(PYTHON) -m quant_edai.mcp_server.server --transport $(or $(TRANSPORT),$(MCP_TRANSPORT)) --port $(or $(PORT),$(MCP_PORT))

mcp-tools-list: ## Discover all tools exposed by the MCP Server
	@echo "==> Discovering Quant EDAI MCP Server Tools..."
	PYTHONPATH=src $(PYTHON) -m quant_edai.mcp_server.client list-tools

mcp-tool-call: ## Call an MCP tool (e.g. TOOL=search_filing_chunks ARGS='{"query":"risk","ticker":"AAPL"}')
	@echo "==> Invoking MCP Tool '$(TOOL)'..."
	PYTHONPATH=src $(PYTHON) -m quant_edai.mcp_server.client call --tool "$(TOOL)" --args '$(ARGS)'

mcp-readiness: ## Run live backend readiness probe (Qdrant, Redis, LightGBM Model)
	@echo "==> Probing Quant EDAI MCP Backends Readiness..."
	PYTHONPATH=src $(PYTHON) -m quant_edai.mcp_server.client readiness

mcp-reliability: ## Run comprehensive A6.3 MCP Reliability & Governance integration test suite
	@echo "==> Running Stack A A6.3 MCP Reliability & Governance Test Suite..."
	$(PYTHON) -m pytest tests/integration/test_mcp_reliability_governance.py -v -s

mcp-acceptance: ## Run Stack A A6.4 Final Integration & Acceptance Gate test suite
	@echo "==> Running Stack A A6.4 Final Integration & Acceptance Gate Suite..."
	$(PYTHON) -m pytest tests/integration/test_mcp_e2e_acceptance.py -v -s

mcp-verify: ## Run comprehensive A6.1-A6.2 MCP Backend Services integration tests
	@echo "==> Running Stack A A6.1-A6.2 MCP Backend Services Integration Tests..."
	$(PYTHON) -m pytest tests/integration/test_mcp_server.py -v -s

mcp-verification-gate: ## Run 6-item A6.1-A6.2 MCP Verification Gate checklist suite
	@echo "==> Running Stack A A6.1-A6.2 Verification Gate Checklist (6 Tests)..."
	$(PYTHON) -m pytest tests/integration/test_mcp_verification_gate.py -v -s

agent-coordinator: ## Check Stack C Multi-Agent Coordinator readiness (implemented in Stage 3 via kagent)
	@echo "==> Stack C Multi-Agent Coordinator (runtime: kagent v0.7.2, helpers: src/quant_edai/llm/agents/)"
	@echo "    Stage 2 status: package path finalized; runtime Coordinator CRD & A2A routes scheduled for Stage 3."
	PYTHONPATH=src $(PYTHON) -c "import quant_edai.llm.agents as la; print('    Package ready:', la.__name__, 'exports:', la.__all__)"

rag-index: ## Run RAG Medallion pipeline (10-K -> Bronze -> Silver -> Gold with BGE Embeddings)
	@echo "==> Running Stack A Medallion RAG Pipeline (A1-A3)..."
	PYTHONPATH=src $(PYTHON) -m quant_edai.rag.pipeline

rag-status: ## Verify row counts and Iceberg snapshots for RAG Lakehouse tables
	@echo "==> Checking RAG Lakehouse Tables (Bronze, Silver, Gold)..."
	PYTHONPATH=src ENGINE=spark $(PYTHON) -c "import os; os.environ['ENGINE'] = 'spark'; from quant_edai.processing.spark.spark_session import get_spark_session; spark = get_spark_session(enable_rest_catalog=True, enable_s3a=True); print('Bronze rows:', spark.table('lakehouse.bronze.raw_sec_filing_sections').count()); print('Silver rows:', spark.table('lakehouse.silver.stg_filing_sections').count()); print('Gold rows:', spark.table('lakehouse.gold.feat_document_chunks').count()); spark.stop()"

rag-iceberg-sync: ## Synchronize RAG Parquet artifacts to Iceberg REST Catalog
	@echo "==> Synchronizing RAG datasets to Apache Iceberg Catalog..."
	PYTHONPATH=src ENGINE=spark $(PYTHON) -m quant_edai.rag.iceberg_sync

rag-airflow-trigger: ## Trigger dag_rag_10k_gold in Airflow scheduler
	@echo "==> Triggering dag_rag_10k_gold in Apache Airflow..."
	docker exec quant_airflow_scheduler airflow dags trigger dag_rag_10k_gold

rag-verify: ## Run comprehensive RAG Pre-A4 integrity & idempotency verification
	@echo "==> Running Pre-A4 RAG Verification & Idempotency Tests..."
	$(PYTHON) -m pytest tests/unit/test_rag_pipeline.py tests/unit/test_research_agent_contracts.py -v

feast-rag-apply: ## Apply Feast Entity (chunk_id) and FeatureView (fv_document_chunks)
	@echo "==> Applying Feast RAG Document Chunk schema definitions..."
	REDIS_ENABLED=1 PYTHONPATH=src $(PYTHON) -m quant_edai.ml.feast.feast_manager --action apply

feast-rag-materialize: ## Materialize Gold Document Chunks from Iceberg export snapshot into Redis
	@echo "==> Materializing Gold Document Chunks into Redis Online Store..."
	REDIS_ENABLED=1 PYTHONPATH=src $(PYTHON) -m quant_edai.ml.feast.feast_manager --action materialize-rag

feast-rag-query: ## Query online chunk features with latency check (default: AAPL_10-K_business_00_000)
	@echo "==> Querying online chunk from Redis via Feast..."
	REDIS_ENABLED=1 PYTHONPATH=src $(PYTHON) -m quant_edai.ml.feast.feast_manager --action query-chunk --chunk-id $${CHUNK_ID:-AAPL_10-K_business_00_000}

feast-rag-verify: ## Run comprehensive A4.1 Feast Document Feature Store integration tests
	@echo "==> Running Stack A A4.1 Feast Document Store Integration Tests..."
	REDIS_ENABLED=1 $(PYTHON) -m pytest tests/integration/test_feast_document_chunks.py -v -s

qdrant-rag-sync: ## Synchronize Gold Iceberg Document Chunks into Qdrant collection financial_filings_en_v1
	@echo "==> Synchronizing Gold Document Chunks to Qdrant (A4.2)..."
	PYTHONPATH=src $(PYTHON) -m quant_edai.rag.qdrant_sync --action sync

qdrant-rag-reconcile: ## Run 100% full reconciliation audit between Gold Iceberg export and Qdrant
	@echo "==> Auditing 100% Gold <-> Qdrant reconciliation..."
	PYTHONPATH=src $(PYTHON) -m quant_edai.rag.qdrant_sync --action reconcile

qdrant-rag-search: ## Query Qdrant with semantic search and optional filters (e.g. TICKER=AAPL SECTION=business)
	@echo "==> Executing semantic top-k search on Qdrant Vector DB..."
	PYTHONPATH=src $(PYTHON) -m quant_edai.rag.qdrant_sync --action search $${TICKER:+--ticker $$TICKER} $${SECTION:+--section $$SECTION} $${CHUNK_ID:+--chunk-id $$CHUNK_ID}

qdrant-rag-query: ## Query Qdrant with arbitrary English question (e.g. TEXT="..." TICKER=AAPL)
	@echo "==> Running natural language semantic query on Qdrant..."
	PYTHONPATH=src $(PYTHON) -m quant_edai.rag.qdrant_sync --action query $${TEXT:+--text "$$TEXT"} $${TICKER:+--ticker $$TICKER} $${SECTION:+--section $$SECTION}

qdrant-rag-verify: ## Run comprehensive A4.2 Qdrant Vector DB integration tests
	@echo "==> Running Stack A A4.2 Qdrant Document Store Integration Tests..."
	$(PYTHON) -m pytest tests/integration/test_qdrant_document_store.py -v -s

retrieval-service-start: ## Start the Financial Filing Retrieval Service (FastAPI / Uvicorn)
	@echo "==> Starting Financial Filing Retrieval Service on $${RETRIEVAL_HOST:-0.0.0.0}:$${RETRIEVAL_PORT:-8000}..."
	PYTHONPATH=src $(PYTHON) -m quant_edai.rag.retrieval_service

retrieval-service-status: ## Probe health and readiness endpoints of the running Retrieval Service
	@echo "==> Probing Retrieval Service Health..."
	@curl -s http://$${RETRIEVAL_HOST:-localhost}:$${RETRIEVAL_PORT:-8000}/v1/retrieval/health | python -m json.tool || echo "Health check failed (service may not be running)"
	@echo "==> Probing Retrieval Service Readiness..."
	@curl -s http://$${RETRIEVAL_HOST:-localhost}:$${RETRIEVAL_PORT:-8000}/v1/retrieval/ready | python -m json.tool || echo "Readiness check failed"

retrieval-service-query: ## Query Retrieval Service (e.g. QUERY="What are risk factors?" TICKER=AAPL TOP_K=3)
	@echo "==> Querying Financial Filing Retrieval Service..."
	PYTHONPATH=src $(PYTHON) -c "import json, os; from quant_edai.rag.retrieval_service import search_filing_chunks; q = os.environ.get('QUERY', 'What are the main risk factors and competition dynamics?'); ticker = os.environ.get('TICKER', 'AAPL'); k = int(os.environ.get('TOP_K', '3')); hits = search_filing_chunks(query=q, ticker=ticker, top_k=k); print(f'Found {len(hits)} hits for {ticker}:'); [print(f'[{i+1}] score={h.score:.4f} {h.chunk_id} ({h.section_key})\n    {h.text[:140]}...\n') for i, h in enumerate(hits)]"

retrieval-service-benchmark: ## Run latency and concurrency benchmarks for Retrieval Service
	@echo "==> Running Retrieval Service Latency & Concurrency Benchmark..."
	PYTHONPATH=src $(PYTHON) -m quant_edai.benchmark.benchmark_retrieval_service

retrieval-service-verify: ## Run comprehensive A4.3 Retrieval Service integration tests
	@echo "==> Running Stack A A4.3 Retrieval Service Integration Tests..."
	$(PYTHON) -m pytest tests/integration/test_retrieval_service.py -v -s

datahub-start: ## Start DataHub Catalog stack (OpenSearch, GMS API :8082, Frontend UI :9002)
	@echo "==> Starting DataHub Catalog services..."
	docker compose -f infra/docker-compose.datahub.yml up -d datahub-opensearch datahub-gms datahub-frontend
	@echo "DataHub UI available at http://localhost:9002 (datahub / datahub)"
	@echo "DataHub GMS API available at http://localhost:8082"

datahub-status: ## Probe health and readiness of DataHub GMS and Frontend
	@echo "==> Probing DataHub GMS API (:8082)..."
	@curl -s -o /dev/null -w "GMS HTTP Status: %{http_code}\n" http://localhost:8082/health || echo "GMS offline"
	@echo "==> Probing DataHub Frontend UI (:9002)..."
	@curl -s -o /dev/null -w "Frontend HTTP Status: %{http_code}\n" http://localhost:9002 || echo "Frontend offline"

datahub-stop: ## Stop DataHub Catalog containers
	@echo "==> Stopping DataHub Catalog services..."
	docker compose -f infra/docker-compose.datahub.yml stop

rag-lineage-emit: ## Emit complete 6-stage RAG Lakehouse Lineage to DataHub GMS and export Markdown graph
	@echo "==> Emitting RAG Lakehouse Lineage to DataHub..."
	PYTHONPATH=src $(PYTHON) -m quant_edai.rag.datahub_rag_lineage

rag-index-status: ## Display active serving version and history from RAG Index Lifecycle catalog
	@echo "==> Checking RAG Index Lifecycle Catalog..."
	PYTHONPATH=src $(PYTHON) -c "from quant_edai.rag.index_lifecycle import IndexLifecycleManager; mgr = IndexLifecycleManager(); act = mgr.get_active_version(); print('ACTIVE SERVING VERSION:', act.version_id if act else 'None'); print('\nVERSION HISTORY:'); [print(f' - {v.version_id}: status={v.status.value} active={v.is_active} qdrant={v.qdrant_points_count} feast={v.feast_keys_count}') for v in mgr.list_versions()]"

rag-index-validate: ## Validate consistency of specified index version against Iceberg, Qdrant, and Redis
	@echo "==> Validating RAG Index consistency..."
	PYTHONPATH=src $(PYTHON) -c "import os; from quant_edai.rag.index_lifecycle import IndexLifecycleManager; mgr = IndexLifecycleManager(); v_id = os.environ.get('VERSION_ID', 'v1.0.0-5192720081250031668'); valid = mgr.validate_version(v_id); print(f'Validation for {v_id}: {valid}')"

rag-index-publish: ## Promote validated index version to active serving (fails if not validated)
	@echo "==> Publishing RAG Index version..."
	PYTHONPATH=src $(PYTHON) -c "import os; from quant_edai.rag.index_lifecycle import IndexLifecycleManager; mgr = IndexLifecycleManager(); v_id = os.environ.get('VERSION_ID', 'v1.0.0-5192720081250031668'); pub = mgr.publish_version(v_id); print(f'Successfully published active version: {pub.version_id}')"

rag-lineage-verify: ## Run comprehensive A5 DataHub Lineage & Index Lifecycle integration tests
	@echo "==> Running Stack A A5 DataHub Lineage & Index Lifecycle Integration Tests..."
	$(PYTHON) -m pytest tests/integration/test_datahub_and_index_lifecycle.py -v -s

# ==============================================================================
# Stack B: LLM Gateway (AgentGateway Standalone v1.7.0)
# ==============================================================================

agentgateway-up: ## Start official AgentGateway container (Data Plane :3000, Admin UI :15001)
	@echo "==> Starting official AgentGateway v1.7.0 container..."
	docker compose --env-file .env -f infra/docker-compose.agentgateway.yml up -d

agentgateway-down: ## Stop official AgentGateway container
	@echo "==> Stopping official AgentGateway container..."
	docker compose --env-file .env -f infra/docker-compose.agentgateway.yml down

agentgateway-status: ## Check AgentGateway health, Admin UI, and model routing
	@echo "==> Probing AgentGateway Data Plane (:3000/v1/models)..."
	@bash -c 'set -a; [ -f .env ] && . .env; set +a; curl -s -H "Authorization: Bearer $$GATEWAY_API_KEY" http://127.0.0.1:3000/v1/models | python3 -m json.tool || echo "Data Plane unreachable"'
	@echo "==> Probing AgentGateway Admin UI Gateway (:15001/ui)..."
	@bash -c 'set -a; [ -f .env ] && . .env; set +a; curl -s -o /dev/null -w "Admin UI HTTP Status: %{http_code}\n" -H "Authorization: Bearer $$ADMIN_UI_API_KEY" http://127.0.0.1:15001/ui || echo "Admin UI unreachable"'

agentgateway-verify: ## Run comprehensive Stack B B2.1 AgentGateway verification suite
	@echo "==> Running Stack B B2.1 AgentGateway Verification Suite..."
	$(PYTHON) tests/integration/test_agentgateway_deployment.py

kagent-modelconfig-verify: ## Run comprehensive Stack B B2.2 kagent ModelConfig & audit suite
	@echo "==> Running Stack B B2.2 kagent ModelConfig & Security Audit Suite..."
	$(PYTHON) tests/integration/test_kagent_modelconfig_and_gateway_hardening.py

mcp-interop-verify: ## Run comprehensive Stack B B2.3 LLM <-> MCP Interoperability test suite
	@echo "==> Running Stack B B2.3 LLM <-> MCP Interoperability Verification Suite..."
	$(PYTHON) tests/integration/test_llm_gateway_mcp_interop.py

mcp-acceptance-b2: ## Run Stack B B2.4 Final Integration & Acceptance Gate test suite
	@echo "==> Running Stack B B2.4 Final Integration & Acceptance Gate Suite..."
	PYTHONPATH=src $(PYTHON) tests/integration/test_mcp_gateway_e2e_acceptance.py
	PYTHONPATH=src $(PYTHON) -m pytest tests/integration/test_mcp_gateway_e2e_acceptance.py -v

b2-5-hardening: ## Run Stack B B2.5 Final Handoff Hardening test suite
	@echo "==> Running Stack B B2.5 Final Handoff Hardening Suite..."
	PYTHONPATH=src $(PYTHON) tests/integration/test_b2_5_handoff_hardening.py
	PYTHONPATH=src $(PYTHON) -m pytest tests/integration/test_b2_5_handoff_hardening.py -v

rag-verify-sec: ## Verify all 5 seed 10-K filings directly against live SEC EDGAR API & primary HTML
	@echo "==> Verifying 5 SEC 10-K filings against live SEC EDGAR API..."
	PYTHONPATH=src $(PYTHON) -m quant_edai.rag.manifest --verify-sec

ollama-model-ctx8k: ## Create declarative Ollama model alias qwen2.5:7b-ctx8k locking num_ctx=8192
	@echo "==> Building Ollama model qwen2.5:7b-ctx8k (num_ctx=8192)..."
	ollama create qwen2.5:7b-ctx8k -f configs/llm/Modelfile.qwen2.5-7b-ctx8k

catalog-persistence-verify: ## Verify Iceberg/Redis/Qdrant persistence, outage fail-closed recovery & credential rotation
	@echo "==> Running Catalog Persistence, Recovery & Credential Revocation Suite..."
	PYTHONPATH=src $(PYTHON) tests/integration/test_catalog_persistence_and_recovery.py
	PYTHONPATH=src $(PYTHON) -m pytest tests/integration/test_catalog_persistence_and_recovery.py -v

.PHONY: research-agent-status mcp-serve agent-coordinator rag-index rag-status rag-iceberg-sync rag-airflow-trigger rag-verify rag-verify-sec feast-rag-apply feast-rag-materialize feast-rag-query feast-rag-verify qdrant-rag-sync qdrant-rag-reconcile qdrant-rag-search qdrant-rag-query qdrant-rag-verify retrieval-service-start retrieval-service-status retrieval-service-query retrieval-service-benchmark retrieval-service-verify datahub-start datahub-status datahub-stop rag-lineage-emit rag-index-status rag-index-validate rag-index-publish rag-lineage-verify agentgateway-up agentgateway-down agentgateway-status agentgateway-verify kagent-modelconfig-verify mcp-interop-verify mcp-acceptance-b2 b2-5-hardening ollama-model-ctx8k catalog-persistence-verify
