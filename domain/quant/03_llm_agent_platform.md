# Quant Finance — Multi-Agent Research Platform (Stack 8)

**Canonical design** for Stack 8, synced at phase L0. This document is the mandatory target. It is **not implemented**: this repository has no LLM server, no agent gateway, no agent registry, no MCP server, and no vector index.

Prior Stack 8 write-ups that describe a single-agent chatbot, and that mark AgentGateway, A2A, or Agent Registry as optional or obsolete, are withdrawn. They were design notes. They are not an integration constraint.

`src/quant_edai/research_agent/` is unwired contract code with unit tests. It is not a runtime. The deployed system does not have to route through `FinancialDataPort` or `NewsMetadataPort`. `Citation`, `Freshness`, and `ResearchError` may be reused when a tool payload needs them.

---

## 1. Mandatory shape

Three kagent agents. One shared model. All model, tool, and agent traffic goes through agentgateway.

| Agent | Role | Tools, only via the MCP gateway |
|---|---|---|
| Agent features | Online technical features for one ticker | `fetch_ticker_quant_features` |
| Agent research | Direction prediction and filing answers with citations | `predict_ticker_direction`, `search_filing_chunks` |
| Coordinator | Plans one turn, calls the two agents over A2A, writes one multi-part memo | No MCP tools |

| Control plane | Product | Rule |
|---|---|---|
| Orchestration | kagent | kagent is the only orchestrator. LangGraph is not deployed. |
| Model serving | llm-d, vLLM backend | One model id for every agent. Qwen2.5-7B-Instruct with `--enable-auto-tool-choice` and `--tool-call-parser hermes`, unless a later measured run replaces that id behind the same gateway. |
| Model config | one kagent `ModelConfig` | `provider: OpenAI`. `baseUrl` is the agentgateway LLM route, not a pod IP. |
| LLM, MCP, A2A entry | agentgateway | Auth, rate limit, and per-caller tool policy live here. |
| Registry | aregistry | Helm release, exposed Service, working Web UI, then published agent and prompt tags. |
| Warm standby | kagent Agent Substrate | WorkerPool stays up. Idle actors snapshot. Model server `minReplicas: 1`. |

A2A policy is one-way: the coordinator may call the two workers. Workers do not call each other and do not call the coordinator.

Chat sessions do not write `paper_*` tables. Filing retrieval does not use the OHLCV IS/OOS/TRADING split.

---

## 2. Corpus

The RAG corpus is filing section text with a real `filed_at`. The seed text is the five 10-K files (`AAPL`, `NVDA`, `MSFT`, `AMZN`, `GOOGL`) held outside this repo: 638 chunks, keys `ticker`, `form`, `business`, `risk_factors`, `mda`. Those files have no filing timestamp. A manifest must supply timezone-aware `filed_at`, `source_uri`, and `content_sha256` before any embed job runs. The year printed inside the prose is not `filed_at`.

Synthetic `raw_financial_news` and `fact_market_news` are a lakehouse fixture for the existing sentiment feature. They are not the LLM corpus. The LLM layer does not read them, does not embed them, and does not need them. Dropping or keeping those tables is a data-platform decision, separate from Stack 8.

New tables, and only these, hold filing text:

| Object | Grain | Who queries it |
|---|---|---|
| `lakehouse.bronze.raw_sec_filing_sections` | One section of one filing | Airflow ingest |
| `lakehouse.silver.stg_filing_sections` | Validated section | Airflow |
| `lakehouse.gold.feat_document_chunks` | One chunk. `event_timestamp` = `filed_at`. `created` = embed time | Feast offline store |
| `quant_dw.doc_chunk_catalog` | Same chunk, ClickHouse, `ORDER BY (ticker_symbol, chunk_id)` | MCP search |

Chunking stays section-aware: 200 words, overlap 20, prefix `Ticker | Section | Content`. The chunker version and embedding model id are columns on the feature row.

---

## 3. Retrieval: three different operations

Feast online Redis is a key-value store. `get_online_features` loads rows by entity key (`chunk_id`). It has no `WHERE ticker_symbol = 'AAPL'` and no vector similarity. Feast does not build a secondary index or a Redis Query Engine index on that key layout. Search must not call `get_online_features`, and it must not scan Redis.

### 3.1 Write path (rubric: embeddings go into Feast)

Airflow writes `feat_document_chunks` to Iceberg and registers it as a Feast feature view whose entity is `chunk_id`. That is the system of record and the lineage DataHub records. Materializing the view to Redis only fills point lookups. The materialize step is not the search index.

### 3.2 Candidate list and similarity (the search path)

The same DAG, after the Feast apply succeeds, syncs the chunk rows into ClickHouse:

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

`search_filing_chunks` does only this:

1. Reject a call that has no ticker. The coordinator resolves the ticker before it calls the tool.
2. Read the candidate list with a filter the store can execute:

```sql
SELECT chunk_id, embedding, embedding_model, chunk_text,
       document_id, section_key, event_timestamp, created
FROM quant_dw.doc_chunk_catalog
WHERE ticker_symbol = {ticker:String}
```

3. If the result is empty, return `NOT_FOUND`. Do not search another ticker.
4. Embed the query with the `embedding_model` stored on those rows.
5. Score cosine inside the MCP process against that list only. Return the top k rows from this same result. The response carries `chunk_id`, snippet, and freshness (`published_at` = `event_timestamp`, `ingested_at` = `created`).

The ClickHouse query is how the service obtains `chunk_id`s. A test must show the SQL result before scoring, and must show that `get_online_features` was not called.

This is exact search over one ticker partition. With the seed corpus that partition is about 100 to 160 chunks. It stays correct while the partition fits in one query. An approximate index is a later projection, fed by this catalog, and it still returns `chunk_id`s. It does not replace Feast as the system of record and it does not run inside Feast Redis.

### 3.3 Point read (the only Feast online call)

`get_chunk(chunk_id)` calls `get_online_features` with that one entity key. The caller already knows the id. This path cannot discover neighbors and cannot filter by ticker.

---

## 4. Registry

aregistry is mandatory, and deploying it is its own step, before any agent is published.

1. Install with Helm into namespace `agentregistry`:

```bash
helm install agentregistry \
  oci://ghcr.io/agentregistry-dev/agentregistry/charts/agentregistry \
  --namespace agentregistry --create-namespace
```

2. Expose the chart Service. The UI listens on port 12121 and the registry MCP server on port 31313. A `Service` from the chart plus a reachable route (Ingress, or an explicit port-forward used for the evidence capture) is required. Cluster-internal DNS alone is not evidence that the UI works.
3. Open the Web UI and record a screenshot. An empty catalog is a pass for this step.
4. After kagent is installed, `arctl get runtimes` lists `kubernetes-default`. Publishing the three agents and their pinned prompts happens in the agent phases, not in this step.

MLflow remains the registry for the tabular model. It is not the agent registry.

---

## 5. What is already in the repo, and what is not

| Present today | Not present |
|---|---|
| Feast technical features and Redis online store for those features | Filing tables, chunk catalog, embedding job |
| KServe v2 canary for the tabular model | llm-d, agentgateway, kagent agents, aregistry |
| Unwired `research_agent` types and tests | MCP servers, coordinator, worker agents |

The feature-fetch API and KServe service stay as they are. The MCP servers wrap them. They are not rewritten as the LLM design.

---

## 6. Stacks 1–7

| Stack | Relationship |
|---|---|
| 1–2 Lakehouse / ClickHouse | Filing sections land in Iceberg. Search reads `quant_dw.doc_chunk_catalog`. |
| 3 MLOps | Agent features reads Feast online by ticker entity key (that view's entity is the ticker, which Feast already supports). Agent research calls KServe. Neither path is a vector scan. |
| 4–6 Quant / ledger | Unchanged. No chat writes to `paper_*`. |
| 7 Streamlit | A later page may call the coordinator through the gateway. kagent UI is the scored chat surface. |
