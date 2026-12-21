# DataHub RAG Metadata & Lakehouse Lineage Proof
> Emitted at `2026-11-26T08:40:31.414903+00:00` | Iceberg Snapshot: `5192720081250031668` | Airflow Run: `test_integration_audit`

```mermaid
flowchart TD
    S1["SEC Raw 10-K JSON Filings<br/>(AAPL, AMZN, GOOGL, MSFT, NVDA)"]
    Bronze["Iceberg Bronze: raw_sec_filing_sections<br/>(15 sections, filed_at clocks)"]
    Silver["Iceberg Silver: stg_filing_sections<br/>(15 sections, 235 subsections)"]
    Gold["Iceberg Gold: feat_document_chunks<br/>(733 chunks, 384d BGE, Snapshot: 5192720081250031668)"]
    Feast["Feast Redis Online Store<br/>(rag:doc_chunks:*, SLA &lt; 10ms)"]
    Qdrant["Qdrant Vector DB: financial_filings_en_v1<br/>(733 points, Scoped UUID v5, 11 Indexes)"]
    Serving["FastAPI Retrieval Service: /v1/retrieval/search<br/>(SearchHits with Citations & Freshness)"]

    S1 -->|"Task: ingest_raw_to_bronze"| Bronze
    Bronze -->|"Task: process_bronze_to_silver"| Silver
    Silver -->|"Task: chunk_and_embed_silver_to_gold"| Gold
    Gold -->|"make feast-rag-materialize"| Feast
    Gold -->|"make qdrant-rag-sync"| Qdrant
    Qdrant -->|"Semantic Top-K Query"| Serving
    Feast -->|"Point Lookup Injection"| Serving
```

### Lineage Node Provenance Matrix
| Node | Platform | Type | Records | Provenance & Transformations |
| :--- | :--- | :--- | :---: | :--- |
| `sec_10k_filings_raw` | `sec_edgar` | `JSON_FILES` | 5 | 5 SEC Form 10-K filings (AAPL, AMZN, GOOGL, MSFT, NVDA) with SHA-256 integrity hashes |
| `lakehouse.bronze.raw_sec_filing_sections` | `iceberg` | `ICEBERG_TABLE` | 15 | Raw unparsed text sections with filed_at clocks and ingestion timestamps |
| `lakehouse.silver.stg_filing_sections` | `iceberg` | `ICEBERG_TABLE` | 15 | Cleaned, standardized sections with 235 extracted subsection headings |
| `lakehouse.gold.feat_document_chunks` | `iceberg` | `ICEBERG_TABLE` | 733 | 733 atomic chunks (200w/20w) with BAAI/bge-small-en-v1.5 normalized 384d vector embeddings |
| `redis_rag_doc_chunks` | `feast` | `KEY_VALUE_STORE` | - | Feast 0.67.0 Redis online feature store for sub-10ms chunk lookup by chunk_id |
| `financial_filings_en_v1` | `qdrant` | `VECTOR_COLLECTION` | 733 | Qdrant vector collection with Scoped UUID v5 deterministic IDs and 11 payload indexes |
| `retrieval_service_search_hits` | `fastapi` | `ASYNC_REST_API` | - | FastAPI Retrieval Service exposing /v1/retrieval/search with Citation & Freshness contracts |
