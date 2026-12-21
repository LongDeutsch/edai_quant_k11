"""RAG Package for Quant EDAI (Stack A).

Exports manifest, hierarchical chunker, embedder, and Medallion pipeline.
"""

from quant_edai.rag.chunker import (
    CHUNKER_VERSION,
    Chunk,
    HierarchicalChunker,
    HierarchicalDocument,
    MAX_WORDS,
    OVERLAP_WORDS,
    Section,
    Subsection,
)
from quant_edai.rag.embedder import (
    BATCH_SIZE,
    BGEEmbedder,
    EXPECTED_DIM,
    MODEL_NAME,
)
from quant_edai.rag.manifest import (
    DEFAULT_MANIFEST_PATH,
    DEFAULT_SEEDS_DIR,
    DocumentManifestRecord,
    FilingManifest,
    audit_single_filing,
    compute_sha256,
    generate_manifest,
    validate_manifest,
)
from quant_edai.rag.pipeline import (
    MedallionRunSummary,
    RAGMedallionPipeline,
)
from quant_edai.rag.iceberg_sync import sync_rag_to_iceberg
from quant_edai.rag.qdrant_sync import (
    COLLECTION_NAME,
    QdrantDocumentStoreManager,
    chunk_id_to_uuid,
)
try:
    from quant_edai.rag.retrieval_service import (
        CitationSchema,
        FreshnessSchema,
        RetrievalService,
        SearchHit,
        SearchRequest,
        SearchResponse,
        retrieval_service,
        search_filing_chunks,
    )
except ImportError:
    # Optional dependency in lightweight environments (e.g. Airflow worker without FastAPI)
    pass
from quant_edai.rag.index_lifecycle import (
    IndexConsistencyError,
    IndexLifecycleManager,
    IndexStatus,
    IndexVersionMetadata,
)
from quant_edai.rag.datahub_rag_lineage import (
    DataHubRAGLineageEmitter,
    emit_rag_lineage,
)

__all__ = [
    "CHUNKER_VERSION",
    "Chunk",
    "HierarchicalChunker",
    "HierarchicalDocument",
    "MAX_WORDS",
    "OVERLAP_WORDS",
    "Section",
    "Subsection",
    "BATCH_SIZE",
    "BGEEmbedder",
    "EXPECTED_DIM",
    "MODEL_NAME",
    "DEFAULT_MANIFEST_PATH",
    "DEFAULT_SEEDS_DIR",
    "DocumentManifestRecord",
    "FilingManifest",
    "audit_single_filing",
    "compute_sha256",
    "generate_manifest",
    "validate_manifest",
    "MedallionRunSummary",
    "RAGMedallionPipeline",
    "sync_rag_to_iceberg",
    "COLLECTION_NAME",
    "QdrantDocumentStoreManager",
    "chunk_id_to_uuid",
    "RetrievalService",
    "SearchHit",
    "SearchRequest",
    "SearchResponse",
    "CitationSchema",
    "FreshnessSchema",
    "retrieval_service",
    "search_filing_chunks",
    "IndexConsistencyError",
    "IndexLifecycleManager",
    "IndexStatus",
    "IndexVersionMetadata",
    "DataHubRAGLineageEmitter",
    "emit_rag_lineage",
]
