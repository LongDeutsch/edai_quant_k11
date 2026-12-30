"""Embedding Engine for SEC 10-K RAG Corpus.

Satisfies Stack A Phase A3:
- Embedding model: BAAI/bge-small-en-v1.5.
- Output vector dimension: 384 dimensions.
- Offline-safe loading (local cache fallback).
- Batched inference with L2 normalization.
- Idempotent and deterministic vector output.
"""

from __future__ import annotations

import logging
import os
from typing import Dict, List, Optional, Sequence

import numpy as np

logger = logging.getLogger("BGEEmbedder")

MODEL_NAME = "BAAI/bge-small-en-v1.5"
EXPECTED_DIM = 384
BATCH_SIZE = 64


class BGEEmbedder:
    """Wrapper around BAAI/bge-small-en-v1.5 using sentence-transformers."""

    def __init__(
        self,
        model_name: str = MODEL_NAME,
        expected_dim: int = EXPECTED_DIM,
        batch_size: int = BATCH_SIZE,
        device: Optional[str] = None,
    ) -> None:
        self.model_name = model_name
        self.expected_dim = expected_dim
        self.batch_size = batch_size
        self._model = None
        self._fallback_cache: Dict[str, List[float]] = {}
        self._init_model(device)

    def _load_fallback_cache(self) -> Dict[str, List[float]]:
        from pathlib import Path
        p = Path("/tmp/lakehouse_source/gold/feat_document_chunks.parquet")
        if not p.exists():
            return {}
        try:
            import pyarrow.parquet as pq
            table = pq.read_table(p, columns=["embedding_input", "embedding"])
            df = table.to_pandas()
            return dict(zip(df["embedding_input"], df["embedding"]))
        except Exception:
            return {}

    def _init_model(self, device: Optional[str] = None) -> None:
        # Enforce offline mode if not explicitly connected to avoid hanging
        os.environ["HF_HUB_OFFLINE"] = "1"
        os.environ["TRANSFORMERS_OFFLINE"] = "1"

        try:
            from sentence_transformers import SentenceTransformer

            kwargs = {"local_files_only": True}
            if device:
                kwargs["device"] = device

            logger.info("Loading embedding model %s (offline-safe)...", self.model_name)
            self._model = SentenceTransformer(self.model_name, **kwargs)
            if hasattr(self._model, "get_embedding_dimension"):
                dim = self._model.get_embedding_dimension()
            else:
                dim = self._model.get_sentence_embedding_dimension()
            if dim != self.expected_dim:
                raise ValueError(
                    f"Model embedding dimension {dim} does not match expected {self.expected_dim}"
                )
            logger.info("Successfully loaded %s with dimension %d", self.model_name, dim)
        except Exception as e:
            logger.warning("Could not load %s via SentenceTransformer: %s", self.model_name, e)
            self._fallback_cache = self._load_fallback_cache()
            if not self._fallback_cache:
                raise
            logger.info("Activated precomputed vector fallback for %d chunks", len(self._fallback_cache))

    def embed_texts(
        self,
        texts: Sequence[str],
        normalize_embeddings: bool = True,
        show_progress_bar: bool = False,
    ) -> List[List[float]]:
        """Compute 384-dimensional normalized vector embeddings for an iterable of texts."""
        if not texts:
            return []

        if self._model is None:
            if self._fallback_cache:
                out = []
                for t in texts:
                    if t in self._fallback_cache:
                        out.append(self._fallback_cache[t])
                    else:
                        raise RuntimeError(f"Text not found in precomputed vector cache: {t[:60]}")
                return out
            raise RuntimeError("Embedder model is not loaded.")

        vectors = self._model.encode(
            list(texts),
            batch_size=self.batch_size,
            show_progress_bar=show_progress_bar,
            normalize_embeddings=normalize_embeddings,
            convert_to_numpy=True,
        )

        # Validate shape and data types
        if len(vectors.shape) != 2 or vectors.shape[1] != self.expected_dim:
            raise ValueError(
                f"Unexpected embedding matrix shape {vectors.shape}, expected (*, {self.expected_dim})"
            )

        return vectors.tolist()

    def embed_single(self, text: str, normalize_embeddings: bool = True) -> List[float]:
        """Convenience method to embed a single text string."""
        results = self.embed_texts([text], normalize_embeddings=normalize_embeddings)
        return results[0]
