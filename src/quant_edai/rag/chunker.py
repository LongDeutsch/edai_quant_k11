"""Hierarchical Chunker for SEC 10-K Filings.

Satisfies Stack A Phase A3:
- Document -> Section -> Subsection -> Chunk.
- Maximum 200 words per chunk, 20 words overlap within the same subsection.
- Chunks never span across sections or subsections.
- 100% word coverage (zero content loss).
- Deterministic chunk IDs: {ticker}_{form}_{section_key}_{subsection_idx:02d}_{chunk_idx:03d}.
- Every chunk carries full provenance, versioning, and content hashes.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import logging
import re
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger("HierarchicalChunker")

CHUNKER_VERSION = "v1.0.0-hierarchical-200-20"
MAX_WORDS = 200
OVERLAP_WORDS = 20
STEP_WORDS = MAX_WORDS - OVERLAP_WORDS  # 180

SECTION_METADATA: Dict[str, str] = {
    "business": "Item 1. Business",
    "risk_factors": "Item 1A. Risk Factors",
    "mda": "Item 7. Management's Discussion and Analysis of Financial Condition and Results of Operations",
}


@dataclass
class Chunk:
    """Atomic hierarchical chunk ready for embedding and feature store."""

    chunk_id: str
    document_id: str
    ticker_symbol: str
    form_type: str
    section_key: str
    section_title: str
    subsection_index: int
    subsection_title: str
    chunk_index: int
    chunk_text: str
    word_count: int
    content_sha256: str
    embedding_input: str
    chunker_version: str
    event_timestamp: str
    created: str
    provenance_status: str

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class Subsection:
    """Logical thematic block within a 10-K section."""

    subsection_index: int
    subsection_title: str
    text: str
    word_count: int
    chunks: List[Chunk] = field(default_factory=list)


@dataclass
class Section:
    """Major 10-K Item (e.g. Item 1. Business)."""

    section_key: str
    section_title: str
    text: str
    word_count: int
    subsections: List[Subsection] = field(default_factory=list)


@dataclass
class HierarchicalDocument:
    """Document root container."""

    document_id: str
    ticker_symbol: str
    form_type: str
    total_chunks: int
    total_words: int
    sections: List[Section] = field(default_factory=list)


class HierarchicalChunker:
    """Splits Form 10-K text into Document -> Section -> Subsection -> Chunks."""

    def __init__(
        self,
        max_words: int = MAX_WORDS,
        overlap_words: int = OVERLAP_WORDS,
        chunker_version: str = CHUNKER_VERSION,
    ) -> None:
        if overlap_words >= max_words:
            raise ValueError("overlap_words must be strictly less than max_words")
        self.max_words = max_words
        self.overlap_words = overlap_words
        self.step_words = max_words - overlap_words
        self.chunker_version = chunker_version

    def clean_text(self, text: str) -> str:
        """Strip non-breaking spaces and normalize line breaks without losing words."""
        cleaned = text.replace("\xa0", " ").replace("\r\n", "\n").replace("\r", "\n")
        # Remove repetitive SEC header/footer artifact lines like "Apple Inc. | 2026 Form 10-K | 5"
        lines = []
        for line in cleaned.split("\n"):
            stripped = line.strip()
            if re.search(r"\|\s*\d{4}\s+Form\s+10-K\s*\|\s*\d+", stripped, re.IGNORECASE):
                continue
            if stripped == "Table of Contents" or stripped.startswith("Table of Contents "):
                continue
            lines.append(line)
        return "\n".join(lines)

    def extract_subsections(self, section_key: str, section_text: str) -> List[Tuple[str, str]]:
        """Identify subsection boundaries based on headings and paragraph structure."""
        cleaned = self.clean_text(section_text)
        paragraphs = [p.strip() for p in cleaned.split("\n\n") if p.strip()]

        if not paragraphs:
            return []

        default_title = "Overview"
        subsections: List[Tuple[str, List[str]]] = []
        current_title = default_title
        current_paras: List[str] = []

        def is_heading(p: str) -> bool:
            lines = p.split("\n")
            first = lines[0].strip()
            if len(first) > 85:
                return False
            if first.endswith(".") or first.endswith(",") or first.endswith(";"):
                return False
            # Bullets are list items, not subsection headings
            if first.startswith("•") or first.startswith("- ") or first.startswith("* "):
                return False
            # Check heading markers: uppercase, titlecase, or standard SEC item keywords
            if len(lines) == 1 and (
                first.isupper()
                or first.istitle()
                or first.startswith("Item ")
                or first.startswith("ITEM ")
                or first.startswith("Part ")
                or first.startswith("PART ")
                or "Overview" in first
                or "Risks" in first
                or "Business" in first
            ):
                return True
            return False

        for p in paragraphs:
            lines = p.split("\n")
            first = lines[0].strip()
            if is_heading(p):
                if current_paras:
                    subsections.append((current_title, current_paras))
                    current_paras = []
                current_title = first
            else:
                current_paras.append(p)

        if current_paras:
            subsections.append((current_title, current_paras))

        # Format subsection texts
        results: List[Tuple[str, str]] = []
        for title, paras in subsections:
            sub_text = "\n\n".join(paras).strip()
            if sub_text:
                results.append((title, sub_text))

        # Fallback if no subsections identified
        if not results:
            results = [(default_title, cleaned.strip())]

        return results

    def chunk_words(self, words: List[str]) -> List[List[str]]:
        """Slice list of words into overlapping windows of max_words with step_words."""
        total_words = len(words)
        if total_words == 0:
            return []
        if total_words <= self.max_words:
            return [words]

        chunks = []
        start = 0
        while start < total_words:
            end = min(start + self.max_words, total_words)
            chunks.append(words[start:end])
            if end >= total_words:
                break
            start += self.step_words

        return chunks

    def chunk_document(
        self,
        document_id: str,
        ticker_symbol: str,
        form_type: str,
        sections_data: Dict[str, str],
        event_timestamp: str,
        provenance_status: str = "METADATA_MATCHED",
    ) -> HierarchicalDocument:
        """Execute full hierarchical chunking for a document."""
        now_utc = datetime.now(timezone.utc).isoformat()
        sections_out: List[Section] = []
        all_chunks: List[Chunk] = []
        total_doc_words = 0

        for sec_key, raw_text in sections_data.items():
            if not raw_text or not raw_text.strip():
                continue

            sec_title = SECTION_METADATA.get(sec_key, sec_key.replace("_", " ").title())
            subsections_raw = self.extract_subsections(sec_key, raw_text)
            subsections_out: List[Subsection] = []

            for sub_idx, (sub_title, sub_text) in enumerate(subsections_raw):
                sub_words = sub_text.split()
                sub_word_count = len(sub_words)
                total_doc_words += sub_word_count

                word_slices = self.chunk_words(sub_words)
                sub_chunks: List[Chunk] = []

                for chunk_idx, chunk_word_list in enumerate(word_slices):
                    chunk_text = " ".join(chunk_word_list)
                    chunk_sha256 = hashlib.sha256(chunk_text.encode("utf-8")).hexdigest()
                    chunk_id = f"{ticker_symbol}_{form_type}_{sec_key}_{sub_idx:02d}_{chunk_idx:03d}"
                    embedding_input = (
                        f"Ticker: {ticker_symbol} | Section: {sec_title} | "
                        f"Subsection: {sub_title} | Content: {chunk_text}"
                    )

                    chunk_obj = Chunk(
                        chunk_id=chunk_id,
                        document_id=document_id,
                        ticker_symbol=ticker_symbol,
                        form_type=form_type,
                        section_key=sec_key,
                        section_title=sec_title,
                        subsection_index=sub_idx,
                        subsection_title=sub_title,
                        chunk_index=chunk_idx,
                        chunk_text=chunk_text,
                        word_count=len(chunk_word_list),
                        content_sha256=chunk_sha256,
                        embedding_input=embedding_input,
                        chunker_version=self.chunker_version,
                        event_timestamp=event_timestamp,
                        created=now_utc,
                        provenance_status=provenance_status,
                    )
                    sub_chunks.append(chunk_obj)
                    all_chunks.append(chunk_obj)

                subsections_out.append(
                    Subsection(
                        subsection_index=sub_idx,
                        subsection_title=sub_title,
                        text=sub_text,
                        word_count=sub_word_count,
                        chunks=sub_chunks,
                    )
                )

            sec_word_count = sum(s.word_count for s in subsections_out)
            sections_out.append(
                Section(
                    section_key=sec_key,
                    section_title=sec_title,
                    text=raw_text,
                    word_count=sec_word_count,
                    subsections=subsections_out,
                )
            )

        return HierarchicalDocument(
            document_id=document_id,
            ticker_symbol=ticker_symbol,
            form_type=form_type,
            total_chunks=len(all_chunks),
            total_words=total_doc_words,
            sections=sections_out,
        )
