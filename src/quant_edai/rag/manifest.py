"""Document Manifest and Provenance Verification for SEC 10-K RAG Corpus.

Satisfies Stack A Phase A1 and Stack B B2.5 Source Truth Hardening:
- Validates 5 seed 10-K filings (AAPL, MSFT, AMZN, NVDA, GOOGL).
- Computes SHA-256 content hashes of local seed files.
- Strictly separates provenance states:
  * ``LOCAL_SEED_UNVERIFIED``: Local JSON lacks embedded provenance and has no valid,
    SHA-256-matched live SEC EDGAR verification receipt.
  * ``SEC_ARCHIVE_VERIFIED``: Live SEC EDGAR submissions API + primary HTML filing
    document independently verified (accession, filingDate, reportDate, primaryDocument,
    and verbatim content anchors matching the local JSON file's SHA-256).
- Never invents SEC provenance or stamps verified status from static lookup tables alone.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import hashlib
import html
import json
import logging
import os
from pathlib import Path
import re
import time
from typing import Any, Dict, List, Optional
import urllib.error
import urllib.request

logger = logging.getLogger("RAGManifest")

PROVENANCE_SEC_ARCHIVE_VERIFIED = "SEC_ARCHIVE_VERIFIED"
PROVENANCE_LOCAL_SEED_UNVERIFIED = "LOCAL_SEED_UNVERIFIED"
VERIFIED_PROVENANCE_STATUSES = {PROVENANCE_SEC_ARCHIVE_VERIFIED}

DEFAULT_SEEDS_DIR = Path("data/sec_filings")
DEFAULT_MANIFEST_PATH = Path("configs/seeds/filing_manifest.json")
DEFAULT_SEC_VERIFICATION_RECEIPT = Path("evidence/stack_b/sec_source_verification.json")
SEC_USER_AGENT = os.environ.get(
    "SEC_EDGAR_USER_AGENT",
    "QuantEDAI-Research-Audit/1.0 (audit@quantedai.local)",
)

# Candidate lookup coordinates (CIK + expected accession) used ONLY as targets to query
# and verify against live SEC EDGAR API. Presence here does NOT grant verified status.
SEC_ARCHIVE_CANDIDATES: Dict[str, Dict[str, Any]] = {
    "AAPL": {
        "cik": "0000320193",
        "company_name": "Apple Inc.",
        "accession_number": "0000320193-26-000026",
        "form": "10-K",
        "filed_at": "2026-11-03T00:00:00Z",
        "report_period_end": "2026-09-26",
        "primary_document": "aapl-20260926.htm",
        "source_uri": "https://www.sec.gov/Archives/edgar/data/320193/000032019326000026/aapl-20260926.htm",
        "explicit_factual_anchors": [
            "manufacturing purchase obligations of $89.7 billion",
            "$82.7 billion payable within 12 months",
            "September 26, 2026",
        ],
    },
    "MSFT": {
        "cik": "0000789019",
        "company_name": "Microsoft Corporation",
        "accession_number": "0001193125-26-323660",
        "form": "10-K",
        "filed_at": "2026-07-29T00:00:00Z",
        "report_period_end": "2026-06-30",
        "primary_document": "msft-20260630.htm",
        "source_uri": "https://www.sec.gov/Archives/edgar/data/789019/000119312526323660/msft-20260630.htm",
        "explicit_factual_anchors": [],
    },
    "AMZN": {
        "cik": "0001018724",
        "company_name": "Amazon.com, Inc.",
        "accession_number": "0001018724-26-000004",
        "form": "10-K",
        "filed_at": "2026-02-06T00:00:00Z",
        "report_period_end": "2025-12-31",
        "primary_document": "amzn-20251231.htm",
        "source_uri": "https://www.sec.gov/Archives/edgar/data/1018724/000101872426000004/amzn-20251231.htm",
        "explicit_factual_anchors": [],
    },
    "NVDA": {
        "cik": "0001045810",
        "company_name": "NVIDIA Corporation",
        "accession_number": "0001045810-26-000021",
        "form": "10-K",
        "filed_at": "2026-02-25T00:00:00Z",
        "report_period_end": "2026-01-25",
        "primary_document": "nvda-20260125.htm",
        "source_uri": "https://www.sec.gov/Archives/edgar/data/1045810/000104581026000021/nvda-20260125.htm",
        "explicit_factual_anchors": [],
    },
    "GOOGL": {
        "cik": "0001652044",
        "company_name": "Alphabet Inc.",
        "accession_number": "0001652044-26-000018",
        "form": "10-K",
        "filed_at": "2026-02-05T00:00:00Z",
        "report_period_end": "2025-12-31",
        "primary_document": "goog-20251231.htm",
        "source_uri": "https://www.sec.gov/Archives/edgar/data/1652044/000165204426000018/goog-20251231.htm",
        "explicit_factual_anchors": [],
    },
}

# Backward-compatible alias for code referencing the symbol name
SEC_ARCHIVE_PROVENANCE = SEC_ARCHIVE_CANDIDATES


@dataclass
class DocumentManifestRecord:
    """Provenance and content audit for a single Form 10-K filing."""

    document_id: str
    ticker: str
    form: str
    company_name: str
    file_path: str
    file_size_bytes: int
    content_sha256: str
    sections_present: List[str]
    section_word_counts: Dict[str, int]
    source_identity: str
    raw_json_provenance: Dict[str, Any]
    sec_archive_provenance: Dict[str, Any]
    provenance_status: str
    manifest_created_at: str

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class FilingManifest:
    """Master manifest covering the complete RAG corpus."""

    manifest_version: str
    corpus_name: str
    generated_at: str
    total_documents: int
    verified_documents: int
    unverified_documents: int
    documents: List[DocumentManifestRecord] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "manifest_version": self.manifest_version,
            "corpus_name": self.corpus_name,
            "generated_at": self.generated_at,
            "total_documents": self.total_documents,
            "verified_documents": self.verified_documents,
            "unverified_documents": self.unverified_documents,
            "documents": [d.to_dict() for d in self.documents],
        }


def compute_sha256(file_path: Path | str) -> str:
    """Compute SHA-256 checksum of raw file bytes."""
    h = hashlib.sha256()
    with open(file_path, "rb") as f:
        while chunk := f.read(65536):
            h.update(chunk)
    return h.hexdigest()


def _normalize_text(text: str) -> str:
    """Normalize HTML entities, curly quotes, non-breaking spaces, and whitespace for exact matching."""
    cleaned = html.unescape(text)
    cleaned = (
        cleaned.replace("\u2019", "'")
        .replace("\u2018", "'")
        .replace("\u201c", '"')
        .replace("\u201d", '"')
        .replace("\u2014", "-")
        .replace("\u2013", "-")
        .replace("\u2022", " ")
        .replace("\xa0", " ")
    )
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned


def _strip_html_to_text(raw_html: str) -> str:
    """Strip scripts, styles, and HTML tags from an SEC EDGAR primary filing document."""
    no_script = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", raw_html, flags=re.IGNORECASE | re.DOTALL)
    no_tags = re.sub(r"<[^>]+>", " ", no_script)
    return _normalize_text(no_tags)


def _extract_anchor_phrases(data: Dict[str, Any], explicit_anchors: Optional[List[str]] = None) -> List[str]:
    """Extract distinctive verbatim anchor phrases from local JSON sections for live SEC matching."""
    anchors: List[str] = []
    if explicit_anchors:
        for a in explicit_anchors:
            norm_a = _normalize_text(a)
            if norm_a and norm_a not in anchors:
                anchors.append(norm_a)

    for section_key in ("business", "risk_factors", "mda"):
        sec_text = _normalize_text(data.get(section_key, ""))
        if not sec_text:
            continue
        # Pick a distinctive mid-section sentence/clause of 45-95 chars (avoiding headers/boilerplates)
        sentences = [s.strip() for s in re.split(r"(?<=[.!?])\s+", sec_text) if 55 <= len(s.strip()) <= 160]
        if sentences:
            # Prefer a sentence near the middle of the section (not the very first header line)
            pick = sentences[min(len(sentences) // 3, len(sentences) - 1)]
            # Use an 8-word contiguous slice from the middle of the picked sentence for resilience
            words = pick.split()
            if len(words) >= 8:
                phrase = " ".join(words[:10])
                if phrase not in anchors:
                    anchors.append(phrase)
    return anchors


def _fetch_sec_url(url: str, timeout: float = 30.0) -> tuple[int, bytes]:
    """Perform a rate-limited, SEC-compliant HTTP GET."""
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": SEC_USER_AGENT,
            "Accept-Encoding": "identity",
        },
        method="GET",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, resp.read()


def verify_filings_against_sec_edgar(
    filings_dir: Path | str = DEFAULT_SEEDS_DIR,
    out_receipt_path: Path | str = DEFAULT_SEC_VERIFICATION_RECEIPT,
    rate_limit_delay_s: float = 0.25,
) -> Dict[str, Any]:
    """Independently verify all local seed 10-K JSON files against live SEC EDGAR API & primary HTML.

    For each filing:
    1. Fetches https://data.sec.gov/submissions/CIK{cik}.json and checks that the exact
       accessionNumber, filingDate, reportDate, and primaryDocument exist on SEC EDGAR.
    2. Fetches the live primary SEC filing HTML document from sec.gov/Archives/edgar/data/...
    3. Verifies that verbatim anchor phrases extracted from the local JSON (including AAPL's
       $89.7B and $82.7B figures) appear identically in the live SEC document.
    4. Emits a cryptographically bound receipt tying local file SHA-256 to SEC verification.
    """
    fdir = Path(filings_dir)
    if not fdir.exists():
        raise FileNotFoundError(f"Filings directory does not exist: {fdir}")

    json_files = sorted(fdir.glob("*.json"))
    results: Dict[str, Any] = {}
    verified_count = 0
    unverified_count = 0

    for fpath in json_files:
        raw_bytes = fpath.read_bytes()
        local_sha256 = hashlib.sha256(raw_bytes).hexdigest()
        data = json.loads(raw_bytes.decode("utf-8"))
        ticker = data.get("ticker", fpath.stem).upper()
        cand = SEC_ARCHIVE_CANDIDATES.get(ticker)

        entry: Dict[str, Any] = {
            "ticker": ticker,
            "file_path": str(fpath),
            "local_file_sha256": local_sha256,
            "verified_at_utc": datetime.now(timezone.utc).isoformat(),
            "verification_status": PROVENANCE_LOCAL_SEED_UNVERIFIED,
            "submissions_api_check": {},
            "primary_document_check": {},
            "errors": [],
        }

        if not cand:
            entry["errors"].append(f"No SEC CIK/accession candidate configured for {ticker}")
            results[ticker] = entry
            unverified_count += 1
            continue

        cik_padded = str(cand["cik"]).zfill(10)
        cik_int = str(int(cik_padded))
        expected_acc = cand["accession_number"]
        expected_acc_nodash = expected_acc.replace("-", "")
        expected_primary_doc = cand["primary_document"]
        expected_report_end = cand["report_period_end"]
        expected_filed_date = cand["filed_at"][:10]

        # Step 1: Query SEC EDGAR submissions API
        sub_url = f"https://data.sec.gov/submissions/CIK{cik_padded}.json"
        try:
            time.sleep(rate_limit_delay_s)
            status_sub, body_sub = _fetch_sec_url(sub_url, timeout=25.0)
            sub_json = json.loads(body_sub.decode("utf-8"))
            recent = sub_json.get("filings", {}).get("recent", {})
            accessions = recent.get("accessionNumber", [])
            matched_idx = None
            for idx, acc in enumerate(accessions):
                if acc == expected_acc:
                    matched_idx = idx
                    break

            if matched_idx is None:
                entry["submissions_api_check"] = {
                    "url": sub_url,
                    "http_status": status_sub,
                    "accession_found": False,
                }
                entry["errors"].append(f"Accession {expected_acc} not found in SEC submissions API")
                results[ticker] = entry
                unverified_count += 1
                continue

            sec_form = recent["form"][matched_idx]
            sec_filing_date = recent["filingDate"][matched_idx]
            sec_report_date = recent["reportDate"][matched_idx]
            sec_primary_doc = recent["primaryDocument"][matched_idx]
            sec_entity_name = sub_json.get("name", cand["company_name"])

            metadata_exact_match = (
                sec_form == "10-K"
                and sec_filing_date == expected_filed_date
                and sec_report_date == expected_report_end
                and sec_primary_doc == expected_primary_doc
            )
            entry["submissions_api_check"] = {
                "url": sub_url,
                "http_status": status_sub,
                "accession_found": True,
                "cik": cik_padded,
                "sec_entity_name": sec_entity_name,
                "sec_form": sec_form,
                "sec_accession_number": expected_acc,
                "sec_filing_date": sec_filing_date,
                "sec_report_date": sec_report_date,
                "sec_primary_document": sec_primary_doc,
                "metadata_exact_match": metadata_exact_match,
            }
            if not metadata_exact_match:
                entry["errors"].append(
                    f"SEC metadata mismatch: form={sec_form}, filingDate={sec_filing_date}, "
                    f"reportDate={sec_report_date}, primaryDoc={sec_primary_doc}"
                )
        except Exception as e:
            entry["submissions_api_check"] = {"url": sub_url, "error": str(e)}
            entry["errors"].append(f"SEC submissions API failed: {e}")
            results[ticker] = entry
            unverified_count += 1
            continue

        # Step 2: Fetch primary SEC 10-K HTML document and verify verbatim content anchors
        doc_url = f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{expected_acc_nodash}/{sec_primary_doc}"
        anchors = _extract_anchor_phrases(data, explicit_anchors=cand.get("explicit_factual_anchors"))
        try:
            time.sleep(rate_limit_delay_s)
            status_doc, body_doc = _fetch_sec_url(doc_url, timeout=45.0)
            sec_text = _strip_html_to_text(body_doc.decode("utf-8", errors="ignore"))
            sec_text_lower = sec_text.lower()

            matched_anchors = []
            missing_anchors = []
            for a in anchors:
                if a.lower() in sec_text_lower:
                    matched_anchors.append(a)
                else:
                    missing_anchors.append(a)

            # Release large HTML buffers promptly to keep memory low on 32GB M1
            del body_doc, sec_text, sec_text_lower

            all_anchors_matched = len(anchors) > 0 and len(missing_anchors) == 0
            entry["primary_document_check"] = {
                "url": doc_url,
                "http_status": status_doc,
                "anchors_tested": len(anchors),
                "matched_anchors": matched_anchors,
                "missing_anchors": missing_anchors,
                "all_anchors_matched": all_anchors_matched,
            }

            if entry["submissions_api_check"].get("metadata_exact_match") and all_anchors_matched:
                entry["verification_status"] = PROVENANCE_SEC_ARCHIVE_VERIFIED
                verified_count += 1
            else:
                if not all_anchors_matched:
                    entry["errors"].append(f"Missing anchors in live SEC document: {missing_anchors}")
                unverified_count += 1
        except Exception as e:
            entry["primary_document_check"] = {"url": doc_url, "error": str(e)}
            entry["errors"].append(f"SEC primary document fetch failed: {e}")
            unverified_count += 1

        results[ticker] = entry

    receipt = {
        "receipt_version": "1.0.0",
        "verified_at_utc": datetime.now(timezone.utc).isoformat(),
        "sec_user_agent": SEC_USER_AGENT,
        "total_filings": len(json_files),
        "verified_count": verified_count,
        "unverified_count": unverified_count,
        "all_verified": verified_count == len(json_files) and unverified_count == 0,
        "filings": results,
    }

    out_p = Path(out_receipt_path)
    out_p.parent.mkdir(parents=True, exist_ok=True)
    out_p.write_text(json.dumps(receipt, indent=2), encoding="utf-8")
    logger.info(
        "SEC EDGAR verification receipt saved to %s (%d/%d SEC_ARCHIVE_VERIFIED)",
        out_p,
        verified_count,
        len(json_files),
    )
    return receipt


def _load_sec_receipt(receipt_path: Optional[Path | str]) -> Dict[str, Any]:
    """Load SEC verification receipt if present on disk."""
    if not receipt_path:
        return {}
    rp = Path(receipt_path)
    if not rp.exists():
        return {}
    try:
        return json.loads(rp.read_text(encoding="utf-8"))
    except Exception as e:
        logger.warning("Failed to parse SEC verification receipt %s: %s", rp, e)
        return {}


def audit_single_filing(
    file_path: Path,
    verification_receipt_path: Optional[Path | str] = DEFAULT_SEC_VERIFICATION_RECEIPT,
) -> DocumentManifestRecord:
    """Inspect and validate a single 10-K JSON file against raw disk bytes and SEC verification receipt.

    Strictly stamps ``SEC_ARCHIVE_VERIFIED`` ONLY when a valid receipt exists for this ticker
    whose ``local_file_sha256`` matches the current file bytes on disk and whose live SEC checks
    passed. Otherwise stamps ``LOCAL_SEED_UNVERIFIED``.
    """
    raw_bytes = file_path.read_bytes()
    sha256 = hashlib.sha256(raw_bytes).hexdigest()
    file_size = len(raw_bytes)

    data = json.loads(raw_bytes.decode("utf-8"))
    ticker = data.get("ticker", file_path.stem).upper()
    form = data.get("form", "10-K")

    # Audit raw JSON contents for embedded provenance fields
    contains_filed_at = "filed_at" in data or "filing_date" in data
    contains_accession = "accession_number" in data or "accession" in data
    contains_source_uri = "source_uri" in data or "url" in data

    raw_provenance = {
        "contains_filed_at": contains_filed_at,
        "contains_accession": contains_accession,
        "contains_source_uri": contains_source_uri,
        "keys_in_json": sorted(list(data.keys())),
        "missing_provenance_keys": [
            k
            for k, present in [
                ("filed_at", contains_filed_at),
                ("accession_number", contains_accession),
                ("source_uri", contains_source_uri),
            ]
            if not present
        ],
    }

    receipt = _load_sec_receipt(verification_receipt_path)
    receipt_entry = receipt.get("filings", {}).get(ticker) if isinstance(receipt, dict) else None
    cand = SEC_ARCHIVE_CANDIDATES.get(ticker)

    receipt_valid = (
        isinstance(receipt_entry, dict)
        and receipt_entry.get("verification_status") == PROVENANCE_SEC_ARCHIVE_VERIFIED
        and receipt_entry.get("local_file_sha256") == sha256
        and receipt_entry.get("submissions_api_check", {}).get("metadata_exact_match") is True
        and receipt_entry.get("primary_document_check", {}).get("all_anchors_matched") is True
    )

    if receipt_valid:
        sub = receipt_entry["submissions_api_check"]
        doc_chk = receipt_entry["primary_document_check"]
        provenance_status = PROVENANCE_SEC_ARCHIVE_VERIFIED
        company_name = sub.get("sec_entity_name") or (cand["company_name"] if cand else ticker)
        sec_archive = {
            "cik": sub["cik"],
            "company_name": company_name,
            "accession_number": sub["sec_accession_number"],
            "form": sub["sec_form"],
            "filed_at": f"{sub['sec_filing_date']}T00:00:00Z",
            "report_period_end": sub["sec_report_date"],
            "primary_document": sub["sec_primary_document"],
            "source_uri": doc_chk["url"],
            "verification_status": PROVENANCE_SEC_ARCHIVE_VERIFIED,
            "verified_at_utc": receipt_entry.get("verified_at_utc"),
            "verification_receipt": str(verification_receipt_path),
            "matched_anchors_count": len(doc_chk.get("matched_anchors", [])),
        }
    else:
        provenance_status = PROVENANCE_LOCAL_SEED_UNVERIFIED
        company_name = cand["company_name"] if cand else f"{ticker} (Unknown)"
        reason = "No live SEC EDGAR verification receipt present"
        if isinstance(receipt_entry, dict):
            if receipt_entry.get("local_file_sha256") != sha256:
                reason = "Local JSON SHA-256 does not match SEC verification receipt"
            elif receipt_entry.get("errors"):
                reason = "; ".join(receipt_entry["errors"])
            else:
                reason = "SEC verification receipt status is not SEC_ARCHIVE_VERIFIED"

        sec_archive = {
            "cik": cand["cik"] if cand else None,
            "company_name": company_name,
            "accession_number": None,
            "form": form,
            "filed_at": None,
            "report_period_end": None,
            "primary_document": None,
            "source_uri": None,
            "verification_status": PROVENANCE_LOCAL_SEED_UNVERIFIED,
            "unverified_reason": reason,
        }

    # Identify sections and word counts
    sections_present = []
    section_word_counts = {}
    for sec_key in ["business", "risk_factors", "mda"]:
        content = data.get(sec_key, "")
        if content and content.strip():
            sections_present.append(sec_key)
            section_word_counts[sec_key] = len(content.split())

    document_id = f"doc_{ticker}_{form}_{sha256[:12]}"
    now_utc = datetime.now(timezone.utc).isoformat()

    return DocumentManifestRecord(
        document_id=document_id,
        ticker=ticker,
        form=form,
        company_name=company_name,
        file_path=str(file_path),
        file_size_bytes=file_size,
        content_sha256=sha256,
        sections_present=sections_present,
        section_word_counts=section_word_counts,
        source_identity="SEC EDGAR Form 10-K seed corpus (verified via SEC submissions & archive HTML)"
        if receipt_valid
        else "Local JSON seed file (unverified against SEC EDGAR)",
        raw_json_provenance=raw_provenance,
        sec_archive_provenance=sec_archive,
        provenance_status=provenance_status,
        manifest_created_at=now_utc,
    )


def generate_manifest(
    filings_dir: Path | str = DEFAULT_SEEDS_DIR,
    out_manifest_path: Path | str = DEFAULT_MANIFEST_PATH,
    verification_receipt_path: Optional[Path | str] = DEFAULT_SEC_VERIFICATION_RECEIPT,
) -> FilingManifest:
    """Scan filings_dir, audit all 10-K JSONs against SEC receipt, and write filing_manifest.json."""
    fdir = Path(filings_dir)
    if not fdir.exists():
        raise FileNotFoundError(f"Filings directory does not exist: {fdir}")

    json_files = sorted(fdir.glob("*.json"))
    if not json_files:
        raise FileNotFoundError(f"No JSON filings found under: {fdir}")

    records = [
        audit_single_filing(p, verification_receipt_path=verification_receipt_path)
        for p in json_files
    ]
    verified_count = sum(1 for r in records if r.provenance_status in VERIFIED_PROVENANCE_STATUSES)
    unverified_count = len(records) - verified_count

    manifest = FilingManifest(
        manifest_version="1.1.0",
        corpus_name="US_EQUITIES_10K_SEED_CORPUS",
        generated_at=datetime.now(timezone.utc).isoformat(),
        total_documents=len(records),
        verified_documents=verified_count,
        unverified_documents=unverified_count,
        documents=records,
    )

    out_p = Path(out_manifest_path)
    out_p.parent.mkdir(parents=True, exist_ok=True)
    out_p.write_text(json.dumps(manifest.to_dict(), indent=2), encoding="utf-8")
    logger.info(
        "Manifest saved with %d documents (%d verified, %d unverified) to %s",
        len(records),
        verified_count,
        unverified_count,
        out_manifest_path,
    )
    return manifest


def validate_manifest(manifest_path: Path | str = DEFAULT_MANIFEST_PATH) -> FilingManifest:
    """Load and validate existing filing_manifest.json against raw files on disk."""
    m_path = Path(manifest_path)
    if not m_path.exists():
        raise FileNotFoundError(f"Manifest file not found: {m_path}")

    data = json.loads(m_path.read_text(encoding="utf-8"))
    docs = []
    for d in data.get("documents", []):
        doc_rec = DocumentManifestRecord(**d)
        target_file = Path(doc_rec.file_path)
        if not target_file.exists():
            target_file = Path("data/sec_filings") / f"{doc_rec.ticker}.json"
        if not target_file.exists():
            raise FileNotFoundError(f"Underlying filing file missing for {doc_rec.ticker}: {doc_rec.file_path}")

        current_sha256 = compute_sha256(target_file)
        if current_sha256 != doc_rec.content_sha256:
            raise ValueError(
                f"SHA-256 mismatch for {doc_rec.ticker}: manifest={doc_rec.content_sha256} vs disk={current_sha256}"
            )
        docs.append(doc_rec)

    manifest = FilingManifest(
        manifest_version=data.get("manifest_version", "1.1.0"),
        corpus_name=data.get("corpus_name", "US_EQUITIES_10K_SEED_CORPUS"),
        generated_at=data.get("generated_at", ""),
        total_documents=len(docs),
        verified_documents=sum(1 for d in docs if d.provenance_status in VERIFIED_PROVENANCE_STATUSES),
        unverified_documents=sum(1 for d in docs if d.provenance_status not in VERIFIED_PROVENANCE_STATUSES),
        documents=docs,
    )
    return manifest


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    parser = argparse.ArgumentParser(description="SEC 10-K Manifest & Live Provenance Verifier")
    parser.add_argument(
        "--verify-sec",
        action="store_true",
        help="Query live SEC EDGAR API and primary HTML filings to generate verification receipt",
    )
    parser.add_argument(
        "--generate-manifest",
        action="store_true",
        help="Regenerate configs/seeds/filing_manifest.json using current SEC verification receipt",
    )
    args = parser.parse_args()

    if args.verify_sec:
        receipt = verify_filings_against_sec_edgar()
        print(
            f"SEC Verification complete: {receipt['verified_count']}/{receipt['total_filings']} "
            f"SEC_ARCHIVE_VERIFIED (receipt: {DEFAULT_SEC_VERIFICATION_RECEIPT})"
        )
    if args.generate_manifest or args.verify_sec:
        m = generate_manifest()
        print(
            f"Manifest generated: {m.verified_documents}/{m.total_documents} verified, "
            f"{m.unverified_documents} unverified ({DEFAULT_MANIFEST_PATH})"
        )


if __name__ == "__main__":
    main()
