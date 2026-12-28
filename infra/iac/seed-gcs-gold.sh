#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — Production-Grade GCS Lakehouse Gold Seeder (make iac-seed-gcs)
# ==============================================================================
# Resolves, validates, and uploads Gold Parquet artifacts to GCS Lakehouse:
#   1. Discovery order:
#      a) Explicit IAC_GOLD_PARQUET=<path>
#      b) Persistent data/lakehouse/gold/feat_ticker_technical_indicators.parquet
#      c) Fallback search in data/ and ${OUT_DIR:-/tmp/lakehouse_source}
#   2. Optional auto-bootstrap:
#      AUTO_BUILD_DATA=1 automatically runs `make lakehouse-offline` when missing
#      and persists the generated Gold Parquet into data/lakehouse/gold/.
#   3. Pre-upload Parquet Quality Gate:
#      Verifies readable Parquet, row_count > 0, required serving columns,
#      key tickers (AAPL, NVDA, MSFT), and prints SHA-256 checksum.
#   4. Uploads ticker features + RAG Gold chunks + snapshot metadata to GCS.
#
# Flags:
#   --validate-only : Run discovery & Parquet quality gate without uploading to GCS
# ==============================================================================

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TF_PROD="${REPO_ROOT}/infra/terraform/environments/prod"
PERSISTENT_GOLD="${REPO_ROOT}/data/lakehouse/gold/feat_ticker_technical_indicators.parquet"
RAG_CHUNKS="${REPO_ROOT}/data/lakehouse/gold/feat_document_chunks.parquet"
RAG_META="${REPO_ROOT}/data/lakehouse/gold/gold_snapshot_metadata.json"
OUT_DIR_DEFAULT="${OUT_DIR:-/tmp/lakehouse_source}"

VALIDATE_ONLY=0
if [[ "${1:-}" == "--validate-only" ]]; then
  VALIDATE_ONLY=1
fi

PYTHON_BIN="${REPO_ROOT}/.venv/bin/python"
if [[ ! -x "${PYTHON_BIN}" ]]; then
  PYTHON_BIN="python3"
fi

resolve_gold_parquet() {
  local explicit="${IAC_GOLD_PARQUET:-}"
  if [[ -n "${explicit}" ]]; then
    echo "${explicit}"
    return 0
  fi
  if [[ -f "${PERSISTENT_GOLD}" ]]; then
    echo "${PERSISTENT_GOLD}"
    return 0
  fi
  local found
  found="$(find "${REPO_ROOT}/data" "${OUT_DIR_DEFAULT}" -name "feat_ticker_technical_indicators.parquet" 2>/dev/null | head -n 1 || true)"
  echo "${found}"
}

echo "==> [1/3] Resolving Gold Parquet technical indicators..."
SRC="$(resolve_gold_parquet)"

if [[ -z "${SRC}" || ! -f "${SRC}" ]]; then
  if [[ "${AUTO_BUILD_DATA:-0}" == "1" ]]; then
    echo "    Gold Parquet not found locally. AUTO_BUILD_DATA=1 -> running 'make lakehouse-offline'..."
    (cd "${REPO_ROOT}" && make lakehouse-offline)
    SRC="$(resolve_gold_parquet)"
    if [[ -n "${SRC}" && -f "${SRC}" && "${SRC}" != "${PERSISTENT_GOLD}" ]]; then
      mkdir -p "$(dirname "${PERSISTENT_GOLD}")"
      cp "${SRC}" "${PERSISTENT_GOLD}"
      SRC="${PERSISTENT_GOLD}"
      echo "    Persisted Gold Parquet -> ${PERSISTENT_GOLD}"
    fi
  else
    echo "[ERROR] Gold Parquet not found (checked IAC_GOLD_PARQUET, data/lakehouse/gold/, and ${OUT_DIR_DEFAULT})." >&2
    echo "        Fix options:" >&2
    echo "          1. Auto-build & seed : AUTO_BUILD_DATA=1 make iac-seed-gcs" >&2
    echo "          2. Build manually    : make lakehouse-offline" >&2
    echo "          3. Explicit file     : IAC_GOLD_PARQUET=<path/to/feat_ticker_technical_indicators.parquet> make iac-seed-gcs" >&2
    exit 1
  fi
fi

if [[ -z "${SRC}" || ! -f "${SRC}" ]]; then
  echo "[ERROR] Gold Parquet still missing after auto-build: ${SRC:-<empty>}" >&2
  exit 1
fi
echo "    Resolved source: ${SRC}"

echo "==> [2/3] Validating Parquet integrity, schema, row count & SHA-256..."
"${PYTHON_BIN}" - "${SRC}" "${RAG_CHUNKS}" <<'PY'
import hashlib, sys
from pathlib import Path
import pyarrow.parquet as pq

feat_path = Path(sys.argv[1])
rag_path = Path(sys.argv[2])

required_cols = {
    "ticker_symbol",
    "close_price",
    "sma_20",
    "sma_50",
    "rsi_14d",
    "macd_12_26",
    "rolling_volatility_30d",
}
required_tickers = {"AAPL", "NVDA", "MSFT"}

table = pq.read_table(feat_path)
rows = table.num_rows
cols = set(table.column_names)
missing_cols = sorted(required_cols - cols)
if rows <= 0:
    raise SystemExit(f"[ERROR] Feature Parquet is empty (0 rows): {feat_path}")
if missing_cols:
    raise SystemExit(f"[ERROR] Feature Parquet missing required columns {missing_cols}: {feat_path}")

tickers = set(table.column("ticker_symbol").to_pylist())
missing_tickers = sorted(required_tickers - tickers)
if missing_tickers:
    raise SystemExit(f"[ERROR] Feature Parquet missing key tickers {missing_tickers}: {feat_path}")

sha = hashlib.sha256(feat_path.read_bytes()).hexdigest()[:16]
print(f"    [OK] Features Parquet: rows={rows}, tickers={len(tickers)}, cols={len(cols)}, sha256={sha}...")

if rag_path.exists():
    rag_tbl = pq.read_table(rag_path)
    if rag_tbl.num_rows <= 0:
        raise SystemExit(f"[ERROR] RAG Gold chunks Parquet is empty: {rag_path}")
    rag_sha = hashlib.sha256(rag_path.read_bytes()).hexdigest()[:16]
    print(f"    [OK] RAG Chunks Parquet: rows={rag_tbl.num_rows}, cols={len(rag_tbl.column_names)}, sha256={rag_sha}...")
else:
    print(f"    [WARN] RAG Chunks Parquet not found at {rag_path} (skipping RAG upload).")
PY

if [[ "${VALIDATE_ONLY}" -eq 1 ]]; then
  echo "[OK] --validate-only PASSED (skipped GCS upload)."
  exit 0
fi

echo "==> [3/3] Uploading validated Gold Parquet artifacts to GCS Lakehouse bucket..."
BUCKET="$(terraform -chdir="${TF_PROD}" output -raw lakehouse_bucket)"
if [[ -z "${BUCKET}" || "${BUCKET}" == "null" ]]; then
  echo "[ERROR] Cannot resolve Terraform output 'lakehouse_bucket'. Run 'make iac-apply' first." >&2
  exit 1
fi

echo "    Target: gs://${BUCKET}/gold_features/feat_ticker_technical_indicators.parquet"
gcloud storage cp "${SRC}" "gs://${BUCKET}/gold_features/feat_ticker_technical_indicators.parquet"

if [[ -f "${RAG_CHUNKS}" ]]; then
  echo "    Target: gs://${BUCKET}/gold/feat_document_chunks.parquet"
  gcloud storage cp "${RAG_CHUNKS}" "gs://${BUCKET}/gold/feat_document_chunks.parquet"
fi

if [[ -f "${RAG_META}" ]]; then
  echo "    Target: gs://${BUCKET}/gold/gold_snapshot_metadata.json"
  gcloud storage cp "${RAG_META}" "gs://${BUCKET}/gold/gold_snapshot_metadata.json"
fi

echo "[OK] GCS Lakehouse Gold seed completed cleanly."
