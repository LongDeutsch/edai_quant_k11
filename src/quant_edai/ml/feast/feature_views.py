"""Feast Feature View Definitions for US Equities Market Intelligence."""

from datetime import timedelta
import os
from pathlib import Path

from feast import FeatureView, Field, FileSource, PushSource
from feast.types import Array, Float32, Float64, Int32, Int64, String

from quant_edai.ml.feast.entities import chunk_id, ticker_symbol

# Locate source Parquet file produced by DP3
DEFAULT_PARQUET_PATH = os.path.join(
    os.getenv("OUT_DIR", "/tmp/lakehouse_source"),
    "gold_features",
    "feat_ticker_technical_indicators.parquet",
)
if not os.path.exists(DEFAULT_PARQUET_PATH):
    # Fallback to local evidence or root path
    fallback = "evidence/phase3/feat_ticker_technical_indicators.parquet"
    if os.path.exists(fallback):
        DEFAULT_PARQUET_PATH = os.path.abspath(fallback)

source_technical_indicators = FileSource(
    name="src_ticker_technical_indicators",
    path=DEFAULT_PARQUET_PATH,
    timestamp_field="event_timestamp",
    created_timestamp_column="created",
)

# FeatureView: Technical Indicators (MVP Core features strictly matching Gold DDL)
fv_ticker_technical_indicators = FeatureView(
    name="fv_ticker_technical_indicators",
    entities=[ticker_symbol],
    ttl=timedelta(days=365),
    schema=[
        Field(name="close_price", dtype=Float64, description="Closing price"),
        Field(name="volume", dtype=Float64, description="Trading volume"),
        Field(name="sma_20", dtype=Float64, description="20-day Simple Moving Average"),
        Field(name="sma_50", dtype=Float64, description="50-day Simple Moving Average"),
        Field(name="sma_ratio_20_50", dtype=Float64, description="Ratio of 20 SMA to 50 SMA"),
        Field(name="rsi_14d", dtype=Float64, description="14-day Relative Strength Index"),
        Field(name="macd_12_26", dtype=Float64, description="MACD line (12 EMA - 26 EMA)"),
        Field(name="macd_signal_9", dtype=Float64, description="MACD 9-day Signal line"),
        Field(name="macd_histogram", dtype=Float64, description="MACD histogram"),
        Field(name="rolling_volatility_30d", dtype=Float64, description="30-day realized volatility"),
        Field(name="intraday_return_1d", dtype=Float64, description="Close-to-close daily return"),
        Field(name="rolling_vwap_5m", dtype=Float64, description="5-minute sliding window VWAP (streaming)"),
        Field(name="rolling_volatility_5m", dtype=Float64, description="5-minute sliding window volatility (streaming)"),
        Field(name="intraday_vwap_spread", dtype=Float64, description="Intraday spread between close price and 5m rolling VWAP"),
    ],
    online=True,
    source=source_technical_indicators,
    tags={"team": "quant_research", "layer": "gold", "tier": "mvp_core"},
)

# Streaming 5m Sliding Features PushSource (Kafka market.features.5m -> Feast Online + Offline)
DEFAULT_STREAM_FEATURES_PATH = os.path.join(
    os.getenv("OUT_DIR", "/tmp/lakehouse_source"),
    "gold_features",
    "feat_streaming_features_5m.parquet",
)
source_streaming_features_batch = FileSource(
    name="src_streaming_features_5m_batch",
    path=DEFAULT_STREAM_FEATURES_PATH,
    timestamp_field="event_timestamp",
    created_timestamp_column="created",
)
push_source_streaming_features = PushSource(
    name="push_market_features_5m",
    batch_source=source_streaming_features_batch,
)
fv_streaming_market_features_5m = FeatureView(
    name="fv_streaming_market_features_5m",
    entities=[ticker_symbol],
    ttl=timedelta(days=7),
    schema=[
        Field(name="close_price", dtype=Float64, description="Latest trade price in 5m sliding window"),
        Field(name="rolling_vwap_5m", dtype=Float64, description="5-minute sliding window VWAP"),
        Field(name="rolling_volatility_5m", dtype=Float64, description="5-minute sliding window price volatility"),
        Field(name="intraday_vwap_spread", dtype=Float64, description="Relative spread vs 5m rolling VWAP"),
        Field(name="rolling_volume_5m", dtype=Int64, description="Cumulative 5-minute share volume"),
        Field(name="rolling_trade_count_5m", dtype=Int64, description="Cumulative 5-minute trade count"),
    ],
    online=True,
    source=push_source_streaming_features,
    tags={"team": "quant_research", "layer": "gold", "tier": "streaming_realtime"},
)


# Stack A RAG: Offline Source for Gold Document Chunks (Iceberg Export Snapshot)
DEFAULT_RAG_GOLD_PATH = os.path.join(
    "data", "lakehouse", "gold", "feat_document_chunks.parquet"
)
if os.path.exists(DEFAULT_RAG_GOLD_PATH):
    DEFAULT_RAG_GOLD_PATH = os.path.abspath(DEFAULT_RAG_GOLD_PATH)
else:
    # Fallback to lakehouse_source if data/lakehouse is not present
    fallback_rag = os.path.join(
        os.getenv("OUT_DIR", "/tmp/lakehouse_source"),
        "gold",
        "feat_document_chunks.parquet",
    )
    if os.path.exists(fallback_rag):
        DEFAULT_RAG_GOLD_PATH = os.path.abspath(fallback_rag)
    else:
        DEFAULT_RAG_GOLD_PATH = os.path.abspath(DEFAULT_RAG_GOLD_PATH)

source_document_chunks = FileSource(
    name="src_document_chunks",
    path=DEFAULT_RAG_GOLD_PATH,
    timestamp_field="event_timestamp",
    created_timestamp_column="created",
)

# Stack A RAG FeatureView: Document Chunks and Dense Embeddings (384d BGE-small)
fv_document_chunks = FeatureView(
    name="fv_document_chunks",
    entities=[chunk_id],
    ttl=timedelta(days=365 * 5),
    schema=[
        Field(name="document_id", dtype=String, description="Unique filing document identifier"),
        Field(name="ticker_symbol", dtype=String, description="Stock ticker symbol"),
        Field(name="form_type", dtype=String, description="SEC form type"),
        Field(name="section_key", dtype=String, description="Normalized section key"),
        Field(name="section_title", dtype=String, description="Full section title"),
        Field(name="subsection_index", dtype=Int32, description="Subsection index within section"),
        Field(name="subsection_title", dtype=String, description="Subsection heading title"),
        Field(name="chunk_index", dtype=Int32, description="Chunk index within subsection"),
        Field(name="chunk_text", dtype=String, description="Body text of the document chunk"),
        Field(name="embedding_input", dtype=String, description="Full text embedded into vector model"),
        Field(name="embedding", dtype=Array(Float32), description="384-dimensional dense semantic embedding vector"),
        Field(name="embedding_model", dtype=String, description="Dense embedding model identifier"),
        Field(name="embedding_dim", dtype=Int32, description="Embedding dimension"),
        Field(name="chunker_version", dtype=String, description="Hierarchical chunker version"),
        Field(name="content_sha256", dtype=String, description="SHA-256 hash of chunk content"),
        Field(name="word_count", dtype=Int32, description="Word count of chunk body text"),
        Field(name="provenance_status", dtype=String, description="SEC provenance status"),
    ],
    online=True,
    source=source_document_chunks,
    tags={"team": "rag_research", "layer": "gold", "tier": "corpus_index"},
)
