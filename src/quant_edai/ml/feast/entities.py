"""Feast Entity Definitions for US Equities Market Intelligence."""

from feast import Entity

# Primary Entity: Ticker Symbol (e.g. AAPL, MSFT, NVDA)
ticker_symbol = Entity(
    name="ticker_symbol",
    join_keys=["ticker_symbol"],
    description="Stock ticker symbol for US Equities (e.g. AAPL, NVDA, MSFT)",
)

# Stack A RAG Entity: Document Chunk ID (e.g. AAPL_10-K_business_00_000)
chunk_id = Entity(
    name="chunk_id",
    join_keys=["chunk_id"],
    description="Unique deterministic identifier for hierarchical SEC 10-K document chunk",
)
