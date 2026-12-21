"""Iceberg Catalog Synchronization for SEC 10-K RAG Lakehouse.

Satisfies Stack A Phase A2 Integration & Hardening:
- Connects to Iceberg REST Catalog via PySpark.
- Creates lakehouse namespaces: bronze, silver, gold.
- Creates DDL tables matching sql/iceberg/*.sql (Iceberg v2, bucketed partitioning).
- Performs explicit schema casting:
  - Bronze: filed_at -> TIMESTAMP, ingestion_timestamp -> TIMESTAMP
  - Silver: filed_at -> TIMESTAMP, processed_timestamp -> TIMESTAMP, counts -> INT
  - Gold: event_timestamp -> TIMESTAMP, created -> TIMESTAMP, embedding -> ARRAY<FLOAT>
- Enforces Document/Filing-Scoped Idempotent Upsert:
  - DELETE WHERE document_id/filing_id IN (incoming IDs)
  - INSERT INTO table SELECT incoming records
  - Guarantees: no wiping of unrelated filings, no stale chunks on re-chunking, no duplicate chunks on retry.
- Returns verified snapshot IDs, operations, and row counts.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

logger = logging.getLogger("RAGIcebergSync")


def ensure_iceberg_tables(spark: Any) -> None:
    """Ensure Bronze, Silver, and Gold databases and tables exist in Iceberg REST Catalog."""
    spark.sql("CREATE DATABASE IF NOT EXISTS lakehouse.bronze")
    spark.sql("CREATE DATABASE IF NOT EXISTS lakehouse.silver")
    spark.sql("CREATE DATABASE IF NOT EXISTS lakehouse.gold")

    spark.sql("""
    CREATE TABLE IF NOT EXISTS lakehouse.bronze.raw_sec_filing_sections (
        filing_id STRING,
        ticker_symbol STRING,
        form_type STRING,
        section_key STRING,
        section_title STRING,
        section_text STRING,
        content_sha256 STRING,
        source_file STRING,
        source_uri STRING,
        filed_at TIMESTAMP,
        ingestion_timestamp TIMESTAMP,
        provenance_status STRING
    )
    USING iceberg
    PARTITIONED BY (form_type, bucket(16, ticker_symbol))
    TBLPROPERTIES (
        "format-version" = "2",
        "write.parquet.compression-codec" = "zstd"
    )
    """)

    spark.sql("""
    CREATE TABLE IF NOT EXISTS lakehouse.silver.stg_filing_sections (
        section_id STRING,
        document_id STRING,
        ticker_symbol STRING,
        form_type STRING,
        section_key STRING,
        section_title STRING,
        subsection_count INT,
        word_count INT,
        char_count INT,
        cleaned_text STRING,
        content_sha256 STRING,
        filed_at TIMESTAMP,
        provenance_status STRING,
        processed_timestamp TIMESTAMP
    )
    USING iceberg
    PARTITIONED BY (form_type, bucket(16, ticker_symbol))
    TBLPROPERTIES (
        "format-version" = "2",
        "write.parquet.compression-codec" = "zstd"
    )
    """)

    spark.sql("""
    CREATE TABLE IF NOT EXISTS lakehouse.gold.feat_document_chunks (
        chunk_id STRING,
        document_id STRING,
        ticker_symbol STRING,
        form_type STRING,
        section_key STRING,
        section_title STRING,
        subsection_index INT,
        subsection_title STRING,
        chunk_index INT,
        chunk_text STRING,
        embedding_input STRING,
        embedding ARRAY<FLOAT>,
        embedding_model STRING,
        embedding_dim INT,
        chunker_version STRING,
        content_sha256 STRING,
        word_count INT,
        event_timestamp TIMESTAMP,
        created TIMESTAMP,
        provenance_status STRING
    )
    USING iceberg
    PARTITIONED BY (form_type, bucket(16, ticker_symbol))
    TBLPROPERTIES (
        "format-version" = "2",
        "write.parquet.compression-codec" = "zstd"
    )
    """)


def sync_bronze_layer(spark: Any, source: Union[str, Path, Any]) -> int:
    """Synchronize Bronze section records to Iceberg via scoped upsert."""
    from pyspark.sql.functions import col, to_timestamp

    ensure_iceberg_tables(spark)

    if isinstance(source, (str, Path)):
        df_raw = spark.read.parquet(str(source))
    else:
        df_raw = source

    df_b = df_raw.select(
        col("filing_id"),
        col("ticker_symbol"),
        col("form_type"),
        col("section_key"),
        col("section_title"),
        col("section_text"),
        col("content_sha256"),
        col("source_file"),
        col("source_uri"),
        to_timestamp(col("filed_at")).alias("filed_at"),
        to_timestamp(col("ingestion_timestamp")).alias("ingestion_timestamp"),
        col("provenance_status"),
    )
    df_b.createOrReplaceTempView("tmp_bronze_sync")

    # Content-idempotent guard: skip DELETE+INSERT if incoming (filing_id, section_key, content_sha256)
    # matches active Bronze Iceberg rows, avoiding spurious snapshot churn on unchanged reruns.
    existing_b = spark.sql("""
    SELECT filing_id, section_key, content_sha256
    FROM lakehouse.bronze.raw_sec_filing_sections
    WHERE filing_id IN (SELECT DISTINCT filing_id FROM tmp_bronze_sync)
    """).collect()
    incoming_b = spark.sql("""
    SELECT filing_id, section_key, content_sha256
    FROM tmp_bronze_sync
    """).collect()
    existing_b_sig = {(r["filing_id"], r["section_key"], r["content_sha256"]) for r in existing_b}
    incoming_b_sig = {(r["filing_id"], r["section_key"], r["content_sha256"]) for r in incoming_b}
    if existing_b_sig and existing_b_sig == incoming_b_sig:
        logger.info(
            "Bronze Iceberg table already contains identical %d sections (SHA-256 matched); skipping no-op snapshot write.",
            len(incoming_b_sig),
        )
        return spark.table("lakehouse.bronze.raw_sec_filing_sections").count()

    # Scoped idempotent upsert: delete incoming filing_ids, then insert
    spark.sql("""
    DELETE FROM lakehouse.bronze.raw_sec_filing_sections
    WHERE filing_id IN (SELECT DISTINCT filing_id FROM tmp_bronze_sync)
    """)
    spark.sql("INSERT INTO lakehouse.bronze.raw_sec_filing_sections SELECT * FROM tmp_bronze_sync")
    return spark.table("lakehouse.bronze.raw_sec_filing_sections").count()


def sync_silver_layer(spark: Any, source: Union[str, Path, Any]) -> int:
    """Synchronize Silver cleaned sections to Iceberg via scoped upsert."""
    from pyspark.sql.functions import col, to_timestamp

    ensure_iceberg_tables(spark)

    if isinstance(source, (str, Path)):
        df_raw = spark.read.parquet(str(source))
    else:
        df_raw = source

    df_s = df_raw.select(
        col("section_id"),
        col("document_id"),
        col("ticker_symbol"),
        col("form_type"),
        col("section_key"),
        col("section_title"),
        col("subsection_count").cast("int").alias("subsection_count"),
        col("word_count").cast("int").alias("word_count"),
        col("char_count").cast("int").alias("char_count"),
        col("cleaned_text"),
        col("content_sha256"),
        to_timestamp(col("filed_at")).alias("filed_at"),
        col("provenance_status"),
        to_timestamp(col("processed_timestamp")).alias("processed_timestamp"),
    )
    df_s.createOrReplaceTempView("tmp_silver_sync")

    # Content-idempotent guard: skip DELETE+INSERT if incoming (document_id, section_id, content_sha256)
    # matches active Silver Iceberg rows, avoiding spurious snapshot churn on unchanged reruns.
    existing_s = spark.sql("""
    SELECT document_id, section_id, content_sha256
    FROM lakehouse.silver.stg_filing_sections
    WHERE document_id IN (SELECT DISTINCT document_id FROM tmp_silver_sync)
    """).collect()
    incoming_s = spark.sql("""
    SELECT document_id, section_id, content_sha256
    FROM tmp_silver_sync
    """).collect()
    existing_s_sig = {(r["document_id"], r["section_id"], r["content_sha256"]) for r in existing_s}
    incoming_s_sig = {(r["document_id"], r["section_id"], r["content_sha256"]) for r in incoming_s}
    if existing_s_sig and existing_s_sig == incoming_s_sig:
        logger.info(
            "Silver Iceberg table already contains identical %d sections (SHA-256 matched); skipping no-op snapshot write.",
            len(incoming_s_sig),
        )
        return spark.table("lakehouse.silver.stg_filing_sections").count()

    # Scoped idempotent upsert: delete incoming document_ids, then insert
    spark.sql("""
    DELETE FROM lakehouse.silver.stg_filing_sections
    WHERE document_id IN (SELECT DISTINCT document_id FROM tmp_silver_sync)
    """)
    spark.sql("INSERT INTO lakehouse.silver.stg_filing_sections SELECT * FROM tmp_silver_sync")
    return spark.table("lakehouse.silver.stg_filing_sections").count()


def sync_gold_layer(spark: Any, source: Union[str, Path, Any]) -> int:
    """Synchronize Gold chunks and BGE embeddings to Iceberg via scoped upsert."""
    from pyspark.sql.functions import col, to_timestamp

    ensure_iceberg_tables(spark)

    if isinstance(source, (str, Path)):
        df_raw = spark.read.parquet(str(source))
    else:
        df_raw = source

    df_g = df_raw.select(
        col("chunk_id"),
        col("document_id"),
        col("ticker_symbol"),
        col("form_type"),
        col("section_key"),
        col("section_title"),
        col("subsection_index").cast("int").alias("subsection_index"),
        col("subsection_title"),
        col("chunk_index").cast("int").alias("chunk_index"),
        col("chunk_text"),
        col("embedding_input"),
        col("embedding").cast("array<float>").alias("embedding"),
        col("embedding_model"),
        col("embedding_dim").cast("int").alias("embedding_dim"),
        col("chunker_version"),
        col("content_sha256"),
        col("word_count").cast("int").alias("word_count"),
        to_timestamp(col("event_timestamp")).alias("event_timestamp"),
        to_timestamp(col("created")).alias("created"),
        col("provenance_status"),
    )
    df_g.createOrReplaceTempView("tmp_gold_sync")

    # Content-idempotent guard: skip DELETE+INSERT if incoming (document_id, chunk_id, content_sha256)
    # set is 100% identical to the active Iceberg table, preventing redundant snapshot churn on reruns.
    existing_rows = spark.sql("""
    SELECT document_id, chunk_id, content_sha256
    FROM lakehouse.gold.feat_document_chunks
    WHERE document_id IN (SELECT DISTINCT document_id FROM tmp_gold_sync)
    """).collect()
    incoming_rows = spark.sql("""
    SELECT document_id, chunk_id, content_sha256
    FROM tmp_gold_sync
    """).collect()

    existing_sig = {(r["document_id"], r["chunk_id"], r["content_sha256"]) for r in existing_rows}
    incoming_sig = {(r["document_id"], r["chunk_id"], r["content_sha256"]) for r in incoming_rows}
    if existing_sig and existing_sig == incoming_sig:
        logger.info(
            "Gold Iceberg table already contains identical %d chunks (SHA-256 matched); skipping no-op snapshot write.",
            len(incoming_sig),
        )
        return spark.table("lakehouse.gold.feat_document_chunks").count()

    # Scoped idempotent upsert: delete incoming document_ids, then insert
    spark.sql("""
    DELETE FROM lakehouse.gold.feat_document_chunks
    WHERE document_id IN (SELECT DISTINCT document_id FROM tmp_gold_sync)
    """)
    spark.sql("INSERT INTO lakehouse.gold.feat_document_chunks SELECT * FROM tmp_gold_sync")
    return spark.table("lakehouse.gold.feat_document_chunks").count()


def get_latest_snapshot(spark: Any, tbl_name: str) -> Dict[str, Any]:
    """Retrieve latest Iceberg snapshot metadata for an audited table."""
    try:
        rows = spark.sql(
            f"SELECT snapshot_id, committed_at, operation, summary FROM {tbl_name}.snapshots ORDER BY committed_at DESC LIMIT 1"
        ).collect()
        if not rows:
            return {}
        r = rows[0]
        summary = r["summary"] or {}
        return {
            "snapshot_id": str(r["snapshot_id"]),
            "committed_at": str(r["committed_at"]),
            "operation": str(r["operation"]),
            "added_records": int(summary.get("added-records", 0)),
            "deleted_records": int(summary.get("deleted-records", 0)),
            "total_records": int(summary.get("total-records", 0)),
        }
    except Exception as e:
        logger.warning("Could not read snapshot for %s: %s", tbl_name, e)
        return {}


def get_iceberg_table_stats(spark: Any) -> Dict[str, Any]:
    """Inspect current row counts and snapshots across all RAG Iceberg tables."""
    return {
        "bronze": {
            "table": "lakehouse.bronze.raw_sec_filing_sections",
            "row_count": spark.table("lakehouse.bronze.raw_sec_filing_sections").count(),
            "latest_snapshot": get_latest_snapshot(spark, "lakehouse.bronze.raw_sec_filing_sections"),
        },
        "silver": {
            "table": "lakehouse.silver.stg_filing_sections",
            "row_count": spark.table("lakehouse.silver.stg_filing_sections").count(),
            "latest_snapshot": get_latest_snapshot(spark, "lakehouse.silver.stg_filing_sections"),
        },
        "gold": {
            "table": "lakehouse.gold.feat_document_chunks",
            "row_count": spark.table("lakehouse.gold.feat_document_chunks").count(),
            "latest_snapshot": get_latest_snapshot(spark, "lakehouse.gold.feat_document_chunks"),
        },
    }


def sync_rag_to_iceberg(
    source_dir: str = "/tmp/lakehouse_source",
    app_name: str = "quant_edai_rag_iceberg_sync",
) -> Dict[str, Any]:
    """Sync Bronze, Silver, and Gold RAG parquet artifacts to Apache Iceberg tables with scoped upsert."""
    from quant_edai.processing.spark.spark_session import get_spark_session

    src = Path(source_dir)
    bronze_path = src / "bronze" / "raw_sec_filing_sections.parquet"
    silver_path = src / "silver" / "stg_filing_sections.parquet"
    gold_path = src / "gold" / "feat_document_chunks.parquet"

    for p in [bronze_path, silver_path, gold_path]:
        if not p.exists():
            raise FileNotFoundError(f"Missing required lakehouse artifact: {p}")

    spark = get_spark_session(
        app_name=app_name,
        enable_rest_catalog=True,
        enable_s3a=True,
    )

    try:
        ensure_iceberg_tables(spark)
        count_b = sync_bronze_layer(spark, bronze_path)
        count_s = sync_silver_layer(spark, silver_path)
        count_g = sync_gold_layer(spark, gold_path)
        stats = get_iceberg_table_stats(spark)

        return {
            "status": "SUCCESS",
            "idempotency_strategy": "DOCUMENT_SCOPED_UPSERT",
            "bronze": stats["bronze"],
            "silver": stats["silver"],
            "gold": stats["gold"],
        }
    finally:
        spark.stop()


if __name__ == "__main__":
    import json
    result = sync_rag_to_iceberg()
    print(json.dumps(result, indent=2))
