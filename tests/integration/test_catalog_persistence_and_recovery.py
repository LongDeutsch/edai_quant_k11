"""
Stack A/B Handoff — Iceberg Catalog Persistence, Recovery & Credential Revocation Tests.

Validates:
1. Durable Iceberg REST Catalog backend (JdbcCatalog on quant_postgres + MinIO s3://lakehouse/)
   preserving all historical snapshots and exact published snapshot identity (5192720081250031668).
2. Repeated Iceberg REST restarts (2x) with zero manual sync -> Retrieval Service readiness
   remains snapshot_consistent=True with identical snapshot IDs.
3. Iceberg REST Catalog outage -> fail-closed (snapshot_consistent=False, live_id=None) ->
   automatic recovery on restart without manual sync.
4. Redis Feast persistence across container restart (AOF + RDB on redis_data volume) ->
   all 733 RAG chunks + 16 quant tickers survive without manual re-materialization.
5. Qdrant active alias (financial_filings_en_active -> financial_filings_en_v1, 733 points)
   consistency and idempotent compose startup.
6. Revocation/rotation of previously exposed query-string ADMIN_UI_API_KEY and zero-leak audit.
7. Emits live empirical evidence to evidence/stack_b/catalog_persistence_and_recovery.json.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import time
from typing import Any, Dict
import urllib.error
import urllib.request

import dotenv
from fastapi.testclient import TestClient
import pytest
import redis

from quant_edai.rag.index_lifecycle import IndexLifecycleManager
from quant_edai.rag.qdrant_sync import (
    QdrantDocumentStoreManager,
    get_iceberg_current_snapshot,
)
from quant_edai.rag.retrieval_service import app as retrieval_app

dotenv.load_dotenv(override=True)

EXPECTED_ACTIVE_SNAPSHOT_ID = "5192720081250031668"
EXPECTED_MIN_SNAPSHOTS = 17
REVOKED_OLD_ADMIN_KEY = "adm_02a6ecbe4e2598dac3e778d92ec7bafa"  # gitleaks:allow

def wait_for_iceberg_ready(timeout_s: float = 30.0) -> float:
    """Wait until Iceberg REST Catalog responds HTTP 200 on /v1/config; return elapsed seconds."""
    t0 = time.perf_counter()
    deadline = t0 + timeout_s
    while time.perf_counter() < deadline:
        try:
            with urllib.request.urlopen("http://localhost:8181/v1/config", timeout=2) as resp:
                if resp.status == 200:
                    return round(time.perf_counter() - t0, 2)
        except Exception:
            pass
        time.sleep(0.5)
    raise TimeoutError(f"Iceberg REST Catalog did not become ready within {timeout_s}s")


def wait_for_redis_ready(timeout_s: float = 20.0) -> float:
    """Wait until Redis accepts PING; return elapsed seconds."""
    t0 = time.perf_counter()
    deadline = t0 + timeout_s
    while time.perf_counter() < deadline:
        try:
            r = redis.Redis(host="localhost", port=6379, db=0, socket_timeout=2.0)
            if r.ping():
                return round(time.perf_counter() - t0, 2)
        except Exception:
            pass
        time.sleep(0.3)
    raise TimeoutError(f"Redis did not become ready within {timeout_s}s")


def fetch_iceberg_table_metadata() -> Dict[str, Any]:
    with urllib.request.urlopen(
        "http://localhost:8181/v1/namespaces/gold/tables/feat_document_chunks",
        timeout=10,
    ) as resp:
        return json.loads(resp.read().decode("utf-8"))


# ------------------------------------------------------------------------------
# Test 1: Durable JDBC Backend & Full Snapshot Preservation
# ------------------------------------------------------------------------------

def test_iceberg_durable_jdbc_backend_and_snapshot_preservation():
    """Verify Iceberg REST uses durable Postgres JdbcCatalog and preserves all snapshots."""
    pg_out = subprocess.check_output(
        [
            "docker",
            "exec",
            "quant_postgres",
            "psql",
            "-U",
            "quant",
            "-d",
            "quant_db",
            "-t",
            "-A",
            "-c",
            "SELECT metadata_location FROM iceberg_tables WHERE table_namespace='gold' AND table_name='feat_document_chunks';",
        ],
        text=True,
    ).strip()
    assert pg_out.startswith("s3://lakehouse/gold/feat_document_chunks/metadata/"), (
        f"Unexpected Postgres iceberg_tables metadata_location: {pg_out}"
    )

    tbl = fetch_iceberg_table_metadata()
    assert tbl["metadata-location"] == pg_out
    meta = tbl["metadata"]
    assert str(meta["current-snapshot-id"]) == EXPECTED_ACTIVE_SNAPSHOT_ID
    assert len(meta.get("snapshots", [])) >= EXPECTED_MIN_SNAPSHOTS


# ------------------------------------------------------------------------------
# Test 2: Repeated Iceberg Restarts & Retrieval Service Readiness Consistency
# ------------------------------------------------------------------------------

def test_iceberg_repeated_restarts_and_retrieval_readiness_consistency():
    """Restart quant_iceberg_rest twice and assert readiness stays snapshot_consistent=True without sync."""
    with TestClient(retrieval_app) as client:
        for cycle in range(1, 3):
            subprocess.check_call(["docker", "restart", "quant_iceberg_rest"], stdout=subprocess.DEVNULL)
            wait_for_iceberg_ready(timeout_s=30.0)

            live = get_iceberg_current_snapshot()
            assert live is not None
            assert live["snapshot_id"] == EXPECTED_ACTIVE_SNAPSHOT_ID

            r_ready = client.get("/v1/retrieval/ready")
            assert r_ready.status_code == 200
            data = r_ready.json()
            assert data["status"] == "ready", f"Cycle {cycle}: {data}"
            assert data["snapshot_consistent"] is True, f"Cycle {cycle}: {data}"
            assert data["export_snapshot_id"] == EXPECTED_ACTIVE_SNAPSHOT_ID
            assert data["live_iceberg_snapshot_id"] == EXPECTED_ACTIVE_SNAPSHOT_ID
            assert data["points_count"] == 733
            assert data["active_index_version"] == f"v1.0.0-{EXPECTED_ACTIVE_SNAPSHOT_ID}"


# ------------------------------------------------------------------------------
# Test 3: Iceberg Catalog Outage (Fail-Closed) & Automatic Recovery
# ------------------------------------------------------------------------------

def test_iceberg_catalog_outage_fail_closed_and_automatic_recovery():
    """Verify catalog outage fails closed (snapshot_consistent=False) and auto-recovers on restart."""
    qdrant_mgr = QdrantDocumentStoreManager()
    try:
        subprocess.check_call(["docker", "stop", "quant_iceberg_rest"], stdout=subprocess.DEVNULL)
        time.sleep(1.0)

        aligned, export_id, live_id = qdrant_mgr.verify_iceberg_snapshot_alignment()
        assert aligned is False, "Outage must fail closed (snapshot_consistent=False)!"
        assert export_id == EXPECTED_ACTIVE_SNAPSHOT_ID
        assert live_id is None

        with TestClient(retrieval_app) as client:
            r_outage = client.get("/v1/retrieval/ready")
            assert r_outage.status_code == 200
            d_out = r_outage.json()
            assert d_out["snapshot_consistent"] is False
            assert d_out["live_iceberg_snapshot_id"] is None
    finally:
        subprocess.check_call(["docker", "start", "quant_iceberg_rest"], stdout=subprocess.DEVNULL)
        wait_for_iceberg_ready(timeout_s=30.0)

    # Automatic recovery with ZERO manual sync
    aligned_rec, export_rec, live_rec = qdrant_mgr.verify_iceberg_snapshot_alignment()
    assert aligned_rec is True
    assert export_rec == EXPECTED_ACTIVE_SNAPSHOT_ID
    assert live_rec == EXPECTED_ACTIVE_SNAPSHOT_ID


# ------------------------------------------------------------------------------
# Test 4: Redis Feast Durability Across Restart & Qdrant Active Alias
# ------------------------------------------------------------------------------

def test_redis_feast_persistence_across_restart_and_qdrant_alias():
    """Verify Redis AOF/RDB persistence preserves Feast RAG + Quant keys across container restart."""
    r_before = redis.Redis(host="localhost", port=6379, db=0)
    dbsize_before = r_before.dbsize()
    assert dbsize_before >= 749, f"Expected >= 749 Feast keys before restart, got {dbsize_before}"
    assert r_before.exists("fv_ticker_technical_indicators:AAPL") == 1

    subprocess.check_call(["docker", "restart", "quant_redis"], stdout=subprocess.DEVNULL)
    wait_for_redis_ready(timeout_s=20.0)

    r_after = redis.Redis(host="localhost", port=6379, db=0)
    dbsize_after = r_after.dbsize()
    assert dbsize_after == dbsize_before, (
        f"Redis lost keys across restart! before={dbsize_before}, after={dbsize_after}"
    )
    assert r_after.exists("fv_ticker_technical_indicators:AAPL") == 1
    rag_keys_after = [k for k in r_after.keys("*") if b"chunk_id" in k]
    assert len(rag_keys_after) >= 733

    # Verify Qdrant active alias integrity
    with urllib.request.urlopen("http://localhost:6333/aliases", timeout=5) as resp:
        aliases_data = json.loads(resp.read().decode("utf-8"))
    aliases = aliases_data.get("result", {}).get("aliases", [])
    active_alias = next((a for a in aliases if a.get("alias_name") == "financial_filings_en_active"), None)
    assert active_alias is not None
    assert active_alias.get("collection_name") == "financial_filings_en_v1"


# ------------------------------------------------------------------------------
# Test 5: Idempotent Compose Startup Preserves Full State
# ------------------------------------------------------------------------------

def test_idempotent_compose_startup_preserves_state():
    """Verify running compose up -d idempotently preserves Iceberg, Redis, and Qdrant state."""
    subprocess.check_call(
        [
            "docker",
            "compose",
            "-f",
            "infra/docker-compose.yml",
            "up",
            "-d",
            "postgres",
            "minio",
            "redis",
            "iceberg-rest",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    wait_for_iceberg_ready(timeout_s=30.0)
    wait_for_redis_ready(timeout_s=20.0)

    live = get_iceberg_current_snapshot()
    assert live is not None and live["snapshot_id"] == EXPECTED_ACTIVE_SNAPSHOT_ID

    r = redis.Redis(host="localhost", port=6379, db=0)
    assert r.exists("fv_ticker_technical_indicators:AAPL") == 1
    assert r.dbsize() >= 749


# ------------------------------------------------------------------------------
# Test 6: Exposed Query-String Credential Revoked & Zero Leak
# ------------------------------------------------------------------------------

def test_exposed_query_string_credential_revoked_and_absent():
    """Verify old exposed ADMIN_UI_API_KEY is revoked (401), rotated key works (200), and zero leaks."""
    dotenv.load_dotenv(override=True)
    new_key = os.environ.get("ADMIN_UI_API_KEY", "")
    assert new_key and new_key != REVOKED_OLD_ADMIN_KEY, "ADMIN_UI_API_KEY was not rotated!"

    # 1. Old key must fail with 401
    req_old = urllib.request.Request(
        "http://127.0.0.1:15001/ui",
        headers={"Authorization": f"Bearer {REVOKED_OLD_ADMIN_KEY}"},
    )
    with pytest.raises(urllib.error.HTTPError) as exc:
        urllib.request.urlopen(req_old, timeout=5)
    assert exc.value.code == 401

    # 2. New rotated key works via Bearer header
    req_new = urllib.request.Request(
        "http://127.0.0.1:15001/ui",
        headers={"Authorization": f"Bearer {new_key}"},
    )
    with urllib.request.urlopen(req_new, timeout=5) as resp:
        assert resp.status == 200

    # 3. Absent from configs, logs, and SQLite
    for cfg_path in ("infra/agentgateway/config.yaml", "infra/docker-compose.agentgateway.yml"):
        txt = Path(cfg_path).read_text(encoding="utf-8")
        assert REVOKED_OLD_ADMIN_KEY not in txt
        assert new_key not in txt

    logs = subprocess.check_output(
        ["docker", "logs", "quant_agentgateway"], stderr=subprocess.STDOUT, text=True
    )
    assert REVOKED_OLD_ADMIN_KEY not in logs
    assert new_key not in logs

    db_bytes = Path("infra/agentgateway/data/agentgateway.db").read_bytes()
    assert REVOKED_OLD_ADMIN_KEY.encode() not in db_bytes
    assert new_key.encode() not in db_bytes


# ------------------------------------------------------------------------------
# Standalone Empirical Evidence Generator
# ------------------------------------------------------------------------------

def generate_persistence_evidence() -> Dict[str, Any]:
    """Run live persistence, restart, outage/recovery, and credential revocation probes."""
    dotenv.load_dotenv(override=True)
    os.makedirs("evidence/stack_b", exist_ok=True)
    out_path = Path("evidence/stack_b/catalog_persistence_and_recovery.json")

    pg_meta_loc = subprocess.check_output(
        [
            "docker",
            "exec",
            "quant_postgres",
            "psql",
            "-U",
            "quant",
            "-d",
            "quant_db",
            "-t",
            "-A",
            "-c",
            "SELECT metadata_location FROM iceberg_tables WHERE table_namespace='gold' AND table_name='feat_document_chunks';",
        ],
        text=True,
    ).strip()

    tbl_before = fetch_iceberg_table_metadata()
    snap_count = len(tbl_before["metadata"]["snapshots"])

    # Repeated restarts (2x)
    restart_cycles = []
    with TestClient(retrieval_app) as client:
        for i in range(1, 3):
            subprocess.check_call(["docker", "restart", "quant_iceberg_rest"], stdout=subprocess.DEVNULL)
            ready_s = wait_for_iceberg_ready(timeout_s=30.0)
            r_data = client.get("/v1/retrieval/ready").json()
            restart_cycles.append({
                "cycle": i,
                "catalog_recovery_seconds": ready_s,
                "snapshot_consistent": r_data["snapshot_consistent"],
                "export_snapshot_id": r_data["export_snapshot_id"],
                "live_iceberg_snapshot_id": r_data["live_iceberg_snapshot_id"],
                "points_count": r_data["points_count"],
                "active_index_version": r_data["active_index_version"],
            })

    # Outage & automatic recovery
    qdrant_mgr = QdrantDocumentStoreManager()
    try:
        subprocess.check_call(["docker", "stop", "quant_iceberg_rest"], stdout=subprocess.DEVNULL)
        time.sleep(1.0)
        outage_aligned, outage_export, outage_live = qdrant_mgr.verify_iceberg_snapshot_alignment()
    finally:
        subprocess.check_call(["docker", "start", "quant_iceberg_rest"], stdout=subprocess.DEVNULL)
        outage_recovery_s = wait_for_iceberg_ready(timeout_s=30.0)
    rec_aligned, rec_export, rec_live = qdrant_mgr.verify_iceberg_snapshot_alignment()

    # Redis restart durability
    r_pre = redis.Redis(host="localhost", port=6379, db=0)
    redis_before = r_pre.dbsize()
    subprocess.check_call(["docker", "restart", "quant_redis"], stdout=subprocess.DEVNULL)
    redis_rec_s = wait_for_redis_ready(timeout_s=20.0)
    r_post = redis.Redis(host="localhost", port=6379, db=0)
    redis_after = r_post.dbsize()
    rag_keys_after = len([k for k in r_post.keys("*") if b"chunk_id" in k])
    aapl_exists = bool(r_post.exists("fv_ticker_technical_indicators:AAPL"))

    # Credential revocation probe
    new_key = os.environ["ADMIN_UI_API_KEY"]
    old_status = None
    try:
        urllib.request.urlopen(
            urllib.request.Request(
                "http://127.0.0.1:15001/ui",
                headers={"Authorization": f"Bearer {REVOKED_OLD_ADMIN_KEY}"},
            ),
            timeout=5,
        )
        old_status = 200
    except urllib.error.HTTPError as e:
        old_status = e.code

    with urllib.request.urlopen(
        urllib.request.Request(
            "http://127.0.0.1:15001/ui",
            headers={"Authorization": f"Bearer {new_key}"},
        ),
        timeout=5,
    ) as resp:
        new_status = resp.status

    logs = subprocess.check_output(
        ["docker", "logs", "quant_agentgateway"], stderr=subprocess.STDOUT, text=True
    )
    db_bytes = Path("infra/agentgateway/data/agentgateway.db").read_bytes()
    zero_leak = (
        REVOKED_OLD_ADMIN_KEY not in logs
        and new_key not in logs
        and REVOKED_OLD_ADMIN_KEY.encode() not in db_bytes
        and new_key.encode() not in db_bytes
    )

    lm = IndexLifecycleManager()
    active_v = lm.get_active_version()

    all_ok = (
        str(tbl_before["metadata"]["current-snapshot-id"]) == EXPECTED_ACTIVE_SNAPSHOT_ID
        and all(c["snapshot_consistent"] for c in restart_cycles)
        and outage_aligned is False
        and outage_live is None
        and rec_aligned is True
        and rec_live == EXPECTED_ACTIVE_SNAPSHOT_ID
        and redis_after == redis_before
        and aapl_exists
        and rag_keys_after >= 733
        and old_status == 401
        and new_status == 200
        and zero_leak
    )

    evidence = {
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "phase": "Stack A/B Handoff — Catalog Persistence & Recovery",
        "root_cause_audit": {
            "iceberg_backend": "org.apache.iceberg.jdbc.JdbcCatalog (durable PostgreSQL quant_db, volume postgres_data)",
            "warehouse": "s3://lakehouse/ (durable MinIO volume minio_data)",
            "true_cause_of_snapshot_inconsistency": (
                "Iceberg REST did NOT lose state on make up. Scheduled Airflow dag_rag_10k_gold runs "
                "blindly executed DELETE+INSERT on identical 733 rows (1,576,150 bytes), advancing refs.main "
                "to unpromoted snapshot 3540242087731909976 (seq 17) whose IndexLifecycle validation FAILED, "
                "while Qdrant/Feast/Gold export remained pinned to published snapshot 5192720081250031668 (seq 13). "
                "Additionally, qdrant_sync.py previously failed open (returned True) on catalog outage, and "
                "quant_redis had persistence disabled (--save '' --appendonly no)."
            ),
            "remediations_applied": [
                "Atomic Iceberg REST set-snapshot-ref rolled refs.main back from failed unpromoted seq 17 (3540242087731909976) to published seq 13 (5192720081250031668), preserving all 17 historical snapshots.",
                "Added content-hash idempotency guard in src/quant_edai/rag/iceberg_sync.py (sync_gold_layer) to skip no-op DELETE+INSERT snapshot churn.",
                "Changed src/quant_edai/rag/qdrant_sync.py (verify_iceberg_snapshot_alignment) to fail-closed (False, export_id, None) on Iceberg catalog outage.",
                "Enabled durable AOF + RDB persistence on quant_redis in infra/docker-compose.yml (--appendonly yes --appendfsync everysec --save 60 1).",
                "Rotated previously exposed ADMIN_UI_API_KEY in .env and recreated quant_agentgateway.",
            ],
        },
        "iceberg_persistence_audit": {
            "postgres_metadata_location": pg_meta_loc,
            "current_snapshot_id": str(tbl_before["metadata"]["current-snapshot-id"]),
            "total_historical_snapshots_preserved": snap_count,
            "active_index_lifecycle_version": active_v.version_id if active_v else None,
            "repeated_restart_cycles": restart_cycles,
        },
        "outage_and_recovery_audit": {
            "during_outage_snapshot_consistent": outage_aligned,
            "during_outage_live_snapshot_id": outage_live,
            "during_outage_export_snapshot_id": outage_export,
            "fail_closed_verified": outage_aligned is False and outage_live is None,
            "auto_recovery_seconds": outage_recovery_s,
            "post_recovery_snapshot_consistent": rec_aligned,
            "post_recovery_live_snapshot_id": rec_live,
            "manual_sync_required": False,
        },
        "redis_durability_audit": {
            "persistence_config": "redis-server --appendonly yes --appendfsync everysec --save 60 1 (volume redis_data:/data)",
            "keys_before_restart": redis_before,
            "keys_after_restart": redis_after,
            "recovery_seconds": redis_rec_s,
            "feast_rag_chunk_keys_after_restart": rag_keys_after,
            "feast_quant_aapl_present_after_restart": aapl_exists,
            "zero_key_loss": redis_after == redis_before,
        },
        "credential_rotation_audit": {
            "old_exposed_key_prefix": REVOKED_OLD_ADMIN_KEY[:8] + "...",
            "old_key_http_status": old_status,
            "new_rotated_key_http_status_bearer": new_status,
            "zero_leak_in_logs_and_sqlite": zero_leak,
        },
        "verdict": "GO_FOR_STACK_C" if all_ok else "NO_GO",
    }

    out_path.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    print(f"[OK] Persistence & recovery evidence written to {out_path}")
    print(f"VERDICT: {evidence['verdict']}")
    return evidence


if __name__ == "__main__":
    generate_persistence_evidence()
