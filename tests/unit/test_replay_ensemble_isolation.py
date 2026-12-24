"""Replay ensemble tests stay on SQLite and never treat a missing alpha as HOLD."""

from __future__ import annotations

import psycopg2

from quant_edai.quant.alpha_serving import AlphaSignalServer
from quant_edai.quant.paper_db import PaperDatabase


def test_explicit_sqlite_path_does_not_change_production_ensemble(tmp_path, monkeypatch):
    """PaperDatabase with explicit sqlite_path must never open a PostgreSQL connection."""
    def _forbid_pg_connect(*args, **kwargs):
        raise AssertionError("Explicit sqlite_path must never touch PostgreSQL")

    monkeypatch.setattr(psycopg2, "connect", _forbid_pg_connect)

    sqlite_file = tmp_path / "replay_isolation.db"
    db = PaperDatabase(sqlite_path=str(sqlite_file))
    assert db.is_postgres is False
    db.init_db(reset=True)
    expected_ids = [f"alpha_ens_{i}_intraday" for i in range(5)]
    db.upsert_ensemble_config({
        "ensemble_id": "default",
        "horizon": "INTRADAY",
        "selected_alpha_ids": expected_ids,
        "updated_by": "test",
        "approved_by": "test",
    })

    assert sqlite_file.exists()
    cfg = db.get_ensemble_config(horizon="INTRADAY", ensemble_id="default")
    assert cfg is not None
    assert cfg["selected_alpha_ids"] == expected_ids


def test_missing_registry_alpha_is_rejected_instead_of_flat(tmp_path):
    db = PaperDatabase(sqlite_path=str(tmp_path / "replay_signal.db"))
    db.init_db(reset=True)
    server = AlphaSignalServer(db=db)
    signal = server.get_intraday_signal(
        ticker="AAPL",
        bar_price=180.0,
        bar_timestamp="2026-05-01T14:00:00Z",
        alpha_ids=["alpha_ens_0_intraday"],
        allow_default_composite=False,
        strict=True,
    )
    assert signal.action == "REJECTED"
    assert signal.notes.startswith("REJECTED_ALPHA_NOT_IN_REGISTRY")
    assert signal.alpha_scores[0]["action"] == "REJECTED_ALPHA_NOT_IN_REGISTRY"
    assert signal.alpha_scores[0]["z_score"] is None
