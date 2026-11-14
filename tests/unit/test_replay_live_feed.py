"""Dashboard live mode reads Flink bars from Kafka and leaves ClickHouse replay in place."""

from __future__ import annotations

import inspect
from types import SimpleNamespace

import pytest

from quant_edai.common.market_time import is_eod_flat_time, parse_bar_timestamp
from quant_edai.serving.dashboard.dashboard_service import (
    LiveKafkaPump,
    ReplayController,
    _GLOBAL_REPLAY_STATE,
    live_bar_row,
    live_bar_timestamp,
)


def _bar_payload(**overrides):
    payload = {
        "ticker_symbol": "AMD",
        "event_timestamp": "2026-05-04T13:30:00Z",
        "open_price": 100.0,
        "high_price": 101.0,
        "low_price": 99.0,
        "close_price": 100.5,
        "volume": 1200,
        "vwap": 100.2,
        "source_layer": "flink",
        "dataset_id": "ds_live",
    }
    payload.update(overrides)
    return payload


def _pump(clock, *, integration=False, tickers=None, dataset_id="ds_live", timeout_sec=45):
    return LiveKafkaPump(
        tickers=tickers or ["AMD"],
        dataset_id=dataset_id,
        integration=integration,
        timeout_sec=timeout_sec,
        topic="market.bars.1m",
        clock=clock,
    )


def test_empty_topic_fails_after_the_quiet_timeout():
    clock = {"t": 0.0}
    pump = _pump(lambda: clock["t"])
    assert pump.note_idle() == "wait"
    clock["t"] = 45.0
    with pytest.raises(RuntimeError, match="No messages consumed from Kafka topic 'market.bars.1m'"):
        pump.note_idle()


def test_flink_bar_is_accepted_once_and_a_quiet_topic_then_ends():
    clock = {"t": 0.0}
    pump = _pump(lambda: clock["t"])
    first = pump.consume_batch([_bar_payload(), _bar_payload()])
    assert len(first) == 1
    assert first[0].ticker_symbol == "AMD"
    assert first[0].close_price == 100.5
    assert pump.note_idle() == "wait"
    clock["t"] = 45.0
    assert pump.note_idle() == "end"


def test_other_ticker_is_skipped_and_kafka_dataset_is_kept():
    clock = {"t": 0.0}
    pump = _pump(lambda: clock["t"], dataset_id="ds_canonical_4y_eval_s05")
    assert pump.consume_batch([_bar_payload(ticker_symbol="NVDA")]) == []
    kept = pump.consume_batch([_bar_payload(dataset_id="ds_gate3_1794467950")])
    assert len(kept) == 1
    assert kept[0].dataset_id == "ds_gate3_1794467950"
    assert pump.note_idle() == "wait"
    clock["t"] = 45.0
    assert pump.note_idle() == "end"


def test_flink_open_close_payload_is_accepted_for_the_selected_ticker():
    clock = {"t": 0.0}
    pump = _pump(lambda: clock["t"], dataset_id="ds_canonical_4y_eval_s05")
    payload = {
        "dataset_id": "ds_gate3_1794467950",
        "ticker_symbol": "AMD",
        "window_start": "2024-01-02 14:38:00",
        "window_end": "2024-01-02 14:39:00",
        "open": 100.0,
        "high": 101.0,
        "low": 99.0,
        "close": 100.5,
        "volume": 71,
        "vwap": 100.2,
        "trade_count": 1,
        "version": 1,
    }
    accepted = pump.consume_batch([payload])
    assert len(accepted) == 1
    assert accepted[0].ticker_symbol == "AMD"
    assert accepted[0].close_price == 100.5
    assert accepted[0].dataset_id == "ds_gate3_1794467950"


def test_integration_rejects_synthetic_bars():
    clock = {"t": 10.0}
    pump = _pump(lambda: clock["t"], integration=True)
    assert pump.consume_batch([_bar_payload(source_layer="synthetic")]) == []
    assert pump.note_idle() == "wait"
    clock["t"] = 60.0
    with pytest.raises(RuntimeError, match="non-production"):
        pump.note_idle()


def test_smoke_mode_can_accept_a_bar_without_a_dataset_id():
    clock = {"t": 0.0}
    pump = _pump(lambda: clock["t"], integration=False)
    accepted = pump.consume_batch([_bar_payload(source_layer="bronze", dataset_id="")])
    assert len(accepted) == 1
    assert accepted[0].source_layer == "bronze"


def test_naive_kafka_clock_stays_inside_the_new_york_session():
    stamped = live_bar_timestamp("2024-01-05 20:52:00")
    et = parse_bar_timestamp(stamped, policy="et")
    assert et is not None
    assert (et.hour, et.minute) == (15, 52)
    assert is_eod_flat_time(et) is False
    assert is_eod_flat_time(parse_bar_timestamp("2024-01-05 20:52:00", policy="et")) is True


def test_live_row_carries_causal_candle_features():
    history = {}
    row = live_bar_row(SimpleNamespace(
        ticker_symbol="AMD",
        timestamp="2026-05-04T13:30:00Z",
        open_price=100.0,
        high_price=101.0,
        low_price=99.0,
        close_price=100.5,
        volume=10,
        vwap=None,
    ), history)
    assert row["ticker_symbol"] == "AMD"
    assert row["vwap"] == 100.5
    assert row["rsi_14"] == 50.0


def test_live_mode_refuses_aggregated_timeframes_before_any_service_call():
    _GLOBAL_REPLAY_STATE.is_running = False
    started = ReplayController.start_replay(
        session_id="sess_live_tf",
        dataset_id="ds_live",
        tickers=["AMD"],
        timeframe="5m",
        feed_mode="live",
    )
    assert started is False
    assert "1m" in ReplayController.get_state()["last_error"]
    assert ReplayController.get_state()["is_running"] is False


def test_worker_keeps_clickhouse_replay_and_adds_the_kafka_iterator():
    source = inspect.getsource(ReplayController._worker_loop)
    assert "trading_replay_bars_sql" in source
    assert "_iter_live_rows" in source
    page = (
        inspect.getfile(ReplayController).split("dashboard_service.py")[0]
        + "pages/3_Real_Time_Trading.py"
    )
    text = open(page, encoding="utf-8").read()
    assert 'feed_mode="live"' in text
    assert "Data source" in text
