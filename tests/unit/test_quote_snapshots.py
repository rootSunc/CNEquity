"""``quote_snapshots``: the recorder spools changed quotes, the step publishes finished sessions.

Prices are 600519.SH's on 2026-12-18; times are Beijing wall time.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, date, datetime, timedelta, timezone

import polars as pl
import pytest

from cnequity.config.loader import validate_config
from cnequity.realtime import record as rec
from cnequity.steps import quote_snapshots as step
from equitylake_core.realtime import (
    RealtimeReceipt,
    RealtimeResult,
    RealtimeUnavailable,
    Session,
    quote_schema,
)

BEIJING = timezone(timedelta(hours=8))
FRIDAY = date(2026, 12, 18)
ZONE = "Asia/Shanghai"


def bj(hour: int, minute: int, second: int = 0, day: date = FRIDAY) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, second, tzinfo=BEIJING)


def quotes(rows: list[tuple[str, float | None, datetime | None]], *, day: date = FRIDAY):
    schema = quote_schema(ZONE)
    n = len(rows)
    data = {
        "symbol": [symbol for symbol, _, _ in rows],
        "last": [last for _, last, _ in rows],
        "quote_time": [stamp for _, _, stamp in rows],
        "session_date": [day] * n,
        "fetched_at": [bj(10, 0, 7)] * n,
        "volume": [3_347_000] * n,
        "bid1": [1516.4] * n,
        "bid_vol1": [200] * n,
        "source": ["tencent"] * n,
    }
    frame = pl.DataFrame(
        {
            name: pl.Series(name, data[name], dtype=schema[name])
            if name in data
            else pl.Series(name, [None] * n, dtype=schema[name])
            for name in schema
        }
    )
    return frame


def answer(frame: pl.DataFrame, state: str, asked: datetime | None = None) -> RealtimeResult:
    receipt = RealtimeReceipt(
        kind="quote",
        session=Session(FRIDAY, state),
        asked_at=asked or datetime(2026, 12, 18, 2, 0, tzinfo=UTC),
        attempts=(),
        missing={},
        precision={},
    )
    return RealtimeResult(frame, receipt)


class Script:
    """Answers each poll from a list; raises an exception placed in it."""

    def __init__(self, answers):
        self.answers = list(answers)
        self.calls: list[tuple] = []

    def _next(self):
        item = self.answers.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def quote_with_receipt(self, symbols, **kwargs):
        self.calls.append(("quote", tuple(symbols), kwargs))
        return self._next()

    def market_with_receipt(self, **kwargs):
        self.calls.append(("market", kwargs))
        return self._next()


@pytest.fixture
def cfg(config):
    return replace(
        config,
        quote_snapshots_enabled=True,
        quote_snapshots_scope="watchlist",
        quote_snapshots_symbols=["600519.SH", "000001.SZ"],
        quote_snapshots_interval=None,
    )


# --- rows ---------------------------------------------------------------------


def test_rows_take_the_stored_columns_and_beijing_wall_time():
    seen: dict = {}
    rows = rec.snapshot_rows(quotes([("600519.SH", 1516.44, bj(10, 0, 3))]), seen)
    assert rows.columns == list(rec.QUOTE_SNAPSHOTS_SCHEMA)
    (row,) = rows.to_dicts()
    assert row["quote_time"] == datetime(2026, 12, 18, 10, 0, 3)
    assert row["trade_date"] == FRIDAY
    assert (row["bid1"], row["bid_vol1"], row["ask1"]) == (1516.4, 200, None)
    assert row["fetched_at"].tzinfo is not None and row["data_version"] == "v1"


def test_a_quote_is_recorded_once_until_it_changes():
    seen: dict = {}
    first = quotes([("600519.SH", 1516.44, bj(10, 0, 3)), ("000001.SZ", 11.7, bj(10, 0, 3))])
    assert rec.snapshot_rows(first, seen).height == 2
    # 600519 restamped but unchanged (a vendor's poll time): not recorded again
    again = quotes([("600519.SH", 1516.44, bj(10, 0, 9)), ("000001.SZ", 11.71, bj(10, 0, 6))])
    assert rec.snapshot_rows(again, seen)["symbol"].to_list() == ["000001.SZ"]


def test_no_price_or_another_days_quote_is_not_the_sessions():
    rows = rec.snapshot_rows(
        quotes(
            [
                ("600519.SH", None, bj(10, 0, 3)),
                ("000002.SZ", 6.5, bj(15, 0, 0, day=date(2026, 12, 17))),  # halted
                ("000001.SZ", 11.7, None),  # no vendor stamp: the poll's time
            ]
        ),
        {},
    )
    assert rows["symbol"].to_list() == ["000001.SZ"]
    assert rows["quote_time"].to_list() == [datetime(2026, 12, 18, 10, 0, 7)]


# --- recording -----------------------------------------------------------------


def test_the_recorder_spools_changes_from_the_open_and_stops_at_the_close(cfg):
    script = Script(
        [
            answer(quotes([("600519.SH", 1490.0, bj(9, 14))]), "pre_open"),
            RealtimeUnavailable("all sources down"),
            answer(quotes([("600519.SH", 1490.0, bj(9, 25))]), "opening_auction"),
            answer(quotes([("600519.SH", 1490.0, bj(9, 25))]), "continuous"),
            answer(quotes([("600519.SH", 1520.98, bj(14, 56, 59))]), "continuous"),
            # 15:00:01: closed, the closing auction's print not out yet
            answer(quotes([("600519.SH", 1520.98, bj(14, 56, 59))]), "closed", bj(15, 0, 1)),
            answer(quotes([("600519.SH", 1516.44, bj(15, 0, 2))]), "closed", bj(15, 0, 11)),
            answer(quotes([("600519.SH", 1516.44, bj(15, 0, 2))]), "closed", bj(15, 1, 1)),
        ]
    )
    pauses = []
    report = rec.record(cfg, client=script, sleep=pauses.append)
    assert report == {"polls": 8, "rows": 3, "files": 3, "failures": 1, "state": "closed"}
    assert pauses == [10.0] * 7
    assert script.calls[0] == ("quote", ("600519.SH", "000001.SZ"), {"depth": True})
    spooled = rec.spooled(cfg, FRIDAY)
    assert spooled["last"].to_list() == [1490.0, 1520.98, 1516.44]


def test_a_recorder_started_after_the_close_takes_the_close_and_stops(cfg):
    script = Script([answer(quotes([("600519.SH", 1516.44, bj(15, 0, 2))]), "closed", bj(20, 0))])
    report = rec.record(cfg, client=script, sleep=lambda _: None)
    assert (report["polls"], report["rows"]) == (1, 1)


def test_a_non_trading_day_records_nothing(cfg):
    script = Script([answer(quotes([("600519.SH", 1516.44, bj(15, 0, 2))]), "non_trading_day")])
    assert rec.record(cfg, client=script, sleep=lambda _: None)["rows"] == 0


def test_scope_all_polls_the_whole_market_every_minute(cfg):
    whole = replace(cfg, quote_snapshots_scope="all", quote_snapshots_symbols=[])
    script = Script([answer(quotes([("600519.SH", 1.0, bj(10, 0))]), "closed", bj(15, 2))])
    rec.record(whole, client=script, sleep=lambda _: None)
    assert script.calls == [("market", {"board": "all", "depth": True})]
    assert rec.interval_of(whole) == 60.0


def test_the_recorder_needs_the_switch_and_runs_alone(cfg):
    from equitylake_core.lock import LockLevel, LockUnavailable, exclusive_lock

    with pytest.raises(ValueError, match="enabled = false"):
        rec.record(replace(cfg, quote_snapshots_enabled=False), client=Script([]))
    lock = rec.spool_root(cfg) / "recorder.lock"
    with exclusive_lock(lock, level=LockLevel.JOB):
        with pytest.raises(LockUnavailable):
            rec.record(cfg, client=Script([]), rounds=1)


# --- publishing ----------------------------------------------------------------


def spool(cfg, day: date, last: float = 1516.44) -> None:
    rows = rec.snapshot_rows(quotes([("600519.SH", last, bj(14, 59, 57, day=day))], day=day), {})
    rec._write_chunk(rec.spool_root(cfg), rows)


def test_todays_spool_waits_for_the_close(cfg):
    spool(cfg, FRIDAY)
    assert rec.finished_days(cfg, FRIDAY, now=bj(14, 30)) == []
    assert rec.finished_days(cfg, FRIDAY, now=bj(15, 1)) == [FRIDAY]
    assert rec.finished_days(cfg, date(2026, 12, 17), now=bj(15, 1)) == []


def test_publish_stages_every_finished_session_and_clears_its_spool(cfg, monkeypatch):
    staged = []
    monkeypatch.setattr(
        step, "write_simple", lambda c, run, ds, frame, batch_id: staged.append((batch_id, frame))
    )
    lost = []
    monkeypatch.setattr(step, "_answer_lost", lambda c, day, run, note: lost.append(day))
    thursday = date(2026, 12, 17)
    spool(cfg, thursday, 1512.0)
    spool(cfg, FRIDAY)
    result = step.publish(cfg, FRIDAY, "run-1", now=bj(15, 30))
    assert [batch for batch, _ in staged] == ["spool-2026-12-17", "spool-2026-12-18"]
    assert result["rows_written"] == 2 and lost == []
    assert not (rec.spool_root(cfg) / "2026-12-18").exists()


def test_a_session_with_nothing_recorded_is_answered_lost(cfg, monkeypatch):
    import cnequity.quality.planned_coverage as planned

    answers = []
    monkeypatch.setattr(planned, "record_cell_answers", lambda *a, **k: answers.append((a, k)) or 1)
    result = step.publish(cfg, FRIDAY, "run-1", now=bj(15, 30))
    assert result["lost"] == {"2026-12-18": rec.LOST_NOTE} and result["rows_written"] == 0
    ((args, kwargs),) = answers
    assert args[1:] == ("quote_snapshots", [("2026-12-18", "")])
    assert kwargs["outcome"] == "lost" and "recorder did not run" in kwargs["note"]


def polled(cfg, *stretches, failed=()) -> None:
    """A poll every 10 seconds of each (start, end); *failed* times are failed polls."""
    root = rec.spool_root(cfg)
    for start, end in stretches:
        at = start
        while at <= end:
            rec._log_poll(root, FRIDAY, at)
            at += timedelta(seconds=10)
    for at in failed:
        rec._log_poll(root, FRIDAY, at, "no source answered quote:\ttencent: HTTP 503\n")


def test_a_poll_log_shows_the_stretches_that_were_missed(cfg):
    assert rec.missed(cfg, FRIDAY) is None  # no log: nothing is known
    polled(
        cfg,
        (bj(9, 14), bj(10, 2)),
        (bj(10, 2, 50), bj(11, 0)),  # 50 seconds: slow polls, not a hole
        (bj(13, 20), bj(15, 1)),
        failed=[bj(11, 10), bj(11, 20)],
    )
    with open(rec.spool_root(cfg) / "2026-12-18" / rec.POLL_LOG, "a") as log:
        log.write("2026-12-1")  # the machine went down mid-line
    found = rec.missed(cfg, FRIDAY)
    assert [str(item) for item in found] == [
        "11:00-11:30 (2 polls failed)",
        "13:00-13:20 (not polled)",
    ]
    assert "missed 50 min of this session: 11:00-11:30" in rec.missed_note(found)


def test_a_failed_poll_is_logged_and_the_lunch_break_is_not_missed(cfg):
    polled(cfg, (bj(9, 25), bj(11, 30)), (bj(13, 0), bj(15, 1)))
    assert rec.missed(cfg, FRIDAY) == []
    script = Script([RealtimeUnavailable("all sources down")])
    rec.record(cfg, client=script, rounds=1, sleep=lambda _: None, clock=lambda: bj(14, 0))
    log = (rec.spool_root(cfg) / "2026-12-18" / rec.POLL_LOG).read_text()
    assert log.splitlines()[-1] == "2026-12-18T14:00:00\tall sources down"


def test_a_partly_recorded_session_is_published_and_its_hole_answered_lost(cfg):
    from cnequity.orchestrator.engine import JobEngine
    from cnequity.quality.audit import lost_cell_findings
    from cnequity.query import load

    spool(cfg, FRIDAY)
    polled(cfg, (bj(9, 25), bj(10, 0)))
    engine = JobEngine(cfg)
    run_id = engine.manifest.start_run("quote_snapshots_test", {})
    result = step.publish(cfg, FRIDAY, run_id, now=bj(15, 30))
    assert result["sessions"] == ["2026-12-18"]
    assert engine.run_step("compact", FRIDAY, run_id).get("status") != "failed"
    assert load("quote_snapshots", config=cfg).height == 1
    (finding,) = lost_cell_findings(cfg)
    assert (finding["dataset"], finding["severity"]) == ("quote_snapshots", "info")
    assert "10:00-11:30 (not polled), 13:00-15:01 (not polled)" in finding["message"]


def test_a_session_whose_every_poll_failed_says_so(cfg, monkeypatch):
    lost = {}
    monkeypatch.setattr(step, "_answer_lost", lambda c, day, run, note: lost.update({day: note}))
    polled(cfg, failed=[bj(10, 0), bj(14, 0)])
    result = step.publish(cfg, FRIDAY, "run-1", now=bj(15, 30))
    assert lost == {FRIDAY: rec.NOTHING_NOTE} and result["rows_written"] == 0


def test_publish_reaches_the_lake_through_compact(cfg):
    from cnequity.orchestrator.engine import JobEngine
    from cnequity.query import load

    spool(cfg, FRIDAY)
    engine = JobEngine(cfg)
    run_id = engine.manifest.start_run("quote_snapshots_test", {})
    step.publish(cfg, FRIDAY, run_id, now=bj(15, 30))
    assert engine.run_step("compact", FRIDAY, run_id).get("status") != "failed"
    stored = load("quote_snapshots", config=cfg)
    assert stored.select("symbol", "trade_date", "last").rows() == [("600519.SH", FRIDAY, 1516.44)]


def test_only_the_latest_session_is_owed():
    from cnequity.domain.datasets import DATASETS
    from cnequity.quality.planned_coverage import coverage_of

    coverage = coverage_of(DATASETS["quote_snapshots"], FRIDAY)
    assert (coverage.grain, coverage.by) == ("session", "write")


# --- the timer and the config -------------------------------------------------------


def test_the_timer_starts_a_recorder_only_in_session(cfg):
    assert rec.should_start(cfg, bj(10, 0)) is True
    assert rec.should_start(cfg, bj(9, 0)) is False
    assert rec.should_start(cfg, bj(15, 0)) is False
    assert rec.should_start(cfg, bj(10, 0, day=date(2026, 12, 19))) is False  # Saturday
    assert rec.should_start(replace(cfg, quote_snapshots_enabled=False), bj(10, 0)) is False


def test_the_timer_leaves_a_running_recorder_alone(cfg):
    from equitylake_core.lock import LockLevel, exclusive_lock

    with exclusive_lock(rec.spool_root(cfg) / "recorder.lock", level=LockLevel.JOB):
        assert rec.should_start(cfg, bj(10, 0)) is False


def test_the_tick_starts_the_recorder_outside_the_queue(cfg, monkeypatch):
    from cnequity.ops import scheduled

    monkeypatch.setattr(rec, "should_start", lambda config, now: True)
    monkeypatch.setattr(rec, "start_detached", lambda config: 4242)
    report: dict = {}
    scheduled._start_recorder(cfg, None, report)
    assert report == {"recorder_pid": 4242}


@pytest.mark.parametrize(
    "changes, message",
    [
        ({"quote_snapshots_scope": "board"}, "not understood"),
        ({"quote_snapshots_symbols": []}, "symbols is empty"),
        ({"quote_snapshots_interval": 1.0}, ">= 3"),
        ({"quote_snapshots_scope": "all", "quote_snapshots_interval": 10.0}, ">= 30"),
    ],
)
def test_config_refuses_a_scope_it_cannot_record(cfg, changes, message):
    errors = validate_config(replace(cfg, **changes))
    assert any(message in error for error in errors), errors
