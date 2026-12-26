"""A whole simulated session through the real Tencent parser, session clock and publish path.

The vendor is the 2026-12-18 Tencent line for 600519.SH, replayed on a fake
clock: no price before the open, a new trade every minute of the continuous
session, an unchanged quote restamped through the lunch break and after the
close, and the closing auction's print landing a few seconds after 15:00.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, date, datetime, time, timedelta, timezone
from pathlib import Path

import polars as pl
import pytest

from cnequity.realtime import record as rec
from cnequity.realtime.market import AShareMarket
from cnequity.realtime.tencent import TencentQuoteSource
from cnequity.sources import tencent
from cnequity.steps import quote_snapshots as step
from equitylake_core.realtime import RealtimeClient
from equitylake_core.source import Fetcher, Policy, Response

BEIJING = timezone(timedelta(hours=8))
FRIDAY = date(2026, 12, 18)
LINE = (
    (
        Path(__file__).resolve().parents[1]
        / "fixtures"
        / "realtime"
        / "tencent_quotes_2026-12-18_closed.txt"
    )
    .read_bytes()
    .decode("gb18030")
    .splitlines()[0]
)
PREFIX, BODY = LINE.split('="', 1)
FIELDS = BODY.rstrip('";').split("~")
CLOSE_PRINT = datetime(2026, 12, 18, 15, 0, 2)


class Vendor:
    """Tencent's 600519.SH line as a function of the (Beijing) wall clock."""

    def __init__(self, clock):
        self.clock = clock
        self.asked = 0

    def line(self) -> str:
        now = self.clock().astimezone(BEIJING).replace(tzinfo=None)
        fields = list(FIELDS)
        minute = now.replace(second=0)
        session = [
            (datetime.combine(FRIDAY, time(9, 25)), datetime.combine(FRIDAY, time(11, 30))),
            (datetime.combine(FRIDAY, time(13, 0)), datetime.combine(FRIDAY, time(15, 0))),
        ]
        traded = sum(
            max(0, (min(minute, end) - start).seconds // 60 + (start <= minute < end))
            for start, end in session
            if minute >= start
        )
        if now.time() < time(9, 25):  # before the opening auction's print: no open
            fields[5] = "0.00"
            stamp = now
        elif now >= CLOSE_PRINT + timedelta(seconds=3):  # the close (the fixture's own prices)
            stamp = CLOSE_PRINT if now < CLOSE_PRINT + timedelta(seconds=30) else now
        else:
            price = round(1490.0 + traded * 0.1, 2)
            fields[3], fields[6] = f"{price:.2f}", str(10_000 + traded * 50)
            fields[35] = f"{price:.2f}/{fields[6]}/{int(price * 100 * int(fields[6]))}"
            in_break = time(11, 30) <= now.time() < time(13, 0)
            stamp = now if in_break else max(now - timedelta(seconds=2), minute)
            if time(15, 0) <= now.time():  # before the print lands: the last trade's
                stamp = datetime.combine(FRIDAY, time(14, 59, 58))
        fields[30] = stamp.strftime("%Y%m%d%H%M%S")
        return f'{PREFIX}="{"~".join(fields)}";'

    def transport(self, url, headers, timeout, payload=None):
        self.asked += 1
        return Response(200, self.line().encode("gb18030"))


class Day:
    """A fake clock the recorder's sleep advances."""

    def __init__(self, start: datetime):
        self.now = start

    def __call__(self) -> datetime:
        return self.now.astimezone(UTC)

    def sleep(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)

    def monotonic(self) -> float:
        return self.now.timestamp()


class Recorder:
    """What ``Client`` gives the recorder, over the real client and one vendor."""

    def __init__(self, cfg, day: Day, vendor: Vendor):
        fetcher = Fetcher(
            {tencent.SOURCE: Policy(tencent.SOURCE, attempts=1, transport=vendor.transport)}
        )
        self.client = RealtimeClient(
            AShareMarket(cfg, clock=lambda: day().astimezone(BEIJING)),
            [TencentQuoteSource()],
            fetcher,
            clock=day,
            monotonic=day.monotonic,
            sleep=day.sleep,
        )

    def quote_with_receipt(self, symbols, **kwargs):
        return self.client.quote(symbols, **kwargs)


@pytest.fixture
def cfg(config):
    return replace(
        config,
        quote_snapshots_enabled=True,
        quote_snapshots_scope="watchlist",
        quote_snapshots_symbols=["600519.SH"],
        quote_snapshots_interval=20.0,
    )


def run_day(cfg, *, crash_after: int | None = None):
    day = Day(datetime(2026, 12, 18, 9, 14, tzinfo=BEIJING))
    vendor = Vendor(day)
    reports = []
    if crash_after is not None:  # the recorder dies; the timer starts a new one a minute on
        reports.append(
            rec.record(cfg, client=Recorder(cfg, day, vendor), rounds=crash_after, sleep=day.sleep)
        )
        day.sleep(60)
    reports.append(rec.record(cfg, client=Recorder(cfg, day, vendor), sleep=day.sleep))
    return day, reports


def test_a_whole_session_records_each_trade_once_and_the_close(cfg):
    day, (report,) = run_day(cfg)
    assert report["state"] == "closed" and report["failures"] == 0
    assert day.now.astimezone(BEIJING).time() >= time(15, 1)  # stayed for the print
    assert day.now.astimezone(BEIJING).time() < time(15, 2)
    rows = rec.spooled(cfg, FRIDAY)
    times = rows["quote_time"].dt.time()
    assert rows["quote_time"].is_unique().all()
    assert times.min() >= time(9, 25)  # nothing before the opening auction's print
    assert not ((times >= time(11, 30)) & (times < time(13, 0))).any()  # nor the break
    assert rows["last"].is_sorted()
    final = rows.row(-1, named=True)
    assert (final["quote_time"], final["last"]) == (CLOSE_PRINT, 1516.44)
    # a row a minute of trading (09:25-11:29: 125, 13:00-14:59: 120), then the close
    assert rows.height == 246
    assert rec.missed(cfg, FRIDAY) == []
    assert rows["bid1"].null_count() == 0 and rows["source"].unique().to_list() == ["tencent"]


def test_a_restarted_recorder_adds_nothing_twice(cfg):
    _, reports = run_day(cfg, crash_after=40)
    assert len(reports) == 2
    rows = rec.spooled(cfg, FRIDAY)
    assert rows.select("symbol", "trade_date", "quote_time").is_unique().all()
    # the minute the recorder was down is the only one missing
    assert 245 <= rows.height <= 246


def test_the_session_reaches_the_lake_the_next_morning(cfg):
    from cnequity.orchestrator.engine import JobEngine
    from cnequity.query import load

    run_day(cfg)
    spooled = rec.spooled(cfg, FRIDAY)
    engine = JobEngine(cfg)
    run_id = engine.manifest.start_run("quote_snapshots_day", {})
    monday = datetime(2026, 12, 21, 8, 0, tzinfo=BEIJING)
    result = step.publish(cfg, date(2026, 12, 21), run_id, now=monday)
    assert result["rows_written"] == spooled.height
    assert engine.run_step("compact", date(2026, 12, 21), run_id).get("status") != "failed"
    stored = load("quote_snapshots", config=cfg).sort("quote_time")
    assert stored.height == spooled.height
    assert stored["last"].to_list() == spooled["last"].to_list()
    assert not rec.spool_root(cfg).joinpath(FRIDAY.isoformat()).exists()
    assert pl.Series(stored["trade_date"]).unique().to_list() == [FRIDAY]
