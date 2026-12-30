"""Pushed quotes: the shared hub, and a watch that checks its pushes and falls back to asking."""

from __future__ import annotations

import queue
import threading
import time
from datetime import datetime, timedelta, timezone

import polars as pl
import pytest
from test_core_realtime import Market, Vendor, quote

from equitylake_core.realtime import Limits, RealtimeClient, RealtimeLimitError
from equitylake_core.realtime_stream import QuoteHub
from equitylake_core.source import Fetcher

WAIT = 5.0
#: Short enough to test on the real clock, which the hub's threads run on.
LIMITS = Limits(
    watch_interval=0.05, stream_interval=0.01, stream_check=0.2, stream_lag=0.1, quote_ttl=0.0
)


class Line:
    """One fake connection: what the test puts in, the hub receives."""

    def __init__(self, source: Pusher, symbols):
        self.source, self.symbols = source, tuple(symbols)
        self.inbox: queue.Queue = queue.Queue()
        self.kept = 0
        self.closed = threading.Event()

    def receive(self, timeout):
        try:
            message = self.inbox.get(timeout=min(timeout, 0.02))
        except queue.Empty:
            return None
        if isinstance(message, Exception):
            raise message
        return message

    def keepalive(self):
        self.kept += 1

    def close(self):
        self.closed.set()


class Pusher:
    """A stream that greets with *book*'s rows, as a vendor answers a subscription."""

    name = "a"
    max_symbols = 2
    keepalive_every = 0.01
    holds = ("board_tag",)

    def __init__(self, book):
        self.book = book
        self.lines: list[Line] = []
        self.refusals: list[Exception] = []
        self.greets = True

    def covers(self, symbol):
        return symbol != "ODD"

    def connect(self, symbols):
        if self.refusals:
            raise self.refusals.pop(0)
        line = Line(self, symbols)
        self.lines.append(line)
        if self.greets:
            line.inbox.put([row for s in symbols for row in self.book.get(s, [])])
        return line

    def parse(self, message):
        return message

    def push(self, *rows, line=-1):
        self.lines[line].inbox.put(list(rows))


@pytest.fixture
def hubs():
    made = []

    def make(source, **options):
        hub = QuoteHub(source, backoff=(0.01,), **options)
        made.append(hub)
        return hub

    yield make
    for hub in made:
        hub.close()


def until(condition):
    end = time.monotonic() + WAIT
    while not condition():
        assert time.monotonic() < end, "timed out"
        time.sleep(0.005)


def lasts(rows):
    return {row["symbol"]: row["last"] for row in rows}


def test_a_slow_watcher_gets_only_the_newest_row_of_each_symbol(hubs):
    source = Pusher({"AAA": [quote("AAA", 1.0)], "BBB": [quote("BBB", 1.0)]})
    follow = hubs(source).subscribe(["AAA", "BBB"])
    assert lasts(follow.take(WAIT)) == {"AAA": 1.0, "BBB": 1.0}
    assert follow.problem is None
    for last in (2.0, 3.0, 4.0):
        source.push(quote("AAA", last))
    until(lambda: follow.value("AAA", "last") == 4.0)
    assert lasts(follow.take(WAIT)) == {"AAA": 4.0}
    assert follow.take(0.0) == []


def test_watchers_share_connections_and_the_last_one_out_closes_them(hubs):
    source = Pusher({s: [quote(s, 1.0)] for s in ("AAA", "BBB", "CCC")})
    hub = hubs(source)
    first = hub.subscribe(["AAA", "BBB", "CCC"])  # two to a connection
    first.ready(WAIT)
    second = hub.subscribe(["BBB"])
    assert lasts(second.take(WAIT)) == {"BBB": 1.0}
    assert sorted(line.symbols for line in source.lines) == [("AAA", "BBB"), ("CCC",)]
    first.close()
    shared, alone = sorted(source.lines, key=lambda line: line.symbols)
    assert alone.closed.wait(WAIT) and not shared.closed.is_set()
    second.close()
    assert shared.closed.wait(WAIT)


def test_connections_are_capped(hubs):
    hub = hubs(Pusher({}), max_connections=1)
    hub.subscribe(["AAA"])
    with pytest.raises(OSError, match="in use"):
        hub.subscribe(["BBB"])
    hub.subscribe(["AAA"])  # already carried


def test_a_dropped_connection_says_why_and_comes_back(hubs):
    source = Pusher({"AAA": [quote("AAA", 1.0)]})
    follow = hubs(source).subscribe(["AAA"])
    follow.take(WAIT)
    until(lambda: source.lines[0].kept > 0)
    source.refusals = [OSError("refused")] * 3
    source.lines[0].inbox.put(OSError("gone"))
    until(lambda: follow.problem is not None)
    assert source.lines[0].closed.wait(WAIT)
    until(lambda: len(source.lines) == 2 and follow.problem is None)
    assert lasts(follow.take(WAIT)) == {"AAA": 1.0}


def test_a_message_that_cannot_be_read_drops_the_connection(hubs):
    source = Pusher({"AAA": [quote("AAA", 1.0)]})
    follow = hubs(source).subscribe(["AAA"])
    follow.take(WAIT)
    source.push({"no": "symbol"})
    until(lambda: len(source.lines) == 2)


# --- a watch by push --------------------------------------------------------


def watching(hubs, vendors, source, *, market=None, limits=LIMITS):
    fetcher = Fetcher({v.name: v.policy() for v in vendors}, sleep=lambda s: None)
    return RealtimeClient(
        market or Market(),
        vendors,
        fetcher,
        limits=limits,
        stream=hubs(source) if source is not None else None,
        clock=lambda: datetime.now(timezone.utc),
    )


def watch(rt, symbols, **options):
    options.setdefault("until", datetime.now(timezone.utc) + timedelta(seconds=WAIT))
    return rt.watch(symbols, via="stream", **options)


def test_a_push_comes_at_once_with_what_it_leaves_out_kept(hubs):
    """The limits, caps and turnover come from the first quote, whoever gave it."""
    full = quote("AAA", 10.0, limit_up=11.0, limit_down=9.0, float_mcap=10_000.0, turnover_rate=10)
    rich = Vendor("rich", {"AAA": [full], "BBB": [quote("BBB", 5.0)]})
    book = {"AAA": [quote("AAA", 10.0)], "BBB": [quote("BBB", 5.0)]}
    pushed_by = Vendor("a", book)
    source = Pusher(book)
    slow = Limits(stream_interval=0.01, stream_check=60, stream_lag=WAIT, quote_ttl=0.0)
    rounds = watch(watching(hubs, [rich, pushed_by], source, limits=slow), ["BBB", "AAA"])
    first = next(rounds)
    assert first.receipt.via == "poll" and first.receipt.warnings == ()
    assert first.frame["symbol"].to_list() == ["BBB", "AAA"]
    assert set(first.frame["source"]) == {"a"}  # one vendor's units throughout
    source.push(quote("AAA", 10.5) | {"volume": 200})
    moved = next(rounds)
    assert moved.receipt.via == "stream"
    (row,) = moved.frame.to_dicts()
    assert (row["symbol"], row["last"], row["volume"], row["source"]) == ("AAA", 10.5, 200, "a")
    assert (row["limit_up"], row["limit_down"], row["name"]) == (11.0, 9.0, "aaa")
    # 1,000 shares float: 10,000 yuan at 10.0.
    assert row["float_mcap"] == pytest.approx(10_500) and row["turnover_rate"] == pytest.approx(20)
    assert row["pct_change"] == pytest.approx(5.0) and row["fetched_at"] is not None
    assert moved.frame.columns == first.frame.columns
    rounds.close()
    assert source.lines[0].closed.wait(WAIT)


def test_a_watch_begun_before_the_first_trade_still_has_caps(hubs):
    waiting = quote("AAA", None, prev=10.0, float_mcap=10_000.0) | {"volume": 0}
    rich = Vendor("rich", {"AAA": [waiting]})
    book = {"AAA": [quote("AAA", None) | {"volume": 0}]}
    source = Pusher(book)
    slow = Limits(stream_interval=0.01, stream_check=60, stream_lag=WAIT, quote_ttl=0.0)
    rounds = watch(watching(hubs, [rich, Vendor("a", book)], source, limits=slow), ["AAA"])
    assert next(rounds).frame["last"].to_list() == [None]
    source.push(quote("AAA", 11.0))
    (row,) = next(rounds).frame.to_dicts()
    assert row["float_mcap"] == pytest.approx(11_000) and row["turnover_rate"] == pytest.approx(10)
    rounds.close()


def test_a_silent_stream_is_found_out_and_trusted_again_once_it_catches_up(hubs):
    book = {"AAA": [quote("AAA", 10.0)]}
    source = Pusher(dict(book))
    rounds = watch(watching(hubs, [Vendor("a", book)], source), ["AAA"])
    next(rounds)
    for step in range(1, 6):  # trades the stream never mentions
        book["AAA"] = [quote("AAA", 10.0 + step) | {"volume": 100 + step}]
        found = next(rounds)
        assert (found.receipt.via, found.frame["last"][0]) == ("poll", 10.0 + step)
    assert "pushes are behind for AAA" in found.receipt.warnings[0]
    volume = 1000
    while found.receipt.via != "stream":
        volume += 1
        book["AAA"] = [quote("AAA", 20.0) | {"volume": volume}]
        source.push(quote("AAA", 20.0) | {"volume": volume + 1})
        found = next(rounds)
    rounds.close()


def test_a_push_older_than_the_row_shown_is_dropped(hubs):
    def at(second, last):
        return quote("AAA", last, quote_time=f"2026-12-18T10:30:{second:02d}")

    book = {"AAA": [at(30, 10.0)]}
    source = Pusher(book)
    slow = Limits(stream_interval=0.01, stream_check=60, stream_lag=WAIT, quote_ttl=0.0)
    rounds = watch(watching(hubs, [Vendor("a", book)], source, limits=slow), ["AAA"])
    next(rounds)
    source.push(at(27, 9.0))
    time.sleep(0.1)
    source.push(at(33, 10.2))
    assert next(rounds).frame["last"].to_list() == [10.2]
    rounds.close()


def test_a_refused_stream_leaves_a_polled_watch_that_says_so(hubs):
    book = {"AAA": [quote("AAA", 10.0)]}
    source = Pusher(book)
    source.refusals = [OSError("HTTP 431")] * 10_000
    rounds = watch(watching(hubs, [Vendor("a", book)], source), ["AAA"])
    first = next(rounds)
    assert "HTTP 431" in first.receipt.warnings[0]
    book["AAA"] = [quote("AAA", 10.1)]
    assert next(rounds).receipt.via == "poll"
    rounds.close()


def test_a_symbol_the_stream_lacks_is_polled(hubs):
    source = Pusher({})
    rt = watching(hubs, [Vendor("a", {"ODD": [quote("ODD", 1.0)]})], source)
    (only,) = watch(rt, ["ODD"], rounds=1)
    assert "a does not push ODD" in only.receipt.warnings[0] and source.lines == []


def test_the_other_sources_answer_when_the_streams_vendor_does_not(hubs):
    book = {"AAA": [quote("AAA", 10.0)]}
    down = Vendor("a", book)
    down.down = True
    source = Pusher(book)
    source.refusals = [OSError("refused")] * 10_000
    rounds = watch(watching(hubs, [down, Vendor("b", book)], source), ["AAA"])
    assert next(rounds).frame["source"].to_list() == ["b"]
    rounds.close()


def test_a_stream_whose_vendor_is_switched_off_is_never_opened(hubs):
    book = {"AAA": [quote("AAA", 10.0)]}
    off = Vendor("a", book)
    off.disabled = "switched off"
    source = Pusher(book)
    (only,) = watch(watching(hubs, [off, Vendor("b", book)], source), ["AAA"], rounds=1)
    assert only.frame["source"].to_list() == ["b"]
    assert "a: switched off" in only.receipt.warnings[0]
    assert source.lines == [] and off.sent == []


def test_a_closed_session_gives_one_frame_and_opens_nothing(hubs):
    source = Pusher({})
    vendor = Vendor("a", {"AAA": [quote("AAA", 10.0)]})
    rounds = watch(watching(hubs, [vendor], source, market=Market("closed")), ["AAA"])
    assert [r.frame.height for r in rounds] == [1]
    assert source.lines == []


def test_the_watch_ends_at_the_close(hubs):
    book = {"AAA": [quote("AAA", 10.0)]}
    market = Market()
    rounds = watch(watching(hubs, [Vendor("a", book)], Pusher(book), market=market), ["AAA"])
    next(rounds)
    market.state = "closed"
    assert [set(r.frame["session_state"]) for r in rounds] == [{"closed"}]


@pytest.mark.parametrize(
    ("options", "error"),
    [
        ({"via": "carrier"}, ValueError),
        ({"via": "stream", "source": "b"}, ValueError),
        ({"via": "stream", "interval": 0.001}, RealtimeLimitError),
    ],
)
def test_watch_refuses_what_it_cannot_do(hubs, options, error):
    book = {"AAA": [quote("AAA", 10.0)]}
    rt = watching(hubs, [Vendor("a", book), Vendor("b", book)], Pusher(book))
    with pytest.raises(error):
        next(rt.watch(["AAA"], **options))


def test_a_client_without_a_stream_says_so(hubs):
    rt = watching(hubs, [Vendor("a", {"AAA": [quote("AAA", 1.0)]})], None)
    with pytest.raises(ValueError, match="no quote stream"):
        next(rt.watch(["AAA"], via="stream"))


def test_rows_are_a_frame_of_the_named_source():
    from equitylake_core.realtime_stream import rows_frame

    frame = rows_frame([quote("AAA", 1.0), quote("BBB", 2.0)], "a")
    assert isinstance(frame, pl.DataFrame) and frame["source"].to_list() == ["a", "a"]
