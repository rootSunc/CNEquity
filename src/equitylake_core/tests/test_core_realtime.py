"""Realtime quotes: source choice, failover, caching, caps, shaping and watching."""

from __future__ import annotations

import json
import threading
import urllib.parse
from datetime import date, datetime, timedelta, timezone

import polars as pl
import pytest

from equitylake_core.realtime import (
    DEPTH_COLUMNS,
    Limits,
    RealtimeClient,
    RealtimeLimitError,
    RealtimeUnavailable,
    Session,
    UnknownSymbol,
    quote_schema,
)
from equitylake_core.source import Fetcher, FetchError, Policy, Request, Response

TZ = "Asia/Shanghai"
DAY = date(2026, 12, 18)
#: 10:30 in the market's zone.
NOON = datetime(2026, 12, 18, 2, 30, tzinfo=timezone.utc)


class Clock:
    def __init__(self) -> None:
        self.wall = NOON
        self.mono = 0.0

    def now(self) -> datetime:
        return self.wall

    def monotonic(self) -> float:
        return self.mono

    def sleep(self, seconds: float) -> None:
        self.advance(seconds)

    def advance(self, seconds: float) -> None:
        self.mono += seconds
        self.wall += timedelta(seconds=seconds)


class Market:
    timezone = TZ

    def __init__(self, state: str = "continuous") -> None:
        self.state = state
        self.boards = {None: ["AAA", "BBB", "CCC"], "small": ["CCC"]}

    def resolve(self, queries, *, kind=None):
        out = []
        for query in queries:
            symbol = query.upper()
            if symbol == "NOPE":
                raise UnknownSymbol(query, ["NOP"])
            out.append(symbol)
        return out

    def universe(self, board=None):
        return self.boards[board]

    def session(self, now):
        return Session(DAY, self.state)

    def enrich(self, frame, session):
        return frame.with_columns(name=pl.col("symbol").str.to_lowercase(), board_tag=pl.lit("x"))


class Vendor:
    """A source answering from a book of rows; ``down`` makes every request fail."""

    def __init__(
        self, name, book, *, capabilities=("quote",), covers=None, batch=2, precision=None
    ):
        self.name = name
        self.book = book
        self.capabilities = frozenset(capabilities)
        self.precision = precision or {}
        self.only = covers
        self.batch = batch
        self.down = False
        self.disabled: str | None = None
        self.sent: list[str] = []

    def covers(self, kind, symbol):
        return self.only is None or symbol in self.only

    def requests(self, kind, symbols, options):
        out = []
        for start in range(0, len(symbols), self.batch):
            chunk = symbols[start : start + self.batch]
            out.append(
                Request(
                    self.name,
                    f"{kind}:{','.join(chunk)}",
                    f"fake://{self.name}/{kind}?symbols={','.join(chunk)}",
                    archive=False,
                    cells=tuple((kind, symbol) for symbol in chunk),
                )
            )
        return out

    def transport(self, url, headers, timeout):
        self.sent.append(url)
        if self.down:
            return Response(503, b"")
        query = urllib.parse.urlparse(url).query
        symbols = urllib.parse.parse_qs(query)["symbols"][0].split(",")
        rows = [row for symbol in symbols for row in self.book.get(symbol, [])]
        return Response(200, json.dumps(rows).encode())

    def parse(self, kind, request, body, session):
        rows = json.loads(body)
        if rows == ["garbled"]:
            raise FetchError(request, "unreadable body")
        return pl.DataFrame(rows) if rows else pl.DataFrame()

    def policy(self):
        return Policy(self.name, attempts=1, transport=self.transport, disabled=self.disabled)


def quote(symbol, last, prev=10.0, **extra):
    return {"symbol": symbol, "last": last, "prev_close": prev, "volume": 100, **extra}


def client(*vendors, market=None, limits=None, clock=None):
    clock = clock or Clock()
    fetcher = Fetcher({v.name: v.policy() for v in vendors}, sleep=lambda s: None)
    return RealtimeClient(
        market or Market(),
        vendors,
        fetcher,
        limits=limits,
        clock=clock.now,
        monotonic=clock.monotonic,
        sleep=clock.sleep,
    )


def test_a_quote_has_the_contract_columns_in_order_and_the_derived_ones_filled():
    vendor = Vendor("a", {"AAA": [quote("AAA", 11.0)], "BBB": [quote("BBB", 9.5)]})
    result = client(vendor).quote(["bbb", "aaa"])
    frame = result.frame
    contract = [name for name in quote_schema(TZ) if name not in DEPTH_COLUMNS]
    assert frame.columns == [*contract, "board_tag"]
    assert frame["symbol"].to_list() == ["BBB", "AAA"]
    assert frame["change"].to_list() == pytest.approx([-0.5, 1.0])
    assert frame["pct_change"].to_list() == pytest.approx([-5.0, 10.0])
    assert frame["name"].to_list() == ["bbb", "aaa"]
    assert frame["session_date"].to_list() == [DAY, DAY]
    assert set(frame["origin"]) == {"realtime"} and set(frame["source"]) == {"a"}
    assert frame.schema["fetched_at"] == pl.Datetime("us", TZ)
    assert frame.schema["volume"] == pl.Int64
    assert result.receipt.missing == {} and result.receipt.warnings == ()


def test_depth_columns_come_only_when_asked_and_only_from_a_source_that_has_them():
    book = {"AAA": [quote("AAA", 11.0, bid1=10.99, bid_vol1=300)]}
    flat, deep = Vendor("flat", book), Vendor("deep", book, capabilities=("quote", "depth"))
    rt = client(flat, deep)
    assert not set(DEPTH_COLUMNS) & set(rt.quote("AAA").frame.columns)
    frame = rt.quote("AAA", depth=True).frame
    assert frame["source"].to_list() == ["deep"]
    assert frame["bid_vol1"].to_list() == [300]
    with pytest.raises(ValueError, match="cannot answer depth"):
        rt.quote("AAA", depth=True, source="flat")


def test_a_failing_source_falls_over_to_the_next():
    first = Vendor("first", {"AAA": [quote("AAA", 11.0)]}, precision={"volume": "lot"})
    second = Vendor(
        "second",
        {"AAA": [quote("AAA", 11.1, amount=1110.0)]},
        precision={"amount": "float32", "bid_vol1": "lot", "turnover_rate": "1e-2"},
    )
    first.down = True
    result = client(first, second).quote("AAA")
    assert result.frame["source"].to_list() == ["second"]
    attempts = {a.source: a for a in result.receipt.attempts}
    assert attempts["first"].answered == 0 and "HTTP 503" in attempts["first"].errors[0]
    assert attempts["second"].answered == 1
    # bid_vol1 is not in a quote asked without depth, and turnover_rate is null:
    # the receipt speaks only of values the source gave.
    assert result.receipt.precision == {"amount": {"second": "float32"}}


def test_each_symbol_goes_to_a_source_that_covers_it_and_the_unanswered_are_named():
    main = Vendor("main", {"AAA": [quote("AAA", 11.0)]}, covers={"AAA", "CCC"})
    other = Vendor("other", {"BBB": [quote("BBB", 9.0)]})
    result = client(main, other).quote(["AAA", "BBB", "CCC"])
    assert result.frame.select("symbol", "source").rows() == [("AAA", "main"), ("BBB", "other")]
    assert list(result.receipt.missing) == ["CCC"]
    assert "other" in result.receipt.missing["CCC"]
    assert not any("BBB" in url for url in main.sent)


def test_every_source_failing_raises_with_each_reason():
    first, second = Vendor("first", {}), Vendor("second", {"AAA": ["garbled"]})
    first.down = True
    with pytest.raises(RealtimeUnavailable) as caught:
        client(first, second).quote("AAA")
    message = str(caught.value)
    assert "first" in message and "HTTP 503" in message
    assert "second" in message and "unreadable body" in message
    assert [a.source for a in caught.value.attempts] == ["first", "second"]


def test_a_source_switched_off_is_skipped_and_the_next_one_answers():
    book = {"AAA": [quote("AAA", 11.0)]}
    off, on = Vendor("off", book), Vendor("on", book)
    off.disabled = "switched off"
    result = client(off, on).quote("AAA")
    assert result.frame["source"].to_list() == ["on"] and off.sent == []
    skipped, asked = result.receipt.attempts
    assert (skipped.source, skipped.asked, skipped.skipped) == ("off", 0, "switched off")
    assert skipped.errors == () and asked.answered == 1


def test_every_source_switched_off_says_so_however_often_it_is_asked():
    """Being off is not failing: it never becomes "resting after failed calls"."""
    first, second = Vendor("first", {}), Vendor("second", {})
    first.disabled = second.disabled = "switched off"
    rt = client(first, second)
    for source in ("auto", "auto", "auto", "auto", "first"):
        with pytest.raises(RealtimeUnavailable, match="first: switched off") as caught:
            rt.quote("AAA", source=source)
        assert {a.skipped for a in caught.value.attempts} == {"switched off"}
    assert first.sent == second.sent == []


def test_a_symbol_left_over_names_the_source_that_was_switched_off():
    off = Vendor("off", {"BBB": [quote("BBB", 9.0)]})
    off.disabled = "switched off"
    on = Vendor("on", {"AAA": [quote("AAA", 11.0)]}, covers={"AAA"})
    result = client(on, off).quote(["AAA", "BBB"])
    assert result.frame["symbol"].to_list() == ["AAA"]
    assert result.receipt.missing == {"BBB": "off: switched off"}


def test_a_quote_is_reused_for_its_ttl_and_the_age_is_reported():
    clock = Clock()
    vendor = Vendor("a", {"AAA": [quote("AAA", 11.0)], "BBB": [quote("BBB", 9.0)]})
    rt = client(vendor, clock=clock)
    rt.quote("AAA")
    clock.advance(0.5)
    again = rt.quote(["AAA", "BBB"])
    assert len(vendor.sent) == 2 and "AAA" not in vendor.sent[1]
    assert again.receipt.age == pytest.approx(0.5)
    clock.advance(1.0)
    rt.quote("AAA")
    assert len(vendor.sent) == 3


def test_a_source_that_keeps_failing_rests_and_is_asked_again_after_the_cooldown():
    clock = Clock()
    first = Vendor("first", {"AAA": [quote("AAA", 11.0)]})
    second = Vendor("second", {"AAA": [quote("AAA", 11.0)]})
    first.down = True
    rt = client(first, second, clock=clock, limits=Limits(quote_ttl=0.0))
    for _ in range(3):
        rt.quote("AAA")
    asked = len(first.sent)
    result = rt.quote("AAA")
    assert len(first.sent) == asked
    assert result.receipt.attempts[0].skipped.startswith("resting")
    clock.advance(31)
    first.down = False
    assert rt.quote("AAA").frame["source"].to_list() == ["first"]


def test_market_filters_sorts_and_reuses_the_board_snapshot():
    clock = Clock()
    vendor = Vendor(
        "a",
        {
            "AAA": [quote("AAA", 11.0)],
            "BBB": [quote("BBB", 9.0)],
            "CCC": [quote("CCC", 10.5)],
        },
    )
    rt = client(vendor, clock=clock)
    top = rt.market(sort="pct_change", top=2)
    assert top.frame["symbol"].to_list() == ["AAA", "CCC"]
    sent = len(vendor.sent)
    clock.advance(5)
    losers = rt.market(sort="pct_change", descending=False, where=pl.col("last") < 10.8)
    assert losers.frame["symbol"].to_list() == ["BBB", "CCC"]
    assert len(vendor.sent) == sent and losers.receipt.age == pytest.approx(5)
    clock.advance(6)
    rt.market()
    assert len(vendor.sent) > sent
    with pytest.raises(ValueError, match="no such column"):
        rt.market(sort="nope")


def test_caps_refuse_by_name():
    vendor = Vendor("a", {})
    rt = client(vendor, limits=Limits(max_symbols=2, watch_symbols=1))
    with pytest.raises(RealtimeLimitError, match="at most 2 symbols"):
        rt.quote(["A", "B", "C"])
    with pytest.raises(RealtimeLimitError, match="interval"):
        next(rt.watch("A", interval=1))
    with pytest.raises(RealtimeLimitError, match="at most 1 symbols"):
        next(rt.watch(["A", "B"]))
    with pytest.raises(UnknownSymbol, match="did you mean NOP"):
        rt.quote("nope")
    with pytest.raises(ValueError, match="unknown source"):
        rt.quote("A", source="b")


def test_watch_yields_everything_then_only_what_moved_and_stops_at_the_close():
    clock = Clock()
    market = Market()
    book = {"AAA": [quote("AAA", 11.0)], "BBB": [quote("BBB", 9.0)]}
    vendor = Vendor("a", book)
    rt = client(vendor, market=market, clock=clock)
    rounds = rt.watch(["AAA", "BBB"], interval=3)
    assert next(rounds).frame["symbol"].to_list() == ["AAA", "BBB"]
    book["BBB"] = [quote("BBB", 9.1)]
    assert next(rounds).frame["symbol"].to_list() == ["BBB"]
    assert clock.mono == pytest.approx(3)
    market.state = "closed"
    book["AAA"] = [quote("AAA", 11.2)]
    last = next(rounds)
    # The session's state moved for both, so both are news.
    assert last.frame["symbol"].to_list() == ["AAA", "BBB"]
    assert set(last.frame["session_state"]) == {"closed"}
    assert last.receipt.warnings and "closed" in last.receipt.warnings[0]
    assert next(rounds, None) is None


def test_watch_keeps_going_through_a_break():
    """A lunch break is not the close: the afternoon's moves still come."""
    clock = Clock()
    market = Market()
    book = {"AAA": [quote("AAA", 11.0)]}
    rt = client(Vendor("a", book), market=market, clock=clock)
    rounds = rt.watch(["AAA"], interval=3)
    next(rounds)
    market.state = "break"
    assert set(next(rounds).frame["session_state"]) == {"break"}
    market.state = "continuous"
    book["AAA"] = [quote("AAA", 11.5)]
    assert next(rounds).frame["last"].to_list() == [11.5]


def test_quotes_behind_the_session_or_stamped_long_ago_are_stale():
    old = NOON - timedelta(minutes=5)
    vendor = Vendor(
        "a",
        {
            "AAA": [quote("AAA", 11.0, quote_time=NOON.isoformat())],
            "BBB": [quote("BBB", 9.0, quote_time=old.isoformat())],
            "CCC": [quote("CCC", 9.0, session_date="2026-12-17")],
        },
    )
    frame = (
        client(vendor)
        .quote(["AAA", "BBB", "CCC"])
        .frame.with_columns(pl.col("quote_time").dt.convert_time_zone("UTC"))
    )
    assert frame["is_stale"].to_list() == [False, True, True]


def test_an_empty_minute_line_is_an_answer_and_a_failed_one_is_not():
    vendor = Vendor("a", {}, capabilities=("quote", "intraday"))
    empty = client(vendor).intraday("AAA")
    assert empty.frame.height == 0 and "minute" in empty.frame.columns
    vendor.down = True
    with pytest.raises(RealtimeUnavailable):
        client(vendor).intraday("AAA")


class PagedVendor(Vendor):
    """Trades in pages of two, newest page first, as a vendor would hand them out."""

    def requests(self, kind, symbols, options):
        (symbol,) = symbols
        return [
            Request(
                self.name,
                f"{kind}:{symbol}:0",
                f"fake://{self.name}/{kind}?symbols={symbol}&page=0",
                archive=False,
                cells=((kind, symbol),),
            )
        ]

    def transport(self, url, headers, timeout):
        self.sent.append(url)
        page = int(urllib.parse.parse_qs(urllib.parse.urlparse(url).query)["page"][0])
        rows = self.book["AAA"][page * 2 : page * 2 + 2]
        return Response(200, json.dumps(rows).encode())

    def following(self, kind, request, body, earlier):
        if not json.loads(body):
            return None
        page = len(earlier) + 1
        return Request(
            self.name,
            f"{kind}:AAA:{page}",
            f"fake://{self.name}/{kind}?symbols=AAA&page={page}",
            archive=False,
            cells=request.cells,
        )


def test_ticks_walk_every_page_and_keep_the_latest():
    trades = [
        {
            "symbol": "AAA",
            "time": f"2026-12-18T10:0{minute}:00",
            "price": 10.0 + minute,
            "volume": 1,
        }
        for minute in (4, 3, 2, 1, 0)
    ]
    vendor = PagedVendor("a", {"AAA": trades}, capabilities=("ticks",))
    result = client(vendor).ticks("AAA", last=2)
    assert result.frame["price"].to_list() == [13.0, 14.0]
    assert result.frame.schema["time"] == pl.Datetime("us", TZ)
    assert len(vendor.sent) == 4


def test_a_source_that_pages_is_still_asked_for_a_board_side_by_side():
    together = threading.Barrier(3, timeout=5)

    class Overlapping(PagedVendor):
        requests = Vendor.requests

        def transport(self, url, headers, timeout):
            together.wait()  # breaks, and fails the request, unless all three overlap
            return Vendor.transport(self, url, headers, timeout)

        def following(self, kind, request, body, earlier):
            return None

    book = {name: [quote(name, 1.0)] for name in ("AAA", "BBB", "CCC")}
    vendor = Overlapping("a", book, batch=1)
    policy = Policy("a", attempts=1, concurrency=3, transport=vendor.transport)
    asking = RealtimeClient(Market(), [vendor], Fetcher({"a": policy}))
    result = asking.market()
    assert result.frame["symbol"].to_list() == ["AAA", "BBB", "CCC"]
    assert result.receipt.attempts[0].errors == ()


class CountedVendor(Vendor):
    """Trades whose first answer says how many pages there are; ``broken`` fails one page."""

    broken: int | None = None

    def requests(self, kind, symbols, options):
        (symbol,) = symbols
        return [
            Request(
                self.name,
                f"{kind}:{symbol}:count",
                f"fake://{self.name}/{kind}?symbols={symbol}&count=1",
                archive=False,
                cells=((kind, symbol),),
            )
        ]

    def transport(self, url, headers, timeout):
        self.sent.append(url)
        query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
        rows = self.book[query["symbols"][0]]
        if "count" in query:
            return Response(200, json.dumps({"pages": (len(rows) + 1) // 2}).encode())
        page = int(query["page"][0])
        if page == self.broken:
            return Response(503, b"")
        return Response(200, json.dumps(rows[page * 2 : page * 2 + 2]).encode())

    def rest(self, kind, request, body, options):
        (symbol,) = [cell[1] for cell in request.cells]
        pages = json.loads(body)["pages"]
        first = 0 if options.get("last") is None else max(0, pages - options["last"] // 2 - 1)
        return [
            Request(
                self.name,
                f"{kind}:{symbol}:{page}",
                f"fake://{self.name}/{kind}?symbols={symbol}&page={page}",
                archive=False,
                cells=request.cells,
            )
            for page in range(first, pages)
        ]

    def parse(self, kind, request, body, session):
        rows = json.loads(body)
        return pl.DataFrame(rows) if isinstance(rows, list) and rows else pl.DataFrame()


def trade(minute, price):
    return {"symbol": "AAA", "time": f"2026-12-18T10:0{minute}:00", "price": price, "volume": 1}


def test_a_first_answer_that_counts_the_pages_gets_them_all():
    trades = [trade(minute, 10.0 + minute) for minute in range(5)]
    vendor = CountedVendor("a", {"AAA": trades}, capabilities=("ticks",))
    result = client(vendor).ticks("AAA")
    assert result.frame["price"].to_list() == [10.0, 11.0, 12.0, 13.0, 14.0]
    assert len(vendor.sent) == 4  # the count, then three pages
    latest = CountedVendor("b", {"AAA": trades}, capabilities=("ticks",))
    assert client(latest).ticks("AAA", last=2).frame["price"].to_list() == [13.0, 14.0]
    assert len(latest.sent) == 3  # the count, then only the last two pages


def test_a_page_that_fails_hands_the_symbol_to_the_next_source():
    trades = [trade(minute, 10.0 + minute) for minute in range(5)]
    broken = CountedVendor("a", {"AAA": trades}, capabilities=("ticks",))
    broken.broken = 1
    backup = Vendor("b", {"AAA": trades[:1]}, capabilities=("ticks",))
    result = client(broken, backup).ticks("AAA")
    assert result.frame["source"].to_list() == ["b"]
    attempts = {a.source: a for a in result.receipt.attempts}
    assert attempts["a"].answered == 0 and "503" in attempts["a"].errors[0]


def test_pages_handed_out_newest_first_keep_the_order_of_rows_stamped_alike():
    # Five trades in one minute, told apart only by their order.
    trades = [trade(0, price) for price in (14.0, 13.0, 12.0, 11.0, 10.0)]
    vendor = PagedVendor("a", {"AAA": trades}, capabilities=("ticks",))
    vendor.pages_newest_first = True  # type: ignore[attr-defined]
    # Page 0 holds the newest two, oldest first within the page, as TDX does.
    vendor.book["AAA"] = [trades[1], trades[0], trades[3], trades[2], trades[4]]
    result = client(vendor).ticks("AAA")
    assert result.frame["price"].to_list() == [10.0, 11.0, 12.0, 13.0, 14.0]


def test_a_session_state_outside_the_list_is_refused():
    with pytest.raises(ValueError, match="unknown session state"):
        Session(DAY, "lunch")
