"""TDX intraday bars (``minute_bars``, ``minute_bars_5m`` …) on the core source protocol.

The command is the stock K-line one (``GetSecurityBarsCmd``) with an intraday
category, paged back from the newest bar like the daily fetch: a page holds up
to 800 bars and is named by its offset. Each symbol is one driven answer
(:meth:`MinuteBars.answer`) that walks ``history_window.window_pages``,
unchanged, with every page sent through the core fetcher: paced, retried once
on a fresh connection, and archived as the exact frame when configured.

What the server *keeps*: measured 2026-08-01, a standard host serves 22,800
1-minute bars (95 trading days) and 23,568 5-minute bars (491 days) per symbol,
uniformly across exchanges and liquidity. There is no deeper free source, so a
window older than that returns nothing rather than less — callers must treat
the horizon as a contract, not as a gap to retry.

Bars are labelled by their CLOSING minute: 09:31 is the first bar of the
session and covers 09:30–09:31, and 15:00 carries the closing auction.

``volume`` needs no conversion. TDX's daily K is 手, but intraday bars off the
same parser are already 股 (600519 1m bar vol=59,700 against amount=88,977,784
at ~1490 → 59,716 shares). See :mod:`cnequity.domain.units`.

**A single minute's volume is not reproducible; the day's total is.** Fetching
the same settled window twice returns different ``volume``/``amount`` for ~0.6%
of bars (measured: 257 of 43,920 over 40 symbols × 5 sessions). It is boundary
attribution, not corruption — a trade sitting on a minute edge lands either
side depending on when the server aggregated, and the neighbour compensates
exactly: across all 183 symbol-days in that sample the daily volume totals were
identical and the amount totals matched to 0.00e+00 relative. This is a
property of the source, unrelated to concurrency — two *serial* fetches
disagreed more (435 rows) than a serial and a threaded one did (181).

Threads, one TDX connection each (``Session``), rather than the daily path's
process pool: the wire client is pure Python (the vendored tdxpy), so a thread
blocked on a socket waits on its own timeout without holding the GIL (measured
2026-11-26: a silent peer timed out at 1.5 s while the main thread ran on).
"""

from __future__ import annotations

import logging
import math
import struct
import threading
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, time

import polars as pl

from cnequity.adapters.numeric import finite_int64
from cnequity.adapters.tdx_protocol._decode import decoded_quantity_or_none
from cnequity.domain.market_profile import EXCHANGES, serves
from cnequity.domain.market_time import CONTINUOUS_SESSION_MINUTES
from cnequity.sources import tdx
from equitylake_core.source import Fetcher, FetchError, ReplayFetcher, Request, gather

logger = logging.getLogger(__name__)

#: Bars per page: the most the command returns.
PAGE_SIZE = 800
#: How deep an unbounded walk may go, in pages.
MAX_PAGES = 1000

# frequency → (category, bars per full session). The label is what lands in
# the ``frequency`` column and what the CLI accepts.
_MINUTES_PER_SESSION = sum(end - start for start, end in CONTINUOUS_SESSION_MINUTES)
FREQUENCIES: dict[str, tuple[int, int]] = {
    frequency: (category, _MINUTES_PER_SESSION // int(frequency[:-1]))
    for frequency, category in {"1m": 8, "5m": 0, "15m": 1, "30m": 2, "60m": 3}.items()
}

# Continuous-trading windows, as closing-minute labels. A bar at exactly 11:30
# or 15:00 is the last of its half-session; 13:00 is not a bar (13:01 is).
#
# The 13:00 exclusion is not pedantry: the source really does emit bars there.
# 162107.SZ, a barely-traded LOF, returns a 13:00-labelled bar on days it did
# not trade, with zero volume and a stale close carried forward — padding, not
# a tradable minute. An actively traded name emits none (600519 over 2,400 bars
# checked, zero). Keeping them would put a phantom bar in every gap check and
# skew any resampling that assumes fixed bar counts.
SESSIONS: tuple[tuple[time, time], ...] = tuple(
    (time(*divmod(start + 1, 60)), time(*divmod(end, 60)))
    for start, end in CONTINUOUS_SESSION_MINUTES
)

EMPTY_SCHEMA = {
    "symbol": pl.Utf8,
    "trade_date": pl.Date,
    "bar_time": pl.Datetime(time_unit="us"),
    "frequency": pl.Utf8,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Int64,
    "amount": pl.Float64,
}
_MARKETS = {"SH": 1, "SZ": 0, "BJ": 2}


def bars_per_session(frequency: str) -> int:
    return FREQUENCIES[frequency][1]


def category_for(frequency: str) -> int:
    try:
        return FREQUENCIES[frequency][0]
    except KeyError:
        raise ValueError(
            f"unsupported intraday frequency {frequency!r} (known: {', '.join(FREQUENCIES)})"
        ) from None


def in_session(stamp: datetime) -> bool:
    """Whether *stamp* is a legal closing-minute label for an A-share session."""
    clock = stamp.time()
    return any(lo <= clock <= hi for lo, hi in SESSIONS)


def pages_for_window(frequency: str, trading_days: int) -> int:
    """Pages needed to cover *trading_days* — the walk's upper bound.

    One extra page: the window rarely aligns to a page boundary, and stopping a
    page early silently truncates the oldest day.
    """
    per_day = bars_per_session(frequency)
    return max(1, -(-trading_days * per_day // PAGE_SIZE) + 1)


def page_request(dataset: str, symbol: str, frequency: str, offset: int) -> Request:
    """The page of *symbol*'s *frequency* bars that starts *offset* bars back from the newest."""
    from cnequity.adapters.tdx_protocol._wire.parser.std.get_security_bars import (
        GetSecurityBarsCmd,
    )

    code, _, exch = symbol.partition(".")
    market = _MARKETS.get(exch, 0)
    command = GetSecurityBarsCmd(None)
    command.setParams(category_for(frequency), market, code, offset, PAGE_SIZE)
    return Request(
        tdx.SOURCE,
        f"{dataset}:{frequency}:{symbol}:{offset}",
        f"tdx://bars/{frequency}/{market}/{code}?start={offset}",
        params=(("symbol", symbol), ("frequency", frequency), ("start", str(offset))),
        body=bytes(command.send_pkg),
    )


def _param(request: Request, name: str) -> str:
    return dict(request.params)[name]


def records(request: Request, frame: bytes) -> list[dict]:
    """The bars a response *frame* holds; :class:`FetchError` if it cannot be read."""
    from cnequity.adapters.tdx_protocol._wire.parser.std.get_security_bars import (
        GetSecurityBarsCmd,
    )

    body = tdx.body_of(request, frame)
    command = GetSecurityBarsCmd(None)
    command.category = category_for(_param(request, "frequency"))
    try:
        return list(command.parseResponse(body) or [])
    except (struct.error, IndexError, ValueError) as exc:
        raise FetchError(request, f"unreadable bars body: {exc}") from None


def _parse_stamp(row: dict) -> datetime | None:
    """Bar timestamp from a wire row, preferring the decoded integer fields.

    The parser emits both the components and a formatted ``datetime`` string;
    the components avoid a reparse and are what the string is built from.
    """
    try:
        return datetime(
            int(row["year"]),
            int(row["month"]),
            int(row["day"]),
            int(row["hour"]),
            int(row["minute"]),
        )
    except (KeyError, TypeError, ValueError):
        pass
    raw = row.get("datetime")
    if not raw:
        return None
    try:
        return datetime.strptime(str(raw)[:16], "%Y-%m-%d %H:%M")
    except ValueError:
        return None


def _rows_to_dicts(
    rows: list[dict],
    sym: str,
    frequency: str,
    start: date,
    end: date,
) -> tuple[list[dict], int]:
    """Convert one page. Returns (in-window rows, count dropped as off-session)."""
    out: list[dict] = []
    off_session = 0
    for row in rows:
        stamp = _parse_stamp(row)
        if stamp is None:
            continue
        trade_date = stamp.date()
        if trade_date < start or trade_date > end:
            continue
        # A bar outside the continuous-trading windows is a decode error, not a
        # tradable minute — keeping it would silently corrupt any resampling
        # and any bar-count gap check built on top.
        if not in_session(stamp):
            off_session += 1
            continue
        try:
            open_ = float(row.get("open", 0))
            high = float(row.get("high", 0))
            low = float(row.get("low", 0))
            close = float(row.get("close", 0))
            volume = decoded_quantity_or_none(row.get("volume", row.get("vol")))
            amount = decoded_quantity_or_none(row.get("amount"))
            if volume is None or amount is None:
                continue
        except (TypeError, ValueError, OverflowError):
            continue
        if not all(math.isfinite(value) for value in (open_, high, low, close, volume, amount)):
            continue
        # TDX occasionally pads a no-quote minute with an all-zero OHLC row.
        # A positive stale close with zero volume is retained (it carries the
        # suspension state), but a zero price is not a usable market print and
        # would poison downstream resampling and price validation.
        if any(value <= 0 for value in (open_, high, low, close)):
            continue
        try:
            volume_int = finite_int64(volume, minimum=0)
        except ValueError:
            continue
        out.append(
            {
                "symbol": sym,
                "trade_date": trade_date,
                "bar_time": stamp,
                "frequency": frequency,
                "open": open_,
                "high": high,
                "low": low,
                "close": close,
                "volume": volume_int,
                "amount": amount,
            }
        )
    return out, off_session


class _WalkError(RuntimeError):
    """``window_pages`` refused the walk (limit, repeat, order, moved tip)."""


class MinuteBars:
    """The core ``Source`` for *symbols*' *frequency* bars in [*start*, *end*].

    ``max_pages`` bounds the walk for callers that know the horizon; without it
    the walk still ends on a short page or on reaching *start*. A backfill
    seeks to *end* before reading consecutive pages. ``require_complete`` makes
    reaching the cap before *start* a failure instead of a plausible prefix.
    """

    def __init__(
        self,
        dataset: str,
        frequency: str,
        start: date,
        end: date,
        symbols: Sequence[str],
        *,
        backfill: bool = False,
        max_pages: int | None = None,
        require_complete: bool = False,
        on_page: Callable[[], None] | None = None,
    ):
        category_for(frequency)
        self.dataset, self.frequency = dataset, frequency
        self.start, self.end, self.symbols = start, end, list(symbols)
        self.backfill, self.max_pages = backfill, max_pages
        self.require_complete, self.on_page = require_complete, on_page
        self.off_session: dict[str, int] = {}
        self._beat = threading.Lock()

    def plan(self, gaps: pl.DataFrame) -> list[Request]:
        return [page_request(self.dataset, s, self.frequency, 0) for s in self.symbols]

    def answer(self, fetcher: Fetcher, request: Request) -> list[tuple[Request, bytes]]:
        from cnequity.adapters.tdx_protocol.history_window import window_pages

        symbol, frequency = _param(request, "symbol"), self.frequency
        exch = symbol.partition(".")[2]
        if exch in EXCHANGES and not serves("tdx_intraday", symbol):
            # TDX has no Beijing intraday route and there is no fallback, so
            # say so rather than return an empty answer that reads as "no trading".
            raise FetchError(request, f"{symbol}: TDX serves no Beijing-exchange intraday bars")

        def fetch(offset: int) -> tuple[Request, bytes, list[dict]]:
            if self.on_page is not None:
                # The manifest heartbeat writes to SQLite; one lane at a time.
                with self._beat:
                    self.on_page()
            page = page_request(self.dataset, symbol, frequency, offset)
            frame = fetcher.fetch(page)
            return page, frame, records(page, frame)

        bounded = self.max_pages is not None
        limit = (
            f"TDX {frequency} page limit {self.max_pages} reached for {symbol} "
            f"before reaching window start {self.start}"
            if bounded
            else f"TDX {frequency} pagination exceeded {MAX_PAGES} pages for {symbol}"
        )
        try:
            pages = list(
                window_pages(
                    fetch,
                    lambda page: [_parse_stamp(row) for row in page[2]],
                    self.start,
                    self.end,
                    page_size=PAGE_SIZE,
                    page_limit=self.max_pages if bounded else MAX_PAGES,
                    seek=self.backfill,
                    strict_limit=not bounded or self.require_complete,
                    detect_repeats=not bounded,
                    error=_WalkError,
                    label=f"TDX {frequency} for {symbol}",
                    limit_message=limit,
                )
            )
        except _WalkError as exc:
            raise FetchError(request, str(exc)) from None
        return [(page, frame) for page, frame, _ in pages]

    def parse(self, request: Request, frame: bytes) -> pl.DataFrame:
        symbol = _param(request, "symbol")
        rows, off = _rows_to_dicts(
            records(request, frame), symbol, self.frequency, self.start, self.end
        )
        if off:
            self.off_session[symbol] = self.off_session.get(symbol, 0) + off
        return pl.DataFrame(rows, schema=EMPTY_SCHEMA) if rows else pl.DataFrame()


def archive_for(config, dataset: str):
    """Where answers are kept: the raw archive, without a run capture, when configured.

    Off unless ``[raw_archive]`` names the dataset: a weekly full-market sweep
    is about 44,000 frames (~450 MB), and TDX frames are already compressed.
    """
    if config is None or not hasattr(config, "meta_root"):
        return None
    if not config.should_archive_raw(dataset):
        return None
    from cnequity.sources.archive import PayloadArchive
    from cnequity.storage.raw_archive import RawPayloadArchive

    kept = RawPayloadArchive(
        config.meta_root,
        enabled=True,
        datasets=[dataset],
        compression=getattr(config, "raw_archive_compression", "gzip"),
        max_payload_bytes=getattr(config, "raw_archive_max_payload_bytes", None),
    )
    return PayloadArchive(kept, dataset, source=tdx.SOURCE)


def _finish(source: MinuteBars, rows: pl.DataFrame) -> pl.DataFrame:
    for symbol, count in sorted(source.off_session.items()):
        logger.warning(
            "%s %s: dropped %d bar(s) outside trading sessions", symbol, source.frequency, count
        )
    if rows.is_empty():
        return pl.DataFrame(schema=EMPTY_SCHEMA)
    return (
        rows.cast(EMPTY_SCHEMA)
        .unique(subset=["symbol", "trade_date", "bar_time", "frequency"], keep="last")
        .sort(["symbol", "bar_time"])
    )


def _dataset_for(frequency: str) -> str:
    from cnequity.domain.datasets import intraday_datasets

    return intraday_datasets().get(frequency, f"minute_bars_{frequency}")


def fetch_minute_bars(
    symbols: list[str],
    start: date,
    end: date,
    *,
    frequency: str = "1m",
    rate_limit=None,
    backfill: bool = False,
    config=None,
    on_heartbeat: Callable[[], None] | None = None,
    max_pages: int | None = None,
    require_complete: bool = False,
    workers: int = 1,
) -> tuple[pl.DataFrame, list[str]]:
    """Intraday bars for *symbols*; returns ``(frame, failed_symbols)``.

    A symbol that fails does not fail the call — with hundreds of symbols and a
    per-symbol walk, one bad code must not cost every other one. *workers*
    threads send at once, each on its own connection; the shared TDX limiter
    still paces every packet, so threads only stop idling on latency. One
    connection is opened up front, so a source that is down fails the call
    (``TdxSourceError``) instead of failing every symbol in turn.

    No mock path: ``minute_bars`` is opt-in and empty by default, so a
    fabricated intraday series would buy nothing and could be mistaken for a
    real 240-bar session.
    """
    from cnequity.adapters.tdx_protocol.client import TdxSourceError, reset_tdx_server_cache

    if not symbols:
        return pl.DataFrame(schema=EMPTY_SCHEMA), []
    dataset = _dataset_for(frequency)
    source = MinuteBars(
        dataset,
        frequency,
        start,
        end,
        symbols,
        backfill=backfill,
        max_pages=max_pages,
        require_complete=require_complete,
        on_page=on_heartbeat,
    )
    lanes = max(1, min(int(workers), len(symbols)))
    with tdx.Session(config, rate_limit=rate_limit) as session:
        try:
            session.open()
        except Exception as exc:
            reset_tdx_server_cache()
            raise TdxSourceError(f"{dataset}: TDX connection failed: {exc}") from exc
        fetcher = Fetcher(
            {tdx.SOURCE: session.policy(concurrency=lanes)}, archive=archive_for(config, dataset)
        )
        got = gather(fetcher, source, pl.DataFrame())
    failed = []
    for failure in got.failed:
        symbol = _param(failure.request, "symbol")
        logger.warning("%s failed for %s: %s", frequency, symbol, failure)
        failed.append(symbol)
    return _finish(source, got.rows), failed


def replay(
    dataset: str,
    frequency: str,
    start: date,
    end: date,
    answers: Mapping[str, Sequence[bytes]],
    **walk,
) -> pl.DataFrame:
    """The bars saved answers hold (request key → frames in capture order), parsed offline."""
    symbols = sorted({key.split(":")[2] for key in answers})
    source = MinuteBars(dataset, frequency, start, end, symbols, **walk)
    return _finish(source, gather(ReplayFetcher(answers), source, pl.DataFrame()).rows)
