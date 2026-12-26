"""Benchmark index daily bars from TDX, on the core source protocol.

Eight indices (``INDEX_SYMBOLS``) are read with TDX's index K-line command
(``GetIndexBarsCmd``, category 9), never the stock one, which mis-decodes
index dates (399001.SZ). A page holds up to 800 bars counted back from the
newest, so a page is named by its offset, and an offset means something only
for the walk that asked it: a new session shifts every page by one bar.

That is why a symbol's pages are one driven answer (:meth:`IndexBars.answer`)
rather than a list planned ahead: the walk reads offset 0, and in a backfill
brackets and bisects the offsets to the window before reading it in order;
once it has jumped, page 0 is asked again, and a tip that moved fails the
symbol rather than splice two positions of history. The walk is
``history_window.window_pages``, unchanged; only its pages now go through the
core fetcher, so each is paced, retried on a fresh connection and archived as
the exact frame the server sent.

The index ``vol`` keeps the value TDX sent: it does not reconcile against the
constituents' shares at any power of 100 (000001.SH: the index amount is 77% of
the SH stock-sum amount, the volumes about 300x apart), so scaling it on a
guess would only move the break.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from datetime import date

import polars as pl

from cnequity.sources import tdx, tdx_bars
from cnequity.sources.archive import kept_archive
from cnequity.sources.tdx_bars import MARKETS, MAX_PAGES, symbol_of
from equitylake_core.source import Fetcher, ReplayFetcher, Request, gather

logger = logging.getLogger(__name__)

DATASET = "index_bars"

INDEX_SYMBOLS = [
    ("000001", "SH"),
    ("399001", "SZ"),
    ("399006", "SZ"),
    ("000688", "SH"),
    ("000016", "SH"),
    ("000300", "SH"),
    ("000905", "SH"),
    ("000852", "SH"),
]

#: Rounds over the symbols still missing, each on a newly chosen server.
ROTATIONS = 3


def symbols() -> list[str]:
    return [f"{code}.{exch}" for code, exch in INDEX_SYMBOLS]


def page_request(symbol: str, offset: int) -> Request:
    """The page of *symbol*'s daily bars that starts *offset* bars back from the newest."""
    market = MARKETS[symbol.partition(".")[2]]
    return tdx_bars.page_request(
        f"{DATASET}:{symbol}", "index_bars", symbol, offset, market=market, index=True
    )


def records(request: Request, frame: bytes) -> list[dict]:
    """The bars a response *frame* holds; :class:`FetchError` if it cannot be read."""
    return tdx_bars.records(request, frame, index=True)


class IndexBars:
    """The core ``Source`` for *symbols*' bars in [*start*, *end*]."""

    def __init__(self, start: date, end: date, *, backfill: bool, names: Sequence[str]):
        self.start, self.end, self.backfill = start, end, backfill
        self.names = list(names)

    def plan(self, gaps: pl.DataFrame) -> list[Request]:
        return [page_request(symbol, 0) for symbol in self.names]

    def answer(self, fetcher: Fetcher, request: Request) -> list[tuple[Request, bytes]]:
        from cnequity.datasets.daily_bars.tdx import _page_dates

        symbol = symbol_of(request)

        def fetch(offset: int) -> tuple[Request, bytes, pl.DataFrame]:
            page = page_request(symbol, offset)
            frame = fetcher.fetch(page)
            return page, frame, pl.DataFrame(records(page, frame))

        pages = tdx_bars.walk(
            request,
            fetch,
            lambda page: _page_dates(page[2]),
            self.start,
            self.end,
            seek=self.backfill,
            label=f"TDX bars for {symbol}",
            limit_message=f"TDX bars pagination exceeded {MAX_PAGES} pages for {symbol}",
        )
        return [(page, frame) for page, frame, _ in pages]

    def parse(self, request: Request, frame: bytes) -> pl.DataFrame:
        from cnequity.datasets.daily_bars.tdx import _parse_bar_rows

        rows = records(request, frame)
        if not rows:
            return pl.DataFrame()
        for row in rows:
            row.setdefault("volume", row.get("vol"))
        parsed = _parse_bar_rows(
            pl.DataFrame(rows), symbol_of(request), self.start, self.end, volume_in_lots=False
        )
        return pl.DataFrame(parsed) if parsed else pl.DataFrame()


def _finish(frames: Sequence[pl.DataFrame]) -> pl.DataFrame:
    rows = [frame for frame in frames if not frame.is_empty()]
    if not rows:
        return pl.DataFrame()
    return (
        pl.concat(rows, how="diagonal_relaxed")
        .unique(subset=["symbol", "trade_date"], keep="last")
        .sort(["symbol", "trade_date"])
        .with_columns(pl.lit("1d").alias("frequency"))
    )


def fetch_index_bars(
    start: date,
    end: date,
    *,
    config=None,
    backfill: bool = False,
    allow_mock: bool = False,
    rate_limit=None,
) -> pl.DataFrame:
    """The indices' bars in [*start*, *end*], as many as TDX gave.

    A symbol that fails or comes back empty is asked again on another server,
    up to ``ROTATIONS`` rounds; whatever is still missing is left to the
    step, which records it as owed. Only no rows at all raises.
    """
    from cnequity.sources.tdx_protocol.client import (
        _MOCK_SHORT_CIRCUIT,
        _fail_or_mock,
        _mock_bars,
        reset_tdx_server_cache,
    )

    names = symbols()

    def mock() -> pl.DataFrame:
        return _mock_bars(names, start, end).with_columns(pl.lit("1d").alias("frequency"))

    if allow_mock:
        return _fail_or_mock(DATASET, _MOCK_SHORT_CIRCUIT, True, mock())
    archive = kept_archive(config, DATASET, source=tdx.SOURCE, when="listed")
    frames: list[pl.DataFrame] = []
    pending = list(names)
    reason = "TDX returned no index bars"
    for attempt in range(1, ROTATIONS + 1):
        source = IndexBars(start, end, backfill=backfill, names=pending)
        with tdx.Session(config, rate_limit=rate_limit) as session:
            got = gather(
                Fetcher({tdx.SOURCE: session.policy()}, archive=archive), source, pl.DataFrame()
            )
        frames.append(got.rows)
        answered = set(got.rows["symbol"].to_list()) if not got.rows.is_empty() else set()
        for failure in got.failed:
            logger.warning("TDX index bars failed for %s: %s", symbol_of(failure.request), failure)
            reason = f"TDX fetch failed: {failure}"
        pending = [symbol for symbol in pending if symbol not in answered]
        if not pending:
            break
        reset_tdx_server_cache()
        logger.warning(
            "index bars attempt %d/%d left %s; rotating server",
            attempt,
            ROTATIONS,
            ", ".join(pending),
        )
    out = _finish(frames)
    if out.is_empty():
        return _fail_or_mock(DATASET, reason, False, mock())
    return out


def replay(
    start: date, end: date, answers: Mapping[str, Sequence[bytes]], *, backfill: bool = False
) -> pl.DataFrame:
    """The bars saved answers hold for [*start*, *end*] (request key → frames in capture order)."""
    names = sorted({key.split(":")[1] for key in answers})
    source = IndexBars(start, end, backfill=backfill, names=names)
    return _finish([gather(ReplayFetcher(answers), source, pl.DataFrame()).rows])
