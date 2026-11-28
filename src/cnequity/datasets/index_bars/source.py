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
import struct
from collections.abc import Mapping, Sequence
from datetime import date

import polars as pl

from cnequity.sources import tdx
from equitylake_core.source import Fetcher, FetchError, ReplayFetcher, Request, gather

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

#: Bars per page: the most the command returns.
PAGE_SIZE = 800
#: How deep a walk may go, in pages; the wire's 16-bit offset stops it sooner.
MAX_PAGES = 1000
#: Rounds over the symbols still missing, each on a newly chosen server.
ROTATIONS = 3
_DAILY = 9
_MARKETS = {"SH": 1, "SZ": 0}


def symbols() -> list[str]:
    return [f"{code}.{exch}" for code, exch in INDEX_SYMBOLS]


def page_request(symbol: str, offset: int) -> Request:
    """The page of *symbol*'s daily bars that starts *offset* bars back from the newest."""
    from cnequity.adapters.tdx_protocol._wire.parser.std.get_index_bars import GetIndexBarsCmd

    code, _, exch = symbol.partition(".")
    market = _MARKETS[exch]
    command = GetIndexBarsCmd(None)
    command.setParams(_DAILY, market, code, offset, PAGE_SIZE)
    return Request(
        tdx.SOURCE,
        f"{DATASET}:{symbol}:{offset}",
        f"tdx://index_bars/{market}/{code}?start={offset}",
        params=(("symbol", symbol), ("start", str(offset))),
        body=bytes(command.send_pkg),
    )


def symbol_of(request: Request) -> str:
    return dict(request.params)["symbol"]


def records(request: Request, frame: bytes) -> list[dict]:
    """The bars a response *frame* holds; :class:`FetchError` if it cannot be read."""
    from cnequity.adapters.tdx_protocol._wire.parser.std.get_index_bars import GetIndexBarsCmd

    body = tdx.body_of(request, frame)
    command = GetIndexBarsCmd(None)
    command.category = _DAILY
    try:
        return list(command.parseResponse(body) or [])
    except (struct.error, IndexError, ValueError) as exc:
        raise FetchError(request, f"unreadable index bars body: {exc}") from None


class _WalkError(RuntimeError):
    """``window_pages`` refused the walk (out of order, repeated, moved tip)."""


class IndexBars:
    """The core ``Source`` for *symbols*' bars in [*start*, *end*]."""

    def __init__(self, start: date, end: date, *, backfill: bool, names: Sequence[str]):
        self.start, self.end, self.backfill = start, end, backfill
        self.names = list(names)

    def plan(self, gaps: pl.DataFrame) -> list[Request]:
        return [page_request(symbol, 0) for symbol in self.names]

    def answer(self, fetcher: Fetcher, request: Request) -> list[tuple[Request, bytes]]:
        from cnequity.adapters.tdx_protocol.bars import _page_dates
        from cnequity.adapters.tdx_protocol.history_window import window_pages

        symbol = symbol_of(request)

        def fetch(offset: int) -> tuple[Request, bytes, pl.DataFrame]:
            page = page_request(symbol, offset)
            frame = fetcher.fetch(page)
            return page, frame, pl.DataFrame(records(page, frame))

        try:
            pages = list(
                window_pages(
                    fetch,
                    lambda page: _page_dates(page[2]),
                    self.start,
                    self.end,
                    page_size=PAGE_SIZE,
                    page_limit=MAX_PAGES,
                    seek=self.backfill,
                    strict_limit=True,
                    detect_repeats=True,
                    error=_WalkError,
                    label=f"TDX bars for {symbol}",
                    limit_message=f"TDX bars pagination exceeded {MAX_PAGES} pages for {symbol}",
                )
            )
        except _WalkError as exc:
            raise FetchError(request, str(exc)) from None
        return [(page, frame) for page, frame, _ in pages]

    def parse(self, request: Request, frame: bytes) -> pl.DataFrame:
        from cnequity.adapters.tdx_protocol.bars import _parse_bar_rows

        rows = records(request, frame)
        if not rows:
            return pl.DataFrame()
        for row in rows:
            row.setdefault("volume", row.get("vol"))
        parsed = _parse_bar_rows(
            pl.DataFrame(rows), symbol_of(request), self.start, self.end, volume_in_lots=False
        )
        return pl.DataFrame(parsed) if parsed else pl.DataFrame()


def archive_for(config):
    """Where answers are kept: the raw archive, without a run capture, when configured.

    Off unless ``[raw_archive]`` names the dataset; on, a daily run keeps about
    eight frames (some 150 KB), a backfill a few per index and year.
    """
    if config is None or not hasattr(config, "meta_root"):
        return None
    if not config.should_archive_raw(DATASET):
        return None
    from cnequity.sources.archive import PayloadArchive
    from cnequity.storage.raw_archive import RawPayloadArchive

    kept = RawPayloadArchive(
        config.meta_root,
        enabled=True,
        datasets=[DATASET],
        compression=getattr(config, "raw_archive_compression", "gzip"),
        max_payload_bytes=getattr(config, "raw_archive_max_payload_bytes", None),
    )
    return PayloadArchive(kept, DATASET, source=tdx.SOURCE)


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
    from cnequity.adapters.tdx_protocol.client import (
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
    archive = archive_for(config)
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
