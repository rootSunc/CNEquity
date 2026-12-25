"""Daily bars from TDX's per-symbol K-line command, on the core source protocol.

The command is ``GetSecurityBarsCmd`` with the daily category (9), paged back
from the newest bar: a page holds up to 800 bars and is named by its offset.
Each symbol is one driven answer (:meth:`DailyBars.answer`) that walks
``history_window.window_pages`` unchanged — a backfill brackets and bisects to
its window, then asks page 0 again so two positions of the tip are never
spliced — with every page sent through the core fetcher: paced, retried once
on a fresh connection, and archived as the exact frame when configured.

TDX reports daily-K ``vol`` in 手; the lake stores 股 (see
:mod:`cnequity.domain.units`), so rows are multiplied by 100 here, at the
boundary. Measured over 12,182,204 curated rows, ``amount / close / vol`` had a
median of 100.000 before the conversion — a lot, not a share. Index bars are a
different command and keep TDX's own unit (``datasets/index_bars``).

A batch's symbols are walked several at once over one session, its share of the
in-flight cap among the daily lanes; each symbol has ``SYMBOL_TIMEOUT_SECONDS`` in all. Every socket read has its own timeout,
but a peer that trickles bytes can keep a read alive for as long as it likes,
so a symbol that runs past its time closes the batch's session — which
unblocks the read — and the batch's remaining symbols are left unresolved for
coverage validation and the fallback sources. The wire client is pure Python
(the vendored tdxpy), so the waiting thread never holds the GIL: measured
2026-11-26, a silent peer timed out at 1.5 s while the main thread ran on.
"""

from __future__ import annotations

import logging
import math
import struct
import threading
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import TimeoutError as _FutureTimeout
from datetime import date, datetime

import polars as pl

from cnequity.domain.numeric import finite_int64
from cnequity.domain.symbols import is_etf_symbol, parse_symbol
from cnequity.domain.units import lots_to_shares
from cnequity.sources import tdx
from cnequity.sources.tdx_protocol._decode import decoded_quantity_or_none
from equitylake_core.source import Fetcher, FetchError, ReplayFetcher, Request, Retry

logger = logging.getLogger(__name__)

DATASET = "daily_bars"
#: Bars per page: the most the command returns.
PAGE_SIZE = 800
#: How deep a walk may go, in pages; the wire's 16-bit offset stops it sooner.
MAX_PAGES = 1000
#: All the time one symbol's walk may take before its batch gives up on the connection.
SYMBOL_TIMEOUT_SECONDS = 30.0
_DAILY = 9
_MARKETS = {"SH": 1, "SZ": 0}


def _date_column(pdf: pl.DataFrame) -> str:
    return "datetime" if "datetime" in pdf.columns else "date"


def _coerce_date(val) -> date:
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    if hasattr(val, "date"):
        return val.date()
    if isinstance(val, str):
        return date.fromisoformat(val[:10])
    raise TypeError(f"unsupported bar date value: {val!r}")


def _page_dates(pdf: pl.DataFrame) -> list[date | None]:
    col = _date_column(pdf)
    if col not in pdf.columns:
        return [None] * len(pdf)
    dates = []
    for val in pdf[col]:
        try:
            dates.append(_coerce_date(val))
        except (TypeError, ValueError, OverflowError):
            dates.append(None)
    return dates


def _record_dates(raw_rows: Sequence[Mapping[str, object]]) -> list[date | None]:
    dates: list[date | None] = []
    for row in raw_rows:
        val = row.get("datetime", row.get("date"))
        try:
            dates.append(_coerce_date(val))
        except (TypeError, ValueError, OverflowError):
            dates.append(None)
    return dates


def _parse_bar_records(
    raw_rows: Sequence[Mapping[str, object]] | object,
    sym: str,
    start: date,
    end: date,
    *,
    volume_in_lots: bool = True,
) -> list[dict]:
    try:
        info = parse_symbol(sym)
    except ValueError:
        info = None
    etf = info is not None and is_etf_symbol(info.code, info.exchange)
    max_volume = (2**63 - 1) // 100 if volume_in_lots else 2**63 - 1
    rows: list[dict] = []
    for row in raw_rows:  # type: ignore[attr-defined]
        val = row.get("datetime", row.get("date"))
        try:
            td = _coerce_date(val)
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
        if td < start or td > end:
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
        try:
            raw_volume = finite_int64(volume, minimum=0, maximum=max_volume)
        except ValueError:
            continue
        # Lot-rounded volume can hide a fund's 1..99-share trade. Positive
        # turnover disproves zero trading; leave this key for another source
        # rather than publishing a false suspension bar or guessing shares.
        if raw_volume == 0 and amount > 0:
            continue
        # A fund that did not trade has no bar. TDX sometimes answers with a
        # flat NAV print (volume 0, amount 0); publishing it makes a quote out
        # of a price nobody traded at. Stock halt placeholders stay: a listed
        # share can sit a session with no print.
        if raw_volume == 0 and amount == 0 and etf:
            continue
        rows.append(
            {
                "symbol": sym,
                "trade_date": td,
                "open": open_,
                "high": high,
                "low": low,
                "close": close,
                "volume": lots_to_shares(raw_volume) if volume_in_lots else raw_volume,
                "amount": amount,
            }
        )
    return rows


def _parse_bar_rows(
    pdf: pl.DataFrame,
    sym: str,
    start: date,
    end: date,
    *,
    volume_in_lots: bool = True,
) -> list[dict]:
    return _parse_bar_records(
        pdf.iter_rows(named=True), sym, start, end, volume_in_lots=volume_in_lots
    )


def page_request(symbol: str, offset: int) -> Request:
    """The page of *symbol*'s daily bars that starts *offset* bars back from the newest.

    The market comes from the exchange suffix; anything but SH and SZ is asked
    as Beijing (market 2), which the protocol serves daily bars under.
    """
    from cnequity.sources.tdx_protocol._wire.parser.std.get_security_bars import (
        GetSecurityBarsCmd,
    )

    code, _, exch = symbol.partition(".")
    market = _MARKETS.get(exch, 2)
    command = GetSecurityBarsCmd(None)
    command.setParams(_DAILY, market, code, offset, PAGE_SIZE)
    return Request(
        tdx.SOURCE,
        f"{DATASET}:{symbol}:{offset}",
        f"tdx://bars/1d/{market}/{code}?start={offset}",
        params=(("symbol", symbol), ("start", str(offset))),
        body=bytes(command.send_pkg),
    )


def symbol_of(request: Request) -> str:
    return dict(request.params)["symbol"]


def records(request: Request, frame: bytes) -> list[dict]:
    """The bars a response *frame* holds; :class:`FetchError` if it cannot be read."""
    from cnequity.sources.tdx_protocol._wire.parser.std.get_security_bars import (
        GetSecurityBarsCmd,
    )

    body = tdx.body_of(request, frame)
    command = GetSecurityBarsCmd(None)
    command.category = _DAILY
    try:
        return list(command.parseResponse(body) or [])
    except (struct.error, IndexError, ValueError) as exc:
        raise FetchError(request, f"unreadable bars body: {exc}") from None


class _WalkError(RuntimeError):
    """``window_pages`` refused the walk (out of order, repeated, moved tip, too deep)."""


class DailyBars:
    """One symbol's daily bars in [*start*, *end*], walked and parsed."""

    def __init__(
        self,
        start: date,
        end: date,
        *,
        backfill: bool = False,
        on_page: Callable[[], None] | None = None,
        metrics: dict | None = None,
        on_unreadable: Callable[[], None] | None = None,
    ):
        self.start, self.end, self.backfill = start, end, backfill
        self.on_page, self.metrics = on_page, metrics
        self._lock = threading.Lock()  # symbols are walked on several threads
        #: Called before an unreadable page is asked again (``Session.replace_server``).
        self.on_unreadable = on_unreadable

    def _walk_pages(
        self, fetcher: Fetcher, request: Request
    ) -> list[tuple[Request, bytes, list[dict]]]:
        from cnequity.sources.tdx_protocol.history_window import window_pages

        symbol = symbol_of(request)

        def fetch(offset: int) -> tuple[Request, bytes, list[dict]]:
            if self.metrics is not None:
                with self._lock:
                    self.metrics["requests"] = int(self.metrics.get("requests", 0)) + 1
                    self.metrics["pages"] = int(self.metrics.get("pages", 0)) + 1
            page = page_request(symbol, offset)
            checked: list[tuple[bytes, list[dict]]] = []

            def readable(body: bytes) -> None:
                # A degraded server answers a count with no bars behind it.
                # Ask again elsewhere rather than on the same connection.
                try:
                    decoded = records(page, body)
                except FetchError as exc:
                    if self.on_unreadable is not None:
                        self.on_unreadable()
                    raise Retry(str(exc)) from None
                checked[:] = [(body, decoded)]

            frame = fetcher.fetch(page, check=readable)
            if checked and checked[0][0] is frame:
                decoded = checked[0][1]
            else:
                decoded = records(page, frame)
            return page, frame, decoded

        try:
            return list(
                window_pages(
                    fetch,
                    lambda page: _record_dates(page[2]),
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
                    on_page=self.on_page,
                )
            )
        except _WalkError as exc:
            raise FetchError(request, str(exc)) from None

    def answer(self, fetcher: Fetcher, request: Request) -> list[tuple[Request, bytes]]:
        return [(page, frame) for page, frame, _ in self._walk_pages(fetcher, request)]

    def fetch_rows(self, fetcher: Fetcher, request: Request) -> list[dict]:
        """Walk and parse *request*'s pages in one decode pass per page."""
        symbol = symbol_of(request)
        out: list[dict] = []
        for _page, _frame, decoded in self._walk_pages(fetcher, request):
            if decoded:
                out.extend(_parse_bar_records(decoded, symbol, self.start, self.end))
        return out

    def parse(self, request: Request, frame: bytes) -> list[dict]:
        rows = records(request, frame)
        if not rows:
            return []
        return _parse_bar_records(rows, symbol_of(request), self.start, self.end)


def archive_for(config):
    """Where answers are kept: the raw archive, without a run capture, when configured.

    Off unless ``[raw_archive]`` names ``daily_bars``: a daily sweep is a few
    hundred frames (about 8 MB), a backfill one or more per symbol and year.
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


def _quiet_closes(rows: list[dict], wanted: set[date]) -> dict[date, float]:
    """Keep only unambiguous flat zero prints, never a missing or rounded lot."""
    seen: set[date] = set()
    quiet: dict[date, float] = {}
    for row in rows:
        try:
            day = _coerce_date(row.get("datetime", row.get("date")))
        except (ValueError, TypeError, OverflowError):
            continue
        if day not in wanted:
            continue
        if day in seen:
            quiet.pop(day, None)
            continue
        seen.add(day)
        volume = decoded_quantity_or_none(row.get("volume", row.get("vol")))
        amount = decoded_quantity_or_none(row.get("amount"))
        if volume != 0 or amount != 0:
            continue
        try:
            prices = [float(row[k]) for k in ("open", "high", "low", "close")]
        except (KeyError, ValueError, TypeError, OverflowError):
            continue
        if len(set(prices)) == 1 and math.isfinite(prices[0]) and prices[0] > 0:
            quiet[day] = prices[0]
    return quiet


def confirm_quiet_funds(config, candidates: dict[str, dict[date, float]]) -> set[tuple[str, date]]:
    """Check exchange zero prints against the raw TDX page before bar filtering.

    Only recent gaps are candidates. A single page per fund suffices; if a
    symbol or date is absent the fetch has proved nothing about it.
    """
    confirmed: set[tuple[str, date]] = set()
    if not candidates or config.tdx_allow_mock or not config.sources.get("tdx_protocol", True):
        return confirmed
    with tdx.Session(config) as session:
        fetcher = Fetcher({tdx.SOURCE: session.policy()}, archive=archive_for(config))
        for symbol, closes in candidates.items():
            request = page_request(symbol, 0)
            try:
                page = records(request, fetcher.fetch(request))
            except (FetchError, OSError, RuntimeError, ValueError) as exc:
                logger.warning("TDX fund confirmation unavailable at %s: %s", symbol, exc)
                break
            for day, close in _quiet_closes(page, set(closes)).items():
                if close == closes[day]:
                    confirmed.add((symbol, day))
    return confirmed


def _rows(walk: DailyBars, fetcher: Fetcher, symbol: str) -> list[dict]:
    return walk.fetch_rows(fetcher, page_request(symbol, 0))


def fetch_daily_bars(
    symbols: list[str],
    start: date,
    end: date,
    *,
    rate_limit=None,
    allow_mock: bool = False,
    backfill: bool = False,
    config=None,
    on_heartbeat: Callable[[], None] | None = None,
    metrics: dict | None = None,
) -> pl.DataFrame:
    """Daily bars for *symbols* in [*start*, *end*], over one session for the batch.

    A symbol that fails is logged and left out, so coverage validation narrows
    the retry and failover scope to it; one that runs past its time leaves it
    and every later symbol out. Only no rows at all raises (``TdxSourceError``).
    """
    from cnequity.sources.tdx_protocol.client import (
        _MOCK_SHORT_CIRCUIT,
        _fail_or_mock,
        _mock_bars,
        reset_tdx_server_cache,
    )

    if allow_mock:
        return _fail_or_mock(DATASET, _MOCK_SHORT_CIRCUIT, True, _mock_bars(symbols, start, end))
    session = tdx.Session(config, rate_limit=rate_limit, metrics=metrics)
    beating = threading.Lock()

    def beat() -> None:
        # The heartbeat writes to the manifest, so walks take turns at it.
        if on_heartbeat is not None:
            with beating:
                on_heartbeat()

    walk = DailyBars(
        start,
        end,
        backfill=backfill,
        on_page=beat,
        metrics=metrics,
        on_unreadable=session.replace_server,
    )
    fetcher = Fetcher({tdx.SOURCE: session.policy()}, archive=archive_for(config))
    lanes = config.tdx_daily_worker_count() if config is not None else 1
    share = max(1, session.in_flight // lanes)
    rows: list[dict] = []
    reason = "TDX returned no bars"
    failure: BaseException | None = None
    try:
        try:
            session.open()
        except Exception as exc:  # noqa: BLE001 — no connection: the batch has nothing
            reset_tdx_server_cache()
            reason = f"TDX fetch failed: {exc}"
            failure = exc
        else:
            walks = session.in_order(
                lambda symbol: _rows(walk, fetcher, symbol), symbols, concurrency=share
            )
            for symbol, answer in walks:
                beat()
                try:
                    rows.extend(answer.result(timeout=SYMBOL_TIMEOUT_SECONDS))
                except _FutureTimeout:
                    # Closing the session interrupts the stuck read; the
                    # remaining symbols stay unresolved for coverage validation
                    # and the fallback sources.
                    logger.warning(
                        "TDX daily bars circuit opened: TDX bars timed out for %s after %.1fs",
                        symbol,
                        SYMBOL_TIMEOUT_SECONDS,
                    )
                    reset_tdx_server_cache()
                    session.close()
                    break
                except Exception as exc:  # noqa: BLE001 — this symbol's, the batch goes on
                    logger.warning("TDX daily bars failed for %s: %s", symbol, exc)
                    reset_tdx_server_cache()
    finally:
        session.close()
    if rows:
        frame = pl.DataFrame(rows).unique(subset=["symbol", "trade_date"], keep="last")
        if metrics is not None:
            metrics["rows_read"] = max(int(metrics.get("rows_read", 0)), frame.height)
            metrics["bytes_read"] = max(int(metrics.get("bytes_read", 0)), frame.estimated_size())
        return frame
    return _fail_or_mock(DATASET, reason, False, _mock_bars(symbols, start, end), cause=failure)


def replay(
    start: date, end: date, answers: Mapping[str, Sequence[bytes]], *, backfill: bool = False
) -> pl.DataFrame:
    """The bars saved answers hold (request key → frames in capture order), parsed offline."""
    fetcher = ReplayFetcher(answers)
    walk = DailyBars(start, end, backfill=backfill)
    rows: list[dict] = []
    for symbol in sorted({key.split(":")[1] for key in answers}):
        rows.extend(_rows(walk, fetcher, symbol))
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).unique(subset=["symbol", "trade_date"], keep="last")
