"""TDX xdxr (除权除息、份额折算、股本变动) on the core source protocol.

One request per symbol: the xdxr packet for its market and code, answered by
the symbol's whole event history. The answer is archived as the frame the
server sent (``cnequity.sources.tdx``), so every row here can be rebuilt
offline from the archive (:func:`replay`). The same answer carries the
share-count changes ``share_structure`` checks against, at no extra request.

Which symbols to ask, and how a day's answers are merged with EastMoney's, is
the step's business (``steps/events.py``); this module only asks and reads.
"""

from __future__ import annotations

import logging
import math
import struct
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from datetime import date
from decimal import ROUND_HALF_UP, Decimal

import polars as pl

from cnequity.sources import tdx
from equitylake_core.source import Fetcher, FetchError, ReplayFetcher, Request

logger = logging.getLogger(__name__)

#: The xdxr packet before its ``<B6s`` market and code.
_PACKET = bytes.fromhex("0c1f187600010b000b000f000100")
_MARKETS = {"SH": 1, "SZ": 0, "BJ": 2}
_EXCHANGES = {market: exch for exch, market in _MARKETS.items()}

EMPTY_SCHEMA = {
    "symbol": pl.Utf8,
    "ex_date": pl.Date,
    "action_type": pl.Utf8,
    "cash_dividend": pl.Float64,
    "bonus_ratio": pl.Float64,
    "transfer_ratio": pl.Float64,
    "allotment_ratio": pl.Float64,
    "allotment_price": pl.Float64,
}
SHARE_EVENT_SCHEMA = {
    "symbol": pl.Utf8,
    "change_date": pl.Date,
    "total_shares": pl.Float64,
    "float_a_shares": pl.Float64,
}


class SweepStopped(RuntimeError):
    """A parallel xdxr sweep was cancelled while this chunk was still running."""


_ACTION_TYPES = {
    "cash_dividend": "cash_dividend",
    "bonus": "bonus",
    "transfer": "transfer",
    "allotment": "allotment",
    "unit_split": "unit_split",
}

# xdxr category ids. 1 is the dividend/ex-right event every stock row comes
# from. 11 (扩缩股) is the fund unit split — the traded price is restated, so
# it is a real ex-event. 12 (非流通股缩股) restates non-tradable shares only
# and must not adjust a traded price, so it stays out.
_CATEGORY_DIVIDEND = 1
_CATEGORY_UNIT_SPLIT = 11

# xdxr amounts are float32. Widening them to float64 leaves a tail of at most
# 4e-8 (0.42 arrives as 0.41999998688697815). Six decimal places sit more than
# ten times that tail away, so half-up rounding recovers the published figure.
_XDXR_PLACES = Decimal("0.000001")


def _round_xdxr(value: float) -> float:
    return float(Decimal(str(value)).quantize(_XDXR_PLACES, rounding=ROUND_HALF_UP))


def _per_ten(amount: float) -> float:
    """A rounded 每10股 amount, as the per-share figure the schema stores."""
    return float(Decimal(str(amount)) / Decimal(10))


def _num(value: object) -> float:
    try:
        parsed = float(value or 0)
    except (TypeError, ValueError):
        return 0.0
    if not math.isfinite(parsed):
        return 0.0
    return _round_xdxr(parsed)


def _event_num(value: object) -> float:
    """Parse a core action amount without turning malformed data into zero."""
    if value is None or value == "" or value == "-":
        return 0.0
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"invalid corporate-action amount: {value!r}") from exc
    if not math.isfinite(parsed):
        raise ValueError(f"invalid corporate-action amount: {value!r}")
    return _round_xdxr(parsed)


def _rows_from_xdxr(symbol: str, pdf: pl.DataFrame) -> list[dict]:
    rows: list[dict] = []
    for record in pdf.iter_rows(named=True):
        year = record.get("year")
        month = record.get("month")
        day = record.get("day")
        if not all(v is not None for v in (year, month, day)):
            continue
        try:
            ex_date = date(int(year), int(month), int(day))
            category = int(record.get("category") or 0)
        except (TypeError, ValueError, OverflowError):
            continue
        if category == _CATEGORY_UNIT_SPLIT:
            # ETF/LOF 份额折算: `suogu` is units after per unit before, which
            # is `split_factor` as the schema defines it. 1 (or absent) means
            # the vendor sent no usable ratio, and inventing one would restate
            # every price in the series.
            factor = _num(record.get("suogu"))
            if factor <= 0 or factor == 1.0:
                logger.warning(
                    "TDX xdxr: skipping %s unit split on %s with unusable ratio %r",
                    symbol,
                    ex_date,
                    record.get("suogu"),
                )
                continue
            rows.append(
                {
                    "symbol": symbol,
                    "ex_date": ex_date,
                    "action_type": _ACTION_TYPES["unit_split"],
                    "cash_dividend": 0.0,
                    "bonus_ratio": 0.0,
                    "transfer_ratio": 0.0,
                    "allotment_ratio": None,
                    "allotment_price": None,
                    "split_factor": factor,
                }
            )
            continue
        if category != _CATEGORY_DIVIDEND:
            continue

        try:
            # These fields decide whether an event row exists. A malformed
            # value must not quietly become 0 and erase a real action.
            fenhong = _event_num(record.get("fenhong"))
            songzhuangu = _event_num(record.get("songzhuangu"))
            peigu = _event_num(record.get("peigu"))
        except ValueError as exc:
            logger.warning("TDX xdxr: skipping row with invalid event amount: %s", exc)
            continue
        # The allotment price is optional in the upstream payload; retain the
        # action with a null price when it is absent or malformed.
        peigujia = _num(record.get("peigujia"))

        if fenhong > 0:
            rows.append(
                {
                    "symbol": symbol,
                    "ex_date": ex_date,
                    "action_type": _ACTION_TYPES["cash_dividend"],
                    "cash_dividend": _per_ten(fenhong),
                    "bonus_ratio": 0.0,
                    "transfer_ratio": 0.0,
                    "allotment_ratio": None,
                    "allotment_price": None,
                    "split_factor": None,
                }
            )
        if songzhuangu > 0:
            rows.append(
                {
                    "symbol": symbol,
                    "ex_date": ex_date,
                    "action_type": _ACTION_TYPES["bonus"],
                    "cash_dividend": 0.0,
                    # per-share contract: TDX songzhuangu is 每10股 (combined
                    # 送+转); divide by 10. All total goes to bonus_ratio —
                    # xdxr does not split 送 vs 转, but total mult is exact.
                    "bonus_ratio": _per_ten(songzhuangu),
                    "transfer_ratio": 0.0,
                    "allotment_ratio": None,
                    "allotment_price": None,
                    "split_factor": None,
                }
            )
        if peigu > 0:
            rows.append(
                {
                    "symbol": symbol,
                    "ex_date": ex_date,
                    "action_type": _ACTION_TYPES["allotment"],
                    "cash_dividend": 0.0,
                    "bonus_ratio": 0.0,
                    "transfer_ratio": 0.0,
                    # per-share contract: peigu is 每10股, divide by 10.
                    # peigujia is already a per-share price — leave as-is.
                    "allotment_ratio": _per_ten(peigu),
                    "allotment_price": peigujia if peigujia > 0 else None,
                    "split_factor": None,
                }
            )
    return rows


def share_events_from_xdxr(symbol: str, pdf: pl.DataFrame) -> list[dict]:
    """Share-count changes in an xdxr response: the counts after each event.

    Every category but the dividend row carries the before/after 流通A and
    total share counts, in 万股 as single-precision floats, so a count is good
    to a few hundred shares — enough for the totals, too coarse to subtract
    into a small restricted figure. ``float_a_shares`` is listed A shares only.
    """
    if pdf.is_empty() or not {"houzongguben", "panhouliutong"} <= set(pdf.columns):
        return []
    events: dict[date, dict] = {}
    for record in pdf.iter_rows(named=True):
        if int(record.get("category") or 0) == _CATEGORY_DIVIDEND:
            continue
        total, float_a = record.get("houzongguben"), record.get("panhouliutong")
        if not total or float_a is None or total <= 0 or float_a < 0:
            continue
        try:
            day = date(int(record["year"]), int(record["month"]), int(record["day"]))
        except (TypeError, ValueError, KeyError):
            continue
        # Several events on one day leave the last one's counts standing.
        events[day] = {
            "symbol": symbol,
            "change_date": day,
            "total_shares": float(round(total * 10_000)),
            "float_a_shares": float(round(float_a * 10_000)),
        }
    return list(events.values())


def request_for(symbol: str) -> Request:
    """The xdxr request for *symbol* (``600000.SH``).

    The market comes from the exchange suffix, never from the code: the code
    heuristic knows only SH and SZ, and a BJ code asked as Shenzhen comes back
    empty rather than failing (920002.BJ: 0 events as SZ, 15 as BJ).
    """
    code, _, exch = symbol.partition(".")
    market = _MARKETS.get(exch, 2)
    return Request(
        tdx.SOURCE,
        f"xdxr:{symbol}",
        f"tdx://xdxr/{market}/{code}",
        params=(("symbol", code), ("market", str(market))),
        body=_PACKET + struct.pack("<B6s", market, code.encode()),
    )


def symbol_of(request: Request) -> str:
    return request.key.partition(":")[2]


def records(request: Request, frame: bytes) -> list[dict]:
    """The xdxr records a response *frame* holds; :class:`FetchError` if it cannot be read."""
    from cnequity.sources.tdx_protocol._wire.parser.std.get_xdxr_info import GetXdXrInfo

    body = tdx.body_of(request, frame)
    try:
        parser = GetXdXrInfo(None)
        params = dict(request.params)
        parser.setParams(int(params["market"]), params["symbol"])
        return list(parser.parseResponse(body) or [])
    except (struct.error, IndexError, ValueError) as exc:
        raise FetchError(request, f"unreadable xdxr body: {exc}") from None


def events(symbol: str, rows: list[dict], *, on_date: date | None = None) -> pl.DataFrame:
    """*symbol*'s ex-events in its xdxr *rows*, only those on *on_date* when given."""
    if not rows:
        return pl.DataFrame()
    out = _rows_from_xdxr(symbol, pl.DataFrame(rows))
    if on_date is not None:
        out = [row for row in out if row["ex_date"] == on_date]
    if not out:
        return pl.DataFrame()
    return pl.DataFrame(out).unique(subset=["symbol", "ex_date", "action_type"], keep="last")


def _archive(config, dataset: str, run_id: str | None, request_scope: str | None):
    """The run's capture of *dataset*'s TDX answers, or ``None`` when not archived."""
    from cnequity.sources.archive import PayloadArchive
    from cnequity.sources.raw_capture import configured_archive
    from cnequity.storage.raw_archive import RawArchiveError

    scope = request_scope or f"dataset:{dataset}"
    kept = configured_archive(
        config, dataset, run_id=run_id, request_scope=scope, source=tdx.SOURCE
    )
    if kept is None or not kept.enabled:
        return None
    if not run_id:
        raise RawArchiveError(f"TDX {dataset} archive requires a non-empty run_id")
    return PayloadArchive(kept, dataset, source=tdx.SOURCE, run_id=run_id, request_scope=scope)


def _checked_policy(session: tdx.Session):
    """Reject a shifted stream before the fetcher archives a successful response."""
    from cnequity.sources.tdx_protocol._wire.parser.std.get_xdxr_info import check_identity

    policy = session.policy()
    transport = policy.transport
    assert transport is not None

    def checked(url, headers, timeout, body):
        response = transport(url, headers, timeout, body)
        if response.status == 200:
            market, code = struct.unpack("<B6s", body[-7:])
            request = request_for(f"{code.decode('ascii')}.{_EXCHANGES[market]}")
            try:
                check_identity(tdx.body_of(request, response.body), body[-7:])
            except (FetchError, ValueError) as exc:
                session.replace_server()
                raise OSError(f"{request.key}: {exc}") from exc
        return response

    return replace(policy, transport=checked)


def ask(
    symbols: Sequence[str],
    *,
    config=None,
    run_id: str | None = None,
    request_scope: str | None = None,
    dataset: str = "corporate_actions",
    rate_limit=None,
    strict: bool = False,
    session: tdx.Session | None = None,
    should_stop: Callable[[], bool] | None = None,
    on_symbol: Callable[[int], None] | None = None,
):
    """Each symbol's xdxr records, in order, as ``(symbol, rows)``.

    A symbol that got no usable answer fails the call when its answers are
    archived (the capture must hold every answer it publishes) or *strict*;
    otherwise it is logged and skipped.
    """
    from cnequity.storage.raw_archive import RawArchiveError

    archive = _archive(config, dataset, run_id, request_scope)
    own = session is None
    session = session or tdx.Session(config, rate_limit=rate_limit)
    fetcher = Fetcher({tdx.SOURCE: _checked_policy(session)}, archive=archive)
    try:
        for index, symbol in enumerate(symbols, start=1):
            if should_stop is not None and should_stop():
                # A parallel sweep is shutting down; this chunk will not be
                # recorded, so its remaining symbols are not worth a request.
                raise SweepStopped(f"corporate_actions sweep stopped before {symbol}")
            request = request_for(symbol)
            try:
                rows = records(request, fetcher.fetch(request))
            except FetchError as exc:
                if archive is not None:
                    raise RawArchiveError(
                        f"TDX {dataset} {symbol}: no exact wire answer ({exc})"
                    ) from exc
                if strict:
                    raise RuntimeError(f"TDX xdxr failed for {symbol}") from exc
                logger.debug("TDX xdxr failed for %s: %s", symbol, exc)
                rows = []
            yield symbol, rows
            if on_symbol is not None:
                on_symbol(index)
    finally:
        if own:
            session.close()


def fetch_corporate_actions_tdx(
    symbols: list[str],
    *,
    trade_date: date | None = None,
    backfill: bool = False,
    rate_limit=None,
    strict: bool = False,
    on_progress: Callable[[int, int], None] | None = None,
    config=None,
    run_id: str | None = None,
    request_scope: str | None = None,
    progress_report: Callable[[int], None] | None = None,
    progress_offset: int = 0,
    should_stop: Callable[[], bool] | None = None,
    share_events: list[dict] | None = None,
    session: tdx.Session | None = None,
) -> pl.DataFrame:
    """The ex-events of *symbols*: every one when *backfill*, else those on *trade_date*.

    With *share_events*, the share-count changes in the same answers are added
    to it.
    """
    from cnequity.progress import sweep_progress

    on_date = None if backfill else trade_date
    total = len(symbols)
    # A whole-market sweep arrives one chunk at a time; the caller that owns
    # the sweep passes its own reporter so the count and ETA span the market.
    report = progress_report or sweep_progress(logger, "corporate_actions TDX xdxr", total)

    def progressed(index: int) -> None:
        if on_progress is not None:
            on_progress(index, total)
        report(progress_offset + index)

    frames: list[pl.DataFrame] = []
    for symbol, rows in ask(
        symbols,
        config=config,
        run_id=run_id,
        request_scope=request_scope,
        rate_limit=rate_limit,
        strict=strict,
        session=session,
        should_stop=should_stop,
        on_symbol=progressed,
    ):
        if share_events is not None and rows:
            share_events.extend(share_events_from_xdxr(symbol, pl.DataFrame(rows)))
        frame = events(symbol, rows, on_date=on_date)
        if frame.height:
            frames.append(frame)
    if not frames:
        return pl.DataFrame(schema=EMPTY_SCHEMA)
    out = pl.concat(frames, how="diagonal_relaxed")
    return out.unique(subset=["symbol", "ex_date", "action_type"], keep="last")


def fetch_share_events_tdx(
    symbols: list[str],
    *,
    config=None,
    run_id: str | None = None,
    request_scope: str | None = None,
    rate_limit=None,
    session: tdx.Session | None = None,
) -> pl.DataFrame:
    """TDX share-change events for *symbols*, archived as ``share_structure`` evidence."""
    out: list[dict] = []
    for symbol, rows in ask(
        symbols,
        config=config,
        run_id=run_id,
        request_scope=request_scope,
        dataset="share_structure",
        rate_limit=rate_limit,
        strict=True,
        session=session,
    ):
        if rows:
            out.extend(share_events_from_xdxr(symbol, pl.DataFrame(rows)))
    return pl.DataFrame(out, schema=SHARE_EVENT_SCHEMA)


def replay(answers: Mapping[str, Sequence[bytes]]) -> pl.DataFrame:
    """Every ex-event in saved xdxr answers (request key → frames in capture order)."""
    fetcher = ReplayFetcher(answers)
    frames = []
    for key in sorted(answers):
        symbol = key.partition(":")[2]
        request = request_for(symbol)
        frame = events(symbol, records(request, fetcher.fetch(request)))
        if frame.height:
            frames.append(frame)
    if not frames:
        return pl.DataFrame(schema=EMPTY_SCHEMA)
    return pl.concat(frames, how="diagonal_relaxed")
