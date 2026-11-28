"""Commodity futures continuous daily bars from Sina, on the core source protocol.

Domestic contracts are Sina's main-continuous series (``AU0`` …, lake symbol
``AU0.SHF``); offshore is COMEX gold (``GC`` → ``GC0.CMX``), a research
overnight lead only. Neither endpoint takes a date: each request answers a
contract's whole history (measured 2026-11-25: AU0 525 KB back to 2008, GC
390 KB back to 2016; a ``type=`` date returns the same body), and the window is
applied when parsing.

That is why every request carries ``reuse_within``. The daily step asks one day
at a time across its gap — a weekly ``macro_risk`` run covers about five — and
then re-reads the trailing offshore week, so the same sixteen bodies used to be
downloaded six times (the 2026-11-20 run: 84 rows from about 81 requests). An
answer kept in the raw archive now stands in for a new one for ten minutes, the
length of one run's step and short enough that a later run asks again.

EastMoney push2his served the domestic series until it began refusing this
egress (0/12, with TLS and routing healthy), and Sina has carried it since. The
opt-in EastMoney path is gone: the lake has no EastMoney row after 2026-08-06.

Coverage measured 2026-08: each domestic contract reaches back to its own
listing (CU0/AL0 2005, TA0 2006, ZN0 2007, AU0 2008, RB0 2009, J0 2011, AG0
2012, I0 2013, JM0 2013, HC0 2014, MA0 2014, NI0 2015, SC0 2018, LC0 2023).

Sina labels COMEX rows with the CME trade date (the session ending 17:00 New
York) and keeps updating the current one intraday, so an offshore row is only
emitted once its session has closed; the step re-reads ``RECHECK_DAYS`` so a
value captured before a weekend or holiday is replaced.
"""

from __future__ import annotations

import json
import logging
import math
import re
from datetime import date, datetime, time
from typing import Any
from zoneinfo import ZoneInfo

import httpx
import polars as pl

from cnequity.adapters.numeric import finite_int64
from cnequity.sources import sina
from equitylake_core.source import Fetcher, FetchError, Request, gather

logger = logging.getLogger(__name__)

DATASET = "commodity_bars"
DEFAULT_BACKFILL_START = date(2020, 1, 1)
REUSE_SECONDS = 600.0

_DOMESTIC_URL = (
    "https://stock2.finance.sina.com.cn/futures/api/jsonp.php/"
    "x/InnerFuturesNewService.getDailyKLine"
)
_OFFSHORE_URL = (
    "https://stock2.finance.sina.com.cn/futures/api/json.php/"
    "GlobalFuturesService.getGlobalFuturesDailyKLine"
)
# JSONP: the body is `/*<script>…</script>*/ x([...])`, so the array is pulled
# out with a regex rather than parsed as JSON directly.
_ARRAY = re.compile(rb"\[.*\]", re.S)

# (lake_symbol, sina_symbol, name, exchange). Sina names a main-continuous
# contract by its bare code plus ``0``, the same string the lake symbol starts with.
DOMESTIC_CONTRACTS: tuple[tuple[str, str, str, str], ...] = (
    ("AU0.SHF", "AU0", "沪金主连", "SHF"),
    ("AG0.SHF", "AG0", "沪银主连", "SHF"),
    ("CU0.SHF", "CU0", "沪铜主连", "SHF"),
    ("AL0.SHF", "AL0", "沪铝主连", "SHF"),
    ("ZN0.SHF", "ZN0", "沪锌主连", "SHF"),
    ("NI0.SHF", "NI0", "沪镍主连", "SHF"),
    ("RB0.SHF", "RB0", "螺纹钢主连", "SHF"),
    ("HC0.SHF", "HC0", "热卷主连", "SHF"),
    ("I0.DCE", "I0", "铁矿石主连", "DCE"),
    ("JM0.DCE", "JM0", "焦煤主连", "DCE"),
    ("J0.DCE", "J0", "焦炭主连", "DCE"),
    ("SC0.INE", "SC0", "原油主连", "INE"),
    ("LC0.GFE", "LC0", "碳酸锂主连", "GFE"),
    ("TA0.CZC", "TA0", "PTA主连", "CZC"),
    ("MA0.CZC", "MA0", "甲醇主连", "CZC"),
)
OFFSHORE_CONTRACTS: tuple[tuple[str, str, str, str], ...] = (("GC0.CMX", "GC", "COMEX黄金", "CMX"),)

# CME Globex metals close at 17:00 New York; wait for the next session open
# (18:00) so Sina has published the final bar for the closed session.
_SESSION_TZ = ZoneInfo("America/New_York")
_SESSION_FINAL_AFTER = time(18, 0)
RECHECK_DAYS = 7

_ROW_SCHEMA = {
    "symbol": pl.Utf8,
    "name": pl.Utf8,
    "exchange": pl.Utf8,
    "trade_date": pl.Date,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Int64,
    "amount": pl.Float64,
    "open_interest": pl.Float64,
    "source": pl.Utf8,
}

# Field names per lane: date, open, high, low, close, volume, open interest.
# Domestic ``p`` is open interest (持仓量) and ``s`` settlement; offshore
# ``settlement`` is a price, never a position count, so it is no fill for one.
_FIELDS = {
    "domestic": ("d", "o", "h", "l", "c", "v", "p"),
    "offshore": ("date", "open", "high", "low", "close", "volume", "position"),
}


def session_is_final(trade_date: date, now: datetime | None = None) -> bool:
    """True once the CME session labelled *trade_date* has closed."""
    current = now or datetime.now(tz=_SESSION_TZ)
    final_at = datetime.combine(trade_date, _SESSION_FINAL_AFTER, tzinfo=_SESSION_TZ)
    return current >= final_at


def request_for(lane: str, sina_symbol: str) -> Request:
    """One contract's whole history; the key names no window, so any window reuses it."""
    url = _DOMESTIC_URL if lane == "domestic" else _OFFSHORE_URL
    return Request(
        sina.SOURCE,
        f"{DATASET}:{lane}:{sina_symbol}",
        url,
        params={"symbol": sina_symbol},
        reuse_within=REUSE_SECONDS,
    )


def _f(x: Any) -> float | None:
    if x is None or x == "":
        return None
    try:
        parsed = float(x)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _payload(request: Request, body: bytes, lane: str) -> list:
    if lane == "domestic":
        match = _ARRAY.search(body or b"")
        if not match:
            raise FetchError(request, "the response has no JSONP array")
        body = match.group(0)
    try:
        payload = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise FetchError(request, f"the response is not valid JSON: {exc}") from exc
    if not isinstance(payload, list):
        raise FetchError(request, f"the response is not a list (got {type(payload).__name__})")
    return payload


class CommodityBars:
    """The core ``Source`` for one window of *contracts* (``lane`` → contract table)."""

    def __init__(
        self,
        start: date,
        end: date,
        contracts: dict[str, tuple[tuple[str, str, str, str], ...]],
        *,
        now: datetime | None = None,
    ):
        self.start, self.end, self.now = start, end, now
        self.contracts = {
            request_for(lane, sina_symbol).key: (lane, symbol, name, exchange)
            for lane, table in contracts.items()
            for symbol, sina_symbol, name, exchange in table
        }
        self.requests = [
            request_for(lane, sina_symbol)
            for lane, table in contracts.items()
            for _symbol, sina_symbol, _name, _exchange in table
        ]

    def plan(self, gaps: pl.DataFrame) -> list[Request]:
        return list(self.requests)

    def symbol_of(self, request: Request) -> str:
        return self.contracts[request.key][1]

    def parse(self, request: Request, body: bytes) -> pl.DataFrame:
        lane, symbol, name, exchange = self.contracts[request.key]
        payload = _payload(request, body, lane)
        if not payload:
            logger.warning("%s commodity_bars: empty payload for %s", lane, symbol)
        when, *prices, position = _FIELDS[lane]
        rows: list[dict] = []
        for index, item in enumerate(payload):
            if not isinstance(item, dict):
                logger.warning(
                    "%s commodity_bars: skipping non-object row %s for %s", lane, index, symbol
                )
                continue
            raw = item.get(when)
            if not raw:
                continue
            try:
                trade_date = date.fromisoformat(str(raw)[:10])
            except ValueError:
                continue
            if trade_date < self.start or trade_date > self.end:
                continue
            if lane == "offshore" and not session_is_final(trade_date, self.now):
                logger.info(
                    "offshore commodity_bars: skipping unfinished session %s for %s",
                    trade_date,
                    symbol,
                )
                continue
            open_, high, low, close, vol = (_f(item.get(field)) for field in prices)
            if (
                close is None
                or open_ is None
                or high is None
                or low is None
                or vol is None
                or min(open_, high, low, close) <= 0
                or vol < 0
            ):
                logger.warning("%s commodity_bars: malformed row for %s: %r", lane, symbol, item)
                continue
            try:
                volume = finite_int64(vol, minimum=0)
            except ValueError:
                logger.warning("%s commodity_bars: malformed volume for %s: %r", lane, symbol, item)
                continue
            oi = _f(item.get(position))
            rows.append(
                {
                    "symbol": symbol,
                    "name": name,
                    "exchange": exchange,
                    "trade_date": trade_date,
                    "open": open_,
                    "high": high,
                    "low": low,
                    "close": close,
                    "volume": volume,
                    # Sina serves no turnover. Left null rather than derived from
                    # price × volume: a main-continuous series splices contracts,
                    # so that product is not the session's money.
                    "amount": None,
                    # A main-continuous series always holds positions, so a 0
                    # means the feed carries none for it (COMEX gold has none on
                    # every row), not an empty book.
                    "open_interest": oi if oi and oi > 0 else None,
                    "source": sina.SOURCE,
                }
            )
        return pl.DataFrame(rows, schema=_ROW_SCHEMA)


def archive_for(config):
    """Where answers are kept and reused from: the raw archive, without a run capture.

    Always kept, whatever ``[raw_archive]`` says: reuse is what keeps a run to
    one download per contract. About 1 MB gzipped per run (sixteen histories).
    """
    if config is None or not hasattr(config, "meta_root"):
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
    return PayloadArchive(kept, DATASET, source=sina.SOURCE)


def _finish(rows: pl.DataFrame) -> pl.DataFrame:
    if rows.is_empty():
        return pl.DataFrame()
    return (
        rows.cast(_ROW_SCHEMA)
        .unique(subset=["symbol", "trade_date"], keep="last")
        .sort(["trade_date", "symbol"])
    )


def fetch_bars(
    start: date,
    end: date,
    contracts: dict[str, tuple[tuple[str, str, str, str], ...]],
    *,
    config=None,
    client: httpx.Client | None = None,
    strict: bool = False,
    now: datetime | None = None,
) -> pl.DataFrame:
    """Rows of *contracts* in [*start*, *end*]; a failed contract raises when *strict*."""
    if start > end or not any(contracts.values()):
        return pl.DataFrame()
    source = CommodityBars(start, end, contracts, now=now)
    fetcher = Fetcher({sina.SOURCE: sina.policy(config, client)}, archive=archive_for(config))
    got = gather(fetcher, source, pl.DataFrame())
    for failure in got.failed:
        symbol = source.symbol_of(failure.request)
        logger.warning("commodity_bars: %s failed: %s", symbol, failure)
        if strict:
            raise RuntimeError(f"commodity_bars failed for {symbol}") from failure
    return _finish(got.rows)


def fetch_commodity_bars_range(
    start: date,
    end: date,
    *,
    config=None,
    contracts: tuple[tuple[str, str, str, str], ...] | None = None,
    include_offshore: bool = True,
    strict: bool = False,
    client: httpx.Client | None = None,
    now: datetime | None = None,
) -> pl.DataFrame:
    """Domestic main-continuous and (by default) offshore daily OHLC for [*start*, *end*].

    ``None`` selects the default domestic contracts; ``()`` is an intentional no-op.
    """
    if start > end:
        return pl.DataFrame()
    universe = DOMESTIC_CONTRACTS if contracts is None else contracts
    if config is not None and not bool(config.sources.get("sina", True)):
        return pl.DataFrame()
    tables = {"domestic": universe}
    if include_offshore:
        tables["offshore"] = OFFSHORE_CONTRACTS
    frame = fetch_bars(start, end, tables, config=config, client=client, strict=strict, now=now)

    # The normal step requests one settled session. A source can return valid
    # rows for most contracts while silently omitting one (empty payload,
    # malformed current row); treating the combined frame as success would
    # advance the dataset with a false partial success. Not for historical
    # ranges: a continuous contract has no row before its own listing.
    if strict and start == end and universe:
        expected = {symbol for symbol, *_ in universe}
        observed = (
            set(frame.filter(pl.col("trade_date") == start)["symbol"].to_list())
            if not frame.is_empty()
            else set()
        )
        missing = sorted(expected - observed)
        if missing:
            raise RuntimeError(
                f"commodity_bars missing {len(missing)} domestic contract(s) on "
                f"{start.isoformat()}: {', '.join(missing[:8])}"
            )
    return frame


def fetch_offshore_commodity_bars_range(
    start: date,
    end: date,
    *,
    config=None,
    client: httpx.Client | None = None,
    strict: bool = False,
    now: datetime | None = None,
) -> pl.DataFrame:
    """Offshore rows alone, for the step's trailing recheck."""
    return fetch_bars(
        start,
        end,
        {"offshore": OFFSHORE_CONTRACTS},
        config=config,
        client=client,
        strict=strict,
        now=now,
    )


def fetch_commodity_bars(trade_date: date, *, config=None, strict: bool = False) -> pl.DataFrame:
    """The step's per-day fetch: the bars of *trade_date*."""
    return fetch_commodity_bars_range(trade_date, trade_date, config=config, strict=strict)


def replay(start: date, end: date, answers: list[tuple[Request, bytes]], *, now=None):
    """The rows archived *answers* hold for [*start*, *end*], parsed offline."""
    tables = {"domestic": DOMESTIC_CONTRACTS, "offshore": OFFSHORE_CONTRACTS}
    source = CommodityBars(start, end, tables, now=now)
    frames = [source.parse(request, body) for request, body in answers]
    return _finish(pl.concat(frames, how="diagonal_relaxed") if frames else pl.DataFrame())
