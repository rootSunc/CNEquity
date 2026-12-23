"""SSE day K-lines and SZSE history reports for ``daily_bars``, on the core source protocol.

Two exchange history endpoints, each the publisher's own reading of a past
session (``sources.exchange``):

- **SSE day K** (``yunhq.sse.com.cn/v1/{sh1,sz1}/dayk/<code>``): a security's
  whole auction history with quantities in shares and amounts rounded to
  yuan. The gap-fill chain reads it for exchange funds, whose TDX volume is in
  100-share lots, so a 1-99 share session reads as zero lots with positive
  turnover and is left unpublished there; the turnover review reads it for
  Shanghai stocks.
- **SZSE 个股日行情** for a past date: the turnover review's Shenzhen price
  evidence. Its totals include trades outside the auction, so only prices are
  read, never spliced exchange-wide turnover.

The turnover review keeps every answer in the raw archive under its run;
the gap-fill's answers are kept when ``[raw_archive]`` names ``daily_bars``.
"""

import json
import math
from dataclasses import dataclass, field
from datetime import date, datetime

import httpx
import polars as pl

from cnequity.datasets.daily_bars.exchange import SZSE_URL
from cnequity.datasets.etf_profiles.exchange import _workbook_records
from cnequity.domain.symbols import is_all_a_symbol, is_etf_symbol
from cnequity.sources import exchange
from equitylake_core.source import Fetcher, Request

URL_ROOT = "http://yunhq.sse.com.cn:32041/v1/sh1/dayk/"
SZ_URL_ROOT = "http://yunhq.sse.com.cn:32041/v1/sz1/dayk/"
PARAMS = {"begin": "0", "end": "-1", "period": "day"}
_SSE_REFERER = "https://www.sse.com.cn/"
_SZSE_REFERER = "https://www.szse.cn/"


def fund_dayk_url(symbol: str) -> str:
    code, exchange = symbol.split(".")
    if exchange not in {"SH", "SZ"} or not is_etf_symbol(code, exchange):
        raise ValueError("SSE dayk requires an exchange-listed Shanghai or Shenzhen fund")
    return (URL_ROOT if exchange == "SH" else SZ_URL_ROOT) + code


def parse_sse_fund_dayk(payload: bytes, symbol: str) -> pl.DataFrame:
    fund_dayk_url(symbol)
    return parse_sse_dayk(payload, symbol)


def parse_sse_dayk(payload: bytes, symbol: str, *, trade_dates=None) -> pl.DataFrame:
    code, exchange = symbol.split(".")
    if not (
        (exchange in {"SH", "SZ"} and is_etf_symbol(code, exchange))
        or (exchange == "SH" and is_all_a_symbol(code, exchange))
    ):
        raise ValueError("SSE dayk requires a supported Shanghai security or Shenzhen fund")
    response = json.loads(payload)
    if not isinstance(response, dict) or response.get("code") != code:
        raise ValueError("SSE dayk security identity differs")
    rows = response.get("kline")
    if (
        not isinstance(rows, list)
        or response.get("begin") != 0
        or response.get("total") != len(rows)
        or response.get("end") != len(rows)
    ):
        raise ValueError("SSE dayk history is incomplete")
    result, seen = [], set()
    for row in rows:
        if not isinstance(row, list) or len(row) != 7:
            raise ValueError("SSE dayk field shape differs")
        day = datetime.strptime(str(row[0]), "%Y%m%d").date()
        if day in seen:
            raise ValueError("SSE dayk repeats a trading session")
        seen.add(day)
        if trade_dates is not None and day not in trade_dates:
            continue
        values = row[1:]
        if not all(
            isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) and v >= 0
            for v in values
        ):
            raise ValueError("SSE dayk contains invalid numbers")
        open_, high, low, close, volume, amount = values
        if volume != int(volume) or volume >= 2**63:
            raise ValueError("SSE dayk quantity is not an Int64 share count")
        if min(open_, high, low, close, volume, amount) <= 0:
            continue
        if not low <= min(open_, close) <= max(open_, close) <= high:
            raise ValueError("SSE dayk auction prices are inconsistent")
        # Published amounts are rounded to yuan; never reverse this rounding
        # to infer a quantity. The publisher's actual quantity is mandatory.
        if not low * volume - 1 <= amount <= high * volume + 1:
            raise ValueError("SSE dayk turnover does not match its auction range")
        result.append(
            dict(
                symbol=symbol,
                trade_date=day,
                open=float(open_),
                high=float(high),
                low=float(low),
                close=float(close),
                volume=int(volume),
                amount=float(amount),
            )
        )
    return pl.DataFrame(
        result,
        schema={
            "symbol": pl.String,
            "trade_date": pl.Date,
            **dict.fromkeys(("open", "high", "low", "close", "amount"), pl.Float64),
            "volume": pl.Int64,
        },
    )


COLUMNS = ["symbol", "trade_date", "open", "high", "low", "close"]
SCHEMA = {"symbol": pl.String, "trade_date": pl.Date, **dict.fromkeys(COLUMNS[2:], pl.Float64)}


def parse_szse_history_prices(payload: bytes, day: date, symbols: set[str]) -> pl.DataFrame:
    rows = _workbook_records(payload)
    required = {"交易日期", "证券代码", "开盘", "最高", "最低", "今收"}
    if not rows or not required <= set(rows[0]):
        raise ValueError("SZSE historical price report missing columns")
    result, seen = [], set()
    for row in rows:
        if str(row.get("交易日期")) != str(day):
            raise ValueError("SZSE report has no evidence for the requested historical date")
        code = str(row.get("证券代码", "")).zfill(6)
        if len(code) != 6 or not code.isdigit() or code in seen:
            raise ValueError("SZSE price report has invalid/duplicate securities")
        seen.add(code)
        symbol = code + ".SZ"
        if symbol not in symbols:
            continue
        try:
            values = [float(str(row[k]).replace(",", "")) for k in ["开盘", "最高", "最低", "今收"]]
        except (TypeError, ValueError):
            continue
        result.append(dict(zip(COLUMNS, [symbol, day, *values], strict=True)))
    frame = pl.DataFrame(result, schema=SCHEMA)
    return frame.filter(
        pl.all_horizontal(pl.col(c).is_finite() & (pl.col(c) > 0) for c in COLUMNS[2:])
    )


def _archive(config, *, run_id: str | None, always: bool):
    if config is None or not hasattr(config, "meta_root"):
        return None
    if not always and not config.should_archive_raw("daily_bars"):
        return None
    from cnequity.sources.archive import PayloadArchive
    from cnequity.storage.raw_archive import RawPayloadArchive

    kept = RawPayloadArchive(config.meta_root, enabled=True, datasets=["daily_bars"])
    return PayloadArchive(kept, "daily_bars", source=exchange.SOURCE, run_id=run_id)


def dayk_request(symbol: str) -> Request:
    """*symbol*'s whole SSE day-K history (a Shanghai security or an exchange fund)."""
    code, exch = symbol.split(".")
    root = SZ_URL_ROOT if exch == "SZ" else URL_ROOT
    return Request(exchange.SOURCE, f"sse_dayk:{symbol}", root + code, params=tuple(PARAMS.items()))


@dataclass(frozen=True)
class FundDayK:
    """A fund's whole day-K answer: its bars, the sessions it traded, the last it speaks for."""

    bars: pl.DataFrame
    traded: frozenset[date]
    last: date | None
    # Explicit, flat zero prints only. A hole in the series is not such a print.
    quiet_closes: dict[date, float] = field(default_factory=dict)


def dayk_answer(payload: bytes, symbol: str) -> FundDayK:
    """Read a fund's day-K *payload* (validated as :func:`parse_sse_dayk` does).

    A session the publisher lists with any quantity or turnover traded, even
    one whose bar is not kept (a sub-yuan amount rounds to 0). The last
    session it lists, zeros or not, is as far as the answer speaks.
    """
    bars = parse_sse_dayk(payload, symbol)
    rows = json.loads(payload)["kline"]
    days = [(datetime.strptime(str(row[0]), "%Y%m%d").date(), row[5], row[6]) for row in rows]
    traded = frozenset(day for day, volume, amount in days if volume > 0 or amount > 0)
    quiet = {
        day: row[4]
        for (day, volume, amount), row in zip(days, rows, strict=True)
        if volume == amount == 0 and row[1] == row[2] == row[3] == row[4] > 0
    }
    return FundDayK(bars, traded, max((day for day, _v, _a in days), default=None), quiet)


def no_trade_sessions(wanted, dayk: FundDayK, traded_elsewhere=()) -> set[date]:
    """The sessions of *wanted* the publisher's day K shows the fund did not trade.

    Only for sessions another source already left out (the primary's answer
    for the fund did not list them): two independent sources agreeing that
    nothing printed is what makes an absence an answer. Sessions after the
    day K's last one are not answered yet. A session *traded_elsewhere* (the
    other source's traded days) that the day K lacks shows it incomplete for
    this fund, and then it answers nothing. Measured 2026-12-18 over 30 funds
    back to 2011: all 56,400 sessions the lake holds as traded were in it.
    """
    if dayk.last is None:
        return set()
    if any(day <= dayk.last and day not in dayk.traded for day in traded_elsewhere):
        return set()
    return {day for day in wanted if day <= dayk.last and day not in dayk.traded}


def fetch_fund_dayk_answer(symbol: str, *, client=None, config=None) -> FundDayK:
    """One exchange fund's whole day-K answer (see :func:`dayk_answer`)."""
    fund_dayk_url(symbol)
    session = client if client is not None else httpx.Client(timeout=30.0)
    try:
        fetcher = Fetcher(
            {exchange.SOURCE: exchange.policy(config, session)},
            archive=_archive(config, run_id=None, always=False),
        )
        return dayk_answer(fetcher.fetch(dayk_request(symbol)), symbol)
    finally:
        if client is None:
            session.close()


def fetch_fund_dayk(symbol: str, *, trade_dates=None, client=None, config=None) -> pl.DataFrame:
    """One exchange fund's auction day bars, quantities in shares.

    TDX reports fund volume in 100-share lots, so a 1-99 share session reads
    as zero lots with positive turnover and is left unpublished; this is the
    publisher's own count. Amounts are rounded to whole yuan.
    """
    bars = fetch_fund_dayk_answer(symbol, client=client, config=config).bars
    if trade_dates is None:
        return bars
    return bars.filter(pl.col("trade_date").is_in(sorted(trade_dates)))


def fetch_exchange_turnover_prices(targets, *, config, run_id):
    """Exchange prices for the ``(symbol, trade_date)`` *targets*: SSE day K, SZSE by date.

    Returns ``(rows, failures)``; each failure is ``{"scope", "error"}`` and
    leaves its scope's rows out.
    """
    if targets.is_empty() or not config.sources.get("exchange", True):
        return pl.DataFrame(schema=SCHEMA), []
    archive = _archive(config, run_id=run_id, always=True)
    asks = []
    for symbol in targets.filter(pl.col("symbol").str.ends_with(".SH"))["symbol"].unique().sort():
        days = set(targets.filter(pl.col("symbol") == symbol)["trade_date"])
        asks.append((symbol, dayk_request(symbol), days, "json"))
    for day in targets.filter(pl.col("symbol").str.ends_with(".SZ"))["trade_date"].unique().sort():
        symbols = set(targets.filter(pl.col("trade_date") == day)["symbol"])
        request = Request(exchange.SOURCE, f"szse_history:{day}", SZSE_URL.format(day=day))
        asks.append((str(day), request, symbols, "xlsx"))
    frames, failures = [], []
    with httpx.Client(timeout=45, follow_redirects=True) as client:
        fetchers = {
            kind: Fetcher(
                {exchange.SOURCE: exchange.policy(config, client, referer=referer)},
                archive=archive,
            )
            for kind, referer in (("json", _SSE_REFERER), ("xlsx", _SZSE_REFERER))
        }
        for scope, request, wanted, kind in asks:
            try:
                body = fetchers[kind].fetch(request)
                frame = (
                    parse_sse_dayk(body, scope, trade_dates=wanted).select(COLUMNS)
                    if kind == "json"
                    else parse_szse_history_prices(body, date.fromisoformat(scope), wanted)
                )
                frames.append(frame)
            except (ValueError, RuntimeError, httpx.HTTPError) as exc:
                failures.append({"scope": scope, "error": str(exc)})
    return (pl.concat(frames) if frames else pl.DataFrame(schema=SCHEMA)), failures
