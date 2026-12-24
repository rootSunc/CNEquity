"""Sina daily bars on the core source protocol: the K-line and the batch quote.

**The K-line** (``getKLineData``) is the delisted-symbol bar source and a
cross-check on TDX. Each request is one core fetch on the ``sina_bars`` lane,
sent once: the callers keep the Sina retry policy (``sources.sina.sina_retry``)
and their run-local circuit, and read the status off the ``FetchError``.

**The batch quote** (``hq.sinajs.cn``) is a same-day whole-market bar, the
independent peer of the ``daily_bars`` revision gate; see
:func:`fetch_daily_bars_sina_quotes`.

The K-line in detail:

Two jobs neither primary source can do:

**Delisted history.** TDX serves nothing for a code that has left the market
(verified: empty for 600001/600002/600003/600005, full history for live names),
and EastMoney's kline host is unreachable from many networks. Sina keeps the
whole series, listing day to delisting day, which is what makes a
survivorship-free universe possible at all.

**An independent second opinion on the close.** Sina is a different vendor on a
different protocol from TDX, so comparing closes catches a class of defect no
single-source check can see — most importantly a capture that fires before the
session ends and writes a bar with the right open, a wrong close, and partial
volume.

Two units traps, both verified against a 760-day overlap on 600519.SH:

* ``volume`` is in **shares** (股) — which is what the lake stores, so it
  passes through unchanged. This adapter used to divide by 100 on the belief
  that the lake stored 手; it did not, and that conversion is what put Sina's
  498,985 rows in the wrong unit. See :mod:`cnequity.domain.units`.
* there is **no turnover/amount field**, so ``amount`` is null. Liquidity
  factors built on turnover will not see delisted names. It also means
  ``daily_bars_volume_unit`` cannot check this source from the data — Sina is
  the one path the ratio test is blind to.

Prices are unadjusted, matching the lake's raw-price contract: over that same
760-day overlap 759 days matched the curated close exactly, and the one that did
not was the truncated capture this adapter now helps detect.
"""

from __future__ import annotations

import json
import logging
import math
import re
from collections.abc import Iterable
from datetime import date, timedelta

import httpx
import polars as pl

from cnequity.datasets.adj_factors.sina import to_sina_symbol
from cnequity.domain.market_time import shanghai_today
from cnequity.domain.numeric import finite_int64
from cnequity.domain.schemas import DAILY_BARS_SCHEMA
from equitylake_core.source import Request

logger = logging.getLogger(__name__)

__all__ = [
    "fetch_daily_bars_sina",
    "fetch_daily_bars_sina_quotes",
    "parse_quote_lines",
    "quote_lines",
    "symbol_exists",
    "SinaBarsError",
    "SinaQuotesError",
]

_KLINE_URL = (
    "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/CN_MarketData.getKLineData"
)
_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Referer": "https://finance.sina.com.cn/",
}
# Full history in one request. Measured: 5000 returns a complete 1998→2009
# series (2753 bars) for 600001.SH and larger values return no more, so this is
# the endpoint's ceiling rather than an arbitrary page size.
_FULL_HISTORY_LEN = 5000
_PROBE_TAIL_LEN = 10
_WINDOW_TAIL_BUFFER_DAYS = 14
_SYNTHETIC_COPY_GAP = timedelta(days=90)

# Sina's kline carries no previous close; validation fills ``pre_close`` null.
_OUTPUT_COLS = [
    c for c in DAILY_BARS_SCHEMA if c not in ("source", "data_version", "fetched_at", "pre_close")
]


class SinaBarsError(RuntimeError):
    """Raised when Sina returns a payload that cannot be parsed."""


def _parse_payload(text: str) -> list[dict] | None:
    """Sina answers with JSON, or ``null`` for a code that never existed."""
    text = text.strip()
    if not text or text == "null":
        return None
    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        raise SinaBarsError(f"unparseable Sina kline payload: {text[:120]!r}") from exc
    if not isinstance(payload, list):
        raise SinaBarsError(f"Sina kline payload is not a list: {type(payload).__name__}")
    rows: list[dict] = []
    for index, item in enumerate(payload):
        if not isinstance(item, dict):
            logger.warning("Sina kline: skipping non-object payload row %s", index)
            continue
        rows.append(item)
    if payload and not rows:
        # An empty list is Sina's legitimate "never issued" response. A
        # non-empty list with no usable row is different: treating it as empty
        # would let delisted-code discovery permanently file a source-format
        # failure as ``never_issued``.
        raise SinaBarsError("Sina kline payload contains no object rows")
    return rows


def _request(
    symbol: str,
    datalen: int,
    client: httpx.Client | None,
    *,
    config=None,
) -> list[dict] | None:
    """One K-line request; raises ``FetchError`` (with its HTTP status, if any) on no answer."""
    from cnequity.sources import sina as sina_source
    from equitylake_core.source import Fetcher

    params = (
        ("symbol", to_sina_symbol(symbol)),
        ("scale", "240"),  # daily
        ("ma", "no"),
        ("datalen", str(int(datalen))),
    )
    request = Request(
        sina_source.BARS,
        f"sina_kline:{symbol}:{int(datalen)}",
        _KLINE_URL,
        params=params,
    )
    owns = client is None
    if client is None:
        client = httpx.Client(timeout=30.0)
    try:
        # A probe and a full-history confirmation are independent requests;
        # each takes the lease itself, so a long probe cannot occupy a slot
        # while it performs its second call.
        policy = sina_source.bars_policy(config, client, headers=_HEADERS)
        fetcher = Fetcher({sina_source.BARS: policy}, archive=archive_for(config))
        return _parse_payload(fetcher.fetch(request).decode("utf-8", "replace"))
    finally:
        if owns:
            client.close()


def archive_for(config):
    """Where K-line answers are kept: the raw archive, when ``[raw_archive]`` names ``daily_bars``."""
    if config is None or not hasattr(config, "meta_root"):
        return None
    if not config.should_archive_raw("daily_bars"):
        return None
    from cnequity.sources import sina as sina_source
    from cnequity.sources.archive import PayloadArchive
    from cnequity.storage.raw_archive import RawPayloadArchive

    kept = RawPayloadArchive(
        config.meta_root,
        enabled=True,
        datasets=["daily_bars"],
        compression=getattr(config, "raw_archive_compression", "gzip"),
        max_payload_bytes=getattr(config, "raw_archive_max_payload_bytes", None),
    )
    return PayloadArchive(kept, "daily_bars", source=sina_source.BARS)


def _row_date(row: dict) -> date | None:
    try:
        return date.fromisoformat(str(row["day"])[:10])
    except (KeyError, ValueError):
        return None


def _same_bar(left: dict, right: dict) -> bool:
    """Whether two vendor rows carry the same OHLCV observation."""
    fields = ("open", "high", "low", "close", "volume")
    try:
        return all(float(left[field]) == float(right[field]) for field in fields)
    except (KeyError, TypeError, ValueError):
        return False


def _without_synthetic_terminal_copies(rows: list[dict]) -> list[dict]:
    """Remove Sina's known post-delisting duplicate terminal observation.

    For some retired ChiNext codes Sina appends the genuine final bar again on
    2021-06-27, preserving every OHLCV value but changing the date. That date
    is a Sunday and can be years after the formal delisting. Restricting the
    rule to an exact OHLCV copy after a 90-day gap avoids treating an ordinary
    unchanged bar, suspension, or zero-volume formal-delisting row as corrupt.
    """
    cleaned = list(rows)
    while len(cleaned) >= 2:
        previous, terminal = cleaned[-2:]
        previous_date = _row_date(previous)
        terminal_date = _row_date(terminal)
        if (
            previous_date is None
            or terminal_date is None
            or terminal_date - previous_date <= _SYNTHETIC_COPY_GAP
            or not _same_bar(previous, terminal)
        ):
            break
        logger.warning(
            "Sina kline: dropping synthetic terminal copy dated %s (source bar %s)",
            terminal_date,
            previous_date,
        )
        cleaned.pop()
    return cleaned


def _datalen_for_window(start: date | None, *, today: date | None = None) -> int:
    """Smallest safe tail for a requested window anchored at the latest bar.

    Sina cannot filter on dates server-side: ``datalen`` always means the most
    recent N bars.  Calendar days since ``start`` are an upper bound on the
    number of trading bars required, and a small buffer absorbs clock/session
    lag.  Historical/full-series callers keep the endpoint ceiling.
    """
    if start is None:
        return _FULL_HISTORY_LEN
    anchor = today or shanghai_today()
    calendar_days = max(0, (anchor - start).days) + 1
    return min(
        _FULL_HISTORY_LEN,
        max(_PROBE_TAIL_LEN, calendar_days + _WINDOW_TAIL_BUFFER_DAYS),
    )


def symbol_exists(symbol: str, *, client: httpx.Client | None = None, config=None) -> date | None:
    """Last trading date Sina has for *symbol*, or None if it never traded.

    A short tail request is cheap enough to sweep the whole A-share code space
    while still letting us reject zero-volume placeholders and Sina's known
    post-delisting duplicate terminal row. This is how delisted codes are
    discovered without treating the vendor's final record as unquestioned
    evidence.
    """
    if config is None:
        rows = _request(symbol, _PROBE_TAIL_LEN, client)
    else:
        rows = _request(symbol, _PROBE_TAIL_LEN, client, config=config)
    if not rows:
        return None

    def _last_positive(candidates: list[dict]) -> date | None:
        for row in reversed(_without_synthetic_terminal_copies(candidates)):
            trade_date = _row_date(row)
            try:
                volume = finite_int64(float(row["volume"]), minimum=1)
            except (KeyError, TypeError, ValueError):
                continue
            if trade_date is not None and volume > 0:
                return trade_date
        return None

    last_positive = _last_positive(rows)
    if last_positive is not None:
        return last_positive

    # A long terminal suspension can fill the cheap probe window with
    # zero-volume placeholders. Confirm that case with the full history before
    # permanently filing the code as never-issued.
    if config is None:
        full_rows = _request(symbol, _FULL_HISTORY_LEN, client)
    else:
        full_rows = _request(symbol, _FULL_HISTORY_LEN, client, config=config)
    return _last_positive(full_rows or [])


def fetch_daily_bars_sina(
    symbol: str,
    *,
    start: date | None = None,
    end: date | None = None,
    datalen: int | None = None,
    client: httpx.Client | None = None,
    config=None,
) -> pl.DataFrame:
    """Unadjusted daily bars for *symbol*, in the curated ``daily_bars`` shape.

    Returns an empty frame (not an error) for a code Sina has never heard of —
    sweeping the code space depends on being able to tell "never issued" from
    "request failed", and a transport failure still raises.
    """
    request_len = _datalen_for_window(start) if datalen is None else int(datalen)
    if config is None:
        rows = _request(symbol, request_len, client)
    else:
        rows = _request(symbol, request_len, client, config=config)
    if not rows:
        return pl.DataFrame(schema={c: DAILY_BARS_SCHEMA[c] for c in _OUTPUT_COLS})
    rows = _without_synthetic_terminal_copies(rows)

    out: list[dict] = []
    for item in rows:
        try:
            trade_date = date.fromisoformat(str(item["day"])[:10])
            open_ = float(item["open"])
            high = float(item["high"])
            low = float(item["low"])
            close = float(item["close"])
            volume = float(item["volume"])
            if not all(math.isfinite(value) for value in (open_, high, low, close, volume)):
                raise ValueError("non-finite numeric value")
            if any(value <= 0 for value in (open_, high, low, close)):
                raise ValueError("non-positive OHLC value")
            out.append(
                {
                    "symbol": symbol,
                    "trade_date": trade_date,
                    "open": open_,
                    "high": high,
                    "low": low,
                    "close": close,
                    "volume": finite_int64(volume, minimum=0),
                    # Sina does not report turnover; leave it null rather than
                    # inventing close × volume, which is not the traded amount.
                    "amount": None,
                }
            )
        except (KeyError, TypeError, ValueError):
            logger.warning("Sina kline: skipping malformed row for %s: %r", symbol, item)
            continue

    df = pl.DataFrame(out, schema={c: DAILY_BARS_SCHEMA[c] for c in _OUTPUT_COLS})
    if start is not None:
        df = df.filter(pl.col("trade_date") >= start)
    if end is not None:
        df = df.filter(pl.col("trade_date") <= end)
    return df.unique(subset=["symbol", "trade_date"], keep="last").sort("trade_date")


# --- the batch quote ---------------------------------------------------------

_QUOTE_URL = "https://hq.sinajs.cn/list="
#: Codes per request; 800 measured to answer in full with a ~7 KB URL.
BATCH_SIZE = 800
_LINE = re.compile(r'^var hq_str_(?P<code>[a-z]{2}\d{6})="(?P<body>[^"]*)";?\s*$')
_SUFFIX = {"sh": "SH", "sz": "SZ", "bj": "BJ"}
_QUOTE_SCHEMA = {
    "symbol": pl.Utf8,
    "trade_date": pl.Date,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "pre_close": pl.Float64,
    "volume": pl.Int64,
    "amount": pl.Float64,
}


class SinaQuotesError(RuntimeError):
    """A response that is not Sina's quote format."""


def _number(text: str) -> float | None:
    try:
        value = float(text)
    except (TypeError, ValueError):
        return None
    return value if value == value else None


def quote_lines(text: str) -> list[tuple[str, list[str]]]:
    """``(symbol, fields)`` of each quote line in a ``hq.sinajs.cn`` body, in order.

    Fields: name, open, prev_close, last, high, low, bid, ask, volume (shares),
    amount (yuan), five levels of (bid volume, bid) then of (ask volume, ask),
    date, time, status, and per-board extras. A code Sina does not know
    answers with an empty string and is left out. The one line reader for
    both the daily-bar peer and realtime quotes.
    """
    out: list[tuple[str, list[str]]] = []
    seen = 0
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        match = _LINE.match(line)
        if match is None:
            raise SinaQuotesError(f"unexpected Sina quote line: {line[:80]!r}")
        seen += 1
        fields = match.group("body").split(",")
        if len(fields) < 32:
            continue  # an unknown or retired code answers with an empty string
        code = match.group("code")
        out.append((f"{code[2:]}.{_SUFFIX[code[:2]]}", fields))
    if text.strip() and not seen:
        raise SinaQuotesError("Sina quote response has no quote lines")
    return out


def parse_quote_lines(text: str, trade_date: date) -> list[dict]:
    """Rows for *trade_date* from a ``hq.sinajs.cn`` response body (see :func:`quote_lines`)."""
    rows: list[dict] = []
    for symbol, fields in quote_lines(text):
        try:
            quoted = date.fromisoformat(fields[30])
        except ValueError:
            continue
        open_, pre_close, last, high, low = (_number(fields[i]) for i in range(1, 6))
        volume, amount = _number(fields[8]), _number(fields[9])
        if quoted != trade_date or not volume or None in (open_, last, high, low):
            continue
        rows.append(
            {
                "symbol": symbol,
                "trade_date": quoted,
                "open": open_,
                "high": high,
                "low": low,
                "close": last,
                "pre_close": pre_close or None,
                "volume": int(volume),
                "amount": amount,
            }
        )
    return rows


def fetch_daily_bars_sina_quotes(
    trade_date: date,
    symbols: Iterable[str],
    *,
    config=None,
    client: httpx.Client | None = None,
) -> pl.DataFrame:
    """*trade_date*'s bar for each of *symbols* that traded that session.

    Sina's batch quote endpoint as a same-day, whole-market daily bar.

    ``hq.sinajs.cn/list=sh600519,sz000001,...`` answers 800 codes in one request
    (measured 2026-11-24: 800 asked, 800 answered, about one second). After the
    close each line is that session's final bar: open, high, low, last price (the
    close), previous close, volume in shares and amount in yuan, stamped with the
    quote's date. The previous close is the exchange's: on 2026-12-24 it equalled
    the published one for all 7,134 SH/SZ/BJ securities compared, six of them on
    an ex-date.
    It is a different vendor from TDX and from the exchanges, which publish most
    of a session's first-published rows, so it serves as the independent peer the
    ``daily_bars`` revision gate compares against. On 2026-11-24 its values for
    600519.SH, 000001.SZ and 920001.BJ equalled the lake's; TDX live quotes round
    volume to hundreds of shares, well inside the gate's tolerance.

    A line whose date is not the requested session (a suspended code keeps its
    last trading day) or whose volume is zero says nothing about that session and
    is dropped.
    """
    from cnequity.sources import sina as sina_source
    from equitylake_core.source import Fetcher

    codes = sorted({to_sina_symbol(symbol) for symbol in symbols})
    # One client for every batch, so the batches share a connection.
    owns = client is None
    http = client or httpx.Client(timeout=30.0)
    rows: list[dict] = []
    try:
        policy = sina_source.policy(config, http, headers=_HEADERS)
        fetcher = Fetcher({sina_source.SOURCE: policy})
        for start in range(0, len(codes), BATCH_SIZE):
            batch = codes[start : start + BATCH_SIZE]
            request = Request(
                sina_source.SOURCE,
                f"sina_quotes:{trade_date.isoformat()}:{batch[0]}+{len(batch)}",
                _QUOTE_URL + ",".join(batch),
                archive=False,
            )
            text = fetcher.fetch(request).decode("gb18030", errors="replace")
            rows.extend(parse_quote_lines(text, trade_date))
    finally:
        if owns:
            http.close()
    return pl.DataFrame(rows, schema=_QUOTE_SCHEMA)
