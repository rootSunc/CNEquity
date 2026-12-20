"""``cne.bars``: the lake's daily bars, with the current session's bar from the live quote.

The lake holds a session's bar once the daily update has run; until then, and
during the session, ``include_now=True`` adds one more row per symbol, made
from its quote: open, high, low, the latest price as the close, the exchange's
previous close, volume and amount so far. It is marked ``origin="realtime"``
(lake rows ``"lake"``) and is not written anywhere. Stocks and funds come
from ``daily_bars``, indices from ``index_bars``.

**Adjusted prices.** The lake has no factor for a session it does not hold
yet. The market's rule makes it: a session's ``hfq`` factor is the one
before times the lake's last close over the exchange's previous close, which
on an ex-date is already the adjusted one (checked on 600519.SH, ex-dividend
on 2026-12-18: 8.882513 × 1512.0 / 1486.4 = 9.035495, the lake's factor).
So:

* on a session with no corporate action (previous close = last close) the
  factor carries over and the row is as exact as the bar before it;
* on an ex-date the factor is derived as above and the row is marked
  ``adj_is_exact=False`` until the lake has the session's own factor. A fund's
  ``hfq`` counts splits only, and a fall in its previous close cannot tell a
  split from a distribution, so its factor carries over instead (also
  inexact); its ``total_return`` takes the derived one;
* ``qfq`` anchors on the last bar, which is now the live one: every earlier
  row is divided by the same ratio, as the lake will do once it has the
  session;
* a lake that misses the session before (the daily update is behind) cannot
  say what the previous close follows; the factor carries over, inexact.

Index levels are not adjusted. An index's volume is converted to the lake's
``index_bars`` unit, the quote's number over 100 (checked on 000001.SH,
399001.SZ and 000300.SH on 2026-12-18; 399006.SZ's lake bar and quote count
differently, 6% apart in volume and 1% in amount).
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, date

import polars as pl

from cnequity.realtime._symbols import asset
from cnequity.realtime.market import previous_session

#: The adjusted columns ``load()`` adds to ``daily_bars``.
ADJUSTED = ("open", "high", "low", "close")
#: How many quote units make one unit of ``index_bars`` volume.
INDEX_VOLUME_DIVISOR = 100
_STOCKS = frozenset({"stock", "b_stock"})


def bars(
    client,
    symbols: str | Sequence[str],
    *,
    start=None,
    end=None,
    adjust: str | None = None,
    include_now: bool = False,
) -> pl.DataFrame:
    """Daily bars of *symbols* from the lake, plus the live session's when *include_now*.

    With no lake, unadjusted bars are fetched from the vendors and cached for
    the day. ``adjust=`` still needs a lake.
    """
    from cnequity.query import load

    if client.config is None:
        from cnequity.realtime.live_bars import live_bars

        return live_bars(
            client, symbols, start=start, end=end, adjust=adjust, include_now=include_now
        )
    queries = [symbols] if isinstance(symbols, str) else list(symbols)
    resolved = list(dict.fromkeys(client._market.resolve(queries)))
    indices = [symbol for symbol in resolved if asset(symbol) == "index"]
    securities = [symbol for symbol in resolved if symbol not in indices]
    end_day = _day(end)
    parts = []
    if securities:
        frame = load(
            "daily_bars",
            start=start,
            end=end,
            adjust=adjust,  # type: ignore[arg-type]
            symbols=securities,
            config=client.config,
        )
        parts.append(frame.with_columns(origin=pl.lit("lake")))
    if indices:
        frame = load("index_bars", start=start, end=end, symbols=indices, config=client.config)
        parts.append(frame.with_columns(origin=pl.lit("lake")))
    history = pl.concat(parts, how="diagonal_relaxed") if parts else pl.DataFrame()
    if include_now:
        history = _with_now(client, history, resolved, adjust=adjust, end=end_day)
    if not history.height:
        return history
    return history.sort("symbol", "trade_date", maintain_order=True)


def _day(value) -> date | None:
    if value is None or isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


def _with_now(
    client, history: pl.DataFrame, symbols: list[str], *, adjust: str | None, end: date | None
) -> pl.DataFrame:
    quotes = client.quote(symbols)
    if not quotes.height:
        return history
    last = (
        history.sort("trade_date").group_by("symbol").last()
        if history.height
        else pl.DataFrame(schema={"symbol": pl.Utf8, "trade_date": pl.Date})
    )
    by_symbol = {row["symbol"]: row for row in last.iter_rows(named=True)}
    rows, ratios = [], {}
    for quote in quotes.iter_rows(named=True):
        symbol, day = quote["symbol"], quote["session_date"]
        before = by_symbol.get(symbol)
        if quote["last"] is None or (end is not None and day > end):
            continue
        if before is not None and day <= before["trade_date"]:
            continue  # the lake already has this session
        row, ratio = _now_row(quote, before, adjust)
        rows.append(row)
        ratios[symbol] = ratio
    if not rows:
        return history
    now = pl.DataFrame(rows, infer_schema_length=None)
    if adjust == "qfq" and history.height:
        history = _reanchored(history, ratios)
    return pl.concat([history, now], how="diagonal_relaxed")


def _now_row(quote: dict, before: dict | None, adjust: str | None) -> tuple[dict, float | None]:
    """The live session's bar, and the ratio its factor moved by (``None``: not derived)."""
    symbol = quote["symbol"]
    kind = asset(symbol)
    volume = quote["volume"]
    if kind == "index" and volume is not None:
        volume = volume // INDEX_VOLUME_DIVISOR
    row = {
        "symbol": symbol,
        "trade_date": quote["session_date"],
        "open": quote["open"],
        "high": quote["high"],
        "low": quote["low"],
        "close": quote["last"],
        "pre_close": quote["prev_close"],
        "volume": volume,
        "amount": quote["amount"],
        "source": quote["source"],
        # The lake stamps fetches in UTC.
        "fetched_at": quote["fetched_at"].astimezone(UTC) if quote["fetched_at"] else None,
        "origin": "realtime",
    }
    if kind == "index":
        row["frequency"] = "1d"
    if adjust is None or kind == "index":
        return row, 1.0
    ratio, exact = _factor_step(quote, before, kind, adjust)
    factor = 1.0
    if before is not None and before.get("adj_close") is not None and before["close"]:
        factor = before["adj_close"] / before["close"]
        exact = exact and bool(before.get("adj_is_exact"))
    else:
        exact = False
    # qfq anchors on this bar, so its own factor is one.
    own = 1.0 if adjust == "qfq" else factor * (ratio or 1.0)
    for column in ADJUSTED:
        value = row[column]
        row[f"adj_{column}"] = value * own if value is not None else None
    row["adj_is_exact"] = exact
    return row, ratio


def _factor_step(
    quote: dict, before: dict | None, kind: str | None, adjust: str
) -> tuple[float | None, bool]:
    """How the factor moves into the live session, and whether that is exact."""
    if before is None or not before.get("close") or not quote["prev_close"]:
        return None, False
    if previous_session(quote["session_date"]) != before["trade_date"]:
        return None, False  # the lake misses the session before
    close, prev = before["close"], quote["prev_close"]
    if round(close, 3) == round(prev, 3):
        return 1.0, True
    if kind in _STOCKS or adjust == "total_return":
        return close / prev, False
    return None, False  # a fund's split-only hfq: a split or a distribution?


def _reanchored(history: pl.DataFrame, ratios: dict[str, float | None]) -> pl.DataFrame:
    """qfq rows anchored on the live bar instead of the lake's last one."""
    scale = pl.col("symbol").replace_strict(
        {symbol: 1 / ratio for symbol, ratio in ratios.items() if ratio},
        default=1.0,
        return_dtype=pl.Float64,
    )
    present = [f"adj_{column}" for column in ADJUSTED if f"adj_{column}" in history.columns]
    # A factor that carried over (ratio None) leaves the anchor where it was.
    return history.with_columns([pl.col(column) * scale for column in present])
