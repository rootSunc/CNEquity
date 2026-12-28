"""``cne.bars``: the lake's bars, with the current session's from the live quote or minute line.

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

**Minute bars** (``freq="1m"`` or ``"5m"``) come from ``minute_bars`` and
``minute_bars_5m``; with ``include_now`` the session the lake does not hold
yet is added from TDX's minute K-lines, the source those datasets are written
from, so the bars are the same OHLC the daily update will store (the forming
bar keeps moving until its minute ends). They take the session's factor as
the daily row would (above), and ``qfq`` re-anchors the lake's minutes the
same way. Minute bars cover stocks and funds, including Beijing stocks.

Index levels are not adjusted. An index's volume is converted to the lake's
``index_bars`` unit, the quote's number over 100 (checked on 000001.SH,
399001.SZ and 000300.SH on 2026-12-18; 399006.SZ's lake bar and quote count
differently, 6% apart in volume and 1% in amount).
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta

import polars as pl

from cnequity.realtime._symbols import asset
from cnequity.realtime.market import previous_session

#: The adjusted columns ``load()`` adds to ``daily_bars``.
ADJUSTED = ("open", "high", "low", "close")
#: ``freq`` -> the lake's dataset of those bars.
DATASETS = {"1d": "daily_bars", "1m": "minute_bars", "5m": "minute_bars_5m"}
#: Calendar days of daily bars read to find the factor the live session follows.
FACTOR_LOOKBACK_DAYS = 31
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
    freq: str = "1d",
) -> pl.DataFrame:
    """Bars of *symbols* from the lake, plus the live session's when *include_now*.

    With no lake, unadjusted daily bars are fetched from the vendors and cached
    for the day. ``adjust=`` and minute bars still need a lake.
    """
    from cnequity.query import load

    if freq not in DATASETS:
        raise ValueError(f"freq must be one of {', '.join(DATASETS)}, got {freq!r}")
    if client.config is None:
        if freq != "1d":
            raise ValueError(
                f"freq={freq!r} reads the lake's minute bars and no lake config was found; "
                "intraday() fetches the current session's minute line without one"
            )
        from cnequity.realtime.live_bars import live_bars

        return live_bars(
            client, symbols, start=start, end=end, adjust=adjust, include_now=include_now
        )
    queries = [symbols] if isinstance(symbols, str) else list(symbols)
    resolved = list(dict.fromkeys(client._market.resolve(queries)))
    if freq != "1d":
        return minute_bars(
            client, resolved, freq, start=start, end=end, adjust=adjust, include_now=include_now
        )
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
    rows, ratios = _now_rows(client, history, symbols, adjust=adjust, end=end)
    if not rows:
        return history
    now = pl.DataFrame(rows, infer_schema_length=None)
    if adjust == "qfq" and history.height:
        history = _reanchored(history, ratios)
    return pl.concat([history, now], how="diagonal_relaxed")


def _now_rows(
    client, history: pl.DataFrame, symbols: list[str], *, adjust: str | None, end: date | None
) -> tuple[list[dict], dict[str, float | None]]:
    """Each symbol's live session bar the lake lacks, and the ratio its factor moved by."""
    quotes = client.quote_with_receipt(symbols).frame
    if not quotes.height:
        return [], {}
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
    return rows, ratios


def minute_bars(
    client,
    symbols: list[str],
    freq: str,
    *,
    start=None,
    end=None,
    adjust: str | None = None,
    include_now: bool = False,
) -> pl.DataFrame:
    """The lake's *freq* minute bars of *symbols*, plus the live session's when *include_now*."""
    from cnequity.query import load

    indices = [symbol for symbol in symbols if asset(symbol) == "index"]
    if indices:
        raise ValueError(f"the lake keeps no minute bars of indices: {', '.join(indices)}")
    history = load(
        DATASETS[freq],
        start=start,
        end=end,
        adjust=adjust,  # type: ignore[arg-type]
        symbols=symbols,
        config=client.config,
    ).with_columns(origin=pl.lit("lake"))
    if include_now:
        history = with_minutes_now(client, history, symbols, freq, adjust=adjust, end=_day(end))
    if not history.height:
        return history
    return history.sort("symbol", "bar_time", maintain_order=True)


def with_minutes_now(
    client,
    history: pl.DataFrame,
    symbols: list[str],
    freq: str,
    *,
    adjust: str | None,
    end: date | None,
) -> pl.DataFrame:
    """*history* (minute bars, ``origin`` set) plus the live session's minute bars the lake lacks."""
    from cnequity.domain.market_profile import served
    from cnequity.query import load

    wanted = served("tdx_minute_bars", symbols)
    if not wanted:
        return history
    # The daily row the live session would get says which session it is and
    # which factor it takes.
    today = client._market.session(datetime.now(UTC)).date
    daily = load(
        "daily_bars",
        start=today - timedelta(days=FACTOR_LOOKBACK_DAYS),
        end=end,
        adjust=adjust,  # type: ignore[arg-type]
        symbols=wanted,
        config=client.config,
    )
    rows, ratios = _now_rows(client, daily, wanted, adjust=adjust, end=end)
    sessions = {row["symbol"]: row for row in rows}
    held = (
        dict(history.group_by("symbol").agg(pl.col("trade_date").max()).iter_rows())
        if history.height
        else {}
    )
    asked = [
        symbol
        for symbol, row in sessions.items()
        if held.get(symbol) is None or row["trade_date"] > held[symbol]
    ]
    live = live_minute_bars(client, asked, freq, {s: sessions[s]["trade_date"] for s in asked})
    if not live.height:
        return history
    if any(s.endswith(".BJ") for s in asked):
        from cnequity.query.minute_opening import reconcile_beijing_openings

        def one_minute(candidates: pl.DataFrame) -> pl.DataFrame:
            names = candidates["symbol"].unique().to_list()
            return live_minute_bars(
                client, names, "1m", {s: sessions[s]["trade_date"] for s in names}
            )

        live = reconcile_beijing_openings(
            live, freq, pl.DataFrame(rows, infer_schema_length=None), one_minute
        )
    if adjust is not None:
        factor = pl.col("symbol").replace_strict(
            {s: _own_factor(sessions[s]) for s in asked}, default=None, return_dtype=pl.Float64
        )
        exact = pl.col("symbol").replace_strict(
            {s: bool(sessions[s].get("adj_is_exact")) for s in asked},
            default=False,
            return_dtype=pl.Boolean,
        )
        live = live.with_columns(
            *((pl.col(column) * factor).alias(f"adj_{column}") for column in ADJUSTED),
            adj_is_exact=exact,
        )
        if adjust == "qfq" and history.height:
            history = _reanchored(history, {s: ratios.get(s) for s in asked})
    return pl.concat([history, live], how="diagonal_relaxed")


def _own_factor(row: dict) -> float | None:
    """The factor the live daily row was adjusted by."""
    close, adjusted = row.get("close"), row.get("adj_close")
    return adjusted / close if close and adjusted is not None else None


def live_minute_bars(
    client, symbols: list[str], freq: str, sessions: dict[str, date]
) -> pl.DataFrame:
    """*symbols*' *freq* bars of their live session, from TDX's minute K-lines."""
    from cnequity.datasets.minute_bars.source import _rows_to_dicts, page_request, records
    from cnequity.sources import tdx
    from equitylake_core.source import Fetcher, FetchError

    if not symbols:
        return pl.DataFrame()
    dataset = DATASETS[freq]
    requests = [page_request(dataset, symbol, freq, 0) for symbol in symbols]
    fetcher = Fetcher({tdx.SOURCE: client._sources.tdx_policy})
    fetched_at = datetime.now(UTC)
    out: list[dict] = []
    for symbol, request, body in zip(symbols, requests, fetcher.fetch_all(requests), strict=True):
        if isinstance(body, FetchError):
            continue
        try:
            rows = records(request, body)
        except FetchError:
            continue
        day = sessions[symbol]
        out.extend(_rows_to_dicts(rows, symbol, freq, day, day)[0])
    if not out:
        return pl.DataFrame()
    return pl.DataFrame(out, infer_schema_length=None).with_columns(
        source=pl.lit(tdx.SOURCE), fetched_at=pl.lit(fetched_at), origin=pl.lit("realtime")
    )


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
