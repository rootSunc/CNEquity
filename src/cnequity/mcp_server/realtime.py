"""Realtime quotes for an agent: ``get_quote``, ``get_market_snapshot`` and ``get_intraday``.

These answer "what is it trading at now", which no lake holds, so they are
offered with or without a lake and need no ``--live``. Every payload says it
was fetched just now and not stored, names the session and whether it is
live, and, when it is not, says so in a warning: a model that reads Friday's
close on a Saturday as a live price will tell the user so with confidence.

The caps are tighter than the Python API's: 80 symbols a call, a board cut to
200 rows. An agent can loop, and these are the same vendors the daily
pipeline depends on.
"""

from __future__ import annotations

import threading
from typing import Any

from cnequity.config import Config
from cnequity.mcp_server.tools import ToolError, _scalar, _symbols
from equitylake_core.realtime import (
    DEPTH_COLUMNS,
    Limits,
    RealtimeLimitError,
    RealtimeResult,
    RealtimeUnavailable,
    UnknownSymbol,
)

MAX_SYMBOLS = 80
MAX_TOP = 200
DEFAULT_TOP = 20
LIMITS = Limits(max_symbols=MAX_SYMBOLS, watch_symbols=0)
BOARDS = ("all", "sh", "sz", "bj", "main", "chinext", "star", "etf")

#: What a row carries; the session and fetch time are said once. Each row
#: still names its origin so a lake name and a live quote stay apart.
COLUMNS = (
    "symbol",
    "name",
    "lake_name",
    "name_flag",
    "origin",
    "last",
    "change",
    "pct_change",
    "open",
    "high",
    "low",
    "prev_close",
    "avg_price",
    "volume",
    "amount",
    "limit_up",
    "limit_down",
    "turnover_rate",
    "volume_ratio",
    "float_mcap",
    "total_mcap",
    "quote_time",
    "status",
    "is_stale",
    "source",
)

UNITS = (
    "Fetched from the vendor just now; not stored in the lake. Prices in yuan, unadjusted. "
    "volume in shares (an index: the vendor's units), amount in yuan, pct_change and "
    "turnover_rate in percent, float_mcap/total_mcap in yuan. name_flag is the vendor's "
    "prefix: XD ex-dividend today, XR ex-rights, DR both, N first trading day, C a new "
    "listing's early days without price limits."
)

INTRADAY_COLUMNS = ("minute", "price", "avg_price", "volume", "amount", "source")
INTRADAY_UNITS = (
    "Fetched from the vendor just now; not stored in the lake. One row per bar, labelled by "
    "the minute it ends (09:31 holds the opening auction, 15:00 the closing one), as the "
    "lake's minute_bars. price is the bar's last price in yuan, avg_price the session's "
    "running average price, volume (shares; an index: the vendor's units) and amount (yuan) "
    "the bar's own. During the session the last bar may still be forming."
)
TICK_COLUMNS = ("time", "price", "volume", "amount", "side", "source")
TICK_UNITS = (
    "Fetched from the vendor just now; not stored in the lake. One row per trade, oldest "
    "first: price in yuan, volume in shares, amount in yuan (null where the source gives "
    "none), side buy, sell or neutral. time is to the second (Tencent) or the minute "
    "(TDX; see precision)."
)
#: The most trades one ``get_ticks`` call returns.
MAX_TICKS = 2000
#: Minutes a bar of ``get_intraday`` may span: each divides a half-session (120).
EVERY = (1, 5, 15, 30, 60)

_clients: dict[int, Any] = {}
_lock = threading.Lock()


def _client(config: Config):
    from cnequity.realtime import Client

    with _lock:
        client = _clients.get(id(config))
        if client is None:
            client = _clients[id(config)] = Client(config, limits=LIMITS)
        return client


def get_quote(config: Config, *, symbols: Any, depth: bool = False) -> dict:
    """The current quote of each symbol; names and pinyin resolve too."""
    wanted = _symbols(symbols)
    if not wanted:
        raise ToolError("symbols is required: codes such as '600519.SH', or names such as '茅台'")
    if len(wanted) > MAX_SYMBOLS:
        raise ToolError(
            f"at most {MAX_SYMBOLS} symbols per call, got {len(wanted)}; for a whole board "
            "use get_market_snapshot"
        )
    return _answer(lambda: _client(config).quote_with_receipt(wanted, depth=bool(depth)), depth)


def get_market_snapshot(
    config: Config,
    *,
    board: str | None = None,
    sort: str = "pct_change",
    descending: bool = True,
    top: int | None = None,
) -> dict:
    """A board ranked by one column, the first *top* rows."""
    key = board or "all"
    if key not in BOARDS:
        raise ToolError(f"board must be one of {', '.join(BOARDS)}, got {board!r}")
    if sort not in COLUMNS or sort in ("symbol", "name", "name_flag", "status", "source"):
        raise ToolError(f"sort must be a numeric column such as pct_change or amount, got {sort!r}")
    try:
        cut = DEFAULT_TOP if top is None else max(1, min(int(top), MAX_TOP))
    except (TypeError, ValueError):
        raise ToolError(f"top must be an integer, got {top!r}") from None

    def ask() -> RealtimeResult:
        return _client(config).market_with_receipt(
            board=key, sort=sort, descending=bool(descending), top=cut
        )

    payload = _answer(ask, depth=False)
    payload["board"] = key
    payload["sort"] = {"column": sort, "descending": bool(descending)}
    return payload


def get_intraday(config: Config, *, symbol: Any, every: int | None = None) -> dict:
    """One symbol's minute line for the session, in bars of *every* minutes."""
    wanted = _symbols(symbol)
    if not wanted or len(wanted) != 1:
        raise ToolError("symbol is required: one code such as '600519.SH', or a name")
    try:
        span = 1 if every is None else int(every)
    except (TypeError, ValueError):
        span = 0
    if span not in EVERY:
        raise ToolError(f"every must be one of {', '.join(map(str, EVERY))}, got {every!r}")
    (one,) = wanted

    def ask() -> RealtimeResult:
        result = _client(config).intraday_with_receipt(one)
        return RealtimeResult(_bars(result.frame, span), result.receipt)

    out = _answer(ask, depth=False, columns=INTRADAY_COLUMNS, units=INTRADAY_UNITS)
    out["every"] = span
    return out


def get_ticks(config: Config, *, symbol: Any, last: int | None = None) -> dict:
    """One symbol's latest *last* trades of the session (default 100)."""
    wanted = _symbols(symbol)
    if not wanted or len(wanted) != 1:
        raise ToolError("symbol is required: one code such as '600519.SH', or a name")
    try:
        count = 100 if last is None else max(1, min(int(last), MAX_TICKS))
    except (TypeError, ValueError):
        raise ToolError(f"last must be an integer, got {last!r}") from None
    (one,) = wanted
    out = _answer(
        lambda: _client(config).ticks_with_receipt(one, last=count),
        depth=False,
        columns=TICK_COLUMNS,
        units=TICK_UNITS,
    )
    out["last"] = count
    return out


def _bars(frame, span: int):
    """*frame*'s one-minute bars merged *span* at a time within each half-session.

    A bar takes its last minute's label, price and running average and the sum
    of its volumes and amounts; an amount the source does not give (Beijing)
    stays null rather than summing to zero.
    """
    import polars as pl

    if span == 1 or not frame.height:
        return frame
    afternoon = pl.col("minute").dt.hour() >= 13
    ranked = frame.with_columns(_half=afternoon).with_columns(
        _slot=pl.int_range(pl.len()).over("_half") // span
    )
    amount = pl.col("amount")
    return (
        ranked.group_by("_half", "_slot", maintain_order=True)
        .agg(
            pl.col("symbol").last(),
            pl.col("minute").last(),
            pl.col("price").last(),
            pl.col("avg_price").last(),
            pl.col("volume").sum(),
            pl.when(amount.is_not_null().any()).then(amount.sum()).alias("amount"),
            pl.col("source").last(),
        )
        .drop("_half", "_slot")
    )


def _answer(ask, depth: bool, *, columns=COLUMNS, units: str = UNITS) -> dict:
    try:
        result = ask()
    except UnknownSymbol as exc:
        raise ToolError(f"{exc} Pass the code with its suffix, e.g. 600519.SH.") from None
    except (RealtimeLimitError, ValueError) as exc:
        raise ToolError(str(exc)) from None
    except RealtimeUnavailable as exc:
        raise ToolError(f"no realtime source answered: {exc}") from None
    return payload(result, depth=depth, columns=columns, units=units)


def payload(result: RealtimeResult, *, depth: bool, columns=COLUMNS, units: str = UNITS) -> dict:
    frame = result.frame
    wanted = [*columns, *(DEPTH_COLUMNS if depth else ())]
    page = frame.select([name for name in wanted if name in frame.columns])
    # Quote rows name their origin so a lake name and a live quote stay apart.
    # The minute line and the trade list are always fetched just now; their
    # column lists do not carry that field.
    if "origin" in columns and "origin" not in page.columns:
        import polars as pl

        page = page.with_columns(origin=pl.lit("realtime"))
    receipt = result.receipt
    session = receipt.session
    out: dict[str, Any] = {
        "origin": "realtime",
        "session": {"date": session.date.isoformat(), "state": session.state, "live": session.live},
        "asked_at": receipt.asked_at.isoformat(),
        "columns": page.columns,
        "rows": [[_scalar(value) for value in row] for row in page.iter_rows()],
        "returned": page.height,
        "sources": sorted(set(frame["source"].drop_nulls().to_list())),
        "units": units,
    }
    if receipt.missing:
        out["missing"] = dict(receipt.missing)
    if receipt.precision:
        out["precision"] = {column: dict(by) for column, by in receipt.precision.items()}
    if not session.live:
        out["warning"] = (
            f"The session of {session.date.isoformat()} is {session.state}: these are that "
            "session's last prices, not live ones. Say so when quoting them."
        )
    return out
