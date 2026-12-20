"""Realtime quotes for an agent: ``get_quote`` and ``get_market_snapshot``.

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

#: What a row carries; the session, origin and fetch time are said once.
COLUMNS = (
    "symbol",
    "name",
    "name_flag",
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


def _answer(ask, depth: bool) -> dict:
    try:
        result = ask()
    except UnknownSymbol as exc:
        raise ToolError(f"{exc} Pass the code with its suffix, e.g. 600519.SH.") from None
    except (RealtimeLimitError, ValueError) as exc:
        raise ToolError(str(exc)) from None
    except RealtimeUnavailable as exc:
        raise ToolError(f"no realtime source answered: {exc}") from None
    return payload(result, depth=depth)


def payload(result: RealtimeResult, *, depth: bool) -> dict:
    frame = result.frame
    wanted = [*COLUMNS, *(DEPTH_COLUMNS if depth else ())]
    page = frame.select([name for name in wanted if name in frame.columns])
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
        "units": UNITS,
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
