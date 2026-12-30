"""Realtime quotes for an agent: ``get_quote``, ``get_market_snapshot``, ``get_intraday``,
``get_ticks``, ``get_futures_quote``, ``get_options``, ``get_sectors``, ``get_limit_pool``, and ``get_movers``.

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
from cnequity.realtime import price_moves, sector_ranking
from cnequity.realtime.minutes import EVERY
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
BOARDS = ("all", "sh", "sz", "bj", "main", "chinext", "star", "etf", "cb")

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
    "Fetched from the vendor just now; not stored in the lake. Prices in yuan, unadjusted "
    "(a convertible bond: per 100 yuan face). volume in shares (a convertible bond: 张; an "
    "index: the vendor's units), amount in yuan, pct_change and "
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
FUTURES_COLUMNS = (
    "symbol",
    "name",
    "last",
    "change",
    "pct_change",
    "open",
    "high",
    "low",
    "prev_close",
    "settle",
    "avg_price",
    "volume",
    "amount",
    "open_interest",
    "limit_up",
    "limit_down",
    "quote_time",
    "session_date",
    "session_state",
    "is_stale",
)
FUTURES_UNITS = (
    "Fetched from Sina just now; not stored in the lake. Prices in the contract's quote unit "
    "(yuan per ton, per gram, index points...). prev_close is the previous settlement, so "
    "change and pct_change follow the exchanges' convention. volume and open_interest in "
    "lots counted one side, as the lake's futures_bars; amount in yuan (outside CFFEX "
    "derived from the VWAP, see precision). settle is null until the exchange settles. "
    "Products keep different hours (night sessions end 23:00, 01:00 or 02:30, or there is "
    "none): each row's session_state and session_date are its own product's; a night "
    "belongs to the next trading day."
)
FUTURES_INTRADAY_COLUMNS = ("minute", "price", "avg_price", "volume", "open_interest", "source")
FUTURES_INTRADAY_UNITS = (
    "Fetched from Sina just now; not stored in the lake. One row per bar, labelled by the minute "
    "it ends, the night session first; a minute without a trade has no row, and no bar spans a "
    "break. price is the bar's last price in the contract's quote unit, avg_price the trading "
    "day's VWAP so far, volume the bar's lots, open_interest the lots open at its end. Sina "
    "gives no turnover by the minute."
)
OPTION_COLUMNS = (
    "symbol",
    "name",
    "underlying_symbol",
    "option_type",
    "strike",
    "expiry_date",
    "last",
    "change",
    "pct_change",
    "prev_close",
    "open",
    "high",
    "low",
    "bid1",
    "ask1",
    "volume",
    "amount",
    "open_interest",
    "multiplier",
    "quote_time",
    "session_state",
    "is_stale",
)
CHAIN_COLUMNS = (
    "symbol",
    "expiry_date",
    "strike",
    "option_type",
    "last",
    "pct_change",
    "bid1",
    "ask1",
    "volume",
    "open_interest",
    "underlying_last",
    "forward",
    "mark",
    "mark_basis",
    "iv",
    "delta",
    "gamma",
    "vega",
    "theta",
    "greeks_status",
    "is_stale",
)
OPTION_UNITS = (
    "Fetched from Sina just now; not stored in the lake. Prices per unit of the underlying, as "
    "quoted; one lot is multiplier units. prev_close is the previous settlement, so pct_change "
    "follows the exchanges. volume and open_interest in lots, amount in yuan. A line keeps the "
    "day of its last trade: is_stale marks a strike not traded in the current trading day, "
    "whose figures are that earlier day's."
)
CHAIN_UNITS = (
    f"{OPTION_UNITS} iv and Greeks are worked out here, not published: iv as a fraction (0.15 is "
    "15%), vega per 1.00 of volatility, theta per year, as the lake's option_greeks. They "
    "price mark (mark_basis: mid of bid and ask, or last trade) off forward (the futures "
    "price, or put-call parity for an index or ETF); greeks_status says why a row has none."
)
FUTURES_BOARDS = ("all", "shf", "ine", "dce", "czc", "cfe", "gfe")
SECTOR_KINDS = ("industry", "industry_l2", "concept", "region")
SECTOR_COLUMNS = (
    "code",
    "name",
    "kind",
    "pct_change",
    "last",
    "speed",
    "amount",
    "turnover_rate",
    "volume_ratio",
    "up_count",
    "member_count",
    "est_main_net_inflow",
    "est_main_net_inflow_5d",
    "pct_change_5d",
    "pct_change_20d",
    "pct_change_ytd",
    "total_mcap",
    "leader_symbol",
    "leader_name",
    "leader_pct_change",
    "session_date",
    "is_stale",
)
SECTOR_UNITS = (
    "Fetched from Tencent just now; not stored in the lake. last is the level of Tencent's own "
    "index for the sector. pct_change (and _5d, _20d, _ytd), speed and turnover_rate in percent, "
    "amount and total_mcap in yuan. up_count of member_count stocks are up. "
    "est_main_net_inflow is the vendor's estimate from order sizes, in yuan, not a "
    "disclosed figure: call it an estimate. code is the Shenwan index code for an industry and "
    "Tencent's own code for a concept, style or region."
)
POOL_STATES = ("up", "broken", "down", "all")
POOL_BOARDS = ("all", "sh", "sz", "bj", "main", "chinext", "star")
POOL_COLUMNS = (
    "symbol",
    "name",
    "name_flag",
    "state",
    "last",
    "pct_change",
    "limit_up",
    "limit_down",
    "sealed",
    "seal_volume",
    "seal_amount",
    "limit_up_streak",
    "high",
    "amount",
    "turnover_rate",
    "float_mcap",
    "quote_time",
    "is_stale",
)
POOL_UNITS = (
    "Worked out just now from the whole board's quotes; not stored in the lake. state: up (at "
    "the upper limit now), broken (touched it today, below it now), down (at the lower limit "
    "now). sealed: no order on the other side of the book. seal_volume (shares) and "
    "seal_amount (yuan) are the orders queued at the limit. limit_up_streak counts sessions "
    "in a row closed at the upper limit, today included for up; null when the lake cannot tell. "
    "The time a stock first reached its limit is not known. Prices in yuan, pct_change and "
    "turnover_rate in percent."
)
MOVER_COLUMNS = tuple(name for name in price_moves.SCHEMA if name not in ("source", "origin"))
MOVER_UNITS = (
    "Worked out just now from the whole board's quotes; not stored in the lake. speed is the "
    "percent change over the window, pct_change over the previous close. basis: vendor "
    "(Tencent's own figure, over about five minutes) or snapshots (this board against the one "
    "seen window_seconds ago). window_amount (yuan traded in the window) and amount_pace (that "
    "over the stock's own pace earlier today: 3 is three times it) are null for vendor. "
    "amount and float_mcap in yuan, turnover_rate in percent."
)
#: The most trades one ``get_ticks`` call returns.
MAX_TICKS = 2000

#: One client per config object. A client keeps its config, so an id stays that
#: config's for as long as it is here.
_clients: dict[int, Any] = {}
_lock = threading.Lock()
#: Seconds a released client stays open for the calls already using it.
RELEASE_AFTER = 60.0


class NoSourceAnswered(ToolError):
    """The question was fine; every source was down, resting or switched off."""


def _client(config: Config):
    from cnequity.realtime import Client

    with _lock:
        client = _clients.get(id(config))
        if client is None:
            client = _clients[id(config)] = Client(config, limits=LIMITS)
        return client


def release(config: Config) -> None:
    """Close *config*'s client, if it has one: that config has been replaced."""
    with _lock:
        client = _clients.pop(id(config), None)
    if client is None:
        return
    closing = threading.Timer(RELEASE_AFTER, client.close)
    closing.daemon = True
    closing.start()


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
    cut = _top(top)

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
    from cnequity.realtime.futures import is_future

    (one,) = wanted
    future = is_future(one)

    def ask() -> RealtimeResult:
        client = _client(config)
        line = client.futures_intraday_with_receipt if future else client.intraday_with_receipt
        return line(one, every=span)

    out = _answer(
        ask,
        depth=False,
        columns=FUTURES_INTRADAY_COLUMNS if future else INTRADAY_COLUMNS,
        units=FUTURES_INTRADAY_UNITS if future else INTRADAY_UNITS,
    )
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


def get_futures_quote(
    config: Config,
    *,
    symbols: Any = None,
    board: str | None = None,
    sort: str = "volume",
    descending: bool = True,
    top: int | None = None,
    depth: bool = False,
    mode: str = "quote",
    capital: float | None = None,
    price: float | None = None,
    margin_rate: float | None = None,
    fee_rate: float | None = None,
    fee_per_lot: float | None = None,
    side: str = "long",
    affordable_only: bool = False,
) -> dict:
    """Futures quotes: of the contracts named, or of a board ranked by *sort*."""
    wanted = _symbols(symbols) if symbols else []
    if bool(wanted) == bool(board):
        raise ToolError("give symbols (e.g. ['RB2705', 'IF2701']) or a board, not both")
    client = _client(config)
    if mode not in ("quote", "params", "cost"):
        raise ToolError("mode must be quote, params or cost")
    if mode != "cost" and (
        side != "long"
        or affordable_only
        or any(x is not None for x in (capital, price, margin_rate, fee_rate, fee_per_lot))
    ):
        raise ToolError("budget, side and rate options require cost mode")
    if mode != "quote":
        from dataclasses import replace

        from cnequity.domain.futures_cost import COST, PARAMS

        if depth or len(wanted) > MAX_SYMBOLS:
            raise ToolError(f"params and cost take up to {MAX_SYMBOLS} symbols without depth")
        cut = _top(top) if not wanted or top is not None else len(wanted)

        def ask():
            if mode == "params":
                result = client.futures_params_with_receipt(wanted or None, board=board)
            else:
                result = client.futures_cost_with_receipt(
                    wanted or None,
                    board=board,
                    capital=capital,
                    price=price,
                    margin_rate=margin_rate,
                    fee_rate=fee_rate,
                    fee_per_lot=fee_per_lot,
                    side=side,
                    affordable_only=affordable_only,
                )
            frame = result.frame
            if sort != "volume":
                if sort not in frame.columns:
                    raise ToolError(f"unknown column {sort}")
                frame = frame.sort(sort, descending=descending, nulls_last=True)
            return replace(result, frame=frame.head(cut))

        return _answer(
            ask,
            False,
            columns=tuple(PARAMS) + tuple(COST),
            units="Fees, margin and capital in CNY, rates as fractions, sizes in lots. Budget checks do not confirm eligibility.",
        )
    if wanted:
        if len(wanted) > MAX_SYMBOLS:
            raise ToolError(f"at most {MAX_SYMBOLS} symbols per call, got {len(wanted)}")
        return _answer(
            lambda: client.futures_quote_with_receipt(wanted, depth=bool(depth)),
            bool(depth),
            columns=FUTURES_COLUMNS,
            units=FUTURES_UNITS,
        )
    key = str(board).lower()
    if key not in FUTURES_BOARDS and not key.isalpha():
        raise ToolError(f"board must be one of {', '.join(FUTURES_BOARDS)} or a product code")
    if sort not in FUTURES_COLUMNS or sort in ("symbol", "name", "session_state", "is_stale"):
        raise ToolError(f"sort must be a numeric column such as volume or pct_change, got {sort!r}")
    cut = _top(top)
    out = _answer(
        lambda: client.futures_market_with_receipt(
            board=key, sort=sort, descending=bool(descending), top=cut
        ),
        False,
        columns=FUTURES_COLUMNS,
        units=FUTURES_UNITS,
    )
    out["board"] = key
    out["sort"] = {"column": sort, "descending": bool(descending)}
    return out


def get_options(
    config: Config,
    *,
    symbols: Any = None,
    underlying: str | None = None,
    expiry: str | None = None,
    sort: str | None = None,
    descending: bool = True,
    top: int | None = None,
) -> dict:
    """Option quotes: the contracts named, or an underlying's chain with IV and Greeks."""
    wanted = _symbols(symbols) if symbols else []
    if bool(wanted) == bool(underlying):
        raise ToolError("give symbols (e.g. ['IO2701C3900']) or an underlying, not both")
    if wanted:
        if expiry is not None:
            raise ToolError("expiry goes with underlying")
        if len(wanted) > MAX_SYMBOLS:
            raise ToolError(f"at most {MAX_SYMBOLS} symbols per call, got {len(wanted)}")

        def ask() -> RealtimeResult:
            return _client(config).options_quote_with_receipt(wanted, depth=True)

        return _answer(ask, False, columns=OPTION_COLUMNS, units=OPTION_UNITS)
    if sort is not None and (
        sort not in CHAIN_COLUMNS or sort in ("symbol", "option_type", "mark_basis")
    ):
        raise ToolError(f"sort must be a numeric column such as volume, got {sort!r}")
    cut = MAX_TOP if top is None else _top(top)
    whole = 0

    def ask_chain() -> RealtimeResult:
        nonlocal whole
        found = _client(config).option_chain_with_receipt(str(underlying), expiry)
        frame, whole = found.frame, found.frame.height
        if sort is not None:
            frame = frame.sort(sort, descending=bool(descending), nulls_last=True)
        return RealtimeResult(frame.head(cut), found.receipt)

    out = _answer(ask_chain, False, columns=CHAIN_COLUMNS, units=CHAIN_UNITS)
    # A cut chain must not pass for the whole one.
    out["underlying"], out["strikes_quoted"] = str(underlying), whole
    return out


def get_sectors(
    config: Config,
    *,
    kind: str = "industry",
    sort: str = "pct_change",
    descending: bool = True,
    top: int | None = None,
) -> dict:
    """Sectors ranked by one column, the first *top* rows."""
    if kind not in SECTOR_KINDS:
        raise ToolError(f"kind must be one of {', '.join(SECTOR_KINDS)}, got {kind!r}")
    unranked = ("code", "name", "kind", "session_date", "is_stale")
    if sort not in SECTOR_COLUMNS or sort in unranked or sort.startswith("leader_"):
        raise ToolError(f"sort must be a numeric column such as pct_change or amount, got {sort!r}")
    cut = _top(top)
    out = _answer(
        lambda: _client(config).sectors_with_receipt(
            kind, sort=sort, descending=bool(descending), top=cut
        ),
        False,
        columns=SECTOR_COLUMNS,
        units=SECTOR_UNITS,
    )
    out["kind"] = kind
    out["sort"] = {"column": sort, "descending": bool(descending)}
    return out


def get_limit_pool(
    config: Config, *, state: str = "up", board: str | None = None, top: int | None = None
) -> dict:
    """The stocks at their price limits, and how many there are of each kind."""
    if state not in POOL_STATES:
        raise ToolError(f"state must be one of {', '.join(POOL_STATES)}, got {state!r}")
    key = board or "all"
    if key not in POOL_BOARDS:
        raise ToolError(f"board must be one of {', '.join(POOL_BOARDS)}, got {board!r}")
    cut = _top(top)
    counts: dict[str, int] = {}

    def ask() -> RealtimeResult:
        whole = _client(config).limit_pool_with_receipt(state, board=key)
        counts.update(whole.frame["state"].value_counts().iter_rows())
        return RealtimeResult(whole.frame.head(cut), whole.receipt)

    out = _answer(ask, False, columns=POOL_COLUMNS, units=POOL_UNITS)
    out["board"], out["state"] = key, state
    # The cut must not pass for the number of limit-up stocks.
    out["counts"] = {
        name: counts.get(name, 0) for name in POOL_STATES[:-1] if state in (name, "all")
    }
    return out


def get_movers(
    config: Config,
    *,
    window: float | None = None,
    board: str | None = None,
    sort: str = "speed",
    descending: bool = True,
    top: int | None = None,
) -> dict:
    """What moved most over the last *window* seconds, the first *top* rows."""
    key = board or "all"
    if key not in BOARDS:
        raise ToolError(f"board must be one of {', '.join(BOARDS)}, got {board!r}")
    numeric = [name for name, dtype in price_moves.SCHEMA.items() if dtype.is_numeric()]
    if sort not in numeric:
        raise ToolError(f"sort must be a numeric column such as speed, got {sort!r}")
    try:
        span = float(price_moves.VENDOR_WINDOW if window is None else window)
    except (TypeError, ValueError):
        raise ToolError(f"window must be seconds, got {window!r}") from None
    cut = _top(top)
    out = _answer(
        lambda: _client(config).movers_with_receipt(
            span, board=key, sort=sort, descending=bool(descending), top=cut
        ),
        False,
        columns=MOVER_COLUMNS,
        units=MOVER_UNITS,
    )
    out["board"], out["window"] = key, span
    out["sort"] = {"column": sort, "descending": bool(descending)}
    return out


def _top(top: Any) -> int:
    try:
        return DEFAULT_TOP if top is None else max(1, min(int(top), MAX_TOP))
    except (TypeError, ValueError):
        raise ToolError(f"top must be an integer, got {top!r}") from None


def _answer(ask, depth: bool, *, columns=COLUMNS, units: str = UNITS) -> dict:
    try:
        result = ask()
    except UnknownSymbol as exc:
        raise ToolError(f"{exc} Pass the code with its suffix, e.g. 600519.SH.") from None
    except (RealtimeLimitError, ValueError) as exc:
        raise ToolError(str(exc)) from None
    except RealtimeUnavailable as exc:
        raise NoSourceAnswered(f"no realtime source answered: {exc}") from None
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
    if notes := sector_ranking.notes(receipt):
        out["notes"] = notes
    if not session.live:
        out["warning"] = (
            f"The session of {session.date.isoformat()} is {session.state}: these are that "
            "session's last prices, not live ones. Say so when quoting them."
        )
    return out
