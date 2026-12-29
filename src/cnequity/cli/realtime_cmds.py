"""`cne quote`: realtime quotes in the terminal, straight from the vendors.

It works with no lake at all; with one, the lake fills in names, limits and
share-based columns. Nothing is written. The Python side is ``cne.quote``
(:mod:`cnequity.realtime.api`); this is a thin rendering of it.
"""

from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path

import click

from cnequity.cli._root import cli
from cnequity.cli._shared import _cfg, config_is_implicit, config_option
from cnequity.i18n import N_, _

#: Boards `--board` takes; :data:`cnequity.realtime.market.BOARDS` holds their rules.
BOARD_CHOICES = ("all", "sh", "sz", "bj", "main", "chinext", "star", "etf", "cb")
#: Futures exchanges `--board` also takes; each implies --futures.
FUTURES_BOARDS = ("shf", "ine", "dce", "czc", "cfe", "gfe")
#: What `--sectors` and `--limit-pool` take; :mod:`cnequity.realtime` holds their meaning.
SECTOR_CHOICES = ("industry", "industry_l2", "concept", "region")
POOL_CHOICES = ("up", "broken", "down", "all")
SOURCE_CHOICES = ("auto", "tencent", "sina", "tdx_protocol")
#: The table's columns; csv and json carry every column.
TABLE_COLUMNS = (
    "symbol",
    "name",
    "last",
    "change",
    "pct_change",
    "open",
    "high",
    "low",
    "prev_close",
    "volume",
    "amount",
    "turnover_rate",
)
#: The table's columns for futures: open interest in place of turnover.
FUTURES_COLUMNS = (*TABLE_COLUMNS[:-1], "open_interest")
#: The table's columns for options, alone and in a chain (``expiry_date`` only when it varies).
OPTION_COLUMNS = (
    "symbol",
    "name",
    "strike",
    "option_type",
    "expiry_date",
    "last",
    "pct_change",
    "bid1",
    "ask1",
    "volume",
    "amount",
    "open_interest",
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
    "iv",
    "delta",
    "gamma",
    "theta",
    "vega",
)
DEFAULT_BOARD_TOP = 30
DEFAULT_TICKS = 30
#: The table's columns for a minute line and for trades.
INTRADAY_COLUMNS = ("minute", "price", "avg_price", "volume", "amount")
TICK_COLUMNS = ("time", "price", "volume", "amount", "side")
SECTOR_COLUMNS = (
    "code",
    "name",
    "pct_change",
    "speed",
    "up_count",
    "member_count",
    "amount",
    "turnover_rate",
    "est_main_net_inflow",
    "pct_change_5d",
    "leader_name",
    "leader_pct_change",
)
POOL_COLUMNS = (
    "symbol",
    "name",
    "state",
    "last",
    "pct_change",
    "sealed",
    "seal_amount",
    "limit_up_streak",
    "amount",
    "turnover_rate",
)
MOVER_COLUMNS = (
    "symbol",
    "name",
    "last",
    "pct_change",
    "speed",
    "window_amount",
    "amount_pace",
    "volume_ratio",
    "amount",
    "turnover_rate",
)

_STATES = {
    "pre_open": N_("before the open"),
    "opening_auction": N_("opening auction"),
    "pre_market": N_("pre-market"),
    "continuous": N_("trading"),
    "break": N_("break"),
    "closing_auction": N_("closing auction"),
    "post_market": N_("after hours"),
    "closed": N_("closed"),
    "non_trading_day": N_("no session today"),
}


@cli.command("quote")
@config_option
@click.argument("symbols", nargs=-1)
@click.option(
    "--file",
    "symbol_file",
    type=click.Path(exists=True, dir_okay=False),
    help=N_("Read more symbols from a file: one per line, or separated by commas or spaces."),
)
@click.option(
    "--board",
    type=click.Choice(BOARD_CHOICES + FUTURES_BOARDS),
    default=None,
    help=N_("Quote a whole board instead of symbols, ranked by --sort."),
)
@click.option(
    "--params",
    "params_only",
    is_flag=True,
    help=N_("Show current futures order limits, fees and margin rates."),
)
@click.option(
    "--cost", is_flag=True, help=N_("Estimate opening a minimum-size futures limit order.")
)
@click.option("--affordable-only", is_flag=True, help=N_("Only show estimates within --capital."))
@click.option("--side", type=click.Choice(("long", "short")))
@click.option("--capital", type=float, help=N_("Budget in yuan for --cost."))
@click.option("--price", type=float, help=N_("Price for a single contract for --cost."))
@click.option("--margin-rate", type=float, help=N_("Account margin fraction for --cost."))
@click.option("--fee-rate", type=float, help=N_("Opening fee fraction for --cost."))
@click.option("--fee-per-lot", type=float, help=N_("Opening fee in yuan per lot for --cost."))
@click.option(
    "--futures",
    is_flag=True,
    help=N_(
        "Quote futures contracts (RB2705, rb2705, SA705); implied when every symbol is "
        "one, or by an exchange board (shf, ine, dce, czc, cfe, gfe)."
    ),
)
@click.option(
    "--sectors",
    type=click.Choice(SECTOR_CHOICES),
    default=None,
    help=N_("Rank sectors instead: Shenwan industries (level 1 or 2), concepts or regions."),
)
@click.option(
    "--limit-pool",
    "pool",
    type=click.Choice(POOL_CHOICES),
    default=None,
    help=N_(
        "List the stocks at the upper limit (up), fallen back from it (broken) or at the "
        "lower limit (down); --board narrows it."
    ),
)
@click.option(
    "--movers",
    "window",
    type=click.FloatRange(min=30, max=900),
    default=None,
    metavar="SECONDS",
    help=N_(
        "Rank stocks by their change over the last SECONDS (30 to 900); --asc for the fastest "
        "fallers. 300 answers at once, another window waits that long first."
    ),
)
@click.option(
    "--chain",
    default=None,
    metavar="UNDERLYING",
    help=N_(
        "Show every option on UNDERLYING with implied volatility and Greeks: a futures "
        "contract (cu2702), an index (000300) or an ETF (510300)."
    ),
)
@click.option(
    "--expiry",
    default=None,
    metavar="MONTH",
    help=N_("With --chain, an index's or ETF's expiry month (2701), or all; default the nearest."),
)
@click.option(
    "--sort",
    default=None,
    help=N_("Sort by this column, largest first (default pct_change with --board)."),
)
@click.option("--asc", is_flag=True, help=N_("Sort smallest first."))
@click.option(
    "--top",
    type=click.IntRange(min=1),
    default=None,
    help=N_("Keep the first N rows (default 30 with --board)."),
)
@click.option("--depth", is_flag=True, help=N_("Add the five-level order book."))
@click.option(
    "--intraday",
    is_flag=True,
    help=N_("Show one symbol's minute line for the session instead of its quote."),
)
@click.option(
    "--every",
    type=click.Choice(("1", "5", "15", "30", "60")),
    default=None,
    metavar="MINUTES",
    help=N_("With --intraday, bars of MINUTES each: 1 (default), 5, 15, 30 or 60."),
)
@click.option(
    "--ticks",
    is_flag=True,
    help=N_("Show one symbol's trades for the session, the latest --top (default 30)."),
)
@click.option(
    "--watch",
    "interval",
    type=float,
    default=None,
    metavar="SECONDS",
    help=N_("Refresh every SECONDS (3 at least) until the close or Ctrl-C."),
)
@click.option(
    "--stream",
    is_flag=True,
    help=N_(
        "Follow the symbols as Sina pushes them, falling back to asking when the push is down "
        "or behind; --watch then sets the shortest time between updates (default 0.5)."
    ),
)
@click.option(
    "--format",
    "fmt",
    type=click.Choice(("table", "csv", "json")),
    default="table",
    show_default=True,
    help=N_("Output format; csv and json carry every column."),
)
@click.option(
    "--source",
    type=click.Choice(SOURCE_CHOICES),
    default="auto",
    show_default=True,
    help=N_("Ask only this source (auto: Tencent, then Sina, then TDX)."),
)
def quote_cmd(
    config_path: str,
    symbols: tuple[str, ...],
    symbol_file: str | None,
    board: str | None,
    futures: bool,
    params_only: bool,
    cost: bool,
    capital: float | None,
    price: float | None,
    margin_rate: float | None,
    fee_rate: float | None,
    fee_per_lot: float | None,
    side: str | None,
    affordable_only: bool,
    sectors: str | None,
    pool: str | None,
    window: float | None,
    chain: str | None,
    expiry: str | None,
    sort: str | None,
    asc: bool,
    top: int | None,
    depth: bool,
    intraday: bool,
    every: str | None,
    ticks: bool,
    interval: float | None,
    stream: bool,
    fmt: str,
    source: str,
):
    """Show realtime quotes, fetched now and not stored.

    \b
    Symbols in any spelling: 600519, 600519.SH, sh600519, 贵州茅台, 茅台, gzmt.
    An index takes its suffix: 000300.SH. Works without a lake; with one, the
    lake adds names, price limits, market caps and turnover.

    \b
      cne quote 600519 000001 茅台
      cne quote 600519 --depth
      cne quote 600519 000001 --watch 3
      cne quote --board star --top 20
      cne quote 600519 --intraday
      cne quote 600519 --intraday --every 5
      cne quote 600519 --ticks --top 50
      cne quote rb2705 IF2701 SA705
      cne quote --board shf --sort volume --top 10
      cne quote rb2705 --intraday --every 15
      cne quote io2701C3900 10012880
      cne quote --chain 510300 --expiry 2701
      cne quote --sectors concept --top 10
      cne quote --limit-pool up
      cne quote --movers 300 --top 20
      cne quote 600519 000001 --stream
    """
    from cnequity.realtime import Client
    from cnequity.realtime.futures import is_future
    from cnequity.realtime.options import is_option
    from cnequity.realtime.price_moves import WindowNotFilled
    from equitylake_core.realtime import RealtimeLimitError, RealtimeUnavailable, UnknownSymbol

    # "600519,000001" as well as "600519 000001": other commands take commas.
    wanted = [
        part for item in symbols for part in item.replace("，", ",").split(",") if part.strip()
    ]
    wanted = [part.strip() for part in wanted]
    if symbol_file:
        wanted += _symbols_in(Path(symbol_file))
    if board and wanted:
        raise click.UsageError(_("give symbols or --board, not both"))
    following = interval is not None or stream
    options = bool(wanted and all(map(is_option, wanted)))
    if not cost and (
        affordable_only
        or any(x is not None for x in (price, side, capital, margin_rate, fee_rate, fee_per_lot))
    ):
        raise click.UsageError(_("Futures cost options require --cost"))
    if params_only or cost:
        if (params_only and cost) or any(
            (
                chain,
                options,
                following,
                depth,
                sectors,
                pool,
                intraday,
                ticks,
                every,
                window is not None,
                source != "auto",
            )
        ):
            raise click.UsageError(_("Use --params or --cost with futures contracts or a board"))
        if not wanted and not board:
            board = "all"
    if expiry is not None and chain is None:
        raise click.UsageError(_("--expiry goes with --chain"))
    if chain is not None or options:
        picked = wanted if chain is not None else ()
        others = board or futures or sectors or pool or window is not None
        if picked or others or following or intraday or ticks or every or source != "auto":
            raise click.UsageError(
                _("options and --chain take --depth, --top, --sort and --format only")
            )
        if chain is not None and depth:
            raise click.UsageError(_("--chain shows the best bid and ask only"))
    elif sectors or pool or window is not None:
        mixed = wanted or futures or following or intraday or ticks or every or depth
        several = sum((bool(sectors), bool(pool), window is not None)) > 1
        if mixed or several or (sectors and board) or source != "auto":
            raise click.UsageError(
                _(
                    "--sectors, --limit-pool and --movers stand alone, with --top, --sort "
                    "and --format"
                )
            )
        if pool and board in ("etf", "cb", *FUTURES_BOARDS):
            raise click.UsageError(_("--limit-pool covers boards of stocks only"))
        if board in FUTURES_BOARDS:
            raise click.UsageError(_("--movers does not cover futures"))
    elif not board and not wanted:
        raise click.UsageError(_("give at least one symbol, or --board"))
    if board and following:
        raise click.UsageError(_("--watch and --stream follow symbols, not a whole board"))
    if stream and source not in ("auto", "sina"):
        raise click.UsageError(_("--stream is pushed by Sina only"))
    series = "intraday" if intraday else "ticks" if ticks else None
    futures = futures or board in FUTURES_BOARDS or bool(wanted and all(map(is_future, wanted)))
    if futures and (ticks or source not in ("auto", "sina")):
        raise click.UsageError(_("futures have no trades, and come from Sina only"))
    if every is not None and not intraday:
        raise click.UsageError(_("--every goes with --intraday"))
    if series is not None:
        if intraday and ticks:
            raise click.UsageError(_("give --intraday or --ticks, not both"))
        if board or len(wanted) != 1:
            raise click.UsageError(_("--intraday and --ticks take exactly one symbol"))
        if following or depth or sort:
            raise click.UsageError(
                _("--intraday and --ticks do not take --watch, --stream, --depth or --sort")
            )

    config = False
    if not (config_is_implicit() and not Path(config_path).expanduser().exists()):
        config = _cfg(config_path)

    try:
        with Client(config) as client:
            if params_only or cost:
                if cost:
                    side = side or "long"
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
                    columns = (
                        "symbol",
                        "price",
                        "min_open_lots",
                        "min_open_fee",
                        "min_margin",
                        "min_capital",
                        "within_budget",
                        "cost_status",
                    )
                else:
                    result = client.futures_params_with_receipt(wanted or None, board=board)
                    columns = (
                        "symbol",
                        "min_open_lots",
                        "max_open_lots",
                        "open_fee_rate",
                        "open_fee_per_lot",
                        "long_margin_rate",
                        "short_margin_rate",
                        "params_status",
                    )
                _emit(
                    _cut(result.frame, sort, asc, top),
                    result.receipt,
                    fmt=fmt,
                    depth=False,
                    columns=columns,
                    exact=True,
                )
                return
            if window is not None:
                asked = {
                    "board": board,
                    "sort": sort or "speed",
                    "descending": not asc,
                    "top": top or DEFAULT_BOARD_TOP,
                }
                try:
                    result = client.movers_with_receipt(window, **asked)
                except WindowNotFilled as exc:
                    note = _("Watching the board for {seconds}s…")
                    click.echo(note.format(seconds=f"{exc.seconds_left:.0f}"), err=True)
                    result = client.movers_with_receipt(window, wait=True, **asked)
                _emit(result.frame, result.receipt, fmt=fmt, depth=False, columns=MOVER_COLUMNS)
                return
            if sectors or pool:
                if sectors:
                    result = client.sectors_with_receipt(
                        sectors,
                        sort=sort or "pct_change",
                        descending=not asc,
                        top=top or DEFAULT_BOARD_TOP,
                    )
                else:
                    result = client.limit_pool_with_receipt(pool, board=board)
                    result = type(result)(_cut(result.frame, sort, asc, top), result.receipt)
                columns = SECTOR_COLUMNS if sectors else POOL_COLUMNS
                _emit(result.frame, result.receipt, fmt=fmt, depth=False, columns=columns)
                return
            if chain is not None or options:
                if chain is not None:
                    result = client.option_chain_with_receipt(chain, expiry)
                else:
                    result = client.options_quote_with_receipt(wanted, depth=True)
                frame = _cut(result.frame, sort, asc, top)
                columns = CHAIN_COLUMNS if chain is not None else OPTION_COLUMNS
                if chain is not None and frame["expiry_date"].n_unique() < 2:
                    columns = tuple(name for name in columns if name != "expiry_date")
                _emit(frame, result.receipt, fmt=fmt, depth=depth, columns=columns, exact=True)
                return
            if futures and series is None:
                result = _futures(
                    client,
                    wanted,
                    board,
                    sort,
                    asc,
                    top,
                    depth,
                    interval=interval,
                    stream=stream,
                    fmt=fmt,
                )
                if result is not None:
                    _emit(
                        result.frame, result.receipt, fmt=fmt, depth=depth, columns=FUTURES_COLUMNS
                    )
                return
            if following:
                _watch(
                    client.watch_with_receipt,
                    wanted,
                    interval,
                    stream=stream,
                    depth=depth,
                    fmt=fmt,
                    source=source,
                )
                return
            if series is not None:
                (symbol,) = wanted
                if series == "intraday":
                    if futures:
                        result = client.futures_intraday_with_receipt(symbol, every=int(every or 1))
                    else:
                        result = client.intraday_with_receipt(
                            symbol, every=int(every or 1), source=source
                        )
                    if top:
                        result = type(result)(result.frame.tail(top), result.receipt)
                else:
                    result = client.ticks_with_receipt(
                        symbol, last=top or DEFAULT_TICKS, source=source
                    )
                _emit_series(result.frame, result.receipt, fmt=fmt, kind=series)
                return
            if board:
                result = client.market_with_receipt(
                    board=board,
                    sort=sort or "pct_change",
                    descending=not asc,
                    top=top or DEFAULT_BOARD_TOP,
                    depth=depth,
                    source=source,
                )
            else:
                result = client.quote_with_receipt(wanted, depth=depth, source=source)
                result = type(result)(_cut(result.frame, sort, asc, top), result.receipt)
    except UnknownSymbol as exc:
        message = _("Unknown symbol {query}").format(query=exc.query)
        if exc.candidates:
            message += _("; did you mean: {candidates}").format(
                candidates=", ".join(exc.candidates)
            )
        raise click.ClickException(message) from None
    except RealtimeLimitError as exc:
        raise click.UsageError(str(exc)) from None
    except RealtimeUnavailable as exc:
        raise click.ClickException(_("No source answered: {reason}").format(reason=exc)) from None
    except ValueError as exc:
        raise click.UsageError(str(exc)) from None
    _emit(result.frame, result.receipt, fmt=fmt, depth=depth)


def _futures(client, wanted, board, sort, asc, top, depth, *, interval, stream, fmt):
    """Futures quotes for the command; ``None`` when a watch printed them itself."""
    if interval is not None or stream:
        _watch(
            client.futures_watch_with_receipt,
            wanted,
            interval,
            stream=stream,
            depth=depth,
            fmt=fmt,
            futures=True,
        )
        return None
    if board:
        return client.futures_market_with_receipt(
            board=board,
            sort=sort or "pct_change",
            descending=not asc,
            top=top or DEFAULT_BOARD_TOP,
            depth=depth,
        )
    result = client.futures_quote_with_receipt(wanted, depth=depth)
    return type(result)(_cut(result.frame, sort, asc, top), result.receipt)


def _cut(frame, sort, asc, top):
    """*frame* sorted by the column *sort* names, its first *top* rows."""
    if sort:
        _require_column(frame, sort)
        frame = frame.sort(sort, descending=not asc, nulls_last=True)
    return frame.head(top) if top else frame


def _symbols_in(path: Path) -> list[str]:
    text = path.read_text(encoding="utf-8")
    return [part for part in text.replace(",", " ").split() if part]


def _require_column(frame, column: str) -> None:
    if column not in frame.columns:
        raise click.UsageError(_("cannot sort by {column}: no such column").format(column=column))


def _session_line(receipt) -> str:
    session = receipt.session
    state = _(_STATES.get(session.state) or session.state)
    line = _("Session {date}: {state}").format(date=session.date.isoformat(), state=state)
    if not session.live:
        line += _(" — these are that session's last prices, not moving now")
    return line


def _notes(receipt) -> list[str]:
    from cnequity.realtime.sector_ranking import notes

    missing = [
        _("No quote for {symbol}: {reason}").format(symbol=symbol, reason=reason)
        for symbol, reason in receipt.missing.items()
    ]
    return [*missing, *notes(receipt)]


def _emit(
    frame,
    receipt,
    *,
    fmt: str,
    depth: bool,
    columns: tuple[str, ...] = TABLE_COLUMNS,
    exact: bool = False,
) -> None:
    if fmt == "json":
        click.echo(json.dumps(_json_payload(frame, receipt), ensure_ascii=False, default=str))
        for note in _notes(receipt):
            click.echo(note, err=True)
        return
    if fmt == "csv":
        click.echo(frame.write_csv(), nl=False)
        for note in [_session_line(receipt), *_notes(receipt)]:
            click.echo(note, err=True)
        return
    click.echo(_session_line(receipt))
    click.echo(_table(_exact(frame) if exact else frame, columns=columns))
    if depth:
        for row in frame.head(10).iter_rows(named=True):
            click.echo(_book(row))
    for note in _notes(receipt):
        click.echo(note, err=True)


def _emit_series(frame, receipt, *, fmt: str, kind: str) -> None:
    """A minute line or a trade list: the same formats as quotes, with its own columns."""
    if fmt != "table":
        _emit(frame, receipt, fmt=fmt, depth=False)
        return
    import polars as pl

    columns = INTRADAY_COLUMNS if kind == "intraday" else TICK_COLUMNS
    if "open_interest" in frame.columns:
        columns = (*INTRADAY_COLUMNS[:-1], "open_interest")  # a futures contract
    stamp = columns[0]
    shown = frame.select([name for name in columns if name in frame.columns])
    if shown.height:
        layout = "%H:%M" if kind == "intraday" else "%H:%M:%S"
        shown = shown.with_columns(pl.col(stamp).dt.strftime(layout))
        if kind == "ticks" and frame["source"].eq("tdx_protocol").any():
            # TDX stamps a trade to the minute; seconds would claim more.
            shown = shown.with_columns(pl.col(stamp).str.slice(0, 5))
    symbol = frame["symbol"][0] if frame.height else ""
    click.echo(f"{_session_line(receipt)} · {symbol}")
    click.echo(_table(shown, columns=columns))
    for note in _notes(receipt):
        click.echo(note, err=True)


def _json_payload(frame, receipt) -> dict:
    session = receipt.session
    if "origin" not in frame.columns:
        import polars as pl

        frame = frame.with_columns(origin=pl.lit("realtime"))
    return {
        "session": {"date": session.date, "state": session.state, "live": session.live},
        "asked_at": receipt.asked_at,
        "columns": frame.columns,
        "rows": frame.rows(),
        "missing": dict(receipt.missing),
        "origin": "realtime",
    }


def _exact(frame):
    """*frame* with its decimals as text, as many as each has: option prices run from
    0.0001 to tens of thousands in one table."""
    import polars as pl

    def shown(value: float) -> str:
        if abs(value) < 0.01:
            return f"{value:.3g}"
        return f"{value:,.4f}".rstrip("0").rstrip(".")

    floats = [n for n, t in frame.schema.items() if t == pl.Float64 and n != "amount"]
    return frame.with_columns(pl.col(floats).map_elements(shown, return_dtype=pl.Utf8))


def _table(frame, *, columns: tuple[str, ...] = TABLE_COLUMNS) -> str:
    import polars as pl

    shown = frame.select([name for name in columns if name in frame.columns])
    # Money to the yuan; the fen only add width.
    whole = ("amount", "seal_amount", "est_main_net_inflow", "window_amount")
    money = [name for name in whole if name in shown.columns]
    shown = shown.with_columns(pl.col(money).round(0).cast(pl.Int64, strict=False))
    with pl.Config(
        tbl_rows=max(shown.height, 1),
        tbl_cols=len(shown.columns),
        tbl_hide_dataframe_shape=True,
        tbl_hide_column_data_types=True,
        thousands_separator=",",
        float_precision=2,
        tbl_width_chars=200,
    ):
        return str(shown)


def _book(row: dict) -> str:
    """One symbol's order book, asks over bids, as a quote screen shows it."""
    lines = [f"{row['symbol']} {row.get('name') or ''}".rstrip()]
    for level in range(5, 0, -1):
        lines.append(_level(_("ask"), level, row.get(f"ask{level}"), row.get(f"ask_vol{level}")))
    for level in range(1, 6):
        lines.append(_level(_("bid"), level, row.get(f"bid{level}"), row.get(f"bid_vol{level}")))
    return "\n".join(lines)


def _level(side: str, level: int, price, volume) -> str:
    # Four decimals for an ETF option's tick, three for a fund's, two for a stock's.
    shown_price = "-" if price is None else f"{price:.4f}".removesuffix("0").removesuffix("0")
    shown_volume = "-" if volume is None else f"{volume:,}"
    return f"  {side}{level}  {shown_price:>10}  {shown_volume:>14}"


def _watch(
    follow,
    symbols,
    interval: float | None,
    *,
    stream: bool,
    depth: bool,
    fmt: str,
    futures: bool = False,
    **options,
) -> None:
    """Redraw the table on a terminal; elsewhere print each round's moved rows.

    *follow* is the client's ``watch_with_receipt`` or ``futures_watch_with_receipt``;
    *options* go to it.
    """
    import polars as pl

    columns = FUTURES_COLUMNS if futures else TABLE_COLUMNS
    redraw = fmt == "table" and sys.stdout.isatty()
    state: pl.DataFrame | None = None
    said: tuple[str, ...] = ()
    via = "stream" if stream else "poll"
    try:
        for result in follow(symbols, interval=interval, depth=depth, via=via, **options):
            frame, receipt = result.frame, result.receipt
            # Why it is asking although a push was wanted; once per reason.
            notes = tuple(note for note in receipt.warnings if "not pushed" in note)
            if stream and not redraw and notes != said and receipt.via == "poll":
                for note in notes:
                    click.echo(note, err=True)
                said = notes
            if not redraw:
                if fmt == "json":
                    for row in frame.iter_rows(named=True):
                        click.echo(json.dumps(row, ensure_ascii=False, default=str))
                elif fmt == "csv":
                    click.echo(frame.write_csv(include_header=state is None), nl=False)
                else:
                    click.echo(_table(frame, columns=columns))
                state = frame
                continue
            state = frame if state is None else _merge(state, frame)
            click.clear()
            stamp = datetime.now().strftime("%H:%M:%S")
            if stream:
                click.echo(_("Updated {time}; as pushed, Ctrl-C to stop").format(time=stamp))
                for note in notes:
                    click.echo(note)
            else:
                click.echo(
                    _("Updated {time}; every {seconds}s, Ctrl-C to stop").format(
                        time=stamp, seconds=f"{interval:g}"
                    )
                )
            click.echo(_table(state, columns=columns))
            if depth:
                for row in state.head(10).iter_rows(named=True):
                    click.echo(_book(row))
    except KeyboardInterrupt:
        click.echo("", err=True)


def _merge(state, moved):
    """*state* with the rows of *moved* replaced, keeping the symbols' order."""
    import polars as pl

    order = state["symbol"].to_list()
    kept = state.filter(~pl.col("symbol").is_in(moved["symbol"].to_list()))
    merged = pl.concat([kept, moved.select(state.columns)], how="vertical_relaxed")
    rank = {symbol: at for at, symbol in enumerate(order)}
    return merged.sort(pl.col("symbol").replace_strict(rank, default=len(rank)))


@cli.group("realtime", short_help=N_("Record realtime quotes into the lake (opt-in)."))
def realtime_group():
    """Record realtime quotes into the lake (opt-in; see [quote_snapshots])."""


@realtime_group.command("record")
@config_option
@click.option(
    "--once",
    is_flag=True,
    help=N_("Poll once and exit, to check the scope and the sources."),
)
def record_cmd(config_path, once):
    """Record the configured quotes until the close, for the daily update to publish.

    Polls [quote_snapshots] scope every interval seconds and spools each quote
    that changed under the data root; the quote_snapshots step of the next
    daily update publishes the finished session. `cne schedule` starts it on
    trading days by itself. A missed stretch cannot be fetched again later.
    """
    from cnequity.realtime.record import record
    from equitylake_core.lock import LockUnavailable

    cfg = _cfg(config_path)
    try:
        report = record(cfg, rounds=1 if once else None)
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc
    except LockUnavailable:
        raise click.ClickException(_("A quote recorder is already running")) from None
    click.echo(json.dumps(report))
