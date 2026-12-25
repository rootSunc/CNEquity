"""Halt and ST status for the Beijing board, from the exchange itself.

Like the SH/SZ boards, Beijing lists a halted security with its open, high,
low and volume at zero beside the previous close: *ST田野 (920023) on
2026-12-07, halted for one session by its own notice, was on the board that
way and was read as trading. A security can also be missing from the board,
and the halt is then in the *absence*.

An absence is weaker evidence than a zeroed row, so it is only read as a halt
when the board was read completely: a partial page walk would otherwise report
the whole exchange as suspended. `complete` carries that, and a caller that
ignores it gets no absence halts at all.

Scope it to *live* names. Beijing renumbered its board in 2025 — 241 of the
lake's 580 catalogued BJ symbols are retired 43x/83x/87x codes — and a retired
code is absent from the board for good, so handing this the catalogued universe
manufactures hundreds of permanent halts. Measured for 2026-09-15: 327 live
names, all 327 on the board, none absent.

The ST designation is in 证券简称, and the board is the only source that has
it for this exchange. EastMoney's ST board does not cover Beijing: on
2026-09-15 it returned `risk_warning=False` for all 580 BJ names while the
exchange was publishing *ST康乐, *ST田野 and *ST同辉.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

import polars as pl

from cnequity.datasets.trading_status.exchange_names import is_st_name
from cnequity.domain.symbols import format_symbol
from cnequity.domain.trading_status import STATUS_NORMAL, STATUS_SUSPENDED
from cnequity.sources.bse import BseMarketDataError, parse_date, read_board

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BseStatusResult:
    rows: pl.DataFrame
    #: Whether the page walk reached the board's advertised total. Necessary
    #: for reading an absence as a halt, and not sufficient — see the session
    #: guard in `fetch_trading_status_bse`.
    complete: bool
    listed: frozenset[str]

    @property
    def is_empty(self) -> bool:
        return self.rows.is_empty()


def _zeroed(item: dict) -> bool:
    """A board row whose open, high, low and volume are all published as zero: halted.

    A field the row does not carry is no evidence either way.
    """
    fields = ("hqjrkp", "hqzgcj", "hqzdcj", "hqcjsl")
    if any(item.get(field) is None for field in fields):
        return False
    return all(float(item[field]) == 0 for field in fields)


def _board(
    trade_date: date, *, client=None, config=None, replay: bool = False
) -> tuple[dict[str, str], frozenset[str], bool]:
    """``({symbol: 证券简称}, zeroed symbols, complete)`` for *trade_date*'s board.

    A row stamped for another session is dropped rather than restamped: the
    endpoint is a snapshot of the latest session, and keeping it would
    manufacture a point-in-time fact the exchange never published.
    """
    raw, total = read_board(client=client, config=config, expected_date=trade_date, replay=replay)
    return _rows_of(raw, total, trade_date)


def _rows_of(
    raw: list[dict], total: int, session: date
) -> tuple[dict[str, str], frozenset[str], bool]:
    """What the board rows stamped *session* say; see :func:`_board`."""
    listed: dict[str, str] = {}
    zeroed: set[str] = set()
    for item in raw:
        code = str(item.get("hqzqdm") or "").strip().zfill(6)
        if len(code) != 6 or not code.isdigit():
            continue
        if parse_date(item.get("hqjsrq")) != session:
            continue
        symbol = format_symbol(code, "BJ")
        listed[symbol] = str(item.get("hqzqjc") or "")
        if _zeroed(item):
            zeroed.add(symbol)
    # Preserve the walk result for an entirely stale board (no verdict).
    # A mixed session can only speak for its explicitly dated rows.
    complete = bool(total) and len(raw) == total and (not listed or len(listed) == total)
    return listed, frozenset(zeroed), complete


def board_names(trade_date: date, *, client=None, config=None) -> tuple[dict[str, str], bool]:
    """``{symbol: 证券简称}`` for everything the board published for *trade_date*."""
    listed, _zeroed_symbols, complete = _board(trade_date, client=client, config=config)
    return listed, complete


def roster_names(
    trade_date: date, *, client=None, config=None
) -> tuple[dict[str, str], bool, date]:
    """``({symbol: 证券简称}, complete, session)``: who is listed, for a run dated *trade_date*.

    During market hours the board shows the session in progress, so a run for
    the last closed one finds no row of its own date: an init on the morning of
    2026-12-25 published no Beijing stock at all. Who is listed is not a dated
    reading, so a board of a later session answers it, and *session* says
    which one did. A board older than *trade_date* does not: it can still
    list a stock that has since left.
    """
    raw, total = read_board(client=client, config=config, expected_date=trade_date)
    sessions = {day for item in raw if (day := parse_date(item.get("hqjsrq"))) is not None}
    session = trade_date
    if trade_date not in sessions:
        session = max((day for day in sessions if day > trade_date), default=trade_date)
    listed, _zeroed_symbols, complete = _rows_of(raw, total, session)
    return listed, complete, session


def latest_board_names(*, client=None, config=None) -> dict[str, str]:
    """``{symbol: 证券简称}`` on the board as it stands, whichever session it shows.

    For a listing (who trades on Beijing), not a dated fact: the board shows
    the latest session it has, which on a weekend or before it rolls over is
    not today, and asking for today's date would drop every row. An
    incomplete walk raises :class:`~cnequity.sources.bse.BseMarketDataError`.
    """
    raw, total = read_board(client=client, config=config)
    if not total or len(raw) < total:
        raise BseMarketDataError(f"BSE board incomplete: {len(raw)} of {total} rows")
    dated = [(parse_date(item.get("hqjsrq")), item) for item in raw]
    latest = max((day for day, _ in dated if day is not None), default=None)
    if latest is None:
        raise BseMarketDataError("BSE board lacks a valid session date")
    listed: dict[str, str] = {}
    for day, item in dated:
        code = str(item.get("hqzqdm") or "").strip().zfill(6)
        if day == latest and len(code) == 6 and code.isdigit():
            listed[format_symbol(code, "BJ")] = str(item.get("hqzqjc") or "")
    return listed


def fetch_trading_status_bse(
    symbols: list[str] | set[str] | None,
    trade_date: date,
    *,
    client=None,
    config=None,
    replay: bool = False,
) -> BseStatusResult:
    """Halt and ST status for the Beijing board.

    With *replay*, from the board kept for *trade_date* only; none kept raises
    :class:`~cnequity.sources.bse.BseBoardNotKept`.

    ``symbols`` is the *live* scope — see the module docstring on retired codes.
    Names on the board are trading unless their row is zeroed (no open, high,
    low or volume), which is a halt. Names in the scope but off the board are
    halted too, and only when the walk was complete; their ST designation is
    not on the board, so it stays ``None``: unknown, never a claim of "clean".
    """
    listed, zeroed, complete = _board(trade_date, client=client, config=config, replay=replay)

    scope = {str(s).strip().upper() for s in (symbols or ())} or set(listed)
    rows = [
        {
            "symbol": symbol,
            "trade_date": trade_date,
            "is_trading": symbol not in zeroed,
            "status": STATUS_SUSPENDED if symbol in zeroed else STATUS_NORMAL,
            "risk_warning": is_st_name(name),
        }
        for symbol, name in sorted(listed.items())
        if symbol in scope
    ]
    absent = sorted(scope - set(listed))
    # `complete` is a fact about the walk, not about the session. The board is
    # a snapshot of the *latest* session, so a run before Beijing publishes
    # gets a complete walk of yesterday — every row dropped as off-session,
    # every scope name "absent", and the whole exchange declared suspended.
    # An empty reading is no evidence; it must never become the strongest kind.
    if complete and listed:
        rows.extend(
            {
                "symbol": symbol,
                "trade_date": trade_date,
                "is_trading": False,
                "status": STATUS_SUSPENDED,
                # Off the board is off the ST list too.
                "risk_warning": None,
            }
            for symbol in absent
        )
    elif absent:
        logger.warning(
            "BSE board read cannot adjudicate absence for %s (complete=%s, listed=%d); "
            "%d absent symbol(s) left unjudged",
            trade_date,
            complete,
            len(listed),
            len(absent),
        )
    frame = pl.DataFrame(rows, schema_overrides={"risk_warning": pl.Boolean})
    return BseStatusResult(rows=frame, complete=complete, listed=frozenset(listed))
