"""The SQL adjustment macros must give what ``load()`` gives, on the real lake.

``load()`` (the core's Polars adjustment) is the one definition of adjusted
prices; ``daily_bars_hfq``/``qfq``/``total_return`` are its SQL form for
``cne query --sql``, MCP and outside DuckDB. Unit tests compare the two on
fixtures, but a divergence can need real data to show (carried suspension
factors once did). Each audit samples a few stocks and funds over a window long
enough to reach the carried-factor lookback, reads them both ways in every
mode, and compares row by row.

The sample is fixed by the audited session, so a rerun checks the same symbols.
"""

from __future__ import annotations

import logging
import random
from datetime import date, timedelta

import polars as pl

from cnequity.config import Config

logger = logging.getLogger(__name__)

CHECK = "adjustment_sql_parity"
MISMATCH = "adjustment_sql_mismatch"
#: Long enough to reach back past the 400-day carried-factor lookback.
WINDOW_DAYS = 450
#: Symbols must have traded this recently to be sampled.
RECENT_DAYS = 30
STOCKS = 15
FUNDS = 5
#: Macro column prefix for each ``load()`` adjust mode.
MODES = {"hfq": "hfq", "qfq": "qfq", "total_return": "tr"}
_PRICES = ("open", "high", "low", "close")
_KEY = ["symbol", "trade_date"]


def _sample(con, trade_date: date) -> list[str]:
    since = trade_date - timedelta(days=RECENT_DAYS)
    rows = con.execute(
        """
        SELECT DISTINCT b.symbol, COALESCE(i.asset_type, '') = 'etf' AS fund
        FROM daily_bars b
        LEFT JOIN (SELECT DISTINCT symbol, asset_type FROM instruments) i USING (symbol)
        WHERE b.trade_date BETWEEN ? AND ?
        ORDER BY b.symbol
        """,
        [since, trade_date],
    ).fetchall()
    draw = random.Random(trade_date.toordinal())
    stocks = [symbol for symbol, fund in rows if not fund]
    funds = [symbol for symbol, fund in rows if fund]
    return sorted(
        draw.sample(stocks, min(STOCKS, len(stocks))) + draw.sample(funds, min(FUNDS, len(funds)))
    )


def _differences(python: pl.DataFrame, sql: pl.DataFrame, prefix: str) -> list[str]:
    """What differs between the two reads; empty when they agree row by row."""
    if python.height != sql.height:
        return [f"{python.height} rows from load(), {sql.height} from SQL"]
    left = python.select(
        *_KEY, "adj_is_exact", *(pl.col(f"adj_{p}").alias(p) for p in _PRICES)
    ).sort(_KEY)
    right = sql.select(
        *_KEY, "adj_is_exact", *(pl.col(f"{prefix}_{p}").alias(p) for p in _PRICES)
    ).sort(_KEY)
    if not left.select(_KEY).equals(right.select(_KEY)):
        return ["different (symbol, trade_date) rows"]
    problems = []
    if not left["adj_is_exact"].equals(right["adj_is_exact"]):
        problems.append("adj_is_exact")
    for price in _PRICES:
        a, b = left[price], right[price]
        close = ((a - b).abs() <= 1e-9 * a.abs().clip(1.0)).fill_null(False)
        both_null = a.is_null() & b.is_null()
        if not (close | both_null).all():
            problems.append(price)
    return problems


def _compare(config: Config, trade_date: date) -> tuple[list[str], dict[str, list[str]], int]:
    from cnequity.query.reader import load
    from cnequity.query.views import views_connection

    start = trade_date - timedelta(days=WINDOW_DAYS)
    con = views_connection(config)
    try:
        symbols = _sample(con, trade_date)
        if not symbols:
            return [], {}, 0
        failed: dict[str, list[str]] = {}
        rows = 0
        for mode, prefix in MODES.items():
            python = load(
                "daily_bars",
                symbols=symbols,
                start=start,
                end=trade_date,
                adjust=mode,
                config=config,
            )
            sql = con.sql(
                f"SELECT * FROM daily_bars_{mode}(?, ?, symbols := ?)",
                params=[start, trade_date, symbols],
            ).pl()
            rows += python.height
            if problems := _differences(python, sql, prefix):
                failed[mode] = problems
        return symbols, failed, rows
    finally:
        con.close()


def adjustment_parity_findings(config: Config, trade_date: date) -> list[dict]:
    """A warning when the SQL macros and ``load()`` disagree on the sample; else an info."""
    try:
        symbols, failed, rows = _compare(config, trade_date)
        if failed:
            # A publish between the two reads moves one and not the other:
            # read both again before calling it a divergence.
            symbols, failed, rows = _compare(config, trade_date)
    except Exception as exc:  # noqa: BLE001 — a check that cannot run is reported, not fatal
        logger.warning("adjustment parity check failed: %s", exc)
        return [
            {
                "dataset": "daily_bars",
                "severity": "warning",
                "check": MISMATCH,
                "message": f"could not compare the SQL adjustment macros with load(): {exc}",
            }
        ]
    if not symbols:
        return []
    if failed:
        detail = "; ".join(f"{mode}: {', '.join(cols)}" for mode, cols in failed.items())
        return [
            {
                "dataset": "daily_bars",
                "severity": "warning",
                "check": MISMATCH,
                "message": (
                    f"SQL adjustment macros disagree with load() for {len(symbols)} sampled "
                    f"symbol(s) over {WINDOW_DAYS} days ({detail})"
                ),
                "symbols": symbols,
                "modes": sorted(failed),
            }
        ]
    return [
        {
            "dataset": "daily_bars",
            "severity": "info",
            "check": CHECK,
            "message": (
                f"SQL adjustment macros match load() in {len(MODES)} modes: "
                f"{len(symbols)} sampled symbol(s), {rows} row(s)"
            ),
            "symbols": symbols,
        }
    ]
