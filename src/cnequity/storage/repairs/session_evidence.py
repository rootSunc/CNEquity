"""What the lake's kept answers say about sessions that have no bar.

Baostock and THS answers are kept by security and year. An answer that names a
session the lake has no bar for is evidence about it, whatever the coverage
ledger recorded when some other source came back empty.
"""

from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Iterable
from datetime import date
from decimal import Decimal, InvalidOperation

import polars as pl

from cnequity.config import Config
from cnequity.domain.market_time import SHANGHAI_TZ
from cnequity.domain.session_rules import Observation
from cnequity.domain.source_routes import source_enabled
from cnequity.storage.cell_decisions import Key, latest_decisions
from cnequity.storage.repairs.cell_decisions import Case

logger = logging.getLogger(__name__)

_FIRST_SESSION = date(1990, 12, 19)
#: Year files asked of THS in one run, at most.
FETCH_LIMIT = 20


def _number(value) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        found = Decimal(str(value))
    except InvalidOperation:
        return None
    return found if found.is_finite() else None


def _reading(endpoint: str, symbol: str, day: date, row, captured, **flags) -> Observation:
    prices = tuple(_number(row[name]) for name in ("open", "high", "low", "close"))
    return Observation(
        endpoint,
        symbol,
        day,
        prices if all(p is not None and p > 0 for p in prices) else None,  # pyright: ignore[reportArgumentType]
        _number(row["volume"]),
        _number(row["amount"]),
        ref=f"source_cache/{endpoint}/{symbol}/{day.year}",
        fetched_at=captured,
        **flags,
    )


def _baostock(config: Config, symbol: str, year: int, days: set[date]) -> list[Observation]:
    from cnequity.datasets.daily_bars.baostock_history import kept_year

    code, exchange = symbol.split(".")
    found = kept_year(config, f"{exchange.lower()}.{code}", year)
    if found is None:
        return []
    rows, captured = found
    readings = []
    for row in rows:
        day = date.fromisoformat(row["date"])
        if day not in days or row["tradestatus"] not in ("0", "1"):
            continue
        # Baostock leaves the numbers of a halt blank.
        flags = {
            "trading": row["tradestatus"] == "1",
            "risk_warning": {"1": True, "0": False}.get(row["isST"]),
        }
        readings.append(_reading("baostock", symbol, day, row, captured, **flags))
    return readings


def _ths(config: Config, symbol: str, year: int, days: set[date]) -> list[Observation]:
    from cnequity.datasets.daily_bars.ths import kept_year

    found = kept_year(config, symbol, year)
    if found is None:
        return []
    rows, captured = found
    return [
        _reading("ths", symbol, row["trade_date"], row, captured)
        for row in rows
        if row["trade_date"] in days
    ]


def kept_readings(config: Config, keys: Iterable[Key]) -> dict[Key, list[Observation]]:
    """Every kept answer that names one of *keys*."""
    years: dict[tuple[str, int], set[date]] = defaultdict(set)
    for symbol, day in keys:
        years[symbol, day.year].add(day)
    found: dict[Key, list[Observation]] = defaultdict(list)
    for (symbol, year), days in sorted(years.items()):
        for read in (_baostock, _ths):
            for reading in read(config, symbol, year, days):
                asked = reading.fetched_at
                if asked is None or asked.astimezone(SHANGHAI_TZ).date() <= reading.trade_date:
                    continue  # the session may not have been over
                found[reading.symbol, reading.trade_date].append(reading)
    return dict(found)


def _unexplained(config: Config, today: date) -> tuple[set[Key], set[Key]]:
    """Listed sessions with neither a bar nor a reason, and those of them still owed."""
    from cnequity.quality.planned_coverage import (
        BarUniverse,
        lake_history_start,
        ledger,
        owed_cells,
    )
    from cnequity.query.calendar import list_trading_dates
    from cnequity.query.parquet_scan import has_dataset, scan_dataset

    if not has_dataset(config, "daily_bars") or not has_dataset(config, "instruments"):
        return set(), set()
    with ledger(config) as catalog:
        # A lake built from a chosen year on does not owe the years before it.
        start = lake_history_start(config, catalog, "daily_bars", today) or _FIRST_SESSION
    on = ["symbol", "trade_date"]
    universe = BarUniverse(config)
    listed = universe.members("daily_bars", start, today).rename({"entity": "symbol"})
    sessions = pl.DataFrame(
        {"trade_date": list_trading_dates(config, start, today)}, schema={"trade_date": pl.Date}
    )
    bars = (
        scan_dataset(
            config,
            "daily_bars",
            partition_col="trade_date",
            start=start,
            end=today,
            traded_only=True,
        )
        .select(on)
        .collect(engine="streaming")
    )
    excused = universe.excused("daily_bars", start, today).select(
        pl.col("entity").alias("symbol"), pl.col("period").str.to_date().alias("trade_date")
    )
    missing = (
        listed.join(sessions, how="cross")
        .filter(
            (pl.col("trade_date") >= pl.col("first"))
            & (pl.col("last").is_null() | (pl.col("trade_date") <= pl.col("last")))
        )
        .select(on)
        .unique()
        .join(bars, on=on, how="anti")
        .join(excused, on=on, how="anti")
    )
    return set(missing.iter_rows()), set(owed_cells(config, "daily_bars", None, today))


def _one_voice(readings: list[Observation]) -> bool:
    """Whether a second source could settle what the only one says."""
    return len({o.profile.origin for o in readings}) == 1 and readings[0].trading is not False


def _ask_ths(config: Config, wanted: set[tuple[str, int]]) -> tuple[int, set[tuple[str, int]]]:
    """Fetch THS year files into its cache; how many, and those left for another day."""
    from cnequity.datasets.daily_bars.ths import fetch_stock_bars

    order = sorted(wanted, key=lambda k: (-k[1], k[0]))
    if not source_enabled(config, "ths"):
        return 0, set()
    asked, left = 0, set(order[FETCH_LIMIT:])
    for symbol, year in order[:FETCH_LIMIT]:
        try:
            fetch_stock_bars(symbol, date(year, 1, 1), date(year, 12, 31), config=config)
            asked += 1
        except Exception as exc:  # noqa: BLE001 — no answer is asked for again next time
            logger.warning("second reading of %s %d unavailable: %s", symbol, year, exc)
            left.add((symbol, year))
    return asked, left


def gather_cases(config: Config, today: date) -> tuple[list[Case], dict]:
    """The sessions without a bar that a kept answer speaks about, with every reading.

    Three kinds: sessions still owed; sessions some source answered empty while
    a kept answer shows a trade; sessions left disputed, in case more is known
    now. Where only one source speaks, THS is asked once, up to
    :data:`FETCH_LIMIT` year files a run; a session whose turn has not come is
    left out rather than recorded as disputed.
    """
    log = latest_decisions(config)
    standing = {
        (r["symbol"], r["trade_date"]): Case.from_json(r["symbol"], r["trade_date"], r["evidence"])
        for r in log.filter(pl.col("verdict") == "disputed").iter_rows(named=True)
    }
    missing, owed = _unexplained(config, today)
    readings = kept_readings(config, missing | set(standing))
    chosen = {
        key
        for key, found in readings.items()
        if key in owed or key in standing or any(o.volume or o.amount for o in found)
    }
    alone = {k for k in chosen - set(standing) if _one_voice(readings[k])}
    asked, left = _ask_ths(config, {(symbol, day.year) for symbol, day in alone})
    if asked:
        readings |= kept_readings(config, alone)
    cases = []
    for key in sorted(chosen):
        if key in alone and (key[0], key[1].year) in left:
            continue
        now = {o.endpoint: o for o in readings[key]}
        before = standing.get(key)
        if before is not None:
            # What an approval or an earlier run knew and no cache keeps.
            now = {o.endpoint: o for o in before.readings} | now
        cases.append(Case(tuple(now.values()), before.block if before is not None else None))
    waiting = sum((k[0], k[1].year) in left for k in alone)
    return cases, {"missing": len(missing), "owed": len(owed), "asked": asked, "waiting": waiting}
