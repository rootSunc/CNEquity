"""What a run has already staged, by symbol and by missing key."""

from __future__ import annotations

from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.query.parquet_scan import has_dataset, scan_dataset
from cnequity.run_scope import backfill_of
from cnequity.steps.bars import bar_scope
from cnequity.steps.common import (
    list_trading_dates,
    load_curated_trading_status,
)
from cnequity.storage.fund_no_print import approved_no_print_keys


def _staged_daily_bar_symbols(
    config: Config,
    run_id: str,
    trade_date: date | None,
    *,
    start: date | None = None,
    end: date | None = None,
) -> set[str]:

    from cnequity.storage import StagingWriter

    files = StagingWriter(config.staging_root).list_run_files("daily_bars", run_id)
    if not files:
        return set()
    lf = pl.scan_parquet([str(f) for f in files]).select("symbol", "trade_date")
    if trade_date is not None:
        lf = lf.filter(pl.col("trade_date") == trade_date)
    if start is not None:
        lf = lf.filter(pl.col("trade_date") >= start)
    if end is not None:
        lf = lf.filter(pl.col("trade_date") <= end)
    return set(lf.select("symbol").unique().collect()["symbol"].to_list())


def _staged_daily_bar_partial_symbols(
    config: Config,
    run_id: str,
    symbols: list[str],
    start: date,
    end: date,
) -> set[str]:
    """Find symbols with a missing expected session in a staged window.

    A symbol can legitimately have no rows before listing, after delisting, or
    during a suspension. Instrument metadata narrows the expected range for
    the first two cases; when metadata is unavailable, use the requested range
    so a vendor response cannot hide a missing leading or trailing session.
    """
    if start >= end or not symbols:
        return set()
    return {
        symbol
        for symbol, _day in _staged_daily_bar_missing_keys(config, run_id, symbols, start, end)
    }


def _published_daily_bar_keys(
    config: Config, symbols: list[str], start: date, end: date
) -> set[tuple[str, date]]:
    """Keys the lake already holds: a re-fetch that omits one opens no hole.

    TDX's range answer leaves out the sessions a thin fund did not trade,
    while the tip answer for that day is a flat zero-volume bar. The Monday
    deep sweep then read every published no-trade day as an interior gap and
    left failed retry batches that no source could fill (2026-11-23: 237
    keys; 2026-11-30: 159, all published).
    """

    if not symbols or not has_dataset(config, "daily_bars"):
        return set()
    try:
        frame = scan_dataset(
            config, "daily_bars", partition_col="trade_date", start=start, end=end, symbols=symbols
        ).collect()
    except (FileNotFoundError, OSError, pl.exceptions.PolarsError, ValueError):
        return set()
    if frame.is_empty():
        return set()
    return set(frame.select("symbol", "trade_date").iter_rows())


def _learned_suspensions(config: Config, run_id: str) -> set[tuple[str, date]]:
    # Suspensions this run learned from the vendor are staged but not yet
    # curated, so they are not in `suspended` and would otherwise be
    # condemned here as interior gaps. Only this run's: a Config reused for a
    # later run must not excuse that run's gaps with an earlier run's answer.
    learned = getattr(config, "_learned_suspensions", None)
    return (
        learned["keys"]
        if isinstance(learned, dict) and learned.get("run_id") == run_id and learned.get("keys")
        else set()
    )


def _owed_session_keys(
    config: Config, run_id: str, symbols: set[str], start: date, end: date
) -> set[tuple[str, date]] | None:
    """The planner's exact debts left to fetch, or None for a regular sweep."""
    owed = backfill_of(config).owed_bar_keys
    if owed is None:
        return None
    return {
        (s, day)
        for s, iso in owed
        if s in symbols and start <= (day := date.fromisoformat(iso)) <= end
    } - _learned_suspensions(config, run_id)


def _staged_daily_bar_missing_keys(
    config: Config,
    run_id: str,
    symbols: list[str],
    start: date,
    end: date,
    *,
    no_trade_keys: set[tuple[str, date]] | None = None,
) -> set[tuple[str, date]]:
    """Return missing session keys for symbols that have partial evidence."""
    if start >= end or not symbols:
        return set()

    from cnequity.storage import StagingWriter

    files = StagingWriter(config.staging_root).list_run_files("daily_bars", run_id)
    staged = pl.DataFrame(schema={"symbol": pl.String, "trade_date": pl.Date})
    if files:
        staged = (
            pl.scan_parquet([str(f) for f in files])
            .filter(
                (pl.col("trade_date") >= start)
                & (pl.col("trade_date") <= end)
                & pl.col("symbol").is_in(symbols)
            )
            .select("symbol", "trade_date")
            .unique()
            .collect()
        )
    # A quiet session is a key-level observation even if no bar was staged
    # anywhere in the window. It says nothing about adjacent sessions.
    if no_trade_keys:
        requested = set(symbols)
        answered = [(s, d) for s, d in no_trade_keys if s in requested and start <= d <= end]
        staged = staged.vstack(pl.DataFrame(answered, schema=staged.schema, orient="row"))
    if staged.is_empty():
        return set()

    observed_symbols = set(staged["symbol"].to_list())
    owed = _owed_session_keys(config, run_id, observed_symbols, start, end)
    if owed is not None:
        # The planner already excluded known suspensions and no-print days.
        # A published zero-volume row can itself be the debt.
        return owed - set(staged.iter_rows())

    sessions = list_trading_dates(config, start, end)
    missing: set[tuple[str, date]] = set()
    metadata = bar_scope._instrument_spans(config)
    from cnequity.domain.trading_status import independent_suspension_keys

    suspended: set[tuple[str, date]] = set()
    status = load_curated_trading_status(
        config,
        start=start,
        end=end,
        symbols=sorted(observed_symbols),
    )
    if status is not None:
        suspended = set(independent_suspension_keys(status).iter_rows())
    no_print = approved_no_print_keys(config, start=start, end=end)
    learned_suspensions = _learned_suspensions(config, run_id)
    published = _published_daily_bar_keys(config, sorted(observed_symbols), start, end)
    observed = staged.group_by("symbol").agg(pl.col("trade_date").unique().alias("dates"))
    # No source dates Beijing listings (359 of 360 undated in a new lake), and
    # a backfill asks TDX for the whole window at once. What precedes the first
    # bar is then time before the listing: 57,645 keys over 123 stocks on a
    # three-year window, chased one symbol at a time and reported as gaps.
    whole_window = backfill_of(config).active
    for row in observed.iter_rows(named=True):
        span = metadata.get(row["symbol"], (None, None, None))
        expected_start, expected_end = bar_scope._bar_window(span, start, end)
        if whole_window and span[0] is None and row["symbol"].endswith(".BJ"):
            expected_start = max(expected_start, min(row["dates"]))
        expected = {session for session in sessions if expected_start <= session <= expected_end}
        missing.update(
            (row["symbol"], day)
            for day in expected - set(row["dates"])
            if (row["symbol"], day) not in suspended
            and (row["symbol"], day) not in learned_suspensions
            and (row["symbol"], day) not in no_print
            and (row["symbol"], day) not in published
        )
    # A symbol with no rows at all is handled by the explicit no-data/unknown
    # classifier.  This helper is specifically the interior partial-evidence
    # gate and must not turn a whole-symbol empty response into a duplicate
    # error path.
    return {key for key in missing if key[0] in observed_symbols}
