"""Intraday steps: minute_bars.

Kept out of the ``steps.bars`` package because it shares almost nothing with the daily
path — different horizon, different scope, different schedule — and because a
reader looking for what runs on the daily waves should not have to skip past a
step that never does.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta

import polars as pl

from cnequity.config import Config
from cnequity.datasets.minute_bars.source import EMPTY_SCHEMA, fetch_minute_bars, pages_for_window
from cnequity.domain.datasets import get_dataset, intraday_datasets
from cnequity.domain.schemas import normalize_with_source
from cnequity.orchestrator.outcomes import SourcePayloadError, SourceUnavailableError
from cnequity.orchestrator.registry import register_step
from cnequity.query.intraday_scope import MinuteBarsScopeError as MinuteBarsScopeError
from cnequity.query.minute_opening import reconcile_beijing_openings
from cnequity.query.parquet_scan import has_dataset, scan_dataset
from cnequity.run_scope import backfill_of
from cnequity.sources.tdx_protocol.client import TdxSourceError, reset_tdx_server_cache
from cnequity.steps.common import incremental_window, instrument_metadata, load_symbols
from cnequity.storage import StagingWriter

logger = logging.getLogger(__name__)

# Symbols per staged batch. Small enough that a killed backfill loses minutes
# rather than hours, large enough that the parquet footers stay negligible.
#
# Also the reconnect unit: `fetch_minute_bars` opens fresh TDX connections per
# call, so this many symbols is also how often a full-market sweep pays for a
# TCP handshake. At 50, a 7,747-symbol seed reconnects ~155 times; one of
# those handshakes timed out under sustained load (measured) and — before the
# per-batch try/except below existed — took the whole step down with it. 200
# keeps the same order-of-magnitude "loses minutes, not hours" property while
# cutting reconnects roughly 4x.
_BATCH_SYMBOLS = 200


def _validate_minute_batch(
    df: pl.DataFrame,
    symbols: list[str],
    start: date,
    end: date,
    frequency: str,
) -> pl.DataFrame:
    """Reject a vendor frame that escapes its symbol/date/frequency scope."""
    required = ("symbol", "trade_date", "frequency")
    missing = [column for column in required if column not in df.columns]
    if missing:
        raise SourcePayloadError(f"{frequency}: minute response is missing {missing}")
    normalized = df.with_columns(
        pl.col("symbol").cast(pl.Utf8, strict=False),
        pl.col("trade_date").cast(pl.Date, strict=False),
        pl.col("frequency").cast(pl.Utf8, strict=False),
    )
    returned_symbols = normalized.get_column("symbol")
    if returned_symbols.null_count():
        raise SourcePayloadError(f"{frequency}: minute response returned a null symbol")
    unexpected = sorted(set(returned_symbols.to_list()) - set(symbols))
    if unexpected:
        raise SourcePayloadError(
            f"{frequency}: minute response returned unexpected symbol(s): "
            + ", ".join(unexpected[:5])
        )
    dates = normalized.get_column("trade_date")
    invalid_dates = (
        dates.is_null() | (dates < start).fill_null(False) | (dates > end).fill_null(False)
    )
    if normalized.filter(invalid_dates).height:
        raise SourcePayloadError(
            f"{frequency}: minute response returned row(s) outside "
            f"requested window {start.isoformat()}..{end.isoformat()}"
        )
    returned_frequencies = set(normalized.get_column("frequency").drop_nulls().to_list())
    if returned_frequencies != {frequency}:
        raise SourcePayloadError(
            f"{frequency}: minute response returned unexpected frequency values "
            f"{sorted(returned_frequencies)}"
        )
    return normalized


def _filter_all_scope_to_listed_symbols(
    config: Config, symbols: list[str], start: date, end: date
) -> list[str]:
    """Drop delisted/future listings from a current intraday sweep.

    ``load_symbols`` is intentionally survivorship-free and therefore includes
    historical instruments. That is correct for daily history, but an ``all``
    intraday window against the current TDX tip would otherwise spend a full
    request batch on every old code and report a misleading all-empty result.
    Keep symbols absent from metadata (forward-compatible with partial lakes),
    while excluding known names whose listing span cannot overlap the window.
    """
    try:
        metadata = instrument_metadata(config)
    except (AttributeError, OSError, RuntimeError):
        return symbols
    required = {"symbol", "list_date", "delist_date"}
    if metadata.is_empty() or not required.issubset(metadata.columns):
        return symbols

    metadata = metadata.with_columns(
        pl.col("symbol").cast(pl.Utf8, strict=False),
        pl.col("list_date").cast(pl.Date, strict=False),
        pl.col("delist_date").cast(pl.Date, strict=False),
    )
    known = set(metadata.get_column("symbol").drop_nulls().to_list())
    active = set(
        metadata.filter(
            (pl.col("list_date").is_null() | (pl.col("list_date") <= end))
            & (pl.col("delist_date").is_null() | (pl.col("delist_date") >= start))
        )
        .get_column("symbol")
        .drop_nulls()
        .to_list()
    )
    filtered = [symbol for symbol in symbols if symbol not in known or symbol in active]
    excluded = len(symbols) - len(filtered)
    if excluded:
        logger.info(
            "minute_bars scope=all: excluded %d symbol(s) outside %s..%s listing span",
            excluded,
            start,
            end,
        )
    return filtered


def horizon_start(dataset: str, today: date) -> date | None:
    """Earliest date the source still serves, or None when unbounded."""
    return get_dataset(dataset).earliest_available(today)


def _window(config: Config, dataset: str, trade_date: date) -> tuple[date, date]:
    """Fetch window, clamped to the source's retention horizon.

    Clamping rather than failing: a first run legitimately asks for more than
    the source has, and the honest answer is "here is everything that exists",
    with the clamp logged so it is not mistaken for complete history.
    """
    if backfill_of(config).active:
        end = backfill_of(config).end or trade_date
        start = backfill_of(config).start or (end - timedelta(days=365))
    else:
        start = incremental_window(config, dataset, trade_date)
        end = trade_date

    earliest = horizon_start(dataset, trade_date)
    if earliest is not None and start < earliest:
        logger.warning(
            "%s: requested start %s is older than the source horizon "
            "(~%s, %d trading days); clamping to %s",
            dataset,
            start,
            earliest,
            get_dataset(dataset).history_horizon_days,
            earliest,
        )
        start = earliest
    return start, min(end, trade_date)


def _opening_minutes(config: Config, candidates: pl.DataFrame, today: date) -> pl.DataFrame:
    """Prefer the lake's 1m evidence. Request only unresolved Beijing symbols."""
    keys = ["symbol", "trade_date"]
    start, end = candidates["trade_date"].min(), candidates["trade_date"].max()
    held = pl.DataFrame()
    if has_dataset(config, "minute_bars"):
        held = (
            scan_dataset(
                config,
                "minute_bars",
                start=start,
                end=end,
                symbols=candidates["symbol"].unique().to_list(),
                partition_col="trade_date",
                canonical="minute_bars",
            )
            .join(candidates.select(*keys, _end="bar_time").lazy(), on=keys)
            .filter(
                (pl.col("bar_time") > pl.col("_end") - pl.duration(minutes=5))
                & (pl.col("bar_time") <= pl.col("_end"))
            )
            .select(list(EMPTY_SCHEMA))
            .filter(pl.len().over(keys) == 5)
            .collect()
        )
        candidates = candidates.join(held.select(keys).unique(), on=keys, how="anti")
    earliest = horizon_start("minute_bars", today)
    if earliest:
        candidates = candidates.filter(pl.col("trade_date") >= earliest)
    if candidates.is_empty():
        return held
    try:
        extra, _ = fetch_minute_bars(
            candidates["symbol"].unique().sort().to_list(),
            candidates["trade_date"].min(),
            candidates["trade_date"].max(),
            frequency="1m",
            config=config,
            backfill=True,
            workers=config.minute_bars_fetch_workers,
        )
    except TdxSourceError as exc:
        logger.warning("Cannot verify Beijing opening range with 1m bars: %s", exc)
        return held
    if held.is_empty():
        return extra
    return pl.concat(
        [held, extra.join(candidates.select(keys), on=keys, how="semi")], how="vertical_relaxed"
    )


def _beijing_openings(
    config: Config,
    bars: pl.DataFrame,
    frequency: str,
    today: date,
    daily: pl.DataFrame | None = None,
) -> pl.DataFrame:
    if daily is None:
        symbols = [s for s in bars["symbol"].unique() if s.endswith(".BJ")]
        if not symbols or not has_dataset(config, "daily_bars"):
            return bars
        daily = (
            scan_dataset(
                config,
                "daily_bars",
                start=bars["trade_date"].min(),
                end=bars["trade_date"].max(),
                symbols=symbols,
                partition_col="trade_date",
                canonical="daily_bars",
            )
            .filter(pl.col("source").is_in(["bse", "tdx_protocol", "sina"]))
            .select("symbol", "trade_date", "open", "volume", "amount")
            .collect()
        )
    return reconcile_beijing_openings(
        bars, frequency, daily, lambda candidates: _opening_minutes(config, candidates, today)
    )


def capture_intraday_bars(
    config: Config,
    trade_date: date,
    run_id: str,
    *,
    dataset: str,
    frequency: str,
) -> dict:
    """Capture *frequency* bars for the configured scope into *dataset*.

    Never on the default daily waves. Full-market 1m is ~35MB a day and would
    change what `cne init` costs a user who never asked for it, so this runs
    only when a config opts in, only over the scope that config names, and only
    for the frequencies it lists.
    """
    if not config.minute_bars_enabled:
        return {
            "rows_read": 0,
            "rows_written": 0,
            "note": "intraday capture disabled ([minute_bars].enabled = false)",
        }
    if frequency not in config.minute_bars_frequencies:
        return {
            "rows_read": 0,
            "rows_written": 0,
            "note": (
                f"{frequency} not in [minute_bars].frequencies "
                f"({', '.join(config.minute_bars_frequencies) or 'empty'})"
            ),
        }

    start, end = _window(config, dataset, trade_date)
    if start > end:
        return {"rows_read": 0, "rows_written": 0, "note": f"empty window {start}..{end}"}
    symbols = resolve_scope(config)
    if (config.minute_bars_scope or "").strip() == "all":
        symbols = _filter_all_scope_to_listed_symbols(config, symbols, start, end)
    if not symbols:
        return {
            "rows_read": 0,
            "rows_written": 0,
            "symbols": 0,
            "note": f"no listed symbols in {start}..{end}",
        }

    # Bound the page walk: without it, every symbol is paged back to its full
    # retention depth and the extra pages are then discarded by the window
    # filter — 29 requests where 1 would do on the daily path.
    #
    # The depth is trade_date -> start, NOT end -> start. The wire always pages
    # back from the live tip (offset 0 = today), regardless of what `end` is,
    # so a backfill slice near the historical edge still has to walk through
    # everything between today and its start before reaching it — a shallow
    # 10-day-wide slice sitting 140 days back needs ~30 pages, not ~4. Using
    # the slice's own width here made every page land after `end`, get
    # discarded by the date filter, and every symbol come back with zero rows
    # — silently, with no error, indistinguishable from "TDX has nothing here"
    # until traced back to a raw wire probe.
    trading_days = max(1, _approx_trading_days(config, start, trade_date))
    max_pages = pages_for_window(frequency, trading_days)

    logger.info(
        "%s: %d symbol(s) %s, %s..%s (~%d trading days, ≤%d page(s)/symbol)",
        dataset,
        len(symbols),
        frequency,
        start,
        end,
        trading_days,
        max_pages,
    )

    writer = StagingWriter(config.staging_root)
    rate_limit = config.tdx_rate_limit_spec()
    written = 0
    failed: list[str] = []
    with_rows: set[str] = set()

    for index in range(0, len(symbols), _BATCH_SYMBOLS):
        chunk = symbols[index : index + _BATCH_SYMBOLS]
        try:
            df, chunk_failed = fetch_minute_bars(
                chunk,
                start,
                end,
                frequency=frequency,
                rate_limit=rate_limit,
                backfill=backfill_of(config).active,
                config=config,
                max_pages=max_pages,
                require_complete=True,
                workers=config.minute_bars_fetch_workers,
            )
        except Exception as exc:  # noqa: BLE001 — recorded, sweep continues
            # A batch failing outright (e.g. a connect timeout after hundreds
            # of prior reconnects on a full-market sweep) must cost this batch,
            # not the whole step — the same contract as a single symbol's
            # failure, just at a coarser grain. None of these symbols got a
            # chance to succeed or fail individually, so all of them count as
            # failed rather than silently vanishing from the totals.
            logger.warning(
                "%s: batch of %d symbol(s) failed outright (%s..%s): %s",
                dataset,
                len(chunk),
                chunk[0],
                chunk[-1],
                exc,
            )
            failed.extend(chunk)
            continue
        failed.extend(chunk_failed)
        if df.is_empty():
            continue
        df = _validate_minute_batch(df, chunk, start, end, frequency)
        # Keep the received prices until compact can journal the opening correction.
        with_rows.update(df["symbol"].unique().to_list())
        df = normalize_with_source(df, "tdx_protocol", dataset=dataset)
        writer.write_batch(dataset, run_id, f"intraday-{index // _BATCH_SYMBOLS:04d}", df)
        written += df.height
        logger.info(
            "%s: %d/%d symbols, %d rows staged",
            dataset,
            min(index + _BATCH_SYMBOLS, len(symbols)),
            len(symbols),
            written,
        )

    # A symbol can come back empty without failing: a name suspended for the
    # whole window genuinely has no intraday bars. That is the right answer, but
    # it is indistinguishable from a silent fetch hole unless the count is
    # reported, so record both rather than only the failures.
    failed = sorted(set(failed))
    silent_symbols = sorted(set(symbols) - with_rows - set(failed))
    result: dict = {
        "rows_read": written,
        "rows_written": written,
        "symbols": len(symbols),
        "symbols_with_rows": len(with_rows),
        "failed_symbols": len(failed),
        "failed_symbol_names": failed,
        "empty_symbol_names": silent_symbols,
        # The engine persists source_metrics in the run manifest. Keep the
        # entire retry scope there, including empty responses that still need
        # daily-bar/suspension evidence, rather than only a five-name log sample.
        "source_metrics": {
            "tdx_protocol": {
                "frequency": frequency,
                "start": start.isoformat(),
                "end": end.isoformat(),
                "failed_symbols": failed,
                "empty_symbols": silent_symbols,
            }
        },
        "note": f"{frequency} {start}..{end} scope={config.minute_bars_scope}",
    }
    silent = len(silent_symbols)
    if silent > 0:
        logger.info(
            "%s: %d symbol(s) returned no bars without erroring "
            "(suspended for the whole window, or never traded it)",
            dataset,
            silent,
        )
    if failed:
        result["context_updates"] = {
            "audit_findings": [
                {
                    "dataset": dataset,
                    "severity": "warning",
                    "check": "minute_bars_symbol_fetch",
                    "message": (
                        f"{len(failed)}/{len(symbols)} symbol(s) returned no {frequency} "
                        f"bars for {start}..{end} (e.g. {', '.join(failed[:5])})"
                    ),
                }
            ]
        }
    if written == 0 and symbols:
        # The socket can stay connected while a host returns empty pages for
        # an entire sweep. The existing all-empty guard already fails this
        # attempt; make a later retry recheck reachability instead of reusing
        # the process's cached host indefinitely. Do not retry here or turn
        # empty responses into synthetic suspension evidence.
        reset_tdx_server_cache()
        raise SourceUnavailableError(
            f"{dataset}: no rows for any of {len(symbols)} symbol(s) over {start}..{end} "
            "— check TDX reachability and that the window is inside the source horizon"
        )
    return result


def _register_intraday_steps() -> None:
    """One step per registered intraday dataset, named after the dataset.

    Generated rather than written out so that adding a frequency stays a single
    registry entry. The step name must equal the dataset name — `cne backfill
    <dataset>` and the compact/watermark plumbing both key on that.
    """
    for frequency, dataset in sorted(intraday_datasets().items()):

        def _step(
            config: Config,
            trade_date: date,
            run_id: str,
            context: dict,
            *,
            _dataset: str = dataset,
            _frequency: str = frequency,
        ) -> dict:
            return capture_intraday_bars(
                config, trade_date, run_id, dataset=_dataset, frequency=_frequency
            )

        _step.__name__ = f"step_{dataset}"
        _step.__doc__ = f"Capture {frequency} bars for the configured scope (opt-in)."
        register_step(dataset, group="intraday", depends_on=["instruments"])(_step)


_register_intraday_steps()


def _approx_trading_days(config: Config, start: date, end: date) -> int:
    """Trading days in [start, end] from the authoritative calendar."""
    from cnequity.steps.common import list_trading_dates

    return max(1, len(list_trading_dates(config, start, end)))


def resolve_scope(config: Config) -> list[str]:
    from cnequity.query.intraday_scope import resolve_scope as read_scope

    return read_scope(config, all_symbols=lambda: load_symbols(config))
