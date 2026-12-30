"""Fetch the newest session from the exchanges, TDX and Sina quotes and the BSE."""

from __future__ import annotations

import json
from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.domain.source_routes import source_enabled
from cnequity.domain.symbols import split_by_quote_source
from cnequity.run_scope import backfill_of
from cnequity.steps.bars import staging
from cnequity.steps.bars._base import logger
from cnequity.steps.bars.worker_pool import _symbol_batch_id, fetch_daily_bars_parallel
from cnequity.steps.common import (
    list_trading_dates,
)


def _fetch_tip_via_exchange(
    config: Config, symbols: list[str], trade_date: date, run_id: str
) -> dict:
    """Stage the SSE auction snapshot; leave SZSE report totals to audit.

    SZSE's historical stock report includes turnover outside the intraday
    auction series. Its OHLC can arbitrate prices, but its volume/amount must
    not replace auction-based daily bars from TDX/Sina/THS. Keeping those SZ
    symbols uncovered lets the regular quote path fetch compatible quantities.
    """
    from cnequity.datasets.daily_bars.exchange import fetch_exchange_daily_quotes
    from cnequity.domain.schemas import data_version_for, with_provenance
    from cnequity.storage import StagingWriter

    empty = {"rows_read": 0, "rows_written": 0, "covered": set(), "source_outcomes": {}}
    if not source_enabled(config, "exchange") or not symbols:
        return empty
    wanted = set(symbols)
    try:
        result = fetch_exchange_daily_quotes(trade_date, config=config)
    except Exception as exc:  # noqa: BLE001 — the per-symbol path still owns these
        logger.warning(
            "exchange tip snapshot unavailable (%s: %s); SH/SZ tip falls back to TDX",
            type(exc).__name__,
            exc,
        )
        return {**empty, "source_outcomes": {"exchange": {"status": "failed", "requests": 2}}}

    # `covered` is the point of ExchangeQuotesResult: one exchange answering is
    # not the market answering, and a caller that ignores it reports a
    # SZSE-only snapshot as if it had covered SH too.
    if result.is_empty:
        if result.failures:
            logger.warning(
                "exchange tip snapshot returned nothing (%s); SH/SZ tip falls back to TDX",
                "; ".join(f"{k}: {v}" for k, v in sorted(result.failures.items())),
            )
        return {**empty, "source_outcomes": {"exchange": {"status": "empty", "requests": 2}}}
    if result.failures:
        logger.info(
            "exchange tip snapshot: %s did not answer; those symbols stay with TDX",
            ", ".join(sorted(result.failures)),
        )
    frame = result.quotes.filter(
        pl.col("symbol").is_in(sorted(wanted)) & pl.col("symbol").str.ends_with(".SH")
    )
    if frame.is_empty():
        return {**empty, "source_outcomes": {"exchange": {"status": "empty", "requests": 2}}}

    staged = with_provenance(frame, source="exchange", data_version=data_version_for("daily_bars"))
    StagingWriter(config.staging_root).write_batch(
        "daily_bars", run_id, "exchange-tip-0000", staged
    )
    covered = set(staged["symbol"].to_list())
    logger.info(
        "exchange tip snapshot staged %d SH/SZ bar(s) for %s from %s",
        staged.height,
        trade_date,
        ", ".join(sorted(result.covered)),
    )
    return {
        "rows_read": staged.height,
        "rows_written": staged.height,
        "covered": covered,
        "source_outcomes": {"exchange": {"status": "success", "requests": 2}},
    }


def _fetch_tip_via_tdx_quotes(
    config: Config, symbols: list[str], trade_date: date, run_id: str
) -> dict:
    """Stage the tip session for *symbols* from TDX batch quotes.

    Quotes carry no date: they describe the session whose close has passed and
    whose successor has not opened (``last_closed_session``); any other time
    this returns nothing and the per-symbol sweep owns the tip. Rows are
    labelled ``tdx_protocol_quote`` — same vendor, quote route — so the weekly
    per-symbol deep sweep reconciles them like any other TDX row. A symbol that
    did not trade or did not come back stays with the sweep.
    """
    from cnequity.domain.market_time import last_closed_session
    from cnequity.domain.schemas import data_version_for, with_provenance
    from cnequity.storage import StagingWriter

    empty = {"rows_read": 0, "rows_written": 0, "covered": set()}
    if not symbols or not source_enabled(config, "tdx_protocol"):
        return empty
    if last_closed_session() != trade_date:
        return empty
    from cnequity.datasets.daily_bars.quotes import quote_bars

    try:
        rows = quote_bars(symbols, trade_date, config=config)
    except Exception as exc:  # noqa: BLE001 — the per-symbol sweep still owns these
        logger.warning(
            "TDX quote tip unavailable (%s: %s); per-symbol sweep", type(exc).__name__, exc
        )
        return empty
    # Checked again: a machine asleep during the sweep can wake in the next session.
    if not rows or last_closed_session() != trade_date:
        return empty
    frame = pl.DataFrame(
        list(rows.values()),
        schema={
            "symbol": pl.Utf8,
            "trade_date": pl.Date,
            "open": pl.Float64,
            "high": pl.Float64,
            "low": pl.Float64,
            "close": pl.Float64,
            "pre_close": pl.Float64,
            "volume": pl.Int64,
            "amount": pl.Float64,
        },
    )
    staged = with_provenance(
        frame, source="tdx_protocol_quote", data_version=data_version_for("daily_bars")
    )
    StagingWriter(config.staging_root).write_batch(
        "daily_bars", run_id, "tdx-quote-tip-0000", staged
    )
    logger.info(
        "TDX quote tip staged %d of %d bar(s) for %s; the rest stay with the per-symbol sweep",
        staged.height,
        len(symbols),
        trade_date,
    )
    return {"rows_read": staged.height, "rows_written": staged.height, "covered": set(rows)}


def _bj_history_covered(
    config: Config, run_id: str, symbols: list[str], start: date, end: date
) -> set[str]:
    """Which of *symbols* this run has whole staged evidence for over the window."""
    import polars as pl

    from cnequity.storage import StagingWriter

    files = StagingWriter(config.staging_root).list_run_files("daily_bars", run_id)
    if not files:
        return set()
    staged = set(
        pl.scan_parquet([str(f) for f in files])
        .filter(
            (pl.col("trade_date") >= start)
            & (pl.col("trade_date") <= end)
            & pl.col("symbol").is_in(symbols)
        )
        .select("symbol")
        .unique()
        .collect()["symbol"]
        .to_list()
    )
    return staged - staging._staged_daily_bar_partial_symbols(
        config, run_id, list(symbols), start, end
    )


def _beijing_batches(
    config: Config, prefix: str, symbols: list[str], start: date, end: date
) -> list[tuple[str, list[str], date, date]]:
    size = max(1, int(config.batch_size))
    return [
        (f"{prefix}-{_symbol_batch_id(start, end, i)}", symbols[i : i + size], start, end)
        for i in range(0, len(symbols), size)
    ]


def _owe_beijing(
    config: Config, run_id: str, symbols: list[str], start: date, end: date
) -> list[str]:
    """Record the Beijing leg as owed before the main sweep starts.

    It runs after that sweep, minutes later on a new lake. A process that died
    in between left a ledger of finished Shanghai and Shenzhen batches, so the
    resumed run found nothing owed and called the step done with no Beijing
    bar in it. Returns the ids to settle once the leg has run.
    """
    from cnequity.orchestrator.manifest import Manifest

    owed = _beijing_batches(config, "beijing-owed", symbols, start, end)
    Manifest(config.manifest_path).queue_batches(
        run_id,
        "daily_bars",
        "daily_bars",
        [(name, chunk, lo.isoformat(), hi.isoformat()) for name, chunk, lo, hi in owed],
    )
    return [batch[0] for batch in owed]


def _settle_beijing(config: Config, run_id: str, batch_ids: list[str]) -> None:
    """The leg ran: what it could not fetch has its own records from here on."""
    from cnequity.orchestrator.manifest import Manifest

    manifest = Manifest(config.manifest_path)
    for batch_id in batch_ids:
        row = manifest.get_batch(run_id, batch_id)
        manifest.start_batch(
            run_id,
            batch_id,
            task_id="daily_bars",
            dataset="daily_bars",
            symbols=json.loads(row["symbols_json"] or "[]"),
            window_start=row["window_start"],
            window_end=row["window_end"],
        )
        manifest.finish_batch(run_id, batch_id, "success")


def _fetch_bj_history_via_tdx(
    config: Config,
    symbols: list[str],
    start: date,
    end: date,
    run_id: str,
    *,
    reserve_tip: bool,
    retry_batch_id: str | None = None,
) -> dict:
    """Beijing daily history from TDX, which serves it under market id 2.

    Sina answers one symbol for one session per request — the whole board over
    five sessions is ~2,900 of them, which is what earns HTTP 456 and a
    vendor-wide cooldown. TDX answers a symbol's whole range in one call, so
    the same work is one request per symbol.

    Measured against what the lake already held: open/high/low/close agree to
    the last digit — 3,086 rows over 344 securities against BSE/Sina/THS, and
    2,048 rows over 120 securities against Sina alone, with no exception in
    either. Two differences, both in TDX's favour on balance:

    - ``amount``: Sina publishes none for Beijing, so all 505,518 Sina rows in
      the lake carry a null turnover. TDX fills it, agreeing with BSE to
      0.00003%.
    - ``volume``: TDX reports it in lots. So did Sina for 2019 through 2025 —
      every one of those rows is a multiple of 100 — so the history gains
      nothing coarser than it already had. Only from 2026 is Sina finer (86%
      lots), and there TDX lands a median 50 shares away, one row in 2,048
      further than 100.

    ``reserve_tip`` keeps the current session on the BSE snapshot regardless,
    which publishes exact shares and its own turnover. TDX fills only the
    history behind it, where the alternative was Sina's cost or nothing at all.

    The batches are named apart from the main sweep's. Both number theirs by
    window and position, so on the same window the second leg found the first
    one's "success" under its own name and skipped the fetch.
    ``retry_batch_id`` keeps a retried batch its own row.
    """
    sessions = list_trading_dates(config, start, end)
    if reserve_tip:
        sessions = [day for day in sessions if day < end]
    if not symbols or not sessions:
        return {"rows_read": 0, "rows_written": 0, "covered": set(), "requested": False}
    lo, hi = sessions[0], sessions[-1]
    batches = (
        [(retry_batch_id, list(symbols), lo, hi)]
        if retry_batch_id
        else _beijing_batches(config, "beijing", symbols, lo, hi)
    )
    result = fetch_daily_bars_parallel(
        config, list(symbols), lo, hi, run_id, "daily_bars", batch_specs=batches
    )
    failed = set(result.get("failed_symbols") or [])
    covered = _bj_history_covered(config, run_id, list(symbols), lo, hi) - failed
    logger.info(
        "Beijing history via TDX: %d/%d symbol(s) answered over %s..%s (%d rows)",
        len(covered),
        len(symbols),
        lo,
        hi,
        int(result.get("rows_written", 0)),
    )
    return {
        "rows_read": int(result.get("rows_read", 0)),
        "rows_written": int(result.get("rows_written", 0)),
        "covered": covered,
        "requested": True,
    }


# Above this the scope is no longer a repair and the board-wide guard applies.
_BJ_SCOPED_WINDOW_MAX_SYMBOLS = 60


def _bj_history_start(config: Config, start: date, end: date) -> date:
    """Where the Beijing history leg starts.

    A daily run takes the tip from the board snapshot and re-reads only
    ``bj_history_lookback_days`` behind it: the dataset's 5-session lookback
    is for vendors that revise settled rows, and one request per symbol for
    the whole board every day is what earned HTTP 456 from Sina.

    An init or a backfill asks for history once, and TDX answers a symbol's
    whole window in one call. Under the daily limit every new lake held a
    single session of Beijing bars beside three years of Shanghai and Shenzhen.
    """
    sessions = [day for day in list_trading_dates(config, start, end) if day <= end]
    if not sessions:
        return end
    if backfill_of(config).active:
        return sessions[0]
    # A scoped repair is not the daily sweep. The lookback guards the whole
    # board — 580 symbols over five sessions — but truncating an explicit
    # `--symbols` window to its last session is what left fourteen securities
    # owing 225 sessions that the repair kept declining to fetch. The scope
    # itself bounds the cost, so honour the window the caller asked for.
    # Mixed repairs also contain SH/SZ keys served by the main sweep. Only
    # the fallback leg incurs the per-symbol history cost guarded here.
    _, fallback = split_by_quote_source(backfill_of(config).symbol_list() or [])
    if fallback and len(fallback) <= _BJ_SCOPED_WINDOW_MAX_SYMBOLS:
        return sessions[0]
    lookback = max(int(getattr(config, "bj_history_lookback_days", 1) or 1), 1)
    return sessions[max(0, len(sessions) - lookback)]


def _fetch_bj_tip_via_bse(
    config: Config, symbols: list[str], trade_date: date, run_id: str
) -> dict:
    """Stage the whole Beijing board's tip from the exchange's own snapshot.

    One paginated sweep (~30 requests) replaces one request per symbol (~580),
    and it comes from the exchange rather than a third party. BSE publishes a
    *current* snapshot: `fetch_daily_quotes` returns nothing when its session
    is not `trade_date`, so this can never stamp today's prices onto an older
    session. What it does not return is asked of Sina's batch quote next
    (`_fetch_bj_tip_via_sina_quotes`).
    """
    from cnequity.datasets.daily_bars.bse import fetch_daily_quotes
    from cnequity.domain.schemas import data_version_for, with_provenance
    from cnequity.storage import StagingWriter

    if not source_enabled(config, "bse") or not symbols:
        return {"rows_read": 0, "rows_written": 0, "covered": set()}
    try:
        quotes = fetch_daily_quotes(trade_date, symbols=set(symbols), config=config)
    except Exception as exc:  # noqa: BLE001 — other sources still back this leg
        logger.warning(
            "BSE tip snapshot unavailable (%s: %s); Beijing tip falls back to Sina quotes",
            type(exc).__name__,
            exc,
        )
        return {
            "rows_read": 0,
            "rows_written": 0,
            "covered": set(),
            "source_outcomes": {"bse": {"status": "failed", "requests": 1}},
        }
    if quotes is None or quotes.is_empty():
        return {
            "rows_read": 0,
            "rows_written": 0,
            "covered": set(),
            "source_outcomes": {"bse": {"status": "empty", "requests": 1}},
        }
    staged = with_provenance(quotes, source="bse", data_version=data_version_for("daily_bars"))
    StagingWriter(config.staging_root).write_batch("daily_bars", run_id, "bse-tip-0000", staged)
    covered = set(staged["symbol"].to_list())
    logger.info("BSE tip snapshot staged %d Beijing bar(s) for %s", staged.height, trade_date)
    return {
        "rows_read": staged.height,
        "rows_written": staged.height,
        "covered": covered,
        "source_outcomes": {"bse": {"status": "success", "requests": 1}},
    }


def _fetch_bj_tip_via_sina_quotes(
    config: Config, symbols: list[str], trade_date: date, run_id: str
) -> dict:
    """Stage Beijing tip bars from Sina's batch quote where the BSE board gave none.

    One request answers the whole board with the amount and the previous close
    the exchange publishes. Sina's K-line has neither, and asking it for the
    board when the BSE refused is what left six sessions of 2026-12 without
    them. A quote describes the last closed session only; for an older one this
    returns nothing.
    """
    from cnequity.datasets.daily_bars.sina import fetch_daily_bars_sina_quotes
    from cnequity.domain.market_time import last_closed_session
    from cnequity.domain.schemas import data_version_for, with_provenance
    from cnequity.storage import StagingWriter

    empty = {"rows_read": 0, "rows_written": 0, "covered": set()}
    if not symbols or not source_enabled(config, "sina") or last_closed_session() != trade_date:
        return empty
    try:
        quotes = fetch_daily_bars_sina_quotes(trade_date, symbols, config=config)
    except Exception as exc:  # noqa: BLE001 — the K-line still backs this leg
        logger.warning(
            "Sina quote tip unavailable (%s: %s); Beijing tip falls back to Sina's K-line",
            type(exc).__name__,
            exc,
        )
        return empty
    # Checked again: a machine asleep during the request can wake in the next session.
    if quotes.is_empty() or last_closed_session() != trade_date:
        return empty
    staged = with_provenance(quotes, source="sina", data_version=data_version_for("daily_bars"))
    StagingWriter(config.staging_root).write_batch(
        "daily_bars", run_id, "bj-sina-quote-tip-0000", staged
    )
    logger.info(
        "Sina quote tip staged %d of %d Beijing bar(s) for %s",
        staged.height,
        len(symbols),
        trade_date,
    )
    return {
        "rows_read": staged.height,
        "rows_written": staged.height,
        "covered": set(staged["symbol"].to_list()),
    }
