"""The ``sector_bars`` step: 同花顺 board bars, a rolling window daily, a resumable backfill.

Also the opt-in re-sourcing onto the licensed 同花顺 endpoint
(:func:`resource_sector_bars_ths_official`).
"""

from __future__ import annotations

import uuid
from datetime import date, timedelta

from cnequity.config import Config
from cnequity.domain.source_routes import require_source
from cnequity.orchestrator.registry import register_step
from cnequity.query.parquet_scan import has_dataset, scan_dataset
from cnequity.run_scope import backfill_of, run_flags_of
from cnequity.steps.http_common import write_fetched

# Board kline history depth for `cne backfill sector_bars` (~1y+ slack).
_SECTOR_BARS_BACKFILL_DAYS = 400
_SECTOR_BARS_FAILURE_THRESHOLD = 0.5


# Daily still walks a window rather than a single day: `last.js` carries ~140
# sessions for the same one request, so covering missed runs is free.
_SECTOR_BARS_DAILY_WINDOW_DAYS = 30


@register_step("sector_bars", group="research", depends_on=["instruments"])
def step_sector_bars(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    """Board bars from 同花顺 — one source for history *and* daily.

    Both paths deliberately use the same source. Mixing them is what broke the
    previous lake: TDX-based history with EastMoney-based daily rows under one
    ``sector_code`` put two different index bases in one series, so the splice
    date showed a fake +79% median jump across 439 boards.
    """
    # 同花顺's rolling ``last`` endpoint includes the current intraday board
    # value. Keep sector daily bars under the same final-session contract as
    # stock and index bars, otherwise a pre-close run publishes partial OHLC.
    from cnequity.steps.bars.bar_scope import _reject_unfinished_daily_bar_window

    endpoint = backfill_of(config).end or trade_date
    _reject_unfinished_daily_bar_window(config, endpoint)
    require_source(config, "ths", dataset="sector_bars")
    if backfill_of(config).active:
        return _backfill_sector_bars(config, trade_date, run_id)
    return _sweep_sector_bars(
        config,
        run_id,
        start=trade_date - timedelta(days=_SECTOR_BARS_DAILY_WINDOW_DAYS),
        end=trade_date,
        skip_sectors=set(),
        mark_completed=False,
    )


def _resume_scope(start: date, end: date) -> str:
    """The ``_resume_units`` scope of a sweep over ``[start, end]``."""
    from cnequity.domain.schemas import data_version_for

    return f"{data_version_for('sector_bars')}:{start.isoformat()}..{end.isoformat()}"


def _sector_bars_completed(config: Config, window: tuple[date, date], run_id: str) -> set[str]:
    """Boards a sweep over *window* need not ask again.

    Those a recent backfill over a window containing it published
    (``_resume_units``, boards that came back empty included): a 4-day
    gap-fill never stands in for the 400-day history. And those this run has
    already staged: a retry of the run still holds their rows, which another
    run's compact would never publish.
    """
    from cnequity.storage import resume_units

    prefix = _resume_scope(*window).split(":", 1)[0] + ":"
    done: set[str] = set()
    for scope, units in resume_units.published_by_scope(config, "sector_bars").items():
        if not scope.startswith(prefix):
            continue  # another data version
        first, _, last = scope[len(prefix) :].partition("..")
        try:
            if date.fromisoformat(first) <= window[0] and date.fromisoformat(last) >= window[1]:
                done |= units
        except ValueError:
            continue
    return done | _staged_boards(config, run_id)


def _staged_boards(config: Config, run_id: str) -> set[str]:
    import polars as pl

    from cnequity.storage import StagingWriter

    files = StagingWriter(config.staging_root).list_run_files("sector_bars", run_id)
    if not files:
        return set()
    codes = pl.scan_parquet(files).select("sector_code").unique().collect()
    return set(codes["sector_code"].drop_nulls().to_list())


def _sweep_sector_bars(
    config: Config,
    run_id: str,
    *,
    start: date,
    end: date,
    skip_sectors: set[str],
    mark_completed: bool,
) -> dict:
    """Fetch every board over ``[start, end]``, writing and checkpointing per batch.

    Shared by the daily and backfill paths so both land identical rows from the
    same source. Only the backfill checkpoints — the daily window is short enough
    to simply redo, and a checkpoint would make it skip boards tomorrow.
    """
    import polars as pl

    from cnequity.datasets.sector_bars.ths import sweep_board_bars

    window = (start, end)
    swept: set[str] = set()
    written = {"rows_read": 0, "rows_written": 0}
    batches = 0
    newest: dict[str, date] = {}
    # A retry of this run sweeps again into the same staging directory; a
    # per-attempt token keeps it from replacing batches it skipped as done.
    attempt = uuid.uuid4().hex[:8]

    def on_batch(rows: list[dict], sector_codes: list[str]) -> None:
        nonlocal batches
        if rows:
            out = write_fetched(
                config,
                run_id,
                "sector_bars",
                pl.DataFrame(rows),
                source="ths",
                batch_id=f"batch-{attempt}-{batches}",
            )
            written["rows_read"] += out["rows_read"]
            written["rows_written"] += out["rows_written"]
            batches += 1
            for row in rows:
                code, day = row["sector_code"], row["trade_date"]
                newest[code] = max(day, newest.get(code, day))
        # Named only after the rows are durable; compact records them once
        # it has published this run, and a board with no rows along with them.
        if mark_completed:
            swept.update(sector_codes)

    _, failed, succeeded, retired = sweep_board_bars(
        start,
        end,
        config=config,
        skip_sectors=skip_sectors,
        on_batch=on_batch,
    )
    findings: list[dict] = []
    if mark_completed:
        # Boards an earlier attempt of this run staged publish with it too.
        swept |= _staged_boards(config, run_id)
    if swept:
        from cnequity.storage import resume_units

        findings.append(resume_units.finding("sector_bars", swept, _resume_scope(*window)))
    attempted = len(succeeded) + len(failed)
    if attempted == 0 and not retired:
        result: dict = {"rows_read": 0, "rows_written": 0, "note": "all boards already swept"}
        if findings:
            result["context_updates"] = {"audit_findings": findings}
        return result

    result = dict(written)
    if retired:
        result["retired_sectors"] = len(retired)
        findings.append(
            {
                "dataset": "sector_bars",
                "severity": "info",
                "check": "sector_bars_board_retired",
                "message": (
                    f"同花顺 lists {len(retired)} board(s) with no bars at all "
                    f"({', '.join(sorted(retired))}); bars already in the lake are kept."
                ),
            }
        )
    tip = max(newest.values(), default=None)
    behind = sorted(code for code, day in newest.items() if day != tip)
    if behind:
        findings.append(
            {
                "dataset": "sector_bars",
                "severity": "warning",
                "check": "sector_bars_behind",
                "message": (
                    f"{len(behind)}/{len(newest)} board(s) have no bar for {tip}, the newest "
                    f"session the others hold: {', '.join(behind[:10])}"
                ),
            }
        )
    if failed:
        result["failed_sectors"] = len(failed)
        result["attempted_sectors"] = attempted
        findings.append(
            {
                "dataset": "sector_bars",
                "severity": "warning",
                "check": "sector_bars_sweep_incomplete",
                "message": (
                    f"{len(failed)}/{attempted} board(s) failed the 同花顺 sweep; "
                    "re-run `cne backfill sector_bars` to resume."
                ),
            }
        )
        if len(failed) / attempted > _SECTOR_BARS_FAILURE_THRESHOLD:
            result["status"] = "warning"
    if findings:
        result.setdefault("context_updates", {})["audit_findings"] = findings
    return result


def _backfill_sector_bars(config: Config, trade_date: date, run_id: str) -> dict:
    """Historical board bars from 同花顺. Partial sweeps surface as an audit finding."""
    redo = backfill_of(config).redo
    fresh = run_flags_of(config).sector_bars_force or redo == "all"

    # `--start/--end` narrow the sweep so filling a small hole does not re-fetch
    # the whole window across every board. Default stays the full backfill depth.
    end = backfill_of(config).end or trade_date
    start = backfill_of(config).start or (end - timedelta(days=_SECTOR_BARS_BACKFILL_DAYS))
    return _sweep_sector_bars(
        config,
        run_id,
        start=start,
        end=end,
        skip_sectors=set() if fresh else _sector_bars_completed(config, (start, end), run_id),
        mark_completed=True,
    )


def resource_sector_bars_ths_official(
    config: Config,
    run_id: str,
    *,
    start: date | None = None,
    end: date | None = None,
    workers: int = 4,
    dry_run: bool = True,
) -> dict:
    """Move ``sector_bars`` from the scraper to the licensed endpoint.

    ``sector_bars`` is the lake's only dataset with no second source of any
    kind: 303,559 rows, all of them from ``ths``, an unauthenticated scrape of
    10jqka's public pages that ``sources/SOURCES.yml`` records as an
    unregistered client. There is nothing to arbitrate it against and nothing to
    fall back to.

    Unusually for a re-source, there is no accuracy question to settle first.
    Measured 2026-09-12 over five boards and 2,547 comparable sessions, close,
    volume and turnover all agreed within 10bps with a **median difference of
    zero** — the same numbers through a licensed channel. The peer also carried
    698 rows the lake did not.

    Still switching rather than routing (see docs/zh/operations/cli-surface.md for explicit source repair),
    so ``dry_run`` defaults to true. The floor at 2022-01-04 leaves 37,304 rows
    (12.3%) on the scraper; those years hold a handful of boards, 2 in 2018 and
    39 in 2019, against 432 today.
    """
    import polars as pl

    from cnequity.datasets.sector_bars.ths_official import (
        HISTORY_FLOOR,
        fetch_sector_bars,
        fetch_sector_catalog,
    )
    from cnequity.domain.market_time import shanghai_today
    from cnequity.sources.ths_official import SOURCE as THS_SOURCE
    from cnequity.sources.ths_official import client_from_config
    from cnequity.steps.http_common import write_fetched

    client = client_from_config(config)
    if client is None:
        return {"status": "skipped", "reason": "no api key", "rows_written": 0}
    if not dry_run and not getattr(config, "ths_official_backfill_enabled", False):
        client.close()
        return {"status": "skipped", "reason": "backfill disabled", "rows_written": 0}

    window_start = max(start or HISTORY_FLOOR, HISTORY_FLOOR)
    window_end = end or shanghai_today()
    try:
        catalog = fetch_sector_catalog(client)
        if catalog.is_empty():
            return {"status": "warning", "reason": "empty catalogue", "rows_written": 0}
        # Only boards the lake already tracks. The upstream lists 710 and the
        # lake carries 432; adopting the rest would widen the dataset on the
        # quiet, which is a separate decision from re-sourcing what it has.
        if has_dataset(config, "sector_bars"):
            known = (
                scan_dataset(
                    config, "sector_bars", partition_col="trade_date", canonical="sector_bars"
                )
                .select("sector_code")
                .unique()
                .collect()
                .get_column("sector_code")
                .to_list()
            )
            catalog = catalog.filter(pl.col("sector_code").is_in(known))
        frame, counters = fetch_sector_bars(
            catalog, window_start, window_end, client=client, workers=workers
        )
    finally:
        client.close()

    result = {
        "boards": catalog.height,
        "rows_fetched": frame.height,
        "window": f"{window_start}..{window_end}",
        **counters,
    }
    if frame.is_empty():
        return {**result, "status": "warning", "reason": "peer returned nothing", "rows_written": 0}
    if dry_run:
        return {**result, "status": "dry_run", "rows_written": 0}

    written = write_fetched(config, run_id, "sector_bars", frame, source=THS_SOURCE)
    return {
        **result,
        "status": "applied",
        "rows_written": written.get("rows_written", frame.height),
    }
