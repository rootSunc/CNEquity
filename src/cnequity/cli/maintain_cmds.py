"""Lake maintenance: `run compact`, `run clean`, `derive`, `stats`.

What you run against a lake that already exists, to keep its shape rather than
to change what it holds.
"""

from __future__ import annotations

import json
import sys
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date

import click
import polars as pl

from cnequity.cli._root import cli, run
from cnequity.cli._shared import (
    _cfg,
    _result_exit_code,
    _run_status_exit_code,
    attach_log_file,
    config_option,
    emit_json,
    parse_date_option,
)
from cnequity.config.logging import logging_settings
from cnequity.config.retention import revision_keep
from cnequity.derive.adj_factors import compute_adj_factors
from cnequity.domain.datasets import DATASETS, RESAMPLED_MINUTE_DATASETS
from cnequity.domain.market_time import shanghai_today
from cnequity.i18n import N_, _
from cnequity.orchestrator.engine import JobEngine
from cnequity.orchestrator.manifest import Manifest
from cnequity.query.parquet_scan import scan_parquet_files
from cnequity.storage.catalog_bridge import catalog_retention
from cnequity.storage.source_snapshots import (
    DEFAULT_SNAPSHOT_RETENTION_DAYS,
    clean_source_snapshots,
)
from cnequity.storage.staging_cleanup import (
    clean_run_logs,
    clean_stale_lock_files,
    preview_staging_cleanup,
)


@run.command("compact")
@config_option
@click.option(
    "--run-id",
    default=None,
    help=N_("Publish only this run; by default handles all runs pending publication."),
)
def compact(config_path: str, run_id: str | None):
    """Compact runs in staging that have finished but are not yet published into the lake.

    \b
    Without --run-id it handles every such run in turn: the process has ended, it has staged
    files, and it has no successful compact yet. Runs still going, and init runs (which
    `cne init` resumes itself), are left alone; each dataset is still guarded by the compact
    gate, and datasets with unfinished batches are left for `cne run retry`.

    """
    cfg = _cfg(config_path)
    attach_log_file(cfg, "run-compact")
    engine = JobEngine(cfg)
    if run_id:
        out = engine.run_step("compact", shanghai_today(), run_id)
        emit_json(
            {"run_id": run_id, "rows_written": out.get("rows_written", 0), **out},
            indent=2,
            default=str,
        )
        return

    pending = _unpublished_runs(cfg, engine)
    if not pending:
        click.echo(_("Nothing in staging to publish: every finished run has been compacted."))
        return
    results = []
    worst = 0
    for rid in pending:
        out = engine.run_step("compact", shanghai_today(), rid)
        status = str(out.get("status", "success"))
        click.echo(_("compact {rid}: {status}").format(rid=rid, status=status), err=True)
        results.append({"run_id": rid, "rows_written": out.get("rows_written", 0), **out})
        exit_code = _run_status_exit_code(status)
        if exit_code == 1 or worst == 0:
            worst = exit_code
    emit_json({"runs": results}, indent=2, default=str)
    if worst:
        raise SystemExit(worst)


def _unpublished_runs(cfg, engine: JobEngine) -> list[str]:
    """Finished runs with staged files and no successful compact, oldest first.

    These used to be found by hand — the runbook said to look for stranded
    runs and compact them one `--run-id` at a time, while a bare
    `cne run compact` only ever touched the latest run.
    """
    from cnequity.storage.staging_cleanup import list_staging_run_ids

    # A killed process leaves its row `running`; close those first so their
    # staged facts are not mistaken for live work forever.
    engine.manifest.reconcile_orphaned_runs(
        stale_after_seconds=cfg.batch_stale_seconds, locks_root=cfg.meta_root
    )
    staged = list_staging_run_ids(cfg.staging_root)
    pending = []
    for record in reversed(engine.manifest.list_runs()):
        rid = str(record["run_id"])
        # Name the in-flight states, not the terminal ones, so a new terminal
        # status is never silently skipped. Init publishes through its phases.
        if record["status"] in ("running", "stale") or record["job_name"] == "init":
            continue
        if rid not in staged:
            continue
        batches = engine.manifest.get_batches_for_run(rid)
        if any(b["dataset"] == "compact" and b["status"] == "success" for b in batches):
            continue
        pending.append(rid)
    return pending


def _derive_trading_status(cfg, *, start: date | None, end: date | None) -> dict:
    """Run the derive step and publish it, as the daily job would.

    The rows have to reach a committed revision to be worth anything: a
    consumer reading the lake — including `daily_bars`'s own interior-gap
    check — reads the committed generation, not the mutable curated directory
    a direct write would land in. So this is a one-step run through the
    engine, followed by the same compact the daily job ends with.
    """
    engine = JobEngine(cfg)
    trade_date = shanghai_today()
    run_id = engine.manifest.start_run(
        "derive_trading_status",
        {
            "trade_date": trade_date.isoformat(),
            "derive_start": start.isoformat() if start else None,
            "derive_end": end.isoformat() if end else None,
        },
    )
    context = {"derive_start": start, "derive_end": end, "derive_full": True}
    summary: dict = {"run_id": run_id}
    try:
        derived = engine.run_step("trading_status_derive", trade_date, run_id, context)
        summary["rows_staged"] = derived.get("rows_written", 0)
        if "input_gaps" in derived:
            summary["input_gaps"] = derived["input_gaps"]
            engine.manifest.mutate_run_metadata(
                run_id, lambda meta: meta.update(input_gaps=derived["input_gaps"])
            )
        summary["compact"] = engine.run_step("compact", trade_date, run_id)
    except Exception as exc:
        engine.manifest.finish_run(run_id, "failed", error_message=str(exc))
        raise
    step_statuses = {
        str(derived.get("status", "success")),
        str(summary["compact"].get("status", "success")),
    }
    if step_statuses.intersection({"failed", "blocked"}):
        status = "failed"
    elif step_statuses.intersection({"warning", "degraded"}):
        status = "degraded"
    else:
        status = "success"
    # finish_run upgrades a completed skip with missing input to degraded.
    aggregate = engine.manifest.aggregate_run_status(run_id)
    if status != "failed" and aggregate["status"] == "degraded":
        status = "degraded"
    error_message = None
    if status != "success":
        error_message = (
            derived.get("error_message")
            or (summary.get("compact") or {}).get("error_message")
            or _("trading_status derive finished {status}").format(status=status)
        )
        summary["error_message"] = error_message
    engine.manifest.finish_run(
        run_id,
        status,
        rows_written=summary["rows_staged"],
        error_message=error_message,
    )
    persisted = engine.manifest.get_run(run_id)
    summary["status"] = str(persisted["status"]) if persisted is not None else status
    if persisted is not None and persisted["error_message"] and not summary.get("error_message"):
        summary["error_message"] = persisted["error_message"]
    summary.update(engine._public_outcome(run_id))
    return summary


#: Targets `cne derive` accepts. Listing them writes nothing.
_DERIVE_TARGETS = (
    "adj_factors",
    "adj_factor_source",
    "industry_index",
    "market_breadth",
    "trading_status",
    "futures_continuous",
    "option_greeks",
    *RESAMPLED_MINUTE_DATASETS,
)


def _list_derive_targets() -> None:
    """Name every derive target. The daily update already computes some of them."""
    click.echo(_("Derive targets (name one to write it):"))
    for target in _DERIVE_TARGETS:
        click.echo(f"  {target}")
    click.echo(
        _(
            "The daily update already computes adj_factors, industry_index and trading_status; the weekly macro_risk group computes market_breadth. "
            "A name is required to publish."
        )
    )


def _exit_if_derive_degraded(outcome: dict) -> None:
    """A degraded derive is a failed command; gaps in its input are only a note."""
    if outcome.get("note"):
        click.echo(outcome["note"], err=True)
    if outcome.get("status") == "degraded":
        if outcome.get("error_message"):
            click.echo(outcome["error_message"], err=True)
        raise SystemExit(1)


def _require_minute_input(cfg, dataset: str) -> None:
    """Either minute dataset will do; `_published_derive` can only demand all."""
    from cnequity.orchestrator.outcomes import InputUnavailableError
    from cnequity.query.parquet_scan import has_dataset

    if not any(has_dataset(cfg, name) for name in ("minute_bars", "minute_bars_5m")):
        raise InputUnavailableError(
            _(
                "{dataset}: the lake has no minute_bars or minute_bars_5m; enable [minute_bars] and backfill minute bars first"
            ).format(dataset=dataset)
        )


def _partial_inputs_message(dataset: str, inputs: dict) -> str | None:
    """Which inputs made a published derive partial, and the command that fills each."""
    partial = [name for name, row in inputs.items() if row.get("coverage_status") == "partial"]
    if not partial:
        return None
    return _(
        "{dataset} was published, but its inputs are incomplete: {inputs}. Fill them, then derive again."
    ).format(
        dataset=dataset,
        inputs=", ".join(f"{name} (`cne backfill {name}`)" for name in partial),
    )


@contextmanager
def _published_derive(cfg, dataset: str):
    """Publish a CLI derive as one gated revision; only its commit takes the lake lock."""
    from cnequity.orchestrator.outcomes import (
        InputUnavailableError,
        step_outcome,
    )
    from cnequity.query.parquet_scan import has_dataset
    from cnequity.steps.finalize import (
        _record_dataset_result,
        capture_derive_inputs,
        publish_derived_revision,
        scope_factor_inputs,
    )
    from cnequity.storage.derived_output import DerivedOutput
    from equitylake_core.runs import run_lock

    manifest = Manifest(cfg.manifest_path, config=cfg)
    run_id = manifest.start_run(f"derive:{dataset}", {"dataset": dataset})
    outcome = {"status": "success", "rows_written": 0, "error_message": None}
    try:
        with (
            run_lock(cfg.meta_root, run_id),
            DerivedOutput(cfg, dataset, run_id) as output,
        ):
            as_of = shanghai_today()
            inputs = capture_derive_inputs(cfg, dataset, trade_date=as_of)
            required = {
                "adj_factors": ("daily_bars",),
                "industry_index": ("daily_bars", "industry_members"),
                "market_breadth": ("daily_bars", "trading_calendar"),
                "futures_continuous": ("futures_bars",),
                "option_greeks": ("option_bars", "futures_bars"),
            }
            missing = [name for name in required.get(dataset, ()) if not has_dataset(cfg, name)]
            if missing:
                from cnequity.research.packs import next_command_for_dataset

                remedies = ", ".join(
                    f"`{next_command_for_dataset(name) or f'cne backfill {name}'}`"
                    for name in missing
                )
                raise InputUnavailableError(
                    f"{dataset}: missing input {', '.join(missing)}; build it first with {remedies}"
                )
            yield outcome, output
            records = outcome.pop("records", None)
            factor_result = outcome.pop("factor_result", None)
            if factor_result is not None:
                scope_factor_inputs(cfg, inputs, factor_result, as_of)
            revision = publish_derived_revision(
                cfg,
                dataset,
                run_id,
                as_of,
                output,
                input_revisions=inputs,
                records=records,
                coverage_status="partial"
                if outcome["status"] in {"warning", "degraded"}
                else "unknown",
            )
            if revision:
                if revision["coverage_status"] == "partial" and outcome["status"] == "success":
                    # Everything was derived; the gaps are the input's to fill.
                    outcome["note"] = _partial_inputs_message(dataset, inputs)
            if outcome["status"] in {"degraded", "warning"} and not outcome.get("error_message"):
                outcome["error_message"] = _("{dataset} derive finished {status}").format(
                    dataset=dataset, status=outcome["status"]
                )
            if revision:
                _record_dataset_result(
                    cfg,
                    run_id,
                    dataset,
                    "publish_revision",
                    "success",
                    criticality="research",
                    revision_id=revision["revision_id"],
                    rows_written=outcome["rows_written"],
                    coverage_status=revision["coverage_status"],
                    publication_status=revision["publication_status"],
                )
            _record_dataset_result(
                cfg,
                run_id,
                dataset,
                "derive",
                outcome["status"],
                criticality="research",
                revision_id=revision["revision_id"] if revision else None,
                rows_written=outcome["rows_written"],
                error_message=outcome.get("error_message"),
            )
            manifest.finish_run(
                run_id,
                outcome["status"],
                rows_written=outcome["rows_written"],
                error_message=outcome.get("error_message"),
            )
            row = manifest.get_run(run_id)
            outcome.update(
                {
                    key: row[key]
                    for key in (
                        "status",
                        "execution_status",
                        "coverage_status",
                        "publication_status",
                        "result_schema_version",
                    )
                }
            )
            from cnequity.orchestrator.recovery import fallback_options

            outcome.update(run_id=run_id, fallback=fallback_options(cfg, manifest, run_id))
    except Exception as exc:
        axes = step_outcome("failed", error=exc)
        fields = axes.to_dict()
        fields.pop("result_schema_version")
        manifest.record_dataset_result(
            run_id,
            dataset,
            "derive",
            "skipped" if axes.execution_status == "skipped" else "failed",
            criticality="research",
            error_code=type(exc).__name__,
            error_message=str(exc),
            **fields,
        )
        manifest.finish_run(run_id, "failed", error_message=str(exc))
        raise


@cli.command()
@click.argument("name", required=False, default=None)
@config_option
@click.option(
    "--full",
    is_flag=True,
    default=False,
    help=(
        N_(
            "Rewrite all partitions of adj_factors / industry_index / market_breadth / option_greeks / minute_bars_15m|30m|60m (default: incremental only)."
        )
    ),
)
@click.option(
    "--start",
    "start_str",
    default=None,
    help=(
        N_(
            "industry_index / market_breadth / trading_status / option_greeks / minute_bars_15m|30m|60m: derive only this date (YYYY-MM-DD) and later."
        )
    ),
)
@click.option(
    "--end",
    "end_str",
    default=None,
    help=(
        N_(
            "industry_index / market_breadth / trading_status / option_greeks / minute_bars_15m|30m|60m: derive only this date (YYYY-MM-DD) and earlier."
        )
    ),
)
@click.option(
    "--apply",
    "apply_changes",
    is_flag=True,
    help=(
        N_(
            "adj_factor_source: write per-security source overrides and recompute factors for those securities (default: report only)."
        )
    ),
)
def derive(
    name: str | None,
    config_path: str,
    full: bool,
    start_str: str | None,
    end_str: str | None,
    apply_changes: bool,
):
    """Derive computed datasets.

    \b
    Without a name, lists the targets and writes nothing. A name is required to publish.
    `adj_factors` and `industry_index` are already steps in the daily update (`derive_adj_factors`,
    `derive_industry_index`); the suspension derivation for `trading_status` runs automatically after init
    and after `cne backfill daily_bars`, and `cne backfill corporate_actions` also recomputes factors for the affected securities.
    So running them here is a repair or covers an earlier window, not part of a normal day.
    `market_breadth` is computed by the weekly `macro_risk` group, which checks only the last 45 days for changed inputs. Here every stored day is checked:
    without options, days not computed yet or whose bars, status or factors changed since are recomputed; `--full` or a window recomputes all of them.
    `adj_factor_source` arbitrates conflicts between factors and corporate actions with Baostock; securities
    where Sina is shown wrong and Baostock agrees with the other events switch their whole factor to Baostock with `--apply`.
    `futures_continuous` and `option_greeks` update daily in the `derivatives` group.
    `futures_continuous` is recomputed in full every time; `option_greeks` detects changes in quotes, contracts, rates and model dependencies.
    After a derivatives backfill, contracts and derived data update automatically; `--full` recomputes everything explicitly.
    `minute_bars_15m`, `minute_bars_30m` and `minute_bars_60m` are first built here and then maintained by the intraday schedule:
    a stock's day uses 1m when it has 1m, otherwise 5m. Without a window, only sessions not yet computed, or whose minute inputs changed, are recomputed.

    """
    if not name:
        _list_derive_targets()
        return
    # Derive targets are lower case in the registry, and command names are
    # already case-insensitive; a target typed in caps should resolve the same.
    name = name.lower()
    cfg = _cfg(config_path)
    attach_log_file(cfg, "derive")
    start = parse_date_option(start_str, "--start")
    end = parse_date_option(end_str, "--end")
    if start and end and start > end:
        raise click.ClickException(_("--start must be on or before --end"))
    if name == "adj_factors":
        with _published_derive(cfg, name) as (outcome, output):
            result = compute_adj_factors(cfg, full=full, output=output)
            outcome["factor_result"] = result
            outcome["rows_written"] = result.rows
            if result.failed:
                outcome["status"] = "degraded"
                shown = ", ".join(result.failed[:8])
                extra = "" if len(result.failed) <= 8 else f" (+{len(result.failed) - 8})"
                outcome["error_message"] = (
                    f"{len(result.failed)} symbol×type fetches failed "
                    f"({result.fail_ratio:.1%}): {shown}{extra}"
                )
        click.echo(_("Derived {name}: {rows} rows").format(name=name, rows=result.rows))
        if result.failed:
            emit_json(outcome, indent=2, default=str, ensure_ascii=False)
        _exit_if_derive_degraded(outcome)
    elif name == "adj_factor_source":
        from cnequity.derive.factor_arbitration import arbitrate_factor_sources
        from cnequity.storage.repairs.adj_factors import repair_adj_factors

        report = arbitrate_factor_sources(cfg)
        if apply_changes:
            repair_result = repair_adj_factors(cfg, apply=True)
            report["repair"] = repair_result
            report["applied"] = repair_result["applied"]
            report["rows_rewritten"] = repair_result["rows"]
        else:
            report["applied"] = False
        report.pop("switch_detail", None)
        emit_json(report, indent=2, default=str, ensure_ascii=False)
    elif name == "industry_index":
        from cnequity.derive.industry_index import derive_industry_index

        with _published_derive(cfg, name) as (outcome, output):
            summary = derive_industry_index(cfg, start=start, end=end, full=full, output=output)
            outcome["rows_written"] = summary.get("rows", 0)
        emit_json(summary, indent=2, default=str)
        _exit_if_derive_degraded(outcome)
    elif name == "market_breadth":
        from cnequity.derive.market_breadth import derive_market_breadth

        with _published_derive(cfg, name) as (outcome, output):
            summary = derive_market_breadth(cfg, start=start, end=end, full=full, output=output)
            outcome["records"] = summary.pop("records", None)
            outcome["rows_written"] = summary["rows"]
            if without := summary.get("days_without_result"):
                outcome["status"] = "degraded"
                outcome["error_message"] = _(
                    "market_breadth: {count} stored day(s) can no longer be computed from the lake's bars and were kept as they were; first {day}"
                ).format(count=len(without), day=without[0])
        emit_json(summary, indent=2, default=str)
        _exit_if_derive_degraded(outcome)
    elif name == "futures_continuous":
        if start or end:
            raise click.ClickException(
                _(
                    "futures_continuous must be recomputed in full and does not support --start / --end"
                )
            )
        from cnequity.derive.futures_continuous import derive_futures_continuous

        with _published_derive(cfg, name) as (outcome, output):
            summary = derive_futures_continuous(cfg, output=output)
            outcome["rows_written"] = summary.get("rows", 0)
        emit_json(summary, indent=2, default=str)
        _exit_if_derive_degraded(outcome)
    elif name == "option_greeks":
        from cnequity.derive.option_greeks import derive_option_greeks

        with _published_derive(cfg, name) as (outcome, output):
            summary = derive_option_greeks(cfg, start=start, end=end, full=full, output=output)
            outcome["rows_written"] = summary.get("rows", 0)
        emit_json(summary, indent=2, default=str)
        _exit_if_derive_degraded(outcome)
    elif name in RESAMPLED_MINUTE_DATASETS:
        from cnequity.derive.minute_resample import derive_minute_resample, resample_has_gaps
        from equitylake_core.runs import run_lock

        with (
            run_lock(cfg.meta_root, f"derive-{name}", blocking=True),
            _published_derive(cfg, name) as (outcome, output),
        ):
            _require_minute_input(cfg, name)
            summary = derive_minute_resample(
                cfg, name, start=start, end=end, full=full, output=output
            )
            outcome["rows_written"] = summary.get("rows", 0)
            # Halts are expected gaps; a gap in a traded day, or input the
            # resampler rejects, is a data problem.
            if resample_has_gaps(summary):
                outcome["status"] = "degraded"
                outcome["error_message"] = _(
                    "{dataset}: resample left incomplete or invalid sessions"
                ).format(dataset=name)
        emit_json(summary, indent=2, default=str, ensure_ascii=False)
        _exit_if_derive_degraded(outcome)
    elif name == "trading_status":
        summary = _derive_trading_status(cfg, start=start, end=end)
        emit_json(summary, indent=2, default=str)
        status = str(summary.get("status", "failed"))
        exit_code = _result_exit_code(summary) if status == "degraded" else 0
        exit_code = exit_code or _run_status_exit_code(status, summary.get("reason_code"))
        if exit_code:
            raise SystemExit(exit_code)
    elif name in ("industry_taxonomy", "industry_crosswalk"):
        raise click.ClickException(
            _(
                '{name} is a SQL view now; read it with: cne query --sql "SELECT * FROM {name}"'
            ).format(name=name)
        )
    else:
        raise click.ClickException(_("Unknown derive target: {name}").format(name=name))


@run.command("clean")
@config_option
@click.option(
    "--dry-run",
    is_flag=True,
    help=N_("Print the preview and do not ask to delete."),
)
@click.option(
    "--orphan-retention-days",
    default=7,
    show_default=True,
    help=N_("Preview orphan staging, and offer lock files, older than this many days."),
)
@click.option(
    "--snapshot-retention-days",
    default=DEFAULT_SNAPSHOT_RETENTION_DAYS,
    show_default=True,
    help=(
        N_(
            "Offer meta/source_snapshots run_id directories older than this many days whose every reading a newer run repeats (the latest one per dataset / source is always kept)."
        )
    ),
)
@click.option(
    "--force",
    is_flag=True,
    help=N_(
        "Also list unfinished or uncompacted staging in the preview; it is never offered for deletion."
    ),
)
@click.option(
    "--keep-revision-generations",
    type=click.IntRange(min=0),
    help=(
        N_(
            "Keep this many recent generations in addition to the current version and holds. Defaults to [storage.retention].keep_generations. 0 skips version handling."
        )
    ),
)
@click.option(
    "--log-retention-days",
    type=click.IntRange(min=0),
    help=N_(
        "Offer `logs/cne-*.log` older than this many days. Defaults to [logging].retention_days. 0 skips."
    ),
)
@click.option(
    "--reconcile-runs",
    is_flag=True,
    help=N_("Before cleanup, mark runs stuck in 'running' (crashed worker) as failed."),
)
@click.option(
    "--reconcile-after-seconds",
    default=None,
    type=float,
    help=(
        N_(
            "Apply the reconciliation above only to runs silent for more than this many seconds (defaults to [orchestrator].batch_stale_seconds)."
        )
    ),
)
def clean(
    config_path: str,
    dry_run: bool,
    orphan_retention_days: int,
    snapshot_retention_days: int,
    keep_revision_generations: int | None,
    log_retention_days: int | None,
    force: bool,
    reconcile_runs: bool,
    reconcile_after_seconds: float | None,
):
    """Preview expired data, then ask before deleting each kind of it.

    \b
    A terminal and a scheduler see the same preview. Only an interactive terminal is asked,
    and the default answer is no. Historical catalog snapshots, staging, run logs, source
    snapshots and stale run locks are separate questions. --dry-run never asks, so scheduled
    runs stay preview-only.
    Staging that is running, locked, unfinished, uncompacted, orphaned or held is never
    deleted, even when the answer is yes. The newest source snapshot per dataset and source,
    held items and current versions are kept.
    Backfill and the daily run never delete staging or the version currently in use.

    """
    if dry_run and reconcile_runs:
        raise click.UsageError(
            _(
                "--dry-run cannot be combined with --reconcile-runs: reconciling changes run state. Drop --reconcile-runs to see the cleanup preview."
            )
        )
    # Everything below previews. A person at a terminal may confirm deletion
    # afterwards, one kind at a time; a scheduler has no terminal and is not asked.
    cfg = _cfg(config_path)
    attach_log_file(cfg, "run-clean")
    log_days = (
        logging_settings(cfg).retention_days if log_retention_days is None else log_retention_days
    )
    keep = revision_keep(cfg, keep_revision_generations)
    catalog_ret = catalog_retention(cfg, apply=False, keep=keep) if keep > 0 else None
    catalog_snapshots = int(catalog_ret["snapshots_expired"]) if catalog_ret else 0
    reconciled: dict[str, int] | None = None
    if reconcile_runs:
        manifest = Manifest(cfg.manifest_path)
        stale_after = (
            float(reconcile_after_seconds)
            if reconcile_after_seconds is not None
            else cfg.batch_stale_seconds
        )
        reconciled = manifest.reconcile_orphaned_runs(
            stale_after_seconds=stale_after,
            locks_root=cfg.meta_root,
        )
    result = preview_staging_cleanup(cfg, orphan_retention_days=orphan_retention_days, force=force)
    snaps = clean_source_snapshots(
        cfg.meta_root, retention_days=snapshot_retention_days, dry_run=True
    )
    logs = clean_run_logs(cfg.data_root, retention_days=log_days, dry_run=True)
    stale_locks = clean_stale_lock_files(
        cfg.meta_root, retention_days=orphan_retention_days, dry_run=True
    )
    selection = _Selection(
        keep_revision_generations=keep,
        staging_run_ids=list(result.candidate_run_ids),
        log_retention_days=log_days,
        logs=len(logs.removed),
        snapshot_retention_days=snapshot_retention_days,
        snapshot_run_dirs=len(snaps.removed_run_dirs),
        lock_retention_days=orphan_retention_days,
        stale_locks=stale_locks,
        catalog_snapshots=catalog_snapshots,
    )
    will_ask = not dry_run and _stdin_is_tty() and selection.any()
    payload = {
        "dry_run": True,
        "confirmation_required": "interactive" if will_ask else "none",
        "reconciled": reconciled,
        "removed_run_ids": [],
        "candidate_run_ids": result.candidate_run_ids,
        "orphan_run_ids": result.orphan_run_ids,
        "force_removed_run_ids": [],
        "force_candidate_run_ids": result.force_candidate_run_ids,
        "skipped_run_ids": result.skipped_run_ids,
        "skipped_reasons": result.skipped_reasons,
        "staging_inventory": result.inventory,
        "staging_run_count": len(result.inventory),
        "bytes_freed": 0,
        "logical_bytes_selected": (result.bytes_selected + snaps.bytes_freed + logs.bytes_freed),
        "source_snapshots": {
            "removed_run_dirs": [],
            "candidate_run_dirs": snaps.removed_run_dirs,
            "kept_run_dirs": snaps.kept_run_dirs,
            "bytes_freed": 0,
            "logical_bytes_selected": snaps.bytes_freed,
        },
        "run_logs": {
            "removed": 0,
            "candidates": len(logs.removed),
            "kept": logs.kept,
            "bytes_freed": 0,
            "logical_bytes_selected": logs.bytes_freed,
        },
        "stale_run_locks": {"removed": 0, "candidates": stale_locks},
        "catalog_retention": catalog_ret,
    }
    emit_json(payload, indent=2)
    if will_ask:
        _delete_preview_selection(cfg, selection)


@dataclass(frozen=True)
class _Selection:
    """How much of each kind the preview offered, and the retention it used."""

    keep_revision_generations: int
    staging_run_ids: list[str]
    log_retention_days: int
    logs: int
    snapshot_retention_days: int
    snapshot_run_dirs: int
    lock_retention_days: int
    stale_locks: int
    catalog_snapshots: int = 0

    def any(self) -> bool:
        return bool(
            self.catalog_snapshots
            or self.staging_run_ids
            or self.logs
            or self.snapshot_run_dirs
            or self.stale_locks
        )


def _stdin_is_tty() -> bool:
    return sys.stdin.isatty()


def _confirm(text: str) -> bool:
    try:
        return click.confirm(text, default=False, err=True)
    except click.Abort:
        return False


def _staging_in_use_reason(cfg, run_id: str, holds: set[str]) -> str | None:
    """Why this staging run is still part of the live lake, or None if it is redundant."""
    from cnequity.orchestrator.manifest import Manifest
    from cnequity.storage.staging_cleanup import run_ready_for_staging_cleanup
    from equitylake_core.lock import is_locked

    if f"staging/{run_id}" in holds:
        return "hold"
    if is_locked(cfg.meta_root / "locks" / f"{run_id}.lock"):
        return "active_run_lock"
    manifest = Manifest(cfg.manifest_path)
    run = manifest.get_run(run_id)
    if run is None:
        return "orphan"
    if run["status"] == "running":
        return "running"
    if not run_ready_for_staging_cleanup(manifest, run_id):
        return "unfinished_or_not_compacted"
    return None


def _delete_preview_selection(cfg, selection: _Selection) -> None:
    """Ask once per kind, then delete only what the person accepted.

    The preview is already on stdout. Questions go to stderr and default to no;
    declining one deletes nothing of that kind. Each deletion re-applies the
    same rule as its preview, so anything that became in use or held since is
    still left alone. Staging that is in use stays even when the answer is yes.
    """
    from cnequity.storage.lifecycle.resources import resource_holds

    deleted: dict = {}
    with resource_holds(cfg.meta_root, dry_run=True) as holds:
        idle = []
        for run_id in selection.staging_run_ids:
            reason = _staging_in_use_reason(cfg, run_id, holds)
            if reason is None:
                idle.append(run_id)
                continue
            click.echo(
                _(
                    "Left staging run {run_id} in place because it is still in use ({reason})."
                ).format(run_id=run_id, reason=reason),
                err=True,
            )
    if selection.catalog_snapshots and selection.keep_revision_generations > 0:
        agreed = _confirm(
            _(
                "Expire {snapshots} historical catalog snapshots from this preview? "
                "Current data, retained revisions, and held revisions stay."
            ).format(snapshots=selection.catalog_snapshots)
        )
        if agreed:
            outcome = catalog_retention(cfg, apply=True, keep=selection.keep_revision_generations)
            if outcome is not None:
                deleted["catalog_retention"] = outcome
    if idle:
        agreed = _confirm(
            _(
                "Delete {staging} compacted staging runs that are not in use? Running, locked, "
                "unfinished, uncompacted, orphaned and held staging stays."
            ).format(staging=len(idle))
        )
        if agreed:
            from cnequity.storage.lifecycle.staging import StagingRetirement

            retirement = StagingRetirement(cfg)
            plan = retirement.plan(
                phase="purge",
                selected_ids=[f"staging/{run_id}" for run_id in idle],
                require_registry=False,
            )
            journal = retirement.apply(plan["plan_id"], maintenance=True)
            deleted["staging"] = {
                "removed_run_ids": idle,
                "logical_bytes_deleted": journal.get("logical_bytes_deleted", 0),
            }
    if selection.logs and _confirm(
        _(
            "Delete {count} run logs older than {days} days? Held logs and files that are not "
            "cne-*.log stay."
        ).format(count=selection.logs, days=selection.log_retention_days)
    ):
        logs = clean_run_logs(cfg.data_root, retention_days=selection.log_retention_days)
        deleted["run_logs"] = {"removed": len(logs.removed), "bytes_freed": logs.bytes_freed}
    if selection.snapshot_run_dirs and _confirm(
        _(
            "Delete {count} source snapshot runs older than {days} days that newer runs repeat? "
            "The newest run per dataset and source, held runs, and runs with a reading no "
            "newer run repeats stay."
        ).format(count=selection.snapshot_run_dirs, days=selection.snapshot_retention_days)
    ):
        snaps = clean_source_snapshots(
            cfg.meta_root, retention_days=selection.snapshot_retention_days
        )
        deleted["source_snapshots"] = {
            "removed_run_dirs": snaps.removed_run_dirs,
            "bytes_freed": snaps.bytes_freed,
        }
    if selection.stale_locks and _confirm(
        _("Delete {count} lock files older than {days} days that no process holds?").format(
            count=selection.stale_locks, days=selection.lock_retention_days
        )
    ):
        deleted["stale_run_locks"] = {
            "removed": clean_stale_lock_files(
                cfg.meta_root, retention_days=selection.lock_retention_days
            )
        }
    if deleted:
        emit_json({"deleted": True, **deleted}, indent=2)


@cli.group()
def stats():
    """Lake metrics under meta/stats (row counts, bytes, source mix)."""


def _stats_rebuild_if_stale(cfg, *, as_json: bool) -> None:
    """The former `cne stats refresh`: rebuild only when the lake has moved on."""
    from cnequity.storage.stats import refresh_stats_if_stale, stats_freshness

    freshness = stats_freshness(cfg)
    result = refresh_stats_if_stale(cfg)
    if result is None:
        reason = (
            "stale, but another rebuild holds the lock — nothing to do"
            if freshness.stale
            else f"current as of run {freshness.latest_run_id} — nothing to do"
        )
        click.echo(json.dumps({"rebuilt": False, "reason": reason}) if as_json else reason)
        return
    if as_json:
        emit_json({"rebuilt": True, **result.as_dict()}, indent=2, default=str)
        return
    click.echo(
        _(
            "Recomputed ({value}): {value2} datasets, {rows:,} rows in {elapsed_seconds:.1f}s"
        ).format(
            value=freshness.reason or "stale",
            value2=len(result.datasets),
            rows=result.rows,
            elapsed_seconds=result.elapsed_seconds,
        )
    )


@stats.command("rebuild")
@config_option
@click.option(
    "--dataset",
    "dataset_names",
    multiple=True,
    help=N_("Recompute only these datasets (repeatable). Rows for other datasets stay unchanged."),
)
@click.option(
    "--if-stale",
    is_flag=True,
    help=N_(
        "Do nothing unless collection has run since the stats were built. Safe to put on a timer."
    ),
)
@click.option("--json", "as_json", is_flag=True, help=N_("Print the result as JSON."))
def stats_rebuild(config_path: str, dataset_names: tuple[str, ...], if_stale: bool, as_json: bool):
    """Recompute partition_stats / provenance_stats from the published datasets.

    \b
    Recomputes unconditionally by default. For a timer use `--if-stale`: it returns at once when nothing changed,
    and steps aside rather than queueing when a concurrent recompute holds the lock;
    a dashboard request stuck behind a full scan is worse than numbers one run behind.

    \b
    Staleness is judged by run id, not by the clock. Only ingestion changes this lake,
    so stats built after the last run are current, however old they look.

    """
    # Registry names are lower case; `--dataset` should not care about case.
    dataset_names = tuple(n.lower() for n in dataset_names)
    from cnequity.storage.stats import rebuild_stats

    cfg = _cfg(config_path)
    attach_log_file(cfg, "stats-rebuild")

    if if_stale:
        if dataset_names:
            raise click.UsageError(
                _("--if-stale recomputes the whole lake; drop --dataset, or drop --if-stale")
            )
        _stats_rebuild_if_stale(cfg, as_json=as_json)
        return

    try:
        result = rebuild_stats(cfg, datasets=list(dataset_names) or None)
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc

    if as_json:
        emit_json(result.as_dict(), indent=2, default=str)
        return
    click.echo(
        _(
            "{value} datasets, {partitions} partitions, {rows:,} rows, {files} files, {value2:.1f}MB in {elapsed_seconds:.1f}s"
        ).format(
            value=len(result.datasets),
            partitions=result.partitions,
            rows=result.rows,
            files=result.files,
            value2=result.bytes / 1e6,
            elapsed_seconds=result.elapsed_seconds,
        )
    )
    if result.empty:
        # A first lake holds a few of the registered datasets; the other fifty
        # names are noise, and `cne status --datasets` already lists them.
        click.echo(
            _(
                "{value} registered datasets have no parquet yet (see `cne status --datasets`)"
            ).format(value=len(result.empty))
        )


def _scan_curated_datasets(cfg) -> list[dict]:
    """Count each dataset's published Parquet on the spot — the former `cne catalog`.

    Every call reads every dataset's file footers, which is why `cne stats rebuild` exists.
    It stays as the answer for a lake that has never built its stats tables:
    "what is in here" should not require a build step first. The files are the
    published revision's (the catalog's on a lake that reads only its catalog).
    """
    from cnequity.query.parquet_scan import dataset_files

    entries = []
    for name in sorted(DATASETS):
        files = dataset_files(cfg, name)
        if not files:
            continue
        # lazy count(*) resolves from parquet metadata without decoding data
        # pages — cheap even on a 10-year lake.
        rows = int(scan_parquet_files(files).select(pl.len()).collect().item())
        entries.append({"dataset": name, "files": len(files), "rows": rows})
    return entries


@stats.command("show")
@config_option
@click.option("--dataset", default=None, help=N_("Per-partition detail for one dataset."))
@click.option("--by-source", is_flag=True, help=N_("Group by source / data_version instead."))
@click.option("--json", "as_json", is_flag=True, help=N_("Output machine-readable JSON."))
def stats_show(config_path: str, dataset: str | None, by_source: bool, as_json: bool):
    """Summarize the stats tables; recompute them first when they are stale.

    \b
    When the stats lag the latest ingestion, they are recomputed by the rules of `cne stats rebuild --if-stale` before showing;
    stats that `--dataset` / `--by-source` need but that do not exist yet are generated first as well.
    Otherwise a lake that never built stats falls back to counting published Parquet on the spot: thinner
    (no byte totals, no source mix, no per-partition detail) but able to answer
    "what is in this lake" without building anything first. That fallback is the former `cne catalog`, and `--json` is its output.

    """
    dataset = dataset.lower() if dataset else None
    from cnequity.storage.stats import (
        load_partition_stats,
        load_provenance_stats,
        load_summary,
        refresh_stats_if_stale,
        stats_freshness,
    )

    cfg = _cfg(config_path)
    summary = load_summary(cfg)
    # Refresh instead of telling the reader to: a stale table, or a missing one
    # a detail view needs. A lake with no tables and a plain view keeps the
    # cheap scan below, whose --json shape scripts already read.
    if (summary is not None and stats_freshness(cfg).stale) or (
        summary is None and (dataset or by_source)
    ):
        click.echo(
            (
                _("Stats are stale; recomputing (time depends on the lake's size)…")
                if summary is not None
                else _("Stats not generated yet; computing (time depends on the lake's size)…")
            ),
            err=True,
        )
        refresh_stats_if_stale(cfg)
        summary = load_summary(cfg)
    if summary is None:
        if dataset or by_source:
            raise click.ClickException(
                _(
                    "Another stats recompute is in progress, and the stats `--dataset` / `--by-source` need do not exist yet; try again shortly"
                )
            )
        entries = _scan_curated_datasets(cfg)
        if as_json:
            emit_json(entries, indent=2)
            return
        click.echo(
            _(
                "No stats tables: scanned the published files directly; adding --dataset or --by-source generates the stats automatically"
            )
        )
        click.echo(
            pl.DataFrame(
                entries, schema={"dataset": pl.String, "files": pl.Int64, "rows": pl.Int64}
            )
        )
        return
    freshness = stats_freshness(cfg)

    df = load_provenance_stats(cfg) if by_source else load_partition_stats(cfg)
    if dataset:
        df = df.filter(pl.col("dataset") == dataset)
        if df.is_empty():
            raise click.ClickException(
                _("Dataset {dataset!r} has no stats rows").format(dataset=dataset)
            )
    elif by_source:
        df = df.group_by(["dataset", "source", "data_version"]).agg(
            pl.col("row_count").sum(),
            pl.col("fetched_at_min").min(),
            pl.col("fetched_at_max").max(),
        )
    else:
        df = df.group_by("dataset").agg(
            pl.len().alias("partitions"),
            pl.col("row_count").sum(),
            pl.col("file_count").sum().alias("files"),
            pl.col("bytes").sum(),
            pl.col("period_start").min(),
            pl.col("period_end").max(),
        )

    # Still stale only when another rebuild held the lock just now.
    stale_note = (
        f"  STALE — {freshness.reason}; another rebuild is in progress" if freshness.stale else ""
    )
    click.echo(
        _("Generated: {value}  run: {value2}{stale_note}").format(
            value=summary.get("generated_at"),
            value2=summary.get("latest_run_id"),
            stale_note=stale_note,
        )
    )
    if as_json:
        emit_json(df.sort(df.columns[:2]).to_dicts(), indent=2, default=str)
        return
    with pl.Config(tbl_rows=-1, tbl_cols=-1, fmt_str_lengths=32):
        click.echo(df.sort(df.columns[:2]))
