"""Is the lake usable: one verdict that ``cne status --gate``, ``cne check``,
the console and MCP all render.

Freshness against the last trading day, the cross-section at the tip (every
active security has a row, a suspension or an owed key), derivative sessions
and option greeks, and whether init has finished. The verdict separates "proven
bad" (1: a repair) from "cannot be proven" (2: a setup problem) so a caller can
act on each; see :func:`_scope_exit_code`.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl

from cnequity.domain.market_profile import BSE_FIRST_SESSION
from cnequity.orchestrator.manifest import Manifest
from cnequity.quality.gate import is_core
from cnequity.query.parquet_scan import scan_dataset

logger = logging.getLogger(__name__)


def _gate_groups(raw: str | None) -> set[str] | None:
    """Schedule groups the caller actually runs, or None for "gate on all"."""
    if raw is None:
        return None
    names = {part for part in raw.replace(",", " ").split() if part}
    return names or None


def stale_datasets_by_group(cfg, datasets: list[str]) -> dict[str, list[str]]:
    """Map stale dataset names to the schedule group that would fetch them.

    Datasets owned by no group land under ``(unscheduled)``: nothing routine
    fetches them, which is a different problem from a group that failed.
    """
    from cnequity.domain.datasets import DATASETS

    owner: dict[str, str] = {}
    for scope in ("schedule_groups", "events_groups"):
        for name, group in (getattr(cfg, scope, {}) or {}).items():
            for step in group.steps:
                dataset = step.removeprefix("derive_")
                owner.setdefault(dataset if dataset in DATASETS else step, name)
    out: dict[str, list[str]] = {}
    for dataset in datasets:
        out.setdefault(owner.get(dataset, "(unscheduled)"), []).append(dataset)
    return out


#: Datasets whose expected tip key set is "every instrument active that
#: session", and which can therefore be proved against `instruments` alone.
#:
#: Deliberately short. `index_bars` is keyed by an index universe and
#: `financial_statement_items` by report period, so holding either to the
#: instrument list would invent a gap rather than find one — a cross-section
#: proof is only worth having while the expectation it checks is real.
INSTRUMENT_SCOPED_DATASETS = ("daily_bars", "trading_status")


def _gates_on_dataset(
    cfg, dataset: str, wanted_groups: set[str] | None, *, core_only: bool = False
) -> bool:
    """Whether a failure in *dataset* should fail this host's gate.

    With *core_only*, only a core dataset (``DatasetSpec.support``) can.

    ``--groups`` names the schedule groups this machine actually runs. A
    dataset nothing schedules still gates: "I cannot tell who fetches this" is
    not the same claim as "another host fetches it". A dataset the config took
    out of its groups on purpose (``steps_remove``, ``enabled = false``) is the
    one exception: the operator has said this host does not fetch it.
    """
    if core_only and not is_core(dataset):
        return False
    if wanted_groups is None:
        return True
    by_group = stale_datasets_by_group(cfg, [dataset])
    owners = {group for group, names in by_group.items() if dataset in names}
    from cnequity.domain.datasets import removed_from_schedule

    if removed_from_schedule(cfg, dataset):
        return False
    if not owners:
        return True
    return any(group in wanted_groups or group == "(unscheduled)" for group in owners)


def _scope_exit_code(
    incomplete_init: bool, *, scope_incomplete: bool, scope_unverified: bool
) -> int:
    """Exit code for the coverage gates: 1 proven bad, 2 unprovable, 0 fine.

    Separated because they call for different actions. "5,207 securities have
    no bar" is a repair; "instruments is missing, so I cannot check" is a
    setup problem, and a caller that treats both as a red light learns to
    ignore both. 2 is already this command's spelling for degraded.
    """
    if incomplete_init or scope_incomplete:
        return 1
    return 2 if scope_unverified else 0


def _owed_symbols_on(cfg, dataset: str, day: date) -> set[str]:
    """Symbols the coverage planner already owes for *day*: a fetch left them, a retry asks."""
    from cnequity.quality.planned_coverage import gap_keys

    try:
        keys = gap_keys(cfg, dataset, day)
    except Exception:  # noqa: BLE001 — a planner that cannot plan owes nothing here
        return set()
    return {symbol for symbol, owed_on in keys if owed_on == day}


def _proven_absent_on(
    cfg, dataset: str, day: date, *, undated: set[str] | frozenset[str] = frozenset()
) -> set[str]:
    """Symbols the source answered empty for *day*: daily_bars cells on the coverage ledger.

    The ingest side records these answers and the planner stops owing them;
    the proof has to honour the same answers or the two contradict each other.

    For ``trading_status`` only a code in *undated* (no listing date) that has
    never printed a traded bar counts: it cannot be suspended, only not yet
    listed, so it has no status to publish either. 001381.SZ read as a missing
    active stock on 2026-10-26, three days after its IPO allotment.
    """
    from cnequity.quality.planned_coverage import answered_entities_on
    from cnequity.steps.common import load_bar_universe

    try:
        answered = answered_entities_on(cfg, "daily_bars", day)
    except Exception:  # noqa: BLE001 — an unreadable ledger proves nothing
        return set()
    if dataset == "daily_bars":
        return answered
    candidates = answered & set(undated)
    if not candidates:
        return set()
    try:
        traded = load_bar_universe(cfg)
    except Exception:  # noqa: BLE001 — without the universe nothing is proven
        return set()
    return candidates - traded if traded is not None else set()


def _tip_scope(cfg, catalog: pl.DataFrame, dataset: str = "daily_bars") -> dict | None:
    """Cheap cross-section proof for a date-fresh daily-bars watermark.

    Freshness is one-dimensional: a one-symbol repair can advance a date just
    as a market-wide sweep can.  For a real lake, compare the tip partition to
    the instruments active that day. A bar proves an observed symbol; an
    explicit non-trading status proves why an active symbol has no bar.
    """
    if getattr(cfg, "lake_profile", None) in {"demo", "sample"}:
        return None
    rows = catalog.filter(pl.col("dataset") == dataset)
    if rows.is_empty() or not bool(rows["has_data"][0]):
        return None

    from cnequity.domain.symbols import filter_ingest_universe
    from cnequity.query.parquet_scan import has_dataset
    from cnequity.storage.instrument_catalog import (
        load_curated_instruments,
        load_curated_trading_status,
    )

    if not has_dataset(cfg, dataset):
        # Test doubles and legacy catalog adapters can report rows without a
        # physical lake. They have no scope evidence to inspect here.
        return None
    raw_day = rows["watermark"][0] if bool(rows["watermarked"][0]) else None
    raw_day = raw_day or rows["coverage_end"][0]
    if raw_day is None:
        return {
            "dataset": dataset,
            "state": "unverified",
            "message": f"{dataset} has data but no watermark/coverage_end usable for the cross-section check",
        }
    tip = raw_day.date() if hasattr(raw_day, "date") and not isinstance(raw_day, date) else raw_day

    try:
        instruments = load_curated_instruments(cfg)
        if instruments is None or "symbol" not in instruments.columns:
            return {
                "dataset": dataset,
                "state": "unverified",
                "date": tip,
                "message": f"{dataset} has data but instruments is missing, so the whole-market symbol scope cannot be proven",
            }
        instrument_count = instruments["symbol"].drop_nulls().n_unique()
        instrument_receipt = Manifest(cfg.manifest_path).latest_successful_batch("instruments")
        receipt_count = (
            int(instrument_receipt["rows_written"] or 0) if instrument_receipt is not None else 0
        )
        if receipt_count and instrument_count < receipt_count:
            return {
                "dataset": dataset,
                "state": "unverified",
                "date": tip,
                "message": (
                    f"The current instruments has only {instrument_count} symbols, fewer than the {receipt_count} the latest successful batch wrote; the security table may be truncated"
                ),
            }
        expected_rows = instruments
        if "list_date" in expected_rows.columns:
            expected_rows = expected_rows.filter(
                pl.col("list_date").is_null() | (pl.col("list_date") <= tip)
            )
        if "delist_date" in expected_rows.columns:
            expected_rows = expected_rows.filter(
                pl.col("delist_date").is_null() | (pl.col("delist_date") >= tip)
            )
        expected = set(
            filter_ingest_universe(
                expected_rows["symbol"].drop_nulls().to_list(),
                cfg.ingest_universe,
            )
        )
        if not expected:
            return {
                "dataset": dataset,
                "state": "unverified",
                "date": tip,
                "message": "instruments has no active symbols to check on that date",
            }
        exchanges = {symbol.rsplit(".", 1)[-1] for symbol in expected if "." in symbol}
        required_exchanges = {"SH", "SZ"}
        if cfg.ingest_universe in {"all_a", "all_instruments"} and tip >= BSE_FIRST_SESSION:
            required_exchanges.add("BJ")
        missing_exchanges = sorted(required_exchanges - exchanges)
        if missing_exchanges:
            return {
                "dataset": dataset,
                "state": "unverified",
                "date": tip,
                "message": (
                    f"instruments lacks markets the configured scope should have: {', '.join(missing_exchanges)}; a truncated security table cannot prove the daily cross-section complete"
                ),
            }

        bars = scan_dataset(cfg, dataset, partition_col="trade_date", start=tip, end=tip)
        observed = set(
            bars.filter(pl.col("trade_date") == tip)
            .select("symbol")
            .unique()
            .collect(engine="streaming")["symbol"]
            .to_list()
        )
        status = load_curated_trading_status(cfg, start=tip, end=tip)
        excused: set[str] = set()
        if status is not None and not status.is_empty():
            excused = set(status.filter(~pl.col("is_trading"))["symbol"].drop_nulls().to_list())
        undated = (
            set(
                expected_rows.filter(pl.col("list_date").is_null())["symbol"].drop_nulls().to_list()
            )
            if "list_date" in expected_rows.columns
            else set()
        )
        excused |= _proven_absent_on(cfg, dataset, tip, undated=undated)
        covered = expected & (observed | excused)
        ratio = len(covered) / len(expected)
        # Keys the ingest side already judged and tolerated are not news.
        # `daily_bars` carries an explicit unresolved-key budget — refusing a
        # checkpoint over 14 of 5,500 threw away two hours of `cne init` — and
        # every key it lets through is a gap the planner owes, reported below. Failing here for
        # those same keys would be the two halves of one system contradicting
        # each other, with the operator in between.
        owed = _owed_symbols_on(cfg, dataset, tip)
        missing = sorted(expected - covered)
        unexplained = sorted(set(missing) - owed)
        return {
            "dataset": dataset,
            # A proof, not a sample: a symbol counts as covered only with a bar,
            # explicit non-trading evidence, or a recorded debt. There is no
            # percentage tolerance, which in all-A could hide hundreds of names.
            "state": "complete" if not unexplained else "incomplete",
            "date": tip,
            "covered": len(covered),
            "expected": len(expected),
            "ratio": ratio,
            "missing": unexplained,
            "owed": len(set(missing) & owed),
        }
    except (OSError, ValueError, pl.exceptions.PolarsError) as exc:
        return {
            "dataset": dataset,
            "state": "unverified",
            "date": tip,
            "message": f"Failed to read cross-section evidence: {exc}",
        }


@dataclass(frozen=True)
class Readiness:
    """What the freshness and coverage gate found, and its exit code.

    ``datasets`` is ``list_datasets`` with a ``freshness`` label per row.
    ``scopes`` are the tip cross-section reports, each with ``gates``: whether
    a failure there fails this host's gate. ``stale`` lists the stale datasets
    the gate judges; with ``core_only`` the others are in ``stale_not_core``.
    """

    anchor: date
    datasets: pl.DataFrame
    scopes: list[dict] = field(default_factory=list)
    stale_greek_sessions: int = 0
    incomplete_init: dict | None = None
    outstanding: dict[str, int] = field(default_factory=dict)
    stale: list[str] = field(default_factory=list)
    stale_not_core: list[str] = field(default_factory=list)
    stale_by_group: dict[str, list[str]] = field(default_factory=dict)
    groups: frozenset[str] | None = None
    gating_stale: list[str] = field(default_factory=list)
    scope_incomplete: bool = False
    scope_unverified: bool = False

    @property
    def code(self) -> int:
        """0 usable; 1 proven failing; 2 cannot be proven."""
        if self.gating_stale:
            return 1
        return _scope_exit_code(
            self.incomplete_init is not None,
            scope_incomplete=self.scope_incomplete,
            scope_unverified=self.scope_unverified,
        )

    def summary(self) -> dict:
        """The verdict as JSON-ready values, for the console, MCP and ``--json``."""
        return {
            "code": self.code,
            "verdict": {0: "usable", 1: "failing", 2: "unproven"}[self.code],
            "last_trading_day": self.anchor.isoformat(),
            "stale": self.stale,
            "gating_stale": self.gating_stale,
            "stale_not_core": self.stale_not_core,
            "cross_sections": [
                {
                    key: report.get(key)
                    for key in ("dataset", "state", "date", "covered", "expected", "owed", "gates")
                }
                for report in self.scopes
            ],
            "stale_option_greek_sessions": self.stale_greek_sessions,
            "init_unfinished": (
                None
                if self.incomplete_init is None
                else {
                    "run_id": self.incomplete_init.get("run_id"),
                    "status": self.incomplete_init.get("status"),
                }
            ),
            "outstanding_keys": self.outstanding,
        }


def _as_dict(row) -> dict | None:
    """A manifest row (``sqlite3.Row`` or dict) as a plain dict."""
    return None if row is None else dict(row)


def outstanding_keys(cfg, datasets: list[str]) -> dict[str, int]:
    """Keys each dataset owes for a tolerated gap, as the coverage planner sees them.

    A tolerated gap is invisible in freshness: the watermark moved over the
    hole, so the dataset reads fresh while still owing keys.
    """
    from cnequity.orchestrator.run_window import current_anchor
    from cnequity.quality.planned_coverage import gap_keys

    # Synthetic rows are dated in 2024 and no source can answer for them: a
    # sample lake owes nothing, and `cne backfill` would only fail there.
    if getattr(cfg, "lake_profile", None) == "sample":
        return {}
    owed = {}
    # Through the last due session: before tonight's update runs, today's
    # whole market is not a gap.
    through = current_anchor(cfg)
    for dataset in datasets:
        try:
            keys = gap_keys(cfg, dataset, through)
        except Exception:  # noqa: BLE001 — a planner that cannot plan is not a gate failure
            continue
        if keys:
            owed[dataset] = len(keys)
    return dict(sorted(owed.items()))


def readiness(
    cfg,
    *,
    groups: set[str] | None = None,
    scope: bool = True,
    core_only: bool = True,
) -> Readiness:
    """Judge freshness and coverage once, for every caller.

    *groups* names the schedule groups this host runs (None: all); *scope*
    adds the tip cross-section, derivative and option greek checks;
    *core_only* (the default) lets only core datasets fail the gate.
    """
    from equitylake_core.catalog import pinned_snapshots

    with pinned_snapshots():
        stamps = _receipt_stamps(cfg)
        key = _readiness_key(cfg, groups=groups, scope=scope, core_only=core_only, stamps=stamps)
        cached = _cached_readiness(cfg, key)
        if cached is not None:
            return cached
        if core_only:
            full_key = _readiness_key(
                cfg, groups=groups, scope=scope, core_only=False, stamps=stamps
            )
            full = _cached_readiness(cfg, full_key)
            if full is not None:
                verdict = _core_only_verdict(cfg, full, groups=groups)
                _store_readiness(cfg, key, verdict)
                return verdict
        verdict = _readiness(cfg, groups=groups, scope=scope, core_only=core_only, stamps=stamps)
        _store_readiness(cfg, key, verdict)
        return verdict


_READINESS_VERSION = 4


def _core_only_verdict(cfg, verdict: Readiness, *, groups: set[str] | None) -> Readiness:
    """The same judgment, with only core datasets able to fail the gate."""
    from cnequity.quality.gate import is_core

    scopes = []
    scope_incomplete = scope_unverified = False
    for report in verdict.scopes:
        gated = {
            **report,
            "gates": _gates_on_dataset(cfg, report["dataset"], groups, core_only=True),
        }
        scopes.append(gated)
        if gated["gates"]:
            scope_incomplete |= gated["state"] == "incomplete" or bool(gated.get("owed_dates"))
            scope_unverified |= gated["state"] == "unverified"
    if verdict.stale_greek_sessions:
        scope_incomplete |= _gates_on_dataset(cfg, "option_greeks", groups, core_only=True)
    stale_all = verdict.datasets.filter(pl.col("freshness") == "stale")["dataset"].to_list()
    stale_not_core = sorted(name for name in stale_all if not is_core(name))
    stale = [name for name in stale_all if name not in stale_not_core]
    by_group = stale_datasets_by_group(cfg, stale)
    if groups is None:
        gating = sorted(stale)
    else:
        gating = sorted(
            name
            for group, names in by_group.items()
            if group in groups or group == "(unscheduled)"
            for name in names
        )
    return Readiness(
        anchor=verdict.anchor,
        datasets=verdict.datasets,
        scopes=scopes,
        stale_greek_sessions=verdict.stale_greek_sessions,
        incomplete_init=verdict.incomplete_init,
        outstanding=verdict.outstanding,
        stale=stale,
        stale_not_core=stale_not_core,
        stale_by_group=by_group,
        groups=verdict.groups,
        gating_stale=gating,
        scope_incomplete=scope_incomplete,
        scope_unverified=scope_unverified,
    )


def _receipt_stamp(root: Path) -> tuple:
    from cnequity.storage.derivative_evidence import receipt_stamp

    return receipt_stamp(root)


def _lake_ident(root: Path):
    """Catalog identity from the database files, without opening DuckLake."""

    def one(name: str) -> tuple[int, int, int]:
        try:
            info = (root / name).stat()
        except OSError:
            return (0, 0, 0)
        return (info.st_mtime_ns, info.st_size, info.st_ino)

    try:
        catalog = (root / "catalog.sqlite").stat()
    except OSError:
        return None
    return (catalog.st_mtime_ns, catalog.st_size, catalog.st_ino, one("catalog.sqlite-wal"))


def _receipt_stamps(cfg) -> tuple:
    derivatives = Path(cfg.meta_root) / "derivatives"
    return (
        _receipt_stamp(derivatives / "futures_bars"),
        _receipt_stamp(derivatives / "option_bars"),
        _receipt_stamp(derivatives / "greeks_dependencies"),
    )


def _readiness_key(cfg, *, groups, scope: bool, core_only: bool, stamps: tuple | None = None):
    from cnequity.domain.datasets import DATASETS, is_dataset_enabled
    from cnequity.orchestrator.run_window import current_anchor
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.catalog import CATALOG_FILE

    root = lake_root(cfg)
    if not (root / CATALOG_FILE).is_file():
        return None
    ident = _lake_ident(root)
    if ident is None:
        return None
    manifest = Path(cfg.manifest_path)
    try:
        manifest_stamp = (manifest.stat().st_mtime_ns, manifest.stat().st_size)
    except OSError:
        manifest_stamp = (0, 0)
    futures, options, greeks = _receipt_stamps(cfg) if stamps is None else stamps
    return (
        _READINESS_VERSION,
        ident,
        current_anchor(cfg),
        None if groups is None else tuple(sorted(groups)),
        scope,
        core_only,
        tuple((name, is_dataset_enabled(name, cfg)) for name in sorted(DATASETS)),
        manifest_stamp,
        futures,
        options,
        greeks,
    )


def _cached_readiness(cfg, key) -> Readiness | None:
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import snapshot_store

    if key is None:
        return None
    stored = snapshot_store.load_any(lake_root(cfg), "readiness")
    if snapshot_store.is_miss(stored) or not isinstance(stored, dict):
        return None
    if stored.get("version") == _READINESS_VERSION and isinstance(stored.get("items"), dict):
        found = stored["items"].get(key)
        return found if isinstance(found, Readiness) else None
    if stored.get("key") == key and isinstance(stored.get("verdict"), Readiness):
        return stored["verdict"]
    return None


def _store_readiness(cfg, key, verdict: Readiness) -> None:
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import snapshot_store

    if key is None:
        return
    root = lake_root(cfg)
    stored = snapshot_store.load_any(root, "readiness")
    items = {}
    if (
        not snapshot_store.is_miss(stored)
        and isinstance(stored, dict)
        and stored.get("version") == _READINESS_VERSION
        and isinstance(stored.get("items"), dict)
    ):
        items = dict(stored["items"])
    if len(items) > 16:
        items = {}
    items[key] = verdict
    snapshot_store.save_any(root, "readiness", {"version": _READINESS_VERSION, "items": items})


_TIP_DISK: dict[str, dict] = {}


def _tip_disk(root) -> dict:
    from equitylake_core import snapshot_store

    key = str(root)
    found = _TIP_DISK.get(key)
    if found is None:
        stored = snapshot_store.load_any(root, "tip_scope")
        found = (
            dict(stored["items"])
            if isinstance(stored, dict)
            and stored.get("version") == 1
            and isinstance(stored.get("items"), dict)
            else {}
        )
        _TIP_DISK[key] = found
    return found


def _tip_cache_key(cfg, dataset: str, tip) -> tuple | None:
    from cnequity.storage.catalog_bridge import lake_root

    root = lake_root(cfg)
    ident = _lake_ident(root)
    if ident is None or tip is None:
        return None
    day = tip.isoformat() if hasattr(tip, "isoformat") else str(tip)
    return (ident, dataset, day, getattr(cfg, "ingest_universe", None))


def _cached_tip_scope(cfg, catalog: pl.DataFrame, dataset: str) -> dict | None:
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import snapshot_store

    rows = catalog.filter(pl.col("dataset") == dataset)
    tip = None
    if not rows.is_empty():
        raw = rows["watermark"][0] if bool(rows["watermarked"][0]) else None
        tip = raw or rows["coverage_end"][0]
    key = _tip_cache_key(cfg, dataset, tip)
    root = lake_root(cfg)
    if key is not None:
        found = _tip_disk(root).get(key)
        if isinstance(found, dict) or found is None and key in _tip_disk(root):
            return found
    report = _tip_scope(cfg, catalog, dataset)
    if key is not None:
        payload = _tip_disk(root)
        payload[key] = report
        snapshot_store.save_any(root, "tip_scope", {"version": 1, "items": payload})
    return report


def _cached_derivative_tip(cfg, dataset: str, stamps: tuple | None = None) -> dict | None:
    from cnequity.quality.derivative_checks import derivative_tip_scope
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import snapshot_store

    root = lake_root(cfg)
    ident = _lake_ident(root)
    stamps = _receipt_stamps(cfg) if stamps is None else stamps
    key = None if ident is None else (ident, dataset, stamps[0], stamps[1])
    if key is not None:
        found = _tip_disk(root).get(key)
        if isinstance(found, dict) or found is None and key in _tip_disk(root):
            return found
    report = derivative_tip_scope(cfg, dataset)
    if key is not None:
        payload = _tip_disk(root)
        payload[key] = report
        snapshot_store.save_any(root, "tip_scope", {"version": 1, "items": payload})
    return report


def _readiness(
    cfg,
    *,
    groups: set[str] | None,
    scope: bool,
    core_only: bool,
    stamps: tuple | None = None,
) -> Readiness:
    from cnequity.domain.datasets import is_dataset_enabled
    from cnequity.orchestrator.run_window import current_anchor
    from cnequity.quality.freshness import dataset_freshness
    from cnequity.quality.planned_coverage import last_answered_days
    from cnequity.query.reader import list_datasets

    anchor = current_anchor(cfg)
    frame = list_datasets(config=cfg)
    answered = last_answered_days(cfg)
    frame = frame.with_columns(
        pl.Series(
            "freshness",
            [
                dataset_freshness(cfg, row, anchor, answered=answered)
                for row in frame.iter_rows(named=True)
            ],
            dtype=pl.String,
        )
    )

    def gates(dataset: str) -> bool:
        return _gates_on_dataset(cfg, dataset, groups, core_only=core_only)

    scopes: list[dict] = []
    stale_greeks = 0
    scope_incomplete = scope_unverified = False
    if scope:
        from cnequity.quality.derivative_checks import DERIVATIVE_BAR_CONTRACTS

        stamps = _receipt_stamps(cfg) if stamps is None else stamps
        reports = [_cached_tip_scope(cfg, frame, dataset) for dataset in INSTRUMENT_SCOPED_DATASETS]
        reports += [
            _cached_derivative_tip(cfg, dataset, stamps) for dataset in DERIVATIVE_BAR_CONTRACTS
        ]
        for report in reports:
            if report is None:
                continue
            report = {**report, "gates": gates(report["dataset"])}
            scopes.append(report)
            if report["gates"]:
                # Owed sessions fail the gate even when the tip is complete.
                scope_incomplete |= report["state"] == "incomplete" or bool(
                    report.get("owed_dates")
                )
                scope_unverified |= report["state"] == "unverified"
        if is_dataset_enabled("option_greeks", cfg):
            from cnequity.derive.option_greeks import stale_sessions

            stale_greeks = len(stale_sessions(cfg))
            scope_incomplete |= bool(stale_greeks) and gates("option_greeks")

    stale = frame.filter(pl.col("freshness") == "stale")["dataset"].to_list()
    stale_not_core = sorted(name for name in stale if not is_core(name)) if core_only else []
    stale = [name for name in stale if name not in stale_not_core]
    by_group = stale_datasets_by_group(cfg, stale)
    if groups is None:
        gating = sorted(stale)
    else:
        # Exempt only what a *known* group other than this host's owns. A
        # dataset nothing schedules still fails: "I cannot tell who fetches
        # this" is not the same claim as "another host fetches it".
        gating = sorted(
            name
            for group, names in by_group.items()
            if group in groups or group == "(unscheduled)"
            for name in names
        )
    return Readiness(
        anchor=anchor,
        datasets=frame,
        scopes=scopes,
        stale_greek_sessions=stale_greeks,
        incomplete_init=_as_dict(
            Manifest(cfg.manifest_path).latest_incomplete_init_run(discharged_by_later_runs=True)
        ),
        outstanding=outstanding_keys(cfg, frame["dataset"].to_list()),
        stale=stale,
        stale_not_core=stale_not_core,
        stale_by_group=by_group,
        groups=frozenset(groups) if groups is not None else None,
        gating_stale=gating,
        scope_incomplete=scope_incomplete,
        scope_unverified=scope_unverified,
    )


#: The last full gate's verdict, beside the audit's ``health-latest.json``.
RECORD = Path("quality") / "readiness-latest.json"


def record(cfg, verdict: Readiness, *, core_only: bool) -> None:
    """Keep *verdict* for the console and MCP, which should not recompute the gate.

    Best effort: a lake read from a read-only mount still answers ``status``.
    """
    from equitylake_core.files import write_json_atomic

    payload = {
        "judged_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "groups": sorted(verdict.groups) if verdict.groups is not None else None,
        "core_only": core_only,
        **verdict.summary(),
    }
    path = Path(cfg.meta_root) / RECORD
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        write_json_atomic(path, payload, ensure_ascii=False, indent=2, default=str)
    except OSError as exc:
        logger.debug("readiness verdict not kept: %s", exc)


def latest(cfg) -> dict | None:
    """The last verdict :func:`record` kept, or None."""
    try:
        return json.loads((Path(cfg.meta_root) / RECORD).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
