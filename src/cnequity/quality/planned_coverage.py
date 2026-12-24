"""What the planner would say about this lake, beside what the state files say.

The daily run still decides what to fetch from watermarks, the missing-date
ledger and ``observed_through`` (``meta/state``). This module derives each
dataset's cells from what its spec already declares, asks the core planner
which of them are gaps, and sets the answer beside that state, so the two can
be compared on a real lake before the planner drives anything.

The planner knows a cell was asked about and found empty only from
``_attempts``. :func:`seeds` reads what the state files and the run manifest
already say about that, and :func:`record_seeds` writes it there once.
"""

from __future__ import annotations

import atexit
import json
import shutil
import tempfile
from bisect import bisect_left, bisect_right
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import polars as pl

from cnequity.domain.datasets import (
    DATASETS,
    DatasetSpec,
    history_mode_for,
)
from cnequity.domain.market_time import SHANGHAI_TZ
from cnequity.domain.security_identifiers import daily_listing_series
from cnequity.domain.symbols import filter_ingest_universe, is_subscription_placeholder
from cnequity.domain.trading_status import independent_suspension_keys
from cnequity.meta_layout import LAKE_DIR, lake_dir
from cnequity.orchestrator.run_table import RUNS
from cnequity.query.calendar import list_trading_dates
from cnequity.sqlite_readonly import connect_readonly
from cnequity.storage.catalog_bridge import lake_root
from cnequity.storage.cell_decisions import decided_no_print_keys
from cnequity.storage.fund_no_print import approved_no_print_keys, proof_stamp, quiet_fund_keys
from cnequity.storage.instrument_catalog import (
    listed_fund_symbols,
    load_curated_instruments,
    load_curated_trading_status,
)
from equitylake_core import coverage as cov
from equitylake_core.catalog import ALIAS, CATALOG_FILE, Catalog, quote_literal
from equitylake_core.catalog_cache import per_snapshot, reading
from equitylake_core.coverage import Coverage
from equitylake_core.lock import lake_mutation_lock
from equitylake_core.market import Calendar, Universe
from equitylake_core.plan import Declared, Scope, plan_all
from equitylake_core.records import revision_snapshots

_EMPTY_LAKE: Path | None = None
_EMPTY_LAKE_PARENT: Path | None = None


def _cleanup_empty_lake() -> None:
    global _EMPTY_LAKE, _EMPTY_LAKE_PARENT
    if _EMPTY_LAKE_PARENT is not None:
        shutil.rmtree(_EMPTY_LAKE_PARENT, ignore_errors=True)
        _EMPTY_LAKE_PARENT = None
        _EMPTY_LAKE = None


atexit.register(_cleanup_empty_lake)


@contextmanager
def ledger(config) -> Iterator[Catalog]:
    """The lake's catalog, read-only; an empty lake's for a lake that has none yet.

    A lake writes its catalog with its first publish. Until then nothing is
    stored and nothing was asked: every cell is owed, which is what planning
    against an empty catalog says.
    """
    global _EMPTY_LAKE, _EMPTY_LAKE_PARENT
    root = lake_root(config)
    if not (root / CATALOG_FILE).exists():
        if _EMPTY_LAKE is None or not (_EMPTY_LAKE / CATALOG_FILE).exists():
            parent = Path(tempfile.mkdtemp(prefix="cnequity-empty-lake-"))
            made = parent / LAKE_DIR
            Catalog(made, create=True).close()
            _EMPTY_LAKE_PARENT = parent
            _EMPTY_LAKE = made
        root = _EMPTY_LAKE
    with reading(root) as catalog:
        yield catalog


def coverage_of(spec: DatasetSpec, today: date, config=None) -> Coverage:
    """The cells *spec*'s dataset owes, from the facts its spec already states.

    A dataset walked by date (it keeps a watermark, or is derived day by day)
    owes a cell per session, or per calendar day for a feed that publishes on
    weekends. One keyed by reporting period owes a cell per quarter. Anything
    else is refreshed as a whole and owes its latest session; so does a live
    snapshot no source can replay, since a day it missed cannot be had any
    more. What the source serves bounds all of them, and so does where this
    lake's history begins and ends (``[datasets.history_from]``,
    ``history_until``). A spec that declares its ``coverage`` overrides the
    rule; only the bounds are filled in.
    """
    start, end = spec.history_bounds(today, config)
    if spec.coverage is not None:
        return replace(spec.coverage, start=start, end=end)
    if history_mode_for(spec, config) == "snapshot_only":
        return Coverage("session", by="write", start=start, end=end)
    by_date = spec.watermark or (spec.layer == "derived" and spec.query_date_col == "trade_date")
    if spec.partition_col is not None and by_date:
        grain = "day" if spec.session_scope == "calendar" else "session"
        return Coverage(grain, column=spec.query_date_col, start=start, end=end)
    if spec.partition_col is not None and spec.partition_granularity == "quarter":
        return Coverage("quarter", column=spec.partition_col, labelled=True, start=start, end=end)
    return Coverage("session", by="write", start=start, end=end)


class LakeCalendar(Calendar):
    """The exchange sessions the lake's own trading calendar names.

    Read once and widened when a longer range is asked for: every dataset
    asks, and a read of the published calendar costs more than a plan.
    """

    def __init__(self, config):
        self._config = config
        self._span: tuple[date, date] | None = None
        self._days: list[date] = []

    def sessions(self, start: date, end: date) -> Sequence[date]:
        if self._span is None or start < self._span[0] or end > self._span[1]:
            low = start if self._span is None else min(start, self._span[0])
            high = end if self._span is None else max(end, self._span[1])
            self._days = list_trading_dates(self._config, low, high)
            self._span = (low, high)
        first, after = bisect_left(self._days, start), bisect_right(self._days, end)
        return self._days[first:after]

    def today(self) -> date:
        from cnequity.domain.market_time import shanghai_today

        return shanghai_today()


class BarUniverse(Universe):
    """The securities owed a daily bar, and the days they are excused one.

    The same scope ``quality.bar_coverage`` checks: listed securities in the
    configured ingest universe (and listed funds when they are ingested),
    from the listing date up to the day before delisting. A session is not
    owed a bar when the security was independently shown suspended, or a fund
    was verified not to have printed or holds a zero-volume row for it, or
    the correction rules found the session open without a trade.
    """

    def __init__(self, config):
        self._config = config
        self._members: pl.DataFrame | None = None
        self._members_end: date | None = None

    def members(self, dataset: str, start: date, end: date) -> pl.DataFrame:
        if dataset != "daily_bars":
            raise ValueError(f"no universe is declared for {dataset}")
        # A later session can disprove an inferred delisting. Do not reuse
        # that evidence when planning an earlier window.
        if self._members is None or end != self._members_end:
            self._members = self._load(end)
            self._members_end = end
        return self._members

    def _load(self, end: date) -> pl.DataFrame:
        from cnequity.storage.instruments import reconcile_beijing_delistings

        schema = {"entity": pl.String, "first": pl.Date, "last": pl.Date}
        instruments = load_curated_instruments(self._config)
        if instruments is None or instruments.is_empty():
            return pl.DataFrame(schema=schema)
        instruments = reconcile_beijing_delistings(self._config, instruments, through=end)
        instruments = instruments.filter(
            pl.Series(
                [
                    not is_subscription_placeholder(row.get("name"), row.get("symbol"))
                    for row in instruments.select("name", "symbol").iter_rows(named=True)
                ]
            )
        )
        instruments = daily_listing_series(instruments)
        scope = set(
            filter_ingest_universe(instruments["symbol"].to_list(), self._config.ingest_universe)
        )
        if self._config.ingest_listed_funds:
            scope |= set(listed_fund_symbols(instruments, end, start=date(1990, 1, 1)))
        return (
            instruments.filter(
                pl.col("symbol").is_in(sorted(scope)) & pl.col("list_date").is_not_null()
            )
            .select(
                pl.col("symbol").alias("entity"),
                pl.col("list_date").alias("first"),
                (pl.col("delist_date").cast(pl.Date) - timedelta(days=1)).alias("last"),
            )
            .cast(schema)
            .unique()
        )

    def excused(self, dataset: str, start: date, end: date) -> pl.DataFrame:
        keys = {"symbol": pl.String, "trade_date": pl.Date}
        status = load_curated_trading_status(self._config, start=start, end=end)
        halted = (
            independent_suspension_keys(status)
            if status is not None and not status.is_empty()
            else pl.DataFrame(schema=keys)
        )
        quiet = (
            approved_no_print_keys(self._config, start=start, end=end)
            | quiet_fund_keys(self._config, start=start, end=end)
            | decided_no_print_keys(self._config, start=start, end=end)
        )
        if quiet:
            halted = pl.concat(
                [halted.select(*keys), pl.DataFrame(sorted(quiet), schema=keys, orient="row")]
            )
        return halted.select(
            pl.col("trade_date").cast(pl.String).alias("period"),
            pl.col("symbol").alias("entity"),
        ).unique()


#: The market's time zone: a day, and whether an answer came after it, ends at its midnight.
MARKET_ZONE = SHANGHAI_TZ


def declared(config, end: date) -> dict[str, Declared]:
    """Every dataset's cells as the planner takes them."""
    return {
        name: Declared(coverage_of(spec, end, config), spec.query_date_col)
        for name, spec in DATASETS.items()
    }


#: Plans already computed for this catalog snapshot. Readiness asks the same
#: dataset twice (the tip check and the outstanding-keys count).
_PLANNED: dict[tuple, object] = {}


def _excuse_stamp(config, scope: Scope | None = None) -> str:
    """Track both the index and its archived report, even without a new revision."""
    folder = Path(config.meta_root) / "repairs" / "fund_no_print"
    if not folder.is_dir():
        return ""
    parts = []
    for path in sorted(folder.glob("*.json")):
        try:
            day = date.fromisoformat(path.stem[:10])
            if scope is not None and not scope.start <= day <= scope.end:
                continue
            record = json.loads(path.read_bytes())["archive"]
            stamp = proof_stamp(config.meta_root, path, record)
        except (OSError, ValueError, KeyError, TypeError):
            stamp = None
        parts.append(f"{path.name}:{stamp}")
    return "|".join(parts)


def planned(config, catalog: Catalog, scope: Scope, wanted: Iterable[str] | None = None):
    """The plan of *wanted* (default: every dataset) over *scope*, inputs planned first."""
    key = (
        str(catalog.root),
        catalog.snapshot(),
        config.ingest_universe,
        config.ingest_listed_funds,
        scope.start,
        scope.end,
        None if wanted is None else tuple(wanted),
        str(getattr(config, "data_root", "")),
        _excuse_stamp(config, scope),
    )
    hit = _PLANNED.get(key)
    if hit is not None:
        return hit
    stored = _load_planned(catalog, key)
    if stored is not None:
        _PLANNED[key] = stored
        return stored
    result = plan_all(
        catalog,
        declared(config, scope.end),
        scope,
        wanted=None if wanted is None else list(wanted),
        calendar=LakeCalendar(config),
        universe=BarUniverse(config),
        written=last_written(catalog),
        zone=MARKET_ZONE,
    )
    if len(_PLANNED) > 256:
        _PLANNED.clear()
    _PLANNED[key] = result
    _save_planned(catalog, key, result)
    return result


_PLANNED_DISK: dict[str, dict] = {}
# Invalidate plans that truncated long suspensions at the window boundary.
_PLAN_VERSION = 3


def _planned_disk(root) -> dict:
    from equitylake_core import snapshot_store

    key = str(root)
    found = _PLANNED_DISK.get(key)
    if found is None:
        stored = snapshot_store.load_any(root, "planned")
        found = (
            dict(stored["items"])
            if isinstance(stored, dict)
            and stored.get("version") == _PLAN_VERSION
            and isinstance(stored.get("items"), dict)
            else {}
        )
        _PLANNED_DISK[key] = found
    return found


def _load_planned(catalog: Catalog, key: tuple):
    from equitylake_core.plan import DatasetPlan

    found = _planned_disk(catalog.root).get(key)
    if not isinstance(found, dict) or not found:
        return None
    if not all(isinstance(item, DatasetPlan) for item in found.values()):
        return None
    return found


def _save_planned(catalog: Catalog, key: tuple, result) -> None:
    from equitylake_core import snapshot_store

    payload = _planned_disk(catalog.root)
    if len(payload) > 64:
        payload.clear()
    payload[key] = result
    snapshot_store.save_any(catalog.root, "planned", {"version": _PLAN_VERSION, "items": payload})


def last_written(catalog: Catalog) -> dict[str, datetime]:
    """When each dataset was last published, by the catalog snapshot of its latest revision.

    The lake keeps its revisions in two tables (see ``revision_snapshots``),
    not in the core's record table, so the planner is told rather than reads.
    """
    newest: dict[str, int] = {}
    for dataset, _revision, snapshot, _unique in revision_snapshots(catalog):
        newest[dataset] = max(snapshot, newest.get(dataset, snapshot))
    if not newest:
        return {}
    times = dict(
        catalog.execute(
            "SELECT snapshot_id, snapshot_time AT TIME ZONE 'UTC' "
            f"FROM ducklake_snapshots({quote_literal(ALIAS)})"
        ).fetchall()
    )
    return {
        dataset: times[snapshot].replace(tzinfo=UTC)
        for dataset, snapshot in newest.items()
        if snapshot in times
    }


def refreshes(manifest_path, *, run_id: str | None = None) -> dict[str, datetime]:
    """When each dataset was last fetched without failing, from the run manifest.

    A refresh that found nothing new publishes nothing, so the manifest is the
    only place it shows. With *run_id*, only that run's fetches count.
    """
    try:
        connection = connect_readonly(manifest_path)
    except Exception:  # no manifest yet: no runs to tell of
        return {}
    try:
        rows = connection.execute(
            "SELECT d.dataset, max(COALESCE(r.finished_at, r.started_at)) "
            f"FROM dataset_results d JOIN {RUNS} r USING (run_id) "
            "WHERE d.stage = 'fetch' AND d.status IN ('success', 'degraded') "
            + ("AND d.run_id = ? " if run_id else "")
            + "GROUP BY d.dataset",
            [run_id] if run_id else [],
        ).fetchall()
    finally:
        connection.close()
    found = {}
    for dataset, moment in rows:
        if moment:
            stamp = datetime.fromisoformat(moment)
            found[dataset] = stamp if stamp.tzinfo else stamp.replace(tzinfo=UTC)
    return found


@dataclass(frozen=True)
class Seed:
    """What the old ledgers say was asked of one dataset's source and how it answered."""

    dataset: str
    #: ``state``: cells the state files hold done that have no rows.
    #: ``refresh``: a refresh the manifest records that published nothing new.
    #: ``short``: days the missing-date ledger owes that hold rows anyway.
    reason: str
    periods: tuple[str, ...]
    asked_at: datetime
    outcome: str = "empty"


#: A dataset with rows in this share of the cells of its stored span is dense in
#: practice: a cell without rows there is more likely missed than empty.
DENSE_SHARE = 0.95
#: This many empty cells in a row, in a feed that has rows around them, is a
#: stretch that was never fetched rather than a run of empty answers.
LONG_RUN = {"session": 20, "day": 20, "week": 4}


#: Earlier than any market data this lake holds: a scope from here is a dataset's whole history.
HISTORY_START = date(1990, 1, 1)


def lake_history_start(config, catalog: Catalog, dataset: str, end: date) -> date | None:
    """Where this lake's history of *dataset* begins, or ``None`` if none is established.

    An explicit ``[datasets.history_from]`` setting defines the lake's intent
    even before rows arrive. Otherwise a lake built with ``--profile quick`` or
    ``full`` starts where its stored rows begin; a dataset with neither holds
    no established history window yet.
    """
    spec = DATASETS[dataset]
    coverage = coverage_of(spec, end, config)
    configured = getattr(config, "history_from", {}).get(dataset)
    if configured is not None:
        return coverage.start or configured
    first = cov.first_stored(catalog, dataset, spec.query_date_col) if spec.query_date_col else None
    if first is None:
        return None
    return max(first, coverage.start) if coverage.start is not None else first


#: How far back a run's answers are read off the old ledgers after it publishes.
SYNC_DAYS = 45


def _refresh_seeds(
    catalog: Catalog, config, run_id: str, *, published: Iterable[str] = ()
) -> list[Seed]:
    asked = refreshes(config.manifest_path, run_id=run_id)
    if not asked:
        return []
    published_set = set(published)
    written = last_written(catalog)
    found: list[Seed] = []
    for name, at in sorted(asked.items()):
        if name not in DATASETS or not refreshed(name):
            continue
        coverage = coverage_of(DATASETS[name], at.date(), config)
        known = [written.get(name), *cov.attempted(catalog, name)["at"].to_list()]
        latest = max((moment for moment in known if moment is not None), default=None)
        if latest is None or at > latest:
            day = at.astimezone(MARKET_ZONE).date()
            # A refresh that published answered with every row; one that found
            # nothing new answered empty. Both are the day the source was last
            # asked, which is what freshness reads (``last_answered``).
            outcome = "complete" if name in published_set else "empty"
            found.append(Seed(name, "refresh", (cov.label(coverage.grain, day),), at, outcome))
    return found


def attach_refreshes(write, config, run_id: str, *, published: Iterable[str] = ()) -> int:
    """Add whole-dataset refreshes run *run_id* made to this publication."""
    found = _refresh_seeds(write.catalog, config, run_id, published=published)
    if not found:
        return 0
    rows = [
        {
            "dataset": seed.dataset,
            "period": period,
            "entity": "",
            "run": f"run:{run_id}:{seed.reason}",
            "asked_at": seed.asked_at,
            "outcome": seed.outcome,
        }
        for seed in found
        for period in seed.periods
    ]
    catalog = write.catalog
    frame = pl.DataFrame(rows).unique().cast({"asked_at": pl.Datetime("us", "UTC")})
    cov.prepare(catalog)
    keys = ["dataset", "period", "run", "asked_at"]
    seen = catalog.records(cov.ATTEMPTS, ", ".join(keys)).cast(
        {"asked_at": pl.Datetime("us", "UTC")}
    )
    frame = frame.join(seen, on=keys, how="anti")
    write.record_frame(cov.ATTEMPTS, frame)
    return frame.height


def record_refreshes(config, run_id: str) -> int | None:
    """Record the whole-dataset refreshes run *run_id* made, from the run records.

    A dataset refreshed as a whole (``by="write"``) is covered by a refresh
    that published or found nothing new; the run manifest is where that is
    said. Returns the ledger snapshot, or ``None`` when there was nothing new.
    """
    with ledger(config) as catalog:
        found = _refresh_seeds(catalog, config, run_id)
    return record_seeds(config, found, run=f"run:{run_id}") if found else None


def _by_day(config, name: str, end: date) -> bool:
    coverage = coverage_of(DATASETS[name], end, config)
    return (
        coverage.by == "rows" and coverage.entity is None and coverage.grain in ("session", "day")
    )


#: The finding a fetch step reports its answers in; compact records them.
ANSWER_CHECK = "planner_empty_answer"


def refreshed(dataset: str) -> bool:
    """Whether *dataset* is owed by write (refreshed whole), not row by row."""
    return coverage_of(DATASETS[dataset], date.today()).by == "write"


def ledger_view(config, dataset: str) -> dict:
    """*dataset*'s owed-work fields, in the shape gap reports read.

    A day held only in part is its ``partial`` answer in ``_attempts``,
    reported here as a ``missing_ranges`` row (``source_scope_incomplete``);
    keys a fetch could not settle are gaps the planner asks again, not a list.
    """
    short = [day.isoformat() for day in partial_days(config, dataset)]
    return {
        "missing_ranges": [
            {"start": period, "end": period, "last_failure": "source_scope_incomplete"}
            for period in sorted(short)
        ],
        "missing_units": {},
        "outstanding_keys": [],
    }


def partial_days(config, dataset: str) -> set[date]:
    """The days *dataset*'s ledger holds as answered only in part: a clean answer settles them."""
    with ledger(config) as catalog:
        short = cov.partial(cov.attempted(catalog, dataset))["period"].to_list()
    return {date.fromisoformat(period) for period in short if len(period) == 10}


def clean_answer(config, dataset: str, days, asked_at: datetime) -> dict | None:
    """The ``complete`` answer for the *days* fetched cleanly that the ledger held partial."""
    from cnequity.orchestrator.source_gaps import source_gap_dates

    settled = (set(days) & partial_days(config, dataset)) - source_gap_dates(dataset)
    return answer_finding(dataset, settled, asked_at, "complete") if settled else None


def gap_days(config, dataset: str, trade_date: date) -> list[date]:
    """The days *dataset* owes and does not have, over the last ``SYNC_DAYS``.

    For a dataset owed once per session or calendar day and not per entity;
    others are planned elsewhere and give none here.
    """
    coverage = coverage_of(DATASETS[dataset], trade_date, config)
    if not (
        coverage.by == "rows" and coverage.entity is None and coverage.grain in ("session", "day")
    ):
        return []
    scope = Scope(trade_date - timedelta(days=SYNC_DAYS), trade_date)
    with ledger(config) as catalog:
        cells = planned(config, catalog, scope, [dataset])[dataset].cells
    return sorted(
        date.fromisoformat(period)
        for period in cells.filter(pl.col("state") == "gap")["period"].to_list()
    )


#: How many quarters back a daily run asks for the quarters a dataset owes;
#: older history is a backfill's.
DAILY_OWED_QUARTERS = 8


def owed_quarters(config, dataset: str, end: date) -> list[str]:
    """The quarters (``2026Q3``) *dataset* owes and does not have, of the last ``DAILY_OWED_QUARTERS``.

    None for a dataset whose history this lake has not established yet: its
    history is a backfill's to fetch, not a daily run's.
    """
    back = end.year * 4 + (end.month - 1) // 3 - (DAILY_OWED_QUARTERS - 1)
    first = date(back // 4, back % 4 * 3 + 1, 1)
    with ledger(config) as catalog:
        begins = lake_history_start(config, catalog, dataset, end)
        if begins is None or max(begins, first) > end:
            return []
        scope = Scope(max(begins, first), end)
        cells = planned(config, catalog, scope, [dataset])[dataset].cells
    return sorted(cells.filter(pl.col("state") == "gap")["period"].unique().to_list())


def quarter_end(label: str) -> date:
    """The last day of a quarter label (``2026Q3`` → 2026-09-30)."""
    year, quarter = int(label[:4]), int(label[5:])
    return date(year, quarter * 3, 30 if quarter in (2, 3) else 31)


def owed_days(config, dataset: str, start: date, end: date) -> list[date]:
    """The days in [*start*, *end*] *dataset* owes and does not have: gaps, and blocked days.

    A blocked day is owed by a derived dataset whose inputs the lake does not
    hold yet; a run that derives it after fetching them asks for it all the same.
    """
    with ledger(config) as catalog:
        cells = planned(config, catalog, Scope(start, end), [dataset])[dataset].cells
    owed = cells.filter(pl.col("state").is_in(["gap", "blocked"]))["period"].unique()
    return sorted(date.fromisoformat(period) for period in owed.to_list())


def gap_keys(config, dataset: str, trade_date: date) -> list[tuple[str, date]]:
    """The (entity, day) cells *dataset* owes per entity, over the last ``SYNC_DAYS``.

    For a dataset owed a cell per security and session (``daily_bars``);
    others give none here.
    """
    coverage = coverage_of(DATASETS[dataset], trade_date, config)
    if not (coverage.by == "rows" and coverage.entity is not None and coverage.grain == "session"):
        return []
    scope = Scope(trade_date - timedelta(days=SYNC_DAYS), trade_date)
    with ledger(config) as catalog:
        cells = planned(config, catalog, scope, [dataset])[dataset].cells
    gaps = cells.filter(pl.col("state") == "gap")
    return sorted(
        (entity, date.fromisoformat(period))
        for period, entity in gaps.select("period", "entity").iter_rows()
    )


def owed_cells(config, dataset: str, start: date | None, end: date) -> list[tuple[str, date]]:
    """The (entity, day) cells *dataset* owes per entity in [*start*, *end*].

    When *start* is ``None``, the window starts at :func:`lake_history_start`
    so lakes built with a bounded profile never plan back to 1990.
    """
    with ledger(config) as catalog:
        first = lake_history_start(config, catalog, dataset, end) if start is None else start
        if first is None or first > end:
            return []
        cells = planned(config, catalog, Scope(first, end), [dataset])[dataset].cells
    gaps = cells.filter(pl.col("state") == "gap")
    return sorted(
        (entity, date.fromisoformat(period))
        for period, entity in gaps.select("period", "entity").iter_rows()
    )


def last_answered(config, dataset: str) -> date | None:
    """The latest day the source answered *dataset* cleanly: empty, or with every row.

    Only cells kept per day (not per entity) count: a day a fetch walked and
    the sweeps it ran (``:recheck:``), and refreshes of a whole dataset.
    """
    return last_answered_days(config).get(dataset)


def last_answered_days(config) -> dict[str, date]:
    """:func:`last_answered` for every dataset the ledger holds, from one read.

    Reading the attempts costs the same for one dataset as for all of them, so
    the answer is kept until the next commit: a pass judging every dataset
    reads them once.
    """
    root = lake_root(config)
    if not (root / CATALOG_FILE).exists():
        return {}
    return dict(
        per_snapshot(root, "last_answered_days", _last_answered_days, persist="last_answered_days")
    )


def _last_answered_days(catalog: Catalog) -> dict[str, date]:
    if not catalog.has_table(cov.ATTEMPTS):
        return {}
    rows = catalog.records(cov.ATTEMPTS, "*, snapshot_id")
    if rows.is_empty():
        return {}
    # As ``cov.attempted``: a cell's answer is its latest attempt's, and a row
    # written before attempts carried an outcome said "empty".
    outcome = pl.col("outcome").fill_null("empty") if "outcome" in rows.columns else pl.lit("empty")
    answered = (
        rows.filter(
            (pl.col("entity") == "") & pl.col("period").str.contains(r"^\d{4}-\d{2}-\d{2}$")
        )
        .with_columns(outcome=outcome)
        .sort(["asked_at", "snapshot_id"], nulls_last=True, maintain_order=True)
        .group_by("dataset", "period", maintain_order=True)
        .agg(pl.col("outcome").last())
        .filter(pl.col("outcome").is_in(["empty", "complete"]))
        .group_by("dataset")
        .agg(pl.col("period").max())
    )
    return {dataset: date.fromisoformat(day) for dataset, day in answered.iter_rows()}


def unanswered_keys(config, dataset: str, start: date | None, end: date) -> pl.DataFrame:
    """The (symbol, trade_date) cells *dataset* owes in [*start*, *end*] that no fetch answered.

    A cell the source answered empty is a fact about the market (nothing
    printed), even while it is still asked again until it settles; one left
    without any answer is a fetch that failed, and says nothing.
    """
    keys = {"symbol": pl.String, "trade_date": pl.Date}
    with ledger(config) as catalog:
        first = lake_history_start(config, catalog, dataset, end) if start is None else start
        if first is None or first > end:
            return pl.DataFrame(schema=keys)
        cells = planned(config, catalog, Scope(first, end), [dataset])[dataset].cells
        answered = cov.attempted(catalog, dataset).filter(pl.col("outcome") == "empty")
    gaps = cells.filter(pl.col("state") == "gap").select("period", "entity")
    return (
        gaps.join(answered.select("period", "entity"), on=["period", "entity"], how="anti")
        .select(
            pl.col("entity").alias("symbol"), pl.col("period").str.to_date().alias("trade_date")
        )
        .cast(keys)
    )


def settled_days(config, dataset: str, start: date, end: date, *, redo: str = "gaps") -> set[date]:
    """The days in [*start*, *end*] *dataset* does not owe: covered, answered empty, lost or not due.

    What a planner-only backfill skips; everything else is asked. *redo* as
    in :class:`Scope`: ``empty`` asks recorded-empty days again, ``all`` every day.
    """
    with ledger(config) as catalog:
        cells = planned(config, catalog, Scope(start, end, redo=redo), [dataset])[dataset].cells
    # A blocked day (its inputs are not in yet) is not settled: the backfill asks.
    settled = cells.filter(pl.col("state").is_in(["covered", "empty", "lost", "not_due"]))
    return {date.fromisoformat(period) for period in settled["period"].unique().to_list()}


def answer_finding(
    dataset: str, days: Iterable[date | str], asked_at: datetime, outcome: str = "empty"
) -> dict:
    """What a fetch step says it asked about and how it was answered, for compact to record.

    *days* are days, or period labels (``2026Q3``) for a dataset owed per period.
    *outcome* as in ``_attempts``: ``empty`` (nothing to store), ``partial``
    (rows, but the day is incomplete: it stays owed) or ``complete`` (a clean
    answer, which settles a day an earlier answer left partial).
    """
    periods = sorted({day if isinstance(day, str) else day.isoformat() for day in days})
    return {
        "dataset": dataset,
        "check": ANSWER_CHECK,
        "severity": "info",
        "message": f"{len(periods)} day(s) asked about came back {outcome}",
        "periods": periods,
        "outcome": outcome,
        "asked_at": asked_at.isoformat(),
    }


#: The finding a fetch step reports a clean sweep of its reconcile window in.
RECHECK_CHECK = "planner_recheck"


def recheck_finding(dataset: str, days: Iterable[date], depth: str, asked_at: datetime) -> dict:
    """What a fetch step re-asked and got rows for, sweeping its *depth* window cleanly.

    Recorded as ``complete`` answers, so when the window was last swept at
    each depth is read off ``_attempts`` rather than kept in ``meta/state``.
    """
    periods = sorted({day.isoformat() for day in days})
    return {
        "dataset": dataset,
        "check": RECHECK_CHECK,
        "severity": "info",
        "message": f"{len(periods)} day(s) re-asked in a clean {depth} sweep",
        "periods": periods,
        "depth": depth,
        "asked_at": asked_at.isoformat(),
    }


def last_recheck(config, dataset: str, depth: str) -> date | None:
    """The run day of *dataset*'s last clean *depth* sweep, from ``_attempts``.

    A sweep walks its window up to the day it runs for, so that day is the
    latest one it recorded; a catch-up run for an earlier day dates its sweep
    by that day, not by when it ran.
    """
    with ledger(config) as catalog:
        if not catalog.has_table(cov.ATTEMPTS):
            return None
        rows = catalog.records(cov.ATTEMPTS, "dataset, run, period").filter(
            (pl.col("dataset") == dataset) & pl.col("run").str.ends_with(f":recheck:{depth}")
        )
    if rows.is_empty():
        return None
    return date.fromisoformat(rows["period"].max())


def _answer_rows(run_id: str, item: dict) -> list[dict]:
    if item.get("dataset") not in DATASETS:
        return []
    if item.get("check") == ANSWER_CHECK:
        run, outcome = f"run:{run_id}:step", item.get("outcome", "empty")
    elif item.get("check") == RECHECK_CHECK:
        run, outcome = f"run:{run_id}:recheck:{item.get('depth')}", "complete"
    else:
        return []
    asked = datetime.fromisoformat(item["asked_at"])
    return [
        {
            "dataset": item["dataset"],
            "period": period,
            "entity": "",
            "run": run,
            "asked_at": asked,
            "outcome": outcome,
        }
        for period in item.get("periods") or ()
    ]


def attach_answers(write, run_id: str, findings: Iterable[dict]) -> int:
    """Add the fetch findings that are not on record to this publication.

    Derived days' input records (``derived_inputs``) ride along.
    """
    from cnequity.quality import derived_inputs

    findings = list(findings)
    derived = derived_inputs.attach(write, run_id, findings)
    rows = [row for item in findings for row in _answer_rows(run_id, item)]
    if not rows:
        return derived
    catalog = write.catalog
    frame = pl.DataFrame(rows).unique().cast({"asked_at": pl.Datetime("us", "UTC")})
    cov.prepare(catalog)
    keys = ["dataset", "period", "run", "asked_at"]
    seen = catalog.records(cov.ATTEMPTS, ", ".join(keys)).cast(
        {"asked_at": pl.Datetime("us", "UTC")}
    )
    frame = frame.join(seen, on=keys, how="anti")
    write.record_frame(cov.ATTEMPTS, frame)
    return frame.height + derived


def record_run_answers(config, run_id: str, findings: Iterable[dict]) -> int:
    """Record fetch answers and whole-dataset refreshes in one snapshot."""
    from equitylake_core.write import Write

    findings = list(findings)
    from cnequity.quality.derived_inputs import CHECK as DERIVED_CHECK

    has_answers = any(
        item.get("check") in {ANSWER_CHECK, RECHECK_CHECK, DERIVED_CHECK} for item in findings
    )
    has_refreshes = bool(refreshes(config.manifest_path, run_id=run_id))
    if not has_answers and not has_refreshes:
        return 0
    with lake_mutation_lock(lake_dir(config.meta_root), blocking=True):
        with Catalog(lake_root(config), create=True) as catalog:
            write = Write(catalog)
            count = attach_answers(write, run_id, findings) if has_answers else 0
            if has_refreshes:
                count += attach_refreshes(write, config, run_id)
            if count:
                write.commit(message=f"run:{run_id}:answers")
    return count


def record_answers(config, run_id: str, findings: Iterable[dict]) -> int:
    """Record fetch answers when there is no data publication to include them in."""
    from equitylake_core.write import Write

    findings = list(findings)
    if not any(item.get("check") in {ANSWER_CHECK, RECHECK_CHECK} for item in findings):
        return 0
    with (
        lake_mutation_lock(lake_dir(config.meta_root)),
        Catalog(lake_root(config), create=True) as catalog,
    ):
        write = Write(catalog)
        count = attach_answers(write, run_id, findings)
        if count:
            write.commit(message=f"run:{run_id}:answers")
    return count


def record_cell_answers(
    config,
    dataset: str,
    cells: Iterable[tuple[str, str]],
    *,
    run: str,
    outcome: str = "empty",
    note: str | None = None,
) -> int:
    """Record (period, entity) answers for a dataset owed per entity; returns the rows.

    A fetch that asked a symbol for a session and got nothing back records it
    here, so the planner tells it apart from a fetch that failed (still a gap).
    *note* says why; a ``lost`` answer must have one.
    """
    asked = datetime.now(UTC)
    rows = [
        {
            "dataset": dataset,
            "period": period,
            "entity": entity,
            "run": run,
            "asked_at": asked,
            "outcome": outcome,
            "note": note,
        }
        for period, entity in sorted(set(cells))
    ]
    if not rows:
        return 0
    with lake_mutation_lock(lake_dir(config.meta_root), blocking=True):
        with Catalog(lake_root(config), create=True) as catalog:
            cov.record(
                catalog,
                pl.DataFrame(rows, schema_overrides={"note": pl.String}),
                message=f"{run}:answers" if note is None else f"{run}:answers: {note}",
            )
    return len(rows)


def lost_ranges(config) -> dict[str, list[dict]]:
    """Every dataset's cells whose latest answer is ``lost``, grouped by reason.

    ``{dataset: [{"first", "last", "cells", "entities", "reason"}]}``; empty when
    nothing was marked.
    """
    with ledger(config) as catalog:
        found = cov.lost_summary(catalog)
    out: dict[str, list[dict]] = {}
    for row in found.iter_rows(named=True):
        out.setdefault(row.pop("dataset"), []).append(row)
    return out


#: ``answered_cells`` for one catalog snapshot. The tip check asks twice.
_ANSWERED: dict[tuple, set[tuple[str, str]]] = {}


def answered_cells(config, dataset: str, *, outcome: str = "empty") -> set[tuple[str, str]]:
    """The (period, entity) cells of *dataset* whose latest answer is *outcome*."""
    cache_key = None
    try:
        from equitylake_core.catalog import CATALOG_FILE
        from equitylake_core.catalog_cache import reading

        root = lake_root(config)
        if (root / CATALOG_FILE).is_file():
            with reading(root) as catalog:
                cache_key = (str(root), catalog.snapshot(), dataset, outcome)
            hit = _ANSWERED.get(cache_key)
            if hit is not None:
                return set(hit)
            stored = _load_answered(root, cache_key)
            if stored is not None:
                _ANSWERED[cache_key] = stored
                return set(stored)
    except Exception:  # noqa: BLE001 - an unreadable ledger is answered below
        cache_key = None
    with ledger(config) as catalog:
        latest = cov.attempted(catalog, dataset)
    found = set(latest.filter(pl.col("outcome") == outcome).select("period", "entity").iter_rows())
    if cache_key is not None:
        if len(_ANSWERED) > 32:
            _ANSWERED.clear()
            _ANSWERED_ON.clear()
        _ANSWERED[cache_key] = found
        _save_answered(lake_root(config), cache_key, found)
        return set(found)
    return found


_ANSWERED_DISK: dict[str, dict] = {}


def _answered_disk(root) -> dict:
    from equitylake_core import snapshot_store

    key = str(root)
    found = _ANSWERED_DISK.get(key)
    if found is None:
        stored = snapshot_store.load_any(root, "answered_cells")
        found = (
            dict(stored["items"])
            if isinstance(stored, dict)
            and stored.get("version") == 1
            and isinstance(stored.get("items"), dict)
            else {}
        )
        _ANSWERED_DISK[key] = found
    return found


def _load_answered(root, cache_key: tuple) -> set[tuple[str, str]] | None:
    found = _answered_disk(root).get(cache_key)
    return set(found) if isinstance(found, (set, list, tuple)) else None


def _save_answered(root, cache_key: tuple, found: set[tuple[str, str]]) -> None:
    from equitylake_core import snapshot_store

    payload = _answered_disk(root)
    payload[cache_key] = found
    snapshot_store.save_any(root, "answered_cells", {"version": 1, "items": payload})


#: ``answered_cells`` grouped by period, for the tip check of one session.
_ANSWERED_ON: dict[tuple, dict[str, set[str]]] = {}


def answered_entities_on(config, dataset: str, day: date, *, outcome: str = "empty") -> set[str]:
    """Entities of *dataset* whose latest answer on *day* is *outcome*."""
    snapshot = None
    data_root = getattr(config, "data_root", None)
    try:
        from equitylake_core.catalog import CATALOG_FILE
        from equitylake_core.catalog_cache import reading

        root = lake_root(config)
        if (root / CATALOG_FILE).is_file():
            with reading(root) as catalog:
                snapshot = catalog.snapshot()
    except Exception:  # noqa: BLE001 - the uncached grouping is still correct
        snapshot = None
    key = (str(data_root), dataset, outcome, snapshot)
    grouped = _ANSWERED_ON.get(key) if snapshot is not None else None
    if grouped is None and snapshot is not None:
        grouped = _load_answered_on(lake_root(config), key)
        if grouped is not None:
            _ANSWERED_ON[key] = grouped
    if grouped is None:
        grouped = {}
        cells = (
            answered_cells(config, dataset)
            if outcome == "empty"
            else answered_cells(config, dataset, outcome=outcome)
        )
        for period, entity in cells:
            grouped.setdefault(period, set()).add(entity)
        if snapshot is not None:
            if len(_ANSWERED_ON) > 32:
                _ANSWERED_ON.clear()
            _ANSWERED_ON[key] = grouped
            _save_answered_on(lake_root(config), key, grouped)
    return set(grouped.get(day.isoformat(), ()))


_ANSWERED_ON_DISK: dict[str, dict] = {}


def _answered_on_disk(root) -> dict:
    from equitylake_core import snapshot_store

    key = str(root)
    found = _ANSWERED_ON_DISK.get(key)
    if found is None:
        stored = snapshot_store.load_any(root, "answered_on")
        found = (
            dict(stored["items"])
            if isinstance(stored, dict)
            and stored.get("version") == 1
            and isinstance(stored.get("items"), dict)
            else {}
        )
        _ANSWERED_ON_DISK[key] = found
    return found


def _load_answered_on(root, cache_key: tuple) -> dict[str, set[str]] | None:
    found = _answered_on_disk(root).get(cache_key)
    if not isinstance(found, dict):
        return None
    return {period: set(entities) for period, entities in found.items()}


def _save_answered_on(root, cache_key: tuple, grouped: dict[str, set[str]]) -> None:
    from equitylake_core import snapshot_store

    payload = _answered_on_disk(root)
    payload[cache_key] = {period: sorted(entities) for period, entities in grouped.items()}
    snapshot_store.save_any(root, "answered_on", {"version": 1, "items": payload})


def record_seeds(config, found: Iterable[Seed], *, run: str = "seed:meta-state") -> int | None:
    """Write *found* to the lake's ``_attempts`` in one snapshot, under the lake lock."""
    rows = [
        {
            "dataset": seed.dataset,
            "period": period,
            "entity": "",
            "run": f"{run}:{seed.reason}",
            "asked_at": seed.asked_at,
            "outcome": seed.outcome,
        }
        for seed in found
        for period in seed.periods
    ]
    if not rows:
        return None
    with lake_mutation_lock(lake_dir(config.meta_root), blocking=True):
        with Catalog(lake_root(config), create=True) as catalog:
            return cov.record(catalog, pl.DataFrame(rows), message=run)
