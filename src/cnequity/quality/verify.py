"""Coverage verification — what the lake *should* hold against what it does.

``cne audit`` answers "is the data that landed correct". This answers the other
half: "did the data that should have landed, land at all". They are different
failure modes and the second one had no home. Every defect this session that
ran for weeks unnoticed was of the second kind — a step raising on contact,
the run recording a failed batch, and nothing ever summing those up into
"``share_unlock_schedule`` has not succeeded since the 3rd".

Four gap kinds, deliberately distinguished because only some are faults:

``empty``    the dataset has no rows at all.
``stale``    its freshest date lags the anchor past ``max_staleness_days``.
``interior`` trading days inside its own span with nothing in them.
``shallow``  its history starts later than the source would actually serve.

The third is the one that needs care. A hole is only a fault on a dataset whose
semantics promise a row per session — ``by_date`` on a daily cadence. A
snapshot dataset *cannot* be given a day nobody ran, because replaying it would
forge rows, and a quarterly one legitimately has nothing on most sessions. That
distinction already exists as ``_gap_meaning`` on the dashboard; this reuses the
same rule rather than inventing a second, differently-wrong one.

Nothing here writes. ``repair_command`` returns the command that would close a
gap, and the CLI decides whether to run it.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from cnequity.config import Config
from cnequity.domain.datasets import (
    DATASETS,
    DERIVE_COMMAND_DATASETS,
    DatasetSpec,
    history_mode_for,
    is_dataset_enabled,
    staleness_counts_trading_sessions,
)
from cnequity.quality.freshness import freshness_mark, is_stale
from cnequity.query.parquet_scan import (
    dataset_loose_files,
    dataset_partition_files,
    dataset_partitions,
    has_dataset,
    scan_dataset,
)
from cnequity.storage.published import catalog_published, published
from equitylake_core.catalog import CATALOG_FILE

logger = logging.getLogger(__name__)

# Interior gaps are reported as a bounded sample: a lake missing a year of
# sessions should say so in one line, not ten thousand.
_MAX_GAP_SAMPLE = 10


@dataclass(frozen=True)
class Gap:
    """One coverage shortfall, and whether anything can be done about it."""

    dataset: str
    kind: str
    detail: str
    repairable: bool
    start: date | None = None
    end: date | None = None
    missing_days: int = 0
    sample: tuple[date, ...] = ()

    def repair_command(self, config_path: str) -> str | None:
        if not self.repairable:
            return None
        # Derived datasets are rebuilt from curated inputs; there is no
        # registered ingestion step named ``adj_factors`` or
        # ``industry_index`` for ``cne backfill`` to invoke.
        if self.dataset in DERIVE_COMMAND_DATASETS:
            cmd = f"cne derive {self.dataset} --config {config_path}"
            if self.dataset == "industry_index":
                if self.start is not None:
                    cmd += f" --start {self.start.isoformat()}"
                if self.end is not None:
                    cmd += f" --end {self.end.isoformat()}"
            return cmd
        cmd = f"cne backfill {self.dataset} --config {config_path}"
        if self.start is not None:
            cmd += f" --start {self.start.isoformat()}"
        if self.end is not None:
            cmd += f" --end {self.end.isoformat()}"
        return cmd


def _is_daily_by_date(spec: DatasetSpec) -> bool:
    """Whether a missing session on this dataset is honestly a fault.

    ``fetch_semantics="by_date"`` only says that a request is keyed by date;
    announcements, corporate actions, and other event feeds are still sparse.
    The registry's explicit coverage mode prevents those datasets from being
    reported as missing on every quiet trading day.
    """
    return spec.coverage_mode == "session_dense"


def _backfillable(spec: DatasetSpec) -> bool:
    """Whether ``cne backfill`` will accept this dataset at all.

    Same gate the CLI applies: a snapshot dataset can only be replayed when a
    dedicated historical source is registered for it.
    """
    # ``snapshot_only`` is an explicit data-contract boundary: replaying a
    # current-state page against an older date would manufacture point-in-time
    # values. Keep this guard here (rather than only in the CLI) so every
    # caller of verify_lake receives the same honest repairability flag.
    if history_mode_for(spec) == "snapshot_only":
        return False
    return spec.fetch_semantics == "by_date" or spec.sources.backfill_source is not None


def _effective_anchor(spec: DatasetSpec, anchor: date) -> date:
    """The date this dataset can actually be current to.

    For a retired feed that is the last session it ever published — measuring
    it against today would report a permanent gap and offer a backfill that
    writes nothing, which is the same wrong answer twice.
    """
    retired = spec.source_retired_date
    if retired is not None and retired < anchor:
        return retired
    return anchor


def _nonempty_day_partition_dates(config: Config, spec: DatasetSpec) -> list[date]:
    """Return day partitions whose Parquet footer contains at least one row."""
    covered: list[date] = []
    partition_col = spec.partition_col
    for partition in dataset_partitions(config, spec.name, partition_col):
        if partition.start != partition.end:
            continue
        files = dataset_partition_files(config, spec.name, partition_col, partition.value)
        has_rows = False
        for path in files:
            try:
                if int(pq.ParquetFile(path).metadata.num_rows) > 0:
                    has_rows = True
                    break
            except (OSError, pa.ArrowException, ValueError) as exc:
                logger.warning(
                    "verify: skipping unreadable file %s of %s: %s",
                    path,
                    spec.name,
                    exc,
                )
        if has_rows:
            covered.append(partition.start)
    return covered


def _covered_days(config: Config, spec: DatasetSpec) -> list[date]:
    """Session dates present on disk for a dense dataset.

    Read from directory names plus Parquet footers rather than scanning rows:
    an interior-gap check that had to decode 6,000 parquet files to answer
    would not be run.
    Coarser dense layouts (for example yearly ``index_bars``) fall back to a
    date-column-only scan; sparse datasets intentionally return no dates here.
    """
    if spec.partition_col is None or not _is_daily_by_date(spec):
        return []
    if spec.name in {"market_breadth", "industry_index"}:
        return _complete_derived_days(config, spec)
    if spec.name != "daily_bars" and spec.partition_granularity == "day":
        partitions = dataset_partitions(config, spec.name, spec.partition_col)
        if partitions and not dataset_loose_files(config, spec.name):
            if catalog_published(config, spec.name) is None:
                return _nonempty_day_partition_dates(config, spec)
            # Catalog partition labels are the distinct dates that hold rows.
            return [partition.start for partition in partitions if partition.start == partition.end]
    if not has_dataset(config, spec.name):
        return []
    return _scanned_covered_days(config, spec)


def _scanned_covered_days(config: Config, spec: DatasetSpec) -> list[date]:
    """Dates present in a dense dataset, one partition at a time, cached.

    The key of every dense dataset includes its partition column, so a date's
    rows — and the dedupe that decides whether ``daily_bars`` traded that day —
    never span partitions. Decoding all 19M daily bars on every compact (~6 s)
    is therefore the same answer as decoding only the partitions whose files
    changed; see ``storage.partition_cache``.
    """

    from cnequity.domain.canonical import dedupe_lazy_by_primary_key
    from cnequity.query.parquet_scan import _scan_parquet_paths
    from cnequity.storage.partition_cache import cached_partition_values

    store = published(config, spec.name)
    partitions = {group.key: list(group.files) for group in store.groups}
    if store.from_catalog and not store.unique_keys:
        # A key's rows can sit in several catalog files; dedupe needs them together.
        partitions = {"": store.files}
    column = spec.partition_col
    traded_only = spec.name == "daily_bars"

    def dates_in(files: list) -> list[str]:
        lf = _scan_parquet_paths(files, hive=False)
        names = set(lf.collect_schema().names())
        if column not in names:
            return []
        if traded_only:
            if {"symbol", "trade_date"} <= names:
                lf = dedupe_lazy_by_primary_key(lf, "daily_bars")
            if "volume" in names:
                lf = lf.filter((pl.col("volume") > 0) | pl.col("volume").is_null())
        values = lf.select(column).drop_nulls().unique().collect()[column].to_list()
        return sorted(value.isoformat() for value in values)

    answers = cached_partition_values(
        config.meta_root, store.root, f"covered_days-{spec.name}", partitions, dates_in
    )
    return sorted({date.fromisoformat(day) for days in answers.values() for day in days})


def _complete_derived_days(config: Config, spec: DatasetSpec) -> list[date]:
    """Return dates whose derived primary groups are structurally complete."""
    if not has_dataset(config, spec.name):
        return []
    lf = scan_dataset(config, spec.name, partition_col=spec.partition_col, hive=False)
    names = set(lf.collect_schema().names())
    if spec.name == "market_breadth":
        required = {"trade_date", "metric_id", "value"}
        if not required.issubset(names):
            return []
        valid = (
            pl.col("metric_id").is_in(
                [
                    "advance_count",
                    "decline_count",
                    "flat_count",
                    "limit_up_count",
                    "limit_down_count",
                    "advance_ratio",
                    "total_count",
                ]
            )
            & pl.col("value").is_not_null()
        )
        return sorted(
            lf.group_by("trade_date")
            .agg(
                pl.col("metric_id").filter(valid).n_unique().alias("metric_count"),
                pl.col("metric_id").filter(valid).len().alias("valid_row_count"),
                pl.len().alias("row_count"),
            )
            .filter(
                (pl.col("metric_count") == 7)
                & (pl.col("valid_row_count") == 7)
                & (pl.col("row_count") == 7)
            )
            .collect(engine="streaming")["trade_date"]
            .to_list()
        )
    required = {
        "trade_date",
        "industry_code",
        "level",
        "weighting",
        "n_members",
        "n_priced",
        "n_excluded",
    }
    if not required.issubset(names):
        return []
    groups = (
        lf.group_by("trade_date", "industry_code", "level")
        .agg(
            pl.col("weighting").n_unique().alias("weighting_count"),
            pl.len().alias("row_count"),
        )
        .filter((pl.col("weighting_count") != 2) | (pl.col("row_count") != 2))
        .select("trade_date")
        .unique()
    )
    all_days = lf.select("trade_date").drop_nulls().unique().collect(engine="streaming")
    if all_days.is_empty():
        return []
    incomplete = set(groups.collect(engine="streaming")["trade_date"].to_list())
    return sorted(day for day in all_days["trade_date"].to_list() if day not in incomplete)


def _trading_days(config: Config, start: date, end: date) -> list[date]:
    from cnequity.query.calendar import list_trading_dates

    if start > end:
        return []
    return list_trading_dates(config, start, end)


def last_contiguous_dense_date(
    config: Config,
    spec: DatasetSpec,
    *,
    start: date | None = None,
) -> date | None:
    """Newest session before the first hole in a dense dataset's span.

    A raw maximum is not a safe incremental watermark: if a fetch lands on
    Monday and Wednesday but misses Tuesday, starting the next fetch after
    Wednesday makes Tuesday permanently invisible. Return the last session in
    the continuous prefix instead. ``start`` allows a dataset whose legacy
    history predates its reliable incremental source to establish that prefix
    from the source's operational baseline. Sparse datasets deliberately return
    ``None`` because a missing session is not evidence of a defect there.
    """
    if not _is_daily_by_date(spec):
        return None
    days = _covered_days(config, spec)
    if not days:
        return None
    first = max(min(days), start) if start is not None else min(days)
    if first > max(days):
        return None
    expected = _trading_days(config, first, max(days))
    present = {day for day in days if day >= first}
    for index, session in enumerate(expected):
        if session not in present:
            return expected[index - 1] if index else None
    return expected[-1] if expected else None


def verify_dataset(
    config: Config,
    spec: DatasetSpec,
    *,
    anchor: date,
    watermark: date | None,
) -> list[Gap]:
    """Coverage gaps for one dataset. Read-only."""
    gaps: list[Gap] = []
    repairable = _backfillable(spec)
    anchor = _effective_anchor(spec, anchor)

    if not has_dataset(config, spec.name):
        # An optional dataset with nothing in it is a configuration choice, not
        # a gap — minute bars are off by default and saying otherwise every run
        # is how a report gets ignored.
        if spec.required:
            gaps.append(
                Gap(
                    dataset=spec.name,
                    kind="empty",
                    detail="no rows at all",
                    repairable=repairable,
                )
            )
        return gaps

    try:
        days = _covered_days(config, spec)
    except (OSError, pl.exceptions.PolarsError, ValueError) as exc:
        logger.warning("verify: %s is not readable: %s", spec.name, exc)
        gaps.append(
            Gap(
                dataset=spec.name,
                kind="unreadable",
                detail=f"published data could not be read: {exc}",
                repairable=False,
            )
        )
        return gaps
    first = min(days) if days else None
    last = max(days) if days else None

    # --- stale head ---------------------------------------------------------
    # An event dataset is also as fresh as the last clean look at its source.
    mark = freshness_mark(config, spec.name, watermark or last)
    if mark is not None and is_stale(spec.name, mark, anchor, config):
        gaps.append(
            Gap(
                dataset=spec.name,
                kind="stale",
                detail=(
                    f"freshest {mark.isoformat()} vs anchor {anchor.isoformat()} "
                    f"(tolerance {spec.max_staleness_days} "
                    f"{'trading sessions' if staleness_counts_trading_sessions(spec.name) else 'calendar days'})"
                ),
                repairable=repairable,
                start=mark,
                end=anchor,
            )
        )

    if not days:
        return gaps

    # --- interior holes -----------------------------------------------------
    # Only from where the source still serves: a hole older than that is one
    # no backfill can fill, so reporting it as repairable would be false
    # (imported minute history sits there; see `cne import minute-bars`).
    floor = spec.earliest_available(anchor)
    hole_start = max(first, floor) if floor is not None and first is not None else first
    if _is_daily_by_date(spec) and hole_start is not None and last is not None:
        present = set(days)
        expected = _trading_days(config, hole_start, last)
        missing = [d for d in expected if d not in present]
        if missing:
            gaps.append(
                Gap(
                    dataset=spec.name,
                    kind="interior",
                    detail=(
                        f"{len(missing)} trading day(s) inside "
                        f"{first.isoformat()}..{last.isoformat()} have no partition"
                    ),
                    repairable=repairable,
                    start=min(missing),
                    end=max(missing),
                    missing_days=len(missing),
                    sample=tuple(missing[:_MAX_GAP_SAMPLE]),
                )
            )

    # --- shallow history ----------------------------------------------------
    # Only against what the *source* would serve. Reporting "you could have
    # 2001" for a dataset whose vendor keeps 95 sessions would be noise, and
    # `earliest_available` is exactly that limit.
    if repairable and floor is not None and first is not None and first > floor:
        gaps.append(
            Gap(
                dataset=spec.name,
                kind="shallow",
                detail=(
                    f"starts {first.isoformat()}; the source serves back to ~{floor.isoformat()}"
                ),
                repairable=True,
                start=floor,
                end=first,
            )
        )

    return gaps


def verify_lake(
    config: Config,
    *,
    anchor: date,
    datasets: list[str] | None = None,
) -> list[Gap]:
    """Coverage gaps across the lake, ordered by dataset name. Read-only."""
    names = datasets or sorted(DATASETS)
    out: list[Gap] = []
    for name in names:
        spec = DATASETS.get(name)
        if spec is None:
            logger.warning("verify: unknown dataset %r; skipping", name)
            continue
        if not is_dataset_enabled(name, config):
            logger.info("verify: %s is disabled in config; skipping coverage checks", name)
            continue
        watermark = covered_through(config, name) if spec.watermark else None
        out.extend(verify_dataset(config, spec, anchor=anchor, watermark=watermark))
    return out


def max_published_date(config: Config, dataset: str, partition_col: str) -> date | None:
    """Freshest date the published rows hold, for the watermark.

    Reads the column rather than trusting the partition name: under month/year
    granularity a ``trade_date=2026`` partition says nothing about how far into
    the year the data goes, and taking the period start as the watermark would
    rewind it by up to a year and re-fetch everything since.
    """
    from cnequity.query.catalog_read import column_bounds
    from cnequity.query.parquet_scan import has_dataset, scan_dataset

    if not has_dataset(config, dataset):
        return None
    found = column_bounds(config, dataset, partition_col)
    if found is not None:
        return found[1]
    scan = scan_dataset(config, dataset)
    if partition_col not in scan.collect_schema().names():
        return None
    return scan.select(pl.col(partition_col).max()).collect().item()


def watermark_date(config: Config, dataset: str, partition_col: str) -> date | None:
    """Freshest date that is safe to claim as covered.

    For ``valuation_metrics`` a sparse tip (partial baostock refill at 20% of
    bars) must not advance the watermark — walk back to the last dense day.
    For session-dense datasets, also stop before the first interior trading-day
    hole so the next incremental window retries the missing session instead of
    starting after the raw maximum.
    """
    if dataset == "valuation_metrics":
        from cnequity.quality.cross_checks import last_dense_valuation_date

        dense = last_dense_valuation_date(config)
        if dense is not None:
            return dense
        # Once daily bars exist, an undense valuation tip is not a safe
        # watermark. Falling back to its raw maximum would let a partial
        # snapshot make the next incremental run start after an unobserved
        # valuation day. A bars-less first run has no independent universe to
        # reconcile against, so it may still establish an initial watermark.

        if has_dataset(config, "daily_bars"):
            return None
        # No dense day yet — fall through to raw max so a brand-new lake can
        # still establish a watermark from its first complete EM snapshot.
    from cnequity.domain.datasets import DATASETS

    spec = DATASETS.get(dataset)
    if spec is not None and spec.coverage_mode == "session_dense":
        if dataset in ("index_bars", "daily_bars"):
            # THS supplies legacy index history before the reliable TDX daily
            # source begins. The old history contains source/calendar holes
            # (for example 1991 Saturdays), which must remain audit findings
            # but must not pin the live incremental watermark in 2000. Delisted
            # recovery likewise lands lone 1990s stock histories (000508.SZ
            # pinned daily_bars at 1993-09-16).
            from cnequity.domain.datasets import BACKFILL_START

            return last_contiguous_dense_date(config, spec, start=BACKFILL_START)
        # A hole older than what the source serves cannot be fetched again, so
        # it must not pin the watermark: imported minute history followed by a
        # gap would otherwise send every run back over the whole horizon.
        from cnequity.domain.market_time import shanghai_today

        return last_contiguous_dense_date(
            config, spec, start=spec.earliest_available(shanghai_today())
        )
    return max_published_date(config, dataset, partition_col)


def last_published_day(config, dataset: str) -> date | None:
    """The market day *dataset*'s latest revision was published on, from the catalog.

    A live snapshot covers the day it was captured; this is that day without
    ``meta/state``'s ``last_snapshot_date``.
    """
    from cnequity.quality.planned_coverage import MARKET_ZONE, last_written
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.catalog_cache import reading

    root = lake_root(config)
    if not (root / CATALOG_FILE).exists():
        return None
    from equitylake_core import coverage as cov

    with reading(root) as catalog:
        cache_key = (str(root), catalog.snapshot(), dataset)
        if cache_key in _PUBLISHED_DAY:
            return _PUBLISHED_DAY[cache_key]
        stored = _load_published_day(root, cache_key)
        if stored is not _PUBLISHED_DAY_MISS:
            _PUBLISHED_DAY[cache_key] = stored
            return stored
        # A capture that found nothing new publishes no revision but is
        # recorded as a refresh in ``_attempts``.
        moments = [last_written(catalog).get(dataset)]
        moments += cov.attempted(catalog, dataset)["at"].to_list()
    latest = max((moment for moment in moments if moment is not None), default=None)
    value = latest.astimezone(MARKET_ZONE).date() if latest is not None else None
    if len(_PUBLISHED_DAY) > 256:
        _PUBLISHED_DAY.clear()
    _PUBLISHED_DAY[cache_key] = value
    _save_published_day(root, cache_key, value)
    return value


_PUBLISHED_DAY_MISS = object()
_PUBLISHED_DAY: dict[tuple, date | None] = {}
_PUBLISHED_DAY_DISK: dict[str, dict] = {}


def _published_day_disk(root) -> dict:
    from equitylake_core import snapshot_store

    key = str(root)
    found = _PUBLISHED_DAY_DISK.get(key)
    if found is None:
        stored = snapshot_store.load_any(root, "last_published_day")
        found = (
            dict(stored["items"])
            if isinstance(stored, dict)
            and stored.get("version") == 1
            and isinstance(stored.get("items"), dict)
            else {}
        )
        _PUBLISHED_DAY_DISK[key] = found
    return found


def _load_published_day(root, cache_key: tuple):
    stored = _published_day_disk(root)
    if cache_key not in stored:
        return _PUBLISHED_DAY_MISS
    value = stored[cache_key]
    if value is None:
        return None
    return date.fromisoformat(value) if isinstance(value, str) else _PUBLISHED_DAY_MISS


def _save_published_day(root, cache_key: tuple, value: date | None) -> None:
    from equitylake_core import snapshot_store

    payload = _published_day_disk(root)
    payload[cache_key] = None if value is None else value.isoformat()
    snapshot_store.save_any(root, "last_published_day", {"version": 1, "items": payload})


def covered_through(config, dataset: str) -> date | None:
    """The freshest date that is safe to call covered for *dataset*.

    The watermark, computed from the published rows; kept per process for a
    dataset revision and calendar revision.
    """
    key = _covered_key(config, dataset)
    if key is not None and key in _COVERED:
        return _COVERED[key]
    if key is not None:
        stored = _load_covered(config, key)
        if stored is not _COVERED_MISS:
            _COVERED[key] = stored
            return stored
    value = _covered_through(config, dataset)
    if key is not None:
        if len(_COVERED) >= 512:
            _COVERED.pop(next(iter(_COVERED)))
        _COVERED[key] = value
        _save_covered(config, key, value)
    return value


_COVERED_MISS = object()
_COVERED_DISK: dict[str, dict] = {}


def _covered_store(config):
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.catalog import CATALOG_FILE

    root = lake_root(config)
    return root if (root / CATALOG_FILE).is_file() else None


def _covered_disk(root) -> dict:
    from equitylake_core import snapshot_store

    key = str(root)
    found = _COVERED_DISK.get(key)
    if found is None:
        stored = snapshot_store.load_any(root, "covered_through")
        found = (
            dict(stored["items"])
            if isinstance(stored, dict)
            and stored.get("version") == 1
            and isinstance(stored.get("items"), dict)
            else {}
        )
        _COVERED_DISK[key] = found
    return found


def _load_covered(config, key: tuple):
    root = _covered_store(config)
    if root is None:
        return _COVERED_MISS
    stored = _covered_disk(root)
    if key not in stored:
        return _COVERED_MISS
    value = stored[key]
    if value is None:
        return None
    return date.fromisoformat(value) if isinstance(value, str) else _COVERED_MISS


def _save_covered(config, key: tuple, value: date | None) -> None:
    from equitylake_core import snapshot_store

    root = _covered_store(config)
    if root is None:
        return
    payload = _covered_disk(root)
    payload[key] = None if value is None else value.isoformat()
    snapshot_store.save_any(root, "covered_through", {"version": 1, "items": payload})


#: ``covered_through`` per (lake, dataset, its revision, the calendar's revision):
#: the answer moves only when one of them is published again.
_COVERED: dict[tuple, date | None] = {}


def _covered_key(config, dataset: str) -> tuple | None:
    from cnequity.storage.read_context import revision_store

    try:
        store = revision_store(config)
        own = store.revision_id(dataset)
        calendar = store.revision_id("trading_calendar")
        bars = store.revision_id("daily_bars") if dataset == "valuation_metrics" else None
    except (OSError, ValueError):
        return None
    if own is None or _is_snapshot(DATASETS.get(dataset)):
        # A snapshot's capture also moves with a refresh that publishes nothing.
        return None
    return (str(config.data_root), dataset, own, calendar, bars)


def _covered_through(config, dataset: str) -> date | None:
    from cnequity.domain.datasets import PARTITION_COLS, WATERMARK_SKIP

    spec = DATASETS.get(dataset)
    if _is_snapshot(spec):
        return last_published_day(config, dataset)
    column = PARTITION_COLS.get(dataset)
    if spec is not None and spec.layer == "derived":
        # A derive step that keeps a watermark (``spec.watermark``) keeps it off
        # the rows it publishes; the others never had one.
        column = column or spec.partition_col or spec.query_date_col
        return watermark_date(config, dataset, column) if column and spec.watermark else None
    if column is None or dataset in WATERMARK_SKIP:
        # Compaction never watermarked these (no partition column, or WATERMARK_SKIP):
        # their window has always been the default one, not a date off the rows.
        return None
    return watermark_date(config, dataset, column)


def _is_snapshot(spec) -> bool:
    return spec is not None and not spec.watermark and spec.fetch_semantics == "snapshot"
