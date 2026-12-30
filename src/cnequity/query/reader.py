"""Python read API — load curated datasets with adjustment, universe, and PIT filters."""

from __future__ import annotations

import functools
import logging
import os
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Literal

import polars as pl

from cnequity.config import Config, load_config
from cnequity.domain.canonical import (
    authoritative_rows_only,
    dedupe_by_primary_key,
    pit_canonical_rows,
)
from cnequity.domain.core_registry import core_spec
from cnequity.domain.datasets import (
    DATASETS,
    curated_dataset_names,
    derived_dataset_names,
    pit_dataset_names,
)
from cnequity.domain.pit import (
    PIT_STORAGE_COLUMNS,
    PitMode,
    classify_pit_rows,
    normalize_pit_storage_columns,
    retain_pit_vintages,
)
from cnequity.domain.schemas import DATASET_SCHEMAS, PRIMARY_KEYS, validate_dataframe
from cnequity.domain.symbols import lake_symbols, spell_symbol
from cnequity.query.market import (
    LakeRead,
    market_adjustment,
    market_read_scope,
    unpublished_rows,
)
from cnequity.query.parquet_scan import (
    has_dataset,
    partition_col_for_dataset,
    scan_dataset,
    scan_published,
)
from cnequity.storage.read_cache import MISS, ReadCache
from cnequity.storage.read_context import ReadContext
from equitylake_core import adjust as core_adjust
from equitylake_core.catalog import pinned_snapshots
from equitylake_core.market import AdjustmentUnavailable, Read, Scope
from equitylake_core.read import latest as core_latest

logger = logging.getLogger(__name__)

AdjustType = Literal["qfq", "hfq", "total_return", "split_only"]
UniverseType = Literal["all_a_sh_sz"]
#: A profile name, or the market's own profile object.
UniverseProfileLike = str | object
RevisionRef = int | str
RevisionSelection = RevisionRef | Mapping[str, RevisionRef]

# All derived from the DatasetSpec registry (domain/datasets.py).
CURATED_DATASETS = curated_dataset_names()
DERIVED_DATASETS = derived_dataset_names()
DATE_COLUMNS: dict[str, str] = {
    name: spec.query_date_col for name, spec in DATASETS.items() if spec.query_date_col is not None
}
PIT_DATASETS = pit_dataset_names()
# Datasets carrying per-share prices that adj_factors can adjust. Intraday
# datasets come from the registry so a new frequency is adjustable the day it
# is registered. Index levels are not per-share prices and must never be
# multiplied by stock adjustment factors.
# trade_ticks is listed by name rather than inherited from
# intraday_dataset_names(): it deliberately carries no `intraday_frequency`
# (see its DatasetSpec), but its prices still cross ex-dividend dates and a
# comparison spanning one would otherwise see a gap that is not a price move.
# The stored 15m/30m/60m resamples are unadjusted per-share prices too.
#: Datasets ``adjust=`` applies to (``ReadRules.adjustable``).
ADJUSTABLE_DATASETS = frozenset(name for name, spec in DATASETS.items() if spec.read.adjustable)


class ReaderError(ValueError):
    """Raised when load() arguments or dataset state are invalid."""


class MissingAdjustmentError(ReaderError):
    """An exact adjusted read needs factors absent from the available lake."""


def _merge_revision_selection(
    revision: RevisionSelection | None,
    revision_map: Mapping[str, RevisionRef] | None,
) -> RevisionSelection | None:
    """Combine the scalar compatibility argument with an explicit map.

    A scalar revision historically identified the dataset being loaded.  An
    adjusted read touches a second independently versioned dataset, however,
    so treating that same integer as ``adj_factors`` is incorrect.  Callers
    can pin each dataset with ``revision={"daily_bars": 7,
    "adj_factors": 12}`` (or the ``revision_map=`` alias); retaining a scalar
    here keeps old unadjusted reads source-compatible.
    """

    if revision_map is None:
        return revision
    if revision is None:
        return dict(revision_map)
    if isinstance(revision, Mapping):
        merged = dict(revision)
        overlap = set(merged) & set(revision_map)
        for key in overlap:
            if merged[key] != revision_map[key]:
                raise ReaderError(f"revision and revision_map disagree for dataset {key!r}")
        merged.update(revision_map)
        return merged
    # A scalar is the legacy selection for the primary dataset.  Keep it in a
    # distinguished key so a revision map can add (for example) the factor
    # vintage without accidentally applying the scalar to every dataset.
    merged = dict(revision_map)
    merged.setdefault("__primary__", revision)
    return merged


def _revision_for_dataset(
    selection: RevisionSelection | None,
    dataset: str,
    *,
    fallback_primary: bool = True,
) -> RevisionRef | None:
    """Resolve one dataset's revision from a scalar or per-dataset map."""

    if selection is None:
        return None
    if not isinstance(selection, Mapping):
        return selection
    # Accept both the compact map and a serialized research-manifest shape.
    nested = selection.get("datasets")
    if isinstance(nested, Mapping) and dataset in nested:
        return nested[dataset]
    if dataset in selection:
        return selection[dataset]
    wildcard = selection.get("*")
    if wildcard is not None and not isinstance(wildcard, Mapping):
        return wildcard
    global_selection = selection.get("global")
    if isinstance(global_selection, Mapping) and dataset in global_selection:
        return global_selection[dataset]
    if global_selection is not None and not isinstance(global_selection, Mapping):
        return global_selection
    if fallback_primary and dataset != "__primary__":
        return selection.get("__primary__")
    return None


def _parse_date(value: str | date | None) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.utcoffset() is None:
            raise ReaderError("datetime arguments must include a time zone offset")
        return value
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


def resolve_config(
    *,
    config: Config | str | Path | None = None,
    data_root: str | Path | None = None,
) -> Config:
    if isinstance(config, (str, os.PathLike)):
        # The path `--config` takes, as the configuration guide promises for `config=`.
        path = Path(config).expanduser()
        if not path.is_file():
            raise ReaderError(f"config not found: {path}")
        return load_config(path)
    if config is not None:
        return config
    if data_root is not None:
        return Config(data_root=Path(data_root).expanduser().resolve())
    # The same lookup as the CLI, so `load()` in a notebook opened from any
    # directory reads the lake `cne` commands update.
    from cnequity.config.locate import (
        PROJECT_CONFIG,
        config_from_environment,
        find_config,
        find_trial_config,
        user_config_path,
    )

    path = config_from_environment() or find_config()
    if path is not None:
        return load_config(path)
    # Named, never opened: a notebook must not compute on five symbols, or on
    # synthetic prices, because a trial lake happened to be in its directory.
    trial = find_trial_config()
    hint = (
        f'. A {trial[0]} lake is here: pass config="{trial[1].as_posix()}" to read it'
        if trial
        else ""
    )
    raise ReaderError(
        "No config found: pass config= or data_root=, set CNE_CONFIG, or create "
        f"{PROJECT_CONFIG.as_posix()} or {user_config_path()} (`cne init` writes the latter){hint}"
    )


def _missing_dataset_message(dataset: str, root, config) -> str:
    """Say what is absent and what fills it.

    The path alone answers "is it there" and nothing else, which is the wrong
    half for the most common way to meet this error: `load(..., adjust="hfq")`
    on a lake that has bars but no factors yet, where the missing dataset is
    one the reader asked for rather than one the caller named.
    """
    from cnequity.research.packs import build_command

    remedy = build_command(dataset, config)
    # The lake reads no folder: naming one sends the reader looking at a
    # directory that does not decide anything.
    del root
    return (
        f"no parquet data for dataset {dataset!r} in this lake (data_root={config.data_root}); "
        f"build it with `{remedy}`"
    )


def _dataset_root(config: Config, dataset: str) -> Path:
    from cnequity.read_trace import note

    note(dataset)
    if dataset in DERIVED_DATASETS:
        return config.derived_root / dataset
    if dataset in CURATED_DATASETS:
        return config.curated_root / dataset
    raise ReaderError(f"unknown dataset {dataset!r}")


def _day_has_traded_bar(config: Config, dataset: str, day: date) -> bool:
    """Whether one session of *dataset* contains a real print.

    Coverage only needs the first and last such session. Opening every
    partition footer to answer that question is what made the dashboard's
    first paint scan the whole price history.
    """
    try:
        found = (
            scan_dataset(
                config,
                dataset,
                partition_col=DATASETS[dataset].partition_col,
                start=day,
                end=day,
                traded_only=True,
            )
            .limit(1)
            .collect()
        )
    except FileNotFoundError:
        return False
    return found.height > 0


def _catalog_coverage_bounds(config: Config, dataset: str) -> tuple[date | None, date | None]:
    """Return truthful catalog bounds without scanning non-date columns.

    Day partitions encode their exact coverage in the directory name. Coarser
    or mixed date partitions do not: ``trade_date=2026`` may contain only the
    first week of the year. For those layouts, read only the registered date
    column so the catalog cannot turn a partial current period into a fresh
    dataset. Report-period partitions intentionally retain their period bounds
    because ``coverage_start``/``coverage_end`` describe the report periods for
    those datasets, not their announcement dates.
    """
    spec = DATASETS[dataset]
    if not has_dataset(config, dataset) or spec.partition_col is None:
        return None, None
    from cnequity.storage.catalog_bridge import lake_root

    key = _coverage_key(config, dataset)
    if key is not None:
        cached = _COVERAGE_KEPT.get(lake_root(config), dataset, key)
        if cached is not MISS:
            return cached
    bounds = _compute_coverage_bounds(config, dataset, spec)
    if key is not None:
        _COVERAGE_KEPT.put(lake_root(config), dataset, key, bounds)
    return bounds


_COVERAGE_KEPT = ReadCache("coverage_bounds")
_COVERAGE_VERSION = 1


def _coverage_key(config: Config, dataset: str) -> tuple | None:
    from cnequity.storage.read_context import revision_store

    try:
        revision = revision_store(config).revision_id(dataset)
    except (OSError, ValueError):
        return None
    if revision is None:
        return None
    return (str(config.data_root), dataset, revision, _COVERAGE_VERSION)


def _compute_coverage_bounds(config: Config, dataset: str, spec) -> tuple[date | None, date | None]:
    from cnequity.query.parquet_scan import dataset_loose_files, dataset_partitions

    root_files = dataset_loose_files(config, dataset)
    # Month and year coverage is the real date span, not the period name.
    # Listing every partition first scanned merged files the bounds never used.
    needs_partitions = (
        bool(root_files)
        or spec.partition_granularity
        in {
            "day",
            "quarter",
        }
        or spec.query_date_col != spec.partition_col
        or spec.read.coverage_traded_only
    )
    parts = dataset_partitions(config, dataset, spec.partition_col) if needs_partitions else []
    if parts and spec.partition_granularity == "quarter" and not root_files:
        return parts[0].start, parts[-1].end
    if parts and spec.query_date_col != spec.partition_col and not root_files:
        return parts[0].start, parts[-1].end
    if parts and all(part.start == part.end for part in parts) and not root_files:
        if not spec.read.coverage_traded_only:
            return parts[0].start, parts[-1].end
        # An empty or all-zero day must not extend coverage, but the days in
        # between are not needed to name the two endpoints.
        start = next(
            (part.start for part in parts if _day_has_traded_bar(config, dataset, part.start)),
            None,
        )
        if start is None:
            return None, None
        end = next(
            (
                part.start
                for part in reversed(parts)
                if _day_has_traded_bar(config, dataset, part.start)
            ),
            None,
        )
        return start, end

    date_col = spec.query_date_col
    if date_col is None:
        return None, None
    if not spec.read.coverage_traded_only:
        from cnequity.query.catalog_read import column_bounds

        found = column_bounds(config, dataset, date_col)
        if found is not None:
            start, end = found
            if spec.read.coverage_end_contiguous:
                from cnequity.quality.verify import last_contiguous_dense_date

                safe_end = last_contiguous_dense_date(config, spec)
                if safe_end is not None:
                    return start, min(end, safe_end)
            return start, end
    try:
        day_hive = bool(parts and all(part.start == part.end for part in parts) and not root_files)
        lf = scan_dataset(
            config,
            dataset,
            partition_col=spec.partition_col,
            hive=day_hive,
            traded_only=spec.read.coverage_traded_only,
        )
        if date_col not in lf.collect_schema().names():
            return None, None
        bounds = (
            lf.select(
                pl.col(date_col).min().alias("_catalog_min"),
                pl.col(date_col).max().alias("_catalog_max"),
            )
            .collect()
            .row(0)
        )
    except FileNotFoundError:
        return None, None
    if spec.read.coverage_end_contiguous and bounds[1] is not None:
        from cnequity.quality.verify import last_contiguous_dense_date

        safe_end = last_contiguous_dense_date(config, spec)
        if safe_end is not None:
            return bounds[0], min(bounds[1], safe_end)
    return bounds[0], bounds[1]


def _preview_can_answer(dataset: str, symbols, revision, read_context) -> bool:
    """Finished symbols are readable on the live lake, not on a pinned revision.

    ``load`` always captures the current committed roots. That capture is not a
    historical pin; a pin arrives as ``revision``.
    """
    del read_context
    return unpublished_rows(dataset) is not None and bool(symbols) and revision is None


def _with_unpublished_rows(
    config: Config,
    df: pl.DataFrame,
    *,
    dataset: str,
    symbols: list[str] | None,
    start: date | None,
    end: date | None,
    revision: RevisionRef | None,
    read_context: ReadContext | None,
) -> pl.DataFrame:
    """Add finished, not-yet-published rows for an explicit symbol list.

    A sweep can publish the whole market in one compact. Until then, a dataset
    that registered ``unpublished_rows`` is readable for symbols the caller
    names, when no revision is pinned. Adjusted columns still need published
    factors.
    """
    if not _preview_can_answer(dataset, symbols, revision, read_context):
        return df
    have: set[str] = set()
    if not df.is_empty() and "symbol" in df.columns:
        have = set(df.get_column("symbol").to_list())
    missing = [symbol for symbol in symbols or [] if symbol not in have]
    if not missing:
        return df
    extra = unpublished_rows(dataset)(config, missing, start, end)
    if extra.is_empty():
        return df
    if df.is_empty():
        return extra
    return pl.concat([df, extra], how="diagonal_relaxed")


def _read_dataset(
    config: Config,
    dataset: str,
    *,
    start: date | None = None,
    end: date | None = None,
    symbols: list[str] | None = None,
    items: list[str] | None = None,
    scope: Scope | None = None,
    revision: RevisionRef | None = None,
    read_context: ReadContext | None = None,
    include_otc: bool = True,
) -> pl.DataFrame:
    root = _dataset_root(config, dataset)
    # A read context already pins the revision *revision* asked for.
    pinned = None if read_context is not None else revision
    published = has_dataset(config, dataset, revision=pinned, context=read_context)
    if not published and not _preview_can_answer(dataset, symbols, revision, read_context):
        raise ReaderError(_missing_dataset_message(dataset, root, config))

    partition_col = DATE_COLUMNS.get(dataset) or partition_col_for_dataset(dataset)
    df = pl.DataFrame()
    unique_keys = False
    if published:
        try:
            # A read context pins one revision per dataset; it is read as pinned.
            scanned, unique_keys = scan_published(
                config,
                dataset,
                revision=pinned,
                context=read_context,
                partition_col=partition_col,
                start=start,
                end=end,
                symbols=symbols,
            )
            # Part of the key, so no row left out here could decide one kept.
            if items and "item_code" in PRIMARY_KEYS.get(dataset, []):
                scanned = scanned.filter(pl.col("item_code").is_in(items))
            df = scanned.collect(engine="streaming")
        except FileNotFoundError as exc:
            raise ReaderError(_missing_dataset_message(dataset, root, config)) from exc
    before_preview = df
    df = _with_unpublished_rows(
        config,
        df,
        dataset=dataset,
        symbols=symbols,
        start=start,
        end=end,
        revision=revision,
        read_context=read_context,
    )
    previewed = df is not before_preview
    if df.is_empty() and not published:
        raise ReaderError(_missing_dataset_message(dataset, root, config))
    if scope is not None or not include_otc:
        df = market_read_scope().apply(
            df, dataset, scope, include_otc, LakeRead(config, read_context)
        )

    if dataset in DATASET_SCHEMAS:
        # Bitemporal PIT columns are an additive, optional storage contract.
        # ``validate_dataframe`` carries them through when the frame already
        # has them, so normalising first is enough: a file written before the
        # columns existed gains them here, a current one keeps what it stores.
        # This used to split them out and ``hstack`` them back on, because
        # validation dropped every unregistered column.
        if dataset in PIT_DATASETS:
            df = normalize_pit_storage_columns(df, dataset)
        df = validate_dataframe(df, dataset)
        if dataset in PIT_DATASETS:
            return retain_pit_vintages(df, dataset)
        if unique_keys and not previewed:
            # The catalog already holds one row per key: nothing to dedupe.
            return authoritative_rows_only(df, dataset)
        return dedupe_by_primary_key(df, dataset)
    return df


def _apply_date_range(
    df: pl.DataFrame,
    dataset: str,
    start: date | None,
    end: date | None,
) -> pl.DataFrame:
    col = DATE_COLUMNS.get(dataset)
    if col is None or col not in df.columns or df.is_empty():
        return df
    if start is not None:
        df = df.filter(pl.col(col) >= start)
    if end is not None:
        df = df.filter(pl.col(col) <= end)
    return df


def _quarter_label(value: date) -> str:
    """Map a calendar boundary to the report-period label it intersects."""
    quarter = (value.month - 1) // 3 + 1
    return f"{value.year}Q{quarter}"


def _apply_pit_date_range(
    df: pl.DataFrame,
    dataset: str,
    start: date | None,
    end: date | None,
) -> pl.DataFrame:
    """Apply ``start``/``end`` to PIT rows without comparing dates to strings."""
    if df.is_empty() or (start is None and end is None):
        return df
    column = DATE_COLUMNS.get(dataset)
    if column is None or column not in df.columns:
        return df
    dtype = df.schema[column]
    if dtype == pl.String:
        if not DATASETS[dataset].read.quarter_label_dates:
            raise ReaderError(
                f"{dataset}: start/end cannot filter non-temporal date column {column!r}"
            )
        if start is not None:
            df = df.filter(pl.col(column) >= _quarter_label(start))
        if end is not None:
            df = df.filter(pl.col(column) <= _quarter_label(end))
        return df
    if dtype not in (pl.Date, pl.Datetime):
        raise ReaderError(f"{dataset}: unsupported date-column type for {column!r}: {dtype}")
    return _apply_date_range(df, dataset, start, end)


def pit_scan_window(
    dataset: str,
    start: date | None,
    end: date | None,
    as_of: date | None,
    *,
    all_vintages: bool = False,
) -> tuple[date | None, date | None]:
    """The partitions a PIT ``load()`` must scan for its result not to change.

    The result is collapsed to the vintage current on ``as_of`` before
    ``start``/``end`` apply, so pruning is safe only where every vintage of a
    fact lies in the same window. When the date column is part of the fact's
    key (``report_period``, ``record_date``) all its vintages share it. When it
    is ``announce_date`` a later vintage may land after ``end``, but never
    after ``as_of``: nothing announced later is visible. Any other layout is
    read whole.
    """
    column = DATE_COLUMNS.get(dataset)
    if column is None or DATASETS[dataset].partition_col != column:
        return None, None
    if column in PRIMARY_KEYS.get(dataset, []) and column != "announce_date":
        return start, end
    if column == "announce_date":
        if all_vintages and end is not None and as_of is not None:
            return start, min(end, as_of)
        return start, as_of
    return None, None


def _requested_symbols(dataset: str, symbols: str | Sequence[str] | None) -> list[str] | None:
    """*symbols* as *dataset* spells them; an unrecognised one raises instead of matching nothing."""
    if not symbols:
        return None
    kind = "index" if dataset == "index_bars" else None
    if DATASETS[dataset].read.foreign_symbols:
        queries = [symbols] if isinstance(symbols, str) else symbols
        return [spell_symbol(query, kind=kind) or query for query in queries]
    try:
        return lake_symbols(symbols, kind=kind)
    except ValueError as exc:
        raise ReaderError(str(exc)) from None


def _apply_symbol_filter(df: pl.DataFrame, symbols: list[str] | None) -> pl.DataFrame:
    if not symbols or df.is_empty() or "symbol" not in df.columns:
        return df
    return df.filter(pl.col("symbol").is_in(symbols))


def _market_read(
    config: Config, read_context: ReadContext, selection: RevisionSelection | None
) -> Read:
    """The lake as a market sees it while answering this load (``market.Read``).

    A scalar revision belongs to the primary dataset. Every other dataset has
    its own revision sequence; absent an explicit map it reads its current
    committed generation rather than interpreting (say) daily revision 7 as
    factor revision 7. Research callers can pin each one explicitly.
    """

    def read(
        dataset: str,
        *,
        start: date | None = None,
        end: date | None = None,
        symbols: list[str] | None = None,
        missing_ok: bool = False,
    ) -> pl.DataFrame:
        revision = (
            _revision_for_dataset(selection, dataset, fallback_primary=False)
            if isinstance(selection, Mapping)
            else None
        )
        try:
            return _read_dataset(
                config,
                dataset,
                start=start,
                end=end,
                symbols=symbols,
                revision=revision,
                read_context=read_context,
            )
        except ReaderError:
            if missing_ok:
                return pl.DataFrame()
            raise

    return read


def _apply_adjustment(
    dataset: str,
    bars: pl.DataFrame,
    adjust: AdjustType,
    start: date | None,
    end: date | None,
    read: Read,
    *,
    strict_adj: bool = False,
) -> pl.DataFrame:
    # Historical factor diagnostics are advisory and belong to the read
    # receipt (load_with_receipt, MCP, serve), not to every adjusted load.
    spec = core_spec(dataset)
    try:
        return core_adjust.apply(
            bars,
            market_adjustment(),
            adjust,
            prices=spec.prices,
            time=spec.time or "trade_date",
            start=start,
            end=end,
            read=read,
            strict=strict_adj,
        )
    except core_adjust.AdjustmentMissing as exc:
        raise MissingAdjustmentError(str(exc)) from None
    except (AdjustmentUnavailable, ValueError) as exc:
        raise ReaderError(str(exc)) from None


def _apply_pit_filters(
    df: pl.DataFrame,
    dataset: str,
    *,
    as_of: date,
    items: list[str] | None,
    all_vintages: bool,
    pit_mode: PitMode,
) -> pl.DataFrame:
    try:
        df = classify_pit_rows(
            df,
            dataset,
            as_of=as_of,
            pit_mode=pit_mode,
        )
    except ValueError as exc:
        raise ReaderError(str(exc)) from exc
    if items and "item_code" in df.columns:
        df = df.filter(pl.col("item_code").is_in(items))
    if df.is_empty():
        return df
    # Several sources' copies of one announced version are not vintages: keep
    # the one the dataset's canonical rule picks among the rows visible on
    # as_of (evidence class, then the later observation, then source priority).
    df = pit_canonical_rows(df, dataset, history=all_vintages)
    if all_vintages or df.is_empty():
        return df

    # announce_date is in the PK, so a restated fact keeps both its original and
    # its revised row. Filtering alone would return every vintage announced on or
    # before as_of and silently double-count the fact; collapse to the one that
    # was current on that date: the latest announcement.
    spec = core_spec(dataset)
    if not spec.fact or not all(c in df.columns for c in spec.fact):
        return df
    return core_latest(df.lazy(), spec, "announce_date").collect()


def read_dependencies(
    dataset: str,
    config: Config,
    *,
    adjust: str | None = None,
    scope: Scope | None = None,
    include_otc: bool = False,
) -> set[str]:
    """Every dataset a :func:`load` of *dataset* with these options reads.

    The market's interfaces say what adjustment and scoping read, so a receipt
    pins the same set the read uses.
    """
    dependencies = {dataset}
    spec = DATASETS.get(dataset)
    if spec is not None and spec.read.read_also is not None:
        dependencies.add(spec.read.read_also.dataset)
    if adjust and dataset in ADJUSTABLE_DATASETS:
        dependencies.update(market_adjustment().inputs(adjust))
    dependencies.update(
        market_read_scope().inputs(dataset, scope, include_otc, LakeRead(config, None))
    )
    return dependencies


def _one_snapshot(read):
    """Run *read* against one catalog snapshot.

    A single read asks for the latest snapshot about two dozen times, each a
    catalog query; pinned, it asks once and every part of the read agrees.
    """

    @functools.wraps(read)
    def pinned(*args, **kwargs):
        with pinned_snapshots():
            return read(*args, **kwargs)

    return pinned


@_one_snapshot
def load(
    dataset: str,
    *,
    start: str | date | None = None,
    end: str | date | None = None,
    adjust: AdjustType | None = None,
    universe: UniverseType | None = None,
    profile: UniverseProfileLike | None = None,
    as_of: str | date | None = None,
    items: list[str] | None = None,
    symbols: str | Sequence[str] | None = None,
    strict_adj: bool = False,
    strict_universe: bool = False,
    all_vintages: bool = False,
    pit_mode: PitMode | None = None,
    config: Config | str | Path | None = None,
    data_root: str | Path | None = None,
    revision: RevisionSelection | None = None,
    revision_map: Mapping[str, RevisionRef] | None = None,
    include_otc: bool = False,
    columns: Sequence[str] | None = None,
    sort: bool = True,
) -> pl.DataFrame:
    """Load a curated dataset with optional adjustment, universe, and PIT filters.

    Parameters
    ----------
    dataset:
        Curated dataset name (e.g. ``daily_bars``, ``financial_statement_items``).
    start, end:
        Inclusive date window on the dataset's primary date column.
    adjust:
        ``qfq`` or ``hfq`` — joins stored ``hfq`` ``adj_factors`` and adds
        ``adj_open`` … ``adj_close`` plus ``adj_is_exact``. ``qfq`` is derived
        at query time as ``hfq_factor / hfq_anchor`` (anchor = latest bar date
        in scope); only ``hfq`` is persisted.
        ``total_return`` (``daily_bars`` only) — hfq plus fund cash
        distributions reinvested at the close before each ex-date. A stock's
        hfq already reinvests dividends, so stocks read the same as ``hfq``;
        a fund's hfq adjusts unit splits only. Its level equals hfq on each
        fund's first bar in scope, so compare returns, not levels, across
        queries with different starts. hfq and qfq keep their meaning.
    include_otc:
        ``daily_bars`` / ``adj_factors`` only. A Beijing security's rows from
        before its exchange start — the later of its listing date and the NEEQ
        select tier's opening, 2020-07-27 — are NEEQ over-the-counter quotes
        under different trading rules, and are left out unless this is
        ``True``. Shanghai and Shenzhen rows are never affected.
    universe:
        ``all_a_sh_sz`` — drop unlisted/delisted rows per day via
        ``instruments``, and drop ST/suspended rows when ``trading_status`` has
        data for that day, over the explicitly named Shanghai/Shenzhen subset;
        North Exchange symbols are excluded. Use it only when that scope is
        intentional and record the exclusion in the research manifest. For all
        three exchanges pass ``profile="legacy_all_a"`` (the former
        ``universe="all_a"``, removed in 0.25.0) or a versioned profile.
        CDRs (SH 689xxx, e.g. 689009.SH) are excluded: they are depositary
        receipts with no adj-factor source coverage; query them via ``symbols=``
        without a universe if needed. Only valid for ``daily_bars``; passing it
        to any other dataset raises ``ReaderError``.

        **Limitation:** ST/suspension filtering is only research-safe when the
        requested window has complete ``trading_status`` rows and a versioned
        historical ST evidence receipt. Dates before that evidence coverage
        are not filtered in permissive mode; strict research reads fail closed.
    profile:
        Explicit versioned :class:`cnequity.domain.UniverseProfile` name (or
        object). Profiles bind exchange/board, CDR/ETF, ST/suspension,
        delisting and PIT-evidence rules and persist a stable ``scope_hash``.
        A strict profile enables strict evidence checks even when
        ``strict_universe`` is omitted.
    as_of:
        Point-in-time date for ``financial_statement_items``. Keeps only facts
        announced on or before this date, and — because a restatement stores a
        second vintage of the same fact rather than overwriting the first —
        returns the vintage that was current on that date.
        For ``index_constituents``, selects each index's latest whole retained
        snapshot on or before this date; never backdates future membership.
    items:
        ``item_code`` filter for ``financial_statement_items``.
    all_vintages:
        Return every vintage announced on or before ``as_of`` instead of only
        the one current then. For studying revisions (a restatement's size and
        direction is itself a signal); not for cross-sectional screens, where
        multiple vintages of one fact would double-count it.
    pit_mode:
        ``"strict"`` keeps only vintages whose source disclosure,
        publication/availability, and lake observation are all provably no
        later than ``as_of``. Rows from the current historical backfill are
        reconstructed and are excluded. ``"best_effort"`` keeps those rows
        for exploratory work and adds ``pit_is_exact=False``/
        ``pit_quality="reconstructed"``. Omitting the mode (or passing None)
        selects best-effort, including history collected after ``as_of``.
        Choose strict explicitly when the research needs evidence the lake
        held on that date, and record the mode in research manifests.
    symbols:
        Restrict to these symbols when the dataset has a ``symbol`` column: one
        or a list. ``600519`` and ``sh600519`` are read as ``600519.SH``; in
        ``index_bars`` a bare code is an index. Anything else without an exchange
        suffix raises ``ReaderError``.
    strict_universe:
        If true, a supported ``universe`` raises when instruments, daily
        trading-status coverage, or versioned historical ST evidence is missing
        for the requested scope. Use it for research reads; the default remains
        permissive for exploratory queries.
    config, data_root:
        Lake location: a loaded ``Config`` or the path of a config file for
        *config*, the lake folder for *data_root*. When omitted, ``CNE_CONFIG``, then ``configs/cnequity.toml``
        under the working directory, then the per-user config.
        Raises ``ReaderError`` if config or dataset parquet files are missing.
    revision:
        Committed revision number/id for the primary dataset, or a mapping
        of dataset names to revisions. A scalar does not pin dependencies.
    revision_map:
        Per-dataset revisions for data and its dependencies (factors,
        instruments, trading status, calendar). Each required generation is
        selected once for this load; unspecified dependencies select current.
        Missing explicit versions fail closed. Quality receipts, operator
        configuration and software versions are not pinned by this map.
    """
    cfg = resolve_config(config=config, data_root=data_root)
    with read_scope(config=cfg):
        revision_selection = _merge_revision_selection(revision, revision_map)
        read_scope_rules = market_read_scope()
        scope = read_scope_rules.resolve(universe, profile, strict_universe)
        if dataset not in CURATED_DATASETS | DERIVED_DATASETS:
            raise ReaderError(f"unknown dataset {dataset!r}")
        symbols = _requested_symbols(dataset, symbols)
        effective_pit_mode: PitMode = "best_effort" if pit_mode is None else pit_mode
        if effective_pit_mode not in ("strict", "published", "best_effort"):
            raise ReaderError(
                f"unsupported pit_mode {pit_mode!r}; use 'strict', 'published', or 'best_effort'"
            )

        spec = DATASETS[dataset]
        if scope is not None and not spec.read.universe_filter:
            supported = ", ".join(n for n, s in DATASETS.items() if s.read.universe_filter)
            raise ReaderError(
                f"universe filter applies to {supported} only; it is not supported for {dataset}"
            )
        if adjust and spec.read.adjust_refusal:
            raise ReaderError(spec.read.adjust_refusal)
        if adjust and dataset not in ADJUSTABLE_DATASETS:
            raise ReaderError(f"adjust={adjust!r} is not supported for {dataset}")
        if adjust == "total_return" and not spec.read.total_return:
            supported = ", ".join(n for n, s in DATASETS.items() if s.read.total_return)
            raise ReaderError(f"adjust='total_return' applies to {supported} only")

        start_d = _parse_date(start)
        end_d = _parse_date(end)
        as_of_d = _parse_date(as_of)
        if as_of_d is not None and dataset not in PIT_DATASETS and spec.read.as_of_rows is None:
            raise ReaderError(f"{dataset} does not support as_of= point-in-time queries")

        dependencies = read_dependencies(
            dataset, cfg, adjust=adjust, scope=scope, include_otc=include_otc
        )
        selected_revisions = {
            name: (
                _revision_for_dataset(revision_selection, name, fallback_primary=name == dataset)
                if name == dataset or isinstance(revision_selection, Mapping)
                else None
            )
            for name in dependencies
        }
        read_context = ReadContext.capture(cfg, dependencies, selected_revisions)
        from cnequity.storage.research_inputs import validate_research_policies

        validate_research_policies(cfg, dependencies, scope.name if scope else None)

        if dataset in PIT_DATASETS:
            if as_of_d is None:
                raise ReaderError(f"{dataset} requires as_of= for point-in-time queries")
            # Every later step scales with what is scanned: an unwindowed read of
            # one financial_statement_items quarter held 5.9 GB for 161k rows.
            scan_start, scan_end = pit_scan_window(
                dataset, start_d, end_d, as_of_d, all_vintages=all_vintages
            )
            df = _read_dataset(
                cfg,
                dataset,
                start=scan_start,
                end=scan_end,
                symbols=symbols,
                items=items,
                revision=_revision_for_dataset(revision_selection, dataset),
                read_context=read_context,
            )
            df = _apply_pit_filters(
                df,
                dataset,
                as_of=as_of_d,
                items=items,
                all_vintages=all_vintages,
                pit_mode=effective_pit_mode,
            )
            df = _apply_pit_date_range(df, dataset, start_d, end_d)
            df = _apply_symbol_filter(df, symbols)
            # The rest of the key breaks ties. Several top holders share one
            # announce_date and symbol, and their order otherwise followed the scan.
            leading = ("announce_date", "symbol", "report_period", "item_code")
            tie_break = [
                c for c in (*PRIMARY_KEYS.get(dataset, []), "revision_id") if c not in leading
            ]
            sort_cols = [c for c in (*leading, *tie_break) if c in df.columns]
            if sort and sort_cols:
                df = df.sort(sort_cols)
            if columns is not None:
                wanted = list(columns)
                missing = [c for c in wanted if c not in df.columns]
                if missing:
                    raise ReaderError(f"{dataset} has no column(s) {', '.join(missing)}")
                df = df.select(wanted)
            return df

        if (also := spec.read.read_also) is not None:
            frames: list[pl.DataFrame] = []
            if has_dataset(cfg, also.dataset, context=read_context):
                other = _read_dataset(
                    cfg, also.dataset, start=start_d, end=end_d, read_context=read_context
                )
                if not other.is_empty():
                    frames.append(also.rows(other))
            if has_dataset(cfg, dataset, context=read_context):
                frames.append(
                    _read_dataset(cfg, dataset, start=start_d, end=end_d, read_context=read_context)
                )
            if not frames:
                raise ReaderError(
                    f"{dataset} has no legacy revision or {also.dataset} canonical data"
                )
            df = dedupe_by_primary_key(pl.concat(frames, how="diagonal_relaxed"), dataset)
        else:
            df = _read_dataset(
                cfg,
                dataset,
                start=start_d,
                end=end_d,
                symbols=symbols,
                scope=scope,
                revision=_revision_for_dataset(revision_selection, dataset),
                read_context=read_context,
                include_otc=include_otc,
            )
        # load() refused a scope above unless the dataset takes a universe filter.
        if scope is not None:
            read_scope_rules.verify(df, dataset, scope, LakeRead(cfg, read_context))

        if spec.read.as_of_rows is not None and as_of_d is not None:
            df = spec.read.as_of_rows(df, as_of_d)

        # Intraday datasets join on (symbol, trade_date) like the daily bars do: a
        # corporate action applies to a whole session, so every bar in a day shares
        # that day's factor. Intraday prices are stored unadjusted for the same
        # reason daily ones are — the factor series can be recomputed, a price
        # written adjusted cannot be undone.
        if adjust and dataset in ADJUSTABLE_DATASETS:
            df = _apply_adjustment(
                dataset,
                df,
                adjust,
                start_d,
                end_d,
                _market_read(cfg, read_context, revision_selection),
                strict_adj=strict_adj,
            )

        # Intraday rows sort by symbol then timestamp: trade_date alone would leave
        # a session's 240 bars in whatever order the pages arrived, and grouping by
        # symbol first is what every resampling consumer wants.
        #
        # Transaction records need `tick_seq` rather than the timestamp, because
        # the timestamp has no seconds: sorting a session by `trade_time` leaves
        # the twenty records sharing a minute in file order, which is the one thing
        # this dataset exists to preserve.
        if "tick_seq" in df.columns:
            order = ("symbol", "trade_date", "tick_seq")
        elif "bar_time" in df.columns:
            order = ("symbol", "bar_time")
        else:
            order = (DATE_COLUMNS.get(dataset), "symbol")
        sort_cols = [c for c in order if c and c in df.columns]
        if sort and sort_cols:
            # The rest of the key breaks ties, so the order does not depend on
            # which files the rows came from or how they were scanned.
            sort_cols += [
                c for c in PRIMARY_KEYS.get(dataset, []) if c in df.columns and c not in sort_cols
            ]
            df = df.sort(sort_cols, nulls_last=True)
        if columns is not None:
            wanted = list(columns)
            missing = [c for c in wanted if c not in df.columns]
            if missing:
                raise ReaderError(f"{dataset} has no column(s) {', '.join(missing)}")
            df = df.select(wanted)
        return df


def read_scope(*, config: Config | None = None, data_root: str | Path | None = None):
    """Protect a lazy query from retention through its final collection."""
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.lock import lake_read

    return lake_read(lake_root(resolve_config(config=config, data_root=data_root)))


def scan(
    dataset: str,
    *,
    start: str | date | None = None,
    end: str | date | None = None,
    symbols: str | Sequence[str] | None = None,
    config: Config | None = None,
    data_root: str | Path | None = None,
    revision: RevisionSelection | None = None,
    revision_map: Mapping[str, RevisionRef] | None = None,
) -> pl.LazyFrame:
    """Return a LazyFrame over a dataset with hive partition pruning.

    Raw scan for heavy pipelines — no adjustment/universe/PIT semantics
    (use ``load`` for those); date window and symbol filters push down to
    the partition scan. Use :func:`read_scope` around both plan construction
    and collection when retention may run concurrently.
    """
    cfg = resolve_config(config=config, data_root=data_root)
    revision_selection = _merge_revision_selection(revision, revision_map)
    if dataset not in CURATED_DATASETS | DERIVED_DATASETS:
        raise ReaderError(f"unknown dataset {dataset!r}")
    symbols = _requested_symbols(dataset, symbols)
    pinned = _revision_for_dataset(revision_selection, dataset)
    if not has_dataset(cfg, dataset, revision=pinned):
        raise ReaderError(_missing_dataset_message(dataset, _dataset_root(cfg, dataset), cfg))
    return scan_dataset(
        cfg,
        dataset,
        revision=pinned,
        partition_col=DATE_COLUMNS.get(dataset) or partition_col_for_dataset(dataset),
        start=_parse_date(start),
        end=_parse_date(end),
        symbols=symbols,
    )


def dataset_coverage(
    dataset: str,
    *,
    config: Config | str | Path | None = None,
    data_root: str | Path | None = None,
) -> tuple[date, date] | None:
    """The first and last date *dataset* holds rows for, or ``None`` when it holds none.

    Read from the lake catalog's file statistics, so it costs the same however
    long the history is.
    """
    if dataset not in CURATED_DATASETS | DERIVED_DATASETS:
        raise ReaderError(f"unknown dataset {dataset!r}")
    column = DATE_COLUMNS.get(dataset)
    if column is None:
        raise ReaderError(f"dataset {dataset!r} has no date column")
    from cnequity.query.catalog_read import column_bounds

    cfg = resolve_config(config=config, data_root=data_root)
    if not has_dataset(cfg, dataset):
        return None
    if (bounds := column_bounds(cfg, dataset, column)) is not None:
        return bounds
    low, high = (
        scan(dataset, config=cfg)
        .select(pl.col(column).min().alias("low"), pl.col(column).max().alias("high"))
        .collect()
        .row(0)
    )
    return None if low is None else (low, high)


def dataset_schema(dataset: str) -> dict[str, pl.DataType]:
    """Column contract (polars dtypes) for a dataset."""
    if dataset not in DATASET_SCHEMAS:
        raise ReaderError(f"unknown dataset {dataset!r}")
    return dict(DATASET_SCHEMAS[dataset])


def _revision_identity(cfg, dataset: str) -> dict:
    """A dataset's current revision as the catalog records it (``dataset_state``)."""
    from cnequity.query.state import dataset_state

    try:
        state = dataset_state(dataset, config=cfg)
    except (OSError, ValueError):
        state = None
    return {
        "revision": None if state is None else state.revision,
        "revision_id": None if state is None else state.revision_id,
        "schema_version": None if state is None else state.schema_version,
        "contract_fingerprint": None if state is None else state.contract_fingerprint,
    }


def freshness_date(config: Config, dataset: str) -> date | None:
    """The date ``list_datasets`` judges a watermarked dataset's freshness by.

    Its watermark, else the end of its published coverage: the ``watermark``
    or ``coverage_end`` of its ``list_datasets`` row, computed without the
    rest of the inventory. A watermark that cannot be read falls back to the
    coverage, as it does there.
    """
    from cnequity.quality.verify import covered_through

    try:
        mark = covered_through(config, dataset)
    except (OSError, ValueError, pl.exceptions.PolarsError) as exc:
        logger.warning("coverage of %s is unreadable: %s", dataset, exc)
        mark = None
    if mark is not None:
        return mark
    try:
        return _catalog_coverage_bounds(config, dataset)[1]
    except (OSError, pl.exceptions.PolarsError, ValueError) as exc:
        logger.warning("catalog coverage unavailable for %s: %s", dataset, exc)
        return None


@_one_snapshot
def list_datasets(
    *,
    config: Config | None = None,
    data_root: str | Path | None = None,
) -> pl.DataFrame:
    """Catalog of all datasets: layer, history mode, coverage, and watermark.

    Uses hive partition directory names and ``meta/state`` watermarks — no
    parquet data is read, so this is cheap even on a 10-year lake.

    ``history_mode`` / ``backfill_source`` / ``coverage_start`` are the
    programmatic available-from contract for research consumers, and
    ``history_horizon_days`` is the ceiling on how far back that contract can
    ever reach (None = no source-imposed limit).
    """
    from cnequity.domain.datasets import history_mode_for, is_dataset_enabled

    cfg = resolve_config(config=config, data_root=data_root)
    cached = _cached_inventory(cfg)
    if cached is not None:
        return cached.clone()
    from cnequity.quality.verify import covered_through

    lost = _known_lost(cfg)
    rows = []
    for name, spec in sorted(DATASETS.items()):
        # One unreadable dataset must not take the whole catalog down. Its
        # watermark is unknown, not absent, so say so rather than show null.
        state_error = watermark = snapshot_date = None
        try:
            if spec.watermark:
                watermark = covered_through(cfg, name)
            elif spec.fetch_semantics == "snapshot":
                snapshot_date = covered_through(cfg, name)
        except (OSError, ValueError, pl.exceptions.PolarsError) as exc:
            logger.warning("coverage of %s is unreadable: %s", name, exc)
            state_error = f"{type(exc).__name__}: {exc}"
        # `load` reads both tables of a `read_also` dataset, so both count here.
        also = spec.read.read_also
        stored = [n for n in (name, also and also.dataset) if n and has_dataset(cfg, n)]
        has_data = bool(stored)
        first_part = last_part = None
        if has_data and spec.partition_col:
            try:
                bounds = [_catalog_coverage_bounds(cfg, part) for part in stored]
                first_part = min((first for first, _ in bounds if first), default=None)
                last_part = max((last for _, last in bounds if last), default=None)
            except (OSError, pl.exceptions.PolarsError, ValueError) as exc:
                # The quality audit owns the detailed unreadable-file finding.
                # Keep the catalog endpoint usable and avoid presenting a
                # fabricated coverage bound when a coarse/mixed partition is
                # damaged.
                logger.warning("catalog coverage unavailable for %s: %s", name, exc)
        rows.append(
            {
                "dataset": name,
                "layer": spec.layer,
                # How much the project stands behind it; a best_effort dataset
                # is enabled only when the config opts in.
                "support": spec.support,
                "enabled": is_dataset_enabled(name, cfg),
                "date_col": spec.query_date_col,
                "fetch_semantics": spec.fetch_semantics,
                "history_mode": history_mode_for(spec),
                "backfill_source": spec.sources.backfill_source,
                "pit_quality": spec.pit_quality,
                "pit_storage_columns": list(PIT_STORAGE_COLUMNS) if spec.pit else [],
                # None = unbounded. A number means the source itself serves only
                # that many trading days back, so anything earlier is
                # unreachable rather than merely un-backfilled.
                "history_horizon_days": spec.history_horizon_days,
                "pit": spec.pit,
                "has_data": has_data,
                "coverage_start": first_part,
                "coverage_end": last_part,
                "watermarked": spec.watermark,
                "watermark": watermark,
                # Snapshot-only feeds have no PIT watermark.  This capture
                # marker records when the rolling live window was last
                # observed so stale scheduling can recover a missed day
                # without pretending that a future event is historical data.
                "snapshot_date": snapshot_date,
                **_revision_identity(cfg, name),
                "state_error": state_error,
                # Cells recorded as no longer to be had (`cne repair mark-lost`),
                # with why: a known hole, not one a backfill will fill.
                "known_lost": lost.get(name),
            }
        )
    frame = pl.DataFrame(rows)
    _store_inventory(cfg, frame)
    return frame


#: Inventory kept for the catalog snapshot and the config flags that change it.
_INVENTORY: dict[tuple, pl.DataFrame] = {}
_INVENTORY_VERSION = 3


def _inventory_flags(cfg) -> tuple:
    from cnequity.domain.datasets import is_dataset_enabled

    return tuple((name, is_dataset_enabled(name, cfg)) for name in sorted(DATASETS))


def _inventory_identity(cfg):
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.catalog import CATALOG_FILE
    from equitylake_core.records import catalog_stamp

    root = lake_root(cfg)
    if not (root / CATALOG_FILE).is_file():
        return None, None, None
    stamp = catalog_stamp(root)
    try:
        info = (root / CATALOG_FILE).stat()
    except OSError:
        return None, None, None
    ident = (1, stamp, info.st_dev, info.st_ino)
    return root, stamp, ident


def _cached_inventory(cfg) -> pl.DataFrame | None:
    from equitylake_core import snapshot_store

    flags = _inventory_flags(cfg)
    root, snapshot, ident = _inventory_identity(cfg)
    if root is None or snapshot is None:
        return None
    memory = (str(root), snapshot, flags, _INVENTORY_VERSION)
    hit = _INVENTORY.get(memory)
    if hit is not None:
        return hit
    stored = snapshot_store.load(root, "list_datasets", ident)
    if snapshot_store.is_miss(stored):
        return None
    try:
        version, stored_flags, frame = stored
    except (TypeError, ValueError):
        return None
    if (
        version != _INVENTORY_VERSION
        or stored_flags != flags
        or not isinstance(frame, pl.DataFrame)
    ):
        return None
    _INVENTORY[memory] = frame
    return frame


def _store_inventory(cfg, frame: pl.DataFrame) -> None:
    from equitylake_core import snapshot_store

    flags = _inventory_flags(cfg)
    root, snapshot, ident = _inventory_identity(cfg)
    if root is None or snapshot is None:
        return
    if len(_INVENTORY) > 8:
        _INVENTORY.clear()
    _INVENTORY[(str(root), snapshot, flags, _INVENTORY_VERSION)] = frame
    snapshot_store.save(root, "list_datasets", ident, (_INVENTORY_VERSION, flags, frame))


def _known_lost(cfg) -> dict[str, str]:
    """Per dataset, its lost cells as one line per reason; ``{}`` when unreadable."""
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import coverage as cov
    from equitylake_core.catalog import CATALOG_FILE
    from equitylake_core.catalog_cache import reading

    root = lake_root(cfg)
    if not (root / CATALOG_FILE).is_file():
        return {}
    try:
        with reading(root) as catalog:
            cache_key = (str(root), catalog.snapshot())
            cached = _LOST.get(cache_key)
            if cached is not None:
                return dict(cached)
            stored = _load_lost(root, cache_key)
            if stored is not None:
                _LOST[cache_key] = stored
                return dict(stored)
            found = cov.lost_summary(catalog)
    except Exception as exc:  # noqa: BLE001 — an inventory column, not the inventory
        logger.warning("lost cells unreadable: %s", exc)
        return {}
    lines: dict[str, list[str]] = {}
    for row in found.iter_rows(named=True):
        lines.setdefault(row["dataset"], []).append(
            f"{row['first']}..{row['last']} ({row['cells']} cells): {row['reason'] or '?'}"
        )
    result = {name: "; ".join(items) for name, items in lines.items()}
    if len(_LOST) > 8:
        _LOST.clear()
    _LOST[cache_key] = result
    _save_lost(root, cache_key, result)
    return dict(result)


_LOST: dict[tuple, dict[str, str]] = {}


def _load_lost(root, cache_key: tuple) -> dict[str, str] | None:
    from equitylake_core import snapshot_store

    stored = snapshot_store.load_any(root, "lost_summary")
    if (
        snapshot_store.is_miss(stored)
        or not isinstance(stored, dict)
        or stored.get("version") != 1
        or stored.get("key") != cache_key
        or not isinstance(stored.get("items"), dict)
    ):
        return None
    return {str(name): str(text) for name, text in stored["items"].items()}


def _save_lost(root, cache_key: tuple, items: dict[str, str]) -> None:
    from equitylake_core import snapshot_store

    snapshot_store.save_any(root, "lost_summary", {"version": 1, "key": cache_key, "items": items})
