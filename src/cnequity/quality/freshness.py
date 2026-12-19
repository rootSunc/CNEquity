"""Whether a dataset in a real lake is due, not just by the registry's rule.

``domain.datasets.stale_between`` is the registry's tolerance rule and stays
pure. Judging a lake also needs two facts only the lake and the schedule hold:

* the last clean look at the source (the coverage ledger's answers): an event
  dataset's newest row is its newest event, and a quiet window has none;
* the schedule's cadence (``orchestrator/cadence.py``): a history dataset a
  weekly group fetches is due through that group's last session, not today.

``cne status --datasets`` and the dashboard both label datasets with
``dataset_freshness`` against ``orchestrator.run_window.current_anchor``. Each used to keep its own
copy, and the copies drifted: a retired source read ``retired`` in one and
``fresh`` in the other.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date

from cnequity.domain.datasets import (
    DATASETS,
    daily_freshness_owed,
    empty_freshness_label,
    is_dataset_enabled,
    removed_from_schedule,
    stale_between,
    tushare_backfill_dataset,
)
from cnequity.orchestrator.cadence import freshness_anchor
from cnequity.storage.key_checks import key_usable


def freshness_mark(
    config, dataset: str, mark: date | None, answered: Mapping[str, date] | None = None
) -> date | None:
    """The later of the data watermark and the last day the source answered cleanly.

    An event dataset's newest row is its newest event: a quiet window has
    none, so its watermark stops while the lake keeps asking. The days the
    source answered (empty, or with every row) are on the coverage ledger;
    *answered* is ``planned_coverage.last_answered_days`` already read by a
    caller judging many datasets.
    """
    from cnequity.quality.planned_coverage import last_answered

    if answered is not None:
        seen = answered.get(dataset)
    else:
        try:
            seen = last_answered(config, dataset)
        except (OSError, ValueError):
            seen = None
    if mark is None or seen is None:
        return mark or seen
    return max(mark, seen)


def freshness_owed(config, dataset: str) -> bool:
    """``daily_freshness_owed``, and for Tushare only while its key is known to work.

    Tushare is backfill-only by default. Its datasets are owed a daily update
    only when the daily run includes them (``[sources.tushare].daily`` or a
    schedule group listing the step) and the last key check passed: a key that
    was refused, or never confirmed, cannot be counted on to update anything.
    The verdict comes from ``cnequity.storage.key_checks``.
    """
    if not daily_freshness_owed(config, dataset):
        return False
    if config is not None and tushare_backfill_dataset(dataset):
        return key_usable(config, "tushare")
    return True


def kept_current(config, dataset: str) -> bool:
    """Whether this lake keeps *dataset* up to date: enabled, scheduled, its source usable.

    The datasets whose owed cells are worth fetching unasked. A disabled
    capture, a step the config took out of its schedule, and a Tushare
    dataset without a working key and a daily opt-in still owe cells to the
    planner, but nothing on this host is meant to fill them going forward:
    ``cne backfill`` and a scope job that names them still do.
    """
    from cnequity.domain.datasets import is_dataset_enabled, removed_from_schedule

    return (
        is_dataset_enabled(dataset, config)
        and not removed_from_schedule(config, dataset)
        and freshness_owed(config, dataset)
    )


def is_stale(
    dataset: str, mark, anchor, config=None, *, answered: Mapping[str, date] | None = None
) -> bool:
    """Whether *dataset* lags in this lake (see the module docstring).

    *answered* is passed on to :func:`freshness_mark`.
    """
    if mark is None or anchor is None:
        return False
    if not freshness_owed(config, dataset):
        return False
    if config is not None and not removed_from_schedule(config, dataset):
        mark = freshness_mark(config, dataset, mark, answered)
        anchor = freshness_anchor(config, dataset, anchor)
    return stale_between(dataset, mark, anchor, config)


def freshness_state(dataset: str, mark, anchor, config=None) -> str:
    """``"fresh"``, ``"stale"``, ``"n/a"`` or ``"removed"``.

    ``"n/a"`` is a Tushare backfill dataset this lake does not update daily
    (see ``freshness_owed``). ``"removed"`` is ``removed_from_schedule``.
    """
    if removed_from_schedule(config, dataset):
        return "removed"
    if not freshness_owed(config, dataset):
        return "n/a"
    return "stale" if is_stale(dataset, mark, anchor, config) else "fresh"


def dataset_freshness(config, row: dict, anchor: date | None) -> str:
    """One dataset's freshness label, from a ``list_datasets()`` row.

    ``fresh`` / ``stale`` / ``removed`` (see ``freshness_state``), ``n/a`` for a
    dataset not judged daily, ``empty`` or ``no source`` for one with no rows
    (see ``empty_freshness_label``), ``retired`` for a source that stopped
    publishing at ``source_retired_date``, and ``sample`` for the synthetic
    rows of a sample lake, whose dates mean nothing.
    """
    dataset = row["dataset"]
    profile = getattr(config, "lake_profile", None)
    if profile == "sample":
        return "sample" if row["has_data"] else "n/a"
    # A demo lake leaves most of the registry empty on purpose; calling those
    # empty-and-required painted a first-run lake red.
    if profile == "demo" and not row["has_data"]:
        return "n/a"
    # Optional Tushare backfills are not a daily obligation. Judged before the
    # empty label so a default install does not list them as sourceless.
    if not freshness_owed(config, dataset):
        return "n/a"
    if not row["has_data"]:
        return empty_freshness_label(dataset)
    if not is_dataset_enabled(dataset, config):
        return "n/a"
    # Datasets keyed by report_period have no daily watermark to judge.
    if not row["watermarked"]:
        return "n/a"
    mark = row["watermark"] or row["coverage_end"]
    # A retired source has nothing further to publish, so it is not stale, but
    # calling a 2024 watermark "fresh" reads as current data.
    spec = DATASETS.get(dataset)
    retired = getattr(spec, "source_retired_date", None) if spec else None
    if retired is not None and mark is not None and mark >= retired:
        return "retired"
    return freshness_state(dataset, mark, anchor, config)
