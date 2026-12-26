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


def misses_session(config, row: dict, session: date) -> bool:
    """Whether a scheduled session snapshot, from a ``list_datasets()`` row, still lacks *session*.

    Stricter than :func:`is_stale`: the tolerance of a day says when a reader
    should worry, while a live page can only be asked again until the next
    session opens. A retired source, one this lake's history ends before, and
    a dataset that has never held a row are not missing anything.
    """
    dataset = row["dataset"]
    spec = DATASETS[dataset]
    if not freshness_owed(config, dataset):
        return False
    if not spec.watermark:
        # A rolling window has no session of its own; ``snapshot_date`` is when
        # it was last captured, ``coverage_end`` what older lakes hold.
        mark = row.get("snapshot_date") or row.get("coverage_end")
        return mark is None or mark < session
    if not row.get("has_data"):
        return False
    until = spec.source_retired_date or (getattr(config, "history_until", None) or {}).get(dataset)
    mark = freshness_mark(config, dataset, row.get("watermark") or row.get("coverage_end"))
    return mark is not None and mark < (session if until is None else min(session, until))


def freshness_state(
    dataset: str, mark, anchor, config=None, *, answered: Mapping[str, date] | None = None
) -> str:
    """``"fresh"``, ``"stale"``, ``"n/a"`` or ``"removed"``.

    ``"n/a"`` is a Tushare backfill dataset this lake does not update daily
    (see ``freshness_owed``). ``"removed"`` is ``removed_from_schedule``.
    """
    if removed_from_schedule(config, dataset):
        return "removed"
    if not freshness_owed(config, dataset):
        return "n/a"
    return "stale" if is_stale(dataset, mark, anchor, config, answered=answered) else "fresh"


def dataset_freshness(
    config, row: dict, anchor: date | None, *, answered: Mapping[str, date] | None = None
) -> str:
    """One dataset's freshness label, from a ``list_datasets()`` row.

    ``fresh`` / ``stale`` / ``removed`` (see ``freshness_state``), ``n/a`` for a
    dataset not judged daily, ``empty`` or ``no source`` for one with no rows
    (see ``empty_freshness_label``), ``retired`` for a source that stopped
    publishing at ``source_retired_date`` or the lake's ``history_until``, and ``sample`` for the synthetic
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
    state = freshness_state(dataset, mark, anchor, config, answered=answered)
    # The same for a source this lake says is gone (`[datasets.history_until]`):
    # current only while rows still arrive.
    until = (getattr(config, "history_until", None) or {}).get(dataset)
    if state == "fresh" and until is not None and mark is not None and mark >= until:
        seen = freshness_mark(config, dataset, mark, answered)
        if stale_between(dataset, seen, freshness_anchor(config, dataset, anchor)):
            return "retired"
    return state
