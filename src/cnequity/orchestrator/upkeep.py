"""Which datasets this lake keeps up to date on its own.

A dataset is kept current when its capture is enabled, its source usable
(``quality.freshness.freshness_owed``: Tushare needs a working key and the
daily opt-in), and something on the schedule writes it: a step in a daily or
events group, or in ``[[job.daily.waves]]``, that lists it among its outputs. One step may write several
datasets, and a dataset need not share its writer's name, so the outputs
the steps declare decide, not the names. Derived datasets are built by the finalize steps every update
runs after its groups, so only their switch counts.

The planner still owes cells of the others; ``cne backfill`` and a scope job
that names them fill those. What reads this is work nobody asked for: the
nightly retry of outstanding keys.
"""

from __future__ import annotations

from cnequity.domain.datasets import DATASETS, is_dataset_enabled


def scheduled_outputs(config) -> frozenset[str]:
    """Every dataset a step in the config's daily or events groups, or its daily waves, writes."""
    import cnequity.steps  # noqa: F401 — registration is the import
    from cnequity.orchestrator.registry import STEP_REGISTRY

    groups = [
        *(getattr(config, "schedule_groups", None) or {}).values(),
        *(getattr(config, "events_groups", None) or {}).values(),
        # What `cne run daily` without --group runs.
        *(getattr(config, "daily_waves", None) or []),
    ]
    steps = {step for group in groups for step in group.steps}
    return frozenset(
        dataset
        for step in steps
        if (entry := STEP_REGISTRY.get(step)) is not None
        for dataset in entry.outputs
    )


def kept_current(config, dataset: str, *, scheduled: frozenset[str] | None = None) -> bool:
    """Whether this lake keeps *dataset* up to date: enabled, scheduled, its source usable.

    *scheduled* is :func:`scheduled_outputs`, when the caller asks about many.
    """
    from cnequity.quality.freshness import freshness_owed

    spec = DATASETS.get(dataset)
    if spec is None or not is_dataset_enabled(dataset, config):
        return False
    if not freshness_owed(config, dataset):
        return False
    if spec.layer == "derived":
        return True
    return dataset in (scheduled_outputs(config) if scheduled is None else scheduled)
