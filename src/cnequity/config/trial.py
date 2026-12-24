"""The small lakes ``cne init --profile demo|sample`` writes: a few symbols, not a market."""

from __future__ import annotations

TRIAL_PROFILES = frozenset({"demo", "sample"})


def is_trial_lake(config) -> bool:
    """Whether *config*'s lake holds a handful of symbols on purpose."""
    return getattr(config, "lake_profile", None) in TRIAL_PROFILES


def refuses_daily_update(config) -> bool:
    """Whether the daily update turns *config* down: a trial lake nobody gave a schedule."""
    return (
        is_trial_lake(config)
        and not (getattr(config, "daily_waves", None) or [])
        and not getattr(config, "schedule_groups", None)
    )
