"""Work a first build starts in the background while its phases run."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from datetime import date
from typing import TypeVar

from cnequity.config import Config
from cnequity.orchestrator.init_phases import INIT_PHASE_STEPS

T = TypeVar("T")

#: Steps that open the prefetch: the factors are fetched while they run.
FACTOR_PREFETCH_FROM = frozenset({"daily_bars", "corporate_actions"})
#: The step that takes over: it fetches whatever the prefetch has not cached.
FACTOR_PREFETCH_UNTIL = "derive_adj_factors"


def with_factor_prefetch(
    config: Config,
    units: Iterable[T],
    trade_date: date,
    steps_of: Callable[[T], Iterable[str]] = lambda phase: INIT_PHASE_STEPS.get(phase, []),
) -> Iterator[T]:
    """Yield *units* (phases by default), warming the factor cache in the background meanwhile.

    Starts before the first unit that runs a ``FACTOR_PREFETCH_FROM`` step and
    stops before the one that runs ``FACTOR_PREFETCH_UNTIL``. Stopped too when
    the loop ends early, breaks or raises.
    """
    from cnequity.derive.adj_factors import BackgroundFactorPrefetch

    prefetch = None
    try:
        for unit in units:
            steps = set(steps_of(unit))
            if FACTOR_PREFETCH_UNTIL in steps:
                if prefetch is not None:
                    prefetch.stop()
                    prefetch = None
            elif steps & FACTOR_PREFETCH_FROM and prefetch is None:
                prefetch = BackgroundFactorPrefetch(config, trade_date).start()
            yield unit
    finally:
        if prefetch is not None:
            prefetch.stop()
