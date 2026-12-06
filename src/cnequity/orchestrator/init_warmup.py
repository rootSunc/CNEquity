"""Work a first build starts in the background while its phases run."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date

from cnequity.config import Config
from cnequity.orchestrator.init_phases import FACTOR_PREFETCH_PHASES, FACTOR_PREFETCH_STOP_PHASE


def with_factor_prefetch(config: Config, phases: list[str], trade_date: date) -> Iterator[str]:
    """Yield *phases*, warming the factor cache in the background meanwhile.

    Starts at the first bars or corporate-action phase and stops before the
    finalize phase, where the derive fetches whatever is still uncached.
    Stopped too when the loop ends early, breaks or raises.
    """
    from cnequity.derive.adj_factors import BackgroundFactorPrefetch

    prefetch = None
    try:
        for phase in phases:
            if phase == FACTOR_PREFETCH_STOP_PHASE and prefetch is not None:
                prefetch.stop()
                prefetch = None
            elif phase in FACTOR_PREFETCH_PHASES and prefetch is None:
                prefetch = BackgroundFactorPrefetch(config, trade_date).start()
            yield phase
    finally:
        if prefetch is not None:
            prefetch.stop()
