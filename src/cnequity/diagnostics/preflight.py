"""A few seconds of reachability checks before a whole-market `cne init`.

Without them an unreachable TDX host (an overseas exit, a proxy that drops
TCP 7709) surfaced only after minutes of connect retries inside the first
step, and a new user read that as a hang. The probes are the ones
`cne sources probe` runs, one request each, so a passing preflight costs the
sources nothing they would not see from the init itself.

TDX is the one the init cannot do without: the security list and the daily
bars both come from it. The exchange lists and EastMoney feed steps that
degrade on their own, so they are reported and never stop the run.
"""

from __future__ import annotations

import os
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

from cnequity.config import Config
from cnequity.diagnostics.source_health import (
    PROBES_BY_KEY,
    ProbeResult,
    ProbeStatus,
    SourceProbe,
    run_probe,
)
from cnequity.i18n import N_, Message

#: TDX first: the only probe whose failure stops the init.
REQUIRED_PROBES = ("tdx_protocol",)
INFORMATIONAL_PROBES = ("exchange_sse", "exchange_szse", "eastmoney_datacenter")

#: TDX stops the init only on evidence: every host failed to connect, or the
#: hosts connected and refused data. Slowness is not evidence. On a new lake
#: TDX answered in 2.5–6.3s in ten runs and 9s once, so any fixed deadline
#: stopped some init that would have run fine on a slow network. The probe's
#: own timeouts bound it (16 hosts, 8 at a time, 10s connect), and failing
#: hosts answer within about 20s. Past this ceiling the check stops waiting
#: and lets the init start, saying TDX gave no answer yet.
TDX_VERDICT_CEILING_SECONDS = 60.0
#: After this long the check says it is still waiting for TDX.
TDX_WAIT_NOTICE_SECONDS = 8.0
#: How long it waits for the informational probes. Their result never stops
#: the init, so a slow one is not worth holding a new user for.
INFORMATIONAL_BUDGET_SECONDS = 8.0

#: Set to any non-empty value to skip the check (offline machines, CI).
SKIP_ENV = "CNE_SKIP_PREFLIGHT"
# Exported by the test suite's network guard; a check that dials out would
# only trip it.
_TEST_GUARD_ENV = "CNE_TEST_NO_NETWORK"


@dataclass(frozen=True)
class PreflightResult:
    results: list[ProbeResult]
    required: tuple[str, ...]
    #: Required probes that gave no answer by the ceiling: no evidence either way.
    undecided: tuple[str, ...] = ()

    @property
    def failed_required(self) -> list[ProbeResult]:
        # Skipped means the config turned the source off, which is a choice.
        passing = {ProbeStatus.OK.value, ProbeStatus.SKIPPED.value}
        return [
            r
            for r in self.results
            if r.key in self.required and r.key not in self.undecided and r.status not in passing
        ]

    @property
    def ok(self) -> bool:
        return not self.failed_required


def preflight_skip_reason(config: Config, *, requested_skip: bool = False) -> str | None:
    """Why the check should not run here, or ``None`` when it should."""
    if requested_skip:
        return "--no-preflight"
    if os.environ.get(SKIP_ENV):
        return SKIP_ENV
    if os.environ.get(_TEST_GUARD_ENV):
        return "test network guard"
    if config.tdx_allow_mock:
        return "tdx_protocol.allow_mock"
    return None


def _timed_out(probe: SourceProbe, budget: float) -> ProbeResult:
    return ProbeResult(
        key=probe.key,
        label=probe.label,
        host=probe.host,
        powers=list(probe.powers),
        status=ProbeStatus.DOWN.value,
        latency_ms=None,
        detail=Message(N_("no response within %g seconds"), budget),
        note=probe.note,
        blast_radius=probe.blast_radius,
    )


def run_init_preflight(
    config: Config,
    *,
    ceiling: float = TDX_VERDICT_CEILING_SECONDS,
    informational_budget: float = INFORMATIONAL_BUDGET_SECONDS,
    notice_after: float = TDX_WAIT_NOTICE_SECONDS,
    on_wait: Callable[[], None] | None = None,
    probe_runner: Callable[[SourceProbe, Config], ProbeResult] = run_probe,
) -> PreflightResult:
    """Probe what the init needs, all at once, and wait for TDX's verdict.

    The informational probes get at most *informational_budget*; one still
    running then is reported as down. TDX is waited on until it answers, up to
    *ceiling*; *on_wait* is called once if that takes longer than
    *notice_after*. A probe still running is left to finish on a daemon thread.
    """
    probes = [PROBES_BY_KEY[key] for key in (*REQUIRED_PROBES, *INFORMATIONAL_PROBES)]
    finished: dict[str, ProbeResult] = {}

    def measure(probe: SourceProbe) -> None:
        finished[probe.key] = probe_runner(probe, config)

    threads = {
        probe.key: threading.Thread(
            target=measure, args=(probe,), name=f"preflight-{probe.key}", daemon=True
        )
        for probe in probes
    }
    started = time.monotonic()
    for thread in threads.values():
        thread.start()

    def wait(keys, until: float) -> None:
        for key in keys:
            threads[key].join(max(0.0, started + until - time.monotonic()))

    wait(INFORMATIONAL_PROBES, min(informational_budget, ceiling))
    wait(REQUIRED_PROBES, min(notice_after, ceiling))
    if on_wait is not None and any(threads[key].is_alive() for key in REQUIRED_PROBES):
        on_wait()
    wait(REQUIRED_PROBES, ceiling)
    undecided = tuple(key for key in REQUIRED_PROBES if key not in finished)
    budgets = {key: ceiling for key in REQUIRED_PROBES}
    return PreflightResult(
        results=[
            finished.get(probe.key)
            or _timed_out(probe, budgets.get(probe.key, min(informational_budget, ceiling)))
            for probe in probes
        ],
        required=REQUIRED_PROBES,
        undecided=undecided,
    )
