"""The network half of `cne doctor --online`: is there a newer release, and do the sources answer.

Most setup failures reported so far were already fixed in a later release, and
most of the others were an unreachable source. `cne doctor` stays offline by
default; this asks both questions in one go, before a lake or a config exists.
"""

from __future__ import annotations

import re
import tempfile
from collections.abc import Callable
from pathlib import Path

from cnequity.config import Config
from cnequity.diagnostics.preflight import PreflightResult, run_init_preflight
from cnequity.diagnostics.report import Finding, Severity
from cnequity.diagnostics.source_health import STATUS_LABELS, ProbeResult, ProbeStatus
from cnequity.i18n import N_, Message

PYPI_URL = "https://pypi.org/pypi/cnequity/json"
PYPI_TIMEOUT_SECONDS = 8.0
#: A TDX scan in which every host fails takes about 20s; past this, say "no answer yet".
SOURCE_CEILING_SECONDS = 30.0

_RELEASE = re.compile(r"\d+(?:\.\d+)*")


def latest_release() -> str:
    """The newest release on PyPI. Raises when PyPI cannot be read."""
    import httpx

    reply = httpx.get(PYPI_URL, timeout=PYPI_TIMEOUT_SECONDS, follow_redirects=True)
    reply.raise_for_status()
    return str(reply.json()["info"]["version"])


def _numbers(version: str) -> tuple[int, ...]:
    found = _RELEASE.match(version)
    return tuple(int(part) for part in found.group().split(".")) if found else ()


def _version_finding(installed: str, fetch: Callable[[], str]) -> tuple[Finding, bool]:
    """The release check, and whether PyPI answered."""
    try:
        latest = fetch()
    except Exception as exc:  # noqa: BLE001 — not knowing the latest version is a result
        return (
            Finding(
                Severity.WARN,
                N_("Could not ask PyPI for the latest version"),
                detail=type(exc).__name__,
                fix="https://github.com/rootSunc/CNEquity/releases",
            ),
            False,
        )
    ours = _numbers(installed)
    if ours and ours < _numbers(latest):
        return (
            Finding(
                Severity.WARN,
                Message(N_("A newer version is out: %s (installed: %s)"), latest, installed),
                detail=N_("The problem you are looking at may already be fixed there."),
                fix="pip install -U cnequity\ncne upgrade --apply",
            ),
            True,
        )
    return Finding(Severity.OK, Message(N_("cnequity is up to date (%s)"), installed)), True


def _source_finding(result: ProbeResult, outcome: PreflightResult) -> Finding:
    label = Message(result.label)
    if result.key in outcome.undecided:
        return Finding(
            Severity.WARN,
            Message(N_("%s: no answer yet"), label),
            detail=N_("Slow, but no sign that it is unreachable. Try again in a moment."),
        )
    status = ProbeStatus(result.status)
    title = Message("%s: %s", label, Message(STATUS_LABELS[status]))
    if status in {ProbeStatus.OK, ProbeStatus.SKIPPED}:
        return Finding(Severity.OK, title)
    if result.key not in outcome.required:
        return Finding(
            Severity.WARN,
            title,
            detail=Message(
                N_("%s\nOnly the steps that use this source are affected; the lake still builds."),
                result.detail,
            ),
        )
    if status is ProbeStatus.EMPTY:
        fix = N_(
            "Not your network: TDX accepted the connection but sent no data. Upgrade cnequity, or report it at https://github.com/rootSunc/CNEquity/issues"
        )
    else:
        fix = N_(
            "Check the network or proxy (TCP port 7709 must be open; networks outside mainland China usually cannot reach TDX). To try cnequity offline: cne init --profile sample"
        )
    return Finding(
        Severity.ERROR,
        title,
        detail=Message(
            N_("%s\nThe security list and daily bars come from here; a lake cannot be built now."),
            result.detail,
        ),
        fix=fix,
    )


def online_findings(
    config: Config | None,
    installed: str,
    *,
    fetch: Callable[[], str] = latest_release,
    probe: Callable[..., PreflightResult] = run_init_preflight,
) -> list[Finding]:
    """The release check and the four source checks `cne init` starts with."""
    version, pypi_answered = _version_finding(installed, fetch)
    # Without a config, or on the synthetic sample lake (which turns TDX off), probe
    # with the defaults: the question is whether a real lake could be built here. The
    # rate limiter then keeps its records in a directory nobody uses.
    with tempfile.TemporaryDirectory(prefix="cne-doctor-", ignore_cleanup_errors=True) as scratch:
        real = config is not None and config.lake_profile != "sample" and not config.tdx_allow_mock
        outcome = probe(
            config if real else Config(data_root=Path(scratch)), ceiling=SOURCE_CEILING_SECONDS
        )
    if not pypi_answered and all(
        row.status in {ProbeStatus.DOWN.value, ProbeStatus.SKIPPED.value}
        or row.key in outcome.undecided
        for row in outcome.results
    ):
        return [
            Finding(
                Severity.ERROR,
                N_("This machine has no network connection: PyPI and every data source failed"),
                fix=N_(
                    "Check the network or proxy. To try cnequity offline: cne init --profile sample"
                ),
            )
        ]
    return [
        version,
        *(_source_finding(row, outcome) for row in outcome.results),
    ]
