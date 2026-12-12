"""Audit findings have one shape and one severity scale (`equitylake_core.findings`)."""

from __future__ import annotations

import pytest

from equitylake_core.findings import SEVERITIES, FindingError, checked_findings, finding


def test_finding_refuses_what_the_gate_cannot_judge():
    built = finding(dataset="daily_bars", check="x", severity="warning", message="m", rows=3)
    assert built == {
        "dataset": "daily_bars",
        "check": "x",
        "severity": "warning",
        "message": "m",
        "rows": 3,
    }
    for bad in (
        {"severity": "critical", "check": "x", "message": "m"},
        {"severity": "error", "check": "", "message": "m"},
        {"severity": "error", "check": "x", "message": ""},
    ):
        with pytest.raises(FindingError):
            finding(dataset="daily_bars", **bad)
    assert SEVERITIES == ("error", "warning", "info")


def test_the_audit_boundary_raises_on_a_bad_scale_and_names_a_silent_finding():
    with pytest.raises(FindingError, match="severity"):
        checked_findings([{"dataset": "d", "check": "x", "severity": "fatal", "message": "m"}])
    with pytest.raises(FindingError, match="check name"):
        checked_findings([{"dataset": "d", "severity": "info", "message": "m"}])
    (filled,) = checked_findings([{"dataset": "d", "check": "x", "severity": "info"}])
    assert filled["message"] == "x"
