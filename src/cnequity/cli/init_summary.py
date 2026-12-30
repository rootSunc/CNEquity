"""What `cne init` says when it ends.

The full result is a machine record (phase receipts, per-batch outcomes,
fallback options) that ran to tens of thousands of lines for a full-market
lake. Printed raw it buried the one thing a first-time user needs: whether
the lake is usable and what to run next. That record is saved to a file;
the terminal gets the answer.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

from cnequity.cli._shared import python_path, shell_path
from cnequity.cli.demo import MCP_GUIDE_URL
from cnequity.domain.source_routes import source_enabled
from cnequity.i18n import N_, _

STEP_LABELS = {
    "instruments": N_("security master"),
    "trading_calendar": N_("trading calendar"),
    "corporate_actions": N_("corporate actions"),
    "daily_bars": N_("daily bars"),
    "index_bars": N_("index daily bars"),
    "trading_status": N_("trading status"),
    "compact": N_("publish to the lake"),
    "derive_adj_factors": N_("adjustment factors"),
    "derive_industry_index": N_("industry indices"),
    "audit": N_("quality audit"),
    "trading_status_derive": N_("suspension derivation"),
}


def save_init_result(log_dir: Path, result: dict) -> Path | None:
    """Keep the full machine result next to the run's log; never fail over it."""
    path = Path(log_dir) / f"cne-init-{result.get('run_id', 'unknown')}.json"
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(result, indent=2, ensure_ascii=False, default=str), encoding="utf-8"
        )
    except OSError:
        return None
    return path


def _label(step: str) -> str:
    name = STEP_LABELS.get(step)
    return _("{name} ({step})").format(name=_(name), step=step) if name else step


#: Reasons a re-run alone does not fix: the program or its config, not a source.
_FAULTS = frozenset(
    {"execution_error", "computation_failure", "invariant_violation", "configuration_error"}
)
_CAUSE_CHARS = 200
ISSUES_URL = "https://github.com/rootSunc/CNEquity/issues"


def _why(cause: dict) -> str:
    text = str(cause.get("message") or "").strip()
    first = text.splitlines()[0] if text else str(cause.get("reason") or "")
    return first if len(first) <= _CAUSE_CHARS else first[: _CAUSE_CHARS - 1] + "…"


def _what_to_do(causes: list[dict], *, resume: str, config_arg: str) -> list[str]:
    """The next step for the kind of failure this was; a source outage is only one of them."""
    reasons = {str(cause.get("reason")) for cause in causes}
    doctor = f"cne doctor --online{config_arg}"
    if reasons & _FAULTS:
        return [
            _(
                "  This looks like a fault in cnequity rather than your network, so re-running alone will probably fail again."
            ),
            _("  1. Look for a newer version: {doctor}").format(doctor=doctor),
            _("  2. After upgrading, re-run `{resume}`; it resumes where it stopped.").format(
                resume=resume
            ),
            _("  3. Still failing? Report it with the log below: {url}").format(url=ISSUES_URL),
        ]
    if "storage_failure" in reasons:
        return [
            _(
                "  The lake's disk refused a write. Check its free space and permissions, then re-run `{resume}` to resume where it stopped."
            ).format(resume=resume),
            _("  Check the lake directory: {doctor}").format(doctor=f"cne doctor{config_arg}"),
        ]
    return [
        _(
            "  Once the network or data source is back, re-run `{resume}` to resume where it stopped."
        ).format(resume=resume),
        _("  Check your version and the data sources: {doctor}").format(doctor=doctor),
    ]


def beijing_missing(cfg) -> bool:
    """Whether the lake should cover Beijing and its security master has none of it.

    The exchange's board is the only list of its stocks and sometimes refuses
    (HTTP 403). The run still builds a usable lake, so without a line of its
    own the missing exchange looks like a complete market.
    """
    from cnequity.storage.instrument_catalog import load_curated_instruments

    if cfg.ingest_universe not in {"all_a", "all_instruments"} or not source_enabled(cfg, "bse"):
        return False
    held = load_curated_instruments(cfg)
    if held is None or held.is_empty() or "symbol" not in held.columns:
        return False
    return not held["symbol"].str.ends_with(".BJ").any()


def delisted_missing(cfg, run_id: str) -> dict | None:
    """How many delisted stocks this init could not recover, and from which date.

    The recovery source may stop answering while daily bars complete, so the
    step counts as done; unsaid, the gap would look like a complete history.
    """
    from cnequity.orchestrator.manifest import Manifest
    from cnequity.steps.delisted import unrecovered_delisted_symbols

    scope = Manifest(cfg.manifest_path).get_run_metadata(run_id).get("delisted_recovery_scope")
    if not scope:
        return None
    start, end = date.fromisoformat(scope["start"]), date.fromisoformat(scope["end"])
    symbols = unrecovered_delisted_symbols(cfg, start, end, scope["targets"])
    return {"count": len(symbols), "start": scope["start"]} if symbols else None


def render_init_summary(
    result: dict,
    *,
    config_arg: str,
    config_abs: Path,
    data_root: Path,
    log_path: Path | None,
    result_path: Path | None,
    beijing_from: date | None = None,
) -> list[str]:
    """The closing report; *beijing_from* is the history start of a lake missing Beijing."""
    status = str(result.get("status", "failed"))
    run_id = result.get("run_id", "?")
    owed = [str(step) for step in result.get("owed_steps") or []]
    causes = [row for row in result.get("causes") or [] if isinstance(row, dict)]
    why = {str(row.get("dataset")): _why(row) for row in causes}
    usable = status != "failed" or bool(result.get("lake_usable"))
    resume = f"cne init{config_arg}"

    lines = ["", _("== Lake build result ==")]
    if status != "failed" and not owed:
        lines.append(
            _("✓ The lake is built and ready to use (run {run_id}).").format(run_id=run_id)
        )
    elif usable:
        lines.append(
            _("✓ The lake is built and daily bars can be queried (run {run_id}).").format(
                run_id=run_id
            )
        )
        lines.append(_("  These parts did not finish this time:"))
        lines.extend(
            f"  - {_label(step)}" + (f": {why[step]}" if why.get(step) else "") for step in owed
        )
        lines.append(
            _(
                "  Re-run `{resume}` later to fill in only these; finished parts are not redone."
            ).format(resume=resume)
        )
        if any(str(row.get("reason")) in _FAULTS for row in causes):
            lines.append(
                _("  If the same part fails again, look for a newer version: {doctor}").format(
                    doctor=f"cne doctor --online{config_arg}"
                )
            )
    else:
        lines.append(
            _(
                "✗ The lake build has not finished yet (run {run_id}). Everything already downloaded is saved."
            ).format(run_id=run_id)
        )
        if owed:
            lines.append(_("  Still missing: ") + _(", ").join(_label(step) for step in owed))
        if causes:
            lines.append(_("  Why it stopped:"))
            lines.extend(
                f"  - {_label(str(row.get('dataset')))}: {_why(row)}" for row in causes[:5]
            )
            if len(causes) > 5:
                lines.append(_("  - and {count} more").format(count=len(causes) - 5))
        lines.extend(_what_to_do(causes, resume=resume, config_arg=config_arg))
    if usable and beijing_from is not None:
        lines += [
            _(
                "! No Beijing stocks yet: the Beijing exchange's board could not be read this time. To add them later:"
            ),
            _("  1. `{command}` picks up the stock list once the board answers.").format(
                command=f"cne run daily{config_arg}"
            ),
            _("  2. `{command}` then fetches their history.").format(
                command=f"cne backfill daily_bars --start {beijing_from}{config_arg}"
            ),
        ]
    delisted = result.get("delisted_missing")
    if usable and delisted:
        lines += [
            _(
                "! Delisted stocks still without complete daily bars: {count}. Backtests over this period miss them. To add them later:"
            ).format(count=delisted["count"]),
            f"  `cne backfill daily_bars --profile delisted --start {delisted['start']}{config_arg}`",
        ]
    if log_path is not None:
        lines.append(_("  Log: {log_path}").format(log_path=log_path))
    if result_path is not None:
        lines.append(_("  Full result (JSON): {result_path}").format(result_path=result_path))

    if usable:
        lines += [
            "",
            _("Next steps:"),
            _("  cne check{config_arg}          check that the data is complete and usable").format(
                config_arg=config_arg
            ),
            _("  cne serve{config_arg}          browse the lake in a web page").format(
                config_arg=config_arg
            ),
            _("  cne run daily{config_arg}      run once a day to stay up to date").format(
                config_arg=config_arg
            ),
            "",
            _("Python:"),
            "  from cnequity.query import load",
            f'  bars = load("daily_bars", symbols=["600519.SH"], data_root="{python_path(data_root)}")',
            "",
            _("Connect an AI (read-only MCP, Claude Code as the example):"),
            f"  claude mcp add cnequity -- cne mcp --config {shell_path(config_abs)}",
            _("Other clients: {MCP_GUIDE_URL}").format(MCP_GUIDE_URL=MCP_GUIDE_URL),
        ]
    return lines
