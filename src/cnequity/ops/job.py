"""One console job's worker, started by the lake's executor.

``python -m cnequity.ops.job --jobs DB --locks DIR JOB_ID`` holds the job's
lock for as long as it lives, so the job counts as running exactly while this
process does, however it ends. It calls the same Click command a terminal
would, with the argv the preview built, and reports how that went; the
executor closes the job once this process has exited. A cancel request, or
the executor going away, arrives as Ctrl-C (:func:`job_session`).

``CNE_OPS_HANDLER`` replaces the Click call in tests; the argv still comes
from the job row the console wrote, so the variable is not a way to run an
arbitrary command.
"""

from __future__ import annotations

import argparse
import importlib
import json
import os
import signal
import sys
import traceback
from collections.abc import Mapping
from contextlib import closing
from pathlib import Path
from typing import Any

from cnequity.i18n import _
from cnequity.ops.preflight import mark_due_daily_session
from cnequity.ops.records import job_slot
from cnequity.orchestrator.run_table import RUNS
from cnequity.sqlite_readonly import connect_readonly
from cnequity.terminal_log import configured_log_secrets, redact_log_text
from equitylake_core.app.executor import job_session
from equitylake_core.app.jobs import Job, Jobs, job_lock_path
from equitylake_core.lock import LockUnavailable


def _load_config(payload: Mapping[str, Any]):
    path = payload.get("config_path")
    if not path:
        return None
    from cnequity.config import load_config

    return load_config(path)


def _ending(state: str, message: str, exit_code: int | None, result: dict) -> dict[str, Any]:
    return {"state": state, "message": message, "exit_code": exit_code, "result": result}


def _rejected(message: str) -> dict[str, Any]:
    message = redact_log_text(message, configured_log_secrets())
    print(message, file=sys.stderr, flush=True)
    return _ending("rejected", message, None, {})


def _map_status(status: str) -> str:
    if status in {"failed", "error"}:
        return "failed"
    if status in {"warning", "degraded"}:
        return "partial"
    if status == "success":
        return "succeeded"
    if status == "nothing_stale" or status.startswith("skipped"):
        return "skipped"
    return "failed"


def aggregate(statuses: list[str]) -> str | None:
    if not statuses:
        return None
    mapped = [_map_status(status) for status in statuses]
    if "failed" in mapped:
        return "failed"
    if "partial" in mapped:
        return "partial"
    if "succeeded" in mapped:
        return "succeeded"
    if "skipped" in mapped:
        return "skipped"
    return "failed"


def last_json(text: str) -> dict | None:
    decoder = json.JSONDecoder()
    found = None
    index = 0
    while True:
        start = text.find("{", index)
        if start < 0:
            return found
        try:
            value, end = decoder.raw_decode(text, start)
        except json.JSONDecodeError:
            index = start + 1
            continue
        if isinstance(value, dict):
            found = value
        index = end


def _stdout_state(payload: dict) -> str | None:
    status = payload.get("status")
    if isinstance(status, str):
        return _map_status(status)
    statuses: list[str] = []
    groups = payload.get("groups")
    if isinstance(groups, list):
        statuses.extend(
            item["status"] for item in groups if isinstance(item, dict) and item.get("status")
        )
    events = payload.get("events")
    if isinstance(events, dict) and events.get("status"):
        statuses.append(str(events["status"]))
    return aggregate(statuses)


def launch_runs(config, launch_id: str, target_run_id: str | None) -> list[dict]:
    if config is None or not Path(config.manifest_path).exists():
        return []
    import sqlite3

    query = (
        "SELECT run_id, job_name, status, started_at, finished_at, rows_written, error_message "
        f"FROM {RUNS} WHERE json_extract(metadata_json, '$.launch.id') = ?"
    )
    try:
        with closing(connect_readonly(config.manifest_path)) as conn:
            conn.row_factory = sqlite3.Row
            rows = [dict(row) for row in conn.execute(query, (launch_id,))]
            if target_run_id and all(row["run_id"] != target_run_id for row in rows):
                target = conn.execute(
                    "SELECT run_id, job_name, status, started_at, finished_at, "
                    f"rows_written, error_message FROM {RUNS} WHERE run_id = ?",
                    (target_run_id,),
                ).fetchone()
                if target is not None:
                    rows.append(dict(target))
    except sqlite3.Error:
        return []
    return rows


def launch_stats(config, run_ids: list[str]) -> dict[str, dict]:
    """Rows written and still-failed batches of these runs, keyed by run id.

    One read of the manifest for a whole job list. A failed batch keeps its
    dataset and reason code, so a job whose result names no fallback (a stale
    catch-up, say) can still say what it could not fetch.
    """
    if config is None or not run_ids or not Path(config.manifest_path).exists():
        return {}
    import sqlite3

    stats: dict[str, dict] = {}
    unique = list(dict.fromkeys(run_ids))
    try:
        with closing(connect_readonly(config.manifest_path)) as conn:
            for start in range(0, len(unique), 500):
                chunk = unique[start : start + 500]
                marks = ",".join("?" * len(chunk))
                for run_id, rows in conn.execute(
                    f"SELECT run_id, rows_written FROM run_results WHERE run_id IN ({marks})",
                    chunk,
                ):
                    stats.setdefault(run_id, {"rows_written": 0, "failed": []})
                    stats[run_id]["rows_written"] = int(rows or 0)
                for run_id, dataset, reason in conn.execute(
                    f"SELECT run_id, dataset, reason_code FROM ingestion_batches "
                    f"WHERE run_id IN ({marks}) AND status = 'failed'",
                    chunk,
                ):
                    entry = stats.setdefault(run_id, {"rows_written": 0, "failed": []})
                    entry["failed"].append({"dataset": dataset, "reason_code": reason})
    except sqlite3.Error:
        return {}
    return stats


def read_result(path: Path) -> dict | None:
    """The result a command handed over through ``CNE_RESULT_PATH``, if any.

    Commands print their JSON result through ``cli._shared.emit_json``, which
    also writes it here. Reading it, rather than the last JSON object in the
    captured output, means a later line of output cannot change the result.
    """
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def classify(
    result_kind: str,
    exit_code: int,
    runs: list[dict],
    stdout: str,
    payload: dict | None = None,
) -> tuple[str, str]:
    """``(state, message)`` after a command returned. Exceptions are handled earlier.

    *payload* is the command's structured result; without it the last JSON
    object of *stdout* stands in, for a command that does not hand one over.
    """
    if payload is None:
        payload = last_json(stdout)
    if result_kind == "gate":
        if exit_code == 0:
            return "complete", _("The check passed.")
        if exit_code == 1:
            return "findings", _(
                "The check did not pass. These are findings, not a failed command."
            )
        return "failed", _("The check exited with code {exit_code}.").format(exit_code=exit_code)
    if result_kind == "run_json":
        statuses = [str(run["status"]) for run in runs if run.get("status")]
        # A pass may publish successfully and still leave instrument-days missing.
        if payload and isinstance(payload.get("outstanding"), dict) and payload.get("status"):
            statuses.append(payload["status"])
        state = aggregate(statuses)
        if state is None:
            state = _stdout_state(payload) if payload else None
        if state is None:
            state = "complete" if exit_code == 0 else "failed"
        if state == "failed" and exit_code == 0:
            # An init whose bars published but which still owes a non-blocking
            # step (`lake_usable`) is a partial delivery, not a failed build.
            if payload and payload.get("lake_usable"):
                state = "partial"
        message = {
            "succeeded": _("Succeeded."),
            "partial": _("Partly delivered; gaps or degradation remain."),
            "failed": _("Failed."),
            "skipped": _("Nothing to run, or the day is not a trading day."),
            "complete": _("Completed."),
        }[state]
        return state, message
    if exit_code == 0:
        return "complete", _("Completed.")
    return "failed", _("Exit code {exit_code}.").format(exit_code=exit_code)


def _invoke(argv: list[str]) -> int:
    handler = os.environ.get("CNE_OPS_HANDLER")
    if handler:
        module_name, func_name = handler.rsplit(":", 1)
        function = getattr(importlib.import_module(module_name), func_name)
        return int(function(argv) or 0)
    import click

    from cnequity.cli.main import cli

    try:
        cli.main(args=argv, prog_name="cne", standalone_mode=False)
    except click.exceptions.Exit as exc:
        return int(exc.exit_code or 0)
    return 0


def _read_log(path: str | None, limit: int = 200_000) -> str:
    if not path:
        return ""
    file = Path(path)
    if not file.exists():
        return ""
    data = file.read_bytes()
    if len(data) > limit:
        data = data[-limit:]
    return data.decode("utf-8", "replace")


def _result(
    state: str, runs: list[dict], stdout: str, payload: dict | None = None
) -> dict[str, Any]:
    if payload is None:
        payload = last_json(stdout)
    return {
        "status": state,
        "run_ids": [run["run_id"] for run in runs],
        "summary": payload if payload is not None else stdout[-4000:],
    }


def _run(argv: list[str], *, config=None) -> tuple[int | None, str | None, str]:
    """``(exit_code, forced_state, message)``. A forced state skips classification."""
    import click

    try:
        return _invoke(argv), None, ""
    except (KeyboardInterrupt, click.Abort):
        return None, "interrupted", _("Cancelled.")
    except click.ClickException as exc:
        message = redact_log_text(exc.format_message(), configured_log_secrets(config))
        print(message, file=sys.stderr, flush=True)
        return None, "error", message
    except SystemExit as exc:
        code = exc.code
        if code is None or code == 0:
            return 0, None, ""
        if isinstance(code, int):
            return code, None, ""
        return 1, "error", str(code)
    except Exception as exc:  # noqa: BLE001 — the record has to outlive the traceback
        secrets = configured_log_secrets(config)
        print(redact_log_text(traceback.format_exc(), secrets), file=sys.stderr, end="", flush=True)
        return None, "error", redact_log_text(f"{type(exc).__name__}: {exc}", secrets)


def _config_or_none(payload: Mapping[str, Any]):
    """The job's config, or None when it does not load, which :func:`execute` reports."""
    try:
        return _load_config(payload)
    except Exception:  # noqa: BLE001 — reported as the job's outcome
        return None


def execute(job: Job, *, result_path: Path, link_run=None) -> dict[str, Any]:
    """Run *job*'s command and return the outcome to report.

    Runs inside the job's session, so a cancel arrives as ``KeyboardInterrupt``.
    """
    payload = job.payload
    effective_config = None
    try:
        config = _load_config(payload)
        if config is not None:
            from cnequity.config.provenance import run_configuration

            effective_config = run_configuration(config)
    except Exception as exc:  # noqa: BLE001 — a bad config must become an outcome
        return _ending(
            "error",
            _("Could not load the config: {name}").format(name=type(exc).__name__),
            None,
            {},
        )
    outcome = _execute(job, config, result_path)
    if link_run is not None:
        for run_id in (outcome.get("result") or {}).get("run_ids") or []:
            link_run(run_id)
    if effective_config is not None:
        outcome["effective_config"] = effective_config
    return outcome


def _execute(job: Job, config, result_path: Path) -> dict[str, Any]:
    payload = job.payload
    print(_("Running: {value}").format(value=payload.get("op")), file=sys.stderr, flush=True)
    op = str(payload.get("op") or "")
    params = dict(payload.get("params") or {})
    if op.startswith("snapshot."):
        from cnequity.ops.backups import check_manifest, create_root, restore_target

        try:
            check_manifest(config, params, payload.get("snapshot_digest"))
            if op == "snapshot.create":
                create_root(config, params.get("snapshot_root"))
            if op == "snapshot.restore":
                restore_target(config, params["target"], params.get("snapshot_root"))
        except (OSError, ValueError, RuntimeError) as exc:
            return _rejected(str(exc))
    if payload.get("scheduled"):
        from cnequity.ops.catalog import OpsError
        from cnequity.ops.scheduled import claim_session

        try:
            claim_session(config, dict(payload["scheduled"]))
        except (OpsError, LockUnavailable, OSError, ValueError) as exc:
            return _rejected(str(exc))
    elif config is not None:
        mark_due_daily_session(config, op, params)
    result_path.unlink(missing_ok=True)
    os.environ["CNE_RESULT_PATH"] = str(result_path)
    exit_code, forced, message = _run(list(payload.get("argv") or []), config=config)
    runs = launch_runs(config, job.job_id, payload.get("target_run_id"))
    stdout = _read_log(job.log_out)
    result = read_result(result_path)
    # The outcome keeps the payload as its result summary; the file is spent.
    result_path.unlink(missing_ok=True)
    if forced is None:
        assert exit_code is not None
        state, message = classify(
            str(payload.get("result_kind") or ""), exit_code, runs, stdout, result
        )
    else:
        state = forced
    return _ending(state, message, exit_code, _result(state, runs, stdout, result))


def _stopped_message() -> str:
    """Why a job nobody cancelled was interrupted."""
    from equitylake_core.app.batch import stopped_for_memory

    if (reason := stopped_for_memory()) is not None:
        return _("Stopped by the memory limit ({reason}); it did not finish.").format(reason=reason)
    return _("Stopped because the lake's job executor went away; run it again.")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m cnequity.ops.job")
    parser.add_argument("--jobs", type=Path, required=True, help="the job table's SQLite file")
    parser.add_argument("--locks", type=Path, required=True, help="the lake's lock directory")
    parser.add_argument("job_id")
    args = parser.parse_args(argv)
    # Cancelling arrives as SIGINT; a parent that ignored it must not pass that on.
    signal.signal(signal.SIGINT, signal.default_int_handler)
    jobs = Jobs(args.jobs)
    job = jobs.get(args.job_id)
    if job is None:
        print(f"no job {args.job_id}", file=sys.stderr)
        return 2
    result_path = job_lock_path(args.locks, job.job_id).with_suffix(".result")
    outcome: dict[str, Any] | None = None
    try:
        slot = job_slot(job.exclusion, _config_or_none(job.payload), job.payload.get("argv"))
        with job_session(jobs, args.locks, job.job_id), slot:
            try:
                outcome = execute(
                    job,
                    result_path=result_path,
                    link_run=lambda run_id: jobs.link_run(job.job_id, run_id),
                )
            except KeyboardInterrupt:
                outcome = _ending("interrupted", _("Cancelled."), None, {})
            except Exception:
                print(
                    redact_log_text(traceback.format_exc(), configured_log_secrets()),
                    file=sys.stderr,
                    end="",
                    flush=True,
                )
                outcome = _ending("error", _("The task process exited abnormally."), 1, {})
            if outcome.get("state") == "interrupted":
                current = jobs.get(job.job_id)
                if current is not None and not current.cancel_requested:
                    # Ctrl-C that nobody asked for.
                    outcome["message"] = _stopped_message()
                    outcome["exit_code"] = 1
            # Reported while the job lock is held: the executor closes the job
            # only once this process has exited.
            jobs.report(job.job_id, outcome)
    except LockUnavailable:
        print(f"job {args.job_id} already has a worker", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        # The executor went away while the session was starting or stopping,
        # before the command itself could report.
        outcome = _ending("interrupted", _stopped_message(), 1, {})
        jobs.report(job.job_id, outcome)
    finally:
        result_path.unlink(missing_ok=True)
    if outcome is None:
        return 1
    if outcome.get("state") == "interrupted" and outcome.get("exit_code"):
        return 1
    return 0 if outcome.get("state") not in {"error", "rejected"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
