"""Previews, the one-shot launch token, and queueing a job.

The token lives in this process. Restarting serve invalidates every preview,
which is what a 10-minute confirmation is for. A confirmed preview becomes a
row in the lake's job table; the lake's executor runs it, and keeps doing so
after this process is gone.
"""

from __future__ import annotations

import os
import secrets
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone

from cnequity import __version__
from cnequity.i18n import _, current_language
from cnequity.ops import executor
from cnequity.ops.catalog import OpsError, command_line, config_file, prepared, spec_for
from cnequity.ops.environment import command_environment
from cnequity.ops.job import launch_runs, launch_stats
from cnequity.ops.plan import describe_backfill
from cnequity.ops.preflight import (
    blockers,
    config_drift,
    drift_blocker,
    hints,
    occupancy,
    waits,
)
from cnequity.ops.records import (
    ACTIVE,
    COMMAND_KIND,
    check_id,
    jobs_for,
    lock_dir,
    logs_dir,
    public_record,
)
from equitylake_core.app.jobs import write_job_env

PREVIEW_SECONDS = 600


class OpsRejected(OpsError):
    """The job could not start, or its worker refused the locks. The job says why."""


@dataclass
class Preview:
    preview_id: str
    token: str
    op: str
    params: dict
    argv: list[str]
    command: str
    config_path: str | None
    lock_class: str
    result_kind: str
    confirm: str
    acknowledgements: list[dict[str, str]]
    title: str
    target_run_id: str | None
    expires: float
    snapshot_digest: str | None = None
    used: bool = False


class OpsService:
    def __init__(self, config, *, storage_busy):
        self.config = config
        self.storage_busy = storage_busy
        self._previews: dict[str, Preview] = {}
        self._guard = threading.Lock()

    def bind(self, config) -> None:
        self.config = config

    def _identity(self) -> str | None:
        path = config_file(self.config)
        return str(path) if path else None

    def home(self) -> dict:
        from cnequity.ops.catalog import describe

        return {
            "operations": describe(self.config, setup=self.config is None),
            "occupancy": self.occupancy(),
        }

    def occupancy(self) -> dict:
        return occupancy(self.config, storage_busy=self.storage_busy())

    def preview(self, op_id: str, raw: dict | None) -> dict:
        spec = spec_for(op_id)
        built = prepared(spec, raw, self.config)
        found = blockers(
            self.config,
            spec,
            storage_busy=self.storage_busy(),
            lock_class=built["lock_class"],
        )
        plan = None
        snapshot_digest = None
        if spec.id.startswith("snapshot."):
            from cnequity.ops.backups import describe as describe_snapshot

            try:
                plan, snapshot_digest = describe_snapshot(self.config, spec.id, built["params"])
            except (OSError, ValueError, RuntimeError, KeyError) as exc:
                raise OpsError(str(exc)) from exc
        if spec.id == "backfill.run" and not found:
            try:
                plan = describe_backfill(built["argv"])
            except OpsError as exc:
                found.append(str(exc))
        token = None
        preview_id = None
        if not found:
            preview_id = secrets.token_hex(16)
            token = secrets.token_urlsafe(32)
            preview = Preview(
                preview_id=preview_id,
                token=token,
                op=spec.id,
                params=built["params"],
                argv=built["argv"],
                command=built["command"],
                config_path=built["config_path"],
                lock_class=built["lock_class"],
                result_kind=built["result"],
                confirm=built["confirm"],
                acknowledgements=built["acknowledgements"],
                title=built["title"],
                target_run_id=built["target_run_id"],
                expires=time.monotonic() + PREVIEW_SECONDS,
                snapshot_digest=snapshot_digest,
            )
            with self._guard:
                self._expire()
                self._previews[preview_id] = preview
        return {
            "preview_id": preview_id,
            "launch_token": token,
            "expires_in_seconds": PREVIEW_SECONDS if token else None,
            "command": built["command"],
            "params": built["params"],
            "blockers": found,
            "hints": hints(self.config, spec, built["params"])
            + waits(self.config, built["lock_class"]),
            "acknowledgements": built["acknowledgements"] if not found else [],
            "confirm": built["confirm"],
            "plan": plan,
        }

    def _expire(self) -> None:
        now = time.monotonic()
        stale = [
            key for key, preview in self._previews.items() if preview.expires <= now or preview.used
        ]
        for key in stale:
            del self._previews[key]
        if len(self._previews) > 32:
            for key in list(self._previews)[: len(self._previews) - 32]:
                del self._previews[key]

    def _take(self, preview_id: str, token: str, acknowledged: list[str]) -> Preview:
        with self._guard:
            self._expire()
            preview = self._previews.get(preview_id)
            if preview is None or preview.used or time.monotonic() > preview.expires:
                raise OpsError(_("This confirmation has expired; preview again."))
            if len(token) != len(preview.token) or not secrets.compare_digest(token, preview.token):
                raise OpsError(_("The confirmation token does not match; preview again."))
            if preview.config_path != self._identity():
                raise OpsError(_("The config has changed; preview again."))
            drift = config_drift(self.config)
            if drift:
                # Unused, like the maintenance wait: valid again once the file
                # and the server agree.
                raise OpsError(drift_blocker(drift))
            if self.storage_busy() and preview.lock_class != "read":
                # Leave the token unused so the same preview can start once
                # maintenance finishes.
                raise OpsError(
                    _("Storage maintenance is running; wait for it to finish before starting.")
                )
            required = {item["id"] for item in preview.acknowledgements}
            if not required.issubset(set(acknowledged)):
                raise OpsError(_("The confirmation is not ticked yet."))
            if preview.op.startswith("snapshot."):
                from cnequity.ops.backups import check_manifest

                check_manifest(self.config, preview.params, preview.snapshot_digest)
            preview.used = True
            return preview

    def start(
        self,
        preview_id: str,
        token: str,
        acknowledged: list[str],
        *,
        requested_by: str,
        scheduled: dict | None = None,
        wait: float = 5.0,
    ) -> dict:
        """Queue the previewed job, start the executor, and show the job.

        Waits up to *wait* seconds for the job to leave the queue, so a job
        refused at once is reported to the caller (:class:`OpsRejected`). A job
        that waits its turn behind another is shown as queued.
        """
        preview = self._take(preview_id, token, acknowledged)
        job_id = secrets.token_hex(16)
        stamp = time.strftime("%Y%m%d-%H%M%S")
        out = logs_dir(self.config) / f"cne-serve-job-{stamp}-{job_id}.out.log"
        err = logs_dir(self.config) / f"cne-serve-job-{stamp}-{job_id}.err.log"
        payload = {
            "op": preview.op,
            "title": preview.title,
            "params": preview.params,
            "argv": preview.argv,
            "command": preview.command or command_line(preview.argv),
            "config_path": preview.config_path,
            "lock_class": preview.lock_class,
            "result_kind": preview.result_kind,
            "target_run_id": preview.target_run_id,
            "scheduled": scheduled,
            "snapshot_digest": preview.snapshot_digest,
            # The job speaks the language of the page that started it: its
            # messages, and the `cne` command it runs.
            "language": current_language(),
            "cwd": os.getcwd(),
            "scheduler_lock_dir": os.environ.get("CNE_SCHEDULER_LOCK_DIR"),
        }
        table = jobs_for(self.config)
        # Before the row: the executor may start the worker the moment it is there.
        write_job_env(lock_dir(self.config, self._setup_root()), job_id, command_environment())
        table.submit(
            COMMAND_KIND,
            payload,
            exclusion=preview.lock_class,
            requested_by=requested_by,
            code_version=__version__,
            launcher=executor.launcher(preview.config_path, self._setup_root()),
            logs=(str(out), str(err)),
            job_id=job_id,
        )
        executor.start(self.config, preview.config_path, self._setup_root())
        deadline = time.monotonic() + wait
        shown = self._shown(job_id)
        while shown["state"] == "queued" and time.monotonic() < deadline:
            time.sleep(0.05)
            shown = self._shown(job_id)
        if shown["state"] == "rejected":
            message = (shown.get("outcome") or {}).get("message") or _("The task was rejected.")
            raise OpsRejected(message)
        shown["runs"] = launch_runs(self.config, job_id, preview.target_run_id)
        return shown

    def _setup_root(self):
        if self.config is not None:
            return None
        from cnequity.ops.records import default_setup_root

        return default_setup_root()

    def _shown(self, job_id: str) -> dict:
        job = jobs_for(self.config).get(job_id)
        if job is None:
            raise OpsError(_("No such task."))
        return public_record(self.config, job)

    def list_jobs(
        self,
        limit: int = 50,
        *,
        since: datetime | None = None,
        ops: tuple[str, ...] = (),
        exclude_ops: tuple[str, ...] = (),
    ) -> list[dict]:
        """Newest jobs first. ``since`` keeps jobs created at or after it."""
        stamp = None
        if since is not None:
            if since.tzinfo is None:
                since = since.replace(tzinfo=timezone.utc)
            stamp = since.astimezone(timezone.utc).isoformat()
        filtered = bool(ops or exclude_ops)
        found = jobs_for(self.config).list(limit=None if filtered else limit, since=stamp)
        chosen = []
        for job in found:
            op = job.payload.get("op")
            if (ops and op not in ops) or op in exclude_ops:
                continue
            chosen.append(public_record(self.config, job))
            if len(chosen) >= limit:
                break
        _attach_run_stats(self.config, chosen)
        return chosen

    def get_job(self, job_id: str) -> dict:
        try:
            check_id(job_id)
        except KeyError as exc:
            raise OpsError(_("No such task.")) from exc
        shown = self._shown(job_id)
        shown["runs"] = launch_runs(self.config, job_id, shown.get("target_run_id"))
        return shown

    def cancel(self, job_id: str, *, requested_by: str) -> dict:
        """Withdraw a queued job, or ask a running one to stop.

        A running job's worker stops itself as Ctrl-C would; the executor,
        which holds the worker's process handle, ends it if it does not.
        """
        shown = self.get_job(job_id)
        if shown["state"] not in ACTIVE:
            raise OpsError(_("The task has already finished."))
        jobs_for(self.config).request_cancel(job_id, by=requested_by)
        return self.get_job(job_id)


def requested_by(host: str | None, user_agent: str | None) -> str:
    agent = (user_agent or "").replace("\n", " ")[:160]
    return f"{host or '-'} {agent}".strip()


def _attach_run_stats(config, jobs: list[dict]) -> None:
    """Add ``rows_written`` and ``failed_datasets`` from each job's manifest runs."""

    def run_ids(job: dict) -> list[str]:
        result = job.get("result")
        ids = result.get("run_ids") if isinstance(result, dict) else None
        return [str(item) for item in ids or [] if item]

    stats = launch_stats(config, [run_id for job in jobs for run_id in run_ids(job)])
    for job in jobs:
        ids = run_ids(job)
        if not ids:
            continue
        found = [stats[run_id] for run_id in ids if run_id in stats]
        job["rows_written"] = sum(item["rows_written"] for item in found) if found else None
        failed: dict[str, set[str]] = {}
        for item in found:
            for batch in item["failed"]:
                codes = failed.setdefault(batch["dataset"], set())
                if batch["reason_code"]:
                    codes.add(batch["reason_code"])
        job["failed_datasets"] = [
            {"dataset": dataset, "reason_codes": sorted(codes)}
            for dataset, codes in sorted(failed.items())
        ]
