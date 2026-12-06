"""Daily bars' first-build prelude: recover delisted symbols before the fetch.

Registered as the ``daily_bars`` step's ``init_prelude``; the engine calls it
with itself before the step runs in an ``init`` run.
"""

from __future__ import annotations

import logging
from datetime import date
from typing import Any

from cnequity.i18n import N_
from cnequity.orchestrator.outcomes import step_outcome
from cnequity.orchestrator.registry import get_step
from cnequity.run_scope import backfill_of
from cnequity.steps.bars.admission import in_ingest_universe_symbol
from cnequity.steps.common import BACKFILL_START
from cnequity.steps.delisted import (
    backfill_delisted_bars,
    delisted_recovery_covers,
    delisted_recovery_targets,
)

logger = logging.getLogger(__name__)


def recover_init_delisted_bars(
    engine: Any, run_id: str, trade_date: date, context: dict[str, Any]
) -> dict[str, Any] | None:
    """Publish scoped recovery before daily bars checks delegated ownership.

    A separate run avoids a circular gate on legacy init retries: the old
    daily-bar ownership warning blocks that run's compact until recovery
    has reached curated storage. Partial recovery remains durable, while
    unresolved targets remain durable coverage findings in the parent.
    """
    config, manifest = engine.config, engine.manifest
    specs = context.get("_retry_batch_specs") or []
    start = min(s for _, _, s, _ in specs) if specs else backfill_of(config).start or BACKFILL_START
    end = max(e for _, _, _, e in specs) if specs else backfill_of(config).end or trade_date
    scope = {
        "start": start.isoformat(),
        "end": end.isoformat(),
        "universe": config.ingest_universe,
    }
    previous = manifest.get_run_metadata(run_id).get("delisted_recovery_scope") or {}
    targets = (
        previous["targets"]
        if all(previous.get(key) == value for key, value in scope.items()) and "targets" in previous
        else delisted_recovery_targets(config, start, end)
    )
    targets = {
        symbol: target
        for symbol, target in targets.items()
        if target["ownership"] == "dedicated_fetch" and in_ingest_universe_symbol(symbol, config)
    }
    symbols = sorted(targets)
    if not symbols or delisted_recovery_covers(config, start, end, symbols):
        return
    manifest.mutate_run_metadata(
        run_id,
        lambda meta: meta.update({"delisted_recovery_scope": {**scope, "targets": targets}}),
    )
    child_id = manifest.start_run(
        "delisted_backfill",
        {"parent_init_run_id": run_id, "start": start.isoformat(), "end": end.isoformat()},
    )
    logger.info(N_("Init: recovering %d delisted symbols before daily bars"), len(symbols))
    with engine._run_lock(child_id):
        try:
            result = backfill_delisted_bars(
                config, child_id, start, end=end, recovery_targets=targets
            )
            engine._record_step_result(
                name="daily_bars",
                entry=get_step("daily_bars"),
                run_id=child_id,
                status=result.get("status", "success"),
                out=result,
            )
            recovery_outcome = step_outcome(result.get("status", "success"), result)
            if recovery_outcome.execution_status in {"failed", "interrupted"}:
                raise RuntimeError(
                    "init delisted recovery execution failed: "
                    + str(result.get("error") or recovery_outcome.reason_code)
                )
            compact = engine.run_step("compact", trade_date, child_id)
            no_data = set(result.get("expected_no_data_symbols", []))
            required = [symbol for symbol in symbols if symbol not in no_data]
            complete = (
                result.get("status", "success") == "success"
                and compact["status"] == "success"
                and delisted_recovery_covers(config, start, end, required)
            )
            manifest.finish_run(
                child_id,
                "success" if complete else "degraded",
                rows_read=result.get("rows_read", 0),
                rows_written=result.get("rows_written", 0),
                error_message=None if complete else "init delisted recovery incomplete",
            )
        except (KeyboardInterrupt, SystemExit):
            manifest.interrupt_run(child_id, error_message="init delisted recovery stopped")
            raise
        except Exception as exc:
            manifest.finish_run(child_id, "failed", error_message=str(exc))
            raise
    if compact.get("execution_status") == "failed":
        raise RuntimeError(
            "init delisted recovery publication failed: " + str(compact.get("error"))
        )
    if not complete:
        recovery = {
            "run_id": child_id,
            "coverage_status": "partial",
            "reason_code": "delisted_source_unavailable",
            "requested_symbols": symbols,
        }
        context["init_delisted_recovery"] = recovery
        return recovery
    return {"run_id": child_id, "coverage_status": "complete"}
