"""The ``quote_snapshots`` step: publish what ``cne realtime record`` spooled (opt-in)."""

from __future__ import annotations

import shutil
from datetime import date, datetime

from cnequity.config import Config
from cnequity.orchestrator.registry import register_step
from cnequity.realtime import record as rec
from cnequity.steps.common import write_simple


@register_step("quote_snapshots", group="realtime")
def step_quote_snapshots(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    """Stage each finished session the recorder spooled; a session it missed is lost."""
    return publish(config, trade_date, run_id)


def publish(config, trade_date: date, run_id: str, *, now: datetime | None = None) -> dict:
    """Stage every finished spooled session up to *trade_date*; answer an empty one lost."""
    days = rec.finished_days(config, trade_date, now)
    written = 0
    published = []
    for day in days:
        frame = rec.spooled(config, day)
        if frame.height:
            write_simple(config, run_id, rec.DATASET, frame, batch_id=f"spool-{day.isoformat()}")
            written += frame.height
            published.append(day.isoformat())
        # Staged rows survive a failed compact; the spool is no longer needed.
        shutil.rmtree(rec.spool_root(config) / day.isoformat(), ignore_errors=True)
    result: dict = {"rows_read": written, "rows_written": written, "sessions": published}
    if trade_date.isoformat() not in published:
        _answer_lost(config, trade_date, run_id)
        result["lost"] = trade_date.isoformat()
    return result


def _answer_lost(config, trade_date: date, run_id: str) -> None:
    from cnequity.quality.planned_coverage import record_cell_answers

    record_cell_answers(
        config,
        rec.DATASET,
        [(trade_date.isoformat(), "")],
        run=f"step:{run_id}",
        outcome="lost",
        note=rec.LOST_NOTE,
    )
