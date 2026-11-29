"""The ``hot_rank`` step: EastMoney's popularity ranking, validated against the session."""

from __future__ import annotations

from datetime import date

from cnequity.config import Config
from cnequity.datasets.hot_rank.eastmoney import fetch_hot_rank
from cnequity.orchestrator.outcomes import SourceUnavailableError
from cnequity.orchestrator.registry import register_step
from cnequity.steps.http_common import (
    call_with_run_id,
    run_incremental_fetched,
    verify_raw_archive,
)


def _run_rotation_step(
    config: Config,
    trade_date: date,
    run_id: str,
    dataset: str,
    fetch_fn,
    *,
    allow_empty: bool = False,
    date_col: str | None = None,
) -> dict:
    if not config.sources.get("eastmoney", True):
        raise SourceUnavailableError(f"{dataset}: eastmoney source disabled in config")

    def _bound(d: date):
        return call_with_run_id(
            fetch_fn,
            d,
            pipeline_config=config,
            dataset=dataset,
            run_id=run_id,
            config=config,
        )

    return run_incremental_fetched(
        config,
        trade_date,
        run_id,
        dataset,
        _bound,
        source="eastmoney",
        allow_empty=allow_empty,
        date_col=date_col,
        raw_archive_evidence_factory=lambda: verify_raw_archive(
            config,
            dataset,
            run_id,
            source="eastmoney",
            request_scope=f"snapshot:{trade_date.isoformat()}",
        ),
    )


@register_step("hot_rank", group="research", depends_on=["instruments"])
def step_hot_rank(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    def _fetch(d: date, *, config: Config, run_id: str):
        return call_with_run_id(
            fetch_hot_rank,
            d,
            pipeline_config=config,
            dataset="hot_rank",
            run_id=run_id,
            config=config,
            require_top_n=True,
        )

    # The vendor endpoint is a live snapshot and can legally return its last
    # published session when the requested session has not been refreshed yet.
    # Validate the response date before staging it; otherwise a stale payload
    # is recorded as a successful update for the requested day.
    return _run_rotation_step(
        config,
        trade_date,
        run_id,
        "hot_rank",
        _fetch,
        date_col="trade_date",
    )
