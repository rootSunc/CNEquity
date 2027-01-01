"""Read-only SQL Studio routes for ``cne serve``, powered by ``equitylake_core.app.serve.sql``."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, HTTPException, Query

from equitylake_core.app.serve.sql import (
    SQL_DEFAULT_LIMIT,
    SQL_MAX_LIMIT,
    SqlPreset,
    run_readonly_sql,
)

CNE_SQL_PRESETS: tuple[SqlPreset, ...] = (
    SqlPreset(
        id="latest_daily_bars",
        title="Latest daily bars sample",
        description="Inspect the most recent rows in daily_bars.",
        sql=(
            "SELECT trade_date, symbol, open, high, low, close, volume, amount\n"
            "FROM daily_bars\n"
            "ORDER BY trade_date DESC, amount DESC\n"
            "LIMIT 50"
        ),
    ),
    SqlPreset(
        id="delisted_stocks",
        title="Delisting events",
        description="Review delisted A-share securities ordered by delist date.",
        sql=(
            "SELECT symbol, name, delist_date, reason\n"
            "FROM delisting_events\n"
            "ORDER BY delist_date DESC\n"
            "LIMIT 50"
        ),
    ),
    SqlPreset(
        id="corporate_actions",
        title="Recent corporate actions",
        description="Inspect recent dividends, bonus shares, and splits.",
        sql=(
            "SELECT ex_date, symbol, cash_dividend, bonus_ratio, transfer_ratio\n"
            "FROM corporate_actions\n"
            "ORDER BY ex_date DESC\n"
            "LIMIT 50"
        ),
    ),
    SqlPreset(
        id="instruments_by_exchange",
        title="Instrument counts by exchange",
        description="Summarize listed and delisted instruments by exchange.",
        sql=(
            "SELECT exchange, status, COUNT(*) AS instruments\n"
            "FROM instruments\n"
            "GROUP BY exchange, status\n"
            "ORDER BY exchange, status"
        ),
    ),
)


def make_sql_router(get_config) -> APIRouter:
    """Build read-only ``/api/sql`` and ``/api/sql/presets`` routes for ``cne serve``."""
    router = APIRouter(prefix="/api", tags=["sql"])

    @router.get("/sql/presets")
    def sql_presets() -> list[dict[str, str]]:
        return [preset.as_dict() for preset in CNE_SQL_PRESETS]

    @router.get("/sql")
    def sql_query(
        q: Annotated[str, Query(min_length=1, description="Single read-only SELECT statement.")],
        limit: Annotated[int, Query(ge=1, le=SQL_MAX_LIMIT)] = SQL_DEFAULT_LIMIT,
    ) -> dict[str, Any]:
        from cnequity.query.views import views_connection

        config = get_config()
        try:
            with views_connection(config) as con:
                return run_readonly_sql(
                    con,
                    q,
                    allowed_dirs=[config.data_root],
                    limit=limit,
                )
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from None

    return router
