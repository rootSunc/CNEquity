"""Read-only SQL Studio routes for ``cne serve``, powered by ``equitylake_core.app.serve.sql``."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, HTTPException, Query

from equitylake_core.app.serve.sql import (
    SQL_DEFAULT_LIMIT,
    SQL_MAX_LIMIT,
    SqlPreset,
    guard_select,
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
        title="Delisted stocks",
        description="Review delisted A-share stocks, latest delisting first.",
        sql=(
            "SELECT symbol, name, exchange, list_date, delist_date\n"
            "FROM instruments\n"
            "WHERE asset_type = 'stock' AND delist_date <= current_date\n"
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
        description="Count listed and delisted instruments by exchange and type.",
        sql=(
            "SELECT exchange, asset_type,\n"
            "       COUNT(*) FILTER (WHERE delist_date IS NULL OR delist_date > current_date) AS listed,\n"
            "       COUNT(*) FILTER (WHERE delist_date <= current_date) AS delisted\n"
            "FROM instruments\n"
            "GROUP BY exchange, asset_type\n"
            "ORDER BY exchange, asset_type"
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
        from cnequity.query.views import (
            require_published_sql,
            view_read_roots,
            views_connection,
        )
        from cnequity.storage.catalog_bridge import lake_root
        from equitylake_core.lock import lake_read

        config = get_config()
        try:
            guard_select(q)
            require_published_sql(config, q)
            with lake_read(lake_root(config)), views_connection(config) as con:
                return run_readonly_sql(
                    con,
                    q,
                    allowed_dirs=view_read_roots(config),
                    limit=limit,
                )
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from None

    return router
