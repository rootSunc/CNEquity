"""EastMoney fund flow over push2, and the report-date helpers the capital datasets share.

The datacenter reads live with their datasets (``cnequity.datasets.*``).
"""

from __future__ import annotations

import inspect
import logging
from datetime import date

import polars as pl

from cnequity.adapters.eastmoney.clist import clist_rows_to_symbols, fetch_clist_pages
from cnequity.adapters.eastmoney.common import _to_float
from cnequity.adapters.eastmoney.em_auth import EastMoneyClient
from cnequity.adapters.eastmoney.raw import configured_archive
from cnequity.config import Config
from cnequity.storage.raw_archive import RawArchiveError, captured_records

logger = logging.getLogger(__name__)

_FUND_FLOW_FIELDS = "f12,f13,f62,f66,f72,f78,f84"


def _em_datetime_to_date(value) -> date | None:
    """``2024-08-16 00:00:00`` → ``date``; the report never sends a bare date."""
    text = str(value or "").strip()
    if len(text) < 10:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _rows_for_report_date(raw: list[dict], field: str, expected: date) -> list[dict]:
    rows = [item for item in raw if _report_row_matches_date(item, field, expected)]
    dropped = len(raw) - len(rows)
    if dropped:
        logger.warning(
            "EastMoney capital dropped %d row(s) with invalid or unexpected %s for %s",
            dropped,
            field,
            expected.isoformat(),
        )
    if raw and not rows:
        raise RuntimeError(
            f"EastMoney capital response contains no {field} row for {expected.isoformat()}"
        )
    return rows


def _report_row_matches_date(item: dict, field: str, expected: date) -> bool:
    actual = _em_datetime_to_date(item.get(field))
    if actual == expected:
        return True
    return False


def fetch_fund_flow(
    trade_date: date,
    *,
    client: EastMoneyClient | None = None,
    config: Config | None = None,
    run_id: str | None = None,
) -> pl.DataFrame:
    if getattr(config, "eastmoney_push2_paused", False):
        from cnequity.datasets.fund_flow.eastmoney_datacenter import fetch_fund_flow_datacenter

        return fetch_fund_flow_datacenter(trade_date, client=client, config=config, run_id=run_id)
    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)
    try:
        archive = configured_archive(
            config,
            "fund_flow",
            run_id=run_id,
            request_scope=f"daily:{trade_date.isoformat()}",
        )
        capture_required = False
        if archive is None:
            rows_raw = fetch_clist_pages(client, fields=_FUND_FLOW_FIELDS)
        else:
            try:
                parameters = inspect.signature(fetch_clist_pages).parameters.values()
            except (TypeError, ValueError):
                parameters = ()
            supports_archive = any(
                parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters
            ) or any(parameter.name == "archive" for parameter in parameters)
            if not supports_archive:
                raise RawArchiveError(
                    "fund_flow: archive is required but the pagination helper cannot "
                    "provide exact wire capture"
                )
            capture_required = True
            rows_raw = fetch_clist_pages(
                client,
                fields=_FUND_FLOW_FIELDS,
                archive=archive,
                archive_dataset="fund_flow",
                archive_run_id=run_id,
            )
        if capture_required:
            archived = captured_records(
                config,
                "fund_flow",
                str(run_id or ""),
                source="eastmoney",
                request_scope=f"daily:{trade_date.isoformat()}",
            )
            if not archived:
                raise RawArchiveError(
                    "fund_flow: archive is required but the EastMoney adapter produced "
                    "no exact wire observation"
                )
        mapped_rows = clist_rows_to_symbols(rows_raw)
        if len(mapped_rows) != len(rows_raw):
            logger.warning(
                "EastMoney fund_flow clist dropped %d non-security row(s)",
                len(rows_raw) - len(mapped_rows),
            )
        rows = []
        for sym, item in mapped_rows:
            rows.append(
                {
                    "symbol": sym,
                    "trade_date": trade_date,
                    "main_net_inflow": _to_float(item.get("f62")),
                    "super_large_net_inflow": _to_float(item.get("f66")),
                    "large_net_inflow": _to_float(item.get("f72")),
                    "medium_net_inflow": _to_float(item.get("f78")),
                    "small_net_inflow": _to_float(item.get("f84")),
                }
            )
    finally:
        if owns:
            client.close()
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).unique(subset=["symbol", "trade_date"], keep="last")
