"""EastMoney's dividend report ``RPT_SHAREBONUS_DET`` on the core source protocol.

The daily step's peer for TDX: one equality ``in`` list asks the whole
reconciliation window at once; a named ex-date (``cne repair ex-dates``) is
one equality filter. A backfill pages the whole report by ex-date, newest
first, and stops at the first page that ends before the floor. Range
predicates on the date column are refused by the datacenter (code=9501), so
there is no other way to bound it. Measured 2026-11-26: the walk back to
2015-09-29 is 78 pages of 500, inside the datacenter's 100-page limit
(``cnequity.sources.eastmoney_dc``), growing by about 7 pages a year.

Pages are judged and archived by ``eastmoney_dc``; the rows are parsed here.
"""

from __future__ import annotations

import logging
import math
from datetime import date

import polars as pl

from cnequity.domain.symbols import format_symbol, infer_exchange_from_code, is_all_a_symbol
from cnequity.sources import eastmoney_dc
from equitylake_core.source import Fetcher, FetchError, Request

logger = logging.getLogger(__name__)

_REPORT = "RPT_SHAREBONUS_DET"
# EastMoney renamed these columns (EX_DIV_DATE→EX_DIVIDEND_DATE,
# CASH_BTAX_RMB→PRETAX_BONUS_RMB, TRANSFER_RATIO→IT_RATIO) ~2026; the old names
# now 404 the whole report (code=9501). EM quotes amounts/ratios per-10-shares,
# pretax; _parse_row divides by 10 to honor the per-share CORPORATE_ACTIONS
# unit contract (schemas.py). Do NOT stage the raw per-10 values.
_EX_DATE_COL = "EX_DIVIDEND_DATE"
# Oldest ex-date a backup snapshot walks back to when the caller names no
# start.  EastMoney's corporate-action report is documented in this project
# as covering 2015-09-29 onward; keeping the implicit floor at 2016 silently
# dropped the first available quarter from the optional audit artifact.
# The report itself reaches back to 1991, but only through the daily equality
# filter. Paging the backfill that far costs a full-history walk, so the sweep
# stops here; `cne repair ex-dates` is how a named older date is reached.
EASTMONEY_BACKFILL_FLOOR = date(2015, 9, 29)
_BACKFILL_FLOOR = EASTMONEY_BACKFILL_FLOOR
_COLUMNS = (
    "SECURITY_CODE,SECUCODE,EX_DIVIDEND_DATE,EQUITY_RECORD_DATE,PRETAX_BONUS_RMB,"
    "BONUS_RATIO,IT_RATIO,BONUS_IT_RATIO,IMPL_PLAN_PROFILE,ASSIGN_PROGRESS,REPORT_DATE"
)


def _num(value: object) -> float:
    try:
        parsed = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 0.0
    return parsed if math.isfinite(parsed) else 0.0


def _strict_num(value: object, *, field: str) -> float | None:
    """Parse an optional numeric report field without hiding malformed data."""
    if value is None or (isinstance(value, str) and value.strip() in {"", "-"}):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"EastMoney corporate_actions invalid {field}: {value!r}") from exc
    if not math.isfinite(parsed):
        raise ValueError(f"EastMoney corporate_actions invalid {field}: {value!r}")
    return parsed


def _map_action_type(row: dict) -> str | None:
    impl = str(row.get("IMPL_PLAN_PROFILE") or "").lower()
    if "配" in impl:
        return "allotment"
    if "转" in impl:
        return "transfer"
    if "送" in impl:
        return "bonus"
    if "派" in impl or "息" in impl or "现金" in impl:
        return "cash_dividend"
    if _num(row.get("PRETAX_BONUS_RMB")) > 0:
        return "cash_dividend"
    if _num(row.get("IT_RATIO")) > 0:
        return "transfer"
    if _num(row.get("BONUS_RATIO")) > 0:
        return "bonus"
    return None


def _ex_date(row: dict) -> date | None:
    """Ex-date of one report row, or None when the row does not carry one.

    The record date is not a substitute: it falls on the session before the
    ex-date, so an event dated by it moves the adjustment step a day early.
    A plan without an ex-date has not been carried out yet.
    """
    raw = row.get(_EX_DATE_COL)
    if not raw:
        return None
    try:
        return date.fromisoformat(str(raw)[:10])
    except ValueError:
        return None


def _parse_row(row: dict) -> dict | None:
    """Parse the first standard event in one EastMoney row.

    Kept as a small compatibility helper for callers/tests that expect one
    dict.  Fetch paths use ``_parse_rows`` so a combined cash + stock plan does
    not lose any component.
    """
    rows = _parse_rows(row)
    return rows[0] if rows else None


def _parse_rows(row: dict) -> list[dict]:
    """Expand one EastMoney plan row into one row per standard action type."""
    ex_date = _ex_date(row)
    if ex_date is None:
        return []

    secucode = str(row.get("SECUCODE") or "")
    code_part, _, suffix = secucode.partition(".")
    code = str(row.get("SECURITY_CODE") or code_part or "").zfill(6)
    # 88xxxx used to be read as Beijing here; it is not in any whitelist, so
    # is_all_a_symbol below drops it under either label.
    exchange = suffix if suffix in ("SH", "SZ", "BJ") else infer_exchange_from_code(code)
    if not code.isdigit() or not is_all_a_symbol(code, exchange):
        return []
    symbol = format_symbol(code, exchange)

    try:
        # EM values are per-10-shares; divide by 10 for the per-share contract.
        cash_raw = _strict_num(row.get("PRETAX_BONUS_RMB"), field="PRETAX_BONUS_RMB")
        bonus_raw = _strict_num(row.get("BONUS_RATIO"), field="BONUS_RATIO")
        transfer_raw = _strict_num(row.get("IT_RATIO"), field="IT_RATIO")
    except ValueError:
        # A malformed numeric field must not become 0 and erase an event. Let
        # the fetch step fail closed so the caller retries/surfaces the source
        # drift instead of writing an incomplete corporate-action row.
        raise
    cash = (cash_raw or 0.0) / 10.0
    bonus = (bonus_raw or 0.0) / 10.0
    transfer = (transfer_raw or 0.0) / 10.0
    impl = str(row.get("IMPL_PLAN_PROFILE") or "").lower()
    combined_resolved = False
    combined_raw: float | None = None
    if bonus == 0.0 and transfer == 0.0:
        # Older/alternate report shapes expose only the combined 送转 field.
        # Preserve the total multiplier; when the plan text identifies a pure
        # 转增 plan, keep its semantic type as transfer.
        combined_raw = _strict_num(row.get("BONUS_IT_RATIO"), field="BONUS_IT_RATIO")
        combined = (combined_raw or 0.0) / 10.0
        if combined > 0:
            combined_resolved = True
            if "转" in impl and "送" not in impl:
                transfer = combined
            else:
                bonus = combined

    rows: list[dict] = []

    def add(action_type: str, *, cash_dividend=0.0, bonus_ratio=0.0, transfer_ratio=0.0):
        rows.append(
            {
                "symbol": symbol,
                "ex_date": ex_date,
                "action_type": action_type,
                "cash_dividend": cash_dividend,
                "bonus_ratio": bonus_ratio,
                "transfer_ratio": transfer_ratio,
                # RPT_SHAREBONUS_DET carries no allotment (配股) price/ratio
                # columns; allotment detail is a separate report, out of scope
                # for daily ex-date.
                "allotment_ratio": None,
                "allotment_price": None,
            }
        )

    # Once the combined 送转 field resolved bonus vs. transfer above, the
    # plan text has already done its job picking a side; falling back to it
    # again here would let the *other* type's shared "转"/"送" mention add a
    # second, phantom zero-ratio row for whichever type lost that split.
    cash_text = any(token in impl for token in ("派", "息", "现金"))
    if cash > 0:
        add("cash_dividend", cash_dividend=cash)
    elif cash_text:
        if cash_raw is None:
            raise ValueError("EastMoney corporate_actions cash-dividend plan has no numeric amount")
    if bonus > 0:
        add("bonus", bonus_ratio=bonus)
    elif not combined_resolved and "送" in impl:
        if bonus_raw is None and combined_raw is None:
            raise ValueError("EastMoney corporate_actions bonus plan has no numeric ratio")
    if transfer > 0:
        add("transfer", transfer_ratio=transfer)
    elif not combined_resolved and "转" in impl:
        if transfer_raw is None and combined_raw is None:
            raise ValueError("EastMoney corporate_actions transfer plan has no numeric ratio")
    return rows


class _Walk:
    """``eastmoney_dc`` paging, stopped at the first page that ends before *floor*."""

    def __init__(self, floor: date | None):
        self.floor = floor

    def __call__(self, request: Request, body: bytes, earlier: list[bytes]) -> Request | None:
        following = eastmoney_dc.following(request, body, earlier)
        if following is None or self.floor is None:
            return following
        for item in reversed(eastmoney_dc.records(request, body)):
            parsed = _ex_date(item)
            if parsed is not None:
                return None if parsed < self.floor else following
        return following


def _archive(config, run_id: str | None, scope: str):
    from cnequity.adapters.eastmoney.raw import configured_archive
    from cnequity.sources.archive import PayloadArchive
    from cnequity.storage.raw_archive import RawArchiveError

    kept = configured_archive(
        config, "corporate_actions", run_id=run_id, request_scope=scope, source="eastmoney"
    )
    if kept is None or not kept.enabled:
        return None
    if not run_id:
        raise RawArchiveError("EastMoney corporate_actions archive requires a non-empty run_id")
    return PayloadArchive(
        kept, "corporate_actions", source="eastmoney", run_id=run_id, request_scope=scope
    )


def fetch_corporate_actions_eastmoney(
    trade_date: date,
    *,
    backfill: bool = False,
    client=None,
    config=None,
    run_id: str | None = None,
    request_scope: str | None = None,
    dates: list[date] | None = None,
) -> pl.DataFrame:
    """Ex-dividend events for *trade_date*, every day in *dates*, or the backfill window.

    *dates* asks a whole daily reconciliation window in one equality ``in``
    list instead of one query per day. A page that gets no usable answer
    raises :class:`EastMoneyDatacenterError`, as does a daily answer with rows
    but none on the days asked.
    """
    from cnequity.adapters.eastmoney.datacenter import EastMoneyDatacenterError
    from cnequity.adapters.eastmoney.em_auth import EastMoneyClient, rate_limit_if_unconfigured
    from cnequity.run_scope import backfill_of

    wanted = set(dates) if dates else {trade_date}
    floor = ceiling = None
    if backfill:
        date_filter = ""
        floor = backfill_of(config).start or _BACKFILL_FLOOR
        ceiling = backfill_of(config).end or trade_date
        label = f"backfill:{floor.isoformat()}..{ceiling.isoformat()}"
    elif dates:
        listed = ",".join(f"'{d.isoformat()}'" for d in sorted(wanted))
        date_filter = f"({_EX_DATE_COL} in ({listed}))"
        label = f"in:{min(wanted).isoformat()}..{max(wanted).isoformat()}:{len(wanted)}"
    else:
        date_filter = f"({_EX_DATE_COL}='{trade_date.isoformat()}')"
        label = trade_date.isoformat()
    scope = request_scope or f"{'backfill' if backfill else 'daily'}:{trade_date.isoformat()}"
    request = eastmoney_dc.report_request(
        _REPORT,
        _COLUMNS,
        key=f"corporate_actions:{label}",
        filter_expr=date_filter,
        sort_columns=_EX_DATE_COL,
        sort_types="-1",
    )

    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)
    try:
        rate_limit_if_unconfigured(client, config)
        fetcher = Fetcher(
            {eastmoney_dc.SOURCE: eastmoney_dc.policy(client)},
            archive=_archive(config, run_id, scope),
        )
        try:
            pages = fetcher.walk(request, _Walk(floor))
            raw = [item for page, body in pages for item in eastmoney_dc.records(page, body)]
        except FetchError as exc:
            eastmoney_dc.settle(client, [exc])
            raise EastMoneyDatacenterError(
                f"EastMoney corporate_actions failed for filter {date_filter!r}: {exc}"
            ) from exc
    finally:
        if owns:
            client.close()

    rows = []
    outside_daily = 0
    for item in raw:
        for parsed in _parse_rows(item):
            if not backfill and parsed["ex_date"] not in wanted:
                outside_daily += 1
                continue
            if backfill and not (floor <= parsed["ex_date"] <= ceiling):
                continue
            rows.append({**parsed, "_plan": item.get("REPORT_DATE")})
    if not backfill and outside_daily and not rows:
        raise EastMoneyDatacenterError(
            "EastMoney corporate_actions response contains no "
            f"EX_DIVIDEND_DATE row for {', '.join(sorted(d.isoformat() for d in wanted))}"
        )
    if not rows:
        return pl.DataFrame()
    # One row per plan (a page repeat keeps the last), then plans add up: an
    # annual and a quarterly dividend can share one ex-date (301039.SZ on
    # 2026-07-06 paid 0.21 + 0.14), and keeping only one under-reports it.
    keys = ["symbol", "ex_date", "action_type"]
    plans = pl.DataFrame(rows, infer_schema_length=None).unique(
        subset=[*keys, "_plan"], keep="last", maintain_order=True
    )
    additive = {"cash_dividend", "bonus_ratio", "transfer_ratio"}
    return plans.group_by(keys, maintain_order=True).agg(
        pl.col(c).sum() if c in additive else pl.col(c).first()
        for c in plans.columns
        if c not in keys and c != "_plan"
    )
