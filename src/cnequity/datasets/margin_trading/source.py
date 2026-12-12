"""``margin_trading`` from EastMoney's datacenter report ``RPTA_WEB_RZRQ_GGMX``.

One request per day (``DATE`` filter), about seven 500-row pages for the
whole market. ``plan`` and ``parse`` are pure, so a day is replayed from its
archived pages (:func:`replay`) and tested on saved bodies.

The exchanges' own detail (``cnequity.datasets.margin_trading.exchange``) is
the other configured source; it moves to this protocol later, with the
partial answers its two publishers need.
"""

from __future__ import annotations

import logging
from datetime import date, datetime

import polars as pl

from cnequity.domain.symbols import infer_exchange_from_code
from cnequity.sources import eastmoney_dc
from cnequity.sources.eastmoney_common import _to_float, symbol_from_em, symbol_from_secucode
from equitylake_core.source import Fetcher, FetchError, ReplayFetcher, Request, gather

logger = logging.getLogger(__name__)

DATASET = "margin_trading"
REPORT = "RPTA_WEB_RZRQ_GGMX"
COLUMNS = "DATE,SCODE,SECUCODE,RZYE,RZMRE,RQYE,RQMCL"

SCHEMA = {
    "symbol": pl.Utf8,
    "trade_date": pl.Date,
    "margin_balance": pl.Float64,
    "margin_buy": pl.Float64,
    "short_balance": pl.Float64,
    "short_sell_volume": pl.Float64,
}


def _symbol(item: dict) -> str | None:
    sym = symbol_from_secucode(item.get("SECUCODE"))
    if sym:
        return sym
    code = str(item.get("SCODE", "")).zfill(6)
    market = str(item.get("TRADE_MARKET") or item.get("MARKET") or "")
    if "沪" in market or "科创" in market:
        exch = "SH"
    elif "京" in market or "北" in market:
        exch = "BJ"
    else:
        # Rows without SECUCODE or a market label: infer from the code, since
        # defaulting to SZ mislabels 60/68xxxx Shanghai names.
        exch = infer_exchange_from_code(code)
    return symbol_from_em(code, 1 if exch == "SH" else (2 if exch == "BJ" else 0))


def _day(value) -> date | None:
    """``2024-08-16 00:00:00`` → ``date``."""
    text = str(value or "").strip()
    try:
        return datetime.strptime(text[:10], "%Y-%m-%d").date()
    except ValueError:
        return None


def request_for(day: date) -> Request:
    label = day.isoformat()
    return eastmoney_dc.report_request(
        REPORT,
        COLUMNS,
        key=f"{DATASET}:{label}",
        filter_expr=f"(DATE='{label}')",
        cells=((label, ""),),
    )


class MarginTrading:
    """The core ``Source`` for this dataset; pages follow ``eastmoney_dc``."""

    following = staticmethod(eastmoney_dc.following)

    def plan(self, gaps: pl.DataFrame) -> list[Request]:
        days = sorted({date.fromisoformat(p) for p in gaps["period"].to_list()})
        return [request_for(day) for day in days]

    def parse(self, request: Request, body: bytes) -> pl.DataFrame:
        day = date.fromisoformat(request.cells[0][0])
        raw = eastmoney_dc.records(request, body)
        items = [item for item in raw if _day(item.get("DATE")) == day]
        if raw and not items:
            raise FetchError(request, f"no DATE row for {day.isoformat()}")
        if len(items) < len(raw):
            logger.warning(
                "margin_trading: dropped %d row(s) not dated %s", len(raw) - len(items), day
            )
        rows = []
        for item in items:
            sym = _symbol(item)
            if not sym:
                continue
            rows.append(
                {
                    "symbol": sym,
                    "trade_date": day,
                    "margin_balance": _to_float(item.get("RZYE")),
                    "margin_buy": _to_float(item.get("RZMRE")),
                    "short_balance": _to_float(item.get("RQYE")),
                    "short_sell_volume": _to_float(item.get("RQMCL")),
                }
            )
        return pl.DataFrame(rows, schema=SCHEMA)


def _finish(rows: pl.DataFrame) -> pl.DataFrame:
    if rows.is_empty():
        return pl.DataFrame()
    return rows.cast(SCHEMA).unique(subset=["symbol", "trade_date"], keep="last")


def archive_for(config, run_id: str, request_scope: str):
    """The run's raw-archive capture for this dataset, or ``None`` when not archived.

    Opened once per run: every day the run fetches lands in the same capture,
    which the run's publish seals (``verify_raw_archive`` on *request_scope*).
    """
    from cnequity.sources.raw_capture import configured_archive

    kept = configured_archive(config, DATASET, run_id=run_id, request_scope=request_scope)
    if kept is None:
        return None
    from cnequity.sources.archive import PayloadArchive

    return PayloadArchive(
        kept, DATASET, source="eastmoney", run_id=run_id, request_scope=request_scope
    )


def fetch_margin_trading(
    trade_date: date,
    *,
    client=None,
    config=None,
    archive=None,
) -> pl.DataFrame:
    """One day's detail; empty when the report has nothing for it yet.

    A day that got no usable answer raises, as a source failure the step
    reports and the planner asks again. Pages go into *archive* when given
    (:func:`archive_for`).
    """
    from cnequity.orchestrator.outcomes import SourceUnavailableError
    from cnequity.sources.eastmoney_client import EastMoneyClient

    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)
    try:
        fetcher = Fetcher({eastmoney_dc.SOURCE: eastmoney_dc.policy(client)}, archive=archive)
        gaps = pl.DataFrame({"period": [trade_date.isoformat()], "entity": [""]})
        got = gather(fetcher, MarginTrading(), gaps)
        eastmoney_dc.settle(client, got.failed)
    finally:
        if owns:
            client.close()
    if got.failed:
        raise SourceUnavailableError(f"margin_trading: {got.failed[0]}")
    return _finish(got.rows)


def replay(day: date, answers) -> pl.DataFrame:
    """*day*'s rows from saved answers (request key → bodies in capture order), offline."""
    gaps = pl.DataFrame({"period": [day.isoformat()], "entity": [""]})
    got = gather(ReplayFetcher(answers), MarginTrading(), gaps)
    if got.failed:
        raise got.failed[0]
    return _finish(got.rows)
