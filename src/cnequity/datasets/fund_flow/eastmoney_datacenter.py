"""``fund_flow`` from EastMoney's 千股千评 report ``RPT_DMSK_TS_STOCKNEW``.

Served by datacenter-web rather than push2. It carries EastMoney's own
super-large and large in/outflow, and ``PRIME_INFLOW`` equals their net sum
exactly, which is push2's f62. It has no medium / small split and holds only
the latest session (a past ``TRADE_DATE`` filter answers 9201 "返回数据为空"),
refreshed during trading hours.

Read whole on the core source protocol (``eastmoney_windows.read_window``),
sorted by ``SECUCODE`` as before; its answers go into the run capture.
"""

from __future__ import annotations

from datetime import date, datetime

import polars as pl

from cnequity.adapters.eastmoney.capital import _rows_for_report_date
from cnequity.adapters.eastmoney.common import _to_float, symbol_from_secucode
from cnequity.adapters.eastmoney.em_auth import EastMoneyClient
from cnequity.config import Config
from cnequity.datasets.eastmoney_windows import ShareholderCapture, read_window
from cnequity.domain.market_time import last_closed_session, shanghai_today

DATASET = "fund_flow"
SOURCE = "eastmoney"
REPORT = "RPT_DMSK_TS_STOCKNEW"
COLUMNS = (
    "SECUCODE,TRADE_DATE,PRIME_INFLOW,SUPERDEAL_INFLOW,SUPERDEAL_OUTFLOW,"
    "BIGDEAL_INFLOW,BIGDEAL_OUTFLOW"
)


def _net(item: dict, inflow: str, outflow: str) -> float | None:
    inflow_value, outflow_value = _to_float(item.get(inflow)), _to_float(item.get(outflow))
    if inflow_value is None or outflow_value is None:
        return None
    return inflow_value - outflow_value


def parse(raw: list[dict], trade_date: date) -> pl.DataFrame:
    rows = []
    for item in _rows_for_report_date(raw, "TRADE_DATE", trade_date):
        sym = symbol_from_secucode(item.get("SECUCODE"))
        if not sym:
            continue
        rows.append(
            {
                "symbol": sym,
                "trade_date": trade_date,
                "main_net_inflow": _to_float(item.get("PRIME_INFLOW")),
                "super_large_net_inflow": _net(item, "SUPERDEAL_INFLOW", "SUPERDEAL_OUTFLOW"),
                "large_net_inflow": _net(item, "BIGDEAL_INFLOW", "BIGDEAL_OUTFLOW"),
                "medium_net_inflow": None,
                "small_net_inflow": None,
            }
        )
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(
        rows, schema_overrides={"medium_net_inflow": pl.Float64, "small_net_inflow": pl.Float64}
    ).unique(subset=["symbol", "trade_date"], keep="last")


def fetch_fund_flow_datacenter(
    trade_date: date,
    *,
    client: EastMoneyClient | None = None,
    config: Config | None = None,
    run_id: str | None = None,
    now: datetime | None = None,
) -> pl.DataFrame:
    """``fund_flow`` for *trade_date* from 千股千评 (the latest session only).

    Main, super-large and large match push2; medium and small stay null, since
    the report gives only their sum (the four nets sum to zero).
    """
    if trade_date >= shanghai_today(now) and last_closed_session(now) != trade_date:
        # The report is refreshed intraday under today's TRADE_DATE.
        raise RuntimeError(
            f"fund_flow: {REPORT} for {trade_date.isoformat()} is not final before the 15:30 close"
        )
    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)
    scope = f"daily:{trade_date.isoformat()}"
    capture = None
    if config is not None and run_id is not None and config.should_archive_raw(DATASET):
        from cnequity.storage.raw_archive import begin_capture

        capture = ShareholderCapture(
            dataset=DATASET,
            run_id=run_id,
            source=SOURCE,
            request_scope=scope,
            nonce=begin_capture(config, DATASET, run_id, source=SOURCE, request_scope=scope),
        )
    try:
        raw = read_window(
            REPORT,
            COLUMNS,
            "",
            key=f"{DATASET}:{scope}",
            client=client,
            config=config,
            archive_context=capture,
        )
    finally:
        if owns:
            client.close()
    return parse(raw, trade_date)
