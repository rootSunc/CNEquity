"""``fund_flow_ths`` from 同花顺's per-stock money-flow ranking (``sources.ths_funds``)."""

from __future__ import annotations

from datetime import date

import polars as pl

from cnequity.domain.symbols import format_symbol, infer_exchange_from_code, is_all_a_symbol
from cnequity.sources.ths_funds import (
    ThsFundFlowError,
    _amount,
    _percent,
    _reject_placeholder,
    _split,
    _sweep,
    _text,
    _wire_recorder,
    require_closed_session,
)

STOCK_HEADER = [
    "序号", "股票代码", "股票简称", "最新价", "涨跌幅", "换手率",
    "流入资金(元)", "流出资金(元)", "净额(元)", "成交额(元)",
]  # fmt: skip
COLUMNS = {
    "symbol": pl.Utf8,
    "trade_date": pl.Date,
    "inflow": pl.Float64,
    "outflow": pl.Float64,
    "net_inflow": pl.Float64,
    "amount": pl.Float64,
    "change_pct": pl.Float64,
    "turnover_pct": pl.Float64,
}


def parse_stock_page(page_html: str, trade_date: date) -> tuple[list[dict], int | None]:
    header, rows, info = _split(page_html)
    _reject_placeholder(rows, info, "stock")
    if header != STOCK_HEADER:
        raise ThsFundFlowError(f"同花顺 stock money-flow columns changed: {header}")
    out: list[dict] = []
    for cells in rows:
        if len(cells) != len(STOCK_HEADER):
            raise ThsFundFlowError(f"同花顺 stock row has {len(cells)} cells: {cells[:3]}")
        code = _text(cells[1]).zfill(6)
        exchange = infer_exchange_from_code(code)
        if exchange is None or not is_all_a_symbol(code, exchange):
            continue
        out.append(
            {
                "symbol": format_symbol(code, exchange),
                "trade_date": trade_date,
                "inflow": _amount(_text(cells[6])),
                "outflow": _amount(_text(cells[7])),
                "net_inflow": _amount(_text(cells[8])),
                "amount": _amount(_text(cells[9])),
                "change_pct": _percent(_text(cells[4])),
                "turnover_pct": _percent(_text(cells[5])),
            }
        )
    return out, info[1] if info else None


def fetch_fund_flow_ths(
    trade_date: date, *, config=None, run_id: str | None = None
) -> pl.DataFrame:
    require_closed_session(trade_date)
    recorder = _wire_recorder(config, "fund_flow_ths", trade_date, run_id)
    rows = _sweep(
        "stock", lambda text: parse_stock_page(text, trade_date), config, recorder=recorder
    )
    if not rows:
        raise ThsFundFlowError("同花顺 stock money flow returned no rows")
    return pl.DataFrame(rows, schema=COLUMNS).unique(
        subset=["symbol", "trade_date"], keep="first", maintain_order=True
    )
