"""``sector_fund_flow_ths`` from 同花顺's industry and concept money-flow rankings."""

from __future__ import annotations

from datetime import date

import polars as pl

from cnequity.sources.ths_funds import (
    _CODE_HREF,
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

BOARD_HEADER = [
    "序号", "行业", "行业指数", "涨跌幅", "流入资金(亿)", "流出资金(亿)",
    "净额(亿)", "公司家数", "领涨股", "涨跌幅", "当前价(元)",
]  # fmt: skip
COLUMNS = {
    "sector_code": pl.Utf8,
    "sector_name": pl.Utf8,
    "board_type": pl.Utf8,
    "trade_date": pl.Date,
    "sector_index": pl.Float64,
    "change_pct": pl.Float64,
    "inflow": pl.Float64,
    "outflow": pl.Float64,
    "net_inflow": pl.Float64,
    "company_count": pl.Int64,
}


def parse_board_page(
    page_html: str, trade_date: date, board_type: str
) -> tuple[list[dict], int | None]:
    header, rows, info = _split(page_html)
    _reject_placeholder(rows, info, board_type)
    if header != BOARD_HEADER:
        raise ThsFundFlowError(f"同花顺 {board_type} money-flow columns changed: {header}")
    out: list[dict] = []
    for cells in rows:
        if len(cells) != len(BOARD_HEADER):
            raise ThsFundFlowError(f"同花顺 {board_type} row has {len(cells)} cells")
        code = _CODE_HREF.search(cells[1])
        if code is None:
            raise ThsFundFlowError(f"同花顺 {board_type} row without a board code: {cells[1]}")
        count = _text(cells[7])
        out.append(
            {
                "sector_code": code.group(1),
                "sector_name": _text(cells[1]),
                "board_type": board_type,
                "trade_date": trade_date,
                "sector_index": _amount(_text(cells[2])),
                "change_pct": _percent(_text(cells[3])),
                "inflow": _amount(_text(cells[4]) + "亿"),
                "outflow": _amount(_text(cells[5]) + "亿"),
                "net_inflow": _amount(_text(cells[6]) + "亿"),
                "company_count": int(count) if count.isdigit() else None,
            }
        )
    return out, info[1] if info else None


def fetch_sector_fund_flow_ths(
    trade_date: date, *, config=None, run_id: str | None = None
) -> pl.DataFrame:
    require_closed_session(trade_date)
    recorder = _wire_recorder(config, "sector_fund_flow_ths", trade_date, run_id)
    rows: list[dict] = []
    for kind in ("industry", "concept"):
        rows.extend(
            _sweep(
                kind,
                lambda text, k=kind: parse_board_page(text, trade_date, k),
                config,
                recorder=recorder,
            )
        )
    if not rows:
        raise ThsFundFlowError("同花顺 board money flow returned no rows")
    return pl.DataFrame(rows, schema=COLUMNS).unique(
        subset=["sector_code", "board_type", "trade_date"], keep="first", maintain_order=True
    )
