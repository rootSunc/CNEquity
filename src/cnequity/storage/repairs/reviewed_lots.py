"""Reconcile total shares with the day's block trades for reviewed Beijing bars."""

from __future__ import annotations

import math
from decimal import Decimal

LOT_KINDS = ("lot_history", "lot_inclusive", "lot_block")


def _block_totals(item):
    """Match each print to the refreshed and stored daily summaries."""
    symbol, day = item["symbol"], item["trade_date"]
    stored, report = item["block_trade"], item["block_report"]
    if (
        stored["source"] != "eastmoney"
        or report["symbol"] != symbol
        or report["trade_date"] != day
        or any(
            report[k] != stored[k] for k in ("symbol", "trade_date", "price", "volume", "amount")
        )
    ):
        raise ValueError("Block summary changed after review")
    ranks = set()
    shares, yuan = 0, Decimal(0)
    for trade in item["prints"]:
        rank = trade["DAILY_RANK"]
        volume = trade["DEAL_VOLUME"]
        price = Decimal(str(trade["DEAL_PRICE"]))
        amount = Decimal(str(trade["DEAL_AMT"]))
        if (
            trade["SECUCODE"] != symbol
            or trade["TRADE_DATE"] != f"{day} 00:00:00"
            or trade["CLOSE_PRICE"] != item["prior_bar"]["close"]
            or type(rank) is not int
            or rank <= 0
            or rank in ranks
            or type(volume) is not int
            or volume <= 0
            or not price.is_finite()
            or price <= 0
            or not amount.is_finite()
            or price * volume != amount
        ):
            raise ValueError("Unverified or duplicate block print")
        ranks.add(rank)
        shares += volume
        yuan += amount
    # The daily report uses ten thousand shares and ten thousand yuan.
    if (
        not ranks
        or shares != Decimal(str(stored["volume"])) * 10_000
        or yuan != Decimal(str(stored["amount"])) * 10_000
    ):
        raise ValueError("Block prints do not reconcile with the summary")
    return shares, yuan


def validate_lot_total(item, kind):
    """Validate the total as reported, never synthesize a trade or add a block twice."""
    ths = item["ths"]
    total, amount = ths["volume"], ths["amount"]
    if not math.isfinite(amount) or not math.isclose(
        amount, item["tdx"]["amount"], rel_tol=1e-7, abs_tol=1
    ):
        raise ValueError("Conflicting total turnover")
    if kind == "lot_history":
        if any(k in item for k in ("block_trade", "block_report", "prints")):
            raise ValueError("Block evidence requires separate review")
        shares, yuan = 0, Decimal(0)
    else:
        shares, yuan = _block_totals(item)
    difference = total - item["sina"]["volume"]
    if difference != (shares if kind == "lot_block" else 0):
        raise ValueError("Share difference does not match the reviewed block scope")
    # Block prices may lie outside the auction range. Test the residual only.
    auction = total - shares
    turnover = Decimal(str(amount)) - yuan
    if auction <= 0 or not (
        Decimal(str(ths["low"])) * auction <= turnover <= Decimal(str(ths["high"])) * auction
    ):
        raise ValueError("Unexplained auction turnover")
