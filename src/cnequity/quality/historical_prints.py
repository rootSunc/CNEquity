"""Cross-check unadjusted stock prints, including a separately reported previous close."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime
from decimal import ROUND_HALF_UP, Decimal

from cnequity.datasets.daily_bars.baostock_history import reviewed_observation
from cnequity.datasets.daily_bars.tdx import DailyBars, page_request
from cnequity.domain.symbols import is_baostock_stock, to_baostock_symbol
from cnequity.quality.legacy_answers import FIELDS, reviewed_capture, reviewed_dayk
from cnequity.quality.session_evidence import factor_levels

HISTORY_KINDS = ("historical_prints", "duplicated_print", "previous_closes")
_DETAIL = "date,code,open,high,low,close,preclose,volume,amount,adjustflag,tradestatus,pctChg,isST"


def _details(packet, code, day):
    rows = packet["rows"]
    digest = hashlib.sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest()
    captured = datetime.fromisoformat(packet["captured_at"])
    if (
        packet["fields"] != _DETAIL
        or packet["code"] != code
        or packet["frequency"] != "d"
        or packet["adjustflag"] != "3"
        or captured.tzinfo is None
        or captured.date() <= day
        or captured > datetime.now(UTC)
        or digest != packet["sha256"]
    ):
        raise ValueError("Invalid unadjusted previous close capture")
    result = {}
    for values in rows:
        row = dict(zip(_DETAIL.split(","), values, strict=True))
        d = date.fromisoformat(row["date"])
        if (
            row["code"] != code
            or row["adjustflag"] != "3"
            or d in result
            or not packet["start"] <= row["date"] <= packet["end"]
        ):
            raise ValueError("Mismatched or duplicate previous close")
        result[d] = row
    return result


def _tencent(packet, code, year, day):
    url = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={code},day,{year}-01-01,{year}-12-31,640,"
    data = json.loads(reviewed_capture(packet, url, day), parse_float=Decimal)
    if data["code"] != 0:
        raise ValueError("Invalid unadjusted Tencent series")
    prices = {}
    for row in data["data"][code]["day"]:
        d = date.fromisoformat(row[0])
        if d in prices or d.year != int(year):
            raise ValueError("Wrong or duplicate Tencent session")
        o, c, h, low, lots = map(Decimal, row[1:6])
        prices[d] = [o, h, low, c, lots * 100]
    return prices


def _tdx(packet, symbol, start, end):
    request = page_request(symbol, packet["offset"])
    frame = reviewed_capture(packet, request.url, end)
    rows = DailyBars(start, end).parse(request, frame)
    result = {r["trade_date"]: [Decimal(str(r[k])) for k in FIELDS] for r in rows}
    if not result or len(result) != len(rows):
        raise ValueError("Missing or duplicate TDX observations")
    return result


class StockHistory:
    """Bind the detailed response and the independent prices to the reviewed security."""

    def __init__(self, symbol, proof, start, end):
        if not is_baostock_stock(symbol):
            raise ValueError("Expected a mainland stock")
        self.symbol = symbol
        self.proof = proof
        self.code = to_baostock_symbol(symbol)
        self.detail = _details(proof["snapshot"], self.code, end)
        self.stamp = datetime.fromisoformat(proof["snapshot"]["captured_at"])
        self.tdx = _tdx(proof["tdx"], symbol, start, end)
        self.tencent = {}
        for year, packet in proof["qq"].items():
            self.tencent.update(_tencent(packet, self.code.replace(".", ""), year, end))
        self.levels = factor_levels(proof["hfq"], symbol, end)

    def verify_unit_factor(self, start, end):
        level = self.levels[max(d for d in self.levels if d <= start)]
        if level != 1 or any(start < d <= end and value != 1 for d, value in self.levels.items()):
            raise ValueError("Factor change in the reviewed interval")

    def quote(self, day):
        obs = reviewed_observation(self.proof["bao"][str(day.year)], self.code, day)
        detail = self.detail[day]
        price = [Decimal(obs[k]) for k in FIELDS]
        o, h, low, c, n, amount = price
        exchange = reviewed_dayk(self.proof["dayk"], self.symbol, day)
        if (
            any(obs[k] != detail[k] for k in (*FIELDS, "tradestatus", "isST"))
            or obs["tradestatus"] != "1"
            or obs["isST"] != "0"
            or not all(v.is_finite() for v in price)
            or not 0 < low <= min(o, c) <= max(o, c) <= h
            or not 0 < n < 2**63
            or int(n) != n
            or not low * n <= amount <= h * n
            or not exchange
            or any(type(v) not in (int, Decimal) for v in exchange)
            or not low * n <= exchange[5] <= h * n
            or not exchange[:5] == price[:5] == self.tencent.get(day) == self.tdx.get(day, [])[:5]
        ):
            raise ValueError(f"Unconfirmed historical price or volume on {day}")
        return price, exchange

    def bar(self, kind, item, day, previous):
        price, exchange = self.quote(day)
        previous_price, _ = self.quote(previous)
        pre = Decimal(self.detail[day]["preclose"])
        if previous_price[3] != pre:
            raise ValueError("Reported previous close differs from the preceding session")
        if kind == "historical_prints":
            # The exchange and BaoStock must match exactly. TDX encodes turnover
            # as a float, so check its independently decoded value to the yuan.
            if (
                price != exchange
                or self.tdx[day][5].quantize(Decimal(1), rounding=ROUND_HALF_UP) != price[5]
                or [item["volume"], item["amount"], Decimal(str(item["pre_close"]))]
                != [price[4], price[5], pre]
                or item["factor"] != 1
            ):
                raise ValueError("Conflicting historical turnover, previous close or factor")
            o, h, low, c, n, amount = price
            return dict(
                symbol=self.symbol,
                trade_date=day,
                open=float(o),
                high=float(h),
                low=float(low),
                close=float(c),
                pre_close=float(pre),
                volume=int(n),
                amount=float(amount),
                source="baostock",
                data_version="v2",
                fetched_at=self.stamp,
            )
        prior = item["prior_bar"]
        old = {**prior, "trade_date": day}
        if kind == "previous_closes":
            if (
                any(
                    Decimal(str(prior[k])) != value
                    for k, value in zip(FIELDS[:5], price[:5], strict=True)
                )
                or prior["pre_close"] is None
                or prior["pre_close"] == float(pre)
                or item["pre_close"] != float(pre)
            ):
                raise ValueError("Unexpected original print or previous close")
            return dict(old, pre_close=float(pre), fetched_at=self.stamp)
        if kind != "duplicated_print":
            raise ValueError("Unknown historical correction")
        replacement = item["replacement"]
        if (
            exchange != self.tdx[day]
            or prior["pre_close"] != float(pre)
            or any(Decimal(str(replacement[k])) != v for k, v in zip(FIELDS, exchange, strict=True))
            or set(replacement) != set(FIELDS)
            or all(prior[k] == replacement[k] for k in FIELDS[:5])
        ):
            raise ValueError("Unconfirmed duplicate replacement")
        return dict(
            old,
            **replacement,
            source="exchange",
            fetched_at=datetime.fromisoformat(self.proof["dayk"]["captured_at"]),
        )
