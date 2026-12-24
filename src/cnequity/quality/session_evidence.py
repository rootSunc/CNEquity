"""Reproduce the exact historical print, factor or halt from reviewed responses."""

from __future__ import annotations

import io
import json
import re
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal

from cnequity.datasets.adj_factors.sina import to_sina_symbol
from cnequity.datasets.daily_bars.baostock_history import reviewed_observation, reviewed_suspension
from cnequity.datasets.daily_bars.sina import _KLINE_URL
from cnequity.domain.symbols import is_baostock_stock, to_baostock_symbol
from cnequity.domain.trading_status import DERIVED_BAR_GAP_SOURCE
from cnequity.quality.legacy_answers import FIELDS, reviewed_capture, reviewed_dayk

BAR_KINDS = ("listing_bars", "interrupted_bars")
HALT_KINDS = ("snapshot_halts", "warning_halts", "issuer_halts", "inferred_halts")


def _sina_bar(packet, symbol, day):
    prefix = f"{_KLINE_URL}?symbol={to_sina_symbol(symbol)}&scale=240&ma=no&datalen="
    if not re.fullmatch(re.escape(prefix) + r"[1-9][0-9]*", packet["url"]):
        raise ValueError("Wrong unadjusted quote URL")
    data = json.loads(reviewed_capture(packet, packet["url"], day), parse_float=Decimal)
    if not isinstance(data, list) or len({row["day"] for row in data}) != len(data):
        raise ValueError("Duplicate or malformed daily quotes")
    [quote] = [r for r in data if r["day"] == str(day)]
    return [Decimal(str(quote[k])) for k in FIELDS[:5]]


def factor_levels(packet, symbol, day):
    """Read only stock HFQ. Reject a mislabelled series or multiple levels on one date."""
    code = to_sina_symbol(symbol)
    url = f"https://finance.sina.com.cn/realstock/company/{code}/hfq.js"
    body = reviewed_capture(packet, url, day).decode()
    match = re.fullmatch(
        r"var\s+" + re.escape(code) + r"hfq\s*=\s*(\{.*\})\s*;?\s*(?:/\*.*?\*/)?\s*", body, re.S
    )
    if not match:
        raise ValueError("Wrong stock factor series")
    payload = json.loads(match[1], parse_float=Decimal)
    levels = {}
    for v in payload["data"]:
        effective = date.fromisoformat(v["d"])
        factor = float(v["f"])
        if "s" in v or effective in levels or not 0 < factor < float("inf"):
            raise ValueError("Invalid stock factor")
        levels[effective] = factor
    if not levels or len(levels) != int(payload["total"]):
        raise ValueError("Incomplete stock factors")
    return levels


def confirmed_print(kind, symbol, day, proof):
    """Three unadjusted quotes must agree down to the share. Keep published amounts."""
    if kind not in BAR_KINDS or not is_baostock_stock(symbol):
        raise ValueError("Unsupported gap review")
    obs = reviewed_observation(proof["bao"], to_baostock_symbol(symbol), day)
    values = [Decimal(obs[k]) for k in FIELDS]
    o, h, low, c, n, amount = values
    line = reviewed_dayk(proof["dayk"], symbol, day)
    if (
        obs["tradestatus"] != "1"
        or obs["isST"] != "0"
        or not all(v.is_finite() for v in values)
        or not 0 < low <= min(o, c) <= max(o, c) <= h
        or not 0 < n < 2**63
        or int(n) != n
        or amount <= 0
        or not line
        or any(type(v) not in (int, Decimal) for v in line)
        or line[:5] != values[:5]
        or _sina_bar(proof["sina"], symbol, day) != values[:5]
    ):
        raise ValueError("Conflicting historical stock print")
    yuan = Decimal(line[5])
    if not yuan.is_finite() or yuan <= 0 or yuan != int(yuan):
        raise ValueError("Expected exchange turnover rounded to yuan")
    # At a single price a truncated vendor amount can differ by one yuan.
    # Require the published exchange amount to round from price times shares.
    listing = kind == "listing_bars"
    if listing and low == h:
        exact = low * n
        if not (
            yuan == exact.quantize(Decimal(1), rounding=ROUND_HALF_UP)
            and amount in (yuan, Decimal(int(exact)))
        ):
            raise ValueError("Conflicting single-price turnover")
    elif (listing and amount != yuan) or not (
        low * n <= amount <= h * n and amount.quantize(Decimal(1), rounding=ROUND_HALF_UP) == yuan
    ):
        raise ValueError("Conflicting turnover")
    packet = proof["dayk" if listing else "bao"]
    return dict(
        symbol=symbol,
        trade_date=day,
        open=float(o),
        high=float(h),
        low=float(low),
        close=float(c),
        volume=int(n),
        amount=float(yuan if listing else amount),
        pre_close=None,
        source="exchange" if listing else "baostock",
        data_version="v2",
        fetched_at=datetime.fromisoformat(packet["captured_at"]),
    )


def _issuer_text(proof, symbol, day):
    from pypdf import PdfReader

    packet = proof["notice"]
    path = proof["index"]["url"]
    if (
        not re.fullmatch(r"finalpage/\d{4}-\d{2}-\d{2}/\d+\.PDF", path)
        or proof["index"]["symbol"] != symbol
    ):
        raise ValueError("Invalid issuer disclosure")
    raw = reviewed_capture(packet, "https://static.cninfo.com.cn/" + path, day)
    pdf = PdfReader(io.BytesIO(raw))
    text = "".join("".join(p.extract_text() for p in pdf.pages).split())
    if f"证券代码：{symbol[:6]}证券简称：" not in text:  # i18n-ignore
        raise ValueError("Wrong security in disclosure")
    return text


def _check_notice(kind, symbol, day, proof):
    """The announcement's actual dates matter, including the last day before ST removal."""
    start, resume = (date.fromisoformat(proof[k]) for k in ("start", "resume"))
    if not start <= day < resume:
        raise ValueError("Session outside the announced halt")

    def stamp(d):
        return f"{d.year}年{d.month}月{d.day}日"  # i18n-ignore

    text = _issuer_text(proof, symbol, day)
    a, b = stamp(start), stamp(resume)
    if kind == "issuer_halts":
        stop = f"自{a}起停牌"  # i18n-ignore
        restart = f"自{b}起复牌"  # i18n-ignore
        valid = symbol.endswith(".BJ") and stop in text and restart in text
    else:
        removal = r"（星期.）开市起撤销其他风险警示"  # i18n-ignore
        interval = f"于{a}至{stamp(resume - timedelta(days=1))}停牌"  # i18n-ignore
        valid = f"证券代码：{symbol[:6]}证券简称：ST" in text and (  # i18n-ignore
            (symbol.endswith(".SH") and interval in text)
            or (
                symbol.endswith(".SZ")
                and resume == start + timedelta(days=1)
                and re.search(re.escape(a) + r"（星期.）停牌一天", text)  # i18n-ignore
                and re.search(re.escape(b) + removal, text)
            )
        )
    if not valid:
        raise ValueError("Unconfirmed halt or risk designation")


def confirmed_halt(kind, symbol, day, proof, previous):
    inferred = kind == "inferred_halts"
    expected_trading = not inferred
    sources = (DERIVED_BAR_GAP_SOURCE,) if inferred else ("eastmoney", "tdx_protocol")
    if (
        kind not in HALT_KINDS
        or previous["is_trading"] is not expected_trading
        or previous["status"] != ("suspended" if inferred else "normal")
        or previous["source"] not in sources
        or type(previous["risk_warning"]) is not bool
        or previous.get("data_version", "v1") != "v1"
    ):
        raise ValueError("Unexpected original trading status")
    risk = previous["risk_warning"]
    if kind in ("warning_halts", "issuer_halts"):
        _check_notice(kind, symbol, day, proof)
    if kind == "issuer_halts":
        if risk:
            raise ValueError("Unexpected risk designation for issuer halt")
        # Unlike a read-time inference from notice titles, this stored row
        # is backed by the issuer's original CNINFO disclosure.
        source = "cninfo"
        stamp = proof["notice"]["captured_at"]
    else:
        if not is_baostock_stock(symbol):
            raise ValueError("Expected a mainland stock")
        obs = reviewed_suspension(proof["bao"], to_baostock_symbol(symbol), day)
        flagged = obs["isST"] == "1"
        if (kind == "warning_halts" and (risk or not flagged)) or (
            kind in ("snapshot_halts", "inferred_halts") and risk != flagged
        ):
            raise ValueError("Risk designation conflicts with the approved action")
        line = reviewed_dayk(proof["dayk"], symbol, day)
        if line is not None and (
            line[4:] != [0, 0] or any(type(v) not in (int, Decimal) for v in line)
        ):
            raise ValueError("Exchange print conflicts with halt")
        source = "baostock"
        risk = flagged
        stamp = proof["bao"]["captured_at"]
    return dict(
        symbol=symbol,
        trade_date=day,
        is_trading=False,
        status="suspended",
        risk_warning=risk,
        source=source,
        data_version="v1",
        fetched_at=datetime.fromisoformat(stamp),
    )
