"""Dated exchange publications and live order/fee observations.

A settlement is a different observation from that session's trading terms.
Never project a latest-only file onto an earlier trading day.
"""

from __future__ import annotations

import csv
import json
import math
import re
from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import httpx
import polars as pl

from cnequity.datasets.derivatives import gfex, guosheng, shfe
from cnequity.domain.derivatives import EXCHANGE_NAMES, EXCHANGES, parse_future_code
from cnequity.domain.futures_cost import SNAPSHOT_CUTOFF
from cnequity.domain.futures_products import product_spec
from cnequity.domain.market_time import SHANGHAI_TZ, shanghai_now
from cnequity.domain.schemas import FUTURES_TRADING_PARAMS_SCHEMA
from cnequity.domain.source_routes import source_enabled
from cnequity.sources.futures_exchange import (
    SOURCE,
    FuturesDayUnavailable,
    FuturesPayloadError,
    FuturesSourceBlocked,
    decode_text,
    fetch_bytes,
)
from equitylake_core.files import write_json_atomic

DATASET = "futures_trading_params"
SH = "https://www.shfe.com.cn/data/busiparamdata/future/"
CZ = "https://www.czce.com.cn/cn/DFSStaticFiles/Future/"
CF = "http://www.cffex.com.cn"
ORDERS = "https://openmd.shinnytech.com/t/md/symbols/latest_slim.json"
FEES = "https://www.9qihuo.com/qihuoshouxufei"
CODES = {"SHFE": "SHF", "INE": "INE", "DCE": "DCE", "CZCE": "CZC", "CFFEX": "CFE", "GFEX": "GFE"}
SCHEMA = {
    k: v
    for k, v in FUTURES_TRADING_PARAMS_SCHEMA.items()
    if k not in ("data_version", "fetched_at")
}
Row = dict[str, Any]


#: Every source :func:`read_day` may ask; each can be switched off on its own.
ROUTES = (SOURCE, guosheng.SOURCE, "qihuo9", "shinny")


def _row(
    code: str,
    exchange: str,
    day: date,
    phase: str,
    *,
    source: str = SOURCE,
    published: datetime | None = None,
    source_date: date | None = None,
) -> Row:
    contract = parse_future_code(code, exchange, day)
    return dict(
        symbol=contract.symbol,
        exchange=exchange,
        exchange_code=code,
        product=contract.product,
        trade_date=day,
        phase=phase,
        source=source,
        source_date=source_date or day,
        published_at=published,
    )


def _number(value: Any, *, margin: bool = False) -> float:
    x = float(value)
    if not math.isfinite(x) or x < 0 or (margin and not 0 < x <= 1):
        raise ValueError(f"invalid parameter {value!r}")
    return x


def _fee(row: Row, side: str, rate: float, per_lot: float) -> None:
    row[side + "_fee_rate"] = _number(rate)
    row[side + "_fee_per_lot"] = _number(per_lot)


def _margins(row: Row, long: Any, short: Any, prefix: str = "") -> None:
    # At expiration SHFE can settle a contract with zero remaining margin.
    for side, value in (("long", long), ("short", short)):
        if _number(value) > 0:
            row[prefix + side + "_margin_rate"] = _number(value, margin=True)


def _fraction(value: Any, scale: int) -> float:
    return float(Decimal(str(_number(value))) / scale)


def _percent(text: str) -> float:
    if not text.endswith("%"):
        raise ValueError("expected a percentage")
    return _fraction(text[:-1], 100)


def _flat_or_rate(text: str) -> tuple[float, float]:
    if text.startswith("万分之"):
        return _fraction(text[3:], 10000), 0
    if text.endswith("‱"):
        return _fraction(text[:-1], 10000), 0
    if text.removesuffix("/手").endswith("元"):
        return 0, _number(text.removesuffix("/手")[:-1])
    raise ValueError(f"unknown fee basis {text!r}")


def shanghai(body: bytes, day: date, phase: str) -> list[Row]:
    """The SHFE files include INE. DISCOUNTRATE is a multiplier, including zero."""
    js = json.loads(body)
    key = "Settlement" if phase == "settlement" else "ContractDailyTradeArgument"
    stamp = datetime.strptime(js["update_date"], "%Y%m%d %H:%M:%S").replace(tzinfo=SHANGHAI_TZ)
    ymd = day.strftime("%Y%m%d")
    if str(js["report_date"]) != ymd:
        raise ValueError("unexpected Shanghai report date")
    out = []
    for raw in js[key]:
        if raw["TRADINGDAY"] != ymd:
            raise ValueError("unexpected Shanghai trading day")
        code = raw["INSTRUMENTID"]
        product = code.rstrip("0123456789").upper()
        exchange = "INE" if product_spec("INE", product, "future") else "SHF"
        row = _row(code, exchange, day, phase, published=stamp)
        _margins(row, raw["SPEC_LONGMARGINRATIO"], raw["SPEC_SHORTMARGINRATIO"])
        hedge = "" if phase == "settlement" else "HDEGE_"
        _margins(row, raw[hedge + "LONGMARGINRATIO"], raw[hedge + "SHORTMARGINRATIO"], "hedge_")
        if phase == "settlement":
            rate = _number(raw["TRADEFEERATION"])
            fixed = _number(raw["TRADEFEEUNIT"])
            discount = _number(raw["DISCOUNTRATE"])
            _fee(row, "open", rate, fixed)
            _fee(row, "close", rate, fixed)
            _fee(row, "close_today", rate * discount, fixed * discount)
            if raw.get("HTRADEFEERATIO") is not None and raw.get("HTRADEFEEUNIT") is not None:
                _fee(row, "hedge", raw["HTRADEFEERATIO"], raw["HTRADEFEEUNIT"])
        out.append(row)
    return out


def zhengzhou(body: bytes, day: date) -> list[Row]:
    title, *lines = decode_text(body).splitlines()
    if day.isoformat() not in title:
        raise ValueError("unexpected Zhengzhou settlement date")
    out = []
    for raw in csv.DictReader(lines, delimiter="|"):
        code = raw["合约代码"].strip()
        row = _row(code, "CZC", day, "settlement")
        margin = _fraction(raw["交易保证金率(%)"], 100)
        _margins(row, margin, margin)
        mode = raw["手续费收取方式"].strip()
        if mode not in ("绝对值", "比例值"):
            raise ValueError(f"unknown fee basis {mode!r}")
        for side, field in (
            ("open", "交易手续费"),
            ("close", "交易手续费"),
            ("close_today", "日内平今仓交易手续费"),
        ):
            amount = _number(raw[field])
            if mode == "比例值":
                _fee(row, side, _fraction(amount, 10000), 0)
            else:
                _fee(row, side, 0, amount)
        out.append(row)
    return out


def financial(body: bytes, day: date, report: date) -> list[Row]:
    """CFFEX publishes a new schedule only on changes. Stop before the option table."""
    lines = csv.reader(decode_text(body).splitlines())
    if report > day or report.strftime("%Y%m%d") not in next(lines, [""])[0]:
        raise ValueError("unexpected CFFEX settlement date")
    if next(lines, [])[:4] != [
        "期货合约",
        "合约多头保证金标准",
        "合约空头保证金标准",
        "交易手续费标准",
    ]:
        raise ValueError("unknown CFFEX fee columns")
    out = []
    for fields in lines:
        if not fields or fields[0].startswith("期权"):
            break
        code, long, short, fee, _, factor = fields[:6]
        row = _row(code, "CFE", day, "settlement", source_date=report)
        _margins(row, _percent(long), _percent(short))
        rate, fixed = _flat_or_rate(fee)
        _fee(row, "open", rate, fixed)
        _fee(row, "close", rate, fixed)
        _fee(row, "close_today", rate * _percent(factor), fixed * _percent(factor))
        out.append(row)
    return out


def _cffex(day: date, config) -> list[Row]:
    # Use the dated index, not today's front page as an undated default.
    for i in range(1, 101):
        suffix = "" if i == 1 else f"_{i}"
        page = fetch_bytes(f"{CF}/cn/jscs{suffix}.html", config=config, page_marker=b"/sj/jscs/")
        reports = {
            datetime.strptime(d.decode(), "%Y%m%d").date()
            for d in re.findall(rb"/sj/jscs/\d{6}/\d{2}/(\d{8})_1\.csv", page)
        }
        eligible = [d for d in reports if d <= day]
        if eligible:
            report = max(eligible)
            url = f"{CF}/sj/jscs/{report:%Y%m}/{report:%d}/{report:%Y%m%d}_1.csv"
            return financial(fetch_bytes(url, config=config, as_of=report), day, report)
        pages = re.search(rb"nextPage\(\d+,\s*(\d+)\)", page)
        if not reports or not pages or i >= int(pages[1]):
            break
    raise FuturesDayUnavailable(f"CFFEX: no dated schedule for {day}")


def _extract_orders(response: httpx.Response) -> bytes:
    """Cache only the futures in the large cross-asset instrument directory."""
    modified = parsedate_to_datetime(response.headers["Last-Modified"]).astimezone(SHANGHAI_TZ)
    fields = (
        "exchange_id",
        "ins_id",
        "delivery_year",
        "delivery_month",
        "open_min_limit_order_volume",
        "close_min_limit_order_volume",
        "open_max_limit_order_volume",
        "close_max_limit_order_volume",
    )
    rows = [
        {k: item.get(k) for k in fields}
        for item in response.json().values()
        if item.get("class") == "FUTURE"
        and item.get("expired") is False
        and item.get("exchange_id") in CODES
    ]
    if not rows:
        raise ValueError("no live futures in instrument directory")
    return json.dumps([modified.isoformat(), rows]).encode()


def orders(body: bytes, day: date) -> list[Row]:
    when, items = json.loads(body)
    stamp = datetime.fromisoformat(when)
    out = []
    for raw in items:
        exchange = CODES[raw["exchange_id"]]
        code = raw["ins_id"]
        # Exclude non-monthly codes, such as DCE's separately quoted monthly averages.
        if not re.fullmatch(r"[a-zA-Z]+\d{3,4}", code):
            continue
        row = _row(
            code,
            exchange,
            day,
            "orders",
            source="shinny",
            published=stamp,
            source_date=stamp.date(),
        )
        if (
            row["symbol"].split(".")[0][-4:]
            != f"{raw['delivery_year'] % 100:02d}{raw['delivery_month']:02d}"
        ):
            raise ValueError(f"wrong contract year in {code}")
        for side in ("open", "close"):
            for bound in ("min", "max"):
                value = raw.get(f"{side}_{bound}_limit_order_volume")
                if isinstance(value, int) and value > 0:
                    row[f"{bound}_{side}_lots"] = value
            if row.get(f"min_{side}_lots", 0) > row.get(f"max_{side}_lots", math.inf):
                raise ValueError(f"inverted lot limits for {code}")
        out.append(row)
    return out


def quotes(body: bytes, day: date) -> list[Row]:
    """Read the quoted rates, never the rounded fee examples based on last prices."""
    text = body.decode("utf8")
    exchange = ""
    out = []
    for block in re.findall(r"<tr\b[^>]*>(.*?)</tr>", text, re.S):
        if "heyuealink" not in block:
            for key, name in EXCHANGE_NAMES.items():
                if name in block:
                    exchange = key
            continue
        match = re.search(r"<b>([a-zA-Z]+\d{3,4})</b>", block)
        if not match or not exchange:
            continue
        fields = [
            re.sub("<[^>]+>", "", x.split("<br")[0]).strip()
            for x in re.findall(r"<td\b[^>]*>(.*?)</td>", block, re.S)
        ]
        timestamp = re.search(r"手续费更新时间：([\d:. -]+)", block)
        if len(fields) != 13 or not timestamp:
            raise ValueError("unknown fee table layout")
        stamp = datetime.fromisoformat(timestamp[1]).replace(tzinfo=SHANGHAI_TZ)
        row = _row(
            match[1],
            exchange,
            day,
            "fees",
            source="qihuo9",
            published=stamp,
            source_date=stamp.date(),
        )
        _margins(row, _percent(fields[3]), _percent(fields[4]))
        for side, text_fee in zip(("open", "close", "close_today"), fields[6:9], strict=True):
            _fee(row, side, *_flat_or_rate(text_fee))
        out.append(row)
    return out


def _directory(cache: Path | None, config, now: datetime) -> bytes:
    # The source contains options and combinations too. Share a compact copy
    # across CLI calls and keep both the response timestamp and the file date.
    path = cache / "order-limits.json" if cache else None
    if path and path.is_file():
        try:
            fetched, data = json.loads(path.read_bytes())
            if 0 <= now.timestamp() - float(fetched) < 3600 and isinstance(data, str):
                return data.encode()
        except (OSError, ValueError, TypeError):
            pass
    body = fetch_bytes(ORDERS, source="shinny", config=config, ttl=3600, extract=_extract_orders)
    if path:
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            write_json_atomic(path, [now.timestamp(), body.decode()])
        except OSError:
            pass
    return body


def selected_exchanges(config) -> set[str]:
    exchanges = set(config.futures_exchanges or EXCHANGES)
    if config.futures_dce_route == "off":
        exchanges.discard("DCE")
    return exchanges


def dated_exchanges(config, day: date | None = None) -> set[str]:
    selected = selected_exchanges(config)
    if not source_enabled(config, SOURCE):
        selected -= {"SHF", "INE", "CZC", "CFE"}
    if not source_enabled(config, guosheng.SOURCE):
        selected -= set(guosheng.EXCHANGES.values())
    if day and day < gfex.FIRST_SESSION:
        selected.discard("GFE")
    if day and day < shfe.INE_FIRST_SESSION:
        selected.discard("INE")
    return selected


def _guosheng(day: date, config, requested: set[str]) -> list[Row]:
    out = []
    for exchange, code, rate in guosheng.margins(day, config):
        if exchange in requested:
            row = _row(code, exchange, day, "settlement", source=guosheng.SOURCE)
            _margins(row, rate, rate)
            out.append(row)
    return out


def read_day(
    day: date,
    exchanges: set[str],
    *,
    config=None,
    snapshots: bool = False,
    archive: bool = True,
    cache: Path | None = None,
    now: datetime | None = None,
    disabled: set[str] | None = None,
) -> tuple[pl.DataFrame, list[str]]:
    """Collect independent observations. A failed publisher cannot erase another."""
    out: list[Row] = []
    errors: list[str] = []
    now = shanghai_now(now)

    def collect(label: str, fetch: Callable[[], list[Row]]) -> None:
        try:
            rows = fetch()
            if not rows or len({r["symbol"] for r in rows}) != len(rows):
                raise ValueError("empty or duplicate contract list")
            selected = [r for r in rows if r["exchange"] in exchanges]
            if any(r["source_date"] > day for r in selected):
                raise ValueError("publication after the requested day")
            end = datetime.combine(day, SNAPSHOT_CUTOFF, tzinfo=SHANGHAI_TZ)
            out.extend(
                r
                for r in selected
                if r["phase"] not in ("orders", "fees") or r["published_at"] < end
            )
        except (
            FuturesDayUnavailable,
            FuturesPayloadError,
            FuturesSourceBlocked,
            KeyError,
            IndexError,
            TypeError,
            ValueError,
            AttributeError,
            OverflowError,
            csv.Error,
        ) as exc:
            errors.append(f"{label}: {exc}")

    def enabled(source: str) -> bool:
        return source not in (disabled or set()) and source_enabled(config, source)

    if enabled(SOURCE):
        if exchanges & {"SHF", "INE"}:

            def sh(phase: str, key: str) -> list[Row]:
                body = fetch_bytes(f"{SH}{key}{day:%Y%m%d}.dat", config=config, as_of=day)
                return shanghai(body, day, phase)

            collect("SHF/INE trading", lambda: sh("trading", "ContractDailyTradeArgument"))
            if archive:
                collect("SHF/INE settlement", lambda: sh("settlement", "Settlement"))
        if archive and "CZC" in exchanges:
            url = f"{CZ}{day:%Y}/{day:%Y%m%d}/FutureDataClearParams.txt"
            collect(
                "CZC settlement", lambda: zhengzhou(fetch_bytes(url, config=config, as_of=day), day)
            )
        if "CFE" in exchanges:
            collect("CFE settlement", lambda: _cffex(day, config))
    if archive and enabled(guosheng.SOURCE):
        requested = exchanges.intersection(guosheng.EXCHANGES.values())
        if day < gfex.FIRST_SESSION:
            requested.discard("GFE")
        if requested:
            before = len(out)
            collect("Guosheng settlement", lambda: _guosheng(day, config, requested))
            if len(out) > before:
                for missing in sorted(requested - {r["exchange"] for r in out[before:]}):
                    errors.append(f"Guosheng: missing {missing} settlement for {day}")
    if snapshots and day < now.date():
        errors.append("latest order and fee observations cannot be used for a past session")
    elif snapshots:
        if enabled("qihuo9"):
            collect(
                "qihuo9",
                lambda: quotes(
                    fetch_bytes(
                        FEES, config=config, source="qihuo9", page_marker=b"heyuealink", ttl=600
                    ),
                    day,
                ),
            )
        if enabled("shinny"):
            collect("shinny", lambda: orders(_directory(cache, config, now), day))
    return pl.DataFrame(out, schema=SCHEMA), errors
