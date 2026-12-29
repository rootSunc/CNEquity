"""Minimum limit orders, exchange publications and offline budget estimates."""

from __future__ import annotations

import asyncio
import json
from datetime import date, datetime, timedelta

import httpx
import polars as pl
import pytest
from click.testing import CliRunner
from fastapi import FastAPI
from fastapi.testclient import TestClient
from tests.catalog_seed import compact_into_lake

import cnequity as cne
from cnequity.cli.main import cli
from cnequity.config import Config
from cnequity.datasets.derivatives import params as feeds
from cnequity.domain.futures_cost import estimate, resolve_params
from cnequity.domain.market_time import SHANGHAI_TZ
from cnequity.domain.schemas import SchemaValidationError, validate_dataframe, with_provenance
from cnequity.mcp_server import realtime as mcp
from cnequity.quality.derivative_checks import derivative_findings
from cnequity.realtime import params as live
from cnequity.realtime.api import Client
from cnequity.serve.realtime_routes import install_realtime_routes
from cnequity.steps.derivatives import step_futures_trading_params
from cnequity.storage.parquet import StagingWriter
from equitylake_core.realtime import RealtimeResult

DAY = date(2026, 12, 29)
NOW = datetime(2026, 12, 29, 10, tzinfo=SHANGHAI_TZ)
PREVIOUS = DAY - timedelta(days=1)


def limits():
    raw = {
        "exchange_id": "CZCE",
        "ins_id": "AP701",
        "class": "FUTURE",
        "expired": False,
        "delivery_year": 2027,
        "delivery_month": 1,
        "min_limit_order_volume": 1,
        "open_min_limit_order_volume": 2,
        "close_min_limit_order_volume": 1,
        "open_max_limit_order_volume": 100,
        "close_max_limit_order_volume": 50,
    }
    response = httpx.Response(
        200,
        headers={"Last-Modified": "Tue, 29 Dec 2026 00:01:00 GMT"},
        json={
            "CZCE.AP701": raw,
            "expired": dict(raw, expired=True),
            "index": dict(raw, **{"class": "FUTURE_INDEX"}),
        },
    )
    return feeds.orders(feeds._extract_orders(response), DAY)


def fees():
    text = """<tr><th>郑州商品交易所</th></tr>
    <tr><td class='heyuealink' title='手续费更新时间：2026-12-28 22:15:12.123'><b>AP701</b></td>
    <td>111</td><td>999</td><td>10%</td><td>12%</td><td>0元</td>
    <td>1‱<br><nobr>(0.1元)</nobr></td><td>2元</td><td>0元</td>
    <td>0</td><td>0</td><td>0</td><td></td></tr>"""
    return feeds.quotes(text.encode(), DAY)


def raw():
    return pl.DataFrame(limits() + fees(), schema=feeds.SCHEMA)


def resolve(df):
    return resolve_params(df, DAY, previous=PREVIOUS, at=NOW)


def test_separate_open_close_and_exact_budget():
    frame = resolve(raw())
    assert frame.select("min_open_lots", "min_close_lots", "max_open_lots", "max_close_lots").row(
        0
    ) == (2, 1, 100, 50)
    assert frame.select("open_fee_rate", "close_fee_per_lot", "close_today_fee_per_lot").row(0) == (
        0.0001,
        2.0,
        0.0,
    )
    out = estimate(frame, pl.DataFrame(), side="short", price=5000, capital=12010)
    assert out.select("min_open_fee", "min_margin", "min_capital", "within_budget").row(0) == (
        10,
        12000,
        12010,
        True,
    )
    over = estimate(
        frame, pl.DataFrame(), price=5000, margin_rate=0.13, fee_per_lot=3, capital=13005.99
    )
    assert over.select("min_open_fee", "min_margin", "within_budget").row(0) == (6, 13000, False)
    assert over["open_fee_rate"][0] == 0.0001
    assert estimate(frame, pl.DataFrame(), price=5000, fee_per_lot=0)["min_open_fee"][0] == 0


def test_stale_missing_unknowns_never_affordable():
    for rows in [
        fees(),
        limits(),
        [dict(r, published_at=NOW - timedelta(days=4)) for r in limits() + fees()],
    ]:
        out = estimate(
            resolve(pl.DataFrame(rows, schema=feeds.SCHEMA)),
            pl.DataFrame(),
            price=5000,
            capital=999999,
        )
        assert out["min_capital"][0] is None
        assert out["within_budget"][0] is None
    old = pl.DataFrame({"last": [5010.0], "session_date": [PREVIOUS], "symbol": ["AP2701.CZC"]})
    assert estimate(resolve(raw()), old)["cost_status"][0] == "stale_price"
    assert resolve(raw().with_columns(published_at=pl.lit(NOW + timedelta(days=1)))).is_empty()


def test_session_and_settlement_are_independent():
    base = {
        "INSTRUMENTID": "au2702",
        "TRADINGDAY": "20261229",
        "SPEC_LONGMARGINRATIO": "0.14",
        "SPEC_SHORTMARGINRATIO": "0.14",
        "HDEGE_LONGMARGINRATIO": "0.13",
        "HDEGE_SHORTMARGINRATIO": "0.13",
    }
    file = {
        "report_date": "20261229",
        "update_date": "20261229 09:00:00",
        "ContractDailyTradeArgument": [base, dict(base, INSTRUMENTID="sc2702")],
        "Settlement": [
            dict(
                base,
                SPEC_LONGMARGINRATIO="0.16",
                SHORTMARGINRATIO="0.15",
                LONGMARGINRATIO="0.15",
                TRADEFEERATION="0",
                TRADEFEEUNIT="10",
                DISCOUNTRATE="2",
            )
        ],
    }
    trading = feeds.shanghai(json.dumps(file).encode(), DAY, "trading")
    settlement = feeds.shanghai(json.dumps(file).encode(), DAY, "settlement")
    assert trading[1]["exchange"] == "INE"
    assert settlement[0]["close_today_fee_per_lot"] == 20
    terms = resolve(pl.DataFrame(trading + settlement, schema=feeds.SCHEMA)).row(0, named=True)
    assert terms["long_margin_rate"] == 0.14 and terms["hedge_long_margin_rate"] == 0.13
    assert terms["open_fee_per_lot"] is None
    with pytest.raises(ValueError, match="date"):
        feeds.shanghai(json.dumps(file).encode(), PREVIOUS, "trading")


def test_dated_files_and_different_fee_units():
    cz = """郑州商品交易所期货结算参数表(2026-12-29)
合约代码|交易保证金率(%)|交易手续费|手续费收取方式|日内平今仓交易手续费
MA701|7|1.5|比例值|0
AP701|10|5|绝对值|10"""
    ma, ap = feeds.zhengzhou(cz.encode(), DAY)
    assert ma["open_fee_rate"] == 0.00015 and ma["symbol"] == "MA2701.CZC"
    assert ap["close_today_fee_per_lot"] == 10
    cf = """期货合约结算业务参数表（20261228）
期货合约,合约多头保证金标准,合约空头保证金标准,交易手续费标准,交割手续费标准,平今仓收取率
IF2701,12%,12%,万分之0.23,万分之1,1000%
TS2703,0.5%,0.5%,3元/手,5元/手,0%
期权合约结算业务参数表（20261228）"""
    index, bond = feeds.financial(cf.encode("gb18030"), DAY, PREVIOUS)
    assert index["close_today_fee_rate"] == pytest.approx(0.00023)
    assert bond["close_today_fee_per_lot"] == 0 and bond["open_fee_per_lot"] == 3
    with pytest.raises(ValueError):
        feeds.financial(cf.encode(), PREVIOUS, DAY)


@pytest.fixture
def snapshot(monkeypatch):
    monkeypatch.setattr(live, "shanghai_now", lambda at=None: at or NOW)
    monkeypatch.setattr(live, "read_day", lambda *a, **kw: (raw(), []))
    return raw()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"price": 0},
        {"price": float("inf")},
        {"fee_rate": -1},
        {"capital": float("nan")},
        {"margin_rate": 1.1},
        {"side": "buy"},
        {"affordable_only": True},
    ],
)
def test_bad_options_rejected_before_fetch(kwargs):
    with pytest.raises(ValueError):
        cne.futures_cost("AP701", config=False, **kwargs)


def test_python_board_budget_and_receipt(snapshot, monkeypatch):
    with Client(False) as client:
        response = client.futures_params_with_receipt(["AP701", "MA701"])
        assert "MA2701.CZC" in response.receipt.missing
        assert response.frame["symbol"].to_list() == ["AP2701.CZC"]
        prices = pl.DataFrame({"symbol": ["AP2701.CZC"], "last": [5000.0], "session_date": [DAY]})
        monkeypatch.setattr(
            client,
            "futures_market_with_receipt",
            lambda **kw: RealtimeResult(prices, response.receipt),
        )
        below = client.futures_cost(board="AP", capital=10009, affordable_only=True)
        assert below.is_empty()
        equal = client.futures_cost(board="czce", capital=10010, affordable_only=True)
        assert equal["min_capital"][0] == 10010
    assert (
        asyncio.run(cne.afutures_cost("AP701", price=5000, config=False))["min_margin"][0] == 10000
    )


def test_cli_mcp_and_http_share_results(snapshot, tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "lake")
    monkeypatch.setattr("cnequity.cli.realtime_cmds._cfg", lambda _: cfg)
    args = ["quote", "AP701", "--cost", "--price", "5000", "--capital", "10010", "--format", "json"]
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    assert payload["rows"][0][payload["columns"].index("min_capital")] == 10010
    m = mcp.get_futures_quote(cfg, symbols=["AP701"], mode="cost", price=5000, capital=10010)
    assert m["rows"][0][m["columns"].index("min_capital")] == 10010
    app = FastAPI()
    app.state.config = cfg
    app.state.setup = False
    install_realtime_routes(app)
    with TestClient(app) as web:
        r = web.get("/api/realtime/futures?mode=cost&symbols=AP701&price=5000&capital=10010")
        assert r.status_code == 200, r.text
        assert r.json()["rows"] == m["rows"]


def test_catalog_roundtrip_no_network(tmp_path, monkeypatch):
    root = tmp_path / "params"
    cfg = Config(data_root=root)
    assert cfg.data_root == root
    assert step_futures_trading_params(cfg, DAY, "skip", {})["rows_written"] == 0
    cfg.futures_enabled = cfg.futures_params = True
    ds = feeds.DATASET
    frame = with_provenance(raw(), source="futures_exchange", data_version="v1")
    with pytest.raises(SchemaValidationError):
        validate_dataframe(frame.with_columns(min_open_lots=pl.lit(0)), ds)
    StagingWriter(cfg.staging_root).write_batch(ds, "r", "batch", validate_dataframe(frame, ds))
    compact_into_lake(cfg, ds, "r", partition_col="trade_date", granularity="month")
    assert not [f for f in derivative_findings(cfg) if f["dataset"] == ds]
    monkeypatch.setattr(
        live, "read_day", lambda *a, **kw: pytest.fail("historical reads must stay offline")
    )
    result = cne.futures_cost("AP701", trade_date=DAY, config=cfg, price=5000)
    assert result["min_capital"][0] == 10010
    assert cne.futures_params(
        "AP701", trade_date=DAY, as_of=NOW - timedelta(days=1), config=cfg
    ).is_empty()


def test_partial_sources_and_snapshot_window(monkeypatch):
    queries = []

    def fetch(url, **kw):
        queries.append(url)
        if url == feeds.FEES:
            raise feeds.FuturesSourceBlocked("temporarily blocked")
        return b"directory"

    monkeypatch.setattr(feeds, "fetch_bytes", fetch)
    observations = limits()
    monkeypatch.setattr(feeds, "orders", lambda body, day: observations)

    def observe(day, **kwargs):
        return feeds.read_day(day, {"CZC"}, snapshots=True, archive=False, now=NOW, **kwargs)

    frame, errors = observe(PREVIOUS)
    assert frame.is_empty() and errors and not queries
    frame, errors = observe(DAY)
    assert frame.height == 1 and "temporarily blocked" in errors[0]
    assert resolve(frame)["params_status"][0] == "missing_fee,missing_margin"
    queries.clear()
    frame, errors = observe(DAY, disabled={"qihuo9"})
    assert not errors and queries == [feeds.ORDERS]
    evening = NOW.replace(hour=21)
    late = raw().with_columns(published_at=pl.lit(evening))
    result = resolve_params(late, DAY, previous=PREVIOUS, at=evening)
    assert result["min_open_lots"][0] is None
    assert estimate(result, pl.DataFrame(), price=5000)["min_capital"][0] is None


def test_no_snapshot_only_backfill():
    from cnequity.orchestrator.backfill_request import (
        BackfillRequest,
        BackfillRequestError,
        validate,
    )

    with pytest.raises(BackfillRequestError, match="DCE"):
        validate(BackfillRequest(dataset=feeds.DATASET, exchanges=("DCE", "GFE")))


def test_flat_fee_survives_absent_quote():
    params = resolve(raw()).with_columns(open_fee_per_lot=pl.lit(2.0), open_fee_rate=pl.lit(0.0))
    out = estimate(params, pl.DataFrame(), capital=10000)
    assert out.select("min_open_fee", "min_capital", "within_budget", "cost_status").row(0) == (
        4,
        None,
        None,
        "missing_price",
    )
