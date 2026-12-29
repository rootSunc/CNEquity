"""Dated secondary sources for historical futures terms."""

from datetime import date, datetime, timedelta

import polars as pl
import pytest
from tests.catalog_seed import compact_into_lake

from cnequity.config import Config
from cnequity.datasets.derivatives import guosheng as gs
from cnequity.datasets.derivatives import params, rqdata_params
from cnequity.domain.futures_cost import resolve_params
from cnequity.domain.market_time import SHANGHAI_TZ
from cnequity.orchestrator.backfill_request import BackfillRequest, run_flags, validate
from cnequity.orchestrator.backfill_scope import capture_backfill_scope, restore_backfill_scope
from cnequity.query import load
from cnequity.run_scope import run_flags_of, set_backfill, set_run_flags
from cnequity.steps.derivatives import step_futures_trading_params

DAY = date(2023, 12, 5)
NEXT = datetime(2023, 12, 6, 9, tzinfo=SHANGHAI_TZ)
TITLE = "2023-12-05-结算保证金参数表及交易提示"
HEADER = "保证金参数表\n交易所 品种名称 合约代码 公司保证金率 交易所保证金率\n"
ROW = "大商所 豆粕 m2405 14% 9.5%\n"


def _notice(day, title):
    return (
        '<a href="/jiaoyisuotongzhi/12.html" class="notice-item-link">'
        f'<div class="notice-item-title">{title}</div><div class="notice-item-date">{day}</div></a>'
    )


def test_dated_report_checks_dates_and_exchange_column(monkeypatch):
    path = "/u/cms/gsqh/202312/051720a.pdf"
    pages = {
        gs.INDEX: _notice(NEXT.date(), "交易提示") + '<a href="jiaoyitishi.html?page=2">2</a>',
        gs.INDEX + "?page=2": _notice(DAY, TITLE),
        gs.HOME + "/jiaoyisuotongzhi/12.html": (
            f'<h2 class="detail-tit">{TITLE}</h2><a href="{path}" target="_blank">{TITLE}.pdf</a>'
        ),
        gs.HOME + path: "report",
    }

    def get(url, **kwargs):
        assert kwargs["source"] == gs.SOURCE
        return pages[url].encode()

    def pdf(body):
        assert body == b"report"
        return DAY, [
            f"报告日期：{DAY}\n大商所 其他提示\n" + HEADER + ROW,
            HEADER + ROW + "大商所 聚乙烯 l2405F 13% 8%\n广期所 工业硅 si2405 19% 13%",
        ]

    monkeypatch.setattr(gs, "fetch_bytes", get)
    monkeypatch.setattr(gs, "_pages", pdf)
    frame, errors = params.read_day(DAY, {"DCE", "GFE"})
    assert not errors
    assert frame.select(
        "symbol", "phase", "source", "long_margin_rate", "short_margin_rate"
    ).rows() == [
        ("M2405.DCE", "settlement", gs.SOURCE, 0.095, 0.095),
        ("SI2405.GFE", "settlement", gs.SOURCE, 0.13, 0.13),
    ]
    for field in ("min_open_lots", "open_fee_rate", "hedge_long_margin_rate", "published_at"):
        assert frame[field].null_count() == 2
    assert resolve_params(frame, DAY, previous=DAY - timedelta(days=1), at=NEXT).is_empty()
    assert params.read_day(DAY, {"DCE"})[0].height == 1
    pages[gs.HOME + "/jiaoyisuotongzhi/12.html"] = pages[
        gs.HOME + "/jiaoyisuotongzhi/12.html"
    ].replace(TITLE, "other", 1)
    frame, errors = params.read_day(DAY, {"GFE"})
    assert frame.is_empty() and "mismatched" in errors[0]


@pytest.mark.parametrize(
    ("created", "body"),
    [
        (None, HEADER + ROW),
        (NEXT.date(), f"报告日期：{DAY}\n" + HEADER + ROW),
        (DAY, HEADER.replace("公司保证金率", "其他比例") + ROW),
        (DAY, HEADER + ROW + ROW.replace("9.5%", "8%")),
        (DAY, HEADER + ROW.replace("9.5%", "120%")),
        (DAY, HEADER + ROW.replace("m2405", "si2405")),
        (DAY, HEADER + ROW.replace("9.5%", "缺失")),
    ],
)
def test_bad_archive_is_not_published(monkeypatch, created, body):
    monkeypatch.setattr(gs, "_pages", lambda _: (created, [body]))
    with pytest.raises(gs.FuturesPayloadError):
        gs.parse_report(b"", DAY)


def test_partial_archive_and_opt_out(monkeypatch, tmp_path):
    cfg = Config(data_root=tmp_path, futures_exchanges=["DCE", "GFE"])
    assert params.dated_exchanges(cfg, date(2021, 12, 1)) == {"DCE"}
    cfg.futures_dce_route = "off"
    assert params.dated_exchanges(cfg) == {"GFE"}
    monkeypatch.setattr(gs, "margins", lambda *_: [("DCE", "m2405", 0.09)])
    frame, errors = params.read_day(DAY, {"DCE", "GFE"})
    assert frame.height == 1 and "missing GFE" in errors[0]
    monkeypatch.setattr(gs, "margins", lambda *_: pytest.fail("unexpected report download"))
    assert params.read_day(DAY, {"GFE"}, archive=False)[0].is_empty()
    assert params.read_day(date(2021, 12, 1), {"GFE"})[0].is_empty()
    cfg.sources[gs.SOURCE] = False
    assert not params.dated_exchanges(cfg)
    assert params.read_day(DAY, {"GFE"}, config=cfg)[0].is_empty()


def _export():
    return pl.DataFrame(
        {
            "order_book_id": ["IF2312", "M2405", "SI2405"],
            "trading_date": [datetime(2023, 12, 5)] * 3,
            "long_margin_ratio": [0.12, 0.09, 0.13],
            "short_margin_ratio": [0.12, 0.10, 0.13],
            "commission_type": ["by_money", "by_volume", "by_volume"],
            "open_commission": [0.000023, 1.5, 2.0],
            "close_commission": [0.000023, 1.5, 2.0],
            "close_commission_today": [0.00023, 0.0, None],
            "min_order_quantity": [1.0, 2.0, float("nan")],
            "max_order_quantity": [5000, 100, 100],
        }
    )


def test_local_backfill_preserves_settlement_and_skips_network(tmp_path, monkeypatch):
    from cnequity import futures_cost

    cfg = Config(
        data_root=tmp_path / "lake",
        config_path=tmp_path / "example.toml",
        futures_enabled=True,
        futures_params=True,
        futures_rqdata_params="data.parquet",
        futures_exchanges=["DCE", "GFE"],
    )
    assert cfg.data_root == tmp_path / "lake"
    ds = params.DATASET
    set_backfill(cfg, active=True, start=DAY, end=DAY)
    monkeypatch.setattr(gs, "margins", lambda *_: [("DCE", "m2405", 0.14), ("GFE", "si2405", 0.13)])

    def run(name, expected):
        result = step_futures_trading_params(cfg, DAY, name, {})
        assert result["rows_written"] == expected
        if expected:
            compact_into_lake(cfg, ds, name, partition_col="trade_date", granularity="month")

    run("settle", 2)
    monkeypatch.setattr(gs, "margins", lambda *_: pytest.fail("unexpected network"))
    run("covered", 0)
    _export().write_parquet(tmp_path / "data.parquet")
    request = BackfillRequest(ds, source="rqdata")
    validate(request)
    set_run_flags(cfg, **run_flags(request))
    retry = Config(data_root=cfg.data_root)
    restore_backfill_scope(retry, capture_backfill_scope(cfg))
    assert run_flags_of(retry).futures_rqdata
    run("import", 2)
    rows = load(ds, config=cfg, start=DAY, end=DAY)
    assert rows.height == 4 and set(rows["source"]) == {gs.SOURCE, "rqdata"}
    result = futures_cost("M2405.DCE", trade_date=DAY, config=cfg, price=4000)
    assert result.select("min_open_lots", "min_open_fee", "min_capital").row(0) == (2, 3, 7203)


def test_reference_rates_and_as_of(tmp_path):
    path = tmp_path / "example.parquet"
    _export().write_parquet(path)
    cfg = Config(data_root=tmp_path / "lake", futures_rqdata_params=str(path))
    data = rqdata_params.read_export(cfg, DAY, DAY, {"DCE", "GFE", "CFE"})
    assert data["max_open_lots"].null_count() == 3
    assert data.filter(pl.col("exchange") == "GFE")["min_open_lots"][0] is None
    assert data.filter(pl.col("exchange") == "DCE")["close_today_fee_per_lot"][0] == 0
    assert data.filter(pl.col("exchange") == "CFE")["open_fee_rate"][0] == 0.000023
    previous = DAY - timedelta(days=1)
    assert resolve_params(data, DAY, previous=previous, at=NEXT - timedelta(days=1)).is_empty()
    assert rqdata_params.read_export(cfg, previous, previous, {"DCE"}).is_empty()
    cfg.sources["rqdata"] = False
    with pytest.raises(ValueError, match="enable"):
        rqdata_params.read_export(cfg, DAY, DAY, {"DCE"})


@pytest.mark.parametrize(
    "expr",
    [
        pl.lit(1.5).alias("min_order_quantity"),
        pl.lit("other").alias("commission_type"),
        pl.lit(-1).alias("open_commission"),
        pl.lit("M8888").alias("order_book_id"),
        pl.lit("M2405").alias("order_book_id"),
    ],
)
def test_invalid_local_reference(tmp_path, expr):
    path = tmp_path / "data.parquet"
    _export().with_columns(expr).write_parquet(path)
    cfg = Config(data_root=tmp_path / "lake", futures_rqdata_params=str(path))
    with pytest.raises(ValueError):
        rqdata_params.read_export(cfg, DAY, DAY, {"DCE", "GFE", "CFE"})


def test_sparse_delivery_months_keep_their_own_columns(monkeypatch):
    labels = "交割期".ljust(18) + "黄大豆".ljust(28) + "豆粕"
    pair = "公司保证金".ljust(14) + "交易所保证金".ljust(14)
    grid = "\n".join(
        [
            "大连商品交易所各品种",
            labels,
            " " * 12 + pair * 2,
            "2301".ljust(40) + "17.00%".ljust(14) + "10.00%",
            "2302".ljust(12) + "19.00%".ljust(14) + "12.00%",
            "广州期货交易所",
            "交割期".ljust(18) + "工业硅",
            " " * 12 + pair,
            "2308".ljust(12) + "18.00%".ljust(14) + "10.00%",
        ]
    )
    day = date(2022, 12, 22)
    monkeypatch.setattr(gs, "_pages", lambda _: (day, [grid]))
    assert gs.parse_report(b"", day) == [
        ("DCE", "m2301", 0.10),
        ("DCE", "a2302", 0.12),
        ("GFE", "si2308", 0.10),
    ]
    grid = grid.replace("17.00%", " " * 6)
    with pytest.raises(gs.FuturesPayloadError, match="unpaired"):
        gs.parse_report(b"", day)


def test_only_fill_missing_or_stale_parameters(tmp_path):
    path = tmp_path / "ref.parquet"
    _export().write_parquet(path)
    cfg = Config(data_root=tmp_path / "lake", futures_rqdata_params=str(path))
    ref = rqdata_params.read_export(cfg, DAY, DAY, {"DCE"})
    snapshot = ref.with_columns(
        source=pl.lit("shinny"),
        phase=pl.lit("orders"),
        min_open_lots=pl.lit(3, dtype=pl.Int64),
        published_at=pl.lit(NEXT - timedelta(days=1)),
    )

    def resolved(at):
        observations = pl.concat([ref, snapshot.cast(ref.schema)])
        return resolve_params(observations, DAY, previous=DAY - timedelta(days=1), at=at)

    assert resolved(NEXT).select("min_open_lots", "order_source", "fee_source").row(0) == (
        3,
        "shinny",
        "rqdata",
    )
    snapshot = snapshot.with_columns(published_at=pl.lit(NEXT - timedelta(days=2)))
    assert resolved(NEXT).select("min_open_lots", "order_source").row(0) == (2, "rqdata")
