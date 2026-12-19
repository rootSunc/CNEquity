"""The TDX adapter must fail loudly instead of fabricating data.

Mock rows are only allowed behind allow_mock=True and must be labeled
source="mock" so audit can reject them downstream.
"""

from datetime import date

import polars as pl
import pytest

from cnequity.config import Config
from cnequity.datasets.corporate_actions import source as corporate_actions
from cnequity.datasets.daily_bars import tdx as daily
from cnequity.datasets.instruments import tdx as instruments
from cnequity.datasets.trading_calendar import source as calendar
from cnequity.datasets.trading_status import source as trading_status
from cnequity.domain.schemas import MOCK_SOURCE, normalize_with_source, with_provenance
from cnequity.sources import tdx_lists
from cnequity.sources.tdx_protocol import client as tdx

START = date(2024, 6, 24)
END = date(2024, 6, 28)


@pytest.fixture(autouse=True)
def _no_tdx_client(monkeypatch):
    def _boom(_config=None):
        raise RuntimeError("simulated TDX outage")

    monkeypatch.setattr(tdx, "_quotes_client", _boom)
    monkeypatch.setattr(tdx, "_CONNECT_RETRY_BACKOFF_SEC", 0)


def test_instruments_raises_on_partial_market_failure(monkeypatch):
    import pandas as pd

    def _securities(market: int, *, fetcher):
        if market == 0:
            raise RuntimeError("SZ timeout")
        return pd.DataFrame({"code": ["600519"], "name": ["贵州茅台"]}).to_dict("records")

    monkeypatch.setattr(tdx, "_quotes_client", lambda _config=None: object())
    monkeypatch.setattr(tdx_lists, "securities", _securities)

    with pytest.raises(tdx.TdxSourceError, match="market fetch failed"):
        instruments.fetch_instruments(allow_mock=False)


def test_instruments_survives_one_dropped_market_page(monkeypatch):
    """The first request of a `cne init`; one blip used to end the build."""
    import pandas as pd

    calls = {"SZ": 0}

    def _securities(market: int, *, fetcher):
        if market == 0:
            calls["SZ"] += 1
            if calls["SZ"] == 1:
                raise RuntimeError("SZ timeout")
            return pd.DataFrame({"code": ["000001"], "name": ["平安银行"]}).to_dict("records")
        return pd.DataFrame({"code": ["600519"], "name": ["贵州茅台"]}).to_dict("records")

    monkeypatch.setattr(tdx, "_quotes_client", lambda _config=None: object())
    monkeypatch.setattr(tdx_lists, "securities", _securities)
    monkeypatch.setattr(instruments, "_CONNECT_RETRY_BACKOFF_SEC", 0)

    df = instruments.fetch_instruments(allow_mock=False)
    assert sorted(df["symbol"].to_list()) == ["000001.SZ", "600519.SH"]
    assert calls["SZ"] == 2


def test_instruments_names_lose_the_day_marker_and_regain_what_it_cut(monkeypatch):
    """TDX's eight-byte name field read ``XD贵州茅`` on 600519's 2026-12-18 ex-date."""

    def _securities(market: int, *, fetcher):
        if market == 0:
            return [{"code": "000001", "name": "平安银行"}]
        return [{"code": "600519", "name": "XD贵州茅"}, {"code": "600132", "name": "XD重庆啤"}]

    monkeypatch.setattr(tdx, "_quotes_client", lambda _config=None: object())
    monkeypatch.setattr(tdx_lists, "securities", _securities)

    df = instruments.fetch_instruments(allow_mock=False, known_names={"600519.SH": "贵州茅台"})
    names = dict(zip(df["symbol"], df["name"], strict=True))
    assert names == {"000001.SZ": "平安银行", "600519.SH": "贵州茅台", "600132.SH": "重庆啤"}


def test_instruments_raises_without_allow_mock():
    with pytest.raises(tdx.TdxSourceError, match="instruments"):
        instruments.fetch_instruments()


def test_daily_bars_raises_without_allow_mock():
    with pytest.raises(tdx.TdxSourceError, match="daily_bars"):
        daily.fetch_daily_bars(["600519.SH"], START, END)


def test_trading_calendar_uses_seed_without_mock():
    cal = calendar.fetch_trading_calendar(START, END, allow_mock=False)
    assert cal.height == (END - START).days + 1
    assert "is_trading" in cal.columns
    assert cal.filter(pl.col("trade_date") == date(2024, 6, 28))["is_trading"][0] is True


def test_corporate_actions_raises_without_allow_mock_on_backfill_path():
    with pytest.raises(tdx.TdxSourceError, match="corporate_actions"):
        corporate_actions.fetch_corporate_actions(date(2024, 6, 28), primary_only=True)


def test_corporate_actions_default_backfill_reaches_research_floor(monkeypatch, tmp_path):
    row = pl.DataFrame(
        {
            "symbol": ["600849.SH"],
            "ex_date": [date(2005, 8, 19)],
            "action_type": ["cash_dividend"],
            "cash_dividend": [0.08],
            "bonus_ratio": [0.0],
            "transfer_ratio": [0.0],
            "allotment_ratio": [None],
            "allotment_price": [None],
        },
        schema_overrides={"allotment_ratio": pl.Float64, "allotment_price": pl.Float64},
    )
    monkeypatch.setattr(
        "cnequity.datasets.corporate_actions.xdxr.fetch_corporate_actions_tdx",
        lambda *args, **kwargs: row,
    )

    out = corporate_actions.fetch_corporate_actions(
        date(2005, 12, 31),
        symbols=["600849.SH"],
        backfill=True,
        primary_only=True,
        config=Config(data_root=tmp_path / "data"),
    )

    assert out.select("ex_date").to_series().to_list() == [date(2005, 8, 19)]


def test_trading_status_raises_without_allow_mock(monkeypatch):
    def _boom(*_a, **_kw):
        raise RuntimeError("simulated EastMoney outage")

    monkeypatch.setattr(
        "cnequity.datasets.trading_status.source.fetch_trading_status_eastmoney",
        _boom,
    )
    with pytest.raises(tdx.TdxSourceError, match="trading_status"):
        trading_status.fetch_trading_status(["600519.SH"], END)


def test_mock_rows_are_labeled_and_survive_normalization():
    df = daily.fetch_daily_bars(["600519.SH"], START, END, allow_mock=True)
    assert df.height > 0
    assert set(df["source"].unique().to_list()) == {MOCK_SOURCE}

    normalized = normalize_with_source(df, "tdx_protocol")
    assert set(normalized["source"].unique().to_list()) == {MOCK_SOURCE}


def test_real_rows_get_real_source_label():
    df = with_provenance(
        tdx._mock_bars(["600519.SH"], START, END).drop("source"),
        source="tdx_protocol",
        data_version="v1",
    )
    assert set(df["source"].unique().to_list()) == {"tdx_protocol"}


def test_provenance_cannot_be_stamped_without_naming_the_vendor():
    """The default was `"tdx_protocol"`, and it answered for callers that had
    nothing to do with TDX.

    That is how `trading_status` rows came to name a vendor serving no status
    feed: the step called this with no source, and the default filled it in.
    The trading-status fallback still goes straight to EastMoney, so the next
    caller is one keyword away from repeating it. Requiring the argument is
    what makes the mistake impossible rather than merely fixed once.
    """
    import inspect

    signature = inspect.signature(normalize_with_source)

    assert signature.parameters["source"].default is inspect.Parameter.empty
    with pytest.raises(TypeError):
        normalize_with_source(pl.DataFrame({"symbol": ["600519.SH"]}))
