"""Datasets moved from Tushare to EastMoney: stored history stays, new days are added."""

from datetime import UTC, date, datetime

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

import cnequity.steps  # noqa: F401 — registers the steps
from cnequity.config import Config
from cnequity.datasets import eastmoney_reports as em
from cnequity.domain.datasets import daily_freshness_owed
from cnequity.domain.schemas import DATASET_SCHEMAS, frame_from_rows
from cnequity.orchestrator.registry import get_step
from cnequity.run_scope import set_backfill
from cnequity.steps import company_events as events

#: Monday to Friday, and the Friday before.
DAYS = [date(2026, 12, d) for d in (11, 14, 15, 16, 17, 18)]
FRIDAY = DAYS[-1]
STOCK = "600519.SH"


def seed(cfg, dataset, rows, source="tushare"):
    kept = {
        "source": source,
        "data_version": "v1",
        "fetched_at": datetime(2026, 12, 11, tzinfo=UTC),
    }
    names = DATASET_SCHEMAS[dataset]
    full = [{n: {**kept, **row}.get(n) for n in names} for row in rows]
    publish_rows(cfg, dataset, frame_from_rows(full, dataset).select(list(names)))


@pytest.fixture
def cfg(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    days = [{"exchange": "SSE", "trade_date": d, "is_trading": True} for d in DAYS]
    seed(cfg, "trading_calendar", days)
    seed(cfg, "instruments", [
        {"symbol": STOCK, "name": "某股", "exchange": "SH", "asset_type": "stock",
         "list_date": date(2010, 1, 4)},
    ])  # fmt: skip
    return cfg


def forecast(day, symbol=STOCK, profit=1.0):
    return {
        "symbol": symbol, "ann_date": day, "period_end": date(2026, 12, 31),
        "forecast_type": "increase", "net_profit_min": profit,
    }  # fmt: skip


def frame(name, rows):
    names = [n for n in DATASET_SCHEMAS[name] if n not in ("source", "data_version", "fetched_at")]
    schema = {n: DATASET_SCHEMAS[name][n] for n in names}
    return pl.DataFrame([{n: row.get(n) for n in names} for row in rows], schema=schema)


def answer(monkeypatch, rows):
    """The report answers *rows* of the asked window; gives back the windows asked."""
    asked = []

    def fetch(name, start, end=None, **_more):
        asked.append((start, end))
        found = frame(name, rows)
        if end is None:
            return found
        return found.filter(pl.col(events.FEEDS[name].date_col).is_between(start, end))

    monkeypatch.setattr(em, "fetch", fetch)
    return asked


def staged(cfg, dataset):
    parts = [pl.read_parquet(p) for p in sorted((cfg.staging_root / dataset).rglob("*.parquet"))]
    return pl.concat(parts) if parts else frame(dataset, [])


def test_a_daily_run_adds_the_missed_days_and_leaves_tushares_alone(cfg, monkeypatch):
    seed(cfg, "earnings_forecasts", [forecast(DAYS[0])])
    asked = answer(monkeypatch, [
        forecast(DAYS[0], profit=2.0),
        forecast(date(2026, 12, 12)),  # a Saturday
        forecast(DAYS[2]),
        forecast(DAYS[2], symbol="900901.SH"),
    ])  # fmt: skip
    result = get_step("earnings_forecasts").fn(cfg, FRIDAY, "run-1", {})
    rows = staged(cfg, "earnings_forecasts").sort("ann_date")
    assert rows["ann_date"].to_list() == [date(2026, 12, 12), DAYS[2]]
    assert rows["symbol"].unique().to_list() == [STOCK]
    assert rows["source"].unique().to_list() == ["eastmoney"]
    assert len(asked) == 1, "one request window covers every owed day"
    quiet = [f for f in result["context_updates"]["audit_findings"] if f.get("periods")]
    assert FRIDAY.isoformat() in quiet[0]["periods"], "a day without notices is an answer"


def test_weekly_totals_are_added_on_the_day_the_source_dates_them(cfg, monkeypatch):
    def week(day):
        return {"symbol": STOCK, "end_date": day, "pledge_count": 1, "pledge_ratio": 0.1}

    seed(cfg, "pledge_stats", [week(DAYS[0])])
    answer(monkeypatch, [week(DAYS[0]), week(FRIDAY)])
    get_step("pledge_stats").fn(cfg, FRIDAY, "run-1", {})
    assert staged(cfg, "pledge_stats")["end_date"].to_list() == [FRIDAY]


def test_buybacks_are_read_whole_once(cfg, monkeypatch):
    rows = [
        {"event_id": str(n), "symbol": STOCK, "ann_date": day, "stage": "in_progress"}
        for n, day in enumerate((DAYS[1], FRIDAY))
    ]
    asked = answer(monkeypatch, rows)
    get_step("share_repurchases").fn(cfg, FRIDAY, "run-1", {})
    assert staged(cfg, "share_repurchases")["event_id"].sort().to_list() == ["0", "1"]
    assert len(asked) == 1 and asked[0][1] is None


def test_a_failed_window_is_asked_once_and_fails_the_run(cfg, monkeypatch):
    from cnequity.sources.eastmoney_errors import EastMoneyDatacenterError

    asked = []

    def fetch(*window, **_more):
        asked.append(window)
        raise EastMoneyDatacenterError("busy")

    monkeypatch.setattr(em, "fetch", fetch)
    with pytest.raises(EastMoneyDatacenterError):
        get_step("earnings_forecasts").fn(cfg, FRIDAY, "run-1", {})
    assert len(asked) == 1


@pytest.mark.parametrize("token", [True, False])
def test_a_backfill_reads_tushare_only_with_a_token(cfg, monkeypatch, token):
    from cnequity.datasets.tushare import tables

    answer(monkeypatch, [forecast(DAYS[1])])
    monkeypatch.setattr(events, "tushare_enabled", lambda _cfg: token)
    monkeypatch.setattr(
        tables, "fetch",
        lambda name, day, **_more: frame(name, [forecast(day)] if day == DAYS[1] else []),
    )  # fmt: skip
    set_backfill(cfg, active=True, start=DAYS[1], end=DAYS[2])
    get_step("earnings_forecasts").fn(cfg, FRIDAY, "run-1", {})
    rows = staged(cfg, "earnings_forecasts")
    assert rows["ann_date"].to_list() == [DAYS[1]]
    assert rows["source"].to_list() == ["tushare" if token else "eastmoney"]


def bond(symbol, **more):
    return {"symbol": symbol, "name": "某债", "bond_type": "convertible", **more}


def test_bonds_keep_stored_terms_and_take_the_ones_that_move(cfg, monkeypatch):
    end = date(2030, 1, 1)
    seed(cfg, "convertible_bonds", [
        bond("113001.SH", remaining_size=5.0, conversion_price=10.0, coupon_rate=1.0,
             maturity_date=end),
        bond("113002.SH", conversion_price=8.0, coupon_rate=1.5, maturity_date=end),
        bond("113003.SH", conversion_price=7.0),
        bond("132001.SH", conversion_price=6.0),  # exchangeable: not in the report
    ])  # fmt: skip
    early = date(2026, 12, 23)
    answer(monkeypatch, [
        bond("113001.SH", conversion_price=9.0, coupon_rate=1.2, maturity_date=early),
        bond("113002.SH", delist_date=early, coupon_rate=0.3, maturity_date=early),
        bond("113003.SH", conversion_price=7.0),
        bond("113004.SH", conversion_price=20.0, maturity_date=end),
    ])  # fmt: skip
    get_step("convertible_bonds").fn(cfg, FRIDAY, "run-1", {})
    kept = ["symbol", "remaining_size", "conversion_price", "coupon_rate", "maturity_date"]
    assert staged(cfg, "convertible_bonds").sort("symbol").select(*kept, "delist_date").rows() == [
        ("113001.SH", 5.0, 9.0, 1.2, end, None),
        # Delisted: no price is quoted, and its coupon is the last days' own.
        ("113002.SH", None, 8.0, 1.5, end, early),
        ("113004.SH", None, 20.0, None, end, None),
    ]


def test_the_default_lake_now_owes_them(cfg):
    assert all(daily_freshness_owed(cfg, name) for name in (*events.FEEDS, "convertible_bonds"))
    # EastMoney's list of holder trades differs from the stored one: still Tushare's.
    assert not daily_freshness_owed(cfg, "holder_trades")
