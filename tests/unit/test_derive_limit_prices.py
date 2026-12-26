"""``limit_prices`` computed from the lake's bars; the cases are rules checked on real rows."""

import logging
from datetime import UTC, date, datetime

import pytest
from tests.catalog_seed import publish_rows

import cnequity.steps  # noqa: F401 — registers the steps
from cnequity.config import Config
from cnequity.derive.limit_prices import compute_limit_prices
from cnequity.domain.schemas import DATASET_SCHEMAS, frame_from_rows
from cnequity.orchestrator.registry import get_step
from cnequity.run_scope import set_backfill

#: Thursday to the next Friday.
DAYS = [date(2026, 12, d) for d in (10, 11, 14, 15, 16, 17, 18)]
PRIOR, DAY = DAYS[-2:]


def seed(cfg, dataset, rows):
    kept = {
        "source": "seed",
        "data_version": "v1",
        "fetched_at": datetime(2026, 12, 18, tzinfo=UTC),
    }
    names = DATASET_SCHEMAS[dataset]
    full = [{n: {**kept, **row}.get(n) for n in names} for row in rows]
    publish_rows(cfg, dataset, frame_from_rows(full, dataset).select(list(names)))


def bar(symbol, day, close=10.0, pre=10.0, high=None, low=None, volume=100):
    return {
        "symbol": symbol, "trade_date": day, "open": close, "close": close, "pre_close": pre,
        "high": high or close, "low": low or close, "volume": volume, "amount": close * volume,
    }  # fmt: skip


@pytest.fixture
def lake(tmp_path):
    def build(bars, *, names=None, listed=None, warned=(), factors=()):
        cfg = Config(data_root=tmp_path / "data")
        symbols = sorted({row["symbol"] for row in bars})
        seed(cfg, "trading_calendar", [
            {"exchange": "SSE", "trade_date": d, "is_trading": True} for d in DAYS
        ])  # fmt: skip
        seed(cfg, "instruments", [
            {
                "symbol": s, "name": (names or {}).get(s, "某股"), "exchange": s[-2:],
                "asset_type": "stock", "list_date": (listed or {}).get(s, date(2010, 1, 4)),
            }
            for s in symbols
        ])  # fmt: skip
        seed(cfg, "trading_status", [
            {
                "symbol": s, "trade_date": DAY, "is_trading": True, "status": "normal",
                "risk_warning": s in warned,
            }
            for s in symbols
        ])  # fmt: skip
        seed(cfg, "daily_bars", bars)
        if factors:
            seed(cfg, "adj_factors", [
                {"symbol": s, "trade_date": d, "factor": f, "adjust_type": "hfq"}
                for s, d, f in factors
            ])  # fmt: skip
        return cfg

    return build


def limits(cfg, day=DAY):
    return {row[0]: row[2:] for row in compute_limit_prices(cfg, day).iter_rows()}


def test_each_board_gets_its_band_and_an_unfinished_reform_five_percent(lake):
    symbols = ["600000.SH", "600182.SH", "600001.SH", "688001.SH", "300001.SZ", "920001.BJ"]
    names = {"600182.SH": "S佳通", "600001.SH": "ST某"}
    cfg = lake([bar(s, DAY) for s in symbols], names=names, warned=["600001.SH"])
    assert limits(cfg) == {
        "600000.SH": (11.0, 9.0),
        "600182.SH": (10.5, 9.5),
        "600001.SH": (11.0, 9.0),  # risk warning is 10% since 2026-07-06
        "688001.SH": (12.0, 8.0),
        "300001.SZ": (12.0, 8.0),
        "920001.BJ": (13.0, 7.0),
    }


def test_new_listings_have_no_limit_for_five_sessions_and_one_in_beijing(lake):
    listed = {
        "600010.SH": DAYS[-5],  # its fifth session
        "600011.SH": DAYS[-6],  # its sixth
        "301001.SZ": DAY,
        "920002.BJ": DAY,
        "920003.BJ": PRIOR,
        "301002.SZ": date(2026, 12, 21),  # a placeholder before it lists
    }
    bars = [bar(s, DAY, pre=None if s == "301001.SZ" else 10.0) for s in listed]
    assert limits(lake(bars, listed=listed)) == {
        "600010.SH": (99999.999, 0.01),
        "600011.SH": (11.0, 9.0),
        "301001.SZ": (999999.999, 0.01),
        "920002.BJ": (99999.99, None),
        "920003.BJ": (13.0, 7.0),
    }


def test_prices_beyond_the_band_mean_no_limit_only_around_a_published_close(lake, caplog):
    cfg = lake(
        [
            bar("600020.SH", DAY, close=4.0, high=5.0, low=3.0),
            bar("600021.SH", PRIOR),
            bar("600021.SH", DAY, close=4.0, high=5.0, low=3.0, pre=None),
        ]
    )
    with caplog.at_level(logging.WARNING):
        assert limits(cfg) == {"600020.SH": (99999.999, 0.01)}
    assert "600021.SH" in caplog.text


def test_a_missing_previous_close_is_carried_through_an_ex_date_and_a_halt(lake):
    cfg = lake(
        [
            bar("600030.SH", DAYS[0], close=20.0),
            bar("600030.SH", DAY, close=10.0, pre=None),
            bar("600031.SH", PRIOR, close=8.0),
            bar("600031.SH", DAY, close=8.0, pre=None, volume=0),
        ],
        factors=[("600030.SH", DAYS[0], 1.0), ("600030.SH", DAY, 2.0)],
    )
    assert limits(cfg) == {"600030.SH": (11.0, 9.0), "600031.SH": (8.8, 7.2)}


def test_the_daily_step_needs_no_token(lake):
    cfg = lake([bar("600000.SH", DAY)])
    result = get_step("limit_prices").fn(cfg, DAY, "run-1", {})
    assert result["rows_written"] == 1


def test_a_backfill_without_a_token_computes_the_sessions_the_lake_lacks(lake):
    cfg = lake([bar("600000.SH", PRIOR), bar("600000.SH", DAY)])
    set_backfill(cfg, active=True, start=PRIOR, end=DAY)
    result = get_step("limit_prices").fn(cfg, DAY, "run-1", {})
    assert result["rows_written"] == 2


def test_a_backfill_without_a_token_does_not_mark_days_before_the_rules(lake, monkeypatch):
    from cnequity.steps import limit_prices as step

    asked = []
    monkeypatch.setattr(
        step, "walk_day_backfill", lambda cfg, *_a, **_k: asked.append(step.backfill_of(cfg).start)
    )
    cfg = lake([bar("600000.SH", DAY)])
    set_backfill(cfg, active=True, start=date(2015, 1, 5))
    get_step("limit_prices").fn(cfg, DAY, "run-1", {})
    assert asked == [step.START]
