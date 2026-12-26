"""``previous_close``: the published figure, or one the lake's own rows settle."""

from datetime import UTC, date, datetime

import pytest
from tests.catalog_seed import publish_rows

from cnequity.config import Config
from cnequity.domain.schemas import DATASET_SCHEMAS, frame_from_rows
from cnequity.query import load, previous_close

#: Thursday to the next Friday.
DAYS = [date(2026, 12, d) for d in (10, 11, 14, 15, 16, 17, 18)]
STOCK, FUND = "600000.SH", "510300.SH"


def seed(cfg, dataset, rows):
    kept = {
        "source": "seed",
        "data_version": "v1",
        "fetched_at": datetime(2026, 12, 18, tzinfo=UTC),
    }
    names = DATASET_SCHEMAS[dataset]
    full = [{n: {**kept, **row}.get(n) for n in names} for row in rows]
    publish_rows(cfg, dataset, frame_from_rows(full, dataset).select(list(names)))


@pytest.fixture
def lake(tmp_path):
    """Build a lake from ``{symbol: [(day index, close, factor, pre_close, volume)]}``."""

    def build(series, *, dividends=()):
        cfg = Config(data_root=tmp_path / "data")
        seed(cfg, "trading_calendar", [
            {"exchange": "SSE", "trade_date": d, "is_trading": True} for d in DAYS
        ])  # fmt: skip
        seed(cfg, "instruments", [
            {
                "symbol": s, "name": "某", "exchange": s[-2:], "list_date": date(2010, 1, 4),
                "asset_type": "etf" if s == FUND else "stock",
            }
            for s in series
        ])  # fmt: skip
        bars, factors = [], []
        for symbol, rows in series.items():
            for i, close, factor, *rest in rows:
                pre, volume = (*rest, *(None, 100)[len(rest) :])
                key = {"symbol": symbol, "trade_date": DAYS[i]}
                bars.append({
                    **key, "open": close, "high": close, "low": close, "close": close,
                    "pre_close": pre, "volume": volume, "amount": close * volume,
                })  # fmt: skip
                if factor:
                    factors.append({**key, "factor": factor, "adjust_type": "hfq"})
        seed(cfg, "daily_bars", bars)
        seed(cfg, "adj_factors", factors)
        if dividends:
            seed(cfg, "corporate_actions", [
                {"symbol": s, "ex_date": d, "action_type": "cash_dividend", "cash_dividend": cash}
                for s, d, cash in dividends
            ])  # fmt: skip
        return cfg

    return build


def closes(cfg, start=DAYS[0], **kwargs):
    frame = previous_close(start=start, config=cfg, **kwargs)
    return {(s, DAYS.index(d)): (price, basis) for s, d, price, basis in frame.iter_rows()}


def test_a_published_close_wins_and_the_rest_follow_the_last_close(lake):
    cfg = lake({STOCK: [(0, 10.0, 2.0), (1, 10.5, 2.0, 9.99), (2, 11.0, 2.0)]})
    assert closes(cfg) == {
        (STOCK, 0): (None, None),
        (STOCK, 1): (9.99, "published"),
        (STOCK, 2): (10.5, "derived"),
    }


def test_an_ex_date_right_after_a_trade_takes_the_factor_step(lake):
    # 10.05 / 1.2 = 8.375, which the exchange rounds up.
    cfg = lake({STOCK: [(0, 10.05, 1.0), (1, 8.4, 1.2)]})
    assert closes(cfg)[STOCK, 1] == (8.38, "derived")


def test_an_ex_date_inside_a_halt_stays_unknown(lake):
    cfg = lake({
        STOCK: [(0, 10.0, 1.0), (3, 8.0, 1.2), (4, 8.1, 1.2)],
        "600001.SH": [(0, 10.0, 1.0), (3, 10.2, 1.0)],  # halted without an ex-date
    })  # fmt: skip
    found = closes(cfg, start=DAYS[3])
    assert found[STOCK, 3] == (None, None)
    assert found[STOCK, 4] == (8.0, "derived")
    assert found["600001.SH", 3] == (10.0, "derived")


def test_a_bar_without_volume_is_not_a_trade(lake):
    cfg = lake({STOCK: [(0, 10.0, 1.0), (1, 10.0, 1.0, None, 0), (2, 8.0, 1.2)]})
    assert closes(cfg)[STOCK, 2] == (None, None)


def test_a_missing_factor_leaves_it_unknown(lake):
    cfg = lake({STOCK: [(0, 10.0, 1.0), (1, 10.1, None), (2, 10.2, 1.0)]})
    found = closes(cfg)
    assert found[STOCK, 1] == found[STOCK, 2] == (None, None)


def test_a_fund_is_less_its_distribution_and_keeps_three_decimals(lake):
    cfg = lake(
        {FUND: [(0, 1.146, 1.0), (1, 1.14, 1.0), (4, 1.2, 1.0)]},
        # The second one falls in a halt.
        dividends=[(FUND, DAYS[1], 0.0062), (FUND, DAYS[2], 0.01)],
    )
    found = closes(cfg)
    assert found[FUND, 1] == (1.14, "derived")
    assert found[FUND, 4] == (None, None)


def test_a_stock_dividend_is_not_taken_twice(lake):
    cfg = lake({STOCK: [(0, 10.0, 1.0), (1, 9.5, 10.0 / 9.5)]}, dividends=[(STOCK, DAYS[1], 0.5)])
    assert closes(cfg)[STOCK, 1] == (9.5, "derived")


def test_the_answer_does_not_depend_on_where_the_window_starts(lake, monkeypatch):
    monkeypatch.setattr("cnequity.query.prior_close._FIRST_READ_DAYS", 1)
    cfg = lake({
        STOCK: [(i, 10.0 + i, 1.0) for i in range(6)],
        "600001.SH": [(0, 7.0, 1.0), (5, 7.5, 1.0)],
    })  # fmt: skip
    whole = closes(cfg)
    for i in range(1, 6):
        part = closes(cfg, start=DAYS[i])
        assert part == {key: value for key, value in whole.items() if key[1] >= i}


def test_nothing_is_written_to_the_stored_column(lake):
    cfg = lake({STOCK: [(0, 10.0, 1.0), (1, 10.5, 1.0)]})
    assert closes(cfg, symbols="600000")[STOCK, 1] == (10.0, "derived")
    assert load("daily_bars", config=cfg)["pre_close"].null_count() == 2


def test_an_empty_window_returns_the_same_columns(lake):
    cfg = lake({STOCK: [(0, 10.0, 1.0)]})
    frame = previous_close(start="2027-01-04", config=cfg)
    assert frame.is_empty()
    assert frame.columns == ["symbol", "trade_date", "previous_close", "basis"]
