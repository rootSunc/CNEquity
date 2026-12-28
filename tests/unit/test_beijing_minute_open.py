"""Price evidence for the opening interval of Beijing minute bars."""

from datetime import date, datetime, timedelta

import polars as pl
import pytest

from cnequity.query import resample_trade_bars
from cnequity.query.minute_opening import reconcile_beijing_openings

DAY = date(2026, 12, 24)
SYMBOL = "920579.BJ"


def _bars(prices, *, minutes=1, start=0, symbol=SYMBOL):
    rows = []
    for i, (price, volume) in enumerate(prices, 1):
        rows.append(
            {
                "symbol": symbol,
                "trade_date": DAY,
                "bar_time": datetime(2026, 12, 24, 9, 30) + timedelta(minutes=start + i * minutes),
                "frequency": f"{minutes}m",
                **dict.fromkeys(("open", "high", "low", "close"), price),
                "volume": volume,
                "amount": price * volume,
            }
        )
    return pl.DataFrame(rows)


def _quote(price, previous=11.9):
    return pl.DataFrame(
        [
            {
                "symbol": SYMBOL,
                "trade_date": DAY,
                "open": price,
                "pre_close": previous,
                "volume": 2000,
                "amount": 25000.0,
            }
        ]
    )


def _not_needed(candidates):
    pytest.fail("unnecessary 1m request")


def test_zero_lot_auction_is_included_in_the_first_traded_minute():
    frame = _bars([(10.77, 6200), (10.79, 300)])
    out = reconcile_beijing_openings(frame, "1m", _quote(10.72, 10.76), _not_needed)
    assert out.select("open", "high", "low", "close").row(0) == (10.72, 10.77, 10.72, 10.77)
    assert out[1].equals(frame[1])
    assert out.drop("open", "low").equals(frame.drop("open", "low"))
    assert reconcile_beijing_openings(out, "1m", _quote(10.72, 10.76), _not_needed).equals(out)


def test_no_trade_minutes_are_never_given_a_future_price():
    frame = _bars([(11.90, 0), (11.90, 0), (12.03, 1500)])
    assert reconcile_beijing_openings(frame, "1m", _quote(12.03), _not_needed).equals(frame)
    quiet = _bars([(11.9, 0), (11.9, 0)], minutes=5)
    assert reconcile_beijing_openings(quiet, "5m", _quote(12.03), _not_needed).equals(quiet)


def test_missing_opening_slot_other_exchanges_and_wrong_dates_stay_unchanged():
    for frame, quote in [
        (_bars([(10.77, 100)], minutes=5, start=5), _quote(10.72)),
        (
            _bars([(10.77, 100)], minutes=5),
            _quote(10.72).with_columns(trade_date=pl.lit(DAY - timedelta(days=1))),
        ),
        (
            _bars([(10.77, 100)], minutes=5, symbol="600519.SH"),
            _quote(10.72).with_columns(symbol=pl.lit("600519.SH")),
        ),
        (_bars([(10.77, 100)], minutes=5), _quote(0.0)),
        (_bars([(10.77, 100)], minutes=5), pl.concat([_quote(10.72), _quote(10.71)])),
        (_bars([(10.77, 100)], minutes=5), _quote(10.72).with_columns(volume=0, amount=0.0)),
    ]:
        assert reconcile_beijing_openings(frame, "5m", quote, _not_needed).equals(frame)


@pytest.mark.parametrize("previous", [11.90, 12.12])
def test_only_verified_fine_bars_can_remove_a_carried_extreme(previous):
    fine = _bars([(previous, 0), (previous, 0), (12.03, 1500), (11.93, 600), (11.94, 200)], start=5)
    actual = resample_trade_bars(fine)
    raw = actual.with_columns(
        open=pl.lit(previous), low=pl.lit(min(previous, 11.93)), high=pl.lit(max(previous, 12.03))
    )
    quiet = _bars([(previous, 0)], minutes=5)
    raw = pl.concat([quiet, raw])
    quote = _quote(12.03, previous)
    out = reconcile_beijing_openings(raw, "5m", quote, lambda _: fine)
    assert out.equals(pl.concat([quiet, actual]))
    for insufficient in [
        fine[:4],
        pl.concat([fine[:4], fine[:1]]),
        fine.with_columns(amount=pl.col("amount") + 5),
        fine.with_columns(frequency=pl.lit("5m")),
        pl.DataFrame(),
    ]:
        other = reconcile_beijing_openings(raw, "5m", quote, lambda _, rows=insufficient: rows)
        assert other["open"].to_list() == [previous, 12.03]
        assert other.drop("open").equals(raw.drop("open"))


def test_a_positive_amount_counts_even_when_the_quantity_is_rounded_to_zero():
    bar = _bars([(10.77, 0)]).with_columns(amount=pl.lit(10.72))
    fixed = reconcile_beijing_openings(bar, "1m", _quote(10.72, 10.76), _not_needed)
    assert fixed.select("open", "low", "volume", "amount").row(0) == (10.72, 10.72, 0, 10.72)


def test_historical_bars_prefer_local_minutes_and_only_fetch_if_missing(tmp_path, monkeypatch):
    from tests.catalog_seed import publish_rows

    from cnequity.config import Config
    from cnequity.domain.schemas import with_provenance
    from cnequity.steps import intraday

    config = Config(data_root=tmp_path / "lake")
    fine = _bars([(11.90, 0), (11.90, 0), (12.03, 1500), (11.93, 600), (11.94, 200)])
    expected = resample_trade_bars(fine)
    raw = expected.with_columns(open=pl.lit(11.9), low=pl.lit(11.9))
    calls = []

    def fetch(symbols, start, end, *, frequency, **kwargs):
        calls.append((symbols, start, end, frequency))
        return fine, []

    monkeypatch.setattr(intraday, "fetch_minute_bars", fetch)
    assert intraday._beijing_openings(config, raw, "5m", DAY).equals(raw)
    assert not calls
    daily = with_provenance(_quote(12.03), source="bse", data_version="v1")
    publish_rows(config, "daily_bars", daily)
    assert intraday._beijing_openings(config, raw, "5m", DAY).equals(expected)
    assert calls == [([SYMBOL], DAY, DAY, "1m")]
    minutes = with_provenance(fine, source="tdx_protocol", data_version="v1")
    publish_rows(config, "minute_bars", minutes)
    assert intraday._beijing_openings(config, raw, "5m", DAY).equals(expected)
    assert len(calls) == 1
