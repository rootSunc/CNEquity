"""Offline coverage for bars planning helpers."""

from __future__ import annotations

from datetime import date, datetime, timezone
from types import SimpleNamespace

import polars as pl
import pytest

from cnequity.config import Config
from cnequity.run_scope import set_backfill
from cnequity.steps import bars


def test_backfill_window_defaults_and_overrides(tmp_path, monkeypatch):
    """The default end is the last *settled* session, not the `trade_date`.

    It used to be the trade_date, so `cne init` during a session asked for a bar
    that was still forming and the finality guard failed the whole phase. The
    stub config here also pins the other half: resolving the window must not
    need a `trading_calendar`, which `cne init` only builds one phase earlier.
    """
    from cnequity.domain.market_time import shanghai_now

    # 06:00 UTC is 14:00 in Shanghai — 2025-01-10's bar is still forming.
    monkeypatch.setattr(
        "cnequity.steps.bars.bar_scope.shanghai_now",
        lambda now=None: shanghai_now(datetime(2025, 1, 10, 6, 0, tzinfo=timezone.utc)),
    )
    cfg = Config(data_root=tmp_path / "data")
    start, end = bars.bar_scope._backfill_window(cfg, date(2025, 1, 10))
    assert end == date(2025, 1, 9)
    assert start.year <= 2016

    # 08:00 UTC is 16:00 — settled, so the default reaches today.
    monkeypatch.setattr(
        "cnequity.steps.bars.bar_scope.shanghai_now",
        lambda now=None: shanghai_now(datetime(2025, 1, 10, 8, 0, tzinfo=timezone.utc)),
    )
    _start, end = bars.bar_scope._backfill_window(cfg, date(2025, 1, 10))
    assert end == date(2025, 1, 10)

    cfg2 = Config(data_root=tmp_path / "data-2")
    set_backfill(cfg2, start=date(2024, 1, 1), end=date(2024, 6, 1))
    assert bars.bar_scope._backfill_window(cfg2, date(2025, 1, 10)) == (
        date(2024, 1, 1),
        date(2024, 5, 31),
    )


def test_backfill_window_ends_on_the_previous_session_over_a_weekend(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "data")
    monkeypatch.setattr(bars.bar_scope, "_last_final_session", lambda: date(2025, 1, 11))

    start, end = bars.bar_scope._backfill_window(cfg, date(2025, 1, 12))

    assert start == bars.bar_scope.BACKFILL_START
    assert end == date(2025, 1, 10)


def test_explicit_non_trading_backfill_end_is_normalized(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    set_backfill(cfg, start=date(2025, 1, 1), end=date(2025, 1, 11))

    assert bars.bar_scope._backfill_window(cfg, date(2025, 1, 12)) == (
        date(2025, 1, 1),
        date(2025, 1, 10),
    )


def test_history_plan_includes_etf_and_filters_future_or_undated_listings(tmp_path, monkeypatch):
    curated = tmp_path / "curated"
    inst = curated / "instruments" / "year=2025"
    inst.mkdir(parents=True)
    pl.DataFrame(
        [
            {"symbol": "600519.SH", "list_date": date(2001, 8, 27), "asset_type": "stock"},
            {"symbol": "510300.SH", "list_date": date(2012, 5, 28), "asset_type": "etf"},
            {"symbol": "589430.SH", "list_date": None, "asset_type": "etf"},
            {"symbol": "688001.SH", "list_date": date(2024, 6, 1), "asset_type": "stock"},
            {"symbol": "301001.SZ", "list_date": date(2026, 1, 1), "asset_type": "stock"},
            {"symbol": "920001.BJ", "list_date": date(2020, 1, 1), "asset_type": "stock"},
            {"symbol": "830001.BJ", "list_date": date(2020, 1, 1), "asset_type": "stock"},
        ]
    ).write_parquet(inst / "part.parquet")

    cfg = Config(data_root=tmp_path)
    monkeypatch.setattr(
        bars.bar_scope,
        "load_symbols",
        lambda config: [
            "600519.SH",
            "510300.SH",
            "589430.SH",
            "688001.SH",
            "301001.SZ",
            "920001.BJ",
            "830001.BJ",
        ],
    )
    monkeypatch.setattr(
        bars.daily,
        "load_symbols",
        lambda config: [
            "600519.SH",
            "510300.SH",
            "589430.SH",
            "688001.SH",
            "301001.SZ",
            "920001.BJ",
            "830001.BJ",
        ],
    )
    monkeypatch.setattr(
        bars.index_history,
        "load_symbols",
        lambda config: [
            "600519.SH",
            "510300.SH",
            "589430.SH",
            "688001.SH",
            "301001.SZ",
            "920001.BJ",
            "830001.BJ",
        ],
    )
    plan = bars.index_history._history_plan(cfg, date(2020, 1, 1), date(2025, 1, 1))
    by_sym = dict(plan)
    assert "600519.SH" in by_sym
    assert by_sym["600519.SH"] == date(2020, 1, 1)
    assert "688001.SH" in by_sym
    assert by_sym["688001.SH"] == date(2024, 1, 1)  # listing year Jan 1
    assert "510300.SH" in by_sym
    assert by_sym["510300.SH"] == date(2020, 1, 1)  # etf now included
    assert "589430.SH" not in by_sym  # unlisted etf placeholder
    assert "301001.SZ" not in by_sym  # listed after window
    assert "920001.BJ" not in by_sym  # BJ prefix filtered
    assert "830001.BJ" not in by_sym  # legacy BJ code must be filtered too


def test_history_plan_without_instruments_falls_back(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "missing")
    monkeypatch.setattr(bars.bar_scope, "load_symbols", lambda config: ["600519.SH", "920001.BJ"])
    monkeypatch.setattr(bars.daily, "load_symbols", lambda config: ["600519.SH", "920001.BJ"])
    monkeypatch.setattr(
        bars.index_history, "load_symbols", lambda config: ["600519.SH", "920001.BJ"]
    )
    plan = bars.index_history._history_plan(cfg, date(2020, 1, 1), date(2025, 1, 1))
    assert plan == [("600519.SH", date(2020, 1, 1))]


def test_history_plan_dedupes_nested_instrument_fragments(tmp_path, monkeypatch):
    curated = tmp_path / "curated"
    root = curated / "instruments"
    root.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["688001.SH"],
            "list_date": [date(2020, 6, 1)],
            "asset_type": ["stock"],
            "fetched_at": [datetime(2024, 6, 1, tzinfo=timezone.utc)],
        }
    ).write_parquet(root / "part-merged.parquet")
    nested = root / ".old-fragments"
    nested.mkdir()
    pl.DataFrame(
        {
            "symbol": ["688001.SH"],
            "list_date": [date(2024, 6, 1)],
            "asset_type": ["stock"],
            "fetched_at": [datetime(2024, 6, 2, tzinfo=timezone.utc)],
        }
    ).write_parquet(nested / "part-old.parquet")

    cfg = Config(data_root=tmp_path)
    monkeypatch.setattr(bars.bar_scope, "load_symbols", lambda config: ["688001.SH"])
    monkeypatch.setattr(bars.daily, "load_symbols", lambda config: ["688001.SH"])
    monkeypatch.setattr(bars.index_history, "load_symbols", lambda config: ["688001.SH"])

    plan = bars.index_history._history_plan(cfg, date(2020, 1, 1), date(2025, 1, 1))

    assert plan == [("688001.SH", date(2024, 1, 1))]


def test_sweep_stock_bars_planned_abort_streak(monkeypatch):
    plan = [(f"{i:06d}.SZ", date(2024, 1, 1)) for i in range(12)]
    calls = {"n": 0}

    def boom(symbol, start, end, *, config=None):
        calls["n"] += 1
        raise RuntimeError("down")

    monkeypatch.setattr("cnequity.datasets.daily_bars.ths.fetch_stock_bars", boom)
    batches = []
    failed = bars.sweep_stock_bars_planned(
        plan,
        date(2024, 1, 10),
        config=SimpleNamespace(),
        on_batch=lambda rows, codes: batches.append(list(codes)),
        batch_size=50,
    )
    assert len(failed) == 10  # aborts after 10 consecutive
    assert calls["n"] == 10


@pytest.mark.parametrize(
    "row",
    [
        {
            "symbol": "000001.SZ",
            "trade_date": date(2024, 1, 5),
            "open": 1.0,
            "high": 1.0,
            "low": 1.0,
            "close": 1.0,
            "volume": 1,
            "amount": 1.0,
        },
        {
            "symbol": "600519.SH",
            "trade_date": date(2023, 12, 31),
            "open": 1.0,
            "high": 1.0,
            "low": 1.0,
            "close": 1.0,
            "volume": 1,
            "amount": 1.0,
        },
    ],
)
def test_sweep_stock_bars_planned_rejects_out_of_scope_rows(monkeypatch, row):
    monkeypatch.setattr(
        "cnequity.datasets.daily_bars.ths.fetch_stock_bars",
        lambda symbol, start, end, *, config=None: [row],
    )
    batches = []
    failed = bars.sweep_stock_bars_planned(
        [("600519.SH", date(2024, 1, 1))],
        date(2024, 1, 31),
        config=SimpleNamespace(),
        on_batch=lambda rows, codes: batches.append((rows, codes)),
    )
    assert failed == ["600519.SH"]
    assert not any(rows for rows, _codes in batches)


def test_sweep_stock_bars_planned_rejects_empty_symbol_result(monkeypatch):
    monkeypatch.setattr(
        "cnequity.datasets.daily_bars.ths.fetch_stock_bars",
        lambda symbol, start, end, *, config=None: [],
    )
    batches = []
    failed = bars.sweep_stock_bars_planned(
        [("600519.SH", date(2001, 1, 1))],
        date(2015, 12, 31),
        config=SimpleNamespace(),
        on_batch=lambda rows, codes: batches.append((rows, codes)),
    )
    assert failed == ["600519.SH"]
    assert batches == [([], [])]


def test_daily_bars_no_trade_amount_is_exactly_zero():
    """A suspended day must store amount=0, not the decoder's denormal.

    TDX's packed-float decoder maps a raw zero to 2**-127 (~5.9e-39).
    ``int()`` hid it on ``volume``; ``amount`` is a float and kept it, so
    ``amount > 0`` came to mean "was quoted" rather than "traded".
    """
    from cnequity.datasets.daily_bars.tdx import _parse_bar_rows

    denormal = 2.0**-127
    pdf = pl.DataFrame(
        [
            {
                "date": date(2024, 6, 28),
                "open": 12.5,
                "high": 12.5,
                "low": 12.5,
                "close": 12.5,
                "vol": denormal,
                "amount": denormal,
            }
        ]
    )
    rows = _parse_bar_rows(pdf, "600519.SH", date(2024, 6, 1), date(2024, 6, 30))
    assert rows[0]["volume"] == 0
    assert rows[0]["amount"] == 0.0


def test_daily_bars_real_quantities_are_untouched_by_the_zero_snap():
    from cnequity.datasets.daily_bars.tdx import _parse_bar_rows

    pdf = pl.DataFrame(
        [
            {
                "date": date(2024, 6, 28),
                "open": 12.5,
                "high": 12.5,
                "low": 12.5,
                "close": 12.5,
                "vol": 400,
                "amount": 500_000.0,
            }
        ]
    )
    rows = _parse_bar_rows(pdf, "600519.SH", date(2024, 6, 1), date(2024, 6, 30))
    # 400 手 → 40,000 股 at the adapter boundary; amount unchanged.
    assert rows[0]["volume"] == 40_000
    assert rows[0]["amount"] == 500_000.0


def test_daily_bars_skip_missing_or_malformed_quantities():
    from cnequity.datasets.daily_bars.tdx import _parse_bar_rows

    base = {
        "date": date(2024, 6, 28),
        "open": 12.5,
        "high": 12.5,
        "low": 12.5,
        "close": 12.5,
    }
    pdf = pl.DataFrame(
        [
            {**base, "vol": None, "amount": 1_000.0},
            {**base, "vol": 400, "amount": "not-a-number"},
        ]
    )
    assert _parse_bar_rows(pdf, "600519.SH", date(2024, 6, 1), date(2024, 6, 30)) == []


def test_daily_bars_skip_invalid_date_rows_without_losing_valid_rows():
    from cnequity.datasets.daily_bars.tdx import _parse_bar_rows

    pdf = pl.DataFrame(
        [
            {
                "date": "not-a-date",
                "open": 12.5,
                "high": 12.5,
                "low": 12.5,
                "close": 12.5,
                "vol": 100,
                "amount": 1_000.0,
            },
            {
                "date": "2024-06-28",
                "open": 12.5,
                "high": 12.5,
                "low": 12.5,
                "close": 12.5,
                "vol": 100,
                "amount": 1_000.0,
            },
        ]
    )
    rows = _parse_bar_rows(pdf, "600519.SH", date(2024, 6, 1), date(2024, 6, 30))
    assert [row["trade_date"] for row in rows] == [date(2024, 6, 28)]


def test_daily_bars_skip_int64_overflow_volume():
    from cnequity.datasets.daily_bars.tdx import _parse_bar_rows

    pdf = pl.DataFrame(
        [
            {
                "date": date(2024, 6, 28),
                "open": 12.5,
                "high": 12.5,
                "low": 12.5,
                "close": 12.5,
                "vol": 1e300,
                "amount": 1_000.0,
            }
        ]
    )
    assert _parse_bar_rows(pdf, "600519.SH", date(2024, 6, 1), date(2024, 6, 30)) == []


def test_a_replayed_trade_date_bounds_the_backfill_window(tmp_path, monkeypatch):
    """Replaying an old date must not fetch everything up to today.

    The default end became the last *settled* session, which fixed `cne init`
    during a session but stopped consulting `trade_date` at all — so
    `--trade-date 2025-01-10` asked for a window ending today. Neither bound
    alone is right; the smaller of the two is.
    """
    from cnequity.domain.market_time import shanghai_now

    monkeypatch.setattr(
        "cnequity.steps.bars.bar_scope.shanghai_now",
        lambda now=None: shanghai_now(datetime(2026, 9, 17, 9, 0, tzinfo=timezone.utc)),
    )
    cfg = Config(data_root=tmp_path / "data")

    # A replay stops where it was told …
    assert bars.bar_scope._backfill_window(cfg, date(2025, 1, 10))[1] == date(2025, 1, 10)
    # … and a date past the settled session is still clamped to it.
    assert bars.bar_scope._backfill_window(cfg, date(2030, 1, 1))[1] == date(2026, 9, 17)
    # An explicit --end keeps overriding both.
    explicit = Config(data_root=tmp_path / "explicit-data")
    set_backfill(explicit, end=date(2026, 9, 18))
    assert bars.bar_scope._backfill_window(explicit, date(2025, 1, 1))[1] == date(2026, 9, 18)


def test_named_symbols_are_never_classified_as_pre_listing_placeholders(monkeypatch):
    """An operator asking for a symbol by name has already settled the question.

    The placeholder rule is a cost control for the full-market sweep: an
    undated code with no bar anywhere in the lake is read as one that has not
    listed yet, and is skipped. Applied to a named scope it silently returned
    nothing — `cne backfill daily_bars --symbols 000001.SZ` fetched 0 rows,
    wrote 0 rows and still reported success, and the demo blamed TDX for it.
    """
    spans = {"000001.SZ": (None, None, "stock")}
    monkeypatch.setattr(
        "cnequity.steps.bars.bar_scope.load_bar_universe", lambda config: {"600519.SH"}
    )

    swept = SimpleNamespace(_backfill_symbols=None)
    assert bars.bar_scope._placeholder_bar_universe(swept, spans) == {"600519.SH"}

    named = SimpleNamespace(_backfill_symbols=["000001.SZ"])
    assert bars.bar_scope._placeholder_bar_universe(named, spans) is None


def test_only_a_full_sweep_of_a_lake_without_traded_bars_probes_undated_funds(monkeypatch):
    spans = {"158002.SZ": (None, None, "etf")}
    universe: set[str] = set()
    monkeypatch.setattr("cnequity.steps.bars.bar_scope.load_bar_universe", lambda config: universe)
    swept = SimpleNamespace(_backfill_symbols=None)
    named = SimpleNamespace(_backfill_symbols=["158002.SZ"])

    assert bars.bar_scope._probe_undated_funds(swept, spans, None) is True
    assert bars.bar_scope._probe_undated_funds(named, spans, None) is False
    assert bars.bar_scope._probe_undated_funds(swept, spans, {"600519.SH"}) is False
    universe.add("600519.SH")
    assert bars.bar_scope._probe_undated_funds(swept, spans, None) is False


def test_every_backfill_end_reader_means_the_same_session(tmp_path, monkeypatch):
    """One meaning for `_backfill_end`, or a Saturday means "Friday" in one
    step and "a session with no rows" in the next. The completeness gate reads
    the window end as a session that must have rows — `_staged_daily_bar_symbols`
    filters `trade_date == end` — so an unnormalised weekend end made a whole
    market look unresolved."""
    from datetime import date

    from cnequity.config import Config
    from cnequity.steps import bars as bars_mod
    from cnequity.steps.common import last_session_on_or_before

    cfg = Config(data_root=tmp_path / "data")
    saturday = date(2026, 9, 19)
    assert saturday.weekday() == 5

    friday = last_session_on_or_before(cfg, saturday)
    assert friday == date(2026, 9, 18)

    set_backfill(cfg, end=saturday)
    _, end = bars_mod.bar_scope._backfill_window(cfg, saturday)
    assert end == friday, "the history sweep normalises its own end"


def test_no_session_in_the_lookback_window_fails_loudly(tmp_path, monkeypatch):
    from datetime import date

    from cnequity.config import Config
    from cnequity.steps import common as common_mod

    cfg = Config(data_root=tmp_path / "data")
    monkeypatch.setattr(common_mod, "is_trading_day", lambda config, day: False)

    with pytest.raises(RuntimeError) as caught:
        common_mod.last_session_on_or_before(cfg, date(2026, 9, 19))
    assert "trading calendar" in str(caught.value).lower()
