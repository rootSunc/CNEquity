"""Cross-check thin funds without turning a quote into a synthetic trade."""

import json
from datetime import date, timedelta

import pytest

from cnequity.config import Config
from cnequity.datasets.daily_bars import exchange_history, tdx
from cnequity.steps import bars

SYMBOL = "511990.SH"
DAY = date(2026, 8, 24)
PREV = DAY - timedelta(days=3)
ZERO = 2**-127


def _wire(day=DAY, **changes):
    return {
        "datetime": f"{day} 15:00",
        "vol": ZERO,
        "amount": ZERO,
        "open": 100.0,
        "high": 100.0,
        "low": 100.0,
        "close": 100.0,
        **changes,
    }


def _answer(symbol=SYMBOL, *, volume=0, amount=0, price=100, day=DAY):
    raw = {
        "code": symbol[:6],
        "begin": 0,
        "total": 1,
        "end": 1,
        "kline": [[int(day.strftime("%Y%m%d")), price, price, price, price, volume, amount]],
    }
    return exchange_history.dayk_answer(json.dumps(raw).encode(), symbol)


@pytest.mark.parametrize(
    "change",
    [
        {"vol": None},
        {"amount": 2000},
        {"vol": 1},
        {"amount": float("nan")},
        {"close": 0},
        {"high": 101},
        {"datetime": "garbage"},
        {"datetime": str(PREV)},
    ],
)
def test_missing_or_conflicting_tdx_fields_never_establish_zero(change):
    assert not tdx._quiet_closes([_wire(**change)], {DAY})


def test_zero_has_to_be_unique_and_for_the_requested_session():
    assert tdx._quiet_closes([_wire(), _wire(PREV)], {DAY}) == {DAY: 100}
    assert not tdx._quiet_closes([_wire(), _wire(amount=2000)], {DAY})
    assert not tdx._quiet_closes([_wire(amount=2000), _wire()], {DAY})
    assert not _answer(volume=1, amount=0).quiet_closes
    assert not _answer(price=0).quiet_closes


@pytest.fixture
def fund(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "lake", ingest_listed_funds=True)
    cfg.sources.update(exchange=True, tdx_protocol=True)
    monkeypatch.setattr(bars.bar_scope, "_last_final_session", lambda: DAY)
    monkeypatch.setattr(
        bars.bar_scope, "_instrument_spans", lambda config: {SYMBOL: (PREV, None, "etf")}
    )
    monkeypatch.setattr(exchange_history, "fetch_fund_dayk_answer", lambda s, **kw: _answer(s))
    monkeypatch.setattr(tdx.Fetcher, "fetch", lambda self, request: b"frame")
    monkeypatch.setattr(tdx, "records", lambda request, frame: [_wire()])
    recorded = []
    monkeypatch.setattr(
        "cnequity.quality.planned_coverage.record_cell_answers",
        lambda config, dataset, cells, *, run: recorded.extend(cells),
    )
    return cfg, recorded


def _fill(cfg, **kwargs):
    return bars.gapfill._gapfill_fund_keys_via_exchange_dayk(
        cfg, "test", start=DAY, end=DAY, missing={(SYMBOL, DAY)}, **kwargs
    )


def test_confirmed_zero_not_a_bar_or_a_halt(fund):
    cfg, recorded = fund
    result = _fill(cfg)
    assert recorded == [(DAY.isoformat(), SYMBOL)]
    assert result["rows_written"] == 0
    assert result["no_trade_keys"] == {(SYMBOL, DAY)}
    assert result["audit_findings"][0]["confirmed_zero_prints"] == [
        {"symbol": SYMBOL, "trade_date": DAY.isoformat(), "close": 100}
    ]
    assert not list(cfg.staging_root.rglob("*.parquet"))


@pytest.mark.parametrize(
    "case",
    ["missing", "conflict", "mismatch", "timeout", "disabled", "stale", "write_error", "published"],
)
def test_failed_checks_stay_owed_even_when_primary_served_other_days(fund, monkeypatch, case):
    cfg, recorded = fund

    def fail(*args, **kwargs):
        raise OSError("unavailable")

    if case == "missing":
        monkeypatch.setattr(tdx, "records", lambda *a: [])
    elif case == "conflict":
        monkeypatch.setattr(tdx, "records", lambda *a: [_wire(amount=2000)])
    elif case == "mismatch":
        monkeypatch.setattr(
            exchange_history, "fetch_fund_dayk_answer", lambda s, **kw: _answer(s, price=99)
        )
    elif case == "timeout":
        monkeypatch.setattr(tdx.Fetcher, "fetch", fail)
    elif case == "disabled":
        cfg.sources["tdx_protocol"] = False
    elif case == "stale":
        monkeypatch.setattr(
            exchange_history, "fetch_fund_dayk_answer", lambda s, **kw: _answer(s, day=PREV)
        )
    elif case == "published":
        monkeypatch.setattr(bars.staging, "_published_daily_bar_keys", lambda *a: {(SYMBOL, DAY)})
    else:
        monkeypatch.setattr("cnequity.quality.planned_coverage.record_cell_answers", fail)
    result = _fill(cfg, primary_answered=frozenset({SYMBOL}))
    assert recorded == []
    assert not result["no_trade_keys"]
    assert result["source_outcomes"]["exchange_dayk"]["no_trade_sessions"] == 0


def test_a_sub_lot_trade_after_the_history_limit_is_recovered(fund, monkeypatch):
    cfg, recorded = fund
    symbols = [f"160{i:03d}.SZ" for i in range(100, 125)] + [SYMBOL]
    monkeypatch.setattr(
        bars.bar_scope,
        "_instrument_spans",
        lambda config: {s: (PREV, None, "etf") for s in symbols},
    )

    def fetch(s, **kw):
        return _answer(s, volume=20, amount=2000) if s == SYMBOL else _answer(s)

    monkeypatch.setattr(exchange_history, "fetch_fund_dayk_answer", fetch)
    staged = []

    def stage(config, run_id, *, frame, **kw):
        staged.extend(frame.select("symbol", "trade_date", "volume", "amount").rows())
        return frame.height

    monkeypatch.setattr(bars.gapfill, "_stage_daily_gap_batch", stage)
    result = bars.gapfill._gapfill_fund_keys_via_exchange_dayk(
        cfg, "run", missing={(s, DAY) for s in symbols}, start=DAY, end=DAY
    )
    assert staged == [(SYMBOL, DAY, 20, 2000)]
    assert len(recorded) == len(symbols) - 1
    assert (SYMBOL, DAY) not in result["no_trade_keys"]


def test_confirmation_is_bounded_by_listing_and_finality(fund, monkeypatch):
    cfg, recorded = fund
    for span in [
        (DAY, None, "stock"),
        (PREV, DAY, "etf"),
        (None, None, "etf"),
        (DAY + timedelta(days=1), None, "lof"),
    ]:
        monkeypatch.setattr(
            bars.bar_scope, "_instrument_spans", lambda config, span=span: {SYMBOL: span}
        )
        assert not _fill(cfg)["no_trade_keys"]
    monkeypatch.setattr(
        bars.bar_scope, "_instrument_spans", lambda config: {SYMBOL: (PREV, None, "lof")}
    )
    monkeypatch.setattr(bars.bar_scope, "_last_final_session", lambda: PREV)
    assert not _fill(cfg)["no_trade_keys"]
    assert not recorded


@pytest.mark.parametrize("start", [DAY, PREV])
def test_verified_session_settles_without_reopening_published_history(fund, monkeypatch, start):
    from cnequity.orchestrator.manifest import Manifest
    from cnequity.storage.layout import init_data_layout

    cfg, recorded = fund
    init_data_layout(cfg)
    run = Manifest(cfg.manifest_path).start_run("daily:core")
    for mod in (bars.gapfill_chain, bars.staging, bars.finish):
        monkeypatch.setattr(mod, "list_trading_dates", lambda *a: sorted({start, DAY}))
    monkeypatch.setattr(bars.gapfill, "_gapfill_complete_symbols_via_exchange", lambda *a, **k: {})
    monkeypatch.setattr(bars.staging, "_published_daily_bar_keys", lambda *a: {(SYMBOL, PREV)})
    monkeypatch.setattr(
        bars.sina_bars, "fetch_bars_via_sina", lambda *a, **k: pytest.fail("already settled")
    )
    result = bars.finish._finish_daily_bars(
        cfg,
        DAY + timedelta(days=1),
        run,
        start=start,
        end=DAY,
        expected_tdx_symbols=[SYMBOL],
        tdx_result={"failed_symbols": [SYMBOL]},
        sina_result=None,
    )
    assert recorded == [(DAY.isoformat(), SYMBOL)]
    assert result["rows_written"] == 0
    assert result["expected_no_data"] == 1
    assert result["usable_result"]
    assert "unresolved_symbols" not in result
    assert not list(cfg.staging_root.rglob("*.parquet"))


def test_a_quiet_tip_does_not_certify_an_unanswered_earlier_session(fund, monkeypatch):
    cfg, _ = fund
    monkeypatch.setattr(bars.staging, "list_trading_dates", lambda *a: [PREV, DAY])
    missing = bars.staging._staged_daily_bar_missing_keys(
        cfg, "test", [SYMBOL], PREV, DAY, no_trade_keys={(SYMBOL, DAY)}
    )
    assert missing == {(SYMBOL, PREV)}


def test_only_fund_windows_exclude_the_withdrawal_day(fund, monkeypatch):
    cfg, _ = fund
    stock = "600519.SH"
    spans = {SYMBOL: (PREV, DAY, "lof"), stock: (PREV, DAY, "stock")}
    monkeypatch.setattr(bars.bar_scope, "_instrument_spans", lambda config: spans)
    monkeypatch.setattr(bars.admission, "list_trading_dates", lambda *a: [PREV, DAY])
    expected = {(SYMBOL, PREV), (stock, PREV), (stock, DAY)}
    assert bars.admission._owed_keys_for_symbols(cfg, list(spans), PREV, DAY) == expected
    assert bars.gapfill._expected_session_keys(cfg, list(spans), [PREV, DAY], PREV, DAY) == expected


def test_exchange_outage_bounds_requests_and_settles_nothing(fund, monkeypatch):
    cfg, recorded = fund
    symbols = [f"160{i:03d}.SZ" for i in range(100, 125)]
    monkeypatch.setattr(
        bars.bar_scope,
        "_instrument_spans",
        lambda config: {s: (PREV, None, "etf") for s in symbols},
    )

    def fail(*args, **kwargs):
        raise OSError("down")

    monkeypatch.setattr(exchange_history, "fetch_fund_dayk_answer", fail)
    result = bars.gapfill._gapfill_fund_keys_via_exchange_dayk(
        cfg, "run", missing={(s, DAY) for s in symbols}, start=DAY, end=DAY
    )
    assert result["source_outcomes"]["exchange_dayk"]["requests"] == 3
    assert not result["no_trade_keys"]
    assert not recorded


@pytest.mark.parametrize("exchange", [True, False])
def test_two_empty_fallbacks_cannot_hide_a_recent_fund_trade(fund, monkeypatch, exchange):
    cfg, recorded = fund
    cfg.sources.update(exchange=exchange, sina=True)
    monkeypatch.setattr(tdx, "records", lambda *a: [_wire(amount=2000)])
    monkeypatch.setattr(bars.gapfill_chain, "list_trading_dates", lambda *a: [DAY])
    monkeypatch.setattr(bars.gapfill, "_gapfill_complete_symbols_via_exchange", lambda *a, **k: {})
    monkeypatch.setattr(
        bars.sina_bars, "fetch_bars_via_sina", lambda *a, **k: {"empty_symbol_names": [SYMBOL]}
    )
    monkeypatch.setattr(
        bars.gapfill, "_gapfill_missing_keys_via_ths", lambda *a, **k: {"empty_symbols": [SYMBOL]}
    )
    monkeypatch.setattr(bars.gapfill, "_gapfill_missing_keys_via_baostock", lambda *a, **k: {})
    monkeypatch.setattr(
        bars.gapfill, "_learn_suspensions_from_baostock", lambda *a, **k: (set(), {})
    )
    result = bars.gapfill_chain._gapfill_multiday_via_kline(
        cfg, "test", symbols=[SYMBOL], start=DAY, end=DAY
    )
    assert not result["complete"]
    assert not result["expected_no_data_symbols"]
    assert not recorded


def test_only_the_latest_verified_answer_excuses_the_session(tmp_path, monkeypatch):
    import polars as pl

    from cnequity.quality.planned_coverage import record_cell_answers
    from cnequity.storage import fund_no_print as proof

    cfg = Config(data_root=tmp_path / "lake", ingest_listed_funds=True)
    master = pl.DataFrame(
        {"symbol": [SYMBOL], "asset_type": ["etf"], "list_date": [PREV], "delist_date": [None]},
        schema_overrides={"delist_date": pl.Date},
    )
    monkeypatch.setattr(proof, "load_curated_instruments", lambda *a: master)
    monkeypatch.setattr(proof, "has_dataset", lambda *a, **k: False)
    cells = [(DAY.isoformat(), SYMBOL)]
    record_cell_answers(cfg, "daily_bars", cells, run="step:no_trade")
    assert not proof.approved_no_print_keys(cfg)
    record_cell_answers(cfg, "daily_bars", cells, run=proof.DUAL_ZERO_RUN)
    assert proof.approved_no_print_keys(cfg, start=DAY, end=DAY) == {(SYMBOL, DAY)}
    assert not proof.approved_no_print_keys(cfg, end=PREV)
    with monkeypatch.context() as patch:
        patch.setattr(proof, "has_dataset", lambda *a, **k: True)
        patch.setattr(
            proof,
            "scan_dataset",
            lambda *a, **k: pl.LazyFrame(
                {"symbol": [SYMBOL], "trade_date": [DAY], "volume": [0], "amount": [1.0]}
            ),
        )
        assert not proof.approved_no_print_keys(cfg)
    record_cell_answers(cfg, "daily_bars", cells, run="retry", outcome="partial")
    assert not proof.approved_no_print_keys(cfg)


def test_same_day_zero_print_only_counts_after_market_finality(monkeypatch):
    from datetime import UTC, datetime

    import polars as pl

    from cnequity.storage import fund_no_print as proof
    from equitylake_core import coverage

    rows = pl.DataFrame(
        {
            "dataset": ["daily_bars"] * 2,
            "run": [proof.DUAL_ZERO_RUN] * 2,
            "entity": [SYMBOL, "511880.SH"],
            "period": [str(DAY)] * 2,
            "at": [datetime(2026, 8, 24, 7, minute, tzinfo=UTC) for minute in [4, 5]],
            "outcome": ["empty"] * 2,
        }
    )
    monkeypatch.setattr(coverage, "attempted", lambda catalog: rows)
    assert proof._confirmed_zeros(None) == {("511880.SH", DAY)}
