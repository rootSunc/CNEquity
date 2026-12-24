"""Maintenance decides what kept answers know, and no later fetch takes a decision back."""

import hashlib
import json
from datetime import date, datetime, timezone

import polars as pl
import pytest
from tests.catalog_seed import publish_rows
from tests.unit.test_cell_decisions import (  # noqa: F401 — the fixture
    BJ,
    DAY,
    NEXT,
    SH,
    SZ,
    bar,
    lake,
    reading,
    status,
)

from cnequity.datasets.daily_bars import ths
from cnequity.derive import owed
from cnequity.derive.market_breadth import compute_market_breadth
from cnequity.domain.schemas import DATASET_SCHEMAS, frame_from_rows, with_provenance
from cnequity.query.parquet_scan import scan_dataset
from cnequity.storage.cell_decisions import latest_decisions
from cnequity.storage.read_context import revision_store
from cnequity.storage.repairs import session_decisions, session_evidence
from cnequity.storage.repairs.cell_decisions import Case, decide_cells, undo_decisions
from cnequity.storage.repairs.publish import publish_staged
from cnequity.storage.repairs.session_decisions import repair_session_decisions

TODAY = date(2025, 11, 5)
CAPTURED = datetime(2025, 12, 1, tzinfo=timezone.utc)


def keep_baostock(cfg, symbol, *rows, captured=CAPTURED):
    code = f"{symbol[-2:].lower()}.{symbol[:6]}"
    full = [
        [str(day), code, *prices.split(), volume, amount, "", flag, "", "", "", "0"]
        for day, prices, volume, amount, flag in rows
    ]
    folder = cfg.meta_root / "source_cache" / "baostock"
    folder.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256(json.dumps(full, separators=(",", ":")).encode()).hexdigest()
    (folder / f"{code.replace('.', '-')}-{DAY.year}-daily-unadjusted.json").write_text(
        json.dumps(
            {"version": 1, "captured_at": captured.isoformat(), "rows": full, "sha256": digest}
        )
    )


def keep_ths(cfg, symbol, line):
    text = f'quotebridge_v6_line_hs_{symbol[:6]}_00_{DAY.year}({{"data":"{line}"}})'
    folder = cfg.meta_root / "source_cache" / "ths_year"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / f"stock-{symbol[:6]}-{DAY.year}.json").write_text(
        json.dumps(
            {
                "captured_at": CAPTURED.isoformat(),
                "url": ths._STOCK_KLINE_URL.format(code=symbol[:6], part=DAY.year),
                "sha256": hashlib.sha256(text.encode()).hexdigest(),
                "text": text,
            }
        )
    )


# Closes where the next session says it opened from.
TRADED = (DAY, "13 13.5 12.5 12.9", "600", "7800", "1")
THS_TRADED = "20251104,13,13.5,12.5,12.9,600,7800,,,,0"


def stored(cfg, dataset, symbol, day=DAY):
    rows = scan_dataset(cfg, dataset).filter(
        (pl.col("symbol") == symbol) & (pl.col("trade_date") == day)
    )
    return rows.collect().to_dicts()


def fetched(cfg, dataset, *rows):
    """The rows arrive as any fetch's do: staged, then merged by key."""
    columns = DATASET_SCHEMAS[dataset]
    frame = frame_from_rows([{n: r.get(n) for n in columns} for r in rows], dataset)
    return publish_staged(
        cfg, revision_store(cfg), dataset, frame.select(list(columns)), run_id="later", metadata={}
    )


@pytest.fixture
def answered_empty(lake, monkeypatch):  # noqa: F811
    """No session is owed: some source came back empty for every one without a bar."""
    monkeypatch.setattr("cnequity.quality.planned_coverage.owed_cells", lambda *a, **k: [])
    return lake


def test_a_session_answered_empty_is_filled_from_two_kept_answers(answered_empty):
    cfg = answered_empty
    keep_baostock(cfg, SZ, TRADED)
    keep_ths(cfg, SZ, THS_TRADED)

    report = repair_session_decisions(cfg, TODAY)

    assert report["applied"] and report["owed"] == 0
    [found] = stored(cfg, "daily_bars", SZ)
    assert (found["close"], found["volume"], found["amount"]) == (12.9, 600, 7800.0)
    [factor] = stored(cfg, "adj_factors", SZ)
    assert factor["factor"] == 1.25
    [state] = stored(cfg, "trading_status", SZ)
    assert state["is_trading"] is True
    # Nothing is left to refresh, and a second pass finds nothing to do.
    assert owed.pending(cfg) == []
    assert repair_session_decisions(cfg, TODAY)["applied"] is False


def test_an_empty_answer_nobody_contradicts_is_left_alone(answered_empty):
    keep_baostock(answered_empty, SZ, (DAY, "13 13 13 13", "", "", "0"))
    report = repair_session_decisions(answered_empty, TODAY)
    assert report["rows"] == 0 and latest_decisions(answered_empty).is_empty()


def test_an_owed_session_the_source_calls_halted_is_settled(lake, monkeypatch):  # noqa: F811
    monkeypatch.setattr("cnequity.quality.planned_coverage.owed_cells", lambda *a, **k: [(SZ, DAY)])
    keep_baostock(lake, SZ, (DAY, "13 13 13 13", "", "", "0"))
    assert repair_session_decisions(lake, TODAY)["applied"]
    [state] = stored(lake, "trading_status", SZ)
    assert (state["is_trading"], state["source"]) == (False, "baostock")


def test_a_lone_voice_is_checked_with_ths_once(answered_empty, monkeypatch):
    cfg = answered_empty
    cfg.sources["ths"] = True
    keep_baostock(cfg, SZ, TRADED)
    asked = []

    def answers(symbol, start, end, *, config):
        asked.append((symbol, start.year))
        keep_ths(cfg, symbol, THS_TRADED.replace(",600,", ",900,"))

    monkeypatch.setattr(ths, "fetch_stock_bars", answers)
    report = repair_session_decisions(cfg, TODAY)

    assert asked == [(SZ, DAY.year)]
    assert not report["applied"] and stored(cfg, "daily_bars", SZ) == []
    assert latest_decisions(cfg)["verdict"].to_list() == ["disputed"]
    repair_session_decisions(cfg, TODAY)
    assert len(asked) == 1


def test_a_source_that_is_down_leaves_the_session_for_the_next_run(answered_empty, monkeypatch):
    cfg = answered_empty
    cfg.sources["ths"] = True
    keep_baostock(cfg, SZ, TRADED)

    def down(*args, **kwargs):
        raise RuntimeError("no route")

    monkeypatch.setattr(ths, "fetch_stock_bars", down)
    assert repair_session_decisions(cfg, TODAY)["waiting"] == 1
    assert latest_decisions(cfg).is_empty()


def test_an_answer_from_the_day_itself_does_not_count(answered_empty):
    keep_baostock(
        answered_empty, SZ, TRADED, captured=datetime(2025, 11, 4, 6, tzinfo=timezone.utc)
    )
    assert repair_session_decisions(answered_empty, TODAY)["rows"] == 0


def test_a_run_over_its_limit_publishes_nothing(answered_empty, monkeypatch):
    keep_baostock(answered_empty, SZ, TRADED)
    keep_ths(answered_empty, SZ, THS_TRADED)
    monkeypatch.setattr(session_decisions, "RUN_LIMIT", 1)
    with pytest.raises(ValueError, match="more than the limit"):
        repair_session_decisions(answered_empty, TODAY)
    assert stored(answered_empty, "daily_bars", SZ) == []
    assert owed.pending(answered_empty) == []


def test_a_later_fetch_does_not_take_a_decision_back(lake):  # noqa: F811
    decided = Case(
        (reading("baostock", SH, 1234, 16042, trading=True), reading("ths", SH, 1234, 16042))
    )
    halted = Case((reading("baostock", SZ, 0, 0, trading=False, risk_warning=False),))
    decide_cells(lake, [decided, halted], limit=10, apply=True)
    settled = stored(lake, "daily_bars", SH), stored(lake, "trading_status", SZ)

    late = datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert (
        fetched(
            lake,
            "daily_bars",
            {**bar(SH, 1200, 15600.0, source="exchange"), "fetched_at": late},
            {**bar(BJ, 500, 7000.0, NEXT, source="exchange"), "fetched_at": late},
        )
        is not None
    )
    fetched(lake, "trading_status", {**status(SZ, True, "exchange"), "fetched_at": late})

    assert (stored(lake, "daily_bars", SH), stored(lake, "trading_status", SZ)) == settled
    # A session nobody decided takes the fetched row as ever.
    assert stored(lake, "daily_bars", BJ, NEXT)[0]["amount"] == 7000.0


def test_an_undone_decision_no_longer_stands_in_the_way(lake):  # noqa: F811
    decided = Case(
        (reading("baostock", SH, 1234, 16042, trading=True), reading("ths", SH, 1234, 16042))
    )
    decide_cells(lake, [decided], limit=10, apply=True)
    undo_decisions(lake, rule="print", rule_version=1, apply=True)
    late = datetime(2026, 1, 1, tzinfo=timezone.utc)
    fetched(lake, "daily_bars", {**bar(SH, 1200, 15600.0, source="exchange"), "fetched_at": late})
    assert stored(lake, "daily_bars", SH)[0]["volume"] == 1200


def keep_breadth(cfg, **wrong):
    """Breadth as last computed; *wrong* adds to one metric on ``DAY``."""
    rows = pl.concat([compute_market_breadth(cfg, day) for day in (DAY, NEXT)])
    for metric, by in wrong.items():
        off = (pl.col("trade_date") == DAY) & (pl.col("metric_id") == metric)
        rows = rows.with_columns(value=pl.when(off).then(pl.col("value") + by).otherwise("value"))
    publish_rows(cfg, "market_breadth", with_provenance(rows, source="derived", data_version="v1"))
    return rows


def test_a_day_already_behind_its_inputs_is_left_for_a_rebuild(answered_empty):
    before = keep_breadth(answered_empty, total_count=5.0)
    keep_baostock(answered_empty, SZ, TRADED)
    keep_ths(answered_empty, SZ, THS_TRADED)

    report = repair_session_decisions(answered_empty, TODAY)

    assert report["refreshed"] == {"market_breadth": 1}
    after = scan_dataset(answered_empty, "market_breadth").select(before.columns).collect()
    kept = [f.filter(pl.col("trade_date") == DAY).sort("metric_id") for f in (before, after)]
    assert kept[0].equals(kept[1])


def test_breadth_is_recomputed_for_the_day_and_the_one_after(answered_empty):
    cfg = answered_empty
    before = keep_breadth(cfg)
    keep_baostock(cfg, SZ, TRADED)
    keep_ths(cfg, SZ, THS_TRADED)

    report = repair_session_decisions(cfg, TODAY)

    assert report["refreshed"] == {"market_breadth": 2}
    after = scan_dataset(cfg, "market_breadth").select(before.columns).collect()
    for day in (DAY, NEXT):
        want = compute_market_breadth(cfg, day).sort("metric_id")
        assert after.filter(pl.col("trade_date") == day).sort("metric_id").equals(want)
    totals = after.filter(pl.col("metric_id") == "total_count").sort("trade_date")["value"]
    old = before.filter(pl.col("metric_id") == "total_count").sort("trade_date")["value"]
    assert totals.to_list() == [old[0] + 1, old[1] + 1]


def test_a_refresh_cut_short_stays_owed(answered_empty, monkeypatch):
    cfg = answered_empty
    keep_breadth(cfg)
    keep_baostock(cfg, SZ, TRADED)
    keep_ths(cfg, SZ, THS_TRADED)

    def killed(*args):
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(session_decisions, "refresh", killed)
        with pytest.raises(KeyboardInterrupt):
            repair_session_decisions(cfg, TODAY)
    [debt] = owed.abandoned(cfg)
    assert (debt.kind, debt.symbols, debt.spans) == (
        "market_breadth",
        [SZ],
        [(DAY, DAY, DAY), (NEXT, NEXT, NEXT)],
    )

    from cnequity.cli.backfill_cmds import settle_owed_derivations

    [outcome] = settle_owed_derivations(cfg)
    assert outcome["settled"] and owed.pending(cfg) == []


def test_the_fetch_budget_leaves_the_rest_waiting(answered_empty, monkeypatch):
    answered_empty.sources["ths"] = True
    monkeypatch.setattr(session_evidence, "FETCH_LIMIT", 1)
    monkeypatch.setattr(ths, "fetch_stock_bars", lambda *a, **k: [])
    asked, left = session_evidence._ask_ths(answered_empty, {(SZ, 1991), (SH, 2025)})
    assert (asked, left) == (1, {(SZ, 1991)})
