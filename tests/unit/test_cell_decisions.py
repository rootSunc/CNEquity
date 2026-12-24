"""A correction, its reason and its undo are one commit each; a dispute changes nothing."""

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal as D

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

from cnequity.config import Config
from cnequity.domain.schemas import DATASET_SCHEMAS, frame_from_rows
from cnequity.domain.session_rules import RULE_VERSIONS, Block, Observation
from cnequity.quality.bar_coverage import daily_bar_coverage
from cnequity.query.parquet_scan import scan_dataset
from cnequity.storage.cell_decisions import decided_no_print_keys, latest_decisions
from cnequity.storage.read_context import revision_store
from cnequity.storage.repairs.cell_decisions import Case, decide_cells, undo_decisions

DAY = date(2025, 11, 4)
BEFORE = date(2025, 11, 3)
NEXT = date(2025, 11, 5)
LATER = datetime(2025, 12, 1, tzinfo=timezone.utc)
SEEDED = datetime(2025, 11, 6, tzinfo=timezone.utc)
BJ, SH, SZ = "920445.BJ", "600000.SH", "000005.SZ"


def number(value):
    return None if value is None else D(str(value))


def reading(endpoint, symbol, volume, amount, prices="13 13.5 12.5 13", day=DAY, **kw):
    fetched = kw.pop("fetched_at", LATER)
    return Observation(
        endpoint,
        symbol,
        day,
        tuple(D(p) for p in prices.split()),
        number(volume),
        number(amount),
        ref=f"raw/{endpoint}",
        fetched_at=fetched,
        **kw,
    )


def bar(symbol, volume, amount, day=DAY, source="tdx_protocol"):
    return {
        "symbol": symbol,
        "trade_date": day,
        "open": 13.0,
        "high": 13.5,
        "low": 12.5,
        "close": 13.0,
        "pre_close": 12.9,
        "volume": volume,
        "amount": amount,
        "source": source,
        "data_version": "v2",
        "fetched_at": SEEDED,
    }


def factor(symbol, value, day):
    return {
        "symbol": symbol,
        "trade_date": day,
        "adjust_type": "hfq",
        "factor": value,
        "source": "sina",
        "data_version": "v1",
        "fetched_at": SEEDED,
    }


def status(symbol, trading, source, day=DAY, risk=None):
    return {
        "symbol": symbol,
        "trade_date": day,
        "is_trading": trading,
        "status": "normal" if trading else "suspended",
        "risk_warning": risk,
        "source": source,
        "data_version": "v1",
        "fetched_at": SEEDED,
    }


@pytest.fixture
def lake(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")
    seed = {
        "instruments": [
            {
                "symbol": symbol,
                "code": symbol[:6],
                "exchange": symbol[-2:],
                "name": symbol[:6],
                "asset_type": "stock",
                "list_date": date(2020, 1, 2),
                "source": "exchange",
                "fetched_at": SEEDED,
            }
            for symbol in (BJ, SH, SZ)
        ],
        "trading_calendar": [
            {"trade_date": day, "is_trading": True, "source": "exchange", "fetched_at": SEEDED}
            for day in (BEFORE, DAY, NEXT)
        ],
        "adj_factors": [factor(SZ, 1.25, BEFORE), factor(SZ, 1.25, NEXT)],
        "daily_bars": [
            bar(SZ, 600, 7800.0, BEFORE),
            bar(BJ, 1_000_000, None, source="sina"),
            bar(SH, 1000, 13000.0),
            bar(SH, 2000, 26000.0, NEXT),
            bar(BJ, 500, 6500.0, NEXT),
            bar(SZ, 700, 9100.0, NEXT),
        ],
        "trading_status": [
            status(BJ, True, "derived_traded"),
            status(SH, True, "baostock", risk=False),
            status(SZ, False, "derived_bar_gap"),
            *(status(symbol, True, "derived_traded", NEXT) for symbol in (BJ, SH, SZ)),
        ],
    }
    for dataset, rows in seed.items():
        columns = DATASET_SCHEMAS[dataset]
        full = [{name: row.get(name) for name in columns} for row in rows]
        publish_rows(cfg, dataset, frame_from_rows(full, dataset).select(list(columns)))
    return cfg


def act(cfg, symbol, day):
    """One corporate action, the only one the lake holds."""
    columns = DATASET_SCHEMAS["corporate_actions"]
    row = {name: None for name in columns} | {
        "symbol": symbol,
        "ex_date": day,
        "action_type": "dividend",
        "cash_dividend": 0.1,
        "source": "sina",
        "fetched_at": SEEDED,
    }
    publish_rows(cfg, "corporate_actions", frame_from_rows([row], "corporate_actions"))


def rows(cfg, dataset):
    found = scan_dataset(cfg, dataset).collect()
    return {(r["symbol"], r["trade_date"]): r for r in found.iter_rows(named=True)}


BLOCK = Block(D(110_000), D("1430000"))


def lot(volume=1_110_059):
    """The lake holds the auction in whole lots, without its amount or the block."""
    amount = 13 * volume
    return Case(
        (
            reading("sina", BJ, volume - 110_000, None),
            reading("ths", BJ, volume, amount),
            reading("tdx", BJ, volume // 100 * 100, amount),
        ),
        BLOCK,
    )


def quiet(state="no_print", symbol=SZ):
    flags = {"trading": state == "no_print", "risk_warning": True}
    return Case(
        (
            reading("baostock", symbol, 0, 0, "13 13 13 13", **flags),
            reading("exchange_dayk", symbol, 0, 0, "13 13 13 13"),
        )
    )


def test_a_settled_print_replaces_only_what_it_contradicts(lake):
    before = rows(lake, "daily_bars")
    preview = decide_cells(lake, [lot()], limit=10)
    assert (preview["applied"], preview["rows"]) == (False, 1)
    assert rows(lake, "daily_bars") == before

    report = decide_cells(lake, [lot()], limit=10, apply=True)
    after = rows(lake, "daily_bars")
    assert report["by_dataset"] == {"daily_bars": 1}
    assert after.pop((BJ, DAY)) == {
        **before.pop((BJ, DAY)),
        "volume": 1_110_059,
        "amount": 13.0 * 1_110_059,
        "source": "ths",
        "fetched_at": LATER,
    }
    assert after == before
    # The bar and its reason are one snapshot.
    store = revision_store(lake)
    pointers = [store.current_pointer(name) for name in ("daily_bars", "cell_decisions")]
    assert {p["revision_id"] for p in pointers} == set(report["revisions"].values())
    [kept] = latest_decisions(lake).iter_rows(named=True)
    assert (kept["verdict"], kept["state"], kept["rule"]) == ("settled", "traded", "print")
    assert Case.from_json(BJ, DAY, kept["evidence"]) == lot()


def test_deciding_the_same_thing_again_writes_nothing(lake):
    decide_cells(lake, [lot()], limit=10, apply=True)
    again = decide_cells(lake, [lot()], limit=10, apply=True)
    assert (again["applied"], again["rows"], again["decisions"]) == (False, 0, 0)
    assert again["verdicts"] == {"agrees": 1}


def test_an_amount_right_to_the_yuan_is_not_restated(lake):
    case = Case(
        (
            reading("baostock", SH, 1000, "13000.45", trading=True, risk_warning=False),
            reading("exchange_dayk", SH, 1000, 13000),
        )
    )
    report = decide_cells(lake, [case], limit=10, apply=True)
    assert (report["rows"], report["verdicts"]) == (0, {"agrees": 1})
    assert rows(lake, "daily_bars")[SH, DAY]["amount"] == 13000.0


def test_an_inferred_halt_becomes_an_open_session_that_owes_no_bar(lake):
    lake = replace(lake, ingest_universe="all")
    decide_cells(lake, [quiet()], limit=10, apply=True)
    found = rows(lake, "trading_status")[SZ, DAY]
    assert (found["is_trading"], found["status"], found["risk_warning"], found["source"]) == (
        True,
        "normal",
        True,
        "baostock",
    )
    assert (SZ, DAY) not in rows(lake, "daily_bars")
    assert decided_no_print_keys(lake) == {(SZ, DAY)}
    assert daily_bar_coverage(lake, DAY, DAY)["unresolved_keys"] == 0


def test_a_witnessed_halt_replaces_an_inferred_one(lake):
    decide_cells(lake, [quiet("halted")], limit=10, apply=True)
    found = rows(lake, "trading_status")[SZ, DAY]
    assert (found["is_trading"], found["source"], found["fetched_at"]) == (
        False,
        "baostock",
        LATER,
    )
    assert decided_no_print_keys(lake) == set()


@pytest.mark.parametrize(
    ("case", "dataset", "reason"),
    [
        (Case(lot().readings), "daily_bars", "sina volume unexplained"),
        (quiet("halted", SH), "trading_status", "the lake holds a trade"),
        (Case(quiet().readings[1:]), "trading_status", "one source of a zero"),
        (
            Case((reading("baostock", SH, 1000, 13000), reading("exchange_dayk", SH, 1000, 14000))),
            "daily_bars",
            "turnovers differ",
        ),
        (
            Case((reading("baostock", "600001.SH", 0, 0, trading=False),)),
            "trading_status",
            "not listed on this day",
        ),
        (
            Case((reading("baostock", SH, 0, 0, day=date(2025, 11, 8), trading=False),)),
            "trading_status",
            "not a trading session",
        ),
        (
            # 14:59 in Shanghai.
            Case(
                (
                    reading(
                        "baostock",
                        SZ,
                        0,
                        0,
                        trading=False,
                        fetched_at=datetime(2025, 11, 4, 6, 59, tzinfo=timezone.utc),
                    ),
                )
            ),
            "trading_status",
            "a reading from before the close",
        ),
    ],
)
def test_a_dispute_is_kept_and_changes_nothing(lake, case, dataset, reason):
    before = {name: rows(lake, name) for name in ("daily_bars", "trading_status")}
    report = decide_cells(lake, [case], limit=10, apply=True)
    assert (report["rows"], report["disputed"]) == (0, {reason: 1})
    assert {name: rows(lake, name) for name in before} == before
    [kept] = latest_decisions(lake).iter_rows(named=True)
    assert (kept["dataset"], kept["verdict"], kept["reason"], kept["after"]) == (
        dataset,
        "disputed",
        reason,
        None,
    )
    # The same words fetched again are not another decision.
    later = Case(
        tuple(replace(o, ref="again", fetched_at=o.fetched_at) for o in case.readings), case.block
    )
    assert decide_cells(lake, [later], limit=10, apply=True)["decisions"] == 0


def test_undoing_restores_every_column_and_is_not_redone(lake):
    before = {name: rows(lake, name) for name in ("daily_bars", "trading_status")}
    cases = [lot(), quiet()]
    assert decide_cells(lake, cases, limit=10, apply=True)["rows"] == 2
    for rule in ("print", "session"):
        version = RULE_VERSIONS[rule]
        assert undo_decisions(lake, rule=rule, rule_version=version)["rows"] == 1
        undo_decisions(lake, rule=rule, rule_version=version, apply=True)
        assert undo_decisions(lake, rule=rule, rule_version=version)["rows"] == 0
    assert {name: rows(lake, name) for name in before} == before
    assert set(latest_decisions(lake)["verdict"]) == {"reverted"}
    assert decided_no_print_keys(lake) == set()
    again = decide_cells(lake, cases, limit=10, apply=True)
    assert (again["applied"], again["verdicts"]) == (False, {"undone before": 2})


def test_later_opinions_do_not_hide_a_correction_from_its_undo(lake):
    before = rows(lake, "trading_status")
    # An exchange zero in Shanghai time: the stored instant reads back in UTC.
    shanghai = LATER.astimezone(timezone(timedelta(hours=8)))
    first = Case(tuple(replace(o, fetched_at=shanghai) for o in quiet().readings))
    decide_cells(lake, [first], limit=10, apply=True)
    assert decide_cells(lake, [first], limit=10, apply=True)["decisions"] == 0
    # A second look that settles nothing leaves the correction, and its excuse, standing.
    unsure = Case(quiet().readings[1:])
    assert decide_cells(lake, [unsure], limit=10, apply=True)["verdicts"] == {"disputed": 1}
    assert decided_no_print_keys(lake) == {(SZ, DAY)}
    # A third changes the row again; the undo goes back to before the first.
    decide_cells(lake, [quiet("halted")], limit=10, apply=True)
    assert undo_decisions(lake, rule="session", rule_version=1, apply=True)["rows"] == 1
    assert rows(lake, "trading_status") == before


def test_agreement_is_recorded_once(lake):
    case = Case(
        (
            reading("baostock", SH, 1000, 13000, trading=True, risk_warning=False),
            reading("exchange_dayk", SH, 1000, 13000),
        )
    )
    assert decide_cells(lake, [case], limit=10, apply=True)["decisions"] == 1
    assert decide_cells(lake, [case], limit=10, apply=True)["decisions"] == 0


def test_a_row_the_decision_added_is_removed_by_the_undo(lake):
    held = scan_dataset(lake, "trading_status").filter(pl.col("symbol") != SZ).collect()
    publish_rows(lake, "trading_status", held)
    assert (SZ, DAY) not in rows(lake, "trading_status")
    decide_cells(lake, [quiet("halted")], limit=10, apply=True)
    assert (SZ, DAY) in rows(lake, "trading_status")
    undo_decisions(lake, rule="session", rule_version=1, apply=True)
    assert (SZ, DAY) not in rows(lake, "trading_status")


def test_a_row_that_changed_since_is_not_undone(lake):
    decide_cells(lake, [lot()], limit=10, apply=True)
    newer = scan_dataset(lake, "daily_bars").with_columns(
        pl.when((pl.col("symbol") == BJ) & (pl.col("trade_date") == DAY))
        .then(7)
        .otherwise(pl.col("volume"))
        .alias("volume")
    )
    publish_rows(lake, "daily_bars", newer.collect())
    report = undo_decisions(lake, rule="print", rule_version=1, apply=True)
    assert (report["rows"], report["moved"]) == (0, [("daily_bars", BJ, DAY)])
    assert rows(lake, "daily_bars")[BJ, DAY]["volume"] == 7


def test_more_changes_than_the_limit_publish_nothing(lake):
    before = rows(lake, "daily_bars")
    assert decide_cells(lake, [lot(), quiet()], limit=1)["rows"] == 2
    with pytest.raises(ValueError, match="limit of 1"):
        decide_cells(lake, [lot(), quiet()], limit=1, apply=True)
    assert rows(lake, "daily_bars") == before
    assert latest_decisions(lake).is_empty()


def test_a_blocked_gate_commits_neither_the_row_nor_the_decision(lake, monkeypatch):
    before = rows(lake, "daily_bars")
    monkeypatch.setattr(
        "cnequity.quality.publication.evaluate_publication",
        lambda *_a, **_k: {"blocked": True, "report_path": "report.json"},
    )
    with pytest.raises(RuntimeError, match="blocked"):
        decide_cells(lake, [lot()], limit=10, apply=True)
    assert rows(lake, "daily_bars") == before
    assert latest_decisions(lake).is_empty()


def test_one_session_is_one_case(lake):
    with pytest.raises(ValueError, match="two cases"):
        decide_cells(lake, [quiet(), quiet("halted")], limit=10)
    with pytest.raises(ValueError, match="exactly one session"):
        _ = Case((*quiet().readings, *lot().readings)).key


def missed(prices="13 13.5 12.5 12.9", **kw):
    """Two sources of a session the lake holds as an inferred halt; it closed at 12.9."""
    return Case(
        (
            reading("baostock", SZ, 101, 1313, prices, trading=True, risk_warning=False, **kw),
            reading("exchange_dayk", SZ, 101, 1313, prices),
        )
    )


TARGETS = ("daily_bars", "adj_factors", "trading_status")


def test_a_missed_session_gets_its_bar_factor_and_status_together(lake):
    before = {name: rows(lake, name) for name in TARGETS}
    report = decide_cells(lake, [missed(pre_close=D("13.0"))], limit=10, apply=True)
    assert report["by_dataset"] == dict.fromkeys(TARGETS, 1)
    after = {name: rows(lake, name) for name in TARGETS}
    assert after["daily_bars"].pop((SZ, DAY)) == bar(SZ, 101, 1313.0) | {
        "close": 12.9,
        "pre_close": 13.0,
        "source": "exchange",
        "fetched_at": LATER,
    }
    assert after["adj_factors"].pop((SZ, DAY)) == factor(SZ, 1.25, DAY)
    status_row = after["trading_status"].pop((SZ, DAY))
    assert (status_row["status"], status_row["source"]) == ("normal", "baostock")
    del before["trading_status"][SZ, DAY]
    assert after == before
    # Now it is an ordinary stored bar.
    again = decide_cells(lake, [missed(pre_close=D("13.0"))], limit=10, apply=True)
    assert (again["rows"], again["decisions"]) == (0, 0)


def test_undoing_a_missed_session_takes_all_three_rows_back(lake):
    before = {name: rows(lake, name) for name in TARGETS}
    decide_cells(lake, [missed()], limit=10, apply=True)
    assert undo_decisions(lake, rule="missing_print", rule_version=1, apply=True)["rows"] == 3
    assert {name: rows(lake, name) for name in TARGETS} == before


def test_an_undo_never_parts_a_bar_from_its_factor(lake):
    decide_cells(lake, [missed()], limit=10, apply=True)
    # Another rule corrects the bar afterwards.
    fuller = Case(tuple(replace(o, volume=D(102), amount=D(1326)) for o in missed().readings))
    assert decide_cells(lake, [fuller], limit=10, apply=True)["rows"] == 1
    held = undo_decisions(lake, rule="missing_print", rule_version=1, apply=True)
    assert (held["applied"], held["moved"]) == (False, [("daily_bars", SZ, DAY)])
    assert rows(lake, "adj_factors")[SZ, DAY]["factor"] == 1.25
    # With that correction undone, the first one can be too.
    assert undo_decisions(lake, rule="print", rule_version=1, apply=True)["rows"] == 1
    assert undo_decisions(lake, rule="missing_print", rule_version=1, apply=True)["rows"] == 3
    assert (SZ, DAY) not in rows(lake, "daily_bars")


@pytest.mark.parametrize(
    ("change", "case", "reason"),
    [
        (lambda c: act(c, SZ, DAY), missed(), "a corporate action in the gap"),
        (lambda c: act(c, SZ, NEXT), missed(), "a corporate action in the gap"),
        (
            lambda c: publish_rows(
                c,
                "adj_factors",
                frame_from_rows([factor(SZ, 1.25, BEFORE), factor(SZ, 1.5, NEXT)], "adj_factors"),
            ),
            missed(),
            "the factor changes across the gap",
        ),
        (
            lambda c: None,
            missed("13 13.5 12.5 13"),  # the next day's row opened from 12.9
            "the next session's previous close is not this close",
        ),
    ],
)
def test_a_missed_session_without_a_certain_factor_is_left_out(lake, change, case, reason):
    change(lake)
    before = {name: rows(lake, name) for name in TARGETS}
    report = decide_cells(lake, [case], limit=10, apply=True)
    assert report["disputed"] == {f"no stored bar, and its factor: {reason}": 1}
    assert {name: rows(lake, name) for name in TARGETS} == before


def test_an_action_before_the_gap_or_after_it_does_not_matter(lake):
    act(lake, SZ, BEFORE)
    assert decide_cells(lake, [missed()], limit=10)["rows"] == 3


@pytest.mark.parametrize(
    ("stated", "acted", "kept"),
    [("13.0", False, 13.0), ("12.8", False, 12.9), ("13.0", True, 12.9)],
)
def test_a_previous_close_needs_the_last_close_behind_it(lake, stated, acted, kept):
    """The stored 12.9 is wrong: the session before closed at 13."""
    publish_rows(
        lake,
        "daily_bars",
        pl.concat(
            [
                scan_dataset(lake, "daily_bars").collect(),
                frame_from_rows([bar(SZ, 700, 9100.0)], "daily_bars"),
            ],
            how="diagonal_relaxed",
        ),
    )
    if acted:
        act(lake, SZ, DAY)
    case = Case(
        (
            reading("baostock", SZ, 700, 9100, trading=True, pre_close=D(stated)),
            reading("exchange_dayk", SZ, 700, 9100),
        )
    )
    decide_cells(lake, [case], limit=10, apply=True)
    assert rows(lake, "daily_bars")[SZ, DAY]["pre_close"] == kept
    found = latest_decisions(lake).filter(pl.col("dataset") == "daily_bars").row(0, named=True)
    assert (found["reason"] is None) == (kept == 13.0)
    assert Case.from_json(SZ, DAY, found["evidence"]) == case


def test_an_issuer_states_its_own_halt(lake):
    notice = Observation("issuer", SZ, DAY, trading=False, ref="notice.pdf", fetched_at=LATER)
    # A vendor's "open" beside a zero does not outweigh it; a trade does.
    idle = reading("baostock", SZ, 0, 0, "13 13 13 13", trading=True)
    decide_cells(lake, [Case((idle, notice))], limit=10, apply=True)
    found = rows(lake, "trading_status")[SZ, DAY]
    assert (found["is_trading"], found["source"]) == (False, "cninfo")
    case = Case((notice, *missed().readings))
    assert decide_cells(lake, [case], limit=10)["disputed"] == {"a trade against no trade": 1}
