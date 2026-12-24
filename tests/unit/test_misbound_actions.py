"""An event from another security's XD/XR answer goes; anything less certain stays."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import polars as pl
import pytest
from tests.catalog_seed import publish_rows
from tests.tdx_fakes import dividend, xdxr_body

from cnequity.config import Config
from cnequity.datasets.corporate_actions import xdxr
from cnequity.query import load
from cnequity.sources import tdx
from cnequity.storage.raw_archive import RawPayloadArchive
from cnequity.storage.repairs import routine
from cnequity.storage.repairs.misbound_actions import repair_misbound_actions
from equitylake_core.raw_pack import pack_day

ASKED, NEIGHBOUR = "600519.SH", "600520.SH"
SWEEP = datetime(2026, 1, 9, 9, tzinfo=timezone.utc)
EX = date(2026, 1, 7)
WRONG = dividend(2026, 1, 7, 5.0)
OWN = dividend(2025, 6, 6, 20.0)


def _answer(cfg, when, named, events, asked=ASKED):
    RawPayloadArchive(cfg.meta_root).archive(
        "corporate_actions",
        tdx.frame(xdxr_body(1, named[:6], events)),
        source=tdx.SOURCE,
        request_params=dict(xdxr.request_for(asked).params),
        captured_at=when,
        run_id=f"run-{when:%Y%m%d%H%M%S}",
        payload_format="bytes",
    )


def _action(ex_date, cash, **more):
    row = {
        "symbol": ASKED,
        "ex_date": ex_date,
        "action_type": "cash_dividend",
        "cash_dividend": cash,
        "bonus_ratio": 0.0,
        "transfer_ratio": 0.0,
        "allotment_ratio": None,
        "allotment_price": None,
        "source": tdx.SOURCE,
        "data_version": "v1",
        "fetched_at": SWEEP + timedelta(minutes=5),
        "payment_date": None,
        "payment_source": None,
        "split_factor": None,
    }
    return row | more


def _publish_actions(cfg, *rows):
    schema = {
        "allotment_ratio": pl.Float64,
        "allotment_price": pl.Float64,
        "payment_date": pl.Date,
        "payment_source": pl.Utf8,
        "split_factor": pl.Float64,
    }
    publish_rows(cfg, "corporate_actions", pl.DataFrame(rows, schema_overrides=schema))


def _publish_factors(cfg, steps):
    publish_rows(
        cfg,
        "adj_factors",
        pl.DataFrame(
            [
                {
                    "symbol": ASKED,
                    "trade_date": day,
                    "adjust_type": "hfq",
                    "factor": factor,
                    "source": "sina",
                    "data_version": "v1",
                    "fetched_at": SWEEP,
                }
                for day, factor in steps
            ]
        ),
    )


FLAT = [(date(2026, 1, 6), 2.0), (EX, 2.0), (date(2026, 1, 8), 2.0)]


@pytest.fixture
def lake(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")
    _answer(cfg, SWEEP, NEIGHBOUR, [WRONG])
    for weeks in (1, 2):
        _answer(cfg, SWEEP + timedelta(weeks=weeks), ASKED, [OWN])
    _publish_actions(cfg, _action(EX, 0.5), _action(date(2025, 6, 6), 2.0))
    _publish_factors(cfg, FLAT)
    return cfg


def _dates(cfg):
    return load("corporate_actions", config=cfg)["ex_date"].sort().to_list()


def _reasons(cfg):
    report = repair_misbound_actions(cfg, apply=True)
    assert not report["applied"] and not report["rows"]
    return [entry["reason"] for entry in report["held"]]


def test_maintenance_removes_the_neighbours_event_and_keeps_a_copy(lake):
    preview = repair_misbound_actions(lake)
    assert (preview["rows"], preview["applied"]) == (1, False)
    assert preview["removed"][0]["named"] == NEIGHBOUR
    assert len(_dates(lake)) == 2

    outcomes = {o["repair"]: o for o in routine.run_routine_repairs(lake, date(2026, 2, 1))}
    assert outcomes["misbound_actions"]["applied"] and outcomes["misbound_actions"]["removed"]
    assert outcomes["misbound_actions"]["rows"] == 1
    assert _dates(lake) == [date(2025, 6, 6)]
    (kept,) = (lake.meta_root / "repairs" / "removed" / "corporate_actions").glob("*.parquet")
    assert pl.read_parquet(kept)["ex_date"].to_list() == [EX]

    assert repair_misbound_actions(lake, apply=True)["rows"] == 0


def test_packed_days_are_read_too(lake):
    root = lake.meta_root / "raw" / "corporate_actions" / f"source={tdx.SOURCE}"
    for folder in root.iterdir():
        pack_day(folder)
    assert repair_misbound_actions(lake)["rows"] == 1


def test_a_step_in_the_factor_keeps_the_row(lake):
    _publish_factors(lake, [(date(2026, 1, 6), 2.0), (EX, 2.1), (date(2026, 1, 8), 2.1)])
    assert _reasons(lake) == ["factor_steps"]
    assert len(_dates(lake)) == 2


def test_one_later_day_is_not_enough(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")
    _answer(cfg, SWEEP, NEIGHBOUR, [WRONG])
    # Twice on one day is one day's word.
    for hour in (0, 1):
        _answer(cfg, SWEEP + timedelta(weeks=1, hours=hour), ASKED, [])
    _publish_actions(cfg, _action(EX, 0.5))
    _publish_factors(cfg, FLAT)
    assert _reasons(cfg) == ["awaiting_confirmation"]


@pytest.mark.parametrize("cash,reasons", [(5.0, []), (6.0, ["own_event_differs"])])
def test_an_event_the_security_shares_is_its_own(lake, cash, reasons):
    _answer(lake, SWEEP + timedelta(weeks=3), ASKED, [dividend(2026, 1, 7, cash)])
    assert _reasons(lake) == reasons


@pytest.mark.parametrize(
    "change",
    [
        {"source": "baostock"},  # another vendor's word
        {"fetched_at": SWEEP - timedelta(days=30)},  # written before the slip
        {"fetched_at": SWEEP + timedelta(weeks=1, hours=1)},  # written from a right answer
    ],
)
def test_a_row_the_wrong_answer_did_not_write_is_not_suspect(tmp_path, change):
    cfg = Config(data_root=tmp_path / "lake")
    _answer(cfg, SWEEP, NEIGHBOUR, [WRONG])
    for weeks in (1, 2):
        _answer(cfg, SWEEP + timedelta(weeks=weeks), ASKED, [])
    _publish_actions(cfg, _action(EX, 0.5, **change))
    _publish_factors(cfg, FLAT)
    assert _reasons(cfg) == []


def test_a_lake_without_an_archive_is_left_alone(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")
    _publish_actions(cfg, _action(EX, 0.5))
    assert repair_misbound_actions(cfg, apply=True)["rows"] == 0
