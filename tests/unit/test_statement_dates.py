"""Old statements are dated by their own report, not by the next year's republication.

The figures and dates are the vendor's: 600519.SH's FY2008 annual report came
out on 2009-03-25, and EastMoney dates its revenue 2010-04-02, the day of the
FY2009 report.
"""

from __future__ import annotations

from datetime import date, datetime, timezone

import polars as pl
import pytest
from click.testing import CliRunner
from tests.catalog_seed import publish_rows

from cnequity.cli.main import cli
from cnequity.config import Config
from cnequity.config.bootstrap import path_for_toml
from cnequity.datasets.financial_statement_items import f10
from cnequity.domain.financial_statements import filing_dates, redate_to_filing
from cnequity.domain.pit import normalize_pit_storage_columns
from cnequity.domain.schemas import DATASET_SCHEMAS
from cnequity.query import load
from cnequity.storage.repairs import statement_dates
from cnequity.storage.repairs.statement_dates import known_filings, repair_statement_dates

FSI = "financial_statement_items"
CAPTURED = datetime(2026, 7, 26, 23, tzinfo=timezone.utc)
FILED, REPUBLISHED = date(2009, 3, 25), date(2010, 4, 2)


def _item(
    item="revenue",
    announced=REPUBLISHED,
    *,
    symbol="600519.SH",
    period="2008Q4",
    statement="income",
    value=8.2417e9,
    source="eastmoney",
    kind=None,
    evidence=None,
    fetched=CAPTURED,
):
    return {
        "symbol": symbol,
        "report_period": period,
        "statement_type": statement,
        "item_code": item,
        "item_value": value,
        "announce_date": announced,
        "source": source,
        "data_version": "v2" if kind else "v1",
        "fetched_at": fetched,
        "consolidation": "consolidated" if kind else None,
        "vintage_kind": kind,
        "evidence": evidence,
    }


def _f10(item, announced, **fields):
    return _item(
        item, announced, source="eastmoney_f10", kind="reconstructed", evidence=1, **fields
    )


def _rows(*items) -> pl.DataFrame:
    frame = pl.DataFrame(list(items), schema=DATASET_SCHEMAS[FSI], orient="row")
    return normalize_pit_storage_columns(frame, FSI)


def _filings(*rows) -> pl.DataFrame:
    return pl.DataFrame(
        list(rows),
        schema={"symbol": pl.String, "report_period": pl.String, "filing_date": pl.Date},
        orient="row",
    )


def _dates(frame):
    return dict(frame.select("item_code", "announce_date").rows())


def test_the_schedule_dates_a_report_and_a_statement_within_the_deadline_stands_in():
    schedule = pl.DataFrame(
        {
            "symbol": ["600519.SH", "600519.SH"],
            "report_period": ["2008Q4", "2009Q4"],
            "actual_date": [FILED, None],
        },
        schema_overrides={"actual_date": pl.Date},
    )
    statements = pl.DataFrame(
        [
            ("600519.SH", "2008Q4", date(2009, 3, 20)),  # the schedule wins
            ("600519.SH", "2003Q4", date(2004, 3, 26)),
            ("600519.SH", "2003Q4", date(2005, 4, 23)),
            ("600519.SH", "2002Q3", date(2003, 10, 30)),  # past October 31: a republication
            ("600519.SH", "2001Q4", date(1997, 1, 1)),  # before the period ended
        ],
        schema=["symbol", "report_period", "notice_date"],
        orient="row",
    )
    assert sorted(filing_dates(schedule, statements, None).rows()) == [
        ("600519.SH", "2003Q4", date(2004, 3, 26)),
        ("600519.SH", "2008Q4", FILED),
    ]


def test_no_filing_date_precedes_listing():
    statements = pl.DataFrame(
        {
            "symbol": ["601825.SH"],
            "report_period": ["2010Q4"],
            "notice_date": [date(2011, 4, 1)],
        }
    )
    listed = pl.DataFrame({"symbol": ["601825.SH"], "list_date": [date(2021, 8, 19)]})
    assert filing_dates(None, statements, listed)["filing_date"].to_list() == [date(2021, 8, 19)]


def test_a_republished_figure_moves_and_keeps_its_value_source_and_observation():
    before = _rows(_item())
    after = redate_to_filing(before, _filings(("600519.SH", "2008Q4", FILED)))
    row, old = after.row(0, named=True), before.row(0, named=True)
    assert row["announce_date"] == FILED
    assert (row["vintage_kind"], row["evidence"]) == ("reconstructed", 1)
    for column in ("item_value", "source", "data_version", "fetched_at", "observed_at"):
        assert row[column] == old[column]
    assert row["revision_id"] != old["revision_id"]
    # A second pass has nothing to move.
    assert redate_to_filing(after, _filings(("600519.SH", "2008Q4", FILED))) is after


def test_restatements_observations_and_flash_figures_stay():
    filings = _filings(("600519.SH", "2008Q4", FILED))
    observed = datetime(2010, 4, 3, tzinfo=timezone.utc)
    frame = _rows(
        # A flash figure before the report, and its restatement a year on.
        _item("net_profit", date(2009, 1, 20), value=3.79e9),
        _item("net_profit", REPUBLISHED, value=3.80e9),
        # The issuer's own filing and a figure seen when it was announced.
        _item("total_assets", REPUBLISHED, statement="balance", source="cninfo_original"),
        _item("inventory", REPUBLISHED, statement="balance", fetched=observed),
        # A figure the daily run saw change.
        _f10("goodwill", REPUBLISHED, statement="balance")
        | {"vintage_kind": "observed_change", "evidence": 2},
        # The annual report's cash flow: moved to the report, never to the flash.
        _item("capex", REPUBLISHED, statement="cashflow"),
    )
    after = redate_to_filing(frame, filings)
    moved = after.join(frame, on=["item_code", "announce_date"], how="anti")
    assert _dates(moved) == {"capex": FILED}
    assert after.height == frame.height


def test_discover_dates_a_republished_statement_by_its_report():
    facts = pl.DataFrame(
        [
            ("600519.SH", "2008Q4", "income", "revenue", 8.2417e9, REPUBLISHED, date(2026, 11, 20)),
            ("600519.SH", "2026Q3", "income", "revenue", 1.0, date(2026, 11, 20), None),
        ],
        schema=f10.FACT_SCHEMA,
        orient="row",
    )
    filings = _filings(("600519.SH", "2008Q4", FILED), ("600519.SH", "2026Q3", date(2026, 10, 25)))
    out = f10.discover(
        facts,
        pl.DataFrame(),
        observed_on=date(2026, 11, 26),
        fresh_from=date(2026, 10, 28),
        filings=filings,
    )
    got = {r["report_period"]: (r["announce_date"], r["vintage_kind"]) for r in out.to_dicts()}
    assert got["2008Q4"] == (FILED, "reconstructed")
    # Seen as it was announced: the date is ours, not the vendor's claim.
    assert got["2026Q3"] == (date(2026, 11, 20), "original")


@pytest.fixture
def lake(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")
    publish_rows(
        cfg,
        "instruments",
        pl.DataFrame(
            {
                "symbol": ["600519.SH"],
                "asset_type": ["stock"],
                "list_date": [date(2001, 8, 27)],
                "delist_date": [None],
            },
            schema_overrides={"delist_date": pl.Date},
        ),
    )
    publish_rows(
        cfg,
        "earnings_disclosure_schedule",
        pl.DataFrame(
            {
                "symbol": ["600519.SH"],
                "report_period": ["2008Q4"],
                "scheduled_date": [FILED],
                "first_scheduled_date": [FILED],
                "actual_date": [FILED],
                "source": ["eastmoney"],
                "data_version": ["v1"],
                "fetched_at": [CAPTURED],
            }
        ),
    )
    publish_rows(
        cfg,
        FSI,
        _rows(
            _item("revenue"),
            _item("net_profit", value=3.7995e9),
            _f10("operate_income", REPUBLISHED),
            # Before the schedule starts: the balance sheet is dated right and
            # says when the income statement of the same report appeared.
            _f10("total_assets", date(2004, 7, 28), period="2004Q2", statement="balance"),
            _item("revenue", date(2005, 8, 17), period="2004Q2", value=1.4e9),
            # Nothing dates this one.
            _item("revenue", date(2006, 4, 22), period="2005Q1", value=1.0e9),
        ),
    )
    return cfg


def _stored(cfg):
    return load(FSI, config=cfg, as_of=date(2026, 12, 1), pit_mode="best_effort").select(
        "report_period", "item_code", "announce_date"
    )


def test_the_repair_previews_applies_once_and_keeps_every_row(lake):
    before = _stored(lake)
    plan = repair_statement_dates(lake)
    assert plan["applied"] is False and plan["rows"] == 4
    assert [(p["report_period"], p["facts"]) for p in plan["periods"]] == [
        ("2004Q2", 1),
        ("2008Q4", 3),
    ]
    assert _stored(lake).equals(before)

    done = repair_statement_dates(lake, apply=True)
    assert done["applied"] and done["removed_rows"] == 4
    after = {(p, item): day for p, item, day in _stored(lake).rows()}
    assert after == {
        ("2004Q2", "revenue"): date(2004, 7, 28),
        ("2004Q2", "total_assets"): date(2004, 7, 28),
        ("2005Q1", "revenue"): date(2006, 4, 22),
        ("2008Q4", "net_profit"): FILED,
        ("2008Q4", "operate_income"): FILED,
        ("2008Q4", "revenue"): FILED,
    }
    # FY2008 is visible in the year it was published, before FY2009 was.
    known = load(FSI, config=lake, as_of=date(2009, 6, 30), pit_mode="best_effort")
    assert "2008Q4" in known["report_period"].to_list()

    again = repair_statement_dates(lake, apply=True)
    assert again == {"applied": False, "rows": 0, "periods": []}


def test_a_blocked_publication_leaves_the_rows_as_they_were(lake, monkeypatch):
    from cnequity.quality import publication

    before = _stored(lake)

    def refuse(*args, **kwargs):
        raise RuntimeError("gate")

    monkeypatch.setattr(publication, "check_repair_publication", refuse)
    with pytest.raises(RuntimeError, match="gate"):
        repair_statement_dates(lake, apply=True)
    assert _stored(lake).equals(before)


def test_fetched_facts_date_each_other_before_the_lake_holds_any(tmp_path):
    cfg = Config(data_root=tmp_path / "empty")
    facts = pl.DataFrame(
        {
            "symbol": ["600519.SH"] * 2,
            "report_period": ["2003Q4"] * 2,
            "notice_date": [date(2004, 3, 26), date(2005, 4, 23)],
        }
    )
    assert known_filings(cfg, periods=["2003Q4"], facts=facts).rows() == [
        ("600519.SH", "2003Q4", date(2004, 3, 26))
    ]


def test_the_command_only_previews_without_apply(lake, tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(
        statement_dates,
        "repair_statement_dates",
        lambda config, *, apply: calls.append(apply) or {"applied": apply},
    )
    path = tmp_path / "cnequity.toml"
    path.write_text(f'[data]\nroot = "{path_for_toml(lake.data_root)}"\n')
    for args in ([], ["--apply"]):
        result = CliRunner().invoke(
            cli, ["repair", "statement-dates", "--config", str(path), *args]
        )
        assert result.exit_code == 0, result.output
    assert calls == [False, True]
