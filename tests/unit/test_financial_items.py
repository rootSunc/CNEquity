"""The financial statement item dictionary and schema v2 of financial_statement_items."""

from __future__ import annotations

import re
from collections import Counter
from datetime import date, datetime, timezone

import polars as pl
import pytest

from cnequity.datasets.financial_statement_items.cninfo_originals import _SECTIONS
from cnequity.datasets.financial_statement_items.eastmoney_legacy import _REPORTS
from cnequity.datasets.financial_statement_items.tdx_fin import FIELD_MAP
from cnequity.datasets.financial_statement_items.ths_official import _ENDPOINTS
from cnequity.domain import financial_items as fi
from cnequity.domain.canonical import evidence_rank_sql, evidence_rule
from cnequity.domain.pit import classify_pit_rows, revision_id_for_row
from cnequity.domain.schemas import SchemaValidationError, validate_dataframe

DATASET = "financial_statement_items"


def test_every_item_is_well_formed():
    assert len(fi.ITEMS) == len(fi.BY_KEY)
    for item in fi.ITEMS:
        assert item.statement_type in fi.STATEMENT_TYPES
        assert re.fullmatch(r"[a-z][a-z0-9_]*", item.item_code), item.item_code
        assert item.unit in fi.UNITS
        assert item.name_zh
        assert item.f10 or item.lico, item.key
        if item.statement_type == "indicator":
            assert item.lico and not item.f10
    assert fi.BY_KEY["balance", "total_assets"].kind == "instant"
    assert fi.BY_KEY["income", "revenue"].kind == "duration"


def test_a_field_is_one_item_per_family():
    for family in fi.FAMILIES:
        for statement_type in fi.F10_REPORTS:
            fields = [
                item.f10[family]
                for item in fi.ITEMS
                if item.statement_type == statement_type and family in item.f10
            ]
            repeated = [field for field, n in Counter(fields).items() if n > 1]
            assert not repeated, (family, statement_type, repeated)
            assert len(fi.f10_fields(family, statement_type)) == len(fields)


def test_the_thirty_legacy_items_keep_their_meaning():
    assert len(fi.LEGACY_KEYS) == 30
    assert fi.LEGACY_KEYS <= set(fi.BY_KEY)
    # Measured market-wide on FY2025: the field each family's row holds today.
    pinned = {
        ("income", "revenue"): {"G": "TOTAL_OPERATE_INCOME", "B": "OPERATE_INCOME"},
        ("income", "manage_expense"): {"G": "MANAGE_EXPENSE", "B": "BUSINESS_MANAGE_EXPENSE"},
        ("balance", "monetary_funds"): {"G": "MONETARYFUNDS", "B": "CASH_DEPOSIT_PBC"},
        ("balance", "accounts_receivable"): {"G": "ACCOUNTS_RECE", "S": "RECEIVABLES"},
        ("cashflow", "end_cash"): {"G": "END_CCE", "B": "END_CCE"},
    }
    for key, fields in pinned.items():
        for family, field in fields.items():
            assert fi.BY_KEY[key].f10[family] == field, (key, family)
    assert fi.f10_fields("G", "income")["OPERATE_INCOME"] == "operate_income"
    assert fi.f10_fields("B", "income")["OPERATE_INCOME"] == "revenue"
    assert fi.f10_fields("G", "cashflow")["END_CASH"] == "end_cash_excl_equivalents"


def test_eastmoney_typos_are_not_item_codes():
    codes = {item.item_code for item in fi.ITEMS}
    assert "unassign_profit" in codes and "unassign_rpofit" not in codes
    assert not any("paybale" in code for code in codes)


def test_every_writer_emits_dictionary_items():
    keys = {key for report in _REPORTS for key in report.items}
    keys |= {(statement_type, code) for code, (statement_type, _field) in FIELD_MAP.items()}
    keys |= {(statement_type, code) for statement_type, _path, m in _ENDPOINTS for code in m}
    keys |= {(st, code) for st, (_c, _p, labels) in _SECTIONS.items() for code in labels.values()}
    assert keys - set(fi.BY_KEY) == set()


def test_f10_report_names():
    assert fi.f10_report("B", "cashflow") == "RPT_F10_FINANCE_BCASHFLOW"
    with pytest.raises(ValueError):
        fi.f10_report("X", "income")


def _rows(**extra) -> pl.DataFrame:
    base = {
        "symbol": ["600519.SH"],
        "report_period": ["2025Q4"],
        "statement_type": ["income"],
        "item_code": ["revenue"],
        "item_value": [1.0],
        "announce_date": [date(2026, 3, 28)],
        "source": ["eastmoney"],
        "data_version": ["v1"],
        "fetched_at": [datetime(2026, 3, 29, tzinfo=timezone.utc)],
    }
    base.update(extra)
    return pl.DataFrame(base)


def test_a_writer_without_the_v2_columns_reads_them_as_null():
    out = validate_dataframe(_rows(), DATASET)
    assert out.select("consolidation", "vintage_kind", "evidence").row(0) == (None, None, None)
    assert out.schema["evidence"] == pl.Int8


@pytest.mark.parametrize(
    "extra",
    [
        {"evidence": [4]},
        {"vintage_kind": ["guess"]},
        {"consolidation": ["group"]},
    ],
)
def test_validation_refuses_what_the_contract_does_not_define(extra):
    with pytest.raises(SchemaValidationError):
        validate_dataframe(_rows(**extra), DATASET)


def test_validation_accepts_a_full_v2_row():
    out = validate_dataframe(
        _rows(consolidation=["consolidated"], vintage_kind=["original"], evidence=[2]), DATASET
    )
    assert out.get_column("evidence").to_list() == [2]


def _evidence_frame() -> pl.DataFrame:
    announced = date(2024, 4, 20)
    at_the_time = datetime(2024, 4, 21, 1, tzinfo=timezone.utc)
    years_later = datetime(2026, 9, 12, 1, tzinfo=timezone.utc)
    return pl.DataFrame(
        {
            "source": [
                "cninfo_original",
                "eastmoney",
                "ths_official",
                "eastmoney_backfill",
                "eastmoney",
                None,
                "eastmoney",
            ],
            "announce_date": [announced] * 7,
            "fetched_at": [years_later, at_the_time, years_later, at_the_time] + [at_the_time] * 3,
            "data_version": ["v1"] * 6 + ["v2"],
            "evidence": pl.Series([None, None, None, None, 1, 3, None], dtype=pl.Int8),
        }
    ).with_columns(pl.col("fetched_at").dt.cast_time_unit("us"))


def test_evidence_follows_observation_time_and_both_forms_agree():
    """The original filing, then a copy seen at the time, then a later capture, whatever its name."""
    import duckdb

    rule = evidence_rule(DATASET)
    frame = _evidence_frame()
    polars_values = frame.select(rule.polars(frame.schema).alias("e"))["e"].to_list()
    # A copy in the current data shape outranks every older-shape copy.
    assert polars_values == [13, 12, 11, 12, 11, 13, 22]
    sql = evidence_rank_sql(DATASET, frame.columns)
    sql_values = [r[0] for r in duckdb.sql(f"SELECT {sql} FROM frame").fetchall()]
    assert sql_values == polars_values
    # Without the column (files written before v2) stated evidence plays no part.
    old = frame.drop("evidence")
    assert old.select(rule.polars(old.schema).alias("e"))["e"].to_list() == [
        13,
        12,
        11,
        12,
        12,
        12,
        22,
    ]


def test_a_copy_without_timing_counts_as_a_later_capture():
    rule = evidence_rule(DATASET)
    frame = pl.DataFrame({"source": ["cninfo_original", "eastmoney"]})
    assert frame.select(rule.polars(frame.schema).alias("e"))["e"].to_list() == [3, 1]


def test_strict_pit_follows_stated_evidence():
    frame = pl.concat(
        [
            # A daily-looking source stating vendor-backfill evidence is inexact.
            _rows(evidence=pl.Series([1], dtype=pl.Int8)),
            # A backfill-looking source stating observed evidence is exact.
            _rows(item_code=["net_profit"], source=["eastmoney_backfill"], evidence=[2]).cast(
                {"evidence": pl.Int8}
            ),
            # No stated evidence: the source decides, as before v2.
            _rows(item_code=["operating_profit"], source=["eastmoney_backfill"]).with_columns(
                pl.lit(None, dtype=pl.Int8).alias("evidence")
            ),
        ]
    )
    strict = classify_pit_rows(frame, DATASET, as_of=date(2026, 4, 1), pit_mode="strict")
    assert strict.get_column("item_code").to_list() == ["net_profit"]


def test_null_v2_columns_keep_an_old_rows_revision():
    row = _rows().row(0, named=True)
    with_nulls = {**row, "consolidation": None, "vintage_kind": None, "evidence": None}
    assert revision_id_for_row(with_nulls) == revision_id_for_row(row)
    assert revision_id_for_row({**row, "evidence": 2}) != revision_id_for_row(row)
