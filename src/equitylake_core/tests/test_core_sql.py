"""Point-in-time SQL macros are generated from ``available`` and ``fact``."""

from __future__ import annotations

from datetime import timezone
from zoneinfo import ZoneInfo

from equitylake_core.spec import DatasetSpec, Lookup, Registry
from equitylake_core.sql import (
    AdjustmentSql,
    CapUniverse,
    LiquidUniverse,
    TypeUniverse,
    UniverseSql,
    adjustment_macros,
    as_of_macros,
    members_macros,
)

FILINGS = DatasetSpec(
    name="filings",
    columns={"cik": "VARCHAR", "accession": "VARCHAR", "accepted_at": "TIMESTAMPTZ"},
    key=("cik", "accession"),
    available="accepted_at",
)
FACTS = DatasetSpec(
    name="financial_facts",
    columns={"cik": "VARCHAR", "accession": "VARCHAR", "value": "DOUBLE"},
    key=("cik", "accession"),
    available=Lookup("filings", ("cik", "accession"), "accepted_at"),
)
FIGURES = DatasetSpec(
    name="fundamentals",
    columns={
        "cik": "VARCHAR",
        "item": "VARCHAR",
        "period": "VARCHAR",
        "accession": "VARCHAR",
        "filed": "DATE",
    },
    key=("cik", "item", "period", "accession"),
    available=Lookup("filings", ("cik", "accession"), "accepted_at"),
    fact=("cik", "item", "period"),
)
BARS = DatasetSpec(
    name="daily_bars",
    columns={"trade_date": "DATE", "symbol": "VARCHAR", "close": "DOUBLE"},
    key=("trade_date", "symbol"),
)


def test_macros_are_named_after_datasets_that_declare_availability():
    registry = Registry([FILINGS, FACTS, FIGURES, BARS], zone=ZoneInfo("America/New_York"))
    statements = as_of_macros(registry)
    names = [statement.split("MACRO ", 1)[1].split("(", 1)[0] for statement in statements]
    assert names == ["filings_as_of", "financial_facts_as_of", "fundamentals_as_of"]
    facts = next(statement for statement in statements if "financial_facts_as_of" in statement)
    assert 'JOIN "filings"' in facts
    assert "America/New_York" in facts
    figures = next(statement for statement in statements if "fundamentals_as_of" in statement)
    assert "PARTITION BY" in figures and '"item"' in figures


def test_adjustment_macros_name_each_mode_and_keep_the_identity_filter():
    statements = adjustment_macros(
        AdjustmentSql(
            prices=("open", "close"),
            identity_where="s.line IS NULL OR s.line <> 'when_issued'",
        )
    )
    names = [statement.split("MACRO ", 1)[1].split("(", 1)[0] for statement in statements]
    assert names == [
        "daily_bars_hfq",
        "daily_bars_qfq",
        "daily_bars_total_return",
        "daily_bars_split_only",
    ]
    qfq = next(statement for statement in statements if "daily_bars_qfq" in statement)
    assert "when_issued" in qfq
    assert "adj_close" in qfq and "adj_volume" in qfq
    assert "arg_max(factor, trade_date)" in qfq


def test_members_macros_name_each_pool_and_the_dispatcher():
    statements = members_macros(
        UniverseSql(
            pools=(
                TypeUniverse("listed_common", ("CS",)),
                LiquidUniverse("liquid", 21, 1000),
                CapUniverse("market_cap", 1000, 400),
            ),
            identity_where="h.line IS NULL OR h.line <> 'when_issued'",
        )
    )
    names = [statement.split("MACRO ", 1)[1].split("(", 1)[0] for statement in statements]
    assert names == [
        "listed_common_members",
        "liquid_members",
        "market_cap_members",
        "members",
    ]
    listed = statements[0]
    assert "when_issued" in listed and "'CS'" in listed
    assert "sum(d.dollar)" in statements[1]
    assert "ASOF JOIN" in statements[2]


def test_a_utc_registry_writes_utc_into_the_cutoff():
    registry = Registry([FILINGS], zone=timezone.utc)
    (statement,) = as_of_macros(registry)
    assert "UTC" in statement
