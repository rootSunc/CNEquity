"""Shared column names (`equitylake_core.concepts`)."""

from __future__ import annotations

from equitylake_core.concepts import CONCEPTS, SYNONYMS, check
from equitylake_core.spec import DatasetSpec


def _spec(**columns):
    return DatasetSpec(name="bars", columns=columns, key=tuple(columns)[:1])


def test_a_synonym_and_a_different_type_are_reported():
    spec = _spec(date="DATE", symbol="VARCHAR", volume="DOUBLE")
    assert check([spec]) == [
        "bars.date: call it trade_date",
        "bars.volume: DOUBLE, the shared type is BIGINT",
    ]


def test_an_allowed_departure_is_left_alone():
    spec = _spec(trade_date="DATE", volume="DOUBLE")
    assert check([spec], {"bars.volume": "public before the list"}) == []


def test_no_synonym_is_itself_a_concept():
    assert not set(SYNONYMS) & set(CONCEPTS)
    assert set(SYNONYMS.values()) <= set(CONCEPTS)
