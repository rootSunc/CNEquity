"""What a market's source rules and default scope do to a lake's reads, and what they must not."""

from __future__ import annotations

from dataclasses import replace
from datetime import date, timezone

import polars as pl
import pytest

from equitylake_core.lake import Lake
from equitylake_core.market import Arbitration
from equitylake_core.spec import DatasetSpec, Registry

QUOTES = DatasetSpec(
    name="quotes",
    columns={"code": "VARCHAR", "day": "DATE", "source": "VARCHAR", "value": "DOUBLE"},
    key=("code", "day", "source"),
    time="day",
    partition="year",
)
NOTICES = DatasetSpec(
    name="notices",
    columns={
        "code": "VARCHAR",
        "announced": "DATE",
        "source": "VARCHAR",
        "value": "DOUBLE",
        "usable_from": "DATE",
    },
    key=("code", "announced", "source"),
    time="announced",
    partition="year",
    available="announced",
    fact=("code",),
)
#: ``usable_from`` is stored by an older declaration and read only by the rule.
DECLARED = replace(
    NOTICES, columns={k: v for k, v in NOTICES.columns.items() if k != "usable_from"}
)
D1, D2, D3 = date(2024, 1, 2), date(2024, 1, 3), date(2024, 3, 1)


def _prefer_good(rows, by):
    good = pl.col("source") == "good"
    return rows.filter(good | ~good.any().over(by))


def _settle_notices(rows, as_of, versions):
    if as_of is not None:
        rows = rows.filter(pl.col("usable_from").is_null() | (pl.col("usable_from") <= as_of))
    return _prefer_good(rows, ["code", "announced"])


class Rules:
    def arbitration(self, dataset):
        if dataset == "quotes":
            return Arbitration(
                ("code", "day"), lambda rows, as_of, versions: _prefer_good(rows, ["code", "day"])
            )
        if dataset == "notices":
            return Arbitration(("code",), _settle_notices, {"usable_from": "DATE"})
        return None


class Scope:
    def default(self, dataset):
        if dataset != "quotes":
            return None

        def keep(rows, read):
            hidden = read("notices", missing_ok=True).filter(pl.col("value") < 0)["code"]
            return rows.filter(~pl.col("code").is_in(hidden.to_list()))

        return keep


@pytest.fixture
def lake(tmp_path):
    made = Lake.init(tmp_path / "lake", Registry([QUOTES, NOTICES], zone=timezone.utc))
    with made.write("seed") as write:
        write.put(
            "quotes",
            pl.DataFrame(
                [
                    ("a", D1, "good", 1.0),
                    ("a", D1, "poor", 9.0),
                    ("a", D2, "poor", 2.0),
                    ("b", D1, "good", 3.0),
                ],
                schema=["code", "day", "source", "value"],
                orient="row",
            ),
        )
        write.put(
            "notices",
            pl.DataFrame(
                [
                    ("a", D1, "good", 1.0, None),
                    ("a", D1, "poor", 9.0, None),
                    ("a", D2, "good", 2.0, D3),
                    ("b", D1, "good", -1.0, None),
                ],
                schema={
                    "code": pl.String,
                    "announced": pl.Date,
                    "source": pl.String,
                    "value": pl.Float64,
                    "usable_from": pl.Date,
                },
                orient="row",
            ),
        )
        write.commit()
    return made.root


REGISTRY = Registry([QUOTES, DECLARED], zone=timezone.utc)


def _values(frame):
    return sorted(frame["value"].to_list())


def test_a_lake_without_market_rules_reads_the_stored_rows(lake):
    plain = Lake(lake, REGISTRY)
    assert _values(plain.load("quotes")) == [1.0, 2.0, 3.0, 9.0]
    assert plain.load("quotes").equals(plain.load("quotes", scoped=False))


def test_rows_are_settled_between_sources(lake):
    ruled = Lake(lake, REGISTRY, sources=Rules())
    assert _values(ruled.load("quotes")) == [1.0, 2.0, 3.0]
    assert _values(ruled.load_session(["quotes"], day=D1, snapshot=ruled.snapshot())["quotes"]) == [
        1.0,
        3.0,
    ]


def test_a_filter_cannot_change_which_source_wins(lake):
    ruled = Lake(lake, REGISTRY, sources=Rules())
    # Filtered first, the poor copy of day one would be the only one left and win.
    assert _values(ruled.load("quotes", where=pl.col("source") == "poor")) == [2.0]
    assert _values(ruled.load("quotes", where=pl.col("value") > 5)) == []
    assert _values(ruled.load("quotes", where=pl.col("code") == "a")) == [1.0, 2.0]
    assert ruled.load("quotes", columns=["value"]).columns == ["value"]


def test_versions_are_settled_before_the_latest_is_kept(lake):
    ruled = Lake(lake, REGISTRY, sources=Rules())
    assert _values(ruled.load("notices", as_of=D1, where=pl.col("code") == "a")) == [1.0]
    both = ruled.load("notices", as_of=D3, where=pl.col("code") == "a", versions=True)
    assert _values(both) == [1.0, 2.0]
    # The end of the range is judged on the version that stands, not on the ones before it.
    assert _values(ruled.load("notices", as_of=D3, end=D1)) == [-1.0]


def test_a_rule_reads_stored_columns_the_dataset_does_not_declare(lake):
    ruled = Lake(lake, REGISTRY, sources=Rules())
    early = ruled.load("notices", as_of=D2, where=pl.col("code") == "a")
    assert _values(early) == [1.0]  # the second notice could not be used before D3
    assert "usable_from" not in early.columns
    assert _values(ruled.load("notices", as_of=D3, where=pl.col("code") == "a")) == [2.0]


def test_the_default_scope_can_be_lifted(lake):
    scoped = Lake(lake, REGISTRY, sources=Rules(), scope=Scope())
    assert _values(scoped.load("quotes")) == [1.0, 2.0]
    assert _values(scoped.load("quotes", columns=["value"])) == [1.0, 2.0]
    assert _values(scoped.load("quotes", scoped=False)) == [1.0, 2.0, 3.0]
    with scoped.scan("quotes") as rows:
        assert _values(rows.lazy().collect()) == [1.0, 2.0]
