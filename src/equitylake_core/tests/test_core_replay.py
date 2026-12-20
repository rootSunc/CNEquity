"""Published rows are compared with the answers they were published from."""

from __future__ import annotations

from dataclasses import dataclass

import polars as pl

from equitylake_core.replay import compare, replayed
from equitylake_core.source import Request

STORED = pl.DataFrame(
    {"day": ["2024-01-02", "2024-01-02"], "code": ["A", "B"], "close": [10.0, 11.0]}
)
SAID = pl.DataFrame(
    {"day": ["2024-01-02", "2024-01-02"], "code": ["A", "B"], "close": [10.0, 11.0]}
)


def test_matching_rows_are_ok():
    found = compare(STORED, SAID, ("day", "code"))
    assert found.state == "ok"
    assert (found.differs, found.unsaid, found.unpublished) == (0, 0, 0)


def test_a_published_row_no_answer_holds_fails():
    stored = STORED.with_columns(
        close=pl.when(pl.col("code") == "B").then(12.0).otherwise(pl.col("close"))
    )
    found = compare(stored, SAID, ("day", "code"))
    assert found.state == "fail" and found.differs == 1
    missing = compare(STORED, SAID.filter(pl.col("code") == "A"), ("day", "code"))
    assert missing.state == "fail" and missing.unsaid == 1


def test_an_answered_row_not_published_warns():
    found = compare(STORED.filter(pl.col("code") == "A"), SAID, ("day", "code"))
    assert found.state == "warn" and found.unpublished == 1


@dataclass
class Bars:
    def plan(self, gaps: pl.DataFrame) -> list[Request]:
        return [
            Request(
                "test", f"bars/{period}", "https://example.test/bars", cells=((period, entity),)
            )
            for period, entity in gaps.iter_rows()
        ]

    def parse(self, request: Request, body: bytes) -> pl.DataFrame:
        day, code, close = body.decode().split(",")
        return pl.DataFrame({"day": [day], "code": [code], "close": [float(close)]})


def test_kept_answers_replay_through_the_source():
    gaps = pl.DataFrame({"period": ["2024-01-02"], "entity": ["A"]})
    found = replayed(Bars(), {"bars/2024-01-02": [b"2024-01-02,A,10.0"]}, gaps)
    assert found.rows.select("code", "close").rows() == [("A", 10.0)]
    assert not found.failed
