"""TDX xdxr on the core protocol: requests, frames, archive, and the event mapping."""

from __future__ import annotations

import struct
from datetime import date, datetime, timezone
from decimal import Decimal

import polars as pl
import pytest
from tests.tdx_fakes import dividend, install

from cnequity.config import Config
from cnequity.datasets.corporate_actions import xdxr as ca
from cnequity.storage.raw_archive import RawArchiveError, RawPayloadArchive


def test_rows_from_xdxr_cash_bonus_allotment_and_skips():
    pdf = pl.DataFrame(
        [
            # skipped: incomplete date
            {
                "year": 2024,
                "month": 6,
                "day": None,
                "category": 1,
                "fenhong": 10.0,
                "songzhuangu": 0,
                "peigu": 0,
                "peigujia": 0,
            },
            # skipped: non-dividend category
            {
                "year": 2024,
                "month": 6,
                "day": 27,
                "category": 0,
                "fenhong": 10.0,
                "songzhuangu": 0,
                "peigu": 0,
                "peigujia": 0,
            },
            # skipped: malformed ex-date must not abort the valid row below
            {
                "year": 2024,
                "month": 13,
                "day": 28,
                "category": 1,
                "fenhong": 10.0,
                "songzhuangu": 0,
                "peigu": 0,
                "peigujia": 0,
            },
            # cash + bonus + allotment same day
            {
                "year": 2024,
                "month": 6,
                "day": 28,
                "category": 1,
                "fenhong": 10.0,
                "songzhuangu": 5.0,
                "peigu": 3.0,
                "peigujia": 8.5,
            },
        ]
    )
    rows = ca._rows_from_xdxr("600519.SH", pdf)
    assert len(rows) == 3
    by_type = {r["action_type"]: r for r in rows}
    assert by_type["cash_dividend"]["cash_dividend"] == 1.0
    assert by_type["bonus"]["bonus_ratio"] == 0.5
    assert by_type["allotment"]["allotment_ratio"] == 0.3
    assert by_type["allotment"]["allotment_price"] == 8.5
    assert all(r["ex_date"] == date(2024, 6, 28) for r in rows)


def _float32(value: float) -> float:
    return struct.unpack("<f", struct.pack("<f", value))[0]


def test_rows_from_xdxr_rounds_float32_tails_to_six_decimals():
    """0.42 survives the wire as 0.41999998688697815; half-up restores it."""
    noisy = _float32(0.42)
    assert noisy != 0.42
    pdf = pl.DataFrame(
        [
            {
                "year": 2024,
                "month": 6,
                "day": 28,
                "category": 1,
                "fenhong": noisy,
                "songzhuangu": _float32(3.348),
                "peigu": 0.42000000476,
                "peigujia": _float32(8.5) + 3e-8,
                "suogu": None,
            },
            {
                "year": 2026,
                "month": 7,
                "day": 20,
                "category": 11,
                "fenhong": None,
                "songzhuangu": None,
                "peigu": None,
                "peigujia": None,
                "suogu": _float32(1.052),
            },
            # A tail within 4e-8 of 1 is "no split", not a new ratio.
            {
                "year": 2026,
                "month": 7,
                "day": 21,
                "category": 11,
                "fenhong": None,
                "songzhuangu": None,
                "peigu": None,
                "peigujia": None,
                "suogu": 1.0 + 4e-8,
            },
        ]
    )
    rows = ca._rows_from_xdxr("600519.SH", pdf)
    by_type = {row["action_type"]: row for row in rows}
    assert by_type["cash_dividend"]["cash_dividend"] == float(Decimal("0.042"))
    assert by_type["bonus"]["bonus_ratio"] == float(Decimal("0.3348"))
    assert by_type["allotment"]["allotment_ratio"] == float(Decimal("0.042"))
    assert by_type["allotment"]["allotment_price"] == 8.5
    assert by_type["unit_split"]["split_factor"] == 1.052
    assert len(rows) == 4
    # 四舍五入, not banker's rounding: the 6th decimal digit 6 is even.
    assert ca._round_xdxr(1.2345665) == 1.234567


def test_rows_from_xdxr_rejects_nonfinite_numeric_fields():
    pdf = pl.DataFrame(
        [
            {
                "year": 2024,
                "month": 6,
                "day": 28,
                "category": 1,
                "fenhong": 1.0,
                "songzhuangu": 0,
                "peigu": 1.0,
                "peigujia": "nan",
            }
        ]
    )
    rows = ca._rows_from_xdxr("600519.SH", pdf)
    allotment = next(row for row in rows if row["action_type"] == "allotment")
    assert allotment["allotment_price"] is None


def test_rows_from_xdxr_does_not_turn_malformed_event_amount_into_zero():
    pdf = pl.DataFrame(
        [
            {
                "year": 2024,
                "month": 6,
                "day": 28,
                "category": 1,
                "fenhong": "not-a-number",
                "songzhuangu": 0,
                "peigu": 0,
                "peigujia": 0,
            }
        ]
    )
    assert ca._rows_from_xdxr("600519.SH", pdf) == []


def test_a_symbol_is_asked_once_and_only_its_events_on_the_day_kept(monkeypatch):
    server = install(
        monkeypatch, {"600519.SH": [dividend(2024, 6, 28), dividend(2023, 6, 28, 5.0)]}
    )
    df = ca.fetch_corporate_actions_tdx(["600519.SH"], trade_date=date(2024, 6, 28))
    assert df["ex_date"].to_list() == [date(2024, 6, 28)]
    assert df["cash_dividend"].to_list() == [1.0]
    assert server.asked == [(1, "600519")] and server.connections == 1


def test_a_backfill_keeps_every_event_and_dedupes_repeats(monkeypatch):
    same = dividend(2024, 6, 28)
    install(monkeypatch, {"600519.SH": [same, same, dividend(2023, 6, 28, 5.0)]})
    df = ca.fetch_corporate_actions_tdx(["600519.SH", "600519.SH"], backfill=True)
    assert sorted(df["ex_date"].to_list()) == [date(2023, 6, 28), date(2024, 6, 28)]


def test_an_empty_answer_is_an_empty_frame_with_the_schema(monkeypatch):
    install(monkeypatch)
    empty = ca.fetch_corporate_actions_tdx(["000001.SZ"], trade_date=date(2024, 6, 28))
    assert empty.is_empty() and "action_type" in empty.schema


def test_the_market_comes_from_the_exchange_suffix(monkeypatch):
    """Regression: BJ symbols once queried market=0 (深圳) and got nothing.

    The code heuristic knows only SH and SZ, and an empty answer looks like a
    stock with no actions. Verified live: market=0 returned 0 events for every
    BJ code sampled; market=2 returned real ones (920002.BJ: 15, 920014.BJ: 34).
    """
    server = install(monkeypatch)
    ca.fetch_corporate_actions_tdx(["920055.BJ", "600519.SH", "000001.SZ"], backfill=True)
    assert server.asked == [(2, "920055"), (1, "600519"), (0, "000001")]


def test_each_symbol_is_paced_and_reported(monkeypatch):
    install(monkeypatch)
    waits, progress = [], []
    monkeypatch.setattr("equitylake_core.rate_limit.wait_spec", lambda *a, **k: waits.append(1))
    ca.fetch_corporate_actions_tdx(
        ["600519.SH", "000001.SZ", "920055.BJ"],
        on_progress=lambda done, total: progress.append((done, total)),
    )
    assert len(waits) == 3
    assert progress == [(1, 3), (2, 3), (3, 3)]


def test_a_dropped_connection_is_reopened_once_then_the_symbol_fails(monkeypatch):
    server = install(monkeypatch, {"600519.SH": ConnectionError("socket reset")})
    monkeypatch.setattr("time.sleep", lambda s: None)
    with pytest.raises(RuntimeError, match="TDX xdxr failed for 600519.SH"):
        ca.fetch_corporate_actions_tdx(["600519.SH"], trade_date=date(2024, 6, 28), strict=True)
    assert len(server.asked) == 2 and server.connections == 2
    # Not strict and not archived: the symbol is skipped, the rest answered.
    server.answers["000001.SZ"] = [dividend(2024, 6, 28)]
    df = ca.fetch_corporate_actions_tdx(["600519.SH", "000001.SZ"], trade_date=date(2024, 6, 28))
    assert df["symbol"].to_list() == ["000001.SZ"]


def test_a_garbled_frame_fails_the_symbol(monkeypatch):
    from cnequity.sources import tdx

    install(monkeypatch)
    monkeypatch.setattr(tdx, "send", lambda q, packet: tdx.frame(b"")[:-1] + b"xx")
    with pytest.raises(RuntimeError, match="TDX xdxr failed"):
        ca.fetch_corporate_actions_tdx(["600519.SH"], backfill=True, strict=True)


def test_every_answer_is_archived_as_its_frame_and_replays(tmp_path, monkeypatch):
    install(monkeypatch, {"600519.SH": [dividend(2024, 6, 28)], "000001.SZ": []})
    config = Config(data_root=tmp_path / "lake", raw_archive_compression="none")
    frame = ca.fetch_corporate_actions_tdx(
        ["600519.SH", "000001.SZ"], backfill=True, config=config, run_id="run-wire"
    )
    assert frame.height == 1
    kept = RawPayloadArchive(config.meta_root).records("corporate_actions")
    assert sorted(r.request_params["key"] for r in kept) == ["xdxr:000001.SZ", "xdxr:600519.SH"]
    assert {r.source for r in kept} == {"tdx_protocol"} and {r.run_id for r in kept} == {"run-wire"}
    answers = {r.request_params["key"]: [RawPayloadArchive(config.meta_root).read(r)] for r in kept}
    assert ca.replay(answers).equals(frame.select(ca.replay(answers).columns))


def test_an_archived_fetch_fails_when_a_symbol_gets_no_answer(tmp_path, monkeypatch):
    install(monkeypatch, {"600519.SH": ConnectionError("socket reset")})
    monkeypatch.setattr("time.sleep", lambda s: None)
    config = Config(data_root=tmp_path / "lake", raw_archive_compression="none")
    with pytest.raises(RawArchiveError, match="no exact wire answer"):
        ca.fetch_corporate_actions_tdx(
            ["600519.SH"], trade_date=date(2024, 6, 28), config=config, run_id="run-x"
        )


def test_an_archive_needs_a_run_id(tmp_path, monkeypatch):
    install(monkeypatch, {"600519.SH": [dividend(2024, 6, 28)]})
    config = Config(data_root=tmp_path / "lake", raw_archive_compression="none")
    with pytest.raises(RawArchiveError, match="run_id"):
        ca.fetch_corporate_actions_tdx(["600519.SH"], backfill=True, config=config)


def test_a_session_keeps_one_connection_per_thread_across_symbols(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    from cnequity.sources import tdx

    server = install(monkeypatch)
    with tdx.Session(None) as session:
        chunks = [["600519.SH", "600000.SH"], ["000001.SZ", "000002.SZ"]]
        with ThreadPoolExecutor(2) as pool:
            list(
                pool.map(
                    lambda chunk: ca.fetch_corporate_actions_tdx(
                        chunk, backfill=True, session=session
                    ),
                    chunks,
                )
            )
    assert len(server.asked) == 4 and server.connections <= 2


def test_fund_unit_split_becomes_an_action_and_non_tradable_contraction_does_not():
    """A 份额折算 restates every quoted price, so it is an ex-event.

    159327.SZ went 3.348 → 1.052 on 2026-07-20 with nothing on record: the
    adapter kept category 1 only, so the one source that serves the ratio
    (xdxr category 11, ``suogu=3.0``) was dropped and the audit carried a
    permanent unexplained-divergence warning. Category 12 restates
    non-tradable shares only and must stay out — adjusting a traded price by
    it would corrupt the series it does not touch.
    """
    pdf = pl.DataFrame(
        [
            {
                "year": 2026,
                "month": 7,
                "day": 20,
                "category": 11,
                "fenhong": None,
                "songzhuangu": None,
                "peigu": None,
                "peigujia": None,
                "suogu": 3.0,
            },
            {
                "year": 2026,
                "month": 7,
                "day": 21,
                "category": 12,
                "fenhong": None,
                "songzhuangu": None,
                "peigu": None,
                "peigujia": None,
                "suogu": 0.5,
            },
            # no usable ratio: inventing one would restate the whole series
            {
                "year": 2026,
                "month": 7,
                "day": 22,
                "category": 11,
                "fenhong": None,
                "songzhuangu": None,
                "peigu": None,
                "peigujia": None,
                "suogu": 1.0,
            },
        ]
    )

    rows = ca._rows_from_xdxr("159327.SZ", pdf)

    assert rows == [
        {
            "symbol": "159327.SZ",
            "ex_date": date(2026, 7, 20),
            "action_type": "unit_split",
            "cash_dividend": 0.0,
            "bonus_ratio": 0.0,
            "transfer_ratio": 0.0,
            "allotment_ratio": None,
            "allotment_price": None,
            "split_factor": 3.0,
        }
    ]


def test_a_unit_split_row_passes_the_corporate_action_contract():
    """The schema rejects a split without a ratio, and a dividend with one."""
    from cnequity.domain.schemas import validate_dataframe

    pdf = pl.DataFrame(
        [
            {
                "year": 2026,
                "month": 7,
                "day": 20,
                "category": 11,
                "fenhong": None,
                "songzhuangu": None,
                "peigu": None,
                "peigujia": None,
                "suogu": 3.0,
            },
            {
                "year": 2024,
                "month": 6,
                "day": 28,
                "category": 1,
                "fenhong": 10.0,
                "songzhuangu": 0,
                "peigu": 0,
                "peigujia": 0,
                "suogu": None,
            },
        ]
    )

    frame = pl.DataFrame(ca._rows_from_xdxr("159327.SZ", pdf)).with_columns(
        pl.lit("tdx_protocol").alias("source"),
        pl.lit("v1").alias("data_version"),
        pl.lit(datetime(2026, 7, 21, tzinfo=timezone.utc)).alias("fetched_at"),
    )

    validated = validate_dataframe(frame, "corporate_actions")

    assert validated.sort("ex_date")["split_factor"].to_list() == [1.0, 3.0]
