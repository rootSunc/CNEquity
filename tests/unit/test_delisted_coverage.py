"""Read-only evidence for historical delisting coverage."""

import json
from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.steps.delisted import (
    catalog_path,
    delisted_coverage_report,
    publish_delisting_evidence,
)


def _cfg(tmp_path, catalog: dict[str, str]) -> Config:
    cfg = Config(data_root=tmp_path / "data", sources={"sina": True})
    path = catalog_path(cfg)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"delisted": catalog, "never_issued": []}))
    # Readers take the published copy, as the delisting step leaves it.
    publish_delisting_evidence(cfg)
    return cfg


def _write_bars(cfg: Config, symbol: str, *days: date, volume: int = 100) -> None:
    for day in days:
        part = cfg.curated_root / "daily_bars" / f"trade_date={day.isoformat()}"
        part.mkdir(parents=True, exist_ok=True)
        path = part / "part-merged.parquet"
        incoming = pl.DataFrame({"symbol": [symbol], "trade_date": [day], "volume": [volume]})
        if path.exists():
            incoming = pl.concat([pl.read_parquet(path), incoming])
        incoming.write_parquet(path)


def _write_instruments(cfg: Config, rows: list[tuple[str, date | None]]) -> None:
    root = cfg.curated_root / "instruments"
    root.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "symbol": [row[0] for row in rows],
            "delist_date": pl.Series([row[1] for row in rows], dtype=pl.Date),
        }
    ).write_parquet(root / "part-merged.parquet")


def test_coverage_verifies_definite_and_bar_proven_overlap(tmp_path, monkeypatch):
    cfg = _cfg(
        tmp_path,
        {"600001.SH": "2020-01-03", "600002.SH": "2025-02-03"},
    )
    _write_bars(cfg, "600001.SH", date(2019, 1, 2), date(2020, 1, 3))
    _write_bars(cfg, "600001.SH", date(2020, 1, 6), volume=0)
    _write_bars(cfg, "600002.SH", date(2023, 5, 4), date(2024, 12, 31))
    # Anchor catalogue ageing to the lake rather than the wall clock.
    _write_bars(cfg, "600519.SH", date(2026, 7, 24))
    _write_instruments(
        cfg,
        [("600001.SH", date(2020, 1, 3)), ("600002.SH", date(2025, 2, 3))],
    )
    monkeypatch.setattr(
        "cnequity.quality.delisted_coverage.pending_codes", lambda cfg, read_context=None: []
    )

    report = delisted_coverage_report(cfg, date(2019, 1, 1), date(2024, 12, 31))

    assert report["verified"] is True
    assert report["counts"]["catalogue_candidates"] == 2
    assert report["counts"]["proven_overlap"] == 2


def test_coverage_can_scope_out_unsupported_bj_delistings(tmp_path, monkeypatch):
    cfg = _cfg(
        tmp_path,
        {"600001.SH": "2020-01-03", "920001.BJ": "2020-01-03"},
    )
    for symbol in ("600001.SH", "920001.BJ"):
        _write_bars(cfg, symbol, date(2019, 1, 2), date(2020, 1, 3))
    _write_bars(cfg, "600519.SH", date(2026, 7, 24))
    _write_instruments(
        cfg,
        [("600001.SH", date(2020, 1, 3)), ("920001.BJ", date(2020, 1, 3))],
    )
    monkeypatch.setattr(
        "cnequity.quality.delisted_coverage.pending_codes", lambda cfg, read_context=None: []
    )

    report = delisted_coverage_report(
        cfg,
        date(2019, 1, 1),
        date(2024, 12, 31),
        universe="all_a_sh_sz",
    )

    assert report["universe"] == "all_a_sh_sz"
    assert report["counts"]["catalogue_candidates"] == 1
    assert report["verified"] is True


def test_coverage_separates_definite_unknown_terminal_and_identity_gaps(tmp_path, monkeypatch):
    cfg = _cfg(
        tmp_path,
        {
            "600001.SH": "2020-01-03",  # definite, no bars or instrument
            "600002.SH": "2025-02-03",  # after window, overlap unknown
            "600003.SH": "2021-06-07",  # observed terminal mismatch
        },
    )
    _write_bars(cfg, "600003.SH", date(2019, 2, 1), date(2021, 6, 4))
    _write_bars(cfg, "600519.SH", date(2026, 7, 24))
    _write_instruments(cfg, [("600003.SH", None)])
    monkeypatch.setattr(
        "cnequity.quality.delisted_coverage.pending_codes", lambda cfg, read_context=None: []
    )

    report = delisted_coverage_report(cfg, date(2019, 1, 1), date(2024, 12, 31))

    assert report["verified"] is False
    assert report["counts"]["missing_bars"] == 1
    assert report["counts"]["unknown_overlap"] == 1
    assert report["counts"]["terminal_mismatch"] == 1
    assert report["counts"]["missing_instrument"] == 1
    assert report["counts"]["invalid_delist_date"] == 1


def test_final_nonprinting_quote_is_not_a_missing_terminal_bar(tmp_path, monkeypatch):
    from cnequity.steps.delisted import write_delisted_identity_evidence

    cfg = _cfg(tmp_path, {"600003.SH": "2021-06-07"})
    _write_bars(cfg, "600003.SH", date(2019, 2, 1), date(2021, 6, 4))
    _write_bars(cfg, "600519.SH", date(2026, 7, 24))
    # delist_date is the last listed session; the removal date is identity evidence.
    _write_instruments(cfg, [("600003.SH", date(2021, 6, 7))])
    write_delisted_identity_evidence(
        cfg,
        pl.DataFrame(
            {"symbol": ["600003.SH"], "list_date": [None], "delist_date": [date(2021, 6, 8)]},
            schema_overrides={"list_date": pl.Date},
        ),
    )
    monkeypatch.setattr(
        "cnequity.quality.delisted_coverage.pending_codes", lambda cfg, read_context=None: []
    )

    report = delisted_coverage_report(cfg, date(2019, 1, 1), date(2024, 12, 31))

    assert report["verified"] is True
    assert report["counts"]["terminal_mismatch"] == 0
    assert report["counts"]["terminal_nonprinting"] == 1


def test_pending_discovery_blocks_an_otherwise_complete_report(tmp_path, monkeypatch):
    cfg = _cfg(tmp_path, {"600001.SH": "2020-01-03"})
    _write_bars(cfg, "600001.SH", date(2019, 1, 2), date(2020, 1, 3))
    _write_bars(cfg, "600519.SH", date(2026, 7, 24))
    _write_instruments(cfg, [("600001.SH", date(2020, 1, 3))])
    monkeypatch.setattr(
        "cnequity.quality.delisted_coverage.pending_codes",
        lambda cfg, read_context=None: ["600999.SH"],
    )

    report = delisted_coverage_report(cfg, date(2019, 1, 1), date(2024, 12, 31))

    assert report["known_coverage_complete"] is True
    assert report["discovery_complete"] is False
    assert report["verified"] is False
    assert report["samples"]["pending_probe"] == ["600999.SH"]


def test_recent_live_missing_after_window_does_not_block_history(tmp_path, monkeypatch):
    cfg = _cfg(tmp_path, {})
    _write_bars(cfg, "600519.SH", date(2026, 7, 24))
    monkeypatch.setattr(
        "cnequity.quality.delisted_coverage.pending_codes", lambda cfg, read_context=None: []
    )
    monkeypatch.setattr(
        "cnequity.steps.delisted.load_live_missing",
        lambda cfg, read_context=None: {"920000.BJ": date(2026, 7, 21)},
    )

    report = delisted_coverage_report(cfg, date(2020, 1, 1), date(2024, 12, 31))

    assert report["verified"] is True
    assert report["counts"]["recent_quarantined"] == 0


def test_later_catalogue_terminal_does_not_require_future_formal_date(tmp_path, monkeypatch):
    cfg = _cfg(tmp_path, {"600001.SH": "2026-07-21"})
    _write_bars(cfg, "600001.SH", date(2023, 1, 3), date(2024, 12, 31), date(2026, 7, 21))
    _write_bars(cfg, "600519.SH", date(2026, 12, 31))
    _write_instruments(cfg, [("600001.SH", None)])
    monkeypatch.setattr(
        "cnequity.quality.delisted_coverage.pending_codes", lambda cfg, read_context=None: []
    )
    historical = delisted_coverage_report(cfg, date(2023, 1, 1), date(2024, 12, 31))
    assert historical["verified"] is True
    assert historical["counts"]["invalid_delist_date"] == 0
    current = delisted_coverage_report(cfg, date(2023, 1, 1), date(2026, 7, 21))
    assert current["verified"] is False
    assert current["counts"]["invalid_delist_date"] == 1
    # A real contradiction cannot be excused by the earlier study window.
    _write_instruments(cfg, [("600001.SH", date(2023, 6, 1))])
    assert delisted_coverage_report(cfg, date(2023, 1, 1), date(2024, 12, 31))["verified"] is False


def test_recent_live_name_with_current_instrument_and_bars_is_not_quarantined(
    tmp_path, monkeypatch
):
    cfg = _cfg(tmp_path, {})
    _write_bars(cfg, "920000.BJ", date(2026, 7, 21), date(2026, 8, 14))
    _write_instruments(cfg, [("920000.BJ", None)])
    monkeypatch.setattr(
        "cnequity.quality.delisted_coverage.pending_codes", lambda cfg, read_context=None: []
    )
    monkeypatch.setattr(
        "cnequity.steps.delisted.load_live_missing",
        lambda cfg, read_context=None: {"920000.BJ": date(2026, 7, 21)},
    )

    report = delisted_coverage_report(cfg, date(2026, 7, 1), date(2026, 8, 14))

    assert report["verified"] is True
    assert report["counts"]["recent_quarantined"] == 0


def test_future_ipo_requires_source_identity_not_first_bar(tmp_path, monkeypatch):
    from cnequity.steps.delisted import write_delisted_identity_evidence

    cfg = _cfg(tmp_path, {"600001.SH": "2025-01-03"})
    _write_bars(cfg, "600519.SH", date(2026, 7, 24))
    _write_instruments(cfg, [("600001.SH", date(2025, 1, 6))])
    monkeypatch.setattr(
        "cnequity.quality.delisted_coverage.pending_codes", lambda cfg, read_context=None: []
    )
    assert not delisted_coverage_report(cfg, date(2016, 1, 1), date(2016, 12, 31))["verified"]
    write_delisted_identity_evidence(
        cfg,
        pl.DataFrame(
            {
                "symbol": ["600001.SH"],
                "list_date": [date(2017, 1, 1)],
                "delist_date": [date(2025, 1, 6)],
            }
        ),
    )
    report = delisted_coverage_report(cfg, date(2016, 1, 1), date(2016, 12, 31))
    assert report["verified"]
    assert report["counts"]["not_yet_listed"] == 1


def test_suspension_needs_every_day_and_independent_source(tmp_path):
    from cnequity.steps.delisted import _verified_suspended_windows

    cfg = _cfg(tmp_path, {})
    days = [date(2020, 1, 2), date(2020, 1, 3)]
    calendar = cfg.curated_root / "trading_calendar"
    calendar.mkdir(parents=True)
    pl.DataFrame({"trade_date": days, "is_trading": [True, True]}).write_parquet(
        calendar / "part.parquet"
    )
    root = cfg.curated_root / "trading_status"
    root.mkdir(parents=True)
    source = pl.DataFrame(
        {
            "symbol": ["600001.SH"] * 2,
            "trade_date": days,
            "is_trading": [False, False],
            "status": ["suspended"] * 2,
            "source": ["baostock"] * 2,
        }
    )
    for frame, expected in [
        (source.head(1), False),
        (source.with_columns(pl.lit("derived_bar_gap").alias("source")), False),
        (source, True),
    ]:
        frame.write_parquet(root / "part.parquet")
        result = _verified_suspended_windows(cfg, ["600001.SH"], days[0], days[-1], {})
        assert bool(result) is expected
    assert not _verified_suspended_windows(cfg, ["600001.SH"], date(2020, 1, 1), days[-1], {})


def _write_listed(cfg: Config, rows: list[tuple[str, date, date | None, str]]) -> None:
    root = cfg.curated_root / "instruments"
    root.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "symbol": [row[0] for row in rows],
            "list_date": pl.Series([row[1] for row in rows], dtype=pl.Date),
            "delist_date": pl.Series([row[2] for row in rows], dtype=pl.Date),
            "source": [row[3] for row in rows],
        }
    ).write_parquet(root / "part-merged.parquet")


def test_an_exchange_listing_date_rules_out_a_window_before_the_ipo(tmp_path, monkeypatch):
    """The identity observation names only names delisted before it; the security master the rest."""
    cfg = _cfg(tmp_path, {"600001.SH": "2025-01-03", "600002.SH": "2025-01-03"})
    _write_bars(cfg, "600519.SH", date(2026, 7, 24))
    _write_listed(
        cfg,
        [
            ("600001.SH", date(2017, 1, 3), date(2025, 1, 6), "tdx_protocol"),
            # A recovered name's list_date is its first recovered bar, not its IPO.
            ("600002.SH", date(2017, 1, 3), date(2025, 1, 6), "sina"),
        ],
    )
    monkeypatch.setattr(
        "cnequity.quality.delisted_coverage.pending_codes", lambda cfg, read_context=None: []
    )
    report = delisted_coverage_report(cfg, date(2016, 1, 1), date(2016, 12, 31), sample=5)
    assert report["counts"]["not_yet_listed"] == 1
    assert [row["symbol"] for row in report["samples"]["unknown_overlap"]] == ["600002.SH"]


def test_trading_before_and_after_a_window_proves_a_suspension_through_it(tmp_path, monkeypatch):
    cfg = _cfg(tmp_path, {"600001.SH": "2025-01-03", "600002.SH": "2025-01-03"})
    _write_bars(cfg, "600001.SH", date(2015, 6, 17), date(2025, 1, 3))
    _write_bars(cfg, "600001.SH", date(2016, 1, 4), volume=0)
    # Only after the window: whether it had listed by then is still unknown.
    _write_bars(cfg, "600002.SH", date(2018, 3, 1), date(2025, 1, 3))
    _write_bars(cfg, "600519.SH", date(2026, 7, 24))
    _write_instruments(cfg, [("600001.SH", date(2025, 1, 6)), ("600002.SH", date(2025, 1, 6))])
    monkeypatch.setattr(
        "cnequity.quality.delisted_coverage.pending_codes", lambda cfg, read_context=None: []
    )
    report = delisted_coverage_report(cfg, date(2016, 1, 1), date(2016, 1, 31), sample=5)
    assert [row["symbol"] for row in report["samples"]["verified_nontrading"]] == ["600001.SH"]
    assert report["samples"]["verified_nontrading"][0]["source"] == "traded_before_and_after"
    assert [row["symbol"] for row in report["samples"]["unknown_overlap"]] == ["600002.SH"]


def test_a_pinned_read_keeps_the_catalogue_it_was_given(tmp_path, monkeypatch):
    """A catalogue correction after the pin cannot change the pinned verdict."""
    from cnequity.storage.read_context import ReadContext

    cfg = _cfg(tmp_path, {"600001.SH": "2020-01-03"})
    _write_bars(cfg, "600001.SH", date(2019, 1, 2), date(2020, 1, 3))
    _write_bars(cfg, "600519.SH", date(2026, 7, 24))
    _write_instruments(cfg, [("600001.SH", date(2020, 1, 3))])
    monkeypatch.setattr(
        "cnequity.quality.delisted_coverage.pending_codes", lambda cfg, read_context=None: []
    )
    inputs = ["delisting_evidence", "daily_bars", "instruments", "trading_status"]
    pinned = ReadContext.capture(cfg, inputs, {})
    assert delisted_coverage_report(cfg, date(2019, 1, 1), date(2019, 12, 31))["verified"]

    # Later the catalogue learns of a name the lake holds nothing for.
    path = catalog_path(cfg)
    catalog = json.loads(path.read_text())
    catalog["delisted"]["600002.SH"] = "2019-06-03"
    path.write_text(json.dumps(catalog))
    assert publish_delisting_evidence(cfg)["published"] is True

    assert not delisted_coverage_report(cfg, date(2019, 1, 1), date(2019, 12, 31))["verified"]
    report = delisted_coverage_report(
        cfg, date(2019, 1, 1), date(2019, 12, 31), read_context=pinned
    )
    assert report["verified"]


def test_republishing_an_unchanged_catalogue_writes_nothing(tmp_path):
    from cnequity.storage.read_context import revision_store

    cfg = _cfg(tmp_path, {"600001.SH": "2020-01-03"})
    before = revision_store(cfg).revision_id("delisting_evidence")
    assert publish_delisting_evidence(cfg) == {"rows": 1, "published": False}
    assert revision_store(cfg).revision_id("delisting_evidence") == before


def test_the_upgrade_publishes_what_meta_holds(tmp_path):
    from cnequity.storage.migrations import MIGRATIONS

    cfg = Config(data_root=tmp_path / "data", sources={"sina": True})
    path = catalog_path(cfg)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({"delisted": {"600001.SH": "2020-01-03"}, "never_issued": ["600003.SH"]})
    )
    migration = next(m for m in MIGRATIONS if m.id == "delisting-evidence-in-lake")
    assert migration.apply(cfg, apply=False)["rows"] == 2
    assert migration.apply(cfg, apply=True)["published"] is True
    from cnequity.quality.delisted_coverage import published_catalog

    assert published_catalog(cfg) == {
        "delisted": {"600001.SH": "2020-01-03"},
        "never_issued": ["600003.SH"],
    }
