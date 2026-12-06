"""THS can serve a bar that stops mid-session hours after the close.

On 2026-12-02 its year files at 18:00 Shanghai held 144 bars with a fraction of
the day's volume; the same files were final later. Neither the gap-fill nor the
year cache may keep such a bar.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timezone

import polars as pl

from cnequity.config import Config
from cnequity.steps.bars import gapfill
from cnequity.storage.source_snapshots import SnapshotStore

_DAY = date(2026, 12, 2)


def _sina(cfg: Config, quotes: dict[str, tuple[float, int]]) -> None:
    syms = list(quotes)
    n = len(syms)
    closes = [quotes[s][0] for s in syms]
    SnapshotStore(cfg.meta_root).write(
        "daily_bars",
        pl.DataFrame(
            {
                "symbol": syms,
                "trade_date": [_DAY] * n,
                "open": closes,
                "high": closes,
                "low": closes,
                "close": closes,
                "volume": [quotes[s][1] for s in syms],
                "amount": [1.0e7] * n,
                "source": ["sina"] * n,
                "data_version": ["v2"] * n,
                "fetched_at": ["2026-12-02T09:48:36+00:00"] * n,
            }
        ),
        source="sina",
        data_version="v2",
        run_id="r1",
        trade_date=_DAY,
    )


def _row(symbol: str, day: date, close: float, volume: int) -> dict:
    return {"symbol": symbol, "trade_date": day, "close": close, "volume": volume}


def test_a_bar_the_sessions_sina_quote_does_not_confirm_is_set_aside(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "lake")
    _sina(cfg, {"002900.SZ": (10.95, 44_177_030), "300166.SZ": (11.76, 140_514_940)})
    monkeypatch.setattr("cnequity.domain.market_time.shanghai_today", lambda: _DAY)

    kept, dropped = gapfill._confirmed_ths_rows(
        cfg,
        [
            _row("002900.SZ", _DAY, 10.50, 1_780_900),  # stopped mid-session
            _row("300166.SZ", _DAY, 11.76, 140_514_940),  # final
            _row("002175.SZ", _DAY, 2.25, 2_100),  # no quote, today
        ],
    )

    assert [r["symbol"] for r in kept] == ["300166.SZ"]
    assert dropped == [("002175.SZ", _DAY), ("002900.SZ", _DAY)]


def test_a_matching_close_on_a_fraction_of_the_volume_is_still_unfinished(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "lake")
    _sina(cfg, {"002949.SZ": (10.91, 1_000_000)})
    monkeypatch.setattr("cnequity.domain.market_time.shanghai_today", lambda: _DAY)

    kept, dropped = gapfill._confirmed_ths_rows(cfg, [_row("002949.SZ", _DAY, 10.91, 300_000)])

    assert kept == [] and dropped == [("002949.SZ", _DAY)]


def test_an_earlier_session_without_a_quote_is_kept(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "lake")
    monkeypatch.setattr("cnequity.domain.market_time.shanghai_today", lambda: date(2026, 12, 4))

    kept, dropped = gapfill._confirmed_ths_rows(cfg, [_row("600000.SH", _DAY, 9.0, 100)])

    assert len(kept) == 1 and dropped == []


def test_a_year_file_holding_todays_bar_is_not_reused(tmp_path, monkeypatch):
    from cnequity.sources import ths_year_cache as year_cache

    cfg = Config(data_root=tmp_path / "lake")
    monkeypatch.setattr(year_cache, "shanghai_today", lambda: _DAY)
    calls = []

    def fetch():
        calls.append(1)
        return "20261201,1;20261202,2"

    def parse(text):
        return [{"trade_date": date(2026, 12, int(p[6:8]))} for p in text.split(";")]

    for _ in range(2):
        rows = year_cache.cached_year_rows(
            "u",
            2026,
            config=cfg,
            cache_name="stock_year",
            cache_filename="s.json",
            fetch=fetch,
            parse=parse,
        )
        assert len(rows) == 2
    assert len(calls) == 2
    assert not (cfg.meta_root / "source_cache" / "ths_year" / "s.json").exists()


def test_a_cached_file_captured_on_its_newest_session_is_fetched_again(tmp_path, monkeypatch):
    import hashlib

    from cnequity.sources import ths_year_cache as year_cache

    cfg = Config(data_root=tmp_path / "lake")
    monkeypatch.setattr(year_cache, "shanghai_today", lambda: date(2026, 12, 3))
    text = "20261202,partial"
    path = cfg.meta_root / "source_cache" / "ths_year" / "s.json"
    path.parent.mkdir(parents=True)
    path.write_text(
        json.dumps(
            {
                # 18:00 Shanghai on 2026-12-02: the 12-02 row may be unfinished.
                "captured_at": datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc).isoformat(),
                "url": "u",
                "sha256": hashlib.sha256(text.encode()).hexdigest(),
                "text": text,
            }
        )
    )
    monkeypatch.setattr(
        year_cache,
        "datetime",
        type(
            "D",
            (),
            {
                "now": staticmethod(
                    lambda tz=None: datetime(2026, 12, 3, 1, 0, tzinfo=timezone.utc)
                ),
                "fromisoformat": staticmethod(datetime.fromisoformat),
            },
        ),
    )
    calls = []

    def fetch():
        calls.append(1)
        return "20261202,final"

    rows = year_cache.cached_year_rows(
        "u",
        2026,
        config=cfg,
        cache_name="stock_year",
        cache_filename="s.json",
        fetch=fetch,
        parse=lambda t: [{"trade_date": date(2026, 12, 2), "text": t}],
    )

    assert calls == [1]
    assert rows[0]["text"] == "20261202,final"


def test_the_repair_refetches_only_contradicted_bars_and_keeps_confirmed_ones(
    tmp_path, monkeypatch
):
    from tests.catalog_seed import publish_rows

    from cnequity.datasets.daily_bars import ths

    cfg = Config(data_root=tmp_path / "lake")
    stored = pl.DataFrame(
        {
            "symbol": ["002900.SZ", "300166.SZ"],
            "trade_date": [_DAY, _DAY],
            "open": [10.50, 10.52],
            "high": [10.50, 12.15],
            "low": [10.50, 10.52],
            "close": [10.50, 11.76],
            "volume": [1_780_900, 140_514_940],
            "amount": [1.0e7, 1.6e9],
            "source": ["ths", "ths"],
            "data_version": ["v2", "v2"],
            "fetched_at": ["2026-12-02T10:34:14+00:00"] * 2,
        }
    )
    publish_rows(cfg, "daily_bars", stored)
    _sina(cfg, {"002900.SZ": (10.95, 44_177_030), "300166.SZ": (11.76, 140_514_940)})
    asked = []

    def fetch(symbol, start, end, *, config=None):
        asked.append(symbol)
        return [
            {
                "symbol": symbol,
                "trade_date": _DAY,
                "open": 10.50,
                "high": 11.43,
                "low": 10.09,
                "close": 10.95,
                "volume": 44_177_030,
                "amount": 4.7e8,
            }
        ]

    monkeypatch.setattr(ths, "fetch_stock_bars", fetch)

    result = gapfill.repair_unfinished_ths_bars(cfg, _DAY, _DAY, "run-1", None)

    assert asked == ["002900.SZ"]
    staged = pl.read_parquet(
        cfg.staging_root / "daily_bars" / "run_id=run-1" / "part-ths-bar-repair.parquet"
    )
    assert staged.select("symbol", "close", "volume").rows() == [("002900.SZ", 10.95, 44_177_030)]
    finding = result["context_updates"]["audit_findings"][0]
    assert (finding["rows_contradicted"], finding["rows_replaced"], finding["rows_left"]) == (
        1,
        1,
        0,
    )


def test_the_fallback_stops_once_ths_stops_answering(tmp_path, monkeypatch):
    from cnequity.datasets.daily_bars import ths

    cfg = Config(data_root=tmp_path / "lake", sources={"ths": True})
    asked = []

    def fetch(symbol, start, end, *, config=None):
        asked.append(symbol)
        raise OSError("ConnectError: network down")

    monkeypatch.setattr(ths, "fetch_stock_bars", fetch)
    keys = {(f"{600000 + n}.SH", _DAY) for n in range(30)}
    result = gapfill._gapfill_missing_keys_via_ths(
        cfg, "r1", missing_keys=keys, start=_DAY, end=_DAY
    )
    assert len(asked) == gapfill._THS_DEAD_STREAK
    assert len(result["failed_symbols"]) == 30
    assert result["rows_written"] == 0
