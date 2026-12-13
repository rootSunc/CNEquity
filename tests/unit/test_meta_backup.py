"""The daily metadata archive keeps everything under meta/ it is not told to leave out."""

from __future__ import annotations

import sqlite3
import tarfile

from cnequity.meta_layout import BACKUP_EXCLUDED
from cnequity.storage.meta_backup import backup_meta


def _write(root, relative: str, text: str = "x") -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def test_a_record_nobody_listed_is_still_backed_up(tmp_path):
    meta = tmp_path / "meta"
    meta.mkdir()
    with sqlite3.connect(meta / "manifest.db") as db:
        db.execute("CREATE TABLE runs (id TEXT)")
    kept = [
        "lifecycle/holds.json",
        "repairs/fund_no_print/2026-12-07.json",
        "decision_cash_entitlements/abc.json",
        "raw_storage.json",
        "source_cache/push2_snapshots/day.json",
        "adj_factors_cache/600000_SH_hfq.parquet",
        "a_record_added_next_year/state.json",
    ]
    dropped = [
        "locks/run.lock",
        "stats/partition_stats.parquet",
        "revisions/data/old.parquet",
        "raw/daily_bars/source=x/captured_date=2026-12-01/a.gz",
        "source_cache/baostock/600000.parquet",
        "derivatives/http_cache/page.json",
    ]
    for relative in (*kept, *dropped, "revisions/records.json"):
        _write(meta, relative)

    result = backup_meta(meta, tmp_path / "backups")
    with tarfile.open(result.archive) as tar:
        names = set(tar.getnames())

    assert "manifest.db" in names
    for relative in (*kept, "revisions/records.json"):
        assert relative in names, relative
    for relative in dropped:
        assert relative not in names, relative


def test_every_exclusion_says_why():
    assert all(reason.strip() for reason in BACKUP_EXCLUDED.values())
