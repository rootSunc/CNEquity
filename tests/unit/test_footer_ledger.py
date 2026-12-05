"""A per-run audit rereads only the footers that changed since they read cleanly."""

from __future__ import annotations

import polars as pl

from cnequity.quality import dataset_checks
from cnequity.quality.dataset_checks import FooterLedger, _unreadable_parquet_finding


def _files(tmp_path, n: int):
    root = tmp_path / "ds"
    root.mkdir()
    paths = []
    for i in range(n):
        path = root / f"part-{i}.parquet"
        pl.DataFrame({"x": [i]}).write_parquet(path)
        paths.append(path)
    return root, paths


def _audit(paths, root, ledger_path):
    ledger = FooterLedger(ledger_path)
    finding = _unreadable_parquet_finding(paths, "ds", root, ledger)
    ledger.save()
    return finding


def test_unchanged_footers_are_not_read_again(tmp_path, monkeypatch):
    root, paths = _files(tmp_path, 3)
    ledger_path = tmp_path / "meta" / "readable-footers.parquet"
    assert _audit(paths, root, ledger_path) is None

    read: list = []
    real = pl.read_parquet_schema
    monkeypatch.setattr(
        dataset_checks.pl, "read_parquet_schema", lambda p: read.append(p) or real(p)
    )

    assert _audit(paths, root, ledger_path) is None
    assert read == []


def test_a_file_damaged_since_is_read_and_reported(tmp_path):
    root, paths = _files(tmp_path, 2)
    ledger_path = tmp_path / "meta" / "readable-footers.parquet"
    _audit(paths, root, ledger_path)

    paths[1].write_bytes(b"not parquet")

    finding = _audit(paths, root, ledger_path)
    assert finding is not None and finding["unreadable_files"] == 1
    assert finding["sample"][0]["file"] == "part-1.parquet"
    # It stays out of the ledger until it reads cleanly again.
    assert _audit(paths, root, ledger_path)["unreadable_files"] == 1


def test_a_deleted_file_is_reported_and_dropped_from_the_ledger(tmp_path):
    root, paths = _files(tmp_path, 2)
    ledger_path = tmp_path / "meta" / "readable-footers.parquet"
    _audit(paths, root, ledger_path)

    paths[0].unlink()

    assert _audit(paths, root, ledger_path)["unreadable_files"] == 1
    assert pl.read_parquet(ledger_path)["path"].to_list() == [str(paths[1])]


def test_a_damaged_ledger_means_reading_every_footer(tmp_path):
    root, paths = _files(tmp_path, 2)
    ledger_path = tmp_path / "readable-footers.parquet"
    ledger_path.write_bytes(b"garbage")

    assert _audit(paths, root, ledger_path) is None
    assert sorted(pl.read_parquet(ledger_path)["path"].to_list()) == sorted(map(str, paths))
