"""Packed raw-archive days read exactly like loose ones, and packing never loses a payload."""

from __future__ import annotations

import gzip
import json
from datetime import date, datetime, timezone
from pathlib import Path

import pytest
from click.testing import CliRunner

from cnequity.cli.main import cli
from cnequity.config import Config
from cnequity.storage.raw_archive import RawArchiveError, RawPayloadArchive
from cnequity.storage.raw_pack import PAYLOADS, SIDECARS, pack_day, pack_raw_archive

OLD = datetime(2026, 10, 1, 9, tzinfo=timezone.utc)
TODAY = date(2026, 11, 24)


def _day(meta: Path, dataset="announcement_index", source="cninfo", day="2026-10-01") -> Path:
    return meta / "raw" / dataset / f"source={source}" / f"captured_date={day}"


def _seed(meta: Path) -> tuple[RawPayloadArchive, list]:
    archive = RawPayloadArchive(meta)
    records = [
        archive.archive(
            "announcement_index",
            {"page": page, "rows": ["same text"] * 20},
            source="cninfo",
            captured_at=OLD,
            request_params={"page": page},
            observation_id=f"run:{page}",
        )
        for page in range(5)
    ]
    # Two observations of identical bytes share one payload, as CNINFO pages can.
    records.append(
        archive.archive(
            "announcement_index",
            {"page": 0, "rows": ["same text"] * 20},
            source="cninfo",
            captured_at=OLD,
            request_params={"page": 0, "retry": 1},
            observation_id="run:0:retry",
        )
    )
    records.append(
        archive.archive(
            "announcement_index",
            b"%PDF-1.4 report",
            source="cninfo",
            captured_at=OLD,
            payload_format="pdf",
            observation_id="run:pdf",
        )
    )
    return archive, records


def test_a_packed_day_reads_lists_and_finds_like_a_loose_one(tmp_path):
    meta = tmp_path / "meta"
    archive, records = _seed(meta)
    day = _day(meta)
    before = {record.metadata_path: archive.read(record) for record in records}
    listed = {record.metadata_path for record in archive.records("announcement_index")}

    report = pack_day(day)

    assert sorted(p.name for p in day.iterdir()) == [PAYLOADS, SIDECARS]
    assert report["files"] == len(listed) + len({r.payload_path for r in records})
    fresh = RawPayloadArchive(meta)
    assert {r.metadata_path for r in fresh.records("announcement_index")} == listed
    for record in records:
        assert fresh.read(record) == before[record.metadata_path]
        assert fresh.read(fresh.record(record.metadata_path)) == before[record.metadata_path]
        assert fresh.read(record.to_dict()) == before[record.metadata_path]
    found = fresh.sidecars(
        "announcement_index", "cninfo", name_glob=f"{records[1].payload_sha256}*"
    )
    assert [sidecar["observation_id"] for _, sidecar in found] == ["run:1"]
    assert fresh.stored_stat(records[0].payload_path).st_size == (day / PAYLOADS).stat().st_size
    with pytest.raises(FileNotFoundError):
        fresh.record(Path(records[0].metadata_path).with_name("absent.json"))


def test_archiving_into_a_packed_day_reuses_the_pack_and_the_next_pack_merges(tmp_path):
    meta = tmp_path / "meta"
    archive, records = _seed(meta)
    day = _day(meta)
    pack_day(day)

    again = archive.archive(
        "announcement_index",
        {"page": 1, "rows": ["same text"] * 20},
        source="cninfo",
        captured_at=OLD,
        request_params={"page": 1},
        observation_id="run:1",
    )
    assert again.metadata_path == records[1].metadata_path
    assert sorted(p.name for p in day.iterdir()) == [PAYLOADS, SIDECARS], "nothing rewritten"

    late = archive.archive(
        "announcement_index",
        {"page": 9},
        source="cninfo",
        captured_at=OLD,
        observation_id="late",
    )
    assert (meta / late.payload_path).exists() and (meta / late.metadata_path).exists()
    assert archive.read(late) == json.dumps({"page": 9}).encode()

    pack_day(day)
    assert sorted(p.name for p in day.iterdir()) == [PAYLOADS, SIDECARS]
    assert len(RawPayloadArchive(meta).records("announcement_index")) == len(records) + 1
    assert RawPayloadArchive(meta).read(late) == json.dumps({"page": 9}).encode()


def test_a_corrupt_loose_payload_stops_its_day_and_deletes_nothing(tmp_path):
    meta = tmp_path / "meta"
    _archive, records = _seed(meta)
    day = _day(meta)
    victim = meta / records[0].payload_path
    victim.write_bytes(gzip.compress(b"something else", mtime=0))
    loose = sorted(p.name for p in day.iterdir())

    report = pack_raw_archive(
        Config(data_root=tmp_path, raw_archive_pack_after_days=7), apply=True, today=TODAY
    )

    assert report["failed"] and "digest" in report["failed"][0]["error"]
    assert sorted(p.name for p in day.iterdir()) == loose


def test_a_packed_payload_whose_bytes_changed_is_refused(tmp_path):
    meta = tmp_path / "meta"
    archive, records = _seed(meta)
    record = records[0].to_dict() | {"payload_sha256": "0" * 64}
    pack_day(_day(meta))
    with pytest.raises(RawArchiveError, match="digest"):
        RawPayloadArchive(meta).read(record)


def test_only_days_old_enough_are_packed_and_the_cli_previews_first(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path, raw_archive_pack_after_days=7)
    archive, _ = _seed(cfg.meta_root)
    archive.archive(
        "announcement_index",
        {"fresh": True},
        source="cninfo",
        captured_at=datetime(2026, 11, 20, tzinfo=timezone.utc),
    )

    preview = pack_raw_archive(cfg, apply=False, today=TODAY)
    assert (preview["days"], preview["applied"]) == (1, False)
    assert not (_day(cfg.meta_root) / PAYLOADS).exists()

    monkeypatch.setattr("cnequity.cli.storage_cmds._cfg", lambda _: cfg)
    monkeypatch.setattr("cnequity.storage.raw_pack.date", _Today)
    result = CliRunner().invoke(cli, ["storage", "raw-pack", "--apply"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["days"] == 1
    assert (_day(cfg.meta_root) / PAYLOADS).exists()
    fresh = _day(cfg.meta_root, day="2026-11-20")
    assert not (fresh / PAYLOADS).exists() and any(fresh.glob("*.json"))
    cfg.raw_archive_pack_after_days = 0
    assert pack_raw_archive(cfg, apply=False)["days"] == 0


class _Today(date):
    @classmethod
    def today(cls):
        return TODAY


def test_a_snapshot_export_carries_the_packs(tmp_path):
    meta = tmp_path / "meta"
    _archive, records = _seed(meta)
    pack_day(_day(meta))
    exported = RawPayloadArchive(meta).export_files("announcement_index")
    names = {path.name for path in exported}
    assert names == {PAYLOADS, SIDECARS}
    (meta / _day(meta).relative_to(meta) / PAYLOADS).unlink()
    with pytest.raises(RawArchiveError, match="missing raw archive payload"):
        RawPayloadArchive(meta).export_files("announcement_index")


def test_a_packed_local_copy_wins_over_an_external_location(tmp_path):
    meta = tmp_path / "lake" / "meta"
    external = tmp_path / "external"
    external.mkdir()
    archive, records = _seed(meta)
    pdf = records[-1]
    pack_day(_day(meta))
    archive.register_external("announcement_index", "cninfo", external)
    assert RawPayloadArchive(meta).read(pdf) == b"%PDF-1.4 report"
