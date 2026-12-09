"""A payload archived again under another Python's gzip is the same payload."""

from __future__ import annotations

import gzip
import zlib

import pytest

from cnequity.storage import raw_archive
from cnequity.storage.raw_archive import RawArchiveError, RawPayloadArchive

PAYLOAD = b'{"list": [["600000", "PUDONG BANK", 10.1]]}' * 50


def _other_gzip(data: bytes, mtime: int = 0) -> bytes:
    """Gzip as another interpreter writes it: same content, other bytes."""
    deflate = zlib.compressobj(1, zlib.DEFLATED, -zlib.MAX_WBITS)
    body = deflate.compress(data) + deflate.flush()
    header = b"\x1f\x8b\x08\x00" + mtime.to_bytes(4, "little") + b"\x04\x03"
    trailer = zlib.crc32(data).to_bytes(4, "little") + len(data).to_bytes(4, "little")
    return header + body + trailer


def _archive(tmp_path):
    archive = RawPayloadArchive(tmp_path / "meta", datasets=["exchange_boards"])
    return archive.archive(
        "exchange_boards",
        PAYLOAD,
        source="exchange",
        request_params={"key": "sse-2026-12-09"},
        observation_id="anonymous:exchange:sse-2026-12-09:scope=reuse",
        payload_format="bytes",
        http_metadata={"wire_exact": True},
    )


def test_the_same_payload_from_another_gzip_reuses_the_stored_copy(tmp_path, monkeypatch):
    first = _archive(tmp_path)
    assert gzip.decompress(_other_gzip(PAYLOAD)) == PAYLOAD
    assert _other_gzip(PAYLOAD) != gzip.compress(PAYLOAD, mtime=0)

    monkeypatch.setattr(raw_archive.gzip, "compress", _other_gzip)
    again = _archive(tmp_path)

    assert again.payload_path == first.payload_path
    assert again.compressed_bytes == first.compressed_bytes
    archive = RawPayloadArchive(tmp_path / "meta", datasets=["exchange_boards"])
    assert archive.read(again) == PAYLOAD


def test_a_stored_payload_whose_content_changed_is_still_refused(tmp_path):
    first = _archive(tmp_path)
    stored = tmp_path / "meta" / first.payload_path
    stored.chmod(0o600)
    stored.write_bytes(gzip.compress(PAYLOAD.replace(b"10.1", b"99.9"), mtime=0))

    with pytest.raises(RawArchiveError):
        _archive(tmp_path)
