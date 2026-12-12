"""The raw archive masks credentials with the core's rule and keeps the request key apart."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from cnequity.sources.archive import PayloadArchive
from cnequity.storage.raw_archive import (
    RawPayloadArchive,
    sanitize_request_params,
    sanitize_url,
)


def test_params_are_masked_by_the_core_rule():
    kept = sanitize_request_params(
        {
            "key": "k",
            "auth": "a",
            "private_key": "p",
            "csrf_token": "c",
            "proxy": "http://u:p@127.0.0.1:1",
            "page_token": "cursor",
            "NextToken": "cursor",
            "headers": {"Cookie": "c", "Accept": "json"},
            "symbol": "600000.SH",
        }
    )
    assert kept == {
        "key": "<redacted>",
        "auth": "<redacted>",
        "private_key": "<redacted>",
        "csrf_token": "<redacted>",
        "proxy": "<redacted>",
        "page_token": "cursor",
        "NextToken": "cursor",
        "headers": {"Cookie": "<redacted>", "Accept": "json"},
        "symbol": "600000.SH",
    }


def test_urls_lose_userinfo_and_credential_values_only():
    assert sanitize_url("https://x.test/a?b=1&c=%E4%B8%AD") == "https://x.test/a?b=1&c=%E4%B8%AD"
    masked = sanitize_url("https://u:pw@x.test/a?token=t&pageToken=p")
    assert "pw" not in masked and "token=t" not in masked and "pageToken=p" in masked


def _archive(tmp_path):
    return RawPayloadArchive(tmp_path / "meta", enabled=True, datasets=["d"])


def test_the_request_key_is_kept_apart_from_the_params(tmp_path):
    archive = _archive(tmp_path)
    PayloadArchive(archive, "d", source="s").put(
        "s", "bars:2024-01-02", "https://x.test/a?key=secret", {"key": "secret"}, 200, b"{}"
    )
    (record,) = archive.records("d")
    assert record.key == "bars:2024-01-02"
    assert record.request_params == {"key": "<redacted>"}
    since = datetime.now(timezone.utc) - timedelta(minutes=1)
    assert archive.latest_answer("d", "s", "bars:2024-01-02", since=since) == b"{}"


def test_a_sidecar_from_before_request_key_is_still_found(tmp_path):
    archive = _archive(tmp_path)
    record = archive.archive("d", b"[1]", source="s", response_status=200, payload_format="bytes")
    path = archive.meta_root / record.metadata_path
    sidecar = json.loads(path.read_text())
    sidecar.pop("request_key")
    sidecar["request_params"] = {"key": "old:1"}  # where the old adapter kept it, unmasked
    path.write_text(json.dumps(sidecar))
    since = datetime.now(timezone.utc) - timedelta(minutes=1)
    assert archive.latest_answer("d", "s", "old:1", since=since) == b"[1]"
