"""A fetcher's raw archive: every response a source returned, kept as it arrived.

The answers go into a :class:`~equitylake_core.raw_store.RawStore` under
``<home>/raw/<kind>/source=<source>/captured_date=<day>/``, one sidecar per
answer. The first folder is the kind of request (:func:`request_kind`): one
answer may serve several datasets, so the fetcher files it by what was asked.
A market that knows the dataset an answer is for uses the store directly.

:func:`migrate_layout` moves an archive of the earlier layout
(``raw/<source>/<day>/<sha256>.gz`` with one ``index.jsonl`` a day) into this one.
"""

from __future__ import annotations

import gzip
import json
import re
import shutil
from collections.abc import Iterator, Mapping
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from equitylake_core.raw_store import (
    REDACTED,
    RawRecord,
    RawStore,
    is_credential_name,
    redact_url,
)

__all__ = [
    "is_credential_name",
    "migrate_layout",
    "old_layout_days",
    "RawArchive",
    "redact_url",
    "REDACTED",
    "request_kind",
]

#: The earlier layout's index of one source's day.
INDEX = "index.jsonl"
_DAY = re.compile(r"\d{4}-\d{2}-\d{2}\Z")
_SINCE_EVER = datetime(1970, 1, 1, tzinfo=timezone.utc)


def request_kind(key: str) -> str:
    """What a request asks for: its key up to the first ``/`` or ``#`` (``bars/2024-01-02`` is ``bars``)."""
    return re.split(r"[/#]", key, maxsplit=1)[0] or "request"


class RawArchive:
    """Where a :class:`~equitylake_core.source.Fetcher` keeps every answer, in a store at *home*."""

    def __init__(self, home: str | Path):
        self.store = RawStore(home)

    def put(
        self,
        source: str,
        key: str,
        url: str,
        params: Mapping[str, str],
        status: int,
        body: bytes,
        *,
        fetched_at: datetime | None = None,
    ) -> RawRecord:
        """Keep *body*, the answer to request *key*; returns its record."""
        return self.store.archive(
            request_kind(key),
            body,
            source=source,
            request_params=dict(params),
            captured_at=fetched_at,
            url=url,
            response_status=status,
            payload_format="bytes",
            http_metadata={"wire_exact": True},
            # One sidecar per answer to each request: two requests may get the same bytes.
            observation_id=f"{key}|{status}",
            request_key=key,
        )

    def entries(self, source: str) -> Iterator[dict]:
        """Every response kept for *source*, in the order fetched."""
        root = self.store.root
        if not root.is_dir():
            return
        found: list[RawRecord] = []
        for kind in sorted(path.name for path in root.iterdir() if path.is_dir()):
            for _path, sidecar in self.store.sidecars(kind, source):
                sidecar.pop("schema_version", None)
                found.append(self.store.record_type(**sidecar))
        found.sort(key=lambda record: record.captured_at)
        for record in found:
            yield {
                "key": record.key,
                "url": record.url,
                "params": record.request_params,
                "status": record.response_status,
                "bytes": record.payload_bytes,
                "sha256": record.payload_sha256,
                "fetched_at": record.captured_at,
                "day": record.captured_at[:10],
                "metadata_path": record.metadata_path,
                "payload_path": record.payload_path,
                "payload_sha256": record.payload_sha256,
                "payload_bytes": record.payload_bytes,
                "compressed_bytes": record.compressed_bytes,
                "compression": record.compression,
            }

    def body(self, source: str, entry: Mapping[str, object]) -> bytes:
        """The body an :meth:`entries` *entry* refers to."""
        return self.store.read(entry)

    def fresh(
        self, source: str, key: str, max_age: float, *, now: datetime | None = None
    ) -> bytes | None:
        """The newest successful answer to *key* fetched within *max_age* seconds, if kept.

        Only the days that window reaches are read.
        """
        at = now or datetime.now(timezone.utc)
        return self.store.latest_answer(
            request_kind(key), source, key, since=at - timedelta(seconds=max_age), until=at
        )

    def latest(self, source: str, key: str) -> bytes | None:
        """The body of the most recent successful response for request *key*, if kept."""
        return self.store.latest_answer(request_kind(key), source, key, since=_SINCE_EVER)


# --- the earlier layout ------------------------------------------------------------


def old_layout_days(home: str | Path) -> list[Path]:
    """Day folders of the earlier layout under *home*'s archive: ``raw/<source>/<day>/index.jsonl``."""
    root = Path(home) / "raw"
    if not root.is_dir():
        return []
    return [
        day
        for source in sorted(path for path in root.iterdir() if path.is_dir())
        for day in sorted(path for path in source.iterdir() if path.is_dir())
        if _DAY.match(day.name) and (day / INDEX).is_file()
    ]


def migrate_layout(home: str | Path, *, apply: bool) -> dict[str, Any]:
    """Move every answer of the earlier layout into sidecars, a day at a time.

    Each answer is kept again through :class:`RawArchive` (its time, request
    and status as recorded; the store checks each payload as it keeps it), and
    only then is the old day folder removed. Running again resumes with the
    days not moved yet.
    """
    days = old_layout_days(home)
    report: dict[str, Any] = {"days": len(days), "affected": 0, "bytes": 0}
    for day in days:
        lines = [
            json.loads(line)
            for line in (day / INDEX).read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        report["affected"] += len(lines)
        report["bytes"] += sum(int(entry["bytes"]) for entry in lines)
        if not apply:
            continue
        archive = RawArchive(home)
        source = day.parent.name
        for entry in lines:
            with gzip.open(day / f"{entry['sha256']}.gz", "rb") as handle:
                body = handle.read()
            if len(body) != int(entry["bytes"]):
                raise ValueError(
                    f"{day}: {entry['sha256']} holds {len(body)} bytes, not {entry['bytes']}"
                )
            kept = archive.put(
                source,
                entry["key"],
                entry["url"],
                entry["params"],
                int(entry["status"]),
                body,
                fetched_at=datetime.fromisoformat(entry["fetched_at"]),
            )
            if kept.payload_sha256 != entry["sha256"]:
                raise ValueError(f"{day}: {entry['sha256']} decodes to another digest")
        shutil.rmtree(day)
        if not any(day.parent.iterdir()):
            day.parent.rmdir()
    return report
