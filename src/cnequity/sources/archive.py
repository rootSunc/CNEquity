"""The core archive protocol over CNEquity's raw archive (``storage.raw_archive``).

A core :class:`~equitylake_core.source.Fetcher` keeps every answer through
``put`` and, for a request with ``reuse_within``, asks ``fresh`` first. Only
answers (status 200) are kept: a refusal is not evidence of anything stored.
"""

from __future__ import annotations

import hashlib
import re
from datetime import datetime, timedelta, timezone

_PAGE = re.compile(r"pageNumber=(\d+)")


class PayloadArchive:
    """One dataset's pages in a ``RawPayloadArchive``, under one publisher name.

    *archive* may carry a run capture (``configured_archive``), which the run's
    publish later seals with ``verify_raw_archive``; or none, for answers kept
    only to be reused and replayed.
    """

    def __init__(
        self,
        archive,
        dataset: str,
        *,
        source: str,
        run_id: str | None = None,
        request_scope: str | None = None,
    ):
        self.archive, self.dataset, self.source = archive, dataset, source
        self.run_id, self.request_scope = run_id, request_scope

    def put(self, source, key, url, params, status, body):
        if status != 200:
            return None
        digest = hashlib.sha256(body).hexdigest()[:16]
        page = _PAGE.search(url)
        return self.archive.archive(
            self.dataset,
            body,
            source=self.source,
            request_params=dict(params),
            run_id=self.run_id,
            url=url,
            response_status=status,
            payload_format="bytes",
            http_metadata={"wire_exact": True},
            pagination={"page": int(page.group(1)) if page else 1},
            observation_id=(
                f"{self.run_id or 'anonymous'}:{self.source}:{key}:payload={digest}:"
                f"scope={self.request_scope or 'reuse'}"
            ),
            request_scope=self.request_scope,
            request_key=key,
        )

    def fresh(self, source, key, max_age, *, now: datetime | None = None):
        since = (now or datetime.now(timezone.utc)) - timedelta(seconds=max_age)
        return self.archive.latest_answer(self.dataset, self.source, key, since=since)

    def kept(self, key: str, *, since: datetime, until: datetime | None = None) -> bytes | None:
        """The newest answer to *key* kept between *since* and *until*, however old it is."""
        return self.archive.latest_answer(self.dataset, self.source, key, since=since, until=until)


def kept_archive(config, dataset: str, *, source: str) -> PayloadArchive | None:
    """Keep *dataset*'s answers when ``[raw_archive]`` is on; ``None`` without a lake.

    For a source that serves only its current state (a weight book, a forward
    schedule): the kept answers are the only record of what it said before.
    They sit beside the publish, not as its sealed evidence, so the dataset
    needs no place in ``should_archive_raw``.
    """
    if config is None or not hasattr(config, "meta_root"):
        return None
    if not getattr(config, "raw_archive_enabled", True):
        return None
    from cnequity.storage.raw_archive import RawPayloadArchive

    raw = RawPayloadArchive(
        config.meta_root,
        enabled=True,
        datasets=[dataset],
        compression=getattr(config, "raw_archive_compression", "gzip"),
        max_payload_bytes=getattr(config, "raw_archive_max_payload_bytes", None),
    )
    return PayloadArchive(raw, dataset, source=source)
