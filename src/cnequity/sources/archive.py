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


def kept_archive(
    config, dataset: str, *, source: str, when: str = "enabled", run_id: str | None = None
) -> PayloadArchive | None:
    """Keep *dataset*'s answers beside the publish, not as its sealed evidence.

    ``None`` without a lake. *when* says what switches it on: ``"enabled"``, the
    raw archive as a whole, for a source that serves only its current state, so
    the kept answers are the only record of what it said before; ``"listed"``,
    ``[raw_archive]`` naming the dataset, for bulk that can be asked again; or
    ``"always"``, for answers a later run reuses instead of asking.
    """
    if config is None or not hasattr(config, "meta_root"):
        return None
    if when == "enabled" and not getattr(config, "raw_archive_enabled", True):
        return None
    if when == "listed" and not config.should_archive_raw(dataset):
        return None
    from cnequity.storage.raw_archive import raw_archive

    return PayloadArchive(raw_archive(config, dataset), dataset, source=source, run_id=run_id)


def captured_archive(
    config, dataset: str, *, source: str, run_id: str | None, request_scope: str
) -> PayloadArchive | None:
    """The run's capture of *dataset*'s answers, which its publish seals; ``None`` when off."""
    from cnequity.sources.raw_capture import configured_archive

    kept = configured_archive(
        config, dataset, run_id=run_id, request_scope=request_scope, source=source
    )
    if kept is None:
        return None
    return PayloadArchive(kept, dataset, source=source, run_id=run_id, request_scope=request_scope)
