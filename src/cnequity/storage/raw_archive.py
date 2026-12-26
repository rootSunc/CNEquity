"""CNEquity's evidence rules over the core raw archive (``equitylake_core.raw_store``).

The core keeps payloads and their sidecars. This module decides which
datasets are archived (configuration), and turns what one fetch archived into
sealed evidence its publish requires: a run captures the exact records its
adapter wrote (:func:`begin_capture`), and :func:`verify_raw_archive` checks
them again before any staging write is allowed.
"""

from __future__ import annotations

import secrets
import threading
from collections.abc import Callable, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path
from typing import Any, cast

from cnequity.meta_layout import lake_dir
from equitylake_core.raw_store import (
    RawArchiveError,
    RawRecord,
    RawStore,
    sanitize_request_params,
    sanitize_url,
)

# Receipt hand-off is deliberately in-memory and owner-scoped.  It is not a
# second archive index: the adapter's ``archive`` call returns a concrete
# ``RawPayloadRecord`` and this channel only lets the caller hand those exact
# records to the publisher after a normalized frame has been built.  A lock is
# required because some source adapters use several request lanes in one run.
_CAPTURE_REGISTRY_GUARD = threading.RLock()
_CAPTURE_REGISTRY_ATTR = "_raw_archive_capture_records"
_CAPTURE_REGISTRY_LOCK_ATTR = "_raw_archive_capture_lock"


@dataclass
class _CaptureBucket:
    """Ephemeral receipt bucket for exactly one logical source observation."""

    nonce: str
    records: list[Any] = field(default_factory=list)
    consumed: bool = False


def _capture_state(owner: object) -> tuple[dict[tuple[str, str, str, str], _CaptureBucket], Any]:
    """Return an owner-local receipt registry and its lock.

    Config is intentionally not given a persisted field for this state.  The
    registry exists only for one process/run and is never serialized into a
    manifest or checkpoint.
    """
    with _CAPTURE_REGISTRY_GUARD:
        registry = getattr(owner, _CAPTURE_REGISTRY_ATTR, None)
        if not isinstance(registry, dict):
            registry = {}
            setattr(owner, _CAPTURE_REGISTRY_ATTR, registry)
        lock = getattr(owner, _CAPTURE_REGISTRY_LOCK_ATTR, None)
        if lock is None:
            lock = threading.RLock()
            setattr(owner, _CAPTURE_REGISTRY_LOCK_ATTR, lock)
    return registry, lock


def _capture_record(
    owner: object,
    record: RawPayloadRecord,
    *,
    run_id: str | None,
    source: str | None,
    request_scope: str | None,
    capture_nonce: str | None,
) -> RawPayloadRecord:
    """Register one adapter-returned record for direct evidence hand-off."""
    registry, lock = _capture_state(owner)
    key = (
        record.dataset,
        str(run_id if run_id is not None else record.run_id or ""),
        str(source if source is not None else record.source),
        str(request_scope if request_scope is not None else record.request_scope or ""),
    )
    with lock:
        bucket = registry.get(key)
        if bucket is None:
            raise RawArchiveError(
                "raw archive capture is not active for the adapter's source/request scope"
            )
        if bucket.consumed:
            raise RawArchiveError("raw archive capture was already consumed")
        if capture_nonce is None and record.capture_nonce is None:
            raise RawArchiveError("raw archive capture is missing its nonce")
        if capture_nonce is not None and capture_nonce != bucket.nonce:
            raise RawArchiveError("raw archive capture was superseded by a newer fetch")
        if record.capture_nonce != bucket.nonce:
            record = replace(record, capture_nonce=bucket.nonce)
        # Retries can return the same immutable observation.  Keep one concrete
        # record per sidecar while preserving distinct observation ids.
        if not any(
            getattr(existing, "metadata_path", None) == record.metadata_path
            for existing in bucket.records
        ):
            bucket.records.append(record)
        return record


def begin_capture(
    owner: object,
    dataset: str,
    run_id: str | None,
    *,
    source: str,
    request_scope: str,
) -> str:
    """Start one logical fetch scope and discard an older receipt for it.

    This is intentionally separate from :class:`RawPayloadArchive` creation:
    a multi-report adapter may reuse one scope while constructing several
    archive helpers.  Top-level adapters call this once before their network
    walk; the resulting bucket is then populated by every exact response in
    that walk.  The lock makes a concurrent lane unable to interleave a reset
    with a record append.
    """
    registry, lock = _capture_state(owner)
    key = (str(dataset), str(run_id or ""), str(source), str(request_scope))
    with lock:
        nonce = secrets.token_hex(32)
        registry[key] = _CaptureBucket(nonce=nonce)
        return nonce


def capture_nonce(
    owner: object,
    dataset: str,
    run_id: str,
    *,
    source: str,
    request_scope: str,
) -> str | None:
    """Return the active nonce for one capture, if it still exists."""
    registry, lock = _capture_state(owner)
    key = (str(dataset), str(run_id), str(source), str(request_scope))
    with lock:
        bucket = registry.get(key)
        return bucket.nonce if bucket is not None else None


def captured_records(
    owner: object,
    dataset: str,
    run_id: str,
    *,
    source: str,
    request_scope: str,
) -> list[RawPayloadRecord]:
    """Return only records captured by this exact source/scope invocation."""
    registry, lock = _capture_state(owner)
    key = (str(dataset), str(run_id), str(source), str(request_scope))
    with lock:
        bucket = registry.get(key)
        return list(bucket.records) if bucket is not None else []


def capture_is_consumed(
    owner: object,
    dataset: str,
    run_id: str,
    *,
    source: str,
    request_scope: str,
    nonce: str,
) -> bool:
    """Return whether the current capture has already been published."""
    registry, lock = _capture_state(owner)
    key = (str(dataset), str(run_id), str(source), str(request_scope))
    with lock:
        bucket = registry.get(key)
        return bucket is None or bucket.nonce != str(nonce) or bucket.consumed


@contextmanager
def capture_publish(
    owner: object,
    dataset: str,
    run_id: str,
    *,
    source: str,
    request_scope: str,
    nonce: str,
):
    """Serialize validation/publish and consume a capture only on success."""
    registry, lock = _capture_state(owner)
    key = (str(dataset), str(run_id), str(source), str(request_scope))
    with lock:
        bucket = registry.get(key)
        if bucket is None or bucket.nonce != str(nonce):
            raise RawArchiveError("raw archive evidence capture is no longer active")
        if bucket.consumed:
            raise RawArchiveError("raw archive evidence capture was already consumed")
        try:
            yield
        except Exception:
            # A failed writer remains retryable with the same concrete source
            # observation; only a successful publish consumes the receipt.
            raise
        else:
            bucket.consumed = True


@dataclass(frozen=True)
class RawPayloadRecord(RawRecord):
    """A core :class:`~equitylake_core.raw_store.RawRecord`, bound to the capture that wrote it."""

    # Ephemeral in-process binding.  It is intentionally not persisted in the
    # sidecar: immutable payload observations may be reused by a later fetch,
    # but only the current capture bucket may turn them into publish evidence.
    capture_nonce: str | None = field(default=None, repr=False, compare=False)


class RawPayloadArchive(RawStore):
    """The core store under ``meta/raw``, archiving only the configured datasets."""

    record_type = RawPayloadRecord

    def __init__(
        self,
        meta_root: Path | str,
        *,
        enabled: bool = True,
        datasets: list[str] | tuple[str, ...] | set[str] | None = None,
        compression: str = "gzip",
        max_payload_bytes: int | None = None,
        capture_owner: object | None = None,
        capture_run_id: str | None = None,
        capture_source: str | None = None,
        capture_scope: str | None = None,
        capture_nonce: str | None = None,
    ):
        super().__init__(meta_root, compression=compression, max_payload_bytes=max_payload_bytes)
        self.enabled = bool(enabled)
        self.datasets = None if datasets is None else frozenset(str(item) for item in datasets)
        # ``capture_owner`` is an ephemeral in-process receipt channel.  It
        # lets a page-oriented adapter hand the exact records it just wrote to
        # its publish boundary without rescanning all sidecars for a run.
        self._capture_owner = capture_owner
        self._capture_run_id = str(capture_run_id) if capture_run_id is not None else None
        self._capture_source = str(capture_source) if capture_source is not None else None
        self._capture_scope = str(capture_scope) if capture_scope is not None else None
        self._capture_nonce = str(capture_nonce) if capture_nonce is not None else None

    @property
    def meta_root(self) -> Path:
        return self.home

    def should_archive(self, dataset: str) -> bool:
        return self.enabled and (self.datasets is None or dataset in self.datasets)

    def _registry_lock(self):
        from equitylake_core.lock import lake_mutation_lock

        return lake_mutation_lock(lake_dir(self.home))

    def archive(  # type: ignore[override]
        self,
        dataset: str,
        payload: Any,
        *,
        source: str,
        request_params: Mapping[str, Any] | None = None,
        captured_at: datetime | None = None,
        run_id: str | None = None,
        url: str | None = None,
        response_status: int | None = None,
        payload_format: str | None = None,
        http_metadata: Mapping[str, Any] | None = None,
        pagination: Mapping[str, Any] | None = None,
        observation_id: str | None = None,
        request_scope: str | None = None,
        request_key: str | None = None,
    ) -> RawPayloadRecord | None:
        """Keep one payload of a configured dataset; ``None`` for one not archived."""
        if not self.should_archive(dataset):
            return None
        record = super().archive(
            dataset,
            payload,
            source=source,
            request_params=request_params,
            captured_at=captured_at,
            run_id=run_id,
            url=url,
            response_status=response_status,
            payload_format=payload_format,
            http_metadata=http_metadata,
            pagination=pagination,
            observation_id=observation_id,
            request_scope=request_scope if request_scope is not None else self._capture_scope,
            request_key=request_key,
        )
        record = replace(cast(RawPayloadRecord, record), capture_nonce=self._capture_nonce)
        if self._capture_owner is not None:
            record = _capture_record(
                self._capture_owner,
                record,
                run_id=self._capture_run_id,
                source=self._capture_source,
                request_scope=record.request_scope,
                capture_nonce=self._capture_nonce,
            )
        return record


def archive_response(
    archive: RawPayloadArchive,
    dataset: str,
    response: Any,
    *,
    source: str,
    request_params: Mapping[str, Any] | None = None,
    run_id: str | None = None,
    url: str | None = None,
    request_scope: str | None = None,
) -> RawPayloadRecord | None:
    """Archive an httpx-like response without retaining request headers."""
    if not archive.enabled:
        return None
    content = getattr(response, "content", None)
    if isinstance(content, bytearray):
        content = bytes(content)
    elif isinstance(content, memoryview):
        content = content.tobytes()
    if not isinstance(content, bytes):
        raise RawArchiveError(
            "HTTP response has no exact wire bytes; refusing to create a replayable archive"
        )
    return archive.archive(
        dataset,
        content,
        source=source,
        request_params=request_params,
        run_id=run_id,
        url=url or str(getattr(response, "url", "") or "") or None,
        response_status=getattr(response, "status_code", None),
        payload_format="bytes",
        request_scope=request_scope,
    )


__all__ = [
    "RawArchiveError",
    "RawPayloadArchive",
    "RawPayloadRecord",
    "archive_response",
    "capture_is_consumed",
    "capture_nonce",
    "capture_publish",
    "captured_records",
    "begin_capture",
    "sanitize_request_params",
    "sanitize_url",
]


# --------------------------------------------------------------------------
# Sealed evidence that a run's exact wire bytes are in the archive. It lives
# here, not with the staging writer, so an adapter that verifies its own
# capture does not have to import the step layer to do it.
# --------------------------------------------------------------------------

#: How a source-evidence repair stages what it verified: the step passes
#: ``steps.http_common.write_fetched``, so the adapter neither imports the step
#: layer nor decides how staging is written.
StageWrite = Callable[..., dict]

_RAW_ARCHIVE_EVIDENCE_SEAL = object()


@dataclass(frozen=True, slots=True, init=False)
class RawArchiveEvidence:
    """A sealed receipt for exact wire observations already in the archive.

    Page-oriented adapters archive before they return their normalized frame,
    so ``write_fetched`` cannot receive source bytes a second time.  The
    receipt is intentionally not a boolean compatibility flag: it carries the
    concrete sidecar/hash identities and is revalidated at the publish
    boundary before any staging write is allowed.
    """

    dataset: str
    run_id: str
    source: str
    request_scope: str
    capture_nonce: str
    record_keys: tuple[tuple[str, str], ...]
    observation_ids: tuple[str, ...]
    _seal: object = field(repr=False, compare=False)

    def __init__(
        self,
        dataset: str,
        run_id: str,
        source: str,
        request_scope: str,
        capture_nonce: str,
        record_keys: tuple[tuple[str, str], ...],
        observation_ids: tuple[str, ...],
        *,
        _seal: object,
    ) -> None:
        if _seal is not _RAW_ARCHIVE_EVIDENCE_SEAL:
            raise TypeError("RawArchiveEvidence must be created by archive verification")
        object.__setattr__(self, "dataset", str(dataset))
        object.__setattr__(self, "run_id", str(run_id))
        object.__setattr__(self, "source", str(source))
        object.__setattr__(self, "request_scope", str(request_scope))
        object.__setattr__(self, "capture_nonce", str(capture_nonce))
        object.__setattr__(self, "record_keys", tuple(record_keys))
        object.__setattr__(self, "observation_ids", tuple(str(item) for item in observation_ids))
        object.__setattr__(self, "_seal", _seal)

    @classmethod
    def _verified(
        cls,
        dataset: str,
        run_id: str,
        source: str,
        request_scope: str,
        capture_nonce: str,
        record_keys: tuple[tuple[str, str], ...],
        observation_ids: tuple[str, ...],
    ) -> RawArchiveEvidence:
        return cls(
            dataset,
            run_id,
            source,
            request_scope,
            capture_nonce,
            record_keys,
            observation_ids,
            _seal=_RAW_ARCHIVE_EVIDENCE_SEAL,
        )


def raw_archive(config, dataset: str, **capture) -> RawPayloadArchive:
    """*dataset*'s raw archive under *config*'s settings."""
    return RawPayloadArchive(
        config.meta_root,
        enabled=True,
        datasets=[dataset],
        compression=getattr(config, "raw_archive_compression", "gzip"),
        max_payload_bytes=getattr(config, "raw_archive_max_payload_bytes", None),
        **capture,
    )


def run_archive(
    config, dataset: str, run_id: str | None, *, source: str, request_scope: str, nonce=None
) -> RawPayloadArchive:
    """*dataset*'s raw archive, writing into one capture of *run_id*.

    The publish seals that capture (:func:`verify_raw_archive`). It is begun
    here unless its *nonce* is given.
    """
    if nonce is None:
        nonce = begin_capture(config, dataset, run_id, source=source, request_scope=request_scope)
    return raw_archive(
        config,
        dataset,
        capture_owner=config,
        capture_run_id=run_id,
        capture_source=source,
        capture_scope=request_scope,
        capture_nonce=nonce,
    )


def verify_raw_archive(
    config,
    dataset: str,
    run_id: str,
    *,
    source: str,
    request_scope: str,
    records: list[RawPayloadRecord] | tuple[RawPayloadRecord, ...] | None = None,
) -> RawArchiveEvidence:
    """Verify and seal exact wire evidence for one run/dataset.

    This is the only factory for :class:`RawArchiveEvidence`.  Listing the
    archive also integrity-checks payload bytes; the additional metadata check
    rejects an adapter that wrote a normalized or otherwise non-wire payload.
    """
    if not run_id:
        raise RawArchiveError(f"{dataset}: raw archive evidence requires a non-empty run_id")
    if not source or not request_scope:
        raise RawArchiveError(f"{dataset}: raw archive evidence requires source and request_scope")
    nonce = capture_nonce(
        config,
        dataset,
        str(run_id),
        source=source,
        request_scope=request_scope,
    )
    if not nonce:
        raise RawArchiveError(
            f"{dataset}: archive capture is not active for source {source!r}, "
            f"scope {request_scope!r}"
        )
    if capture_is_consumed(
        config,
        dataset,
        str(run_id),
        source=source,
        request_scope=request_scope,
        nonce=nonce,
    ):
        raise RawArchiveError(f"{dataset}: archive capture was already consumed")
    archive = raw_archive(config, dataset)
    current = captured_records(
        config,
        dataset,
        str(run_id),
        source=source,
        request_scope=request_scope,
    )
    if records is None:
        selected = current
    else:
        selected = list(records)
        current_keys = {
            (item.metadata_path, item.payload_sha256, item.observation_id) for item in current
        }
        if any(
            item.capture_nonce != nonce
            or (item.metadata_path, item.payload_sha256, item.observation_id) not in current_keys
            for item in selected
        ):
            raise RawArchiveError(
                f"{dataset}: supplied archive records are not from the active capture"
            )
    if not selected:
        raise RawArchiveError(
            f"{dataset}: archive is required but no exact wire observation exists "
            f"for run_id {run_id!r}, source {source!r}, scope {request_scope!r}"
        )
    keys: list[tuple[str, str]] = []
    observation_ids: list[str] = []
    for record in selected:
        if (
            record.dataset != str(dataset)
            or record.run_id != str(run_id)
            or record.source != str(source)
            or record.request_scope != str(request_scope)
            or record.capture_nonce != nonce
            or not record.observation_id
        ):
            raise RawArchiveError(
                f"{dataset}: archive observation is outside the current source/scope"
            )
        if (
            not isinstance(record.http_metadata, dict)
            or record.http_metadata.get("wire_exact") is not True
        ):
            raise RawArchiveError(
                f"{dataset}: archive observation {record.metadata_path!r} "
                "does not carry verified exact wire evidence"
            )
        # ``records`` already reads each payload, but keep this explicit so a
        # receipt is tied to the exact payload it names rather than just the
        # existence of a JSON sidecar.
        archive.record(record.metadata_path)
        keys.append((record.metadata_path, record.payload_sha256))
        observation_ids.append(str(record.observation_id))
    return RawArchiveEvidence._verified(
        dataset,
        str(run_id),
        str(source),
        str(request_scope),
        str(nonce),
        tuple(keys),
        tuple(observation_ids),
    )
