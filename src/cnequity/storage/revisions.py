"""Committed dataset revisions and immutable change receipts.

Coverage watermarks answer how far a dataset reaches; they do not identify its
contents.  A repair to an old partition therefore needs a separate, monotonic
revision that downstream caches and research artifacts can pin.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import shutil
import stat
import uuid
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from cnequity.config.retention import revision_keep
from cnequity.domain.datasets import DATASETS
from cnequity.file_lock import lake_mutation_lock
from cnequity.meta_layout import LEGACY_STATE, REVISION_RECORDS, STORAGE_RECORD
from cnequity.storage.state import StateStore

logger = logging.getLogger(__name__)

#: ``storage`` of a revision published into the lake catalog instead of a generation.


class DiskSpaceError(RuntimeError):
    """A publish would not fit, or a write ran out of space.

    The unfinished generation is removed before this is raised. The current
    pointer stays on the previous generation.
    """


class RevisionConsistencyError(RuntimeError):
    """Raised when a committed-revision pointer or receipt is incomplete.

    A lake with no pointer is an old, supported layout and is read directly.
    Once a pointer exists, however, silently falling back to the mutable legacy
    directory could expose a half-published compact.  Readers therefore fail
    closed on a malformed pointer instead of mixing generations.
    """


#: A revision whose rows only the lake catalog holds: its generation path is never created.
STORAGE_CATALOG = "catalog"
# Room for the receipt and the directory entries around the new files. The
# receipt no longer carries the whole gap index, so this is a bound, not a
# measurement of that old payload.
_RECEIPT_ALLOWANCE_BYTES = 1024 * 1024


#: Receipt metadata a new revision inherits from the previous one when its
#: writer does not restate it. ``adj_factors``' reviewed source overrides and
#: event proofs describe the dataset, not one derive run.
_CARRIED_RECEIPT_METADATA: dict[str, tuple[str, ...]] = {
    "adj_factors": ("factor_source_overrides", "factor_event_proofs"),
}


def _reject_symlink_path(path: Path, *, label: str = "path") -> None:
    """Reject user-controlled symlink ancestors without rejecting macOS aliases.

    ``RevisionStore`` is deliberately lower-level than ``SnapshotStore`` and
    cannot import its path helpers without creating a cycle.  Keep the same
    lexical walk here: resolving first would make a configured ``meta_root``
    symlink indistinguishable from a real metadata root, while macOS's
    root-owned ``/var`` (and ``/tmp``) aliases are safe and expected for test
    and temporary lakes.
    """

    lexical = Path(path).expanduser()
    if not lexical.is_absolute():
        lexical = Path.cwd() / lexical
    cursor = Path(lexical.anchor)
    for index, part in enumerate(lexical.parts):
        if part == lexical.anchor:
            continue
        cursor = cursor / part
        try:
            info = cursor.lstat()
        except FileNotFoundError:
            # No descendant can exist below an absent component.  The caller
            # may create it after all existing ancestors have been checked.
            break
        trusted_system_alias = (
            cursor != lexical
            and cursor.parent == Path(lexical.anchor)
            and cursor.name in {"var", "tmp"}
            and getattr(info, "st_uid", -1) == 0
        )
        if stat.S_ISLNK(info.st_mode) and not trusted_system_alias:
            raise ValueError(f"{label} contains symlink ancestor: {cursor}")
        if trusted_system_alias:
            continue
        if index < len(lexical.parts) - 1 and not stat.S_ISDIR(info.st_mode):
            raise ValueError(f"{label} ancestor is not a directory: {cursor}")


def sha256_file(path: Path) -> str:
    """Return a streaming SHA-256 digest for *path*."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


@dataclass(frozen=True)
class RevisionFile:
    """One curated file changed by a committed dataset mutation."""

    path: str
    size_bytes: int
    sha256: str


@dataclass(frozen=True)
class DatasetRevision:
    """Immutable receipt for one committed dataset generation."""

    dataset: str
    revision: int
    revision_id: str
    committed_at: str
    run_id: str
    schema_version: int
    contract_fingerprint: str
    content_digest: str
    changed_partitions: tuple[str, ...]
    files: tuple[RevisionFile, ...]
    metadata: dict[str, Any]
    # The immutable copy-on-write generation selected by ``current.json``.
    # These fields default so receipts written by older releases remain
    # deserializable and continue to provide the old changed-file contract.
    generation_path: str = ""
    generation_files: tuple[RevisionFile, ...] = ()
    pointer_path: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _free_bytes(path: Path) -> int | None:
    try:
        return shutil.disk_usage(path).free
    except OSError:
        return None


def _partition_of(relative: Path) -> str:
    """Top-level partition directory of a dataset-relative file ('' for root files)."""
    return relative.parts[0] if len(relative.parts) > 1 else ""


class RevisionStore:
    """Read a lake's published revisions, from its catalog or, before the upgrade, its files."""

    def __init__(
        self,
        meta_root: Path,
        curated_root: Path,
        derived_root: Path | None = None,
        *,
        create: bool = True,
    ):
        self.meta_root = Path(meta_root).expanduser()
        # ``root.mkdir`` below is the first filesystem mutation performed by
        # this store.  Validate the lexical metadata root before it so a user
        # symlink cannot redirect receipts, generations, or the mutation lock
        # outside the configured lake.
        _reject_symlink_path(self.meta_root, label="metadata root")
        self.curated_root = Path(curated_root).resolve()
        # Keep the historical two-argument constructor.  A store created for
        # a configured lake can still publish derived datasets by using the
        # sibling ``derived`` root; callers with a non-standard layout may
        # provide it explicitly as the third argument.
        self.derived_root = (
            Path(derived_root).resolve()
            if derived_root is not None
            else self.curated_root.parent / "derived"
        )
        _reject_symlink_path(self.meta_root / LEGACY_STATE, label="state root")
        self.root = self.meta_root / REVISION_RECORDS
        _reject_symlink_path(self.root, label="revision root")
        if create:
            self.root.mkdir(parents=True, exist_ok=True)
        # Leave the retired ``meta/state/`` directory alone. Constructing
        # ``StateStore`` creates it, and reading a missing dataset file creates
        # its lock. Open it only when an older release's file is still there.
        self._state = None

    @property
    def state(self) -> StateStore:
        if self._state is None:
            self._state = StateStore(self.meta_root)
        return self._state

    def _layer_root(self, dataset: str) -> Path:
        """Return the mutable layer root for *dataset*.

        ``resolve_committed_root`` constructs a store with the logical layer
        as its second argument (which may itself be ``derived``), while the
        finalize path constructs one with both configured roots.  Supporting
        both shapes keeps old callers working and makes a derived commit use
        the right source bytes rather than accidentally copying curated data.
        """

        spec = DATASETS.get(dataset)
        if spec is not None and spec.layer == "derived":
            if self.curated_root.name == "derived":
                return self.curated_root
            return self.derived_root
        return self.curated_root

    @staticmethod
    def _assert_regular(path: Path) -> os.stat_result:
        try:
            info = path.lstat()
        except FileNotFoundError:
            raise FileNotFoundError(path) from None
        if stat.S_ISLNK(info.st_mode):
            raise RevisionConsistencyError(f"revision path is a symlink: {path}")
        if not stat.S_ISREG(info.st_mode):
            raise RevisionConsistencyError(f"revision path is not a regular file: {path}")
        return info

    @classmethod
    def _walk_files(cls, root: Path) -> list[Path]:
        """List parquet files under *root* without following symlinks."""

        if not root.exists():
            return []
        try:
            root_info = root.lstat()
        except FileNotFoundError:
            return []
        if stat.S_ISLNK(root_info.st_mode):
            raise RevisionConsistencyError(f"revision dataset root is a symlink: {root}")
        if not stat.S_ISDIR(root_info.st_mode):
            raise RevisionConsistencyError(f"revision dataset root is not a directory: {root}")
        out: list[Path] = []

        def visit(directory: Path) -> None:
            try:
                with os.scandir(directory) as iterator:
                    entries = sorted(iterator, key=lambda entry: entry.name)
            except FileNotFoundError:
                raise RevisionConsistencyError(
                    f"revision dataset disappeared: {directory}"
                ) from None
            for entry in entries:
                info = entry.stat(follow_symlinks=False)
                path = Path(entry.path)
                if stat.S_ISLNK(info.st_mode):
                    raise RevisionConsistencyError(f"revision path is a symlink: {path}")
                if stat.S_ISDIR(info.st_mode):
                    visit(path)
                elif stat.S_ISREG(info.st_mode) and path.suffix == ".parquet":
                    out.append(path)
                elif not stat.S_ISREG(info.st_mode):
                    raise RevisionConsistencyError(f"revision path is not regular: {path}")

        visit(root)
        return out

    def pointer_path(self, dataset: str) -> Path:
        """Path to the atomic committed-generation pointer for *dataset*."""
        path = self.root / dataset / "current.json"
        _reject_symlink_path(path, label="revision pointer")
        return path

    def generation_root(self, dataset: str, revision_id: str) -> Path:
        """Return the immutable generation directory for a dataset revision."""
        path = self.root / "data" / dataset / revision_id
        _reject_symlink_path(path, label="revision generation")
        return path

    @staticmethod
    def _safe_relative(raw: str) -> Path:
        path = Path(raw)
        if path.is_absolute() or not path.parts or ".." in path.parts:
            raise RevisionConsistencyError(f"unsafe revision path: {raw}")
        return path

    def _safe_meta_path(self, relative: Path, *, label: str) -> Path:
        """Resolve an internal metadata path while rejecting link ancestors."""

        cursor = self.meta_root
        for part in relative.parts:
            cursor = cursor / part
            try:
                info = cursor.lstat()
            except FileNotFoundError:
                # The final existence/type check below produces the useful
                # missing-generation/receipt error at the call site.
                continue
            if stat.S_ISLNK(info.st_mode):
                raise RevisionConsistencyError(f"revision {label} path is a symlink: {cursor}")
        resolved = cursor.resolve()
        try:
            resolved.relative_to(self.meta_root.resolve())
        except ValueError as exc:
            raise RevisionConsistencyError(f"revision {label} escapes meta root: {cursor}") from exc
        return resolved

    def _catalog_records(self):
        """The catalog's record of this lake's revisions, or ``None`` while its files are read."""
        from cnequity.storage.revision_records import records_for

        return records_for(self.meta_root)

    def current_pointer(self, dataset: str) -> dict[str, Any] | None:
        """The current revision of *dataset*, as the lake catalog records it.

        See :mod:`cnequity.storage.revision_records`; ``None`` before the lake
        has a catalog.
        """
        records = self._catalog_records()
        if records is None:
            return None
        return records.pointer(dataset)

    _read_pointer = current_pointer

    def current_root(self, dataset: str, *, revision: int | str | None = None) -> Path | None:
        """Resolve the immutable root selected for a query.

        ``revision=None`` is the current revision; a revision number or id
        pins an earlier one. Answered from the lake catalog.
        """
        records = self._catalog_records()
        if records is None:
            if revision is None:
                return None
            raise RevisionConsistencyError(f"unknown retained revision {revision!r} for {dataset}")
        if revision is None:
            pointer = records.pointer(dataset)
            if pointer is None:
                return None
            return self._safe_meta_path(
                self._safe_relative(pointer["generation_path"]), label="generation"
            )
        if isinstance(revision, bool):
            raise ValueError("revision must be a non-negative integer or revision id")
        record = records.find(dataset, revision)
        if record is None:
            raise RevisionConsistencyError(f"unknown retained revision {revision!r} for {dataset}")
        generation = self._safe_meta_path(
            self._safe_relative(record.generation_path), label="generation"
        )
        current = records.current.get(dataset)
        in_catalog = (
            (current is not None and current.revision_id == record.revision_id)
            or record.metadata.get("storage") == STORAGE_CATALOG
            or (dataset, record.revision_id) in records.archived()
        )
        if not generation.is_dir() and not in_catalog:
            raise RevisionConsistencyError(f"revision generation is missing: {generation}")
        is_current = current is not None and current.revision_id == record.revision_id
        if not is_current and not generation.is_dir() and not _snapshot_live(records, record):
            raise RevisionConsistencyError(
                f"revision {record.revision} of {dataset} is no longer retained: catalog "
                "retention expired its snapshot (hold a revision with `cne storage hold` "
                "to keep it)"
            )
        return generation

    def publishes_to_catalog(self) -> bool:
        """Whether this lake publishes new revisions into its catalog (``meta/storage.json``)."""
        try:
            setting = json.loads((self.meta_root / STORAGE_RECORD).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return False
        return isinstance(setting, dict) and setting.get("publish") == STORAGE_CATALOG

    @staticmethod
    def _content_digest(
        dataset: str,
        schema_version: int,
        contract_fingerprint: str,
        files: tuple[RevisionFile, ...],
    ) -> str:
        payload = {
            "dataset": dataset,
            "schema_version": schema_version,
            "contract_fingerprint": contract_fingerprint,
            "files": [asdict(item) for item in files],
        }
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        return hashlib.sha256(encoded).hexdigest()

    def next_catalog_revision(
        self,
        dataset: str,
        *,
        run_id: str,
        files: tuple[RevisionFile, ...],
        changed_partitions: tuple[str, ...],
        schema_version: int,
        contract_fingerprint: str,
        metadata: dict[str, Any] | None = None,
        identity: Mapping[str, Any] | None = None,
    ) -> DatasetRevision:
        """The revision the lake catalog is about to publish for *dataset*.

        Numbered after the highest revision the catalog records. Nothing is
        written here: the caller holds ``lake_mutation_lock`` and records the
        revision in the transaction that publishes its rows, so a publish that
        stops leaves no trace, then calls :meth:`index_catalog_revision`.

        *identity* republishes a revision another lake made (a snapshot being
        restored): its number, id, time, run and content digest are kept, so a
        result that pinned that revision reads it here too. It must be newer
        than every revision this catalog records for the dataset.
        """
        if schema_version < 1:
            raise ValueError("schema_version must be a positive integer")
        if not contract_fingerprint:
            raise ValueError("contract_fingerprint must not be empty")
        records = self._catalog_records()
        previous = None if records is None else records.current.get(dataset)
        history = [] if records is None else records.history(dataset)
        newest = max((record.revision for record in history), default=0)
        revision = newest + 1
        revision_id = uuid.uuid4().hex
        committed_at = datetime.now(timezone.utc).isoformat()
        content_digest = self._content_digest(dataset, schema_version, contract_fingerprint, files)
        if identity is not None:
            revision, revision_id = int(identity["revision"]), str(identity["revision_id"])
            if (
                revision < 0
                or (history and revision <= newest)
                or any(r.revision_id == revision_id for r in history)
            ):
                raise RevisionConsistencyError(
                    f"{dataset}: revision {revision} is not newer than this lake's {newest}"
                )
            committed_at = str(identity.get("committed_at") or committed_at)
            run_id = str(identity.get("run_id") or run_id)
            content_digest = str(identity.get("content_digest") or content_digest)
        receipt = DatasetRevision(
            dataset=dataset,
            revision=revision,
            revision_id=revision_id,
            committed_at=committed_at,
            run_id=run_id,
            schema_version=schema_version,
            contract_fingerprint=contract_fingerprint,
            content_digest=content_digest,
            changed_partitions=tuple(sorted(changed_partitions)),
            files=files,
            metadata={
                **dict(metadata or {}),
                "storage": STORAGE_CATALOG,
                "base_revision_id": None if previous is None else previous.revision_id,
            },
            generation_path=self.generation_root(dataset, revision_id)
            .relative_to(self.meta_root)
            .as_posix(),
            pointer_path=self.pointer_path(dataset).relative_to(self.meta_root).as_posix(),
        )
        if previous is not None:
            for key in _CARRIED_RECEIPT_METADATA.get(dataset, ()):
                if key not in receipt.metadata and key in previous.metadata:
                    receipt.metadata[key] = previous.metadata[key]
        return receipt

    def index_catalog_revision(self, receipt: DatasetRevision) -> None:
        """Bring the dataset's state file up to *receipt*, once the catalog has published it."""
        self._index_state(receipt, None)

    def _index_state(self, receipt: DatasetRevision, receipt_relative: str | None) -> None:
        if receipt_relative is None:
            # The catalog is this revision's only record; a copy in the state
            # file would only go stale. Drop one a release before this left.
            self._drop_state_revision(receipt.dataset)
            return
        with self.state.transaction(receipt.dataset) as state:
            state.update(
                {
                    "revision": receipt.revision,
                    "revision_id": receipt.revision_id,
                    "revision_at": receipt.committed_at,
                    "revision_run_id": receipt.run_id,
                    "schema_version": receipt.schema_version,
                    "contract_fingerprint": receipt.contract_fingerprint,
                    "content_digest": receipt.content_digest,
                    "changed_partitions": list(receipt.changed_partitions),
                    "updated_at": receipt.committed_at,
                }
            )
            if receipt_relative is None:
                # The catalog is this revision's record: it has no receipt or pointer file.
                state.pop("revision_receipt", None)
                state.pop("revision_pointer", None)
            else:
                state["revision_receipt"] = receipt_relative
                state["revision_pointer"] = receipt.pointer_path

    def latest(self, dataset: str) -> DatasetRevision | None:
        """The receipt of *dataset*'s current revision.

        From the lake catalog once it records every revision: the receipt's
        per-file lists are not kept there, and come back empty.
        """
        records = self._catalog_records()
        if records is None:
            return None
        record = records.current.get(dataset)
        return None if record is None else self._revision_of(record)

    def recorded_revision(self, dataset: str, revision: int | str) -> DatasetRevision | None:
        """The revision of *dataset* with this number or id, where the lake catalog records it.

        ``None`` for a lake that still keeps its revisions in receipt files.
        """
        records = self._catalog_records()
        record = None if records is None else records.find(dataset, revision)
        return None if record is None else self._revision_of(record)

    def _revision_of(self, record) -> DatasetRevision:
        return DatasetRevision(
            dataset=record.dataset,
            revision=record.revision,
            revision_id=record.revision_id,
            committed_at=record.committed_at or "",
            run_id=record.run_id or "",
            schema_version=record.schema_version or 0,
            contract_fingerprint=record.contract_fingerprint or "",
            content_digest=record.content_digest or "",
            changed_partitions=record.changed_partitions,
            files=(),
            metadata=dict(record.metadata),
            generation_path=record.generation_path,
            pointer_path=self.pointer_path(record.dataset).relative_to(self.meta_root).as_posix(),
        )

    def _legacy_state_file(self, dataset: str) -> Path:
        """``meta/state/<dataset>.json`` from a release that copied the revision there."""
        return self.meta_root / LEGACY_STATE / f"{dataset}.json"

    def history_after(self, dataset: str, revision_id: str) -> tuple[DatasetRevision, ...]:
        """Return every committed revision after *revision_id*, oldest first.

        Raises :class:`RevisionConsistencyError` when *revision_id* is not
        recorded, was never published, or the chain after it has a gap.
        """
        records = self._catalog_records()
        history = [] if records is None else records.history(dataset)
        by_id = {record.revision_id: record for record in history}
        if revision_id not in by_id:
            raise RevisionConsistencyError(
                f"revision {revision_id} of {dataset} is not in the receipt history"
            )
        start = by_id[revision_id].revision
        by_number: dict[int, list] = {}
        for record in history:
            by_number.setdefault(record.revision, []).append(record)
        current = records.current.get(dataset) if records is not None else None
        out = []
        while current is not None and current.revision_id != revision_id:
            if current.revision <= start:
                raise RevisionConsistencyError(
                    f"revision {revision_id} of {dataset} was never published"
                )
            out.append(self._revision_of(current))
            base = current.metadata.get("base_revision_id")
            if base:
                current = by_id.get(str(base))
            else:
                candidates = by_number.get(current.revision - 1, [])
                current = candidates[0] if len(candidates) == 1 else None
            if current is None:
                raise RevisionConsistencyError(
                    f"the revision before {out[-1].revision} of {dataset} is missing"
                )
        return tuple(reversed(out))

    def _drop_state_revision(self, dataset: str) -> None:
        # The catalog already holds the revision. A missing file has nothing
        # to drop; opening it would create ``meta/state/`` and a lock.
        if not self._legacy_state_file(dataset).is_file():
            return
        if not any(key in self.state.get_payload(dataset) for key in STATE_REVISION_FIELDS):
            return
        with self.state.transaction(dataset) as state:
            for key in STATE_REVISION_FIELDS:
                state.pop(key, None)

    def sync_state(self, dataset: str) -> None:
        """Repair the denormalised state file from the current revision."""
        receipt = self.latest(dataset)
        if receipt is None or receipt.revision == 0:
            return
        self._index_state(receipt, None)

    def sweep(self, *, apply: bool = False) -> dict[str, Any]:
        """Find, and with *apply* repair, a state file that names another revision.

        A publish records its revision in the transaction that publishes its
        rows and updates the dataset's state file afterwards; a process that
        stops between the two leaves the state file one revision behind.
        ``cne run maintain`` runs this daily.
        """

        report: dict[str, Any] = {"applied": apply, "state_synced": []}
        records = self._catalog_records()
        if records is None:
            return report
        with lake_mutation_lock(self.meta_root, blocking=True):
            records = self._catalog_records()
            for dataset, record in sorted((records.current if records else {}).items()):
                if record is None or record.revision == 0:
                    continue
                # The catalog keeps the revision; only a stale copy left in
                # the state file by an older release needs removing. A missing
                # file is not one, and opening it would recreate the lock.
                if not self._legacy_state_file(dataset).is_file():
                    continue
                if any(key in self.state.get_payload(dataset) for key in STATE_REVISION_FIELDS):
                    report["state_synced"].append(dataset)
                    if apply:
                        self.sync_state(dataset)
        return report


#: Revision identity the state file once repeated from the catalog.
STATE_REVISION_FIELDS = (
    "revision",
    "revision_id",
    "revision_at",
    "revision_run_id",
    "schema_version",
    "contract_fingerprint",
    "content_digest",
    "changed_partitions",
    "revision_receipt",
    "revision_pointer",
)


def _snapshot_live(records, record) -> bool:
    """Whether the catalog still holds the snapshot *record* was read from."""
    from cnequity.storage.catalog_bridge import revision_snapshot
    from cnequity.storage.revision_records import _with_reader
    from equitylake_core.catalog import ALIAS

    if (record.dataset, record.revision_id) in records.archived():
        return True  # an archived revision is a table of its own, outside the snapshots

    def live(catalog) -> bool:
        # Where the revision is read from now: retention may have moved it on.
        found = revision_snapshot(catalog, record.dataset, record.revision_id)
        if found is None:
            return False
        (count,) = catalog.execute(
            f"SELECT count(*) FROM ducklake_snapshots('{ALIAS}') WHERE snapshot_id = ?",
            [int(found[0])],
        ).fetchone()
        return bool(count)

    return _with_reader(records.root, live)


def resolve_committed_root(
    dataset_root: Path | str,
    *,
    dataset: str | None = None,
    meta_root: Path | str | None = None,
    revision: int | str | None = None,
) -> Path:
    """Resolve a logical dataset directory to one immutable generation.

    Old lakes have no ``meta/revisions/<dataset>/current.json`` and are
    returned unchanged.  New lakes are resolved through the validated pointer;
    the returned directory is safe to use with both Polars and DuckDB.  The
    helper intentionally returns the logical path for an absent pointer rather
    than requiring callers to know whether a deployment has been migrated.
    """
    logical = Path(dataset_root).expanduser().resolve()
    name = dataset or logical.name
    if meta_root is None:
        # ``.../curated/<dataset>`` and ``.../derived/<dataset>`` are the two
        # supported logical layouts, and any other ``<root>/<layer>/<dataset>``
        # resolves the same way: meta sits beside the layer directory. A caller
        # can pass meta_root explicitly for a custom root or a test fixture.
        meta = logical.parent.parent / "meta"
    else:
        # Preserve the lexical path until RevisionStore performs its lstat
        # boundary check.  Resolving first would turn a user-controlled
        # metadata symlink into an apparently ordinary directory.
        meta = Path(meta_root).expanduser()
    store = RevisionStore(meta, logical.parent, create=False)
    resolved = store.current_root(name, revision=revision)
    if resolved is None and revision is not None:
        raise RevisionConsistencyError(f"no retained revision {revision!r} for {name}")
    if resolved is not None:
        return resolved
    # A lake reads only its catalog: a dataset it records no revision for has
    # no rows, whatever a folder under curated/ or derived/ may still hold.
    # A path that names no lake stays as it is.
    return logical / UNPUBLISHED if is_lake_meta(meta) else logical


#: What a dataset without a revision resolves to on a lake that reads only its
#: catalog: a path that is never created, so every scan of it finds nothing.
UNPUBLISHED = ".unpublished"


class LakeFolderWrite(RuntimeError):
    """A write aimed at a dataset folder of a lake that reads only its catalog."""


def refuse_lake_folder_write(path: Path | str) -> None:
    """Raise :class:`LakeFolderWrite` when *path* is in a lake's ``curated/`` or ``derived/``.

    A lake on its catalog never reads those folders, so a file written there is
    lost without a word: the run reports rows written that no reader will see.
    Writers put rows in a checkout (``LakeWrite.checkout``) and publish it.
    Every other directory (a checkout, staging, a scratch folder, an earlier
    release's lake, which nothing writes) passes.
    """
    target = Path(path).expanduser().absolute()
    for folder in (target, *target.parents):
        if folder.name in ("curated", "derived") and is_lake_meta(folder.parent / "meta"):
            raise LakeFolderWrite(
                f"{target} is under {folder}, which this lake never reads: it reads only "
                "its catalog. Write into a checkout of the lake (LakeWrite.checkout) and "
                "publish it."
            )


def is_lake_meta(meta_root: Path | str) -> bool:
    """Whether *meta_root* is a lake's metadata: every lake records how it stores (``storage.json``)."""
    return (Path(meta_root) / STORAGE_RECORD).is_file()


def committed_revision(
    dataset_root: Path | str,
    *,
    dataset: str | None = None,
    meta_root: Path | str | None = None,
) -> tuple[int, str] | None:
    """Return ``(revision, revision_id)`` selected by the current pointer."""
    logical = Path(dataset_root).expanduser().resolve()
    name = dataset or logical.name
    if meta_root is None:
        meta = logical.parent.parent / "meta"
    else:
        # Keep the configured spelling so RevisionStore can reject a symlink
        # before it is canonicalised.
        meta = Path(meta_root).expanduser()
    store = RevisionStore(meta, logical.parent, create=False)
    pointer = store.current_pointer(name)
    if pointer is None:
        return None
    return int(pointer["revision"]), str(pointer["revision_id"])


def apply_configured_revision_retention(config) -> dict[str, Any] | None:
    """Apply ``[storage.retention]`` after a publishing command, or do nothing.

    ``keep_generations`` of 0 returns ``None`` without reading the lake. The
    default is 5, the same count the storage page uses for a recent
    generation. A failure is reported and does not undo the publication that
    just finished; the next backfill or daily run tries again.
    """
    keep = revision_keep(config)
    if keep == 0:
        return None
    from cnequity.storage.catalog_bridge import catalog_retention
    from cnequity.storage.lifecycle import LifecycleError

    try:
        cat_report = catalog_retention(config, apply=True)
    except (LifecycleError, RevisionConsistencyError, OSError, ValueError) as exc:
        logger.warning("revision retention failed: %s", exc)
        return {
            "status": "failed",
            "keep": keep,
            "error": f"{type(exc).__name__}: {exc}",
            "removed": 0,
            "freed_bytes": 0,
            "datasets": [],
        }
    out: dict[str, Any] = {
        "status": "ok",
        "keep": keep,
        "removed": int(cat_report.get("snapshots_expired", 0)) if cat_report else 0,
        "freed_bytes": int(cat_report.get("bytes_freed", 0) or 0) if cat_report else 0,
        "datasets": [],
    }
    if cat_report is not None:
        out["catalog"] = cat_report
    return out
