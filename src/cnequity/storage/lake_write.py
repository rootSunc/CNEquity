"""Writes to the lake catalog: check out the partitions a run changes, then publish them.

A run never edits published data in place. It checks out each partition it is
about to change into a folder of its own (``staging/_checkout/<run_id>``),
filled from the catalog's rows and laid out the way the writers lay out a
partition, so the existing merge and dedupe code works on it unchanged.
Publishing replaces exactly the partitions that changed, in one catalog
transaction for every dataset of the write, with the quality checks and the
revision records inside it: readers see all of it or none of it.

A run that dies leaves only its checkout folder; the catalog is untouched. A
dataset whose catalog revision moved after its checkout is refused, so two
writers can never silently overwrite each other's partition.

Only the commit holds the lake lock. Reading, merging and the publication
gate run without it, so a long repair or derivation never keeps another
run waiting; what they computed is protected instead by the checks the
commit makes under the lock: the checkout's base, the inputs a writer names
(:meth:`LakeWrite.expect`) and the revisions its :func:`planned_on` scope
read. A refused write publishes nothing and is run again.

During the move to the catalog the revision store still keeps a receipt and a
pointer per revision (marked ``storage: catalog``, with no generation), so
every reader keyed on them keeps working.
"""

from __future__ import annotations

import contextlib
import contextvars
import json
import os
import re
import shutil
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl

from cnequity.config.resources import resources_for
from cnequity.domain.datasets import DATASETS
from cnequity.meta_layout import LAKE_DIR, lake_dir
from cnequity.storage.catalog_bridge import (
    _partition_predicate,
    lake_root,
)
from cnequity.storage.locator import layer_name
from cnequity.storage.parquet import emit_partition, merge_group_keys
from cnequity.storage.revisions import (
    STORAGE_CATALOG,
    DatasetRevision,
    RevisionFile,
    RevisionStore,
)
from equitylake_core.catalog import (
    ALIAS,
    CATALOG_FILE,
    FILENAME,
    REVISIONS_TABLE,
    Catalog,
    catalog_needs_initialization,
    files_literal,
    quote_identifier,
)
from equitylake_core.catalog_cache import reading
from equitylake_core.lake import InputChanged, PartitionFiles
from equitylake_core.lake import Lake as CoreLake
from equitylake_core.lake import LakeWrite as CoreWrite
from equitylake_core.lock import lake_mutation_lock, lake_read
from equitylake_core.records import (
    READS_TABLE,
    current_revision_id,
    current_revision_ids,
    prepare_record_tables,
)
from equitylake_core.write import (
    Write,
    WriteRejected,
    digest_algorithm,
    rows_digest,
)

CHECKOUT_DIR = "_checkout"

Stamps = dict[str, tuple[int, int]]


def _stamps(directory: Path) -> Stamps:
    if not directory.is_dir():
        return {}
    return {
        path.relative_to(directory).as_posix(): (path.stat().st_size, path.stat().st_mtime_ns)
        for path in directory.rglob("*.parquet")
    }


#: A data file this module placed in the lake: ``<logical stem>.<8 hex>.parquet``.
_LAID_OUT = re.compile(r"^(?P<stem>.+)\.[0-9a-f]{8}\.parquet$")


def lake_file_name(logical: str) -> str:
    """A fresh name in the lake for the partition file *logical* (``part-merged.parquet``)."""
    return f"{Path(logical).stem}.{uuid.uuid4().hex[:8]}.parquet"


def logical_name(path: str | Path) -> str:
    """The partition file a lake data file is (its name without the random part)."""
    found = _LAID_OUT.match(Path(path).name)
    return f"{found['stem']}.parquet" if found else Path(path).name


def _place(source: Path, target: Path) -> None:
    """Make *target* the same file as *source*: a hard link, or a copy across volumes."""
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.link(source, target)
    except OSError:
        shutil.copy2(source, target)


class PlanScope:
    """The catalog revision of every dataset when a writer started reading.

    A writer that plans from the published rows (a repair, a derivation)
    does not hold the lake lock while it reads, merges and runs the gate;
    only its commit does. Each :class:`LakeWrite` opened inside the scope
    then refuses to publish a dataset another write has published since the
    scope opened: what it computed may rest on rows that are gone. Its own
    commits move the scope along, so a writer may publish a dataset twice.
    """

    def __init__(self, revisions: dict[str, str]):
        self.revisions = revisions

    def check(self, catalog: Catalog, datasets) -> None:
        for dataset in datasets:
            if _catalog_revision(catalog, dataset) != self.revisions.get(dataset):
                raise InputChanged(dataset)


_SCOPE: contextvars.ContextVar[PlanScope | None] = contextvars.ContextVar(
    "plan_scope", default=None
)


@contextlib.contextmanager
def planned_on(config) -> Iterator[PlanScope | None]:
    """Pin what the block reads to the lake's current revisions; see :class:`PlanScope`.

    Use it where the block starts reading. Nested, the outer scope holds. A
    lake without a catalog yet has nothing to pin, and gets ``None``.
    """
    outer = _SCOPE.get()
    if outer is not None:
        yield outer
        return
    root = lake_root(config)
    if not (root / CATALOG_FILE).exists():
        yield None
        return
    with reading(root) as catalog:
        scope = PlanScope(current_revision_ids(catalog))
    token = _SCOPE.set(scope)
    try:
        yield scope
    finally:
        _SCOPE.reset(token)


@dataclass(frozen=True)
class PartitionSwap:
    """What publishing one changed partition does to the dataset's files."""

    label: str
    #: Files in the checkout to register, by their name there.
    add: tuple[Path, ...]
    #: Data files of the lake this write was checked out of, dropped whole.
    remove: tuple[str, ...]
    #: Data files of that lake the partition keeps as they are.
    keep: tuple[str, ...] = ()


class Checkout:
    """The partitions of one dataset that a write changes, checked out of the catalog.

    The lake keeps a dataset as the files its writers produce: every data file
    holds rows of one partition, under ``<table>/<partition value>/``. Checking
    a partition out links those files into the run's folder under the names
    the writers know (``part-merged.parquet``, buckets), so nothing is copied
    and the merge code works on them as it does on a partition directory:
    it rewrites only the files it must. Publishing then registers the new and
    rewritten files and drops the ones they replace.

    A partition whose rows sit in files not laid out that way (written by the
    catalog itself, possibly holding several partitions) is checked out by
    its rows instead. If it changes, every partition sharing those files is
    written out with it, so each file is split once, the first time it is
    touched.
    """

    def __init__(self, write, dataset: str, *, root: Path | None = None, link: bool = True):
        self.dataset = dataset
        self.spec = DATASETS[dataset]
        #: Pass this where a writer expects ``curated_root`` or ``derived_root``.
        self.layer_root = write.root / layer_name(dataset) if root is None else root.parent
        self.root = self.layer_root / dataset if root is None else root
        self._write = write
        self._link = link
        self._checked: dict[str, Stamps] = {}
        self._removed: set[str] = set()
        # The lake's files that held each touched partition when it was first touched.
        self._files: dict[str, list[str]] = {}
        # Partitions checked out as links: the lake file behind each name.
        self._linked: dict[str, dict[str, str]] = {}
        # Untouched partitions written out because they share a file with a changed one.
        self._split: set[str] = set()
        self._types: dict[str, str] | None = None
        # False: not looked at yet.
        self._folders: dict[str, list[str]] | None | bool = False
        # The files of each partition folder, and the files merged by
        # compaction with the range of the partition column in each.
        self._merged: tuple[dict[str, list[str]], list[tuple[str, date, date]]] | None | bool = (
            False
        )
        self.base_revision = _catalog_revision(write.catalog, dataset)

    def _target(self, label: str) -> Path:
        if bool(label) != bool(self.spec.partition_col):
            raise ValueError(f"{self.dataset}: partition label {label!r} does not fit its layout")
        return self.root / label if label else self.root

    def layout_dir(self, label: str, catalog: Catalog | None = None) -> Path:
        """Where the lake keeps the files of partition *label*."""
        table = (catalog or self._write.catalog).table_dir(self.dataset)
        return table / label.partition("=")[2] if label else table

    def _laid_out(self, path: str, label: str) -> bool:
        found = Path(path)
        return found.parent == self.layout_dir(label) and bool(_LAID_OUT.match(found.name))

    def _by_folder(self) -> dict[str, list[str]] | None:
        """The lake's files by partition folder, or ``None`` if some file is not in one.

        When every data file sits in the folder of exactly one partition, the
        files of a partition are the files of its folder, and nothing has to
        be asked of the rows.
        """
        if self._folders is not False:
            return self._folders
        from cnequity.domain.datasets import granularity_for_dataset
        from equitylake_core.partitions import parse_partition, partition_value

        catalog = self._write.catalog
        folders: dict[str, list[str]] | None = {}
        if not catalog.has_table(self.dataset):
            # A dataset the lake never wrote has no files, all of them in place.
            self._folders = folders
            return folders
        table = catalog.table_dir(self.dataset)
        granularity = granularity_for_dataset(self.dataset)
        for (path,) in catalog.execute(
            f"SELECT data_file FROM ducklake_list_files('{ALIAS}', ?)", [self.dataset]
        ).fetchall():
            found = Path(path)
            parts = found.relative_to(table).parts if table in found.parents else ()
            folder = parts[0] if len(parts) == 2 else "" if len(parts) == 1 else None
            fits = folder is not None and bool(_LAID_OUT.match(found.name))
            if fits and self.spec.partition_col:
                period = parse_partition(folder) if folder else None
                fits = period is not None and partition_value(period.start, granularity) == folder
            elif fits:
                fits = folder == ""
            if not fits:
                folders = None
                break
            folders.setdefault(folder, []).append(path)
        self._folders = folders
        return folders

    def _files_of(self, label: str) -> list[str]:
        """The lake's data files that hold rows of *label* now."""
        catalog = self._write.catalog
        if not catalog.has_table(self.dataset):
            return []
        folders = self._by_folder()
        if folders is not None:
            return sorted(folders.get(label.partition("=")[2] if label else "", []))
        found = self._merged_layout(label)
        if found is not None:
            return found
        where = self.where(label)
        scope = f" WHERE {where}" if where else ""
        return sorted(
            row[0]
            for row in catalog.execute(
                f"SELECT DISTINCT {FILENAME} FROM {quote_identifier(self.dataset)}{scope}"
            ).fetchall()
        )

    def _merged_layout(self, label: str) -> list[str] | None:
        """*label*'s files when the only files outside a partition folder are merged ones.

        The folder's files, and each merged file whose range of the partition
        column reaches into the partition's period: a merged file holds whole
        partitions, so this needs the catalog's file list, not its rows.
        ``None`` for any other layout.
        """
        from cnequity.domain.datasets import granularity_for_dataset
        from cnequity.storage.compaction import MERGED_FOLDER, MERGED_PREFIX
        from cnequity.storage.published import _as_date
        from equitylake_core.partitions import parse_partition, partition_value

        granularity = granularity_for_dataset(self.dataset)
        folder = label.partition("=")[2]
        period = parse_partition(folder) if folder else None
        if period is None:
            return None
        if self._merged is False:
            self._merged = None
            catalog = self._write.catalog
            table = catalog.table_dir(self.dataset)
            column = self.spec.partition_col
            folders: dict[str, list[str]] = {}
            merged: list[tuple[str, date, date]] = []
            for item in catalog.file_stats(self.dataset, column) or []:
                path = Path(item.path)
                if path.parent == table / MERGED_FOLDER and path.name.startswith(MERGED_PREFIX):
                    low = _as_date(item.low, upper=False)
                    high = _as_date(item.high, upper=True)
                    if low is None or high is None:
                        break
                    merged.append((item.path, low, high))
                    continue
                # A folder of another granularity (a dataset being repartitioned) is not laid out.
                found = parse_partition(path.parent.name)
                if (
                    found is None
                    or partition_value(found.start, granularity) != path.parent.name
                    or not self._laid_out(item.path, f"{column}={path.parent.name}")
                ):
                    break
                folders.setdefault(path.parent.name, []).append(item.path)
            else:
                self._merged = (folders, merged)
        if not isinstance(self._merged, tuple):
            return None
        folders, merged = self._merged
        held = [path for path, low, high in merged if low <= period.end and high >= period.start]
        return sorted(held + folders.get(folder, []))

    def _touch(self, label: str) -> list[str]:
        if label not in self._files:
            self._files[label] = self._files_of(label)
        return self._files[label]

    def _write_out(self, label: str) -> None:
        """Fill *label*'s folder from its published rows, as the writers lay a partition out."""
        target = self._target(label)
        target.mkdir(parents=True, exist_ok=True)
        rows = self._published_rows(label)
        if rows.height:
            emit_partition(
                rows, self.dataset, affected=[], existing=[], read_dir=None, out_dir=target
            )

    def partition(self, label: str = "") -> Path:
        """Check out ``<column>=<value>`` (``""`` for an unpartitioned dataset) and return it.

        It holds the partition's published files under the writers' names;
        checking it out again returns it as it is.
        """
        target = self._target(label)
        if label in self._checked:
            return target
        files = self._touch(label)
        if files and all(self._laid_out(path, label) for path in files):
            target.mkdir(parents=True, exist_ok=True)
            linked = {}
            for path in files:
                name = logical_name(path)
                if name in linked:
                    raise WriteRejected(
                        f"{self.dataset}: {label or 'the table'} holds two files named {name}"
                    )
                # Windows cannot protect a linked file from being written in place.
                if self._link and os.name != "nt":
                    _place(Path(path), target / name)
                else:
                    shutil.copy2(path, target / name)
                    (target / name).chmod(0o644)
                linked[name] = path
            self._linked[label] = linked
        else:
            self._write_out(label)
        self._checked[label] = _stamps(target)
        return target

    def labels(self) -> list[str]:
        """Every published partition of the dataset (``[""]`` when it has none)."""
        column = self.spec.partition_col
        if not column:
            return [""]
        catalog = self._write.catalog
        if not catalog.has_table(self.dataset):
            return []
        return self._labels_where("")

    def _labels_where(self, scope: str) -> list[str]:
        from cnequity.domain.datasets import granularity_for_dataset
        from cnequity.storage.parquet import _partition_values

        column = self.spec.partition_col
        values = self._write.catalog.relation(
            f"SELECT DISTINCT {quote_identifier(column)} "
            f"FROM {quote_identifier(self.dataset)}{scope}"
        ).pl()
        return sorted(
            {
                f"{column}={value}"
                for value in _partition_values(
                    values, column, granularity_for_dataset(self.dataset)
                )
                .unique()
                .to_list()
            }
        )

    def rows(self, label: str = "") -> pl.DataFrame:
        """The published rows of partition *label*, read without checking it out."""
        return self._published_rows(label)

    def rewrite(self, label: str, rows: pl.DataFrame) -> None:
        """Make *rows* the whole of partition *label*; no rows removes it.

        For a writer that read the partition through :meth:`rows` and decided
        its new content: the partition is not written to disk first.
        """
        target = self._target(label)
        self._touch(label)
        self._linked.pop(label, None)
        if target.exists():
            shutil.rmtree(target)
        self._checked.setdefault(label, {})
        self._removed.discard(label)
        if rows.is_empty():
            self._removed.add(label)
            return
        target.mkdir(parents=True)
        emit_partition(rows, self.dataset, affected=[], existing=[], read_dir=None, out_dir=target)

    def replace_with(self, label: str, files: list[Path]) -> None:
        """Make *files* (a partition's files from elsewhere) the whole of *label*; none removes it."""
        target = self._target(label)
        self._touch(label)
        self._linked.pop(label, None)
        if target.exists():
            shutil.rmtree(target)
        self._checked[label] = {}
        self._removed.discard(label)
        if not files:
            self._removed.add(label)
            return
        target.mkdir(parents=True)
        for path in files:
            # A copy: the source is a tree its writer may still change.
            shutil.copy2(path, target / Path(path).name)

    def remove(self, label: str) -> None:
        """Delete the partition *label* from the dataset."""
        target = self.partition(label)
        shutil.rmtree(target)
        self._removed.add(label)

    def changed(self) -> dict[str, list[Path]]:
        """Each partition this write changes, with every file it now holds (none: removed).

        That includes a partition nobody edited but which shares a lake file
        with an edited one: the file is dropped, so its rows are written out.
        """
        if self.spec.partition_col and self.root.is_dir():
            strays = sorted(
                path.name
                for path in self.root.iterdir()
                if path.is_dir() and path.name not in self._checked
            )
            if strays:
                # A writer wrote a partition nobody checked out: publishing
                # it would replace published rows the writer never read.
                raise WriteRejected(
                    f"{self.dataset}: partitions written without checkout: {strays}"
                )
        out: dict[str, list[Path]] = {}
        for label, before in self._checked.items():
            directory = self.root / label if label else self.root
            if label in self._removed and not directory.exists():
                out[label] = []
                continue
            after = _stamps(directory)
            if after != before or label in self._split:
                out[label] = [directory / relative for relative in sorted(after)]
        self._split_shared(out)
        return out

    def _split_shared(self, out: dict[str, list[Path]]) -> None:
        """Write out the partitions that share a not-laid-out file with a changed one."""
        if not self.spec.partition_col:
            return
        # One catalog query per round for every shared file, not one per
        # partition: a rewrite of all 2,700 option_greeks sessions, most in
        # merged files, asked 2,700 times (2026-12-18).
        pending, asked = list(out), set()
        while pending:
            shared = {
                path
                for label in pending
                for path in self._files.get(label, [])
                if not self._laid_out(path, label)
            } - asked
            pending = []
            if not shared:
                break
            asked |= shared
            listed = files_literal(sorted(shared))
            for other in self._labels_where(f" WHERE {FILENAME} IN ({listed})"):
                if other in out:
                    continue
                if other not in self._checked:
                    self._touch(other)
                    self._write_out(other)
                    self._checked[other] = {}
                # A partition checked out but left as it was also loses the
                # shared file: its folder already holds its rows, so it goes
                # in as written (share_structure lost 15 years, 2026-12-19).
                self._split.add(other)
                directory = self.root / other
                out[other] = [directory / name for name in sorted(_stamps(directory))]
                pending.append(other)

    def swaps(self) -> list[PartitionSwap]:
        """For each changed partition, the files to register and the lake files to drop."""
        swaps = []
        for label, files in self.changed().items():
            held = self._files.get(label, [])
            linked = self._linked.get(label)
            if linked is None:
                swaps.append(PartitionSwap(label, tuple(files), tuple(held)))
                continue
            directory = self.root / label if label else self.root
            before, after = self._checked[label], _stamps(directory)
            add = [directory / name for name in sorted(after) if before.get(name) != after[name]]
            remove = [
                path
                for name, path in sorted(linked.items())
                if name not in after or before.get(name) != after[name]
            ]
            keep = [path for path in sorted(linked.values()) if path not in remove]
            swaps.append(PartitionSwap(label, tuple(add), tuple(remove), tuple(keep)))
        return swaps

    def has_foreign_files(self) -> bool:
        """Whether a touched partition's rows sit in files the catalog laid out itself."""
        return any(
            not self._laid_out(path, label)
            for label, files in self._files.items()
            for path in files
        )

    def where(self, label: str) -> str | None:
        """The SQL predicate selecting *label*'s rows; ``None`` for the whole table."""
        if not label:
            return None
        column, _, value = label.partition("=")
        if column != self.spec.partition_col:
            raise ValueError(
                f"{self.dataset}: {label} is not a {self.spec.partition_col} partition"
            )
        types = self._column_types()
        predicate = _partition_predicate(
            column,
            types.get(column) or _declared_type(self.dataset, column),
            self.spec.partition_granularity,
            value,
        )
        if predicate is None:
            raise ValueError(f"{self.dataset}: no row predicate for partition {label}")
        return predicate

    def _column_types(self) -> dict[str, str]:
        if self._types is None:
            catalog = self._write.catalog
            self._types = (
                {
                    row[0]: row[1]
                    for row in catalog.execute(
                        f"DESCRIBE {quote_identifier(self.dataset)}"
                    ).fetchall()
                }
                if catalog.has_table(self.dataset)
                else {}
            )
        return self._types

    def _published_rows(self, label: str) -> pl.DataFrame:
        catalog = self._write.catalog
        if not catalog.has_table(self.dataset):
            return pl.DataFrame()
        where = self.where(label)
        query = f"SELECT * FROM {quote_identifier(self.dataset)}"
        if where:
            query += f" WHERE {where}"
        keys = merge_group_keys(self.dataset)
        if keys:
            query += " ORDER BY " + ", ".join(quote_identifier(key) for key in keys)
        return catalog.relation(query).pl()


@dataclass(frozen=True)
class DatasetPublish:
    """What a write publishes for one dataset."""

    schema_version: int
    contract_fingerprint: str
    metadata: dict | None = None
    #: A revision another lake made, republished under its own number and id.
    identity: dict | None = None


#: Lakes this process published into that :func:`take_published` has not handed out yet.
_PUBLISHED: dict[Path, Any] = {}


def take_published() -> list[Any]:
    """The config of every lake published into since the last call."""
    taken = []
    while _PUBLISHED:
        taken.append(_PUBLISHED.popitem()[1])
    return taken


class LakeWrite:
    """One run's write to the lake: checkouts now, one catalog commit at :meth:`publish`."""

    def __init__(self, config, run_id: str):
        from cnequity.storage.free_space import require_free_space

        # A publish that ran the disk full would leave a checkout or the
        # catalog database half written ([storage.free_space].stop_gb).
        require_free_space(config)
        self.config = config
        self.run_id = run_id
        self.root = Path(config.staging_root) / CHECKOUT_DIR / run_id
        self.store = RevisionStore(config.meta_root, config.curated_root, config.derived_root)
        root = lake_root(config)
        if catalog_needs_initialization(root / CATALOG_FILE):
            # The first write to a lake that publishes into its catalog creates it.
            with Catalog(root, create=True) as created:
                prepare_record_tables(created)
        # Checkouts only read: the lake lock is taken at publish, not for the
        # whole of a derive or a compact's merge.
        with contextlib.ExitStack() as resources:
            resources.enter_context(lake_read(root))
            self.catalog = resources.enter_context(
                Catalog(
                    root,
                    read_only=True,
                    **resources_for(config, "write").options(scratch=root / "tmp"),
                )
            )
            self._resources = resources.pop_all()
        self._checkouts: dict[str, Checkout] = {}
        # Core writes that rehearsed on a copy of the catalog: open while the copy is read.
        self._rehearsals: list[CoreWrite] = []
        self._checks: list[tuple[str, Callable[[Catalog], str | None]]] = []
        self._scope = _SCOPE.get()
        #: Revisions of datasets the write read but does not publish, checked at commit.
        self._expected: dict[str, str | None] = {}

    @classmethod
    def for_store(cls, store: RevisionStore, run_id: str) -> LakeWrite:
        """A write for a caller that has a revision store but no config."""
        from types import SimpleNamespace

        data_root = Path(store.meta_root).parent
        roots = SimpleNamespace(
            data_root=data_root,
            meta_root=store.meta_root,
            curated_root=store.curated_root,
            derived_root=store.derived_root,
            staging_root=data_root / "staging",
        )
        return cls(roots, run_id)

    def __enter__(self) -> LakeWrite:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close(keep=exc_type is not None)

    def _drop_rehearsed(self) -> None:
        while self._rehearsals:
            self._rehearsals.pop().close()

    def close(self, *, keep: bool = False) -> Path | None:
        """Release the catalog and the checkout; *keep* moves it aside for inspection."""
        try:
            self._drop_rehearsed()
        finally:
            self._resources.close()
        if not self.root.exists():
            return None
        if not keep:
            shutil.rmtree(self.root, ignore_errors=True)
            return None
        quarantine = Path(self.config.data_root) / "_quarantine"
        quarantine.mkdir(parents=True, exist_ok=True)
        target = quarantine / f"checkout-{self.run_id}-{uuid.uuid4().hex[:8]}"
        shutil.move(str(self.root), target)
        return target

    def can_write(self, dataset: str) -> bool:
        """Whether *dataset* can be written here: the catalog holds its published revision."""
        pointer = self.store.current_pointer(dataset)
        held = _catalog_revision(self.catalog, dataset)
        if pointer is None:
            return held is None and not self.catalog.has_table(dataset)
        return held == pointer.get("revision_id")

    def checkout_staged(self, dataset: str, files: list[Path]) -> Checkout:
        """Check out the partitions *files* (a run's staged rows) will change."""
        if not self.can_write(dataset):
            raise WriteRejected(f"{dataset}: the lake catalog does not hold its published revision")
        checkout = self.checkout(dataset)
        for label in staged_partitions(dataset, files):
            checkout.partition(label)
        return checkout

    def has(self, dataset: str) -> bool:
        return dataset in self._checkouts

    def discard(self, dataset: str) -> Path | None:
        """Drop *dataset*'s checkout from this write, keeping its files aside for inspection."""
        checkout = self._checkouts.pop(dataset, None)
        if checkout is None or not checkout.root.exists():
            return None
        quarantine = Path(self.config.data_root) / "_quarantine"
        quarantine.mkdir(parents=True, exist_ok=True)
        target = quarantine / f"{dataset}-{self.run_id}-{uuid.uuid4().hex[:8]}"
        shutil.move(str(checkout.root), target)
        return target

    def checkout(self, dataset: str) -> Checkout:
        if dataset not in self._checkouts:
            self._checkouts[dataset] = Checkout(self, dataset)
        return self._checkouts[dataset]

    def expect(self, dataset: str, revision_id: str | None) -> None:
        """Refuse the commit unless *dataset* is still at *revision_id* (an input it read).

        The revision is the one the revision store's pointer named when the
        input was read, which an input the catalog does not hold also has.
        """
        self._expected[dataset] = revision_id

    def check(self, name: str, check: Callable[[Catalog], str | None]) -> None:
        """Run *check* on the written rows before they commit; a refusal commits nothing."""
        self._checks.append((name, check))

    def publish(
        self,
        datasets: dict[str, DatasetPublish],
        *,
        message: str | None = None,
        record: Callable[[Write], None] | None = None,
    ) -> dict[str, DatasetRevision]:
        """Publish every changed partition of *datasets* as one snapshot.

        Returns the new revision of each dataset that changed. Raises
        :class:`~equitylake_core.write.WriteRejected` and publishes nothing when a
        check refuses or a dataset moved since its checkout.
        """
        changes = self._changes(datasets)
        if not changes:
            return {}
        self._drop_rehearsed()
        with lake_mutation_lock(lake_dir(self.config.meta_root), blocking=True):
            with _core_lake(self.config).write(self.run_id) as write:
                published = self._commit(write, changes, datasets, message, record=record)
        if published:
            _PUBLISHED[Path(self.config.data_root)] = self.config
        return published

    def rehearse(
        self, config, datasets: dict[str, DatasetPublish], *, message: str | None = None
    ) -> dict[str, DatasetRevision]:
        """Publish *datasets* into another lake: a clone of this one, under *config*.

        The clone then holds exactly what :meth:`publish` would commit here,
        and can be read like any lake. Uncommitted rows of an open catalog
        transaction are visible only to the connection that wrote them, so a
        check that reads data files cannot run inside the transaction; it
        runs on the clone instead. This lake and the checkouts are untouched.
        """
        changes = self._changes(datasets)
        if not changes:
            return {}
        self._drop_rehearsed()
        # Kept open: the files it placed for the clone go when it closes, at
        # the next publish or when this write ends.
        write = _core_lake(self.config).write(self.run_id)
        self._rehearsals.append(write)
        return self._commit(write, changes, datasets, message, into=_core_lake(config))

    def _changes(self, datasets) -> dict[str, dict[str, list[Path]]]:
        changes: dict[str, dict[str, list[Path]]] = {}
        for dataset in datasets:
            if dataset not in self._checkouts:
                continue
            changed = self._checkouts[dataset].changed()
            if changed:
                changes[dataset] = changed
        return changes

    def _commit(
        self,
        write: CoreWrite,
        changes: dict[str, dict[str, list[Path]]],
        datasets: dict[str, DatasetPublish],
        message: str | None,
        *,
        record: Callable[[Write], None] | None = None,
        into=None,
    ) -> dict[str, DatasetRevision]:
        """Hand each changed partition to the core writer and commit them as one snapshot."""
        advance = into is None
        for dataset, revision_id in self._expected.items() if advance else ():
            write.expect(dataset, revision_id)
        if self._scope is not None:
            # What the scope's readers saw must still be there.
            for dataset in changes:
                write.expect(dataset, self._scope.revisions.get(dataset))
        for name, check in self._checks:
            write.check(name, check)
        needs_carried = any(DATASETS[dataset].carried_receipt_metadata for dataset in changes)
        records = self.store._catalog_records() if needs_carried else None
        for dataset in changes:
            checkout = self._checkouts[dataset]
            publish = datasets[dataset]
            identity = dict(publish.identity) if publish.identity is not None else None
            metadata = {**dict(publish.metadata or {}), "storage": STORAGE_CATALOG}
            previous = None if records is None else records.current.get(dataset)
            carried = previous.metadata if previous is not None else {}
            for key in DATASETS[dataset].carried_receipt_metadata:
                if key not in metadata and key in carried:
                    metadata[key] = carried[key]
            write.swap_partitions(
                dataset,
                [
                    PartitionFiles(
                        swap.label,
                        checkout.where(swap.label),
                        swap.label.partition("=")[2],
                        swap.add,
                        swap.remove,
                        swap.keep,
                    )
                    for swap in checkout.swaps()
                ],
                base=checkout.base_revision,
                files_root=checkout.root,
                partition_column=DATASETS[dataset].partition_col or None,
                metadata=metadata,
                identity=identity,
                unpartition=checkout.has_foreign_files(),
                name=lambda source: lake_file_name(source.name),
                schema_version=publish.schema_version,
                contract_fingerprint=publish.contract_fingerprint,
            )
        if record is not None:
            write.on_commit(record)
        result = write.commit(message=message or f"run {self.run_id}", into=into)
        receipts = {
            dataset: self._receipt(row)
            for dataset, row in (result.revisions if result else {}).items()
        }
        if advance and self._scope is not None:
            for dataset, receipt in receipts.items():
                self._scope.revisions[dataset] = receipt.revision_id
        return receipts

    def _receipt(self, row: dict) -> DatasetRevision:
        """The receipt of one revision the core recorded."""
        dataset, revision_id = row["dataset"], row["revision_id"]
        return DatasetRevision(
            dataset=dataset,
            revision=int(row["revision"]),
            revision_id=revision_id,
            committed_at=row["committed_at"],
            run_id=row["run_id"],
            schema_version=int(row["schema_version"]),
            contract_fingerprint=row["contract_fingerprint"],
            content_digest=row["content_digest"],
            changed_partitions=tuple(json.loads(row["changed_partitions"])),
            files=tuple(
                RevisionFile(path=f["path"], size_bytes=int(f["size_bytes"]), sha256=f["sha256"])
                for f in row["files"]
            ),
            metadata=json.loads(row["metadata"]),
            generation_path=self.store.generation_root(dataset, revision_id)
            .relative_to(self.store.meta_root)
            .as_posix(),
            pointer_path=self.store.pointer_path(dataset)
            .relative_to(self.store.meta_root)
            .as_posix(),
        )


def _core_lake(config) -> CoreLake:
    """The core's view of *config*'s lake, with the write resources the config gives it."""
    from cnequity.domain.core_registry import core_registry

    root = lake_root(config)
    return CoreLake(
        root,
        core_registry(),
        catalog_options=resources_for(config, "write").options(scratch=root / "tmp"),
    )


class _Reader:
    """What a :class:`Checkout` needs of its owner, for a read-only export."""

    def __init__(self, catalog: Catalog, root: Path):
        self.catalog = catalog
        self.root = root


def snapshot_layout(
    data_root: Path, dataset: str, scratch: Path
) -> dict[str, list[tuple[Path, str]]]:
    """Each published partition of *dataset* as files a snapshot copies, under writers' names.

    A partition laid out in its own folder is its lake files: they are never
    changed in place, so the list stays true until retention removes one. The
    rows of a merged file
    (:mod:`cnequity.storage.compaction`), which holds whole partitions, are
    written out under *scratch*, one read of the file for all its partitions.
    Any other layout is exported partition by partition (:func:`export_tree`).
    """
    from cnequity.domain.datasets import granularity_for_dataset
    from cnequity.storage.compaction import MERGED_FOLDER, MERGED_PREFIX
    from cnequity.storage.parquet import _partition_values

    with Catalog(Path(data_root) / LAKE_DIR, read_only=True) as catalog:
        checkout = Checkout(
            _Reader(catalog, Path(data_root)), dataset, root=Path(data_root) / dataset, link=False
        )
        column = checkout.spec.partition_col
        folders = checkout._by_folder()
        layout: dict[str, list[tuple[Path, str]]] = {}
        merged: list[str] = []
        if folders is None and column and catalog.has_table(dataset):
            table = catalog.table_dir(dataset)
            folders = {}
            for (path,) in catalog.execute(
                f"SELECT data_file FROM ducklake_list_files('{ALIAS}', ?)", [dataset]
            ).fetchall():
                found = Path(path)
                if found.parent == table / MERGED_FOLDER and found.name.startswith(MERGED_PREFIX):
                    merged.append(path)
                elif checkout._laid_out(path, f"{column}={found.parent.name}"):
                    folders.setdefault(found.parent.name, []).append(path)
                else:
                    folders = None
                    break
        if folders is None:
            export_tree(data_root, dataset, scratch)
            for path in sorted(scratch.rglob("*.parquet")):
                label = path.parent.relative_to(scratch).as_posix()
                layout.setdefault("" if label == "." else label, []).append((path, path.name))
            return layout
        for folder, paths in folders.items():
            label = f"{column}={folder}" if folder else ""
            layout[label] = [(Path(path), logical_name(path)) for path in sorted(paths)]
        if merged:
            assert column  # merged files are found only in a partitioned dataset
            schema = (
                catalog.relation(f"SELECT * FROM {quote_identifier(dataset)} LIMIT 0").pl().schema
            )
            granularity = granularity_for_dataset(dataset)
            for path in sorted(merged):
                rows = pl.scan_parquet(
                    path,
                    schema=schema,
                    hive_partitioning=False,
                    missing_columns="insert",
                    extra_columns="ignore",
                ).collect()
                values = _partition_values(rows, column, granularity)
                for (value,), part in rows.with_columns(values.alias("_label")).group_by(
                    "_label", maintain_order=True
                ):
                    label = f"{column}={value}"
                    if label in layout:
                        raise WriteRejected(f"{dataset}: {label} is in more than one merged file")
                    target = scratch / label
                    target.mkdir(parents=True)
                    emit_partition(
                        part.drop("_label"),
                        dataset,
                        affected=[],
                        existing=[],
                        read_dir=None,
                        out_dir=target,
                    )
                    layout[label] = [(file, file.name) for file in sorted(target.glob("*.parquet"))]
        return layout


def export_tree(data_root: Path, dataset: str, destination: Path) -> None:
    """Write *dataset*'s published catalog rows to *destination* in its partition layout."""
    destination.mkdir(parents=True, exist_ok=True)
    with Catalog(Path(data_root) / LAKE_DIR, read_only=True) as catalog:
        checkout = Checkout(
            _Reader(catalog, destination.parent), dataset, root=destination, link=False
        )
        for label in checkout.labels():
            checkout.partition(label)


def declared_columns(dataset: str) -> dict[str, str]:
    """*dataset*'s declared columns, name to SQL type; empty for one the registry lacks."""
    from cnequity.domain.core_registry import core_registry

    registry = core_registry()
    return dict(registry[dataset].columns) if dataset in registry else {}


def _declared_type(dataset: str, column: str) -> str:
    """The SQL type *column* has in *dataset*'s schema, for a table not created yet."""
    from cnequity.domain.schemas import DATASET_SCHEMAS

    dtype = DATASET_SCHEMAS.get(dataset, {}).get(column)
    if dtype == pl.Utf8:
        return "VARCHAR"
    if isinstance(dtype, pl.Datetime) or dtype == pl.Datetime:
        return "TIMESTAMP"
    return "DATE"


def staged_partitions(dataset: str, files: list[Path]) -> list[str]:
    """The partition labels (``<column>=<value>``) the staged *files* fall into."""
    from cnequity.domain.datasets import granularity_for_dataset
    from cnequity.storage.parquet import _partition_values

    column = DATASETS[dataset].partition_col
    if not column:
        return [""]
    labels: set[str] = set()
    for path in files:
        frame = pl.read_parquet(path, columns=[column])
        if frame.is_empty():
            continue
        values = _partition_values(frame, column, granularity_for_dataset(dataset))
        labels.update(f"{column}={value}" for value in values.unique().to_list())
    return sorted(labels)


@dataclass(frozen=True)
class RevisionCheck:
    dataset: str
    revision_id: str
    snapshot: int
    #: "match"; "mismatch"; "expired" (the snapshot or its files are gone);
    #: "other_algorithm" (recorded by a DuckDB whose row hash may differ).
    status: str
    rows: int


def verify_revisions(catalog: Catalog, dataset: str | None = None) -> list[RevisionCheck]:
    """Compare each published revision's recorded row digest with the rows its snapshot holds."""
    # A publish adds the digest columns; a catalog nothing has been published
    # into has the table without them, and no revision to check.
    if not catalog.has_table(REVISIONS_TABLE) or "rows_digest" not in catalog.column_types(
        REVISIONS_TABLE
    ):
        return []
    recorded = catalog.execute(
        f"SELECT dataset, revision_id, snapshot_id, rows, rows_digest, digest_algorithm, "
        f"digest_where FROM {REVISIONS_TABLE} ORDER BY snapshot_id, dataset"
    ).fetchall()
    kept = {
        int(row[0])
        for row in catalog.execute(
            f"SELECT snapshot_id FROM ducklake_snapshots('{ALIAS}')"
        ).fetchall()
    }
    overrides: dict[tuple[str, str], int] = {}
    if catalog.has_table(READS_TABLE):
        overrides = {
            (str(d), str(r)): int(s)
            for d, r, s in catalog.execute(
                f"SELECT dataset, revision_id, snapshot FROM {READS_TABLE}"
            ).fetchall()
        }
    checks = []
    for name, revision_id, snapshot, rows, digest, algorithm, where in recorded:
        if dataset is not None and name != dataset:
            continue
        read_snapshot = overrides.get((name, revision_id), int(snapshot))
        if read_snapshot not in kept:
            status = "expired"
        elif algorithm != digest_algorithm():
            status = "other_algorithm"
        else:
            try:
                now = rows_digest(catalog, name, where=where or None, snapshot=read_snapshot)
            except Exception:  # the snapshot's files were already cleaned up
                status = "expired"
            else:
                status = "match" if now.digest == digest else "mismatch"
        checks.append(RevisionCheck(name, revision_id, read_snapshot, status, int(rows)))
    return checks


def _catalog_revision(catalog: Catalog, dataset: str) -> str | None:
    return current_revision_id(catalog, dataset)


def publish_frames(config, frames: dict[str, pl.DataFrame], *, run_id: str, message: str) -> dict:
    """Publish whole datasets held in memory as one catalog commit.

    Each frame replaces its dataset, partition by partition. For the small
    lakes and one-off moves that have no staging run: the demo and sample
    lakes, and the ``legacy-datasets`` migration.
    """
    from cnequity.domain.contracts import data_contract_fingerprint, dataset_contract
    from cnequity.domain.datasets import granularity_for_dataset
    from cnequity.storage import revision_records
    from cnequity.storage.parquet import _partition_values

    publishes: dict[str, DatasetPublish] = {}
    with LakeWrite(config, run_id) as write:
        for dataset, rows in frames.items():
            column = DATASETS[dataset].partition_col
            contract = dataset_contract(dataset)
            publishes[dataset] = DatasetPublish(
                int(contract["schema_version"]), data_contract_fingerprint(dataset)
            )
            checkout = write.checkout(dataset)
            if column is None:
                checkout.rewrite("", rows)
                continue
            labels = _partition_values(rows, column, granularity_for_dataset(dataset))
            for (value,), group in (
                rows.with_columns(labels.alias("__label__"))
                .partition_by("__label__", as_dict=True, maintain_order=True)
                .items()
            ):
                checkout.rewrite(f"{column}={value}", group.drop("__label__"))
        published = write.publish(publishes, message=message)
    revision_records.forget(config.meta_root)
    return published
