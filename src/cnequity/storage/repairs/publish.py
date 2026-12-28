"""What the repairs that filter stored rows share: the root they read and their publish.

``publish_repair`` used to be a private ``_publish`` in ``orphan_symbols`` that
ten repairs imported. Because ``RevisionStore.commit`` read a change made only
of deleted partitions as "unchanged", it also rewrote an untouched partition to
force the publish; ``commit`` now takes the deleted partitions directly.

A repair reads the published rows by name (``query.parquet_scan.scan_dataset``),
and the publish reads one partition at a time from the lake catalog and checks out
only the partitions it changes.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path

import polars as pl

from cnequity.config import Config
from cnequity.storage.locator import layer_root
from cnequity.storage.revisions import RevisionStore
from equitylake_core.files import replace_with_retry

logger = logging.getLogger(__name__)


def scan_published(config: Config, dataset: str, **filters) -> pl.LazyFrame | None:
    """A scan of *dataset*'s published rows wherever they live, or ``None`` without data.

    *filters* are ``scan_dataset``'s (``partition_col``, ``symbols``, ...).
    """
    from cnequity.query.parquet_scan import has_dataset, scan_dataset

    if not has_dataset(config, dataset):
        return None
    return scan_dataset(config, dataset, **filters)


class PartitionRewrite:
    """Read a dataset partition by partition and publish the ones a repair replaces.

    The rows come from the lake catalog one partition at a time and only the
    replaced partitions are checked out. They pass the publication gate before
    one revision is committed, and a blocked or failed publish leaves the
    published data as it was.

    Use it as a context manager. Without *apply* it only reads.
    """

    def __init__(
        self, config: Config, store: RevisionStore, dataset: str, *, run_id: str, apply: bool
    ):
        from cnequity.domain.datasets import DATASETS

        self.config, self.store, self.dataset = config, store, dataset
        self.run_id, self.apply = run_id, apply
        self.partition_col = DATASETS[dataset].partition_col
        if self.partition_col is None:
            raise ValueError(f"{dataset} is not partitioned")
        self.rewritten = 0
        self.emptied = 0
        self._write = None
        self._reader = None
        self._checkout = None

    def __enter__(self) -> PartitionRewrite:
        if self.apply:
            from cnequity.storage.lake_record import require_writable_lake

            require_writable_lake(self.config)
        from cnequity.query import catalog_read
        from cnequity.storage.catalog_bridge import lake_root
        from cnequity.storage.lake_write import Checkout, LakeWrite, _Reader
        from equitylake_core.catalog import CATALOG_FILE, Catalog

        # Scans of the repair's plan may hold the catalog open in this process.
        catalog_read.close(self.config)
        if self.apply:
            self._write = LakeWrite(self.config, self.run_id)
            self._checkout = self._write.checkout(self.dataset)
        elif (lake_root(self.config) / CATALOG_FILE).exists():
            # A preview of a lake with no catalog yet reads it as empty.
            self._reader = Catalog(lake_root(self.config), read_only=True)
            self._checkout = Checkout(
                _Reader(self._reader, Path(self.config.staging_root)), self.dataset
            )
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if self._write is not None:
            self._write.close(keep=exc_type is not None)
        if self._reader is not None:
            self._reader.close()

    def labels(self) -> list[str]:
        """Every published partition, as ``<column>=<value>``."""
        return [] if self._checkout is None else self._checkout.labels()

    def laid_out(self) -> bool:
        """Whether every published file sits in the folder of one partition the spec names."""
        return self._checkout is None or self._checkout._by_folder() is not None

    def rows(self, label: str) -> pl.DataFrame | None:
        """The published rows of *label*, or ``None`` when it holds none."""
        if self._checkout is None:
            return None
        frame = self._checkout.rows(label)
        return None if frame.is_empty() else frame

    def replace(self, label: str, rows: pl.DataFrame) -> None:
        """Make *rows* the whole of partition *label*; no rows removes it."""
        if not self.apply:
            raise RuntimeError("a preview cannot replace a partition")
        column, _, value = label.partition("=")
        if column != self.partition_col or not value:
            raise ValueError(f"{self.dataset}: {label!r} is not a {self.partition_col} partition")
        if rows.is_empty():
            self.emptied += 1
        else:
            self.rewritten += 1
        self._checkout.rewrite(label, rows)

    def publish(
        self,
        metadata: dict,
        *,
        symbols: frozenset[str] = frozenset(),
        input_revisions: dict[str, str | None] | None = None,
    ) -> dict | None:
        """Gate and commit the replaced partitions; ``None`` when nothing was replaced."""
        from cnequity.domain.contracts import data_contract_fingerprint, dataset_contract
        from cnequity.quality.publication import check_repair_publication

        contract = dataset_contract(self.dataset)
        schema_version = int(contract["schema_version"])
        fingerprint = data_contract_fingerprint(self.dataset)
        from cnequity.storage.lake_write import DatasetPublish

        found = self._checkout.changed()
        if not found:
            return None
        if self._write is None:
            raise RuntimeError("a preview cannot publish a repair")
        if input_revisions:
            for name, revision_id in input_revisions.items():
                self._write.expect(name, revision_id)
            metadata = {**metadata, "input_revisions": input_revisions}
        files = [path for paths in found.values() for path in paths]
        publication = check_repair_publication(
            self.config,
            self.dataset,
            self.run_id,
            files,
            symbols=symbols,
            lake_write=self._write,
        )
        revision = self._write.publish(
            {
                self.dataset: DatasetPublish(
                    schema_version,
                    fingerprint,
                    {**metadata, "publication_audit": publication["report_path"]},
                )
            },
            message=f"{self.dataset} revision from {self.run_id}",
        ).get(self.dataset)
        if revision is None:
            return None
        return {
            "revision": revision.revision,
            "revision_id": revision.revision_id,
            "publication_audit": publication["report_path"],
        }


def publish_repair(
    config: Config,
    store: RevisionStore,
    dataset: str,
    *,
    keep: Callable[[pl.DataFrame], pl.DataFrame],
    reason: str,
    metadata: dict,
    input_revisions: dict[str, str | None] | None = None,
    partitions: set[str] | None = None,
) -> dict:
    """Rewrite the partitions ``keep`` changes and publish one gated revision.

    The shared end of the repairs that filter stored rows: every partition
    goes through *keep*; a partition it changes is rewritten, one it empties
    is deleted, and the result passes the publication gate before one
    revision is committed. A repair that changes nothing raises, so a no-op is
    never mistaken for a fix. *partitions* names the only ones worth reading
    when the plan already knows them.

    Every row a partition loses is written to :func:`removed_rows_path` before
    the commit, so undoing a repair does not depend on how long retention keeps
    the previous revision.
    """
    run_id = f"{reason}-{dataset}-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
    archive = removed_rows_path(config, run_id, dataset)
    removed: list[pl.DataFrame] = []
    try:
        with PartitionRewrite(config, store, dataset, run_id=run_id, apply=True) as rewrite:
            for label in rewrite.labels():
                if partitions is not None and label not in partitions:
                    continue
                frame = rewrite.rows(label)
                if frame is None:
                    continue
                kept = keep(frame)
                if kept is frame or (kept.height == frame.height and kept.equals(frame)):
                    continue
                gone = frame.join(
                    kept.select(frame.columns), on=frame.columns, how="anti", nulls_equal=True
                )
                if not gone.is_empty():
                    removed.append(gone)
                rewrite.replace(label, kept)
            archived = _write_removed(archive, removed)
            published = rewrite.publish(
                {
                    "reason": reason,
                    **metadata,
                    "partitions_emptied": rewrite.emptied,
                    "removed_rows": archived,
                    **({"removed_rows_archive": str(archive)} if archived else {}),
                },
                input_revisions=input_revisions,
            )
    except BaseException:
        archive.unlink(missing_ok=True)
        raise
    if published is None:
        archive.unlink(missing_ok=True)
        raise RuntimeError(f"{dataset}: {reason} produced no revision; nothing published")
    logger.info("%s: %s published revision %s", dataset, reason, published["revision"])
    return {
        "revision": published["revision"],
        "partitions_rewritten": rewrite.rewritten,
        "partitions_emptied": rewrite.emptied,
        "removed_rows": archived,
        "publication_audit": published["publication_audit"],
    }


def removed_rows_path(config: Config, run_id: str, dataset: str) -> Path:
    """Where :func:`publish_repair` keeps the rows run *run_id* removed from *dataset*.

    Under ``meta/``, so the daily metadata backup carries it.
    """
    return config.meta_root / "repairs" / "removed" / dataset / f"{run_id}.parquet"


def _write_removed(path: Path, removed: list[pl.DataFrame]) -> int:
    """Write *removed* to *path* atomically; the number of rows, 0 writing nothing."""
    if not removed:
        return 0
    rows = pl.concat(removed, how="diagonal_relaxed")
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(".parquet.partial")
    rows.write_parquet(partial)
    replace_with_retry(partial, path)
    return rows.height


def publish_staged(
    config: Config,
    store: RevisionStore,
    dataset: str,
    rows: pl.DataFrame,
    *,
    run_id: str,
    metadata: dict,
    batch: str = "repair-0",
    partition_col: str | None = "trade_date",
    symbols: frozenset[str] = frozenset(),
    input_revisions: dict[str, str | None] | None = None,
) -> dict | None:
    """Merge *rows* into *dataset* by primary key and publish one gated revision.

    The shared end of the repairs that add or restate rows: the rows are
    staged in a folder of their own (so no ingestion or retry can sweep them
    up), merged the way a daily run merges a batch, and the changed partitions
    pass the publication gate before one revision is committed. Returns the
    revision number and the audit's path, or ``None`` when the merge changed
    nothing.

    Only the partitions the rows fall into are checked out of the lake
    catalog, and the merge reads that checkout.
    """
    from tempfile import TemporaryDirectory

    from cnequity.domain.contracts import data_contract_fingerprint, dataset_contract
    from cnequity.quality.publication import check_repair_publication
    from cnequity.query import catalog_read
    from cnequity.storage.lake_record import require_writable_lake
    from cnequity.storage.lake_write import DatasetPublish, LakeWrite
    from cnequity.storage.parquet import StagingWriter, compact_dataset
    from cnequity.storage.staged_rows import staged_rows_for

    require_writable_lake(config)
    contract = dataset_contract(dataset)
    schema_version = int(contract["schema_version"])
    fingerprint = data_contract_fingerprint(dataset)
    layer = layer_root(config, dataset)
    changed: list[Path] = []
    with TemporaryDirectory(prefix=f"cne-repair-{dataset}-") as directory:
        staging = Path(directory)
        staged = StagingWriter(staging).write_batch(dataset, run_id, batch, rows)
        # Scans of the repair's plan may hold the catalog open in this process.
        catalog_read.close(config)
        with LakeWrite(config, run_id) as write:
            if input_revisions:
                for name, revision_id in input_revisions.items():
                    write.expect(name, revision_id)
                metadata = {**metadata, "input_revisions": input_revisions}
            checkout = write.checkout_staged(dataset, [staged])
            compact_dataset(
                staging,
                layer,
                dataset,
                run_id,
                partition_col=partition_col,
                changed_files=changed,
                base_root=checkout.root,
                out_root=checkout.layer_root,
                staged_rows=staged_rows_for(dataset),
            )
            files = [path for found in checkout.changed().values() for path in found]
            if not files:
                return None
            publication = check_repair_publication(
                config, dataset, run_id, files, symbols=symbols, lake_write=write
            )
            revision = write.publish(
                {
                    dataset: DatasetPublish(
                        schema_version,
                        fingerprint,
                        {**metadata, "publication_audit": publication["report_path"]},
                    )
                },
                message=f"{dataset} revision from {run_id}",
            ).get(dataset)
    if revision is None:
        return None
    return {"revision": revision.revision, "publication_audit": publication["report_path"]}
