"""Dataset revisions selected once for a composed read.

This pins data, not the quality receipts or operator configuration. Long-term
replay uses a research snapshot including coverage evidence and non-secret
read settings. A lake without a catalog has no revisions; its folders are
read as they are.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType

from cnequity.config import Config
from cnequity.storage.revisions import RevisionStore


@dataclass(frozen=True)
class ReadContext:
    """The revision id each dataset of a read uses; ``None`` when none was published."""

    revisions: Mapping[str, str | None]

    @classmethod
    def capture(
        cls,
        config: Config,
        datasets: Iterable[str],
        revisions: Mapping[str, int | str | None],
    ) -> ReadContext:
        store = revision_store(config)
        selected = {
            dataset: store.revision_id(dataset, revision=revisions.get(dataset))
            for dataset in sorted(set(datasets))
        }
        return cls(MappingProxyType(selected))


#: One read-only store per lake layout. Building it walks every ancestor of
#: ``meta_root`` for symlinks; an inventory does that hundreds of times.
_STORES: dict[tuple[str, str, str], RevisionStore] = {}


def revision_store(config: Config) -> RevisionStore:
    """The lake's revision records, read-only."""
    key = (str(config.meta_root), str(config.curated_root), str(config.derived_root))
    found = _STORES.get(key)
    if found is None:
        found = RevisionStore(
            config.meta_root, config.curated_root, config.derived_root, create=False
        )
        if len(_STORES) > 32:
            _STORES.clear()
        _STORES[key] = found
    return found


def selected_revision(
    config: Config, dataset: str, context: ReadContext | None = None
) -> str | None:
    """The revision a read of *dataset* uses: the one *context* pinned, else the current one."""
    if context is not None:
        # A missing dependency is a programming error, never permission to
        # silently fall back to a newer revision halfway through a query.
        return context.revisions[dataset]
    return revision_store(config).revision_id(dataset)
