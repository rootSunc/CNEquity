"""Hold the lake as storage maintenance does, so queued write jobs wait."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from cnequity.meta_layout import lake_dir
from equitylake_core.lock import lake_maintenance


@contextmanager
def storage_maintenance(config) -> Iterator[None]:
    """Hold the lake's maintenance lock, which keeps every write job queued."""
    with lake_maintenance(lake_dir(config.meta_root)):
        yield
