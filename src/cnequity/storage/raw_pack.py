"""Pack finished days of the raw archive into two Parquet files each.

The archive writes every source payload as its own gzip file beside a JSON
sidecar, under ``meta/raw/<dataset>/source=<source>/captured_date=<day>/``.
That form is what a writer needs (each file written once, content-addressed,
safe to interrupt), but nearly all of them are a few kilobytes: a real lake
held 1.19 million files, 3.1 GB of content occupying 5.9 GB of disk blocks,
and the payloads of one day are so alike that compressing them together is
five times smaller again.

So a day no longer written to is packed: ``payloads.parquet`` holds each
payload's decoded bytes under its file name, ``sidecars.parquet`` each sidecar
as stored, both zstd-compressed and sorted by name. Logical paths do not
change: ``RawPayloadArchive`` finds a name in the loose file first and in its
directory's pack second, and checks a packed payload against the digest its
name carries. A day can hold a pack and loose files at once (a late replay
into an old day); the next pack merges them.

Packing writes both files, reads them back and checks every entry before it
deletes the loose files it packed, and never deletes a file it did not pack.
"""

from __future__ import annotations

import gzip
import hashlib
import os
import re
import threading
from collections import OrderedDict
from collections.abc import Iterator
from datetime import date, timedelta
from pathlib import Path
from typing import Any

PAYLOADS = "payloads.parquet"
SIDECARS = "sidecars.parquet"
PACK_FILES = frozenset({PAYLOADS, SIDECARS})

_DAY = re.compile(r"captured_date=(\d{4}-\d{2}-\d{2})\Z")


def _allocated_bytes(path: Path) -> int:
    """Bytes the file occupies. Windows does not report allocated blocks."""
    info = os.stat(path)
    blocks = getattr(info, "st_blocks", None)
    return info.st_size if blocks is None else blocks * 512


_ROW_GROUP = 1000
_ZSTD_LEVEL = 9
_INDEXES = 16
_GROUPS = 4

_lock = threading.Lock()
#: pack path -> (identity, {name: (row group, row)})
_indexes: OrderedDict[str, tuple[tuple, dict[str, tuple[int, int]]]] = OrderedDict()
#: (pack path, identity, row group) -> decoded ``data`` column
_groups: OrderedDict[tuple, list[bytes]] = OrderedDict()


def pack_kind(name: str) -> str:
    """Which pack of a day holds the file called *name*."""
    return SIDECARS if name.endswith(".json") else PAYLOADS


def _identity(path: Path) -> tuple | None:
    try:
        info = os.stat(path)
    except FileNotFoundError:
        return None
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)


def _index(path: Path) -> tuple[tuple, dict[str, tuple[int, int]]] | None:
    identity = _identity(path)
    if identity is None:
        return None
    key = str(path)
    with _lock:
        cached = _indexes.get(key)
        if cached is not None and cached[0] == identity:
            _indexes.move_to_end(key)
            return cached
    import pyarrow.parquet as pq

    file = pq.ParquetFile(path)
    names: dict[str, tuple[int, int]] = {}
    for group in range(file.metadata.num_row_groups):
        column = file.read_row_group(group, columns=["name"]).column(0).to_pylist()
        for row, name in enumerate(column):
            names[name] = (group, row)
    entry = (identity, names)
    with _lock:
        _indexes[key] = entry
        _indexes.move_to_end(key)
        while len(_indexes) > _INDEXES:
            _indexes.popitem(last=False)
    return entry


def _group(path: Path, identity: tuple, group: int) -> list[bytes]:
    key = (str(path), identity, group)
    with _lock:
        cached = _groups.get(key)
        if cached is not None:
            _groups.move_to_end(key)
            return cached
    import pyarrow.parquet as pq

    data = pq.ParquetFile(path).read_row_group(group, columns=["data"]).column(0).to_pylist()
    with _lock:
        _groups[key] = data
        _groups.move_to_end(key)
        while len(_groups) > _GROUPS:
            _groups.popitem(last=False)
    return data


def packed(path: Path) -> bytes | None:
    """The bytes the loose file *path* would hold, from its directory's pack; else ``None``.

    A payload comes back decoded (a ``.gz`` name holds the content, not gzip).
    """
    pack = path.parent / pack_kind(path.name)
    entry = _index(pack)
    if entry is None:
        return None
    identity, names = entry
    found = names.get(path.name)
    if found is None:
        return None
    group, row = found
    return _group(pack, identity, group)[row]


def is_packed(path: Path) -> bool:
    entry = _index(path.parent / pack_kind(path.name))
    return entry is not None and path.name in entry[1]


def packed_names(directory: Path, kind: str) -> list[str]:
    entry = _index(directory / kind)
    return [] if entry is None else sorted(entry[1])


def packed_entries(directory: Path, kind: str) -> Iterator[tuple[str, bytes]]:
    """Every ``(name, bytes)`` of one pack of *directory*, a row group at a time."""
    pack = directory / kind
    if _identity(pack) is None:
        return
    import pyarrow.parquet as pq

    file = pq.ParquetFile(pack)
    for group in range(file.metadata.num_row_groups):
        table = file.read_row_group(group, columns=["name", "data"])
        yield from zip(table.column(0).to_pylist(), table.column(1).to_pylist(), strict=True)


def stored_stat(path: Path) -> os.stat_result | None:
    """The file that holds *path*'s bytes now: the loose file, else its pack."""
    try:
        return os.stat(path)
    except FileNotFoundError:
        pass
    if is_packed(path):
        return os.stat(path.parent / pack_kind(path.name))
    return None


# --- packing ----------------------------------------------------------------------


def _loose(directory: Path) -> list[Path]:
    """Files a writer finished in *directory*: no pack, no hidden temporary."""
    return sorted(
        entry
        for entry in directory.iterdir()
        if entry.is_file()
        and not entry.is_symlink()
        and not entry.name.startswith(".")
        and entry.name not in PACK_FILES
    )


def _decoded(path: Path, data: bytes) -> bytes:
    """A loose payload's content, checked against the digest its name carries."""
    content = gzip.decompress(data) if path.suffix == ".gz" else data
    if hashlib.sha256(content).hexdigest() != path.name.split(".", 1)[0]:
        raise ValueError(f"raw payload digest mismatch: {path}")
    return content


def _write(path: Path, entries: dict[str, bytes]) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    names = sorted(entries)
    table = pa.table(
        {
            "name": pa.array(names, pa.string()),
            "data": pa.array([entries[name] for name in names], pa.binary()),
        }
    )
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    pq.write_table(
        table,
        temporary,
        compression="zstd",
        compression_level=_ZSTD_LEVEL,
        row_group_size=_ROW_GROUP,
    )
    # Windows rejects fsync on a read-only handle (EBADF). r+b does not truncate.
    with open(temporary, "r+b") as handle:
        os.fsync(handle.fileno())


def _check(path: Path, entries: dict[str, bytes], kind: str) -> None:
    """Read the written pack back: the same names, and every entry intact."""
    seen = 0
    for name, data in packed_entries(path.parent, path.name):
        seen += 1
        expected = entries.get(name)
        if expected is None:
            raise ValueError(f"raw pack holds an unexpected entry {name}: {path}")
        if kind == PAYLOADS:
            if hashlib.sha256(data).hexdigest() != name.split(".", 1)[0]:
                raise ValueError(f"raw pack payload digest mismatch {name}: {path}")
        elif data != expected:
            raise ValueError(f"raw pack sidecar differs {name}: {path}")
    if seen != len(entries):
        raise ValueError(f"raw pack holds {seen} entries, expected {len(entries)}: {path}")


def pack_day(directory: Path) -> dict[str, Any]:
    """Merge *directory*'s loose files into its packs, then delete the loose files packed."""
    loose = _loose(directory)
    report = {"directory": str(directory), "files": len(loose), "bytes": 0}
    if not loose:
        return report
    by_kind: dict[str, dict[str, bytes]] = {}
    for kind in (PAYLOADS, SIDECARS):
        by_kind[kind] = dict(packed_entries(directory, kind))
    for path in loose:
        data = path.read_bytes()
        report["bytes"] += _allocated_bytes(path)
        kind = pack_kind(path.name)
        content = _decoded(path, data) if kind == PAYLOADS else data
        earlier = by_kind[kind].get(path.name)
        if earlier is not None and earlier != content:
            raise ValueError(f"raw pack and loose file differ: {path}")
        by_kind[kind][path.name] = content
    for kind, entries in by_kind.items():
        if not entries:
            continue
        target = directory / kind
        temporary = target.with_name(f".{target.name}.{os.getpid()}.tmp")
        from cnequity.file_replace import replace_with_retry

        _write(target, entries)
        try:
            _check(temporary, entries, kind)
            replace_with_retry(temporary, target)
        finally:
            temporary.unlink(missing_ok=True)
    # Both packs are in place and checked; only now do the loose copies go.
    for path in loose:
        path.unlink()
    report["pack_bytes"] = sum(
        _allocated_bytes(directory / kind)
        for kind in (PAYLOADS, SIDECARS)
        if (directory / kind).exists()
    )
    return report


def pack_candidates(meta_root: Path, *, after_days: int, today: date | None = None) -> list[Path]:
    """Day directories at least *after_days* old that hold loose files."""
    root = Path(meta_root) / "raw"
    if after_days <= 0 or not root.is_dir():
        return []
    cutoff = (today or date.today()) - timedelta(days=after_days)
    found = []
    for dataset in sorted(p for p in root.iterdir() if p.is_dir() and not p.is_symlink()):
        for source in sorted(p for p in dataset.iterdir() if p.is_dir() and not p.is_symlink()):
            for day in sorted(p for p in source.iterdir() if p.is_dir() and not p.is_symlink()):
                match = _DAY.fullmatch(day.name)
                if match and date.fromisoformat(match.group(1)) <= cutoff and _loose(day):
                    found.append(day)
    return found


def pack_raw_archive(config, *, apply: bool, today: date | None = None) -> dict[str, Any]:
    """Preview, or with *apply* pack, every day of the archive older than ``pack_after_days``."""
    from cnequity.file_lock import exclusive_lock

    after = int(getattr(config, "raw_archive_pack_after_days", 7) or 0)
    meta = Path(config.meta_root)
    days = pack_candidates(meta, after_days=after, today=today)
    report: dict[str, Any] = {
        "applied": False,
        "pack_after_days": after,
        "days": len(days),
        "files": 0,
        "bytes_before": 0,
        "bytes_after": 0,
        "failed": [],
    }
    if not apply:
        for day in days:
            loose = _loose(day)
            report["files"] += len(loose)
            report["bytes_before"] += sum(_allocated_bytes(p) for p in loose)
        return report
    # One packer at a time; writers never wait on it (see the module docstring).
    with exclusive_lock(meta / "locks" / "raw-pack.lock", blocking=False):
        for day in days:
            try:
                done = pack_day(day)
            except (OSError, ValueError) as exc:
                report["failed"].append({"directory": str(day), "error": str(exc)})
                continue
            report["files"] += done["files"]
            report["bytes_before"] += done["bytes"]
            report["bytes_after"] += done.get("pack_bytes", 0)
    report["applied"] = True
    return report
