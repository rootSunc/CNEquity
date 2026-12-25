"""The raw archive's storage: payloads kept as they arrived, each with a sidecar.

A parser is a pure function of a response body, so keeping the bodies makes
every parse repeatable: a parser fix is replayed over what was fetched,
offline, instead of asking the source again (which may no longer say the same).

:class:`RawStore` keeps each payload once, compressed and named by its digest,
and one JSON sidecar per observation of it: what was asked (parameters and URL
with credentials masked, never headers), when, the status, and how it is
stored. It is an audit artifact, not a request cache: it never stores
authorization headers, cookies, tokens, proxy settings, or a client's
configuration. A parameter or URL query value whose name says it is a
credential (``apiKey``, ``access_token``, ``client_secret``) is kept as
``<redacted>``, and a URL's user and password are dropped; a cursor such as
``page_token`` is kept, since a replay needs it.
:class:`equitylake_core.raw.RawArchive` keeps a fetcher's answers in one; a
market adds its own evidence rules on top.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import stat
import tempfile
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass, field, fields
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from equitylake_core.files import publish_once, write_json_atomic
from equitylake_core.lock import LockLevel, file_lock
from equitylake_core.raw_pack import PACK_FILES, SIDECARS, is_packed, packed, packed_entries
from equitylake_core.raw_pack import stored_stat as _stored_stat

__all__ = [
    "ARCHIVE_SCHEMA_VERSION",
    "is_credential_name",
    "RawArchiveError",
    "RawRecord",
    "RawStore",
    "redact_url",
    "REDACTED",
    "sanitize_request_params",
    "sanitize_url",
]

_SAFE_SOURCE = re.compile(r"[^A-Za-z0-9._-]+")
#: The shape of a sidecar; a sidecar of another shape is not read.
ARCHIVE_SCHEMA_VERSION = 1
#: Payload formats that are already compressed internally.
_STORED_UNCOMPRESSED_FORMATS = frozenset({"pdf"})

REDACTED = "<redacted>"

# Matched against a name with case and separators removed: the whole name, or
# its ending. Any name ending in ``token`` is a credential except a pagination
# cursor (``page_token``, ``NextToken``), which a replay needs to repeat the request.
_CREDENTIAL_NAMES = frozenset({"key", "sig", "auth"})
_CREDENTIAL_ENDINGS = (
    "token",
    "apikey",
    "apikeyid",
    "accesskey",
    "secretkey",
    "privatekey",
    "secret",
    "password",
    "passwd",
    "signature",
    "credential",
    "credentials",
    "authorization",
    "cookie",
    "proxy",
)
_CURSOR_ENDINGS = ("pagetoken", "nexttoken", "continuationtoken")
_SEPARATORS = re.compile(r"[^a-z0-9]")


def is_credential_name(name: str) -> bool:
    """Whether a parameter called *name* carries a credential (or a proxy, which may embed one)."""
    flat = _SEPARATORS.sub("", str(name).lower())
    if flat.endswith(_CURSOR_ENDINGS):
        return False
    return flat in _CREDENTIAL_NAMES or flat.endswith(_CREDENTIAL_ENDINGS)


def redact_url(url: str) -> str:
    """*url* without user and password, and with credential query values masked.

    A URL with neither is kept exactly as given, encoding included; one that
    cannot be parsed is ``<redacted>`` as a whole.
    """
    try:
        parts = urlsplit(url)
        host = parts.hostname or ""
        if parts.port is not None:
            host = f"{host}:{parts.port}"
    except ValueError:
        return REDACTED
    pairs = parse_qsl(parts.query, keep_blank_values=True)
    if "@" not in parts.netloc and not any(is_credential_name(key) for key, _ in pairs):
        return url
    query = [(key, REDACTED if is_credential_name(key) else value) for key, value in pairs]
    return urlunsplit((parts.scheme, host, parts.path, urlencode(query), parts.fragment))


class RawArchiveError(RuntimeError):
    """Raised for invalid archive metadata or an unavailable payload."""


@dataclass(frozen=True)
class RawRecord:
    """One observation in the archive: what was asked, and the payload that answered it.

    Kept as a JSON sidecar beside the payload. ``dataset`` names the archive's
    first folder: the dataset the payload was fetched for, or the kind of
    request (:func:`request_kind`) when one answer serves several datasets.
    """

    dataset: str
    source: str
    captured_at: str
    payload_sha256: str
    payload_bytes: int
    compressed_bytes: int
    compression: str
    payload_format: str
    payload_path: str
    metadata_path: str
    request_params: dict[str, Any]
    run_id: str | None = None
    url: str | None = None
    response_status: int | None = None
    # Optional transport and pagination context.  These are deliberately
    # separate from ``request_params`` so a replay can distinguish the form
    # sent to the source from metadata observed in its response.
    http_metadata: dict[str, Any] = field(default_factory=dict)
    pagination: dict[str, Any] = field(default_factory=dict)
    # A request observation may point at an already existing content-addressed
    # payload.  CNINFO needs one sidecar per page request even when two pages
    # happen to return byte-identical bodies (a common no-progress signal).
    observation_id: str | None = None
    # Stable logical fetch scope.  A run may contain several independent
    # requests for the same dataset (for example, one TDX chunk per worker or
    # one CNINFO date slice), so run_id alone is not an evidence identity.
    request_scope: str | None = None
    # The fetcher's name for the request (``Request.key``), which a reuse looks
    # answers up by. It is not sent to the source, so it is not a request param.
    request_key: str | None = None

    @property
    def key(self) -> str | None:
        """The fetcher's request key; sidecars before ``request_key`` kept it in the params."""
        if self.request_key is not None:
            return self.request_key
        legacy = self.request_params.get("key")
        return legacy if isinstance(legacy, str) else None

    def to_dict(self) -> dict[str, Any]:
        payload = {item.name: getattr(self, item.name) for item in fields(RawRecord)}
        return {"schema_version": ARCHIVE_SCHEMA_VERSION, **payload}


def _safe_component(value: object, fallback: str) -> str:
    text = _SAFE_SOURCE.sub("_", str(value or "").strip())[:100].strip("._")
    return text or fallback


def _lstat(path: Path) -> os.stat_result | None:
    try:
        return path.lstat()
    except FileNotFoundError:
        return None


def _reject_symlink_path(path: Path, *, label: str) -> None:
    """Reject a lexical path whose root or existing ancestor is a symlink."""

    lexical = Path(path).expanduser()
    if not lexical.is_absolute():
        lexical = Path.cwd() / lexical
    cursor = Path(lexical.anchor)
    parts = lexical.parts
    for index, part in enumerate(parts):
        if part == lexical.anchor:
            continue
        cursor = cursor / part
        info = _lstat(cursor)
        if info is None:
            # Descendants cannot exist below an absent component.  They may
            # be created later, but only after every existing ancestor above
            # this point has passed the no-follow check.
            break
        # Permit only root-owned filesystem aliases outside the archive
        # boundary (notably macOS /var and /tmp).  The configured metadata
        # root itself and all user-controlled descendants still fail closed.
        trusted_system_alias = (
            cursor != lexical
            and cursor.parent == Path(lexical.anchor)
            and getattr(info, "st_uid", -1) == 0
        )
        if stat.S_ISLNK(info.st_mode) and not trusted_system_alias:
            raise RawArchiveError(f"raw archive {label} contains symlink ancestor: {cursor}")
        if trusted_system_alias:
            continue
        if index < len(parts) - 1 and not stat.S_ISDIR(info.st_mode):
            raise RawArchiveError(f"raw archive {label} ancestor is not a directory: {cursor}")


def _safe_archive_path(root: Path, relative: Path, *, label: str) -> Path:
    """Join an internal archive path after a no-follow and containment check."""

    root = Path(root)
    _reject_symlink_path(root, label=f"{label} root")
    candidate = root / relative
    _reject_symlink_path(candidate, label=label)
    try:
        candidate.resolve(strict=False).relative_to(root.resolve(strict=False))
    except ValueError as exc:
        raise RawArchiveError(f"unsafe raw archive {label} path: {relative}") from exc
    return candidate


def _reject_regular_file(path: Path, *, label: str) -> os.stat_result:
    """Reject links/special files before a sensitive archive read or write."""

    _reject_symlink_path(path, label=label)
    info = _lstat(path)
    if info is None:
        raise FileNotFoundError(path)
    if stat.S_ISLNK(info.st_mode):
        raise RawArchiveError(f"raw archive {label} is a symlink: {path}")
    if not stat.S_ISREG(info.st_mode):
        raise RawArchiveError(f"raw archive {label} is not a regular file: {path}")
    return info


def _read_json_object(path: Path, *, label: str) -> dict[str, Any]:
    """Read one archive sidecar through a no-follow file descriptor."""

    _reject_regular_file(path, label=label)
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    try:
        with os.fdopen(fd, "r", encoding="utf-8", closefd=True) as handle:
            fd = -1
            payload = json.load(handle)
    finally:
        if fd != -1:
            os.close(fd)
    if not isinstance(payload, dict):
        raise RawArchiveError(f"invalid raw archive metadata: {path}")
    return payload


def _load_sidecar(path: Path) -> dict[str, Any]:
    """A sidecar from its loose file, else from its day's pack (``raw_pack``)."""
    if _lstat(path) is not None:
        return _read_json_object(path, label="metadata")
    data = packed(path)
    if data is None:
        raise FileNotFoundError(path)
    try:
        payload = json.loads(data)
    except ValueError as exc:
        raise RawArchiveError(f"invalid packed raw metadata: {path}") from exc
    if not isinstance(payload, dict):
        raise RawArchiveError(f"invalid packed raw metadata: {path}")
    return payload


def _sidecar_paths(root: Path) -> list[Path]:
    """Every sidecar under *root*, loose or packed, by the path it is known by."""
    found: set[Path] = set()
    for path in _files_no_follow(root):
        if path.suffix == ".json":
            found.add(path)
        elif path.name == SIDECARS:
            found.update(path.parent / name for name, _ in packed_entries(path.parent, SIDECARS))
    return sorted(found)


def _files_no_follow(root: Path) -> list[Path]:
    """Recursively list archive files without traversing directory links."""

    _reject_symlink_path(root, label="root")
    root_info = _lstat(root)
    if root_info is None:
        return []
    if not stat.S_ISDIR(root_info.st_mode):
        raise RawArchiveError(f"raw archive root is not a directory: {root}")
    files: list[Path] = []

    def visit(directory: Path) -> None:
        try:
            with os.scandir(directory) as iterator:
                entries = sorted(iterator, key=lambda entry: entry.name)
        except OSError as exc:
            raise RawArchiveError(f"raw archive directory cannot be read: {directory}") from exc
        for entry in entries:
            info = entry.stat(follow_symlinks=False)
            path = Path(entry.path)
            if stat.S_ISLNK(info.st_mode):
                raise RawArchiveError(f"raw archive path is a symlink: {path}")
            if stat.S_ISDIR(info.st_mode):
                visit(path)
            elif stat.S_ISREG(info.st_mode):
                files.append(path)
            else:
                raise RawArchiveError(f"raw archive path is not regular: {path}")

    visit(root)
    return files


def _redact(value: Any, *, key: str | None = None) -> Any:
    """Return JSON-compatible request metadata without secret material (the core's rule)."""
    if key is not None and is_credential_name(key):
        return REDACTED
    if isinstance(value, Mapping):
        return {str(k): _redact(v, key=str(k)) for k, v in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [_redact(item) for item in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return str(value)


def sanitize_request_params(params: Mapping[str, Any] | None) -> dict[str, Any]:
    """Redact sensitive keys recursively and return a detached mapping."""
    if not params:
        return {}
    return dict(_redact(dict(params)))


def sanitize_url(url: str | None) -> str | None:
    """*url* without its user and password and with credential query values masked."""
    if not url:
        return None
    return redact_url(str(url))


def _payload_bytes(payload: Any, payload_format: str | None) -> tuple[bytes, str]:
    if isinstance(payload, bytes):
        return payload, payload_format or "bytes"
    if isinstance(payload, bytearray):
        return bytes(payload), payload_format or "bytes"
    if isinstance(payload, str):
        return payload.encode("utf-8"), payload_format or "text"
    try:
        encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode(
            "utf-8"
        )
    except (TypeError, ValueError) as exc:
        raise RawArchiveError(f"payload is not serializable: {exc}") from exc
    return encoded, payload_format or "json"


def _write_bytes_once(path: Path, data: bytes) -> bool:
    """Atomically create *path* without replacing an existing immutable file.

    Returns True if *path* was newly created, False if an existing file won.
    """
    _reject_symlink_path(path, label="payload")
    existing = _lstat(path)
    if existing is not None:
        if stat.S_ISLNK(existing.st_mode):
            raise RawArchiveError(f"raw archive payload is a symlink: {path}")
        if not stat.S_ISREG(existing.st_mode):
            raise RawArchiveError(f"raw archive payload is not a regular file: {path}")
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    _reject_symlink_path(path.parent, label="payload parent")
    fd, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        # An existing file with the same hash is the immutable payload already
        # present. Do not overwrite it; callers verify the bytes afterwards.
        return publish_once(temporary, path)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise


_STDLIB_GZIP_COMPRESS = gzip.compress


def _compress_gzip(raw: bytes) -> bytes:
    if gzip.compress is _STDLIB_GZIP_COMPRESS:
        return gzip.compress(raw, compresslevel=1, mtime=0)
    return gzip.compress(raw, mtime=0)


def _decompress_payload(compressed: bytes, compression: str, path: Path) -> bytes:
    """Decode one stored payload and normalize corruption to ``RawArchiveError``."""
    mode = str(compression or "").lower()
    if mode == "none":
        return compressed
    if mode != "gzip":
        raise RawArchiveError(f"unsupported raw payload compression {compression!r}: {path}")
    try:
        return gzip.decompress(compressed)
    except (OSError, EOFError, ValueError) as exc:
        raise RawArchiveError(f"raw payload cannot be decompressed: {path}") from exc


def _verify_stored_payload(
    path: Path,
    expected_compressed: bytes | None = None,
    *,
    digest: str | None = None,
    compression: str,
    payload_bytes: int | None = None,
    compressed_bytes: int | None = None,
) -> bytes:
    """Read, decode, and hash-check a payload every time it is reused.

    Content-addressed paths are not sufficient protection by themselves: an
    attacker (or a damaged filesystem) can replace a file with another byte
    sequence of the same length.  Re-reading and decoding the existing file
    on every archive hit makes that case observable before metadata is
    returned or a replay is allowed.

    A packed payload (``raw_pack``) is stored decoded, so its compressed form
    cannot be compared; its size and digest are, against the record and the
    digest its name carries.
    """
    if _lstat(path) is None:
        content = packed(path)
        if content is None:
            raise FileNotFoundError(path)
        if payload_bytes is not None and len(content) != int(payload_bytes):
            raise RawArchiveError(f"raw payload size mismatch after decompression: {path}")
        actual = hashlib.sha256(content).hexdigest()
        if actual != path.name.split(".", 1)[0] or (digest and actual != str(digest)):
            raise RawArchiveError(f"raw payload digest mismatch: {path}")
        if expected_compressed is not None and (
            _decompress_payload(expected_compressed, compression, path) != content
        ):
            raise RawArchiveError(f"immutable raw payload bytes changed: {path}")
        return content
    _reject_regular_file(path, label="payload")
    try:
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(path, flags)
        try:
            opened = os.fstat(fd)
            if not stat.S_ISREG(opened.st_mode):
                raise RawArchiveError(f"raw archive payload is not a regular file: {path}")
            with os.fdopen(fd, "rb", closefd=True) as handle:
                fd = -1
                stored = handle.read()
        finally:
            if fd != -1:
                os.close(fd)
    except OSError as exc:
        raise RawArchiveError(f"raw payload cannot be read: {path}") from exc
    if compressed_bytes is not None and len(stored) != int(compressed_bytes):
        raise RawArchiveError(f"raw payload compressed size mismatch: {path}")
    if expected_compressed is not None and len(stored) != len(expected_compressed):
        raise RawArchiveError(f"immutable raw payload changed unexpectedly: {path}")
    if expected_compressed is not None and stored != expected_compressed:
        raise RawArchiveError(f"immutable raw payload bytes changed: {path}")
    raw = _decompress_payload(stored, compression, path)
    if payload_bytes is not None and len(raw) != int(payload_bytes):
        raise RawArchiveError(f"raw payload size mismatch after decompression: {path}")
    if digest and hashlib.sha256(raw).hexdigest() != str(digest):
        raise RawArchiveError(f"raw payload digest mismatch: {path}")
    return raw


class RawStore:
    """Payloads kept as they arrived, under ``<home>/raw``, each with a JSON sidecar.

    Layout: ``raw/<dataset>/source=<source>/captured_date=<UTC day>/``, one
    content-addressed payload ``<sha256>.gz`` (``.bin`` when stored as is) and
    one sidecar ``<sha256>[.<observation>].json`` per observation. A finished
    day may be packed into two Parquet files (:mod:`equitylake_core.raw_pack`);
    names stay the same. A folder of payloads may live outside *home*
    (:meth:`register_external`). Every read decodes and checks the payload
    against its digest; no path is followed through a link.
    """

    #: The record type sidecars are read into; a market may extend it.
    record_type: type[RawRecord] = RawRecord

    def __init__(
        self,
        home: Path | str,
        *,
        compression: str = "gzip",
        max_payload_bytes: int | None = None,
    ):
        self.home = Path(home)
        self.root = self.home / "raw"
        self.compression = str(compression or "gzip").lower()
        self.max_payload_bytes = max_payload_bytes
        if self.compression not in {"gzip", "none"}:
            raise ValueError("raw archive compression must be 'gzip' or 'none'")
        if max_payload_bytes is not None and int(max_payload_bytes) < 1:
            raise ValueError("raw archive max_payload_bytes must be >= 1")

    def _registry_lock(self) -> AbstractContextManager[Any]:
        """Held while the external locations file changes."""
        return file_lock(self.home / "locks" / "raw-storage.lock", level=LockLevel.DATA)

    def _validate_roots(self) -> None:
        """Check configured archive roots before any filesystem operation."""

        _reject_symlink_path(self.home, label="archive home")
        _reject_symlink_path(self.root, label="raw root")

    def external_locations(self) -> list[dict[str, Any]]:
        """Read lake-local locations; sidecars and logical paths stay portable."""
        self._validate_roots()
        path = self.home / "raw_storage.json"
        if _lstat(path) is None:
            return []
        value = _read_json_object(path, label="storage locations")
        if value.get("schema_version") != 1 or not isinstance(value.get("locations"), list):
            raise RawArchiveError("invalid raw storage locations")
        seen = set()
        for location in value["locations"]:
            if not isinstance(location, dict):
                raise RawArchiveError("invalid raw storage location")
            prefix = Path(str(location.get("prefix", "")))
            root = Path(str(location.get("root", ""))).expanduser()
            formats = location.get("formats")
            if (
                len(prefix.parts) != 3
                or prefix.parts[0] != "raw"
                or _safe_component(prefix.parts[1], "") != prefix.parts[1]
                or not prefix.parts[2].startswith("source=")
                or _safe_component(prefix.parts[2][7:], "") != prefix.parts[2][7:]
                or prefix.as_posix() in seen
                or not root.is_absolute()
                or ".." in root.parts
                or not isinstance(formats, list)
                or not formats
                or any(not isinstance(f, str) or not re.fullmatch(r"[a-z_]+", f) for f in formats)
            ):
                raise RawArchiveError("invalid raw storage location")
            _reject_symlink_path(root, label="external root")
            lake = self.home.absolute().parent
            if root == lake or lake in root.parents or root in self.home.absolute().parents:
                raise RawArchiveError("external raw storage must be outside the lake")
            seen.add(prefix.as_posix())
        return value["locations"]

    def register_external(
        self, dataset: str, source: str, root: Path | str, *, formats: tuple[str, ...] = ("pdf",)
    ) -> dict[str, Any]:
        """Register an existing external folder without moving or deleting bytes.

        Registration affects new payloads of the selected formats. All readers,
        including ones constructed before registration, resolve old logical
        paths through the same lake-local file. Existing local bytes remain
        readable while an operator copies and verifies the external archive.
        """
        if (
            not dataset
            or not source
            or _safe_component(dataset, "") != dataset
            or _safe_component(source, "") != source
        ):
            raise RawArchiveError("invalid external archive dataset or source")
        root = Path(root).expanduser().absolute()
        if ".." in root.parts:
            raise RawArchiveError("external raw storage root must not contain '..'")
        _reject_symlink_path(root, label="external root")
        if not root.is_dir():
            raise RawArchiveError(f"external raw storage is unavailable: {root}")
        location = {
            "prefix": f"raw/{dataset}/source={source}",
            "root": str(root),
            "formats": list(formats),
        }
        # Validate a proposed location with exactly the same rules as readers.
        if not formats or any(
            not isinstance(f, str) or not re.fullmatch(r"[a-z_]+", f) for f in formats
        ):
            raise RawArchiveError("invalid external payload formats")
        lake = self.home.absolute().parent
        if root == lake or lake in root.parents or root in self.home.absolute().parents:
            raise RawArchiveError("external raw storage must be outside the lake")
        with self._registry_lock():
            locations = self.external_locations()
            previous = next((x for x in locations if x["prefix"] == location["prefix"]), None)
            if previous is not None and previous != location:
                raise RawArchiveError(
                    "external location already registered; migrate it before changing"
                )
            if previous is None:
                locations.append(location)
                write_json_atomic(
                    self.home / "raw_storage.json",
                    {"schema_version": 1, "locations": locations},
                    indent=2,
                )
        return location

    def payload_file(self, relative: str | Path, *, writing_format: str | None = None) -> Path:
        """Resolve a logical payload path without weakening no-follow checks."""
        relative = Path(relative)
        if relative.is_absolute() or ".." in relative.parts or not relative.parts:
            raise RawArchiveError(f"unsafe raw archive path: {relative}")
        local = _safe_archive_path(self.home, relative, label="payload")
        for location in self.external_locations():
            prefix = Path(location["prefix"])
            if prefix not in relative.parents:
                continue
            root = Path(location["root"])
            external = _safe_archive_path(root, relative, label="external payload")
            selected = writing_format in location["formats"] if writing_format else False
            if writing_format and not selected:
                return local
            # Readers and immutable re-archives must agree while old local
            # payloads are being copied. Never validate an external copy and
            # then return a receipt whose preferred local bytes are corrupt.
            if _lstat(local) is not None or is_packed(local):
                return local
            if not root.is_dir():
                raise RawArchiveError(f"external raw storage is unavailable: {root}")
            return external
        return local

    def export_files(self, dataset: str) -> dict[Path, Path]:
        """Materialize the logical raw tree, including external payloads.

        Portable snapshots deliberately omit the machine's location registry.
        A missing external volume must fail instead of producing a baseline
        whose source sidecars silently point to absent evidence.
        """
        if not dataset or _safe_component(dataset, "") != dataset:
            raise RawArchiveError("invalid raw archive dataset")
        result = {p.relative_to(self.home): p for p in _files_no_follow(self.root / dataset)}
        for location in self.external_locations():
            prefix = Path(location["prefix"])
            if prefix.parts[1] != dataset:
                continue
            root = Path(location["root"])
            if not root.is_dir():
                raise RawArchiveError(f"external raw storage is unavailable: {root}")
            for path in _files_no_follow(root / prefix):
                relative = path.relative_to(root)
                if relative in result:
                    existing = result[relative]
                    if existing.stat().st_size != path.stat().st_size:
                        raise RawArchiveError(f"conflicting raw payload copies: {relative}")
                    with existing.open("rb") as a, path.open("rb") as b:

                        def checksum(stream):
                            hashed = hashlib.sha256()
                            for block in iter(lambda: stream.read(1024 * 1024), b""):
                                hashed.update(block)
                            return hashed.digest()

                        if checksum(a) != checksum(b):
                            raise RawArchiveError(f"conflicting raw payload copies: {relative}")
                else:
                    result[relative] = path
        # A packed day exports its two pack files; what they hold counts as present.
        present = set(result)
        sidecars: list[tuple[Path, dict[str, Any]]] = []
        for relative, path in list(result.items()):
            if relative.suffix == ".json":
                sidecars.append((relative, _read_json_object(path, label="metadata")))
            elif relative.name in PACK_FILES:
                for name, data in packed_entries(path.parent, relative.name):
                    present.add(relative.parent / name)
                    if relative.name == SIDECARS:
                        sidecars.append((relative.parent / name, json.loads(data)))
        for _relative, record in sidecars:
            if record.get("schema_version") == ARCHIVE_SCHEMA_VERSION and record.get(
                "payload_path"
            ):
                if Path(record["payload_path"]) not in present:
                    raise RawArchiveError(f"missing raw archive payload: {record['payload_path']}")
        return result

    def sidecars(
        self, dataset: str, source: str | None = None, *, name_glob: str = "*.json"
    ) -> list[tuple[str, dict[str, Any]]]:
        """``(metadata_path, sidecar)`` of a dataset's observations, loose or packed.

        Reads sidecars only, never payloads: for callers that pick an
        observation by its request before reading it with :meth:`read`.
        *name_glob* matches the sidecar's file name; results are sorted by path.
        """
        from fnmatch import fnmatchcase

        self._validate_roots()
        if not dataset or _safe_component(dataset, "") != dataset:
            raise RawArchiveError("invalid raw archive dataset")
        root = self.root / dataset
        if source is not None:
            if _safe_component(source, "") != source:
                raise RawArchiveError("invalid raw archive source")
            root = root / f"source={source}"
        if _lstat(root) is None:
            return []
        out = []
        for path in _sidecar_paths(root):
            if fnmatchcase(path.name, name_glob):
                out.append((path.relative_to(self.home).as_posix(), _load_sidecar(path)))
        return out

    def stored_stat(self, relative: str | Path) -> os.stat_result | None:
        """The file holding a logical path's bytes now (loose or its pack), or ``None``."""
        return _stored_stat(self.payload_file(relative))

    def archive(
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
    ) -> RawRecord:
        """Keep one payload and its redacted sidecar; the same observation again is a no-op."""
        self._validate_roots()
        raw, fmt = _payload_bytes(payload, payload_format)
        if self.max_payload_bytes is not None and len(raw) > int(self.max_payload_bytes):
            raise RawArchiveError(
                f"raw payload for {dataset} is {len(raw)} bytes, exceeds configured limit "
                f"{self.max_payload_bytes}"
            )
        digest = hashlib.sha256(raw).hexdigest()
        source_part = _safe_component(source, "unknown")
        dataset_part = _safe_component(dataset, "dataset")
        stamp = (captured_at or datetime.now(timezone.utc)).astimezone(timezone.utc)
        day = stamp.date().isoformat()
        base = self.root / dataset_part / f"source={source_part}" / f"captured_date={day}"
        compression = self.compression
        # gzip -9 shrank archived report PDFs by about 1% at real CPU cost.
        # A copy already stored compressed keeps its form, so a replayed
        # observation still matches its existing sidecar.
        if (
            compression == "gzip"
            and fmt in _STORED_UNCOMPRESSED_FORMATS
            and _lstat(self.payload_file((base / f"{digest}.gz").relative_to(self.home))) is None
        ):
            compression = "none"
        compressed = _compress_gzip(raw) if compression == "gzip" else raw
        suffix = ".gz" if compression == "gzip" else ".bin"
        relative_payload = (base / f"{digest}{suffix}").relative_to(self.home)
        payload_path = self.payload_file(relative_payload, writing_format=fmt)
        # The payload itself remains content addressed.  A caller that needs
        # to account for two observations of the same bytes (CNINFO page 1
        # and page 2 can be identical) may request a deterministic observation
        # sidecar.  Replaying the exact same observation still resolves to the
        # same path and is a no-op.
        observation_suffix = ""
        if observation_id is not None:
            observation_digest = hashlib.sha256(str(observation_id).encode("utf-8")).hexdigest()
            observation_suffix = f".{observation_digest}"
        metadata_path = base / f"{digest}{observation_suffix}.json"
        _safe_archive_path(
            self.root,
            metadata_path.relative_to(self.root),
            label="metadata",
        )
        created = False
        if _lstat(payload_path) is not None or not is_packed(payload_path):
            created = _write_bytes_once(payload_path, compressed)
        if not created:
            # Do not trust an existing content-addressed file merely because its
            # path and byte length match. Re-decode and hash it once on every
            # archive hit, including the same-size replacement case.
            if compression == "gzip" and _lstat(payload_path) is not None:
                # Python 3.11 and 3.12+ (or different compression levels) gzip
                # the same bytes differently; the address is the decoded content.
                _verify_stored_payload(
                    payload_path, digest=digest, compression=compression, payload_bytes=len(raw)
                )
                compressed = payload_path.read_bytes()
            else:
                _verify_stored_payload(
                    payload_path,
                    compressed,
                    digest=digest,
                    compression=compression,
                    payload_bytes=len(raw),
                    compressed_bytes=len(compressed),
                )
        relative_payload = relative_payload.as_posix()
        relative_metadata = metadata_path.relative_to(self.home).as_posix()
        record = self.record_type(
            dataset=str(dataset),
            source=str(source),
            captured_at=stamp.isoformat(),
            payload_sha256=digest,
            payload_bytes=len(raw),
            compressed_bytes=len(compressed),
            compression=compression,
            payload_format=fmt,
            payload_path=relative_payload,
            metadata_path=relative_metadata,
            request_params=sanitize_request_params(request_params),
            run_id=str(run_id) if run_id is not None else None,
            url=sanitize_url(url),
            response_status=int(response_status) if response_status is not None else None,
            http_metadata=sanitize_request_params(http_metadata),
            pagination=sanitize_request_params(pagination),
            observation_id=str(observation_id) if observation_id is not None else None,
            request_scope=str(request_scope) if request_scope is not None else None,
            request_key=str(request_key) if request_key is not None else None,
        )
        if _lstat(metadata_path) is not None or is_packed(metadata_path):
            try:
                existing = _load_sidecar(metadata_path)
            except (OSError, ValueError, RawArchiveError) as exc:
                raise RawArchiveError(f"invalid existing raw metadata: {metadata_path}") from exc
            if existing.get("payload_sha256") != digest:
                raise RawArchiveError(f"raw metadata hash mismatch: {metadata_path}")
            for key, expected in {
                "dataset": str(dataset),
                "source": str(source),
                "payload_bytes": len(raw),
                "compressed_bytes": len(compressed),
                "compression": compression,
                "payload_format": fmt,
                "payload_path": relative_payload,
                "metadata_path": relative_metadata,
                "http_metadata": sanitize_request_params(http_metadata),
                "pagination": sanitize_request_params(pagination),
                "observation_id": str(observation_id) if observation_id is not None else None,
                "request_scope": str(request_scope) if request_scope is not None else None,
            }.items():
                if existing.get(key) != expected:
                    raise RawArchiveError(f"raw metadata {key} mismatch: {metadata_path}")
        else:
            _reject_symlink_path(metadata_path, label="metadata")
            write_json_atomic(metadata_path, record.to_dict(), indent=2, ensure_ascii=False)
        return record

    def records(self, dataset: str | None = None) -> list[RawRecord]:
        self._validate_roots()
        if dataset:
            root = _safe_archive_path(
                self.root,
                Path(_safe_component(dataset, "dataset")),
                label="dataset",
            )
        else:
            root = self.root
        if _lstat(root) is None:
            return []
        out: list[RawRecord] = []
        for path in _sidecar_paths(root):
            try:
                payload = _load_sidecar(path)
                if payload.get("schema_version") != ARCHIVE_SCHEMA_VERSION:
                    continue
                payload.pop("schema_version", None)
                record = self.record_type(**payload)
                # Listing an archive is also an integrity-sensitive read. Do
                # not hand callers metadata for a payload that was replaced
                # with a same-size or otherwise malformed file.
                self.read(record)
                out.append(record)
            except (OSError, ValueError, TypeError) as exc:
                raise RawArchiveError(f"invalid raw archive metadata: {path}") from exc
        return out

    def captures(self, dataset: str, source: str, *, since: date) -> list[RawRecord]:
        """Answered (200) requests with a request key, captured on *since* or later.

        Reads only those capture days' sidecars, never payloads: a replay of
        recent days stays cheap however long the archive grows. Sorted by
        capture time.
        """
        self._validate_roots()
        home = _safe_archive_path(
            self.root,
            Path(_safe_component(dataset, "dataset"))
            / f"source={_safe_component(source, 'unknown')}",
            label="source",
        )
        if _lstat(home) is None:
            return []
        out: list[RawRecord] = []
        for day in sorted(home.iterdir()):
            if not day.name.startswith("captured_date=") or day.name < (
                f"captured_date={since.isoformat()}"
            ):
                continue
            for path in _sidecar_paths(day):
                try:
                    payload = _load_sidecar(path)
                except (OSError, ValueError, RawArchiveError):
                    continue
                if (
                    payload.get("schema_version") != ARCHIVE_SCHEMA_VERSION
                    or payload.get("response_status") != 200
                ):
                    continue
                payload.pop("schema_version", None)
                record = self.record_type(**payload)
                if record.key is not None:
                    out.append(record)
        return sorted(out, key=lambda record: record.captured_at)

    def latest_answer(
        self,
        dataset: str,
        source: str,
        key: str,
        *,
        since: datetime,
        until: datetime | None = None,
    ) -> bytes | None:
        """The newest 200 answer to request *key* (:attr:`RawRecord.key`), captured at or after *since* (and not after *until*).

        Reads only the capture days from *since* on, so a lookup stays cheap
        however long the archive grows.
        """
        self._validate_roots()
        home = _safe_archive_path(
            self.root,
            Path(_safe_component(dataset, "dataset"))
            / f"source={_safe_component(source, 'unknown')}",
            label="source",
        )
        if _lstat(home) is None:
            return None
        cutoff = since.astimezone(timezone.utc)
        best: RawRecord | None = None
        for day in sorted(home.iterdir()):
            if (
                not day.name.startswith("captured_date=")
                or day.name < f"captured_date={cutoff:%Y-%m-%d}"
            ):
                continue
            for path in _sidecar_paths(day):
                try:
                    payload = _load_sidecar(path)
                except (OSError, ValueError, RawArchiveError):
                    continue
                if (
                    payload.get("schema_version") != ARCHIVE_SCHEMA_VERSION
                    or payload.get("response_status") != 200
                ):
                    continue
                payload.pop("schema_version", None)
                record = self.record_type(**payload)
                if record.key != key:
                    continue
                captured = datetime.fromisoformat(record.captured_at)
                if captured < cutoff or (until is not None and captured > until):
                    continue
                if best is None or record.captured_at > best.captured_at:
                    best = record
        return None if best is None else self.read(best)

    def record(self, metadata_path: str | Path) -> RawRecord:
        """Load and integrity-check one sidecar without enumerating a dataset.

        Publish receipts use this narrow lookup so validation cannot discover
        a different observation merely because it shares ``dataset`` and
        ``run_id`` with the current fetch.
        """
        candidate = Path(metadata_path)
        if candidate.is_absolute():
            try:
                relative = candidate.relative_to(self.home)
            except ValueError as exc:
                raise RawArchiveError(f"unsafe raw metadata path: {metadata_path}") from exc
        else:
            relative = candidate
        if not relative.parts or relative.is_absolute() or ".." in relative.parts:
            raise RawArchiveError(f"unsafe raw metadata path: {metadata_path}")
        path = _safe_archive_path(self.home, relative, label="metadata")
        if _lstat(path) is None and not is_packed(path):
            raise FileNotFoundError(path)
        try:
            payload = _load_sidecar(path)
            if payload.get("schema_version") != ARCHIVE_SCHEMA_VERSION:
                raise RawArchiveError(f"unsupported raw metadata schema: {path}")
            payload.pop("schema_version", None)
            record = self.record_type(**payload)
        except (OSError, ValueError, TypeError) as exc:
            raise RawArchiveError(f"invalid raw archive metadata: {path}") from exc
        expected_metadata = path.relative_to(self.home).as_posix()
        if record.metadata_path != expected_metadata:
            raise RawArchiveError(f"raw metadata path mismatch: {path}")
        self.read(record)
        return record

    def read(self, record: RawRecord | Mapping[str, Any] | str | Path) -> bytes:
        self._validate_roots()
        expected_payload_bytes: int | None = None
        expected_compressed_bytes: int | None = None
        metadata_relative: str | None = None
        if isinstance(record, RawRecord):
            relative = record.payload_path
            metadata_relative = record.metadata_path
            digest = record.payload_sha256
            compression = record.compression
            expected_payload_bytes = record.payload_bytes
            expected_compressed_bytes = record.compressed_bytes
        elif isinstance(record, Mapping):
            relative = str(record.get("payload_path", ""))
            if record.get("metadata_path"):
                metadata_relative = str(record["metadata_path"])
            digest = str(record.get("payload_sha256", ""))
            compression = str(record.get("compression", "gzip"))
            if record.get("payload_bytes") is not None:
                try:
                    expected_payload_bytes = int(record["payload_bytes"])
                except (TypeError, ValueError) as exc:
                    raise RawArchiveError("invalid raw payload_bytes metadata") from exc
            if record.get("compressed_bytes") is not None:
                try:
                    expected_compressed_bytes = int(record["compressed_bytes"])
                except (TypeError, ValueError) as exc:
                    raise RawArchiveError("invalid raw compressed_bytes metadata") from exc
        else:
            candidate = Path(record)
            if candidate.is_absolute():
                try:
                    relative = candidate.relative_to(self.home).as_posix()
                except ValueError as exc:
                    raise RawArchiveError(f"unsafe raw archive path: {candidate}") from exc
            else:
                relative = candidate.as_posix()
            digest = ""
            compression = "gzip" if relative.endswith(".gz") else "none"
        if not relative or Path(relative).is_absolute() or ".." in Path(relative).parts:
            raise RawArchiveError(f"unsafe raw archive path: {relative}")
        if metadata_relative:
            metadata_path_value = Path(metadata_relative)
            if metadata_path_value.is_absolute() or ".." in metadata_path_value.parts:
                raise RawArchiveError(f"unsafe raw metadata path: {metadata_relative}")
            metadata_path = _safe_archive_path(
                self.home,
                metadata_path_value,
                label="metadata",
            )
            if _lstat(metadata_path) is not None:
                _reject_regular_file(metadata_path, label="metadata")
        path = self.payload_file(relative)
        try:
            return _verify_stored_payload(
                path,
                digest=digest or None,
                compression=compression,
                payload_bytes=expected_payload_bytes,
                compressed_bytes=expected_compressed_bytes,
            )
        except (FileNotFoundError, RawArchiveError) as exc:
            # A verified migration may retire the local copy between resolve
            # and open. Retry only if it now resolves to a different location;
            # corruption is never hidden by falling back to another copy.
            if isinstance(exc, RawArchiveError) and not isinstance(
                exc.__cause__, FileNotFoundError
            ):
                raise
            relocated = self.payload_file(relative)
            if relocated == path:
                raise
            return _verify_stored_payload(
                relocated,
                digest=digest or None,
                compression=compression,
                payload_bytes=expected_payload_bytes,
                compressed_bytes=expected_compressed_bytes,
            )

    def replay(
        self,
        record: RawRecord | Mapping[str, Any] | str | Path,
        parser: Callable[[bytes], Any],
    ) -> Any:
        """Run a parser against archived bytes without network access."""
        if not callable(parser):
            raise TypeError("parser must be callable")
        return parser(self.read(record))
