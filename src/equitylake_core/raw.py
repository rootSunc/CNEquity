"""The raw archive: every response a source returned, kept as it arrived.

A parser is a pure function of a response body, so keeping the bodies makes
every parse repeatable: a parser fix is replayed over what was fetched,
offline, instead of asking the source again (which may no longer say the same).

Layout: ``raw/<source>/<UTC day fetched>/<sha256>.gz`` holds one body, and
``index.jsonl`` beside it one line per response: what was asked (the request's
key, its URL and parameters, never its headers, which carry credentials), the
status, the size and the digest that names the body file. A parameter or URL
query value whose name says it is a credential (``apiKey``, ``access_token``,
``client_secret``) is kept as ``<redacted>``, and a URL's user and password are
dropped; a cursor such as ``page_token`` is kept, since a replay needs it.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import uuid
from collections.abc import Iterator, Mapping
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from equitylake_core.lock import file_lock

INDEX = "index.jsonl"
REDACTED = "<redacted>"

# Matched against a name with case and separators removed: the whole name, or
# its ending, so ``page_token`` (a cursor) is not caught by ``token``.
_CREDENTIAL_NAMES = frozenset({"key", "token", "sig", "auth"})
_CREDENTIAL_ENDINGS = (
    "apikey",
    "accesskey",
    "secretkey",
    "privatekey",
    "accesstoken",
    "authtoken",
    "refreshtoken",
    "idtoken",
    "sessiontoken",
    "secret",
    "password",
    "passwd",
    "signature",
    "credential",
    "credentials",
    "authorization",
    "cookie",
)
_SEPARATORS = re.compile(r"[^a-z0-9]")


def is_credential_name(name: str) -> bool:
    """Whether a parameter called *name* carries a credential."""
    flat = _SEPARATORS.sub("", str(name).lower())
    return flat in _CREDENTIAL_NAMES or flat.endswith(_CREDENTIAL_ENDINGS)


def _safe_params(params: Mapping[str, str]) -> dict[str, str]:
    return {key: REDACTED if is_credential_name(key) else value for key, value in params.items()}


def _safe_url(url: str) -> str:
    """*url* without user and password, and with credential query values masked.

    A URL with neither is kept exactly as given, encoding included.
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


class RawArchive:
    def __init__(self, root: str | Path):
        self.root = Path(root)

    def put(
        self,
        source: str,
        key: str,
        url: str,
        params: Mapping[str, str],
        status: int,
        body: bytes,
        *,
        fetched_at: datetime | None = None,
    ) -> Path:
        """Keep *body*; returns the file that holds it."""
        at = fetched_at or datetime.now(timezone.utc)
        directory = self.root / source / f"{at:%Y-%m-%d}"
        directory.mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256(body).hexdigest()
        target = directory / f"{digest}.gz"
        if not target.exists():
            partial = directory / f".{digest}.{os.getpid()}.{uuid.uuid4().hex[:8]}.part"
            try:
                with gzip.open(partial, "wb", compresslevel=6) as handle:
                    handle.write(body)
                partial.replace(target)
            except BaseException:
                partial.unlink(missing_ok=True)
                raise
        entry = {
            "key": key,
            "url": _safe_url(url),
            "params": _safe_params(params),
            "status": status,
            "bytes": len(body),
            "sha256": digest,
            "fetched_at": at.isoformat(timespec="seconds"),
        }
        with file_lock(directory / f"{INDEX}.lock"):
            with open(directory / INDEX, "a", encoding="utf-8") as handle:
                handle.write(json.dumps(entry, sort_keys=True) + "\n")
        return target

    def entries(self, source: str) -> Iterator[dict]:
        """Every response kept for *source*, oldest day first, in the order fetched."""
        home = self.root / source
        if not home.is_dir():
            return
        for directory in sorted(path for path in home.iterdir() if path.is_dir()):
            index = directory / INDEX
            if not index.is_file():
                continue
            for line in index.read_text(encoding="utf-8").splitlines():
                if line.strip():
                    yield {**json.loads(line), "day": directory.name}

    def body(self, source: str, entry: Mapping[str, object]) -> bytes:
        """The body an index *entry* refers to."""
        path = self.root / source / str(entry["day"]) / f"{entry['sha256']}.gz"
        with gzip.open(path, "rb") as handle:
            return handle.read()

    def fresh(
        self, source: str, key: str, max_age: float, *, now: datetime | None = None
    ) -> bytes | None:
        """The newest successful answer to *key* fetched within *max_age* seconds, if kept.

        Only the days that window reaches are read.
        """
        at = now or datetime.now(timezone.utc)
        since = at - timedelta(seconds=max_age)
        home = self.root / source
        if not home.is_dir():
            return None
        found = None
        for directory in sorted(path for path in home.iterdir() if path.is_dir()):
            if directory.name < f"{since:%Y-%m-%d}":
                continue
            index = directory / INDEX
            if not index.is_file():
                continue
            for line in index.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                entry = {**json.loads(line), "day": directory.name}
                if (
                    entry["key"] == key
                    and entry["status"] == 200
                    and since <= datetime.fromisoformat(entry["fetched_at"]) <= at
                ):
                    found = entry
        return None if found is None else self.body(source, found)

    def latest(self, source: str, key: str) -> bytes | None:
        """The body of the most recent successful response for request *key*, if kept."""
        found = None
        for entry in self.entries(source):
            if entry["key"] == key and entry["status"] == 200:
                found = entry
        return None if found is None else self.body(source, found)
