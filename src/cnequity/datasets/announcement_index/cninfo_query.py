"""CNINFO ``hisAnnouncement/query``: the wire helpers its readers share.

``announcement_index`` (``cnequity.datasets.announcement_index.source``) reads
the endpoint on the core source protocol; the payment-date, reorganisation
and financial-original repairs still post to it through :func:`post_with_retry`.
Both parse its pages with the helpers here.
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from collections.abc import Callable
from datetime import date, datetime, timezone
from typing import Any

import httpx

from cnequity.domain.market_time import SHANGHAI_TZ
from cnequity.domain.symbols import format_symbol, infer_exchange_from_code, is_all_a_symbol
from cnequity.storage.raw_archive import RawArchiveError
from equitylake_core.http_policy import SourceCoolingDown, record_http_response
from equitylake_core.rate_limit import source_request

# Epoch-millisecond bounds used to recognize a Unix ms timestamp regardless of
# which of the three candidate keys carried it: 2000-01-01 / 2100-01-01 in
# epoch ms. Both bounds sit orders of magnitude away from an 8-digit YYYYMMDD
# value, so there is no ambiguity between the two shapes.
_EPOCH_MS_MIN = 946_684_800_000

_EPOCH_MS_MAX = 4_102_444_800_000

logger = logging.getLogger(__name__)

_CNINFO_URL = "https://www.cninfo.com.cn/new/hisAnnouncement/query"

_PAGE_SIZE = 30

# A single unretried request killing a multi-year backfill walk over a
# transient 504 is how a 30-minute cninfo hiccup turns into hours of redone
# work — see `walk_day_backfill`, which restarts a whole step on any raise
# from its per-day fetch. Retrying here, close to the actual HTTP call, keeps
# the caller's "fail loud on a page" contract for a genuinely broken source
# while surviving the blip. Measured hitting this in production: a 504 on
# `regulatory_events` page 8 of a ~16-year sweep.
# 504 Gateway Time-out is common on deep sse pages of busy disclosure days;
# three tries with a short backoff still lost a 16h announcement walk at
# page 270. Be more patient here — a few extra minutes beats redoing months.
_POST_RETRIES = 6

_POST_BACKOFF_SECONDS = 5.0


def post_with_retry(
    client: httpx.Client,
    url: str,
    *,
    data: dict,
    metrics: dict[str, Any] | None = None,
    config=None,
    on_response: Callable[[Any, object | None, int], None] | None = None,
) -> dict:
    """POST with bounded retries while optionally observing response bytes.

    ``httpx.Response.json()`` is intentionally not the archive boundary: the
    observer receives the response object before it is reduced to a Python
    dict, so adapters can retain the exact response body.  Lightweight test
    doubles that only expose ``json()`` remain supported when no archive is
    requested; an archive-enabled call fails closed rather than persisting a
    deterministic-but-synthetic JSON fallback.
    """
    last_exc: Exception | None = None
    for attempt in range(_POST_RETRIES):
        if metrics is not None:
            metrics["requests"] = int(metrics.get("requests", 0)) + 1
            if attempt:
                # Every attempt after the first is a retry, including the
                # successful attempt after a transient failure.
                metrics["retries"] = int(metrics.get("retries", 0)) + 1
        try:
            # Acquire for each retry attempt, not once for the whole page.
            # This keeps a slow/failed request inside the same global CNINFO
            # cap as concurrent DAG waves and releases the lease before the
            # backoff sleep.
            with source_request(config, "cninfo", metrics=metrics):
                resp = client.post(url, data=data)
                record_http_response(config, "cninfo", resp, expected_json=True)
                try:
                    resp.raise_for_status()
                except Exception:
                    # Error responses are useful audit evidence too.  The
                    # observer marks them as unparsed and the retry loop still
                    # handles the transport/status failure below.
                    if on_response is not None:
                        on_response(resp, None, attempt)
                    raise
                try:
                    parsed = resp.json()
                except Exception:
                    # Preserve malformed/non-JSON wire bytes before surfacing
                    # the parser failure.  A later retry may provide a valid
                    # body for the same page.
                    if on_response is not None:
                        on_response(resp, None, attempt)
                    raise
                if on_response is not None:
                    on_response(resp, parsed, attempt)
                return parsed
        except (RawArchiveError, SourceCoolingDown):
            # An archive policy/integrity failure is fail-closed.  Retrying the
            # source request cannot repair missing or tampered evidence and
            # would make it possible to continue without a required archive.
            raise
        except Exception as exc:  # noqa: BLE001 — retried uniformly, re-raised below
            last_exc = exc
            status = getattr(getattr(exc, "response", None), "status_code", None)
            if status is not None and status not in {408, 500, 502, 503, 504}:
                # Refusals already recorded a shared cooldown; a missing or
                # invalid resource also cannot be fixed by replaying it.
                raise
            if attempt + 1 < _POST_RETRIES:
                time.sleep(_POST_BACKOFF_SECONDS * (attempt + 1))
    raise last_exc  # type: ignore[misc]


def _symbol_from_cninfo(code: str, org_id: str | None = None) -> str | None:
    code = str(code).strip().zfill(6)
    if len(code) != 6 or not code.isdigit():
        return None
    exch = infer_exchange_from_code(code)
    if not is_all_a_symbol(code, exch):
        return None
    return format_symbol(code, exch)


def _announcement_id(item: dict) -> str | None:
    """Stable CNINFO identity, or None for a row that cannot be keyed."""
    value = item.get("announcementId") or item.get("adjunctUrl")
    text = str(value or "").strip()
    return text or None


def _source_date(item: dict) -> date | None:
    """Extract CNINFO's announcement date when the response carries one."""
    raw = next(
        (
            item[key]
            for key in ("announcementTime", "announcementDate", "announceDate")
            if key in item
        ),
        None,
    )
    if raw is None or str(raw).strip() == "":
        return None
    numeric: int | None = None
    if isinstance(raw, int) and not isinstance(raw, bool):
        numeric = raw
    elif isinstance(raw, str) and raw.strip().isdigit():
        numeric = int(raw.strip())
    if numeric is not None and _EPOCH_MS_MIN <= numeric <= _EPOCH_MS_MAX:
        return datetime.fromtimestamp(numeric / 1000, tz=SHANGHAI_TZ).date()
    text = str(raw).strip().replace("/", "-")
    try:
        return date.fromisoformat(text[:10])
    except ValueError as exc:
        raise ValueError(f"invalid announcement date {raw!r}") from exc


def _source_timestamp(item: dict) -> datetime | None:
    """Return a source-supplied timestamp when CNINFO carries one.

    The live endpoint normally encodes ``announcementTime`` as epoch
    milliseconds. Date-only legacy fixtures have no honest intraday timestamp
    and therefore remain null instead of being promoted to midnight.
    """
    raw = next(
        (
            item[key]
            for key in ("announcementTime", "announcementDate", "announceDate")
            if key in item
        ),
        None,
    )
    if raw is None or str(raw).strip() == "":
        return None
    numeric: int | None = None
    if isinstance(raw, int) and not isinstance(raw, bool):
        numeric = raw
    elif isinstance(raw, str) and raw.strip().isdigit():
        numeric = int(raw.strip())
    if numeric is not None and _EPOCH_MS_MIN <= numeric <= _EPOCH_MS_MAX:
        return datetime.fromtimestamp(numeric / 1000, tz=timezone.utc)
    text = str(raw).strip().replace("/", "-")
    if "T" not in text and " " not in text:
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=SHANGHAI_TZ)
    return parsed.astimezone(timezone.utc)


def _validate_source_date(item: dict, trade_date: date, *, column: str) -> None:
    """Reject a CNINFO row whose own date disagrees with the requested day.

    ``seDate`` is supposed to be an exact server-side filter, but the endpoint
    has returned rows outside that filter in the past. The old adapter stamped
    every row with ``trade_date`` without inspecting ``announcementTime``, so a
    cross-day response could be written into the wrong partition and still pass
    the generic by-date validation. Fixtures and older payloads may omit the
    field; absence is tolerated, but a present malformed or different date is a
    source-contract failure.
    """
    raw = next(
        (
            item[key]
            for key in ("announcementTime", "announcementDate", "announceDate")
            if key in item
        ),
        None,
    )
    if raw is None or str(raw).strip() == "":
        return
    try:
        source_date = _source_date(item)
    except ValueError as exc:
        raise RuntimeError(f"CNINFO {column} row has invalid announcement date {raw!r}") from exc
    if source_date is None:
        return
    if source_date != trade_date:
        raise RuntimeError(
            f"CNINFO {column} row date {source_date.isoformat()} does not match "
            f"requested {trade_date.isoformat()}"
        )


def _announcement_batch(data: object, *, column: str, page: int) -> list[dict]:
    """Validate a CNINFO page while isolating malformed rows."""
    if not isinstance(data, dict):
        raise RuntimeError(f"CNINFO response for {column} page {page} is not an object")
    raw_batch = data.get("announcements")
    if raw_batch is None:
        return []
    if not isinstance(raw_batch, list):
        raise RuntimeError(f"CNINFO announcements for {column} page {page} is not a list")
    batch: list[dict] = []
    for index, item in enumerate(raw_batch):
        if not isinstance(item, dict):
            logger.warning(
                "CNINFO announcements: skipping non-object row %s on %s page %s",
                index,
                column,
                page,
            )
            continue
        batch.append(item)
    return batch


def _pagination_total_pages(data: dict, *, column: str, page: int) -> int | None:
    """Normalize the optional CNINFO page count without trusting bad metadata."""
    raw_total = data.get("totalpages")
    if raw_total is None:
        return None
    if isinstance(raw_total, bool):
        raise RuntimeError(
            f"CNINFO totalpages for {column} page {page} is not a non-negative integer"
        )
    if isinstance(raw_total, int):
        total_pages = raw_total
    elif isinstance(raw_total, str) and raw_total.strip().isdigit():
        total_pages = int(raw_total.strip())
    else:
        raise RuntimeError(
            f"CNINFO totalpages for {column} page {page} is not a non-negative integer"
        )
    if total_pages < 0:
        raise RuntimeError(
            f"CNINFO totalpages for {column} page {page} is not a non-negative integer"
        )
    return total_pages


def _pagination_has_more(data: dict, *, column: str, page: int) -> bool:
    """Normalize CNINFO's optional continuation flag."""
    raw_has_more = data.get("hasMore")
    if raw_has_more is None:
        return False
    if isinstance(raw_has_more, bool):
        return raw_has_more
    if isinstance(raw_has_more, str):
        normalized = raw_has_more.strip().lower()
        if normalized in {"true", "1", "yes"}:
            return True
        if normalized in {"false", "0", "no", ""}:
            return False
    raise RuntimeError(f"CNINFO hasMore for {column} page {page} is not a boolean value")


def _pagination_page_signature(batch: list[dict]) -> str:
    """Stable identity for a page, used to detect a non-advancing source."""
    encoded = json.dumps(batch, sort_keys=True, default=str, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def _pagination_total_records(data: dict, *, column: str, page: int) -> int | None:
    """Read optional record totals used to reconcile unique primary keys."""
    values: dict[str, int] = {}
    for key in (
        "total",
        "totalCount",
        "totalcount",
        "totalRecords",
        "totalrecords",
        "totalRecordNum",
        "totalrecordnum",
        "recordCount",
        "recordcount",
        "count",
    ):
        if key not in data or data[key] is None or str(data[key]).strip() == "":
            continue
        raw = data[key]
        if isinstance(raw, bool):
            raise RuntimeError(
                f"CNINFO {key} for {column} page {page} is not a non-negative integer"
            )
        if isinstance(raw, int):
            total = raw
        elif isinstance(raw, str) and raw.strip().isdigit():
            total = int(raw.strip())
        else:
            raise RuntimeError(
                f"CNINFO {key} for {column} page {page} is not a non-negative integer"
            )
        if total < 0:
            raise RuntimeError(
                f"CNINFO {key} for {column} page {page} is not a non-negative integer"
            )
        values[key] = total
    if not values:
        return None
    if len(set(values.values())) != 1:
        rendered = ", ".join(f"{key}={value}" for key, value in values.items())
        raise RuntimeError(f"CNINFO record totals disagree for {column} page {page}: {rendered}")
    # CNINFO's current wire contract names this field totalRecordNum.  The
    # aliases remain readable for old captures, but can no longer override a
    # conflicting authoritative value.
    for key in ("totalRecordNum", "totalrecordnum"):
        if key in values:
            return values[key]
    return next(iter(values.values()))


def _pagination_total_record_num(data: dict, *, column: str, page: int) -> int | None:
    """Return CNINFO's authoritative current-contract record count, if present."""
    for key in ("totalRecordNum", "totalrecordnum"):
        if key not in data or data[key] is None or str(data[key]).strip() == "":
            continue
        # The general parser performs type/range and cross-alias validation.
        return _pagination_total_records(data, column=column, page=page)
    return None
