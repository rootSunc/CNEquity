"""One date window of an EastMoney F10 report, read whole on the core source protocol.

``share_structure``, ``shareholder_counts`` and ``top_holders`` sweep F10
reports market-wide by date window. A window is one query sorted by
``SECUCODE`` and re-anchored on it past the 100-page cap
(``sources.eastmoney_dc.walk_anchored``); its answers go into the step's run
capture. A page that gets no usable answer (after the walk's own resumes
from a timeout) ends the window: without *progress* that raises
``EastMoneyDatacenterError`` (or the ``RouteDown`` / ``SourceCoolingDown``
that ended it); with it, the rows of the pages before are returned and the
failure is recorded on *progress*, so the step publishes them while the window
stays owed.
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from datetime import date

from cnequity.orchestrator.outcomes import SourcePayloadError
from cnequity.sources import eastmoney_dc
from equitylake_core.http_policy import SourceCoolingDown
from equitylake_core.source import Fetcher, FetchError, ReplayFetcher

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ShareholderCapture:
    dataset: str
    run_id: str
    source: str
    request_scope: str
    nonce: str


@dataclass
class ShareholderProgress:
    """Report a failed dynamic sweep separately from its valid observed rows."""

    failed_report: str | None = None
    failure: str | None = None
    valid_pages: int = 0
    #: The failure was the shared cooldown: the sweep stops rather than ask on.
    cooling: bool = False


CHANGE_DATE = "change_date"
NOTICE_DATE = "notice_date"

SCOPE_TOTAL = "total"
SCOPE_FLOAT = "float"

# One period of 前十大流通股东 is ~55k rows = ~110 pages, and pageNumber is
# capped at 100; the datacenter reports the cap as 服务器繁忙, so it looks
# exactly like throttling that patience would clear. It is not; waiting does
# nothing. Sorting by SECUCODE and re-anchoring on it is what gets past page 100.

# Do not replace the date windows with guessed SECUCODE prefix ranges. A
# bounded live page-1 check on 2026-09-27 answered success with 000001.SZ for
# a requested SECUCODE >= '5' range; another full-code bound returned 9501.
# Keyset continuation uses a full observed key, but that does not establish
# that arbitrary prefix ranges are a valid partition contract for this report.


def _num(value: object) -> float | None:
    if value is None or value == "":
        return None
    try:
        parsed = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _holder_rank(value: object) -> int | None:
    """Parse a ranked-holder key without letting one malformed row abort F10."""
    parsed = _num(value)
    if parsed is None or not parsed.is_integer():
        return None
    rank = int(parsed)
    if not 0 < rank <= 2**63 - 1:
        return None
    return rank


def _em_date(value: object) -> date | None:
    text = str(value or "").strip()
    if len(text) < 10:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _is_org(value: object) -> bool | None:
    """IS_HOLDORG is "1"/"0" as a string; anything else is unknown, not False."""
    text = str(value or "").strip()
    if text == "1":
        return True
    if text == "0":
        return False
    return None


def _range_filter(column: str, start: date, end: date) -> str:
    """Inclusive at both ends.

    Date literals MUST be single-quoted. Unquoted the datacenter answers 9501
    (``参数预处理错误``) — it does not return fewer rows, it refuses the query,
    which at least fails loudly rather than looking like an empty window.
    """
    return f"({column}>='{start.isoformat()}')({column}<='{end.isoformat()}')"


def _rows_in_date_window(raw: list[dict], field: str, start: date, end: date) -> list[dict]:
    """The rows whose *field* is in the window. An answer with none of them is refused."""
    rows = [
        item
        for item in raw
        if (value := _em_date(item.get(field))) is not None and start <= value <= end
    ]
    label = start.isoformat() if start == end else f"{start.isoformat()}..{end.isoformat()}"
    if raw and not rows:
        raise SourcePayloadError(f"EastMoney answer contains no {field} row for {label}")
    if len(rows) < len(raw):
        logger.warning(
            "EastMoney: dropped %d row(s) whose %s is not in %s",
            len(raw) - len(rows),
            field,
            label,
        )
    return rows


_PAGE_LOG_EVERY = 20

#: A busy answer costs the pages before it; a little more patience than the
#: default three attempts is cheap on a sweep this long.
ATTEMPTS = 5
KEYSET_COLUMN = "SECUCODE"


def capture_archive(config, capture: ShareholderCapture | None):
    """The step's run capture of this window's answers (its scope and nonce), or none."""
    if capture is None:
        return None
    if config is None:
        raise ValueError("shareholder archive capture requires config")
    from cnequity.sources.archive import PayloadArchive
    from cnequity.storage.raw_archive import RawPayloadArchive

    kept = RawPayloadArchive(
        config.meta_root,
        enabled=True,
        datasets=[capture.dataset],
        compression=config.raw_archive_compression,
        max_payload_bytes=config.raw_archive_max_payload_bytes,
        capture_owner=config,
        capture_run_id=capture.run_id,
        capture_source=capture.source,
        capture_scope=capture.request_scope,
        capture_nonce=capture.nonce,
    )
    return PayloadArchive(
        kept,
        capture.dataset,
        source=capture.source,
        run_id=capture.run_id,
        request_scope=capture.request_scope,
    )


def read_window(
    report: str,
    columns: str,
    filter_expr: str,
    *,
    key: str,
    client,
    config=None,
    archive_context: ShareholderCapture | None = None,
    progress: ShareholderProgress | None = None,
    label: str | None = None,
    allow_count_overrun: bool = False,
    tiebreak: str | None = None,
    page_size: int | None = None,
) -> list[dict]:
    """Every row of *report* under *filter_expr* (raw datacenter rows); *label* logs progress.

    *allow_count_overrun* keeps a report that grew while it was paged
    (``eastmoney_dc.following``); *tiebreak* orders the rows that share a
    ``SECUCODE`` and *page_size* asks for larger pages from a report that
    honours them (both ``eastmoney_dc.walk_anchored``).
    """
    from cnequity.sources.eastmoney_client import rate_limit_if_unconfigured
    from cnequity.sources.eastmoney_errors import EastMoneyDatacenterError

    rate_limit_if_unconfigured(client, config)
    fetcher = Fetcher(
        {eastmoney_dc.SOURCE: eastmoney_dc.policy(client, attempts=ATTEMPTS)},
        archive=capture_archive(config, archive_context),
    )
    if label:
        logger.info("%s: requesting", label)

    def on_page(pages: int, rows: int) -> None:
        if label and (pages == 1 or pages % _PAGE_LOG_EVERY == 0):
            logger.info("%s: page %d, %d row(s)", label, pages, rows)

    raw, pages, failure = eastmoney_dc.walk_anchored(
        fetcher,
        report,
        columns,
        key=key,
        base_filter=filter_expr,
        keyset_column=KEYSET_COLUMN,
        tiebreak=tiebreak,
        page_size=page_size,
        on_page=on_page,
        allow_count_overrun=allow_count_overrun,
    )
    if label and failure is None and pages % _PAGE_LOG_EVERY not in (0, 1):
        logger.info("%s: %d page(s), %d row(s)", label, pages, len(raw))
    elif label and failure is None and not raw:
        logger.info("%s: no rows", label)
    if isinstance(failure, FetchError):
        eastmoney_dc.settle(client, [failure])
    if failure is None:
        if progress is not None:
            progress.valid_pages += pages
        return raw
    if progress is None or not raw:
        if not isinstance(failure, FetchError):
            # A dead route or the shared cooldown: the step's own handling.
            raise failure
        raise EastMoneyDatacenterError(
            f"EastMoney {report} failed for {key}: {failure}"
        ) from failure
    progress.failed_report = report
    progress.failure = str(failure)
    progress.cooling = isinstance(failure, SourceCoolingDown)
    progress.valid_pages += pages
    logger.warning(
        "EastMoney %s incomplete after %d valid page(s); keeping positive rows: %s",
        report,
        pages,
        failure,
    )
    return raw


def replay_window(
    answers,
    report: str,
    columns: str,
    filter_expr: str,
    *,
    key: str,
    tiebreak: str | None = None,
    page_size: int | None = None,
) -> list[dict]:
    """:func:`read_window` over saved answers (request key → bodies), offline.

    The same anchored walk, so a replay pages and re-anchors exactly as the
    live read did; a page it cannot answer raises.
    """
    raw, _, failure = eastmoney_dc.walk_anchored(
        ReplayFetcher(answers),
        report,
        columns,
        key=key,
        base_filter=filter_expr,
        keyset_column=KEYSET_COLUMN,
        tiebreak=tiebreak,
        page_size=page_size,
        trust_order=True,
    )
    if failure is not None:
        raise failure
    return raw
