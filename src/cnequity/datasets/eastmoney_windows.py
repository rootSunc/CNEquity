"""One date window of an EastMoney F10 report, read whole on the core source protocol.

``share_structure``, ``shareholder_counts`` and ``top_holders`` sweep F10
reports market-wide by date window. A window is one query sorted by
``SECUCODE`` and re-anchored on it past the 100-page cap
(``sources.eastmoney_dc.walk_anchored``); its answers go into the step's run
capture. A page that gets no usable answer ends the window: without
*progress* that raises ``EastMoneyDatacenterError`` (or the ``RouteDown`` /
``SourceCoolingDown`` that ended it); with it, the rows of the pages before are
returned and the failure is recorded on *progress*, so the step publishes them
while the window stays owed.
"""

from __future__ import annotations

import logging

from cnequity.adapters.eastmoney.shareholders import ShareholderCapture, ShareholderProgress
from cnequity.sources import eastmoney_dc
from equitylake_core.source import Fetcher, FetchError

logger = logging.getLogger(__name__)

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
) -> list[dict]:
    """Every row of *report* under *filter_expr* (raw datacenter rows)."""
    from cnequity.adapters.eastmoney.datacenter import EastMoneyDatacenterError
    from cnequity.adapters.eastmoney.em_auth import rate_limit_if_unconfigured

    rate_limit_if_unconfigured(client, config)
    fetcher = Fetcher(
        {eastmoney_dc.SOURCE: eastmoney_dc.policy(client, attempts=ATTEMPTS)},
        archive=capture_archive(config, archive_context),
    )
    raw, pages, failure = eastmoney_dc.walk_anchored(
        fetcher, report, columns, key=key, base_filter=filter_expr, keyset_column=KEYSET_COLUMN
    )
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
    progress.valid_pages += pages
    logger.warning(
        "EastMoney %s incomplete after %d valid page(s); keeping positive rows: %s",
        report,
        pages,
        failure,
    )
    return raw
