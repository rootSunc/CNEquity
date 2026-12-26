"""前十大股东 and 前十大流通股东 from the EastMoney datacenter, on the core source protocol.

``top_holders`` is a ranked repeating group of ten per period, which no number
of long-format ``item_code`` rows expresses. It is swept **market-wide with a
filter**, never per symbol: one period of 前十大流通股东 is ~55k rows, so a
per-symbol sweep would be ~5,500 requests where one filtered sweep is ~110
pages, read past the datacenter's 100-page cap by re-anchoring on ``SECUCODE``
(``datasets/eastmoney_windows``).

PIT. A 半年报 shareholder list is dated 06-30 and disclosed in late August, so
keying it by period alone lets a July backtest read August's filing. The float
report carries ``NOTICE_DATE``; ``RPT_F10_EH_HOLDERS`` does not, so its
announce date is joined from ``RPT_F10_EH_FREEHOLDERS`` on (symbol, period) —
the two are halves of the same filing and share a disclosure date by
construction. Rows that find no match are dropped rather than dated with a
guess, and the count is logged.
"""

from __future__ import annotations

import logging
from datetime import date

import polars as pl

from cnequity.datasets.eastmoney_windows import (
    CHANGE_DATE,
    NOTICE_DATE,
    SCOPE_FLOAT,
    SCOPE_TOTAL,
    ShareholderCapture,
    ShareholderProgress,
    _holder_rank,
    _is_org,
    _range_filter,
    _rows_in_date_window,
    read_window,
)
from cnequity.domain.numeric import finite_float, leading_date
from cnequity.sources.eastmoney_common import symbol_from_secucode
from cnequity.sources.eastmoney_errors import EastMoneyDatacenterError
from equitylake_core.http_policy import SourceCoolingDown

logger = logging.getLogger(__name__)


# 前十大股东 (all shares). No NOTICE_DATE on this report — see module docstring.
_HOLDERS_REPORT = "RPT_F10_EH_HOLDERS"
_HOLDERS_COLUMNS = "SECUCODE,END_DATE,HOLDER_NAME,HOLD_NUM,HOLD_NUM_RATIO,HOLDER_RANK,IS_HOLDORG"

# 前十大流通股东 (float only). Carries NOTICE_DATE and a holder classification.
_FREEHOLDERS_REPORT = "RPT_F10_EH_FREEHOLDERS"
_FREEHOLDERS_COLUMNS = (
    "SECUCODE,END_DATE,HOLDER_NAME,HOLD_NUM,FREE_HOLDNUM_RATIO,HOLDER_RANK,"
    "IS_HOLDORG,HOLDER_TYPE,NOTICE_DATE"
)
DATASET = "top_holders"
#: Ten holders per security and period: sorted by ``SECUCODE`` alone, their
#: order is the server's, and a page boundary inside a security can repeat
#: one holder and drop another. ``RPT_F10_EH_FREEHOLDERS`` lost 108 of 54,644
#: rows that way for notices of 2025-10-20..31 (2026-11-28, live).
TIEBREAK = "END_DATE,HOLDER_RANK,HOLDER_NAME"


def _holder_rows(
    raw: list[dict],
    *,
    scope: str,
    pct_field: str,
    window_label: str,
) -> list[dict]:
    rows: list[dict] = []
    off_universe = 0
    unidentifiable = 0
    for item in raw:
        symbol = symbol_from_secucode(item.get("SECUCODE"))
        end = leading_date(item.get("END_DATE"))
        rank = _holder_rank(item.get("HOLDER_RANK"))
        name = str(item.get("HOLDER_NAME") or "").strip() or None
        if not symbol or end is None:
            # F10 covers B shares (200xxx.SZ / 900xxx.SH) and NEEQ (.NQ); the
            # lake's universe is A shares. Counted rather than silently skipped
            # so "fetched < the count the server declared" has an answer.
            off_universe += 1
            continue
        if rank is None or name is None:
            # Both are in the primary key — see PRIMARY_KEYS["top_holders"].
            unidentifiable += 1
            continue
        rows.append(
            {
                "symbol": symbol,
                "record_date": end,
                "holder_scope": scope,
                "holder_rank": rank,
                "holder_name": name,
                "holding_shares": finite_float(item.get("HOLD_NUM")),
                "holding_pct": finite_float(item.get(pct_field)),
                "is_institution": _is_org(item.get("IS_HOLDORG")),
                "holder_type": str(item.get("HOLDER_TYPE") or "") or None,
                "announce_date": leading_date(item.get("NOTICE_DATE")),
            }
        )
    logger.info(
        "top_holders %s %s: kept %d of %d raw row(s) "
        "(%d outside the A-share universe, %d without a rank or name)",
        scope,
        window_label,
        len(rows),
        len(raw),
        off_universe,
        unidentifiable,
    )
    return rows


def _combine_holders(free_rows: list[dict], total_rows: list[dict], label: str) -> pl.DataFrame:
    """One frame of both scopes; total rows borrow a disclosure date or drop."""
    frames: list[pl.DataFrame] = []
    if free_rows:
        frames.append(pl.DataFrame(free_rows))

    if total_rows:
        total_df = pl.DataFrame(total_rows)
        # Borrow the disclosure date: RPT_F10_EH_HOLDERS carries none, and the
        # two reports are halves of one filing.
        if free_rows:
            notices = (
                pl.DataFrame(free_rows)
                .select("symbol", "record_date", "announce_date")
                .drop_nulls("announce_date")
                .unique(subset=["symbol", "record_date"], keep="last")
                .rename({"announce_date": "_notice"})
            )
            total_df = total_df.join(notices, on=["symbol", "record_date"], how="left")
            total_df = total_df.with_columns(
                pl.col("announce_date").fill_null(pl.col("_notice"))
            ).drop("_notice")
        # A row with no disclosure date cannot be served point-in-time. Dropping
        # is the honest option: dating it with the period end would assert the
        # list was known on 06-30, which is the exact lookahead this is for.
        undated = total_df.filter(pl.col("announce_date").is_null()).height
        if undated:
            logger.info(
                "top_holders %s: dropping %d total-scope row(s) with no disclosure date "
                "(no matching float-holder filing to borrow one from)",
                label,
                undated,
            )
            total_df = total_df.drop_nulls("announce_date")
        if total_df.height:
            frames.append(total_df)

    if not frames:
        return pl.DataFrame()
    combined = pl.concat(frames, how="diagonal_relaxed")
    deduped = combined.unique(
        subset=[
            "symbol",
            "record_date",
            "holder_scope",
            "holder_rank",
            "holder_name",
            "announce_date",
        ],
        keep="last",
    )
    undated = deduped.filter(pl.col("announce_date").is_null()).height
    if undated:
        logger.info(
            "top_holders %s: dropping %d row(s) without a disclosure date",
            label,
            undated,
        )
        deduped = deduped.drop_nulls("announce_date")
    # What survives here is a genuine restatement under the same disclosure
    # date, not a rank tie — ties are two different holders and holder_name
    # keeps them apart. Logged because collapsing is a second reason the row
    # count lands under the server's declared `count`.
    if deduped.height != combined.height:
        logger.info(
            "top_holders %s: collapsed %d duplicate key(s)",
            label,
            combined.height - deduped.height,
        )
    return deduped.sort(["record_date", "symbol", "holder_scope", "holder_rank"])


def fetch_top_holders(
    start: date,
    end: date,
    *,
    by: str = CHANGE_DATE,
    client=None,
    config=None,
    archive_context: ShareholderCapture | None = None,
    progress: ShareholderProgress | None = None,
) -> pl.DataFrame:
    """前十大股东 + 前十大流通股东 over a record-date window, one frame.

    Mostly quarter-ends but not only — 2025 Q3 has 10,749 total-scope rows dated
    to something else (prospectuses, 权益变动), so this windows on END_DATE
    rather than naming periods.

    The window is always on END_DATE, never the announcement date: the total
    report carries no ``NOTICE_DATE`` at all, and windowing the two reports on
    different columns would leave total rows with no float row to borrow a
    disclosure date from. The float report is fetched first for that reason.

    *by* exists only to keep the three fetchers callable the same way; anything
    but ``change_date`` is refused rather than silently ignored.
    """
    if by != CHANGE_DATE:
        raise ValueError(
            f"fetch_top_holders cannot window on {by!r}: {_HOLDERS_REPORT} has no NOTICE_DATE, "
            "so the two reports would cover different rows and the disclosure-date borrow "
            "would have nothing to match against"
        )
    label = f"{start.isoformat()}..{end.isoformat()}"
    from cnequity.sources.eastmoney_client import EastMoneyClient

    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)
    try:
        free_raw = read_window(
            _FREEHOLDERS_REPORT,
            _FREEHOLDERS_COLUMNS,
            _range_filter("END_DATE", start, end),
            key=f"{DATASET}:float:end_date:{label}",
            client=client,
            config=config,
            tiebreak=TIEBREAK,
            archive_context=archive_context,
            progress=progress,
            label=f"top_holders float {label}",
        )
        total_raw = (
            read_window(
                _HOLDERS_REPORT,
                _HOLDERS_COLUMNS,
                _range_filter("END_DATE", start, end),
                key=f"{DATASET}:total:end_date:{label}",
                client=client,
                config=config,
                tiebreak=TIEBREAK,
                archive_context=archive_context,
                progress=progress,
                label=f"top_holders total {label}",
            )
            if progress is None or progress.failed_report is None
            else []
        )
        free_raw = _rows_in_date_window(free_raw, "END_DATE", start, end)
        total_raw = _rows_in_date_window(total_raw, "END_DATE", start, end) if total_raw else []
    finally:
        if owns:
            client.close()

    free_rows = _holder_rows(
        free_raw, scope=SCOPE_FLOAT, pct_field="FREE_HOLDNUM_RATIO", window_label=label
    )
    total_rows = _holder_rows(
        total_raw, scope=SCOPE_TOTAL, pct_field="HOLD_NUM_RATIO", window_label=label
    )
    return _combine_holders(free_rows, total_rows, label)


def fetch_noticed_top_holders(
    start: date,
    end: date,
    *,
    by: str = NOTICE_DATE,
    client=None,
    config=None,
    archive_context: ShareholderCapture | None = None,
    progress: ShareholderProgress | None = None,
) -> pl.DataFrame:
    """Float holders announced in ``[start, end]``, plus the total-scope rows of those filings.

    The daily path. The total report has no ``NOTICE_DATE``, so it cannot be
    windowed on the announcement; reading every record date in a 240-day tail
    re-fetches quarters that were published weeks ago. The float report does
    carry ``NOTICE_DATE``. Its rows name the record dates that actually had a
    new filing, and the total report is read once per such date. A total row
    with no float row in this notice window has nothing to borrow a disclosure
    date from and is dropped; rows already published for that record date stay
    in the lake, because compact merges by primary key.

    A failed notice sweep does not start any record-date read. A failed record
    date keeps the dates already read and is reported on *progress*, so the
    caller publishes the positive rows without treating the window as done.
    """
    if by != NOTICE_DATE:
        raise ValueError(
            f"fetch_noticed_top_holders windows on {NOTICE_DATE!r}, not {by!r}; "
            "record-date ranges belong to fetch_top_holders"
        )
    notice_label = f"{start.isoformat()}..{end.isoformat()}"
    from cnequity.sources.eastmoney_client import EastMoneyClient

    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)
    total_rows: list[dict] = []
    try:
        free_raw = read_window(
            _FREEHOLDERS_REPORT,
            _FREEHOLDERS_COLUMNS,
            _range_filter("NOTICE_DATE", start, end),
            key=f"{DATASET}:float:notice_date:{notice_label}",
            client=client,
            config=config,
            tiebreak=TIEBREAK,
            archive_context=archive_context,
            progress=progress,
            label=f"top_holders float notices {notice_label}",
        )
        if not free_raw:
            free_rows = []
            dates: list[date] = []
        else:
            free_raw = _rows_in_date_window(free_raw, "NOTICE_DATE", start, end)
            free_rows = _holder_rows(
                free_raw,
                scope=SCOPE_FLOAT,
                pct_field="FREE_HOLDNUM_RATIO",
                window_label=f"notices {notice_label}",
            )
            dates = sorted({row["record_date"] for row in free_rows})
        if progress is not None and progress.failed_report is not None:
            logger.warning(
                "top_holders: float notices %s incomplete; not reading record dates",
                notice_label,
            )
        elif not dates:
            logger.info("top_holders: no float notices %s", notice_label)
        else:
            shown = ", ".join(day.isoformat() for day in dates[:12])
            more = f" and {len(dates) - 12} more" if len(dates) > 12 else ""
            logger.info(
                "top_holders: %d float row(s) noticed %s on %d record date(s): %s%s",
                len(free_rows),
                notice_label,
                len(dates),
                shown,
                more,
            )
            for index, record_date in enumerate(dates, start=1):
                child = ShareholderProgress()
                date_label = record_date.isoformat()
                part: list[dict] = []
                try:
                    part = read_window(
                        _HOLDERS_REPORT,
                        _HOLDERS_COLUMNS,
                        _range_filter("END_DATE", record_date, record_date),
                        key=f"{DATASET}:total:end_date:{date_label}..{date_label}",
                        client=client,
                        config=config,
                        tiebreak=TIEBREAK,
                        archive_context=archive_context,
                        progress=child,
                        label=f"top_holders total {date_label} ({index}/{len(dates)})",
                    )
                except (EastMoneyDatacenterError, SourceCoolingDown) as exc:
                    child.failed_report = child.failed_report or _HOLDERS_REPORT
                    child.failure = child.failure or str(exc)
                    child.cooling = child.cooling or isinstance(exc, SourceCoolingDown)
                if child.failed_report is not None:
                    if progress is None:
                        raise EastMoneyDatacenterError(child.failure or "record date failed")
                    progress.failed_report = child.failed_report
                    progress.failure = child.failure
                    progress.cooling = child.cooling
                    logger.warning(
                        "top_holders: stopped at record date %s (%d/%d); "
                        "later record dates are read on the next run",
                        date_label,
                        index,
                        len(dates),
                    )
                if part:
                    part = _rows_in_date_window(part, "END_DATE", record_date, record_date)
                    total_rows.extend(
                        _holder_rows(
                            part,
                            scope=SCOPE_TOTAL,
                            pct_field="HOLD_NUM_RATIO",
                            window_label=date_label,
                        )
                    )
                if child.failed_report is not None:
                    break
    finally:
        if owns:
            client.close()
    return _combine_holders(free_rows, total_rows, f"notices {notice_label}")
