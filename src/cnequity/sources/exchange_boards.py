"""The SSE and SZSE whole-board readings on the core source protocol.

Four official board answers, each a whole board for one session:

- SSE ``yunhq`` equity and fund boards (JSON): a *snapshot* of the session the
  exchange is currently serving, carrying its own ``date`` and ``time``.
- SZSE 个股日行情 stock and fund reports (xlsx): any past session, by date.

``trading_status`` reads them first in a daily run and ``daily_bars`` a few
minutes later. Each answer is kept in the raw archive (``meta/raw/exchange_boards``,
whatever ``[raw_archive]`` says) and a kept answer no older than
``REUSE_SECONDS`` that still passes its session checks stands in for a new
request, so one run downloads each board once. That replaces the five-minute
JSON copies the old reader kept in ``meta/source_cache/exchange``. A board
that fails its checks (another session, mid-session, missing columns) raises
``ValueError`` and is not asked again; a request that gets no answer is retried
by the core fetcher, then raises ``FetchError``.

:func:`past_board` reads a past session's board back: the kept answer, or for
Shenzhen, whose reports take a date, a new request when none is kept.
"""

from __future__ import annotations

import io
import json
import logging
import time
import warnings
from collections.abc import Callable, Mapping
from contextlib import nullcontext
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from cnequity.sources.network import resending
from equitylake_core.source import Fetcher, Policy, Request, Response

logger = logging.getLogger(__name__)

#: The core policy name of exchange requests, and their pacing lane.
SOURCE = "exchange"
#: Where the answers are kept, shared by every dataset that reads a board.
ARCHIVE = "exchange_boards"
#: How long a kept board answers for a new request.
REUSE_SECONDS = 300
#: One request and two retries: one reset from SZSE on 2026-10-27 cost every
#: Shenzhen stock its status, and the same request succeeded five seconds later.
ATTEMPTS = 3
_TIMEOUT_SECONDS = 60.0
_sleep = time.sleep
_SHANGHAI = ZoneInfo("Asia/Shanghai")

_SSE_HEADERS = {"Referer": "https://www.sse.com.cn/"}
_SZSE_HEADERS = {"Referer": "https://www.szse.cn/"}
_SZSE_FUND_HEADERS = {"Referer": "https://fund.szse.cn/marketdata/trade/index.html"}
# The field order of each row follows `select`; the quote and status parsers
# read rows by position from this tuple.
SSE_SELECT = ("code", "name", "open", "high", "low", "last", "volume", "amount", "prev_close")
_SSE_BOARD_URL = (
    "http://yunhq.sse.com.cn:32041/v1/sh1/list/exchange/{board}"
    f"?select={','.join(SSE_SELECT)}&begin=0&end=6000"
)
SSE_URL = _SSE_BOARD_URL.format(board="equity")
# ETFs and LOFs sit on their own board; the equity board carries none of them.
SSE_FUND_URL = _SSE_BOARD_URL.format(board="fund")
_SZSE_URL = (
    "https://www.szse.cn/api/report/ShowReport?SHOWTYPE=xlsx"
    "&CATALOGID={catalog}&TABKEY=tab1"
    "&txtBeginDate={day}&txtEndDate={day}&random=0.1"
)
_SZSE_STOCK_CATALOG = "1815_stock_snapshot"
_SZSE_FUND_CATALOG = "1815_stock_lf_snapshot"

_SZSE_STOCK_COLUMNS = frozenset(
    {
        "交易日期",
        "证券代码",
        "证券简称",
        "开盘",
        "最高",
        "最低",
        "今收",
        "成交量(万股)",
        "成交金额(万元)",
    }
)
# The fund report has no open/high/low: it can show a fund traded, not that it halted.
_SZSE_FUND_COLUMNS = frozenset({"交易日期", "证券代码", "证券简称", "前收", "今收", "成交金额(元)"})


def _headers_for(url: str) -> Mapping[str, str]:
    if "sse.com.cn" in url:
        return _SSE_HEADERS
    if _SZSE_FUND_CATALOG in url:
        return _SZSE_FUND_HEADERS
    return _SZSE_HEADERS


def policy(config, client_factory: Callable[[], object]) -> Policy:
    """Exchange requests under *config*'s shared lease, sent by *client_factory*'s client."""
    from equitylake_core.http_policy import record_http_response
    from equitylake_core.rate_limit import source_request

    def transport(url: str, headers: Mapping[str, str], timeout: float) -> Response:
        with source_request(config, SOURCE):
            try:
                reply = client_factory().get(
                    url,
                    headers=dict(_headers_for(url)),
                    impersonate="chrome",
                    timeout=_TIMEOUT_SECONDS,
                )
            except Exception as exc:  # noqa: BLE001 — no answer: the fetcher asks again
                raise OSError(f"{type(exc).__name__}: {exc}") from exc
            record_http_response(config, SOURCE, reply)
        return Response(int(getattr(reply, "status_code", 200)), bytes(reply.content or b""))

    return Policy(
        SOURCE, attempts=ATTEMPTS, timeout=_TIMEOUT_SECONDS, transport=resending(transport)
    )


def archive_for(config, source: str = SOURCE):
    """The kept board answers of *source*, or ``None`` without a lake (tests, a bare probe)."""
    if config is None or not hasattr(config, "meta_root"):
        return None
    from cnequity.sources.archive import PayloadArchive
    from cnequity.storage.raw_archive import RawPayloadArchive

    kept = RawPayloadArchive(
        config.meta_root,
        enabled=True,
        datasets=[ARCHIVE],
        compression=getattr(config, "raw_archive_compression", "gzip"),
        max_payload_bytes=getattr(config, "raw_archive_max_payload_bytes", None),
    )
    return PayloadArchive(kept, ARCHIVE, source=source)


def board(config, client_factory, request: Request, read: Callable[[bytes], object], label: str):
    """*request*'s board as *read* makes it: a fresh kept answer that reads, else a new one.

    *read* raises ``ValueError`` for an answer that is not this session's
    board; a kept one like that is passed over, a new one raises.
    """
    from equitylake_core.http_policy import record_cache_reuse
    from equitylake_core.lock import LockLevel, exclusive_lock

    archive = archive_for(config)
    lock = (
        exclusive_lock(
            config.meta_root / "locks" / ARCHIVE / f"{request.key}.lock", level=LockLevel.DATA
        )
        if archive is not None
        else nullcontext()
    )
    with lock:
        kept = archive.fresh(SOURCE, request.key, REUSE_SECONDS) if archive is not None else None
        if kept is not None:
            try:
                answer = read(kept)
            except ValueError:
                pass
            else:
                record_cache_reuse(config, SOURCE, f"{label}_board")
                return answer
        fetcher = Fetcher(
            {SOURCE: policy(config, client_factory)},
            archive=archive,
            sleep=lambda seconds: _sleep(seconds),
        )
        return read(fetcher.fetch(request))


def _sse_request(url: str, cache_key: str, trade_date: date) -> Request:
    return Request(SOURCE, f"{cache_key}-{trade_date.isoformat()}", url)


def _read_sse(trade_date: date) -> Callable[[bytes], dict]:
    def read(body: bytes) -> dict:
        try:
            payload = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise ValueError(f"SSE snapshot is not JSON: {exc}") from exc
        if not isinstance(payload, dict):
            raise ValueError("SSE snapshot is not an object")
        raw_date = str(payload.get("date") or "")
        try:
            observed = date(int(raw_date[:4]), int(raw_date[4:6]), int(raw_date[6:8]))
        except (TypeError, ValueError) as exc:
            raise ValueError(f"SSE snapshot carried an unreadable date {raw_date!r}") from exc
        if observed != trade_date:
            raise ValueError(f"SSE snapshot serves {observed}, not {trade_date}")
        if not isinstance(payload.get("time"), int) or payload["time"] < 150000:
            raise ValueError(f"SSE snapshot is mid-session (time={payload.get('time')})")
        if not isinstance(payload.get("list"), list) or not payload["list"]:
            raise ValueError("SSE snapshot has no board rows")
        return payload

    return read


def sse_snapshot(
    trade_date: date, *, config, client_factory, url: str = SSE_URL, cache_key: str = "sse"
) -> dict:
    """The SSE board for *trade_date*, once its session has closed; ``ValueError`` otherwise."""
    request = _sse_request(url, cache_key, trade_date)
    return board(config, client_factory, request, _read_sse(trade_date), cache_key)


def sse_fund_snapshot(trade_date: date, *, config, client_factory) -> dict:
    """The Shanghai ETF/LOF board, under the same session checks as the equity one."""
    return sse_snapshot(
        trade_date,
        config=config,
        client_factory=client_factory,
        url=SSE_FUND_URL,
        cache_key="sse_fund",
    )


def _read_szse(trade_date: date, required: frozenset[str]):
    def read(body: bytes):
        import pandas as pd

        if not body:
            raise ValueError(f"SZSE published no report for {trade_date}")
        try:
            with warnings.catch_warnings():
                warnings.filterwarnings("ignore", message="Workbook contains no default style")
                frame = pd.read_excel(io.BytesIO(body), dtype=str)
        except Exception as exc:  # noqa: BLE001 — not a workbook is not this session's report
            raise ValueError(f"SZSE report is not a workbook: {exc}") from exc
        missing = required - set(frame.columns)
        if missing:
            raise ValueError(f"SZSE report is missing {sorted(missing)}")
        dates = pd.to_datetime(frame["交易日期"], errors="coerce").dt.date
        if frame.empty or dates.isna().any() or not dates.eq(trade_date).all():
            raise ValueError(f"SZSE report contains rows outside {trade_date}")
        return pd.DataFrame(frame.where(pd.notna(frame), None).to_dict("records"))

    return read


def _szse_request(catalog: str, cache_key: str, trade_date: date) -> Request:
    return Request(
        SOURCE,
        f"{cache_key}-{trade_date.isoformat()}",
        _SZSE_URL.format(catalog=catalog, day=trade_date.isoformat()),
    )


def _szse(trade_date: date, *, config, client_factory, catalog, required, cache_key):
    request = _szse_request(catalog, cache_key, trade_date)
    return board(config, client_factory, request, _read_szse(trade_date, required), cache_key)


def szse_report(trade_date: date, *, config, client_factory):
    """The SZSE stock report for *trade_date*, as a pandas frame of strings."""
    return _szse(
        trade_date,
        config=config,
        client_factory=client_factory,
        catalog=_SZSE_STOCK_CATALOG,
        required=_SZSE_STOCK_COLUMNS,
        cache_key="szse",
    )


def szse_fund_report(trade_date: date, *, config, client_factory):
    """The SZSE ETF/LOF report for *trade_date*, as a pandas frame of strings."""
    return _szse(
        trade_date,
        config=config,
        client_factory=client_factory,
        catalog=_SZSE_FUND_CATALOG,
        required=_SZSE_FUND_COLUMNS,
        cache_key="szse_fund",
    )


#: The boards of each exchange that :func:`past_board` reads.
PAST_BOARDS = {"SH": ("sse", "sse_fund"), "SZ": ("szse", "szse_fund")}


def past_board(name: str, trade_date: date, *, config, client_factory, ask: bool = True):
    """Board *name* (see ``PAST_BOARDS``) of a past session, or ``None`` if there is none.

    The kept answer is read, whatever its age. Shanghai serves the current
    session only, so a board nobody kept is gone; Shenzhen is asked for it
    unless *ask* is false, with :func:`szse_report`'s errors.
    """
    shanghai = name in PAST_BOARDS["SH"]
    read: Callable[[bytes], object]
    if shanghai:
        read = _read_sse(trade_date)
    else:
        read = _read_szse(trade_date, _SZSE_STOCK_COLUMNS if name == "szse" else _SZSE_FUND_COLUMNS)
    archive = archive_for(config)
    if archive is not None:
        # A Shanghai answer kept under this session's key can hold a later one:
        # it is whatever the exchange served when asked. Before the next
        # session opens it is still this one.
        close = datetime(trade_date.year, trade_date.month, trade_date.day, 15, tzinfo=_SHANGHAI)
        body = archive.kept(
            f"{name}-{trade_date.isoformat()}",
            since=close,
            until=close + timedelta(hours=18) if shanghai else None,
        )
        if body is not None:
            try:
                return read(body)
            except ValueError as exc:
                logger.warning("kept %s board for %s does not read: %s", name, trade_date, exc)
    if shanghai or not ask:
        return None
    report = szse_report if name == "szse" else szse_fund_report
    return report(trade_date, config=config, client_factory=client_factory)
