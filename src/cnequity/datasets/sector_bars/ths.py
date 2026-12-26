"""同花顺 (10jqka) sector board catalog and daily bars.

Why this source rather than EastMoney's ``push2his``: that host refuses any
egress outside mainland China at the WAF layer — TLS completes, non-API paths
answer normally, and only ``/api/...`` is dropped. Chrome TLS impersonation,
browser cookies, CDN-edge pinning and mainland *cloud* proxies were all measured
and all refused, so board history is simply not reachable from here.

``d.10jqka.com.cn`` serves the same shape of data unauthenticated from any
egress, with far deeper history (行业 back to 2007-08, 概念 to 2014) on a single
consistent index base. That last property is the important one: the previous lake
spliced TDX-based history against EastMoney-based daily rows under one
``sector_code``, which produced a fake +79% median jump on the splice date.

The payload is JSONP-flavoured::

    quotebridge_v6_line_bk_881121_01_2025({"data": "20250102,o,h,l,c,vol,amt,...;...", ...})

Board codes are ``881xxx`` for 行业 and ``885xxx`` for 概念. The concept catalog
page exposes most of the ``885xxx`` codes inline (a ``gnSection`` JSON blob); the
rest need one detail-page hit each, which is why the catalog is cached on disk —
it changes rarely and should not cost ~150 requests on every run.
"""

from __future__ import annotations

import json
import logging
import re
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from cnequity.domain.market_time import (
    A_SHARE_FINAL_AT,
    SHANGHAI_TZ,
    last_closed_session,
    shanghai_now,
    shanghai_today,
)
from cnequity.domain.numeric import finite_int64
from cnequity.sources import ths as transport
from cnequity.sources.ths import ThsError, ThsNotFoundError
from cnequity.sources.ths_year_cache import cached_year_rows
from equitylake_core.files import write_json_atomic

if TYPE_CHECKING:
    from collections.abc import Callable

    from cnequity.config import Config

logger = logging.getLogger(__name__)


_finite_float = transport.finite_float


_KLINE_URL = "https://d.10jqka.com.cn/v6/line/bk_{code}/01/{part}.js"
_INDUSTRY_URL = "https://q.10jqka.com.cn/thshy/"
_CONCEPT_URL = "https://q.10jqka.com.cn/gn/"
_CONCEPT_DETAIL_URL = "https://q.10jqka.com.cn/gn/detail/code/{code}/"
# `last.js` carries the most recent ~140 sessions; anything shorter than that
# needs no year files at all, which keeps the daily job to one request a board.
_LAST_WINDOW_SESSIONS = 140
# `last.js` is measured in trading sessions, so its calendar reach is wider
# than 140 days. Only use it when the requested end is recent enough that the
# requested window can actually be present in that payload.
_LAST_WINDOW_CALENDAR_DAYS = 220
# The source's cache keeps ``last.js`` and the year files for 12 hours, so for
# that long after a close they can still be a copy made during the session or
# before it (2026-12-25 18:00: 283 of 431 boards had no bar for the day and 24
# stopped at midday). ``today.js`` is kept for one minute.
_COPY_KEPT_FOR = timedelta(hours=12)
_CATALOG_FILE = "ths_board_catalog.json"


class ThsBoardRetiredError(ThsError):
    """The source answers for this board but holds no bars at all.

    同花顺 keeps seasonal theme boards (``2026一季报预增``) in its catalog after
    retiring them, while ``last.js`` answers ``total: 0`` and every year file
    is gone. That is an answer, not a failed fetch: retrying it every day only
    files the same warning again.
    """


def _get(url: str, *, config: Config | None, timeout: float = 20.0) -> str:
    """*url* on the core protocol (``sources.ths``): its lane, pacing and retries."""
    return transport.get_text(url, config=config)


_unwrap_jsonp = transport.unwrap_jsonp


def _catalog_path(config: Config) -> Path:
    from cnequity.meta_layout import SOURCE_CACHE

    return config.meta_root / SOURCE_CACHE / _CATALOG_FILE


_SEED_CATALOG = Path(__file__).with_name("seeds") / "board_catalog_seed.json"


def _read_catalog(path: Path) -> list[dict]:
    try:
        return json.loads(path.read_text(encoding="utf-8")).get("boards", [])
    except (OSError, ValueError) as exc:
        logger.warning("THS catalog at %s unreadable (%s)", path, exc)
        return []


def load_cached_catalog(config: Config) -> list[dict]:
    """Cached board catalog, falling back to the seed shipped with the package.

    Rebuilding the catalog needs many requests to a host that has returned
    401 during a sweep. The rejection duration is not known, so a rebuild may
    not finish in one attempt and must stop on the first refusal.

    That is enough to want a fallback: without one, losing the workspace cache
    would strand board bars behind a host that may not cooperate on demand. The
    seed only goes stale as boards are added, which costs coverage of the new
    board rather than correctness of the existing ones.
    """
    boards = _read_catalog(_catalog_path(config))
    if boards:
        return boards
    if _SEED_CATALOG.exists():
        boards = _read_catalog(_SEED_CATALOG)
        if boards:
            logger.warning(
                "THS catalog cache missing; using the %d-board seed shipped with the "
                "package. Run `fetch_board_catalog(refresh=True)` when the listing "
                "host is willing to pick up boards added since.",
                len(boards),
            )
    return boards


def _save_catalog(config: Config, boards: list[dict]) -> None:
    path = _catalog_path(config)
    write_json_atomic(
        path,
        {"fetched_at": shanghai_today().isoformat(), "boards": boards},
        ensure_ascii=False,
        indent=2,
    )


def _parse_industry(html: str) -> list[dict]:
    out: list[dict] = []
    seen: set[str] = set()
    for code, name in re.findall(r"/code/(88\d{4})/[^>]*>([^<]{1,30})</a>", html):
        if code in seen:
            continue
        seen.add(code)
        out.append(
            {
                "sector_code": code,
                "sector_name": name.strip(),
                "board_type": "industry",
                # Industry boards are listed under the same 881xxx code they
                # trade under, so the two keys coincide here.
                "detail_code": code,
            }
        )
    return out


def _parse_concept_inline(html: str) -> dict[str, str]:
    """``gnSection`` maps most concepts to their 885xxx index code in-page."""
    m = re.search(r"id=\"gnSection\"\s+value='(\{.*?\})'", html, re.S)
    if not m:
        return {}
    try:
        blob = json.loads(m.group(1))
    except ValueError:
        return {}
    return {
        str(v.get("platename") or "").strip(): str(v.get("platecode") or "").strip()
        for v in blob.values()
        if v.get("platename") and v.get("platecode")
    }


def _parse_concept_links(html: str) -> list[tuple[str, str]]:
    """``(detail_code, name)`` for every concept listed on the catalog page."""
    out: list[tuple[str, str]] = []
    seen: set[str] = set()
    for code, name in re.findall(r"/gn/detail/code/(\d{6})/[^>]*>([^<]{1,30})</a>", html):
        if code in seen:
            continue
        seen.add(code)
        out.append((code, name.strip()))
    return out


def _concept_index_code(detail_code: str, *, config: Config | None) -> str | None:
    html = _get(_CONCEPT_DETAIL_URL.format(code=detail_code), config=config)
    m = re.search(r"\b(885\d{3})\b", html)
    return m.group(1) if m else None


def fetch_board_catalog(*, config: Config | None = None, refresh: bool = False) -> list[dict]:
    """All 同花顺 boards as ``sector_code`` / ``sector_name`` / ``board_type``.

    Cached on disk: resolving the concept codes the catalog page does not inline
    costs one request each, and the board universe changes far more slowly than
    the bars do.
    """
    if config is not None and not refresh:
        cached = load_cached_catalog(config)
        if cached:
            logger.info("THS catalog: %d boards from cache", len(cached))
            return cached

    boards = _parse_industry(_get(_INDUSTRY_URL, config=config))
    logger.info("THS catalog: %d industry boards", len(boards))
    if not boards:
        raise ThsError("THS industry catalog returned no usable boards")

    concept_html = _get(_CONCEPT_URL, config=config)
    inline = _parse_concept_inline(concept_html)
    links = _parse_concept_links(concept_html)
    if not links:
        raise ThsError("THS concept catalog returned no usable links")
    logger.info(
        "THS catalog: %d concepts listed, %d index codes inline; resolving the rest",
        len(links),
        len(inline),
    )

    unresolved = 0
    for detail_code, name in links:
        code = inline.get(name)
        if not code:
            code = _concept_index_code(detail_code, config=config)
            if not code:
                unresolved += 1
                logger.debug("THS catalog: no index code for concept %s (%s)", name, detail_code)
                continue
        boards.append(
            {
                "sector_code": code,
                "sector_name": name,
                "board_type": "concept",
                # Kline and membership are keyed differently: bars want the
                # 885xxx index code, the constituent pages want the 30xxxx
                # listing code. Both are in hand here, so keep both — recovering
                # the listing code later costs a request per concept.
                "detail_code": detail_code,
            }
        )

    if unresolved:
        raise ThsError(f"THS concept catalog has {unresolved} concepts without usable index codes")

    # Same index can back two listings; keep one row per code.
    deduped: dict[str, dict] = {}
    for b in boards:
        deduped.setdefault(b["sector_code"], b)
    out = sorted(deduped.values(), key=lambda b: b["sector_code"])
    logger.info("THS catalog: %d boards total (%d concepts unresolved)", len(out), unresolved)
    if config is not None and out:
        _save_catalog(config, out)
    return out


def _parse_kline(payload: dict[str, Any], board: dict) -> list[dict]:
    rows: list[dict] = []
    raw = str(payload.get("data") or "")
    if not raw:
        return rows
    for line in raw.split(";"):
        parts = line.split(",")
        if len(parts) < 7 or len(parts[0]) != 8:
            continue
        stamp = parts[0]
        try:
            open_ = _finite_float(parts[1])
            high = _finite_float(parts[2])
            low = _finite_float(parts[3])
            close = _finite_float(parts[4])
            volume = finite_int64(_finite_float(parts[5]), minimum=0)
            amount = _finite_float(parts[6])
            if any(value <= 0 for value in (open_, high, low, close)):
                continue
            if volume > 0 and (high < max(open_, close) or low > min(open_, close)):
                continue
            rows.append(
                {
                    "sector_code": board["sector_code"],
                    "sector_name": board["sector_name"],
                    "board_type": board["board_type"],
                    "trade_date": date(int(stamp[:4]), int(stamp[4:6]), int(stamp[6:8])),
                    "open": open_,
                    "high": high,
                    "low": low,
                    "close": close,
                    "volume": volume,
                    "amount": amount,
                }
            )
        except ValueError:
            continue
    return rows


def _with_change_pct(rows: list[dict]) -> list[dict]:
    """同花顺 ships no change_pct; derive it so the column keeps its meaning.

    Computed on the fetched series, so the first bar of a window has no prior
    close and is left null rather than guessed at.
    """
    rows.sort(key=lambda r: r["trade_date"])
    prev: float | None = None
    for row in rows:
        row["change_pct"] = (
            round((row["close"] / prev - 1.0) * 100.0, 4) if prev not in (None, 0) else None
        )
        prev = row["close"]
    return rows


def _year_rows(board: dict, part: str, *, config: Config | None) -> list[dict]:
    """Reuse a validated annual file across overlapping historical windows."""
    code = board["sector_code"]
    url = _KLINE_URL.format(code=code, part=part)
    return cached_year_rows(
        url,
        int(part),
        config=config,
        cache_name="board_year",
        cache_filename=f"{code}-{part}.json",
        fetch=lambda: _get(url, config=config),
        parse=lambda text: _parse_kline(_unwrap_jsonp(text), board),
        current_year=shanghai_today().year,
    )


def _session_behind_cache(now: datetime | None = None) -> date | None:
    """The closed session a cached ``last.js`` may not hold in full yet, or None."""
    session = last_closed_session(now)
    if session is None:
        return None
    closed = datetime.combine(session, A_SHARE_FINAL_AT, tzinfo=SHANGHAI_TZ)
    return session if shanghai_now(now) < closed + _COPY_KEPT_FOR else None


def _session_row(board: dict, *, config: Config | None) -> list[dict]:
    """The board's newest session, from ``today.js``."""
    code = board["sector_code"]
    payload = _unwrap_jsonp(_get(_KLINE_URL.format(code=code, part="today"), config=config))
    bar = payload.get(f"bk_{code}")
    if not isinstance(bar, dict):
        raise ThsError(f"THS {code} today.js holds no bar")
    # Date, open, high, low, close, volume, amount: a K-line file's own order.
    line = ",".join(str(bar.get(field, "")) for field in ("1", "7", "8", "9", "11", "13", "19"))
    return _parse_kline({"data": line}, board)


def fetch_board_bars(
    board: dict,
    start: date,
    end: date,
    *,
    config: Config | None = None,
) -> list[dict]:
    """Daily bars for one board over ``[start, end]``.

    Uses ``last.js`` (one request, ~140 sessions) when the window fits inside it,
    which is the daily and short-gap case; longer windows pull the per-year files
    the source already splits history into. The session that closed within the
    last 12 hours comes from ``today.js`` (:data:`_COPY_KEPT_FOR`).
    """
    code = board["sector_code"]
    span_days = (end - start).days
    parts: list[str]
    last_window_start = shanghai_today() - timedelta(days=_LAST_WINDOW_CALENDAR_DAYS)
    if span_days <= _LAST_WINDOW_SESSIONS and end >= last_window_start:
        parts = ["last"]
    else:
        parts = [str(y) for y in range(start.year, end.year + 1)]
        # The current year's file lags intraday; `last` carries the freshest bars.
        if end.year == shanghai_today().year:
            parts.append("last")

    # The current year's file and ``last.js`` overlap.  The rolling endpoint is
    # intentionally read last because it carries the freshest values, so merge
    # by date instead of letting the first (annual-file) row win forever.
    rows_by_date: dict[date, dict] = {}
    for part in parts:
        try:
            if part == "last":
                payload = _unwrap_jsonp(
                    _get(_KLINE_URL.format(code=code, part=part), config=config)
                )
                if str(payload.get("total")) == "0" and not payload.get("data"):
                    raise ThsBoardRetiredError(f"THS {code} holds no bars (total=0)")
                part_rows = _parse_kline(payload, board)
            else:
                part_rows = _year_rows(board, part, config=config)
        except ThsError as exc:
            # A missing year file is normal for a board younger than the window;
            # `last` failing is not, and neither is a transport error.
            if (
                part == "last"
                or isinstance(exc, ThsBoardRetiredError)
                or not isinstance(exc, ThsNotFoundError)
            ):
                raise
            logger.debug("THS %s %s unavailable: %s", code, part, exc)
            continue
        if part == "last" and not part_rows:
            raise ThsError(f"THS {code} last window returned no usable bars")
        for row in part_rows:
            if not (start <= row["trade_date"] <= end):
                continue
            rows_by_date[row["trade_date"]] = row
    session = _session_behind_cache()
    if session is not None and start <= session <= end:
        rows_by_date.pop(session, None)
        for row in _session_row(board, config=config):
            if row["trade_date"] == session:
                rows_by_date[session] = row
    rows = list(rows_by_date.values())
    if parts == ["last"] and not rows:
        # A non-empty last.js payload can still be entirely newer than the
        # requested window (for example when the source's rolling window has
        # advanced past a narrow gap). Treat that as a failed fetch rather than
        # allowing the caller to checkpoint an empty window as complete.
        raise ThsError(
            f"THS {code} last window had no usable bars in {start.isoformat()}..{end.isoformat()}"
        )
    return _with_change_pct(rows)


# A sweep is ~451 boards; these bound how long a broken source can burn.
_DEAD_SOURCE_STREAK = 12
_SWEEP_BATCH = 40


def sweep_board_bars(
    start: date,
    end: date,
    *,
    config: Config | None = None,
    boards: list[dict] | None = None,
    skip_sectors: set[str] | None = None,
    on_batch: Callable[[list[dict], list[str]], None] | None = None,
) -> tuple[list[dict], list[str], list[str], list[str]]:
    """Bars for every board over ``[start, end]``.

    Returns ``(rows, failed_codes, succeeded_codes, retired_codes)``. A retired
    board is neither: the source said it has nothing, so it is checkpointed
    like a success but reported separately. ``on_batch(rows, codes)``
    makes progress durable mid-sweep — a several-hundred-board pass that dies at
    board 400 must not discard the first 399 — and clears the accumulator, so the
    returned rows are empty for a batched caller.

    Aborts after a run of consecutive failures: once the source stops answering,
    grinding through the remaining boards only deepens a rate-limit penalty.
    """
    if boards is None:
        boards = fetch_board_catalog(config=config)
    skip = skip_sectors or set()
    todo = [b for b in boards if b["sector_code"] not in skip]

    rows: list[dict] = []
    pending: list[str] = []
    failed: list[str] = []
    succeeded: list[str] = []
    retired: list[str] = []

    def flush() -> None:
        nonlocal rows, pending
        if on_batch is None or not pending:
            return
        on_batch(rows, list(pending))
        rows = []
        pending = []

    dead_streak = 0
    for i, board in enumerate(todo):
        if i > 0 and i % _SWEEP_BATCH == 0:
            flush()
            logger.info(
                "THS sweep: %d/%d boards (ok=%d failed=%d)",
                i,
                len(todo),
                len(succeeded),
                len(failed),
            )
        code = board["sector_code"]
        try:
            fetched = fetch_board_bars(board, start, end, config=config)
            if not fetched:
                raise ThsError(
                    f"THS {code} returned no usable bars in {start.isoformat()}..{end.isoformat()}"
                )
            rows.extend(fetched)
            succeeded.append(code)
            pending.append(code)
            dead_streak = 0
        except ThsBoardRetiredError:
            logger.info("THS sweep: %s (%s) is retired; no bars", code, board["sector_name"])
            retired.append(code)
            pending.append(code)
            dead_streak = 0
        except Exception as exc:  # noqa: BLE001 — recorded, sweep continues
            logger.warning("THS sweep: %s (%s) failed: %s", code, board["sector_name"], exc)
            failed.append(code)
            dead_streak += 1
            if dead_streak >= _DEAD_SOURCE_STREAK:
                logger.error(
                    "THS sweep: aborting after %d consecutive failures; "
                    "%d ok, %d boards left unmarked for retry",
                    dead_streak,
                    len(succeeded),
                    len(todo) - i - 1,
                )
                break
    flush()
    return rows, failed, succeeded, retired
