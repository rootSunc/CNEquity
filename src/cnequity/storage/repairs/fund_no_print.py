"""Bounded publisher evidence repair for outstanding exchange fund sessions."""

import json
import logging
from contextlib import nullcontext
from datetime import date, timedelta
from uuid import uuid4

import httpx

from cnequity.datasets.daily_bars.fund_quotes import (
    REFERER,
    SSE_REFERER,
    SSE_URL,
    URL,
    parameters,
    report_no_print_symbols,
    sse_parameters,
)
from cnequity.datasets.etf_profiles.exchange import _get_official_response
from cnequity.domain.market_time import shanghai_today
from cnequity.domain.source_routes import source_enabled
from cnequity.meta_layout import lake_dir
from cnequity.storage.instrument_catalog import load_curated_instruments
from cnequity.storage.raw_archive import RawArchiveError, RawPayloadArchive
from equitylake_core.files import write_json_atomic
from equitylake_core.lock import lake_mutation_lock

logger = logging.getLogger(__name__)


def _owed_fund_sessions(config) -> list[dict]:
    """The (symbol, trade_date) daily-bar cells the coverage planner still owes."""
    from cnequity.quality.planned_coverage import owed_cells

    return [
        {"symbol": symbol, "trade_date": day.isoformat()}
        for symbol, day in owed_cells(config, "daily_bars", None, shanghai_today())
    ]


def _owed_listed_fund_sessions(config) -> list[dict]:
    """:func:`_owed_fund_sessions` for listed funds, within each one's listing."""
    owed = _owed_fund_sessions(config)
    catalog = load_curated_instruments(config)
    bounds = (
        {
            r["symbol"]: (r["list_date"], r["delist_date"])
            for r in catalog.iter_rows(named=True)
            if r.get("asset_type") in {"etf", "lof"} and r.get("list_date") is not None
        }
        if catalog is not None
        else {}
    )
    return [
        r
        for r in owed
        if r["symbol"] in bounds
        and bounds[r["symbol"]][0] <= date.fromisoformat(r["trade_date"])
        and (
            bounds[r["symbol"]][1] is None
            or date.fromisoformat(r["trade_date"]) < bounds[r["symbol"]][1]
        )
    ]


def repair_fund_no_print(config, *, apply=False, refresh_sources=False, max_sessions=32):
    if max_sessions < 1:
        raise ValueError("max_sessions must be positive")
    owed = _owed_listed_fund_sessions(config)
    days = sorted(
        {date.fromisoformat(r["trade_date"]) for r in owed if r["symbol"].endswith((".SZ", ".SH"))}
    )
    days = [day for day in days if day < shanghai_today()]
    selected = days[:max_sessions]
    cache = config.meta_root / "source_cache" / "fund_no_print"
    archive = RawPayloadArchive(config.meta_root, enabled=True, datasets=["daily_bars"])
    run_id = "fund-no-print-" + uuid4().hex
    candidates, failures = [], []
    if refresh_sources and not source_enabled(config, "exchange"):
        raise ValueError("exchange source disabled")
    requests = []
    for day in selected:
        wanted = {r["symbol"] for r in owed if r["trade_date"] == str(day)}
        sz = {s for s in wanted if s.endswith(".SZ")}
        if sz:
            requests.append((day, str(day), URL, parameters(day), REFERER, "xlsx", sz))
        for symbol in sorted(s for s in wanted if s.endswith(".SH")):
            requests.append(
                (
                    day,
                    f"{day}-{symbol}",
                    SSE_URL,
                    sse_parameters(symbol, day),
                    SSE_REFERER,
                    "json",
                    {symbol},
                )
            )
    with httpx.Client(timeout=45, follow_redirects=True) as client:
        for day, key, url, params, referer, kind, wanted in requests:
            path = cache / f"{key}.json"
            try:
                if refresh_sources:
                    _sent, content = _get_official_response(
                        config, client, url, params=params, referer=referer
                    )
                    identity = {
                        "source": "exchange",
                        "dataset": "daily_bars",
                        "url": url,
                        "request_params": params,
                    }
                    served = report_no_print_symbols(content, identity, day)
                    record = archive.archive(
                        "daily_bars",
                        content,
                        source="exchange",
                        run_id=run_id,
                        request_params=params,
                        url=url,
                        payload_format=kind,
                    ).to_dict()
                    write_json_atomic(path, record, indent=2)
                else:
                    record = json.loads(path.read_text())
                    if record.get("url") != url or record.get("request_params") != params:
                        raise ValueError("cached report identity differs")
                    served = report_no_print_symbols(archive.read(record), record, day)
                candidates.append(
                    {
                        "schema_version": 1,
                        "trade_date": str(day),
                        "report_key": key,
                        "symbols": sorted(wanted & served),
                        "archive": record,
                    }
                )
            except (OSError, ValueError, RawArchiveError, httpx.HTTPError) as exc:
                failures.append({"trade_date": str(day), "report_key": key, "reason": str(exc)})
                if isinstance(exc, httpx.TransportError):
                    break
    report = {
        "applied": False,
        "sessions": len({r["trade_date"] for r in candidates}),
        "reports": len(candidates),
        "proved_keys": sum(len(r["symbols"]) for r in candidates),
        "failures": failures,
        "deferred_sessions": max(0, len(days) - len(selected)),
        "scope": "SZSE zero-yuan turnover or SSE explicit absence of auction prices (not all transactions); no halt or synthetic bar.",
    }
    with lake_mutation_lock(lake_dir(config.meta_root)) if apply else nullcontext():
        if apply:
            for proof in candidates:
                if proof["symbols"]:
                    path = (
                        config.meta_root
                        / "repairs"
                        / "fund_no_print"
                        / f"{proof['report_key']}.json"
                    )
                    # Retain earlier selections only when the new report also
                    # proves them. Applying a later debt subset is cumulative.
                    if path.exists():
                        try:
                            previous = json.loads(path.read_text())
                            old_symbols = previous.get("symbols", [])
                            served = report_no_print_symbols(
                                archive.read(proof["archive"]),
                                proof["archive"],
                                date.fromisoformat(proof["trade_date"]),
                            )
                            if isinstance(old_symbols, list):
                                proof["symbols"] = sorted(
                                    set(proof["symbols"]) | (set(old_symbols) & served)
                                )
                        except (OSError, ValueError, TypeError, RawArchiveError):
                            pass
                    write_json_atomic(path, proof, indent=2)
            from cnequity.storage.fund_no_print import approved_no_print_keys

            # The planner excuses what the proofs cover; what it still owes is
            # what is left.
            report.update(
                applied=True,
                proved_keys=len(approved_no_print_keys(config)),
                remaining_keys=len(_owed_fund_sessions(config)),
            )
            write_json_atomic(config.meta_root / "repairs" / f"{run_id}.json", report, indent=2)
    return report


#: Funds asked of TDX per connection by :func:`repair_fund_no_trade`.
_TDX_CHUNK = 50


def repair_fund_no_trade(config, *, apply=False, max_funds=500) -> dict:
    """Answer owed fund sessions that TDX's K-line and the exchange's day K both leave out.

    TDX's daily K-line lists only the sessions a fund traded, so a history
    built from it owes every session the fund did not. The exchange's own day
    K for the fund (one request, every session since listing, quantities in
    shares) is an independent reading: a session neither lists is recorded as
    answered empty, the way a fetch records one. A session either lists is a
    bar the lake lacks and stays owed for a backfill. Nothing is written
    without *apply*.
    """
    from cnequity.datasets.daily_bars.exchange_history import (
        fetch_fund_dayk_answer,
        no_trade_sessions,
    )
    from cnequity.datasets.daily_bars.tdx import fetch_daily_bars
    from cnequity.quality.planned_coverage import record_cell_answers

    if max_funds < 1:
        raise ValueError("max_funds must be positive")
    today = shanghai_today()
    owed: dict[str, set[date]] = {}
    for row in _owed_listed_fund_sessions(config):
        day = date.fromisoformat(row["trade_date"])
        if row["symbol"].endswith((".SZ", ".SH")) and day < today:
            owed.setdefault(row["symbol"], set()).add(day)
    symbols = sorted(owed)[:max_funds]
    report = {
        "applied": False,
        "funds": len(symbols),
        "deferred_funds": len(owed) - len(symbols),
        "owed_sessions": sum(len(owed[s]) for s in symbols),
        "tdx_unanswered": [],
        "dayk_failures": {},
        "dayk_incomplete": [],
        "no_trade_sessions": 0,
        "traded_sessions": 0,
        "rule": "a session neither TDX's daily K-line nor the exchange's day K lists for the fund",
    }
    if not symbols:
        return report
    # Up to yesterday, not to the last owed session: a fund that traded after
    # its gap shows TDX answered for it, where a window of untraded sessions
    # alone comes back empty, the same as a failure.
    start = min(min(owed[s]) for s in symbols)
    end = today - timedelta(days=1)
    served: dict[str, set[date]] = {}
    traded: dict[str, set[date]] = {}
    for offset in range(0, len(symbols), _TDX_CHUNK):
        chunk = symbols[offset : offset + _TDX_CHUNK]
        try:
            frame = fetch_daily_bars(chunk, start, end, backfill=True, config=config)
        except RuntimeError as exc:  # TdxSourceError: nothing for the whole chunk
            logger.warning("fund no-trade: TDX answered none of %d funds: %s", len(chunk), exc)
            continue
        for symbol, day, volume, amount in frame.select(
            "symbol", "trade_date", "volume", "amount"
        ).iter_rows():
            served.setdefault(symbol, set()).add(day)
            if volume > 0 or amount > 0:
                traded.setdefault(symbol, set()).add(day)
    cells: list[tuple[str, str]] = []
    with httpx.Client(timeout=30.0) as client:
        for symbol in symbols:
            if symbol not in served:
                # A fund TDX gave nothing for may have failed: its absence says nothing.
                report["tdx_unanswered"].append(symbol)
                continue
            try:
                dayk = fetch_fund_dayk_answer(symbol, client=client, config=config)
            except (httpx.HTTPError, OSError, ValueError, RuntimeError) as exc:
                report["dayk_failures"][symbol] = str(exc)[:200]
                continue
            left_out = owed[symbol] - served[symbol]
            unprinted = no_trade_sessions(left_out, dayk, traded.get(symbol, ()))
            if dayk.last and any(
                day <= dayk.last and day not in dayk.traded for day in traded.get(symbol, ())
            ):
                report["dayk_incomplete"].append(symbol)
            report["traded_sessions"] += len(owed[symbol] & (served[symbol] | dayk.traded))
            cells += [(day.isoformat(), symbol) for day in sorted(unprinted)]
    report["no_trade_sessions"] = len(cells)
    if apply:
        record_cell_answers(config, "daily_bars", cells, run="repair:fund-no-trade")
        report.update(applied=True, remaining_keys=len(_owed_fund_sessions(config)))
        run_id = "fund-no-trade-" + uuid4().hex
        write_json_atomic(config.meta_root / "repairs" / f"{run_id}.json", report, indent=2)
    return report
