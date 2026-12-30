"""Read futures terms independently of the quote feed. Historical reads stay offline."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC, date, datetime

import polars as pl

from cnequity.datasets.derivatives.params import DATASET, ROUTES, read_day
from cnequity.domain.derivatives import EXCHANGES
from cnequity.domain.futures_cost import estimate, resolve_params, validate_options
from cnequity.domain.market_time import shanghai_now
from cnequity.domain.source_routes import source_enabled
from cnequity.realtime.futures import EXCHANGE_ALIASES, FUTURES, FuturesMarket
from cnequity.realtime.market import previous_session, user_cache_dir
from equitylake_core.realtime import (
    Attempt,
    RealtimeReceipt,
    RealtimeResult,
    RealtimeUnavailable,
    Session,
)


def scope(
    symbols: str | Sequence[str] | None, board: str | None, day: date
) -> tuple[list[str], set[str], str | None]:
    if symbols is not None:
        if board is not None:
            raise ValueError("choose symbols or board")
        queries = [symbols] if isinstance(symbols, str) else list(symbols)
        if not queries:
            raise ValueError("give at least one futures contract")
        # A three-digit Zhengzhou code belongs to the requested decade.
        anchor = shanghai_now().replace(year=day.year, month=day.month, day=day.day)
        wanted = list(dict.fromkeys(FuturesMarket(clock=lambda: anchor).resolve(queries)))
        return wanted, {s.split(".")[1] for s in wanted}, None
    key = (board or "all").strip().upper()
    key = EXCHANGE_ALIASES.get(key, key)
    if key == "ALL":
        return [], set(EXCHANGES), None
    if key in EXCHANGES:
        return [], {key}, None
    if key in FUTURES:
        return [], {FUTURES[key].exchange}, key
    raise ValueError(f"unknown futures board {board!r}")


def parameters(
    client,
    symbols=None,
    *,
    board=None,
    trade_date: date | str | None = None,
    as_of: datetime | None = None,
    revision=None,
) -> RealtimeResult:
    now = shanghai_now()
    session = FuturesMarket().session(now)
    historical = trade_date is not None
    if isinstance(trade_date, str):
        trade_date = date.fromisoformat(trade_date)
    day = trade_date or session.date
    wanted, exchanges, product = scope(symbols, board, day)
    at = shanghai_now(as_of) if as_of else now
    if historical:
        from cnequity.query import load

        raw = load(DATASET, start=day, end=day, config=client.config, revision=revision)
        if as_of is not None:
            raw = raw.filter(pl.col("fetched_at") <= at.astimezone(UTC))
        errors = []
        session = Session(day, "closed")
    else:
        if as_of is not None or revision is not None:
            raise ValueError("as_of and revision require an offline trade_date")
        disabled = {name for name in ROUTES if not source_enabled(client.config, name)}
        raw, errors = read_day(
            day,
            exchanges,
            archive=False,
            snapshots=True,
            now=now,
            cache=user_cache_dir(),
            disabled=disabled,
        )
        if raw.is_empty() and errors:
            raise RealtimeUnavailable("; ".join(errors))
        at = shanghai_now()
    if wanted:
        raw = raw.filter(pl.col("symbol").is_in(wanted))
    elif product:
        raw = raw.filter(pl.col("product") == product)
    else:
        raw = raw.filter(pl.col("exchange").is_in(sorted(exchanges)))
    frame = resolve_params(raw, day, previous=previous_session(day), at=at)
    missing = {s: "no parameters" for s in set(wanted) - set(frame["symbol"])}
    incomplete = frame.filter(pl.col("params_status") != "ok").height
    if incomplete:
        errors.append(f"{incomplete} contracts with missing or stale terms; see params_status")
    attempts = tuple(
        Attempt(source, len(wanted) or frame.height, count)
        for source, count in raw.group_by("source").agg(pl.col("symbol").n_unique()).iter_rows()
    )
    receipt = RealtimeReceipt(
        "futures_params",
        session,
        now,
        attempts,
        missing,
        {},
        warnings=tuple(errors),
        via="lake" if historical else "poll",
    )
    return RealtimeResult(frame, receipt)


def cost(
    client,
    symbols=None,
    *,
    board=None,
    trade_date=None,
    as_of=None,
    revision=None,
    capital=None,
    side="long",
    price=None,
    margin_rate=None,
    fee_rate=None,
    fee_per_lot=None,
    affordable_only: bool = False,
) -> RealtimeResult:
    options = dict(
        side=side,
        price=price,
        capital=capital,
        margin_rate=margin_rate,
        fee_rate=fee_rate,
        fee_per_lot=fee_per_lot,
    )
    validate_options(**options)
    if affordable_only and capital is None:
        raise ValueError("affordable_only requires capital")
    if price is not None and (
        symbols is None or (not isinstance(symbols, str) and len(symbols) != 1)
    ):
        raise ValueError("price requires a single contract")
    if trade_date is not None and price is None:
        raise ValueError("offline estimates require an explicit price")
    result = parameters(
        client, symbols, board=board, trade_date=trade_date, as_of=as_of, revision=revision
    )
    receipt = replace(result.receipt, kind="futures_cost")
    prices = pl.DataFrame()
    if price is None and result.frame.height:
        try:
            quoted = (
                client.futures_quote_with_receipt(symbols)
                if symbols is not None
                else client.futures_market_with_receipt(board=board)
            )
            prices = quoted.frame
            peer = quoted.receipt
            receipt = replace(
                receipt,
                attempts=receipt.attempts + peer.attempts,
                missing={**receipt.missing, **peer.missing},
                warnings=receipt.warnings + peer.warnings,
                age=peer.age,
                precision=peer.precision,
            )
        except RealtimeUnavailable as exc:
            receipt = replace(
                receipt,
                warnings=receipt.warnings + (str(exc),),
                attempts=receipt.attempts + exc.attempts,
            )
    frame = estimate(result.frame, prices, **options)
    if affordable_only:
        frame = frame.filter(pl.col("within_budget"))
    return RealtimeResult(frame, receipt)
