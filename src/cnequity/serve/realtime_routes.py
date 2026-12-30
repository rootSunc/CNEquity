"""``cne serve``'s realtime endpoints: quotes, a board, sectors, the limit pool, movers, the
minute line, trades, futures, options, a stream.

They answer what the MCP tools answer (same payloads, same limits), fetched
from the vendors on request and never written to the lake. The stream polls
the quote every few seconds in a worker thread and sends only the rows that
changed, ending when the session closes (it carries on through the lunch
break, as ``cne.watch`` does).
"""

from __future__ import annotations

import asyncio
import json
from typing import Annotated

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
from starlette.concurrency import run_in_threadpool

from cnequity.i18n import _
from cnequity.mcp_server import realtime as rt
from cnequity.mcp_server.tools import ToolError

#: Seconds between two polls of a stream; the client may ask for more, not less.
MIN_STREAM_INTERVAL = 3.0
MAX_STREAM_INTERVAL = 60.0


def _config(request: Request):
    if request.app.state.setup or request.app.state.config is None:
        raise HTTPException(409, _("Not configured yet"))
    return request.app.state.config


def _call(fn, *args, **kwargs) -> dict:
    try:
        return fn(*args, **kwargs)
    except rt.NoSourceAnswered as exc:
        raise HTTPException(503, str(exc)) from None
    except ToolError as exc:
        raise HTTPException(400, str(exc)) from None


def _split(symbols: str) -> list[str]:
    return [part for part in symbols.replace("，", ",").replace(" ", ",").split(",") if part]


def install_realtime_routes(app: FastAPI) -> None:
    @app.get("/api/realtime/quote")
    def realtime_quote(
        request: Request,
        symbols: Annotated[str, Query(description="Comma-separated codes or names.")],
        depth: bool = False,
    ) -> dict:
        return _call(rt.get_quote, _config(request), symbols=_split(symbols), depth=depth)

    @app.get("/api/realtime/market")
    def realtime_market(
        request: Request,
        board: str = "all",
        sort: str = "pct_change",
        descending: bool = True,
        top: Annotated[int, Query(ge=1, le=rt.MAX_TOP)] = rt.DEFAULT_TOP,
    ) -> dict:
        return _call(
            rt.get_market_snapshot,
            _config(request),
            board=board,
            sort=sort,
            descending=descending,
            top=top,
        )

    @app.get("/api/realtime/sectors")
    def realtime_sectors(
        request: Request,
        kind: str = "industry",
        sort: str = "pct_change",
        descending: bool = True,
        top: Annotated[int, Query(ge=1, le=rt.MAX_TOP)] = rt.DEFAULT_TOP,
    ) -> dict:
        return _call(
            rt.get_sectors,
            _config(request),
            kind=kind,
            sort=sort,
            descending=descending,
            top=top,
        )

    @app.get("/api/realtime/limit-pool")
    def realtime_limit_pool(
        request: Request,
        state: str = "up",
        board: str = "all",
        top: Annotated[int, Query(ge=1, le=rt.MAX_TOP)] = rt.DEFAULT_TOP,
    ) -> dict:
        return _call(rt.get_limit_pool, _config(request), state=state, board=board, top=top)

    @app.get("/api/realtime/movers")
    def realtime_movers(
        request: Request,
        window: float = 300,
        board: str = "all",
        sort: str = "speed",
        descending: bool = True,
        top: Annotated[int, Query(ge=1, le=rt.MAX_TOP)] = rt.DEFAULT_TOP,
    ) -> dict:
        return _call(
            rt.get_movers,
            _config(request),
            window=window,
            board=board,
            sort=sort,
            descending=descending,
            top=top,
        )

    @app.get("/api/realtime/intraday/{symbol}")
    def realtime_intraday(request: Request, symbol: str, every: int = 1) -> dict:
        return _call(rt.get_intraday, _config(request), symbol=symbol, every=every)

    @app.get("/api/realtime/ticks/{symbol}")
    def realtime_ticks(
        request: Request,
        symbol: str,
        last: Annotated[int, Query(ge=1, le=rt.MAX_TICKS)] = 100,
    ) -> dict:
        return _call(rt.get_ticks, _config(request), symbol=symbol, last=last)

    @app.get("/api/realtime/futures")
    def realtime_futures(
        request: Request,
        symbols: Annotated[str | None, Query(description="Comma-separated contracts.")] = None,
        board: str | None = None,
        sort: str = "volume",
        descending: bool = True,
        top: Annotated[int, Query(ge=1, le=rt.MAX_TOP)] = rt.DEFAULT_TOP,
        depth: bool = False,
        mode: str = "quote",
        capital: float | None = None,
        price: float | None = None,
        margin_rate: float | None = None,
        fee_rate: float | None = None,
        fee_per_lot: float | None = None,
        side: str = "long",
        affordable_only: bool = False,
    ) -> dict:
        return _call(
            rt.get_futures_quote,
            _config(request),
            mode=mode,
            capital=capital,
            price=price,
            margin_rate=margin_rate,
            fee_rate=fee_rate,
            fee_per_lot=fee_per_lot,
            side=side,
            affordable_only=affordable_only,
            symbols=_split(symbols) if symbols else None,
            board=board,
            sort=sort,
            descending=descending,
            top=top,
            depth=depth,
        )

    @app.get("/api/realtime/options")
    def realtime_options(
        request: Request,
        symbols: Annotated[str | None, Query(description="Comma-separated contracts.")] = None,
        underlying: str | None = None,
        expiry: str | None = None,
        sort: str | None = None,
        descending: bool = True,
        top: Annotated[int, Query(ge=1, le=rt.MAX_TOP)] = rt.MAX_TOP,
    ) -> dict:
        return _call(
            rt.get_options,
            _config(request),
            symbols=_split(symbols) if symbols else None,
            underlying=underlying,
            expiry=expiry,
            sort=sort,
            descending=descending,
            top=top,
        )

    @app.get("/api/stream/realtime", include_in_schema=False)
    async def realtime_stream(
        request: Request,
        symbols: str,
        interval: float = MIN_STREAM_INTERVAL,
    ):
        """Server-sent events: the first frame has every row, later ones only changed rows."""
        config = _config(request)
        wanted = _split(symbols)
        first = _call(rt.get_quote, config, symbols=wanted)
        pause = max(MIN_STREAM_INTERVAL, min(float(interval), MAX_STREAM_INTERVAL))

        async def events():
            payload, sent = first, {}
            while True:
                rows = {row[0]: row for row in payload["rows"]}
                changed = [row for key, row in rows.items() if sent.get(key) != row]
                sent.update(rows)
                if changed or not sent:
                    frame = {**payload, "rows": changed, "returned": len(changed)}
                    yield f"data: {json.dumps(frame, default=str)}\n\n"
                else:
                    yield ": keepalive\n\n"
                session = payload["session"]
                if not session["live"] and session["state"] != "break":
                    yield "event: end\ndata: {}\n\n"
                    return
                await asyncio.sleep(pause)
                if await request.is_disconnected():
                    return
                try:
                    # Read again each round: a settings write replaces the config.
                    now = request.app.state.config or config
                    payload = await run_in_threadpool(rt.get_quote, now, symbols=wanted)
                except ToolError as exc:
                    yield f"event: error\ndata: {json.dumps({'detail': str(exc)})}\n\n"
                    return

        return StreamingResponse(
            events(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )
