"""A read-only web console for a lake: datasets, coverage, rows, runs and checks.

A market builds a :class:`~equitylake_core.app.serve.views.Console` from its
lake and passes it to :func:`create_app` (or :func:`serve`). Nothing here
writes to the lake: every route is a GET. FastAPI and uvicorn come with the
``serve`` extra (``pip install equitylake-core[serve]``) and are imported only
when an app is built, so the rest of the core never needs them.

Requests must name a loopback host (``localhost``, ``127.0.0.1``, ``[::1]``)
unless the app was built with ``allow_remote=True``: a page on another name
cannot read the lake through DNS rebinding.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from equitylake_core.app.serve.sql import (
    SQL_DEFAULT_LIMIT,
    SQL_MAX_LIMIT,
    SqlPreset,
    guard_select,
    lock_readonly_connection,
    run_readonly_sql,
)
from equitylake_core.app.serve.views import Check, Console, Report

__all__ = [
    "LOOPBACK_HOSTS",
    "SQL_DEFAULT_LIMIT",
    "SQL_MAX_LIMIT",
    "Check",
    "Console",
    "Report",
    "SqlPreset",
    "create_app",
    "guard_select",
    "lock_readonly_connection",
    "run_readonly_sql",
    "serve",
]

LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
STATIC = Path(__file__).with_name("static")


def _host(header: str) -> str | None:
    return urlsplit("//" + header).hostname


def create_app(console: Console, *, allow_remote: bool = False) -> Any:
    """The FastAPI app serving *console*; needs the ``serve`` extra."""
    try:
        from fastapi import FastAPI, HTTPException, Query, Request
        from fastapi.responses import FileResponse, JSONResponse
        from fastapi.staticfiles import StaticFiles
    except ImportError as exc:  # pragma: no cover - depends on the install
        raise RuntimeError(
            "the console needs FastAPI and uvicorn: pip install 'equitylake-core[serve]'"
        ) from exc

    from equitylake_core.app.serve import views

    app = FastAPI(title=console.title, docs_url=None, redoc_url=None, openapi_url=None)

    @app.middleware("http")
    async def loopback_only(request: Request, call_next):
        if not allow_remote and _host(request.headers.get("host", "")) not in LOOPBACK_HOSTS:
            return JSONResponse(
                {"detail": "open the console from localhost or 127.0.0.1"}, status_code=403
            )
        if request.method not in ("GET", "HEAD"):
            return JSONResponse({"detail": "the console is read-only"}, status_code=405)
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        return response

    def answer(compute, *args, **kwargs):
        try:
            return compute(console, *args, **kwargs)
        except LookupError as exc:
            raise HTTPException(404, str(exc)) from None
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from None

    @app.get("/api/overview")
    def overview():
        return answer(views.overview)

    @app.get("/api/health")
    def health():
        return answer(views.health)

    @app.get("/api/datasets")
    def datasets():
        return answer(views.datasets)

    @app.get("/api/heatmap")
    def heatmap():
        return answer(views.heatmap)

    @app.get("/api/datasets/{name}")
    def dataset(name: str):
        return answer(views.dataset, name)

    @app.get("/api/datasets/{name}/partitions")
    def partitions(name: str):
        return answer(views.partitions, name)

    @app.get("/api/datasets/{name}/provenance")
    def provenance(name: str):
        return answer(views.provenance, name)

    @app.get("/api/datasets/{name}/rows")
    def rows(
        name: str,
        symbols: str = "",
        start: str = "",
        end: str = "",
        limit: int = Query(200, ge=1, le=views.ROW_LIMIT),
        offset: int = Query(0, ge=0),
    ):
        named = [s.strip() for s in symbols.split(",") if s.strip()]
        return answer(
            views.rows, name, symbols=named, start=start, end=end, limit=limit, offset=offset
        )

    @app.get("/api/runs")
    def runs(last: int = Query(30, ge=1, le=200)):
        return answer(views.runs, last)

    @app.get("/api/runs/{run_id}")
    def run(run_id: str):
        return answer(views.run, run_id)

    @app.get("/api/checks")
    def checks():
        return answer(views.checks)

    @app.get("/api/sql/presets")
    def sql_presets():
        return answer(views.sql_presets)

    @app.get("/api/sql")
    def sql(
        q: str = Query(..., min_length=1),
        limit: int = Query(SQL_DEFAULT_LIMIT, ge=1, le=SQL_MAX_LIMIT),
    ):
        return answer(views.sql_query, q, limit=limit)

    @app.get("/", include_in_schema=False)
    def index():
        return FileResponse(STATIC / "index.html")

    app.mount("/static", StaticFiles(directory=STATIC), name="static")
    return app


def serve(
    console: Console,
    *,
    host: str = "127.0.0.1",
    port: int = 8765,
    open_browser: bool = False,
) -> None:
    """Serve *console* until interrupted; *host* other than loopback allows remote reads."""
    try:
        import uvicorn
    except ImportError as exc:  # pragma: no cover - depends on the install
        raise RuntimeError(
            "the console needs FastAPI and uvicorn: pip install 'equitylake-core[serve]'"
        ) from exc
    app = create_app(console, allow_remote=host not in LOOPBACK_HOSTS)
    shown = "127.0.0.1" if host in ("0.0.0.0", "::") else host
    url = f"http://{f'[{shown}]' if ':' in shown else shown}:{port}/"
    if open_browser:
        import threading
        import webbrowser

        threading.Timer(1.0, webbrowser.open, args=(url,)).start()
    print(f"console for {console.lake.root} at {url} (Ctrl+C to stop)", flush=True)
    uvicorn.run(app, host=host, port=port, log_level="warning")
