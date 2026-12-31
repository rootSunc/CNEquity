"""One incremental fast-news fact table with a flash-wire compatibility view.

Both datasets are views of the same 7×24 list: Sina's since 2026-12 (EastMoney's
refuses this market's requests), 同花顺's for backfills (it pages back ~25 days). They used to page it
separately — twice per 15-minute events run, the whole day each time. Now the
first of the two steps in a run fetches everything published since the older
of the two datasets' newest items (less a small overlap); the other reuses it.
Only ``news_headlines`` stores new facts and exact page bytes. Existing
``flash_news_wire`` revisions remain readable through the compatibility view.
"""

from __future__ import annotations

import base64
import logging
import threading
from datetime import date, datetime, time, timedelta

import polars as pl

from cnequity.config import Config
from cnequity.domain.market_time import SHANGHAI_TZ
from cnequity.domain.source_routes import require_source
from cnequity.orchestrator.outcomes import SourceUnavailableError

logger = logging.getLogger(__name__)
CST = SHANGHAI_TZ
# Items keep their news_id, so re-reading a few minutes costs nothing but a
# duplicate the compact collapses; it guards against items that appear late.
_OVERLAP = timedelta(minutes=30)
_LOCK = threading.Lock()
_STAGE_LOCK = threading.Lock()
_CACHE: dict[str, tuple[pl.DataFrame, list[dict], bool]] = {}
_STAGED: set[str] = set()


def _newest_held(config: Config, dataset: str) -> datetime | None:
    from cnequity.query.parquet_scan import has_dataset, scan_dataset

    if not has_dataset(config, dataset):
        return None
    newest = (
        scan_dataset(config, dataset, partition_col="publish_date")
        .select(
            (
                pl.col("publish_date").cast(pl.Date).cast(pl.Utf8)
                + pl.lit("T")
                + pl.col("publish_time").cast(pl.Utf8)
            ).max()
        )
        .collect()
        .item()
    )
    return datetime.fromisoformat(newest).replace(tzinfo=CST) if newest else None


def since_for(config: Config, trade_date: date) -> datetime:
    """Where the next canonical fetch starts."""
    held = _newest_held(config, "news_headlines")
    if held is None:
        return datetime.combine(trade_date, time(0, 0), CST)
    return held - _OVERLAP


def news_source(config: Config) -> str:
    """Where this run's fast news comes from: Sina daily, 同花顺 on a backfill."""
    from cnequity.run_scope import backfill_of

    return "ths" if backfill_of(config).active else "sina"


def _window(config: Config, trade_date: date, source: str) -> tuple[datetime, datetime | None]:
    from cnequity.run_scope import backfill_of

    if source == "ths":
        window = backfill_of(config)
        if window.start is None:
            raise ValueError("cne backfill news_headlines needs --start")
        end = window.end or trade_date
        return (
            datetime.combine(window.start, time(0, 0), CST),
            datetime.combine(end + timedelta(days=1), time(0, 0), CST),
        )
    return since_for(config, trade_date), None


def shared_fetch(
    config: Config, trade_date: date, run_id: str
) -> tuple[pl.DataFrame, list[dict], bool]:
    """The run's fetch, made once; (rows, raw pages, reached *since*)."""
    from cnequity.datasets.news_headlines.wire import fetch_news_since

    with _LOCK:
        cached = _CACHE.get(run_id)
        if cached is None:
            source = news_source(config)
            since, until = _window(config, trade_date, source)
            pages: list[dict] = []
            rows, reached = fetch_news_since(
                source, since, until=until, config=config, recorder=pages
            )
            if not reached:
                logger.warning(
                    "fast news: the API stopped before %s; anything older was not served",
                    since.isoformat(timespec="minutes"),
                )
            logger.info(
                "fast news: %d item(s) since %s in %d page(s)",
                rows.height,
                since.isoformat(timespec="minutes"),
                len(pages),
            )
            cached = (rows, pages, reached)
            _CACHE.clear()  # one run at a time per process; keep only this one
            _STAGED.clear()
            _CACHE[run_id] = cached
        return cached


class _Replayed:
    def __init__(self, page: dict) -> None:
        self.content = base64.b64decode(page["content_b64"])
        self.url = page["url"]
        self.status_code = page["status"]
        self.headers = {"content-type": page.get("content_type") or "application/json"}


def _archive(
    config: Config, dataset: str, run_id: str, scope: str, pages: list[dict], source: str
) -> None:
    from cnequity.sources.raw_capture import archive_response, configured_archive

    archive = configured_archive(config, dataset, run_id=run_id, request_scope=scope, source=source)
    for page in pages:
        archive_response(
            archive,
            dataset,
            _Replayed(page),
            request_params={**page["params"], "page": page["page"]},
            run_id=run_id,
            url=page["url"],
            observation_id=f"{run_id or 'anonymous'}:{dataset}:{page['page']}",
            pagination={"page": page["page"], "sort_end": page["sort_end"]},
            captured_at=datetime.fromisoformat(page["captured_at"]),
            source=source,
        )


def _filter_new_rows(config: Config, frame: pl.DataFrame) -> pl.DataFrame:
    """Drop overlap items already held in ``news_headlines`` to avoid empty rewrites."""
    from cnequity.query.parquet_scan import has_dataset, scan_dataset
    from cnequity.run_scope import backfill_of

    if (
        frame.is_empty()
        or "news_id" not in frame.columns
        or backfill_of(config).active
        or not has_dataset(config, "news_headlines")
    ):
        return frame
    scan = scan_dataset(config, "news_headlines", partition_col="publish_date")
    if "news_id" not in scan.collect_schema().names():
        return frame
    min_day = frame["publish_date"].min()
    if min_day is not None:
        scan = scan.filter(pl.col("publish_date") >= pl.lit(min_day))
    existing = scan.select(pl.col("news_id").cast(pl.Utf8)).unique().collect()["news_id"].to_list()
    if not existing:
        return frame
    return frame.filter(~pl.col("news_id").cast(pl.Utf8).is_in(existing))


def stage_news(config: Config, trade_date: date, run_id: str, dataset: str) -> dict:
    """Stage the canonical news rows once; old wire step is a thin alias."""
    with _STAGE_LOCK:
        return _stage_news_locked(config, trade_date, run_id, dataset)


def _stage_news_locked(config: Config, trade_date: date, run_id: str, dataset: str) -> dict:
    from cnequity.query.parquet_scan import has_dataset
    from cnequity.steps.http_common import verify_raw_archive, write_fetched
    from cnequity.storage import StagingWriter

    source = news_source(config)
    require_source(config, source, dataset=dataset)
    if dataset not in {"news_headlines", "flash_news_wire"}:
        raise ValueError(f"unsupported news dataset {dataset!r}")
    canonical = "news_headlines"
    staged = StagingWriter(config.staging_root).list_run_files(canonical, run_id)
    if staged:
        from cnequity.domain.schemas import validate_dataframe

        for path in staged:
            try:
                stored = validate_dataframe(pl.read_parquet(path), canonical)
            except (OSError, pl.exceptions.PolarsError, ValueError) as exc:
                raise RuntimeError(f"news_headlines: unreadable staging part {path}") from exc
            if stored.is_empty():
                raise RuntimeError(f"news_headlines: empty staging part {path}")
    if (_CACHE.get(run_id) is not None and run_id in _STAGED) or staged:
        return {"rows_read": 0, "rows_written": 0, "dataset": canonical, "compat_view": dataset}
    rows, pages, reached = shared_fetch(config, trade_date, run_id)
    scope = f"snapshot:{trade_date.isoformat()}"
    frame = rows
    # Archived even when empty: a quiet window is still an observed response.
    _archive(config, canonical, run_id, scope, pages, source)
    if frame.is_empty():
        from cnequity.quality.verify import covered_through

        if not has_dataset(config, canonical) and covered_through(config, canonical) is None:
            # A first capture that finds nothing must not look like a clean start
            # (an empty success once left the dataset unregistered in curated).
            raise SourceUnavailableError(
                f"{dataset}: no fast news returned and the lake holds none"
            )
        _STAGED.add(run_id)
        return {
            "rows_read": 0,
            "rows_written": 0,
            "pages": len(pages),
            "dataset": canonical,
            "compat_view": dataset,
        }
    fetched_count = frame.height
    frame = _filter_new_rows(config, frame)
    if frame.is_empty():
        _STAGED.add(run_id)
        return {
            "rows_read": fetched_count,
            "rows_written": 0,
            "pages": len(pages),
            "dataset": canonical,
            "compat_view": dataset,
        }
    evidence = (
        verify_raw_archive(config, canonical, run_id, source=source, request_scope=scope)
        if config.should_archive_raw(canonical)
        else None
    )
    result = write_fetched(
        config, run_id, canonical, frame, source=source, raw_archive_evidence=evidence
    )
    _STAGED.add(run_id)
    result["dataset"] = canonical
    result["compat_view"] = dataset
    result["pages"] = len(pages)
    result["publish_dates"] = sorted({d.isoformat() for d in frame["publish_date"].to_list()})
    if not reached:
        result.setdefault("context_updates", {})["audit_findings"] = [
            {
                "dataset": dataset,
                "severity": "warning",
                "check": "news_gap_beyond_source",
                "message": (
                    f"{dataset}: the fast-news API stopped paging before the lake's "
                    "newest item; items older than what it served are missing"
                ),
            }
        ]
    return result
