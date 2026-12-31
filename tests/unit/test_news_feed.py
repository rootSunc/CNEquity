"""Fast news: one incremental fetch per run, no midnight gap, both datasets fed."""

from __future__ import annotations

from datetime import date, datetime, timezone

import polars as pl
import pytest

from cnequity.config import Config
from cnequity.steps import news_feed

CST = news_feed.CST


@pytest.fixture(autouse=True)
def _fresh_fetch_cache():
    """`shared_fetch` caches by run id for the process; tests reuse ids like `run-2`."""
    news_feed._CACHE.clear()
    news_feed._STAGED.clear()
    yield
    news_feed._CACHE.clear()
    news_feed._STAGED.clear()


def _sina_item(news_id: int, when: str, text: str = "消息", stocks=()) -> dict:
    import json

    return {
        "id": news_id,
        "create_time": when,
        "rich_text": f"{text}{news_id}",
        "ext": json.dumps({"stocks": list(stocks)}),
    }


def _wire(monkeypatch, source: str, pages: list[list[dict]], requests: list[str]):
    """Serve *pages* (newest first) as *source*'s 7x24 list; repeat the last past the end."""
    import json

    from cnequity.datasets.news_headlines import wire

    real = wire._source

    class Fetch:
        def fetch(self, request):
            requests.append(request.url)
            page = pages[min(len(requests) - 1, len(pages) - 1)]
            if source == "sina":
                return json.dumps({"result": {"data": {"feed": {"list": page}}}}).encode()
            return json.dumps({"code": "200", "data": {"list": page}}).encode()

    def fake(name, config):
        _f, lane, items_of, row_of, params_of = real(name, config)
        return Fetch(), lane, items_of, row_of, params_of

    monkeypatch.setattr(wire, "_source", fake)


def _seed(cfg: Config, dataset: str, when: str) -> None:
    day, clock = when.split("T")
    part = cfg.curated_root / dataset / f"publish_date={day}"
    part.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {"publish_date": [date.fromisoformat(day)], "publish_time": [clock]}
    ).write_parquet(part / "part-0.parquet")


def test_the_fetch_follows_the_canonical_news_watermark(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    assert news_feed.since_for(cfg, date(2026, 9, 27)) == datetime(2026, 9, 27, tzinfo=CST)
    _seed(cfg, "news_headlines", "2026-09-27T03:10:55")
    _seed(cfg, "flash_news_wire", "2026-09-26T23:00:00")
    # Legacy flash revisions do not force a duplicate wire fetch.
    assert news_feed.since_for(cfg, date(2026, 9, 27)) == datetime(
        2026, 9, 27, 2, 40, 55, tzinfo=CST
    )


def test_both_datasets_share_one_fetch_per_run(tmp_path, monkeypatch):
    from cnequity.steps import news_headlines as steps

    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    requests: list[str] = []
    _wire(
        monkeypatch,
        "sina",
        [[_sina_item(1, "2026-09-27 09:00:00"), _sina_item(0, "2026-09-26 08:00:00")]],
        requests,
    )
    written: list[tuple[str, int, str]] = []
    monkeypatch.setattr(
        "cnequity.steps.http_common.write_fetched",
        lambda config, run_id, dataset, df, **k: (
            written.append((dataset, df.height, k["source"])) or {"rows_written": df.height}
        ),
    )
    steps.step_news_headlines(cfg, date(2026, 9, 27), "run-1", {})
    steps.step_flash_news_wire(cfg, date(2026, 9, 27), "run-1", {})
    assert len(requests) == 1
    assert written == [("news_headlines", 1, "sina")]


def test_wire_retry_resolves_its_own_receipt_and_keeps_headline_count(tmp_path):
    from cnequity.orchestrator.engine import JobEngine
    from cnequity.orchestrator.registry import get_step

    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    engine = JobEngine(cfg)
    manifest = engine.manifest
    run_id = manifest.start_run("events")
    wire = "flash_news_wire"
    table = "news_headlines"

    def record(name, status, **kwargs):
        engine._record_step_result(
            name=name, entry=get_step(name), run_id=run_id, status=status, **kwargs
        )

    record(wire, "failed", error=TimeoutError("read timed out"))
    record(table, "success", out={"dataset": table, "rows_written": 7})
    assert not manifest.run_verdict(run_id).ok
    record(wire, "success", out={"dataset": table, "compat_view": wire, "rows_written": 0})
    assert manifest.run_verdict(run_id).ok
    for stage in ("fetch", "stage"):
        assert manifest.get_dataset_result(run_id, wire, stage)["status"] == "success"
        assert manifest.get_dataset_result(run_id, table, stage)["rows_written"] == 7


def test_an_empty_window_is_fine_once_the_lake_holds_news(tmp_path, monkeypatch):
    from cnequity.steps import news_headlines as newsboard

    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    _wire(monkeypatch, "sina", [[]], [])
    with pytest.raises(RuntimeError, match="lake holds none"):
        newsboard.step_flash_news_wire(cfg, date(2026, 9, 27), "run-a", {})

    _seed(cfg, "flash_news_wire", "2026-09-27T03:00:00")
    _seed(cfg, "news_headlines", "2026-09-27T03:00:00")
    news_feed._CACHE.clear()
    result = newsboard.step_flash_news_wire(cfg, date(2026, 9, 27), "run-b", {})
    assert result["rows_written"] == 0
    assert result["dataset"] == "news_headlines"
    assert result["compat_view"] == "flash_news_wire"


def test_sina_rows_split_the_headline_and_keep_a_share_symbols():
    from cnequity.datasets.news_headlines.wire import sina_row

    row, _ = sina_row(
        _sina_item(
            7,
            "2026-12-08 09:31:00",
            "【广东明珠公告】<b>拟回购</b>",
            stocks=[
                {"market": "cn", "symbol": "sh600382"},
                {"market": "us", "symbol": "AAPL"},
                {"market": "fund", "symbol": "159352"},
            ],
        )
    )
    assert row["news_id"] == "sina:7"
    assert row["title"] == "广东明珠公告"
    assert row["summary"] == "拟回购7"
    assert row["related_symbols"] == "600382.SH"
    assert row["channel"] == "fast_news"


def test_ths_rows_carry_title_digest_and_stocks():
    from cnequity.datasets.news_headlines.wire import ths_row

    stamp = int(datetime(2026, 12, 8, 9, 0, tzinfo=CST).timestamp())
    row, published = ths_row(
        {
            "id": "55",
            "ctime": str(stamp),
            "title": "标题",
            "digest": "摘要",
            "stock": [{"stockCode": "000001", "stockMarket": "33"}, {"stockCode": "fu9999"}],
        }
    )
    assert row["news_id"] == "ths:55"
    assert (row["publish_date"], row["publish_time"]) == (date(2026, 12, 8), "09:00:00")
    assert (row["summary"], row["related_symbols"]) == ("摘要", "000001.SZ")
    assert published.tzinfo is not None


def test_a_sina_walk_stops_when_the_feed_repeats_its_last_page(monkeypatch):
    from cnequity.datasets.news_headlines.wire import fetch_news_since

    requests: list[str] = []
    _wire(
        monkeypatch,
        "sina",
        [[_sina_item(3, "2026-12-08 10:00:00")], [_sina_item(2, "2026-12-07 10:00:00")]],
        requests,
    )
    rows, reached = fetch_news_since("sina", datetime(2026, 11, 4, tzinfo=CST))
    assert not reached
    assert len(requests) == 3  # the third page repeats the second
    assert rows["news_id"].to_list() == ["sina:3", "sina:2"]


def test_a_ths_backfill_keeps_only_its_window(tmp_path, monkeypatch):
    from cnequity.run_scope import set_backfill

    def ths(news_id, when):
        stamp = int(datetime.fromisoformat(when).replace(tzinfo=CST).timestamp())
        return {"id": news_id, "ctime": str(stamp), "title": f"t{news_id}", "stock": []}

    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    set_backfill(cfg, active=True, start=date(2026, 11, 16), end=date(2026, 11, 17))
    requests: list[str] = []
    _wire(
        monkeypatch,
        "ths",
        [
            [ths("4", "2026-11-18T08:00:00"), ths("3", "2026-11-17T23:59:00")],
            [ths("2", "2026-11-16T00:00:00"), ths("1", "2026-11-15T23:00:00")],
        ],
        requests,
    )
    rows, pages, reached = news_feed.shared_fetch(cfg, date(2026, 12, 9), "run-ths")
    assert reached and len(pages) == 2 and "10jqka" in requests[0]
    assert rows["news_id"].to_list() == ["ths:3", "ths:2"]


def test_corrupt_canonical_staging_is_not_treated_as_completed_news(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    path = cfg.staging_root / "news_headlines" / "run_id=run-bad" / "part-batch-0.parquet"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"not parquet")
    monkeypatch.setattr(news_feed, "shared_fetch", lambda *_a: pytest.fail("must inspect staging"))
    with pytest.raises(RuntimeError, match="unreadable staging"):
        news_feed.stage_news(cfg, date(2026, 9, 27), "run-bad", "flash_news_wire")


def _covered(cfg) -> tuple:
    from cnequity.query.reader import list_datasets

    row = list_datasets(config=cfg).filter(pl.col("dataset") == "flash_news_wire")
    return row.select("has_data", "coverage_start", "coverage_end").row(0)


def test_flash_wire_reads_canonical_news_and_legacy_rows(tmp_path):
    import duckdb

    from cnequity.domain.flash_news import flash_rows_from_news
    from cnequity.query.reader import load
    from cnequity.query.views import ensure_duckdb_views

    cfg = Config(data_root=tmp_path / "data")
    now = datetime(2026, 9, 27, tzinfo=timezone.utc)

    def news_row(news_id: str) -> pl.DataFrame:
        return pl.DataFrame(
            {
                "news_id": [news_id],
                "publish_date": [date(2026, 9, 27)],
                "publish_time": ["09:00:00"],
                "title": [f"headline {news_id}"],
                "summary": ["summary"],
                "related_symbols": [None],
                "channel": ["fast_news"],
                "source": ["eastmoney"],
                "data_version": ["v1"],
                "fetched_at": [now],
            }
        )

    canonical = cfg.curated_root / "news_headlines" / "publish_date=2026-09"
    canonical.mkdir(parents=True)
    news_row("new").write_parquet(canonical / "part-0.parquet")
    legacy = cfg.curated_root / "flash_news_wire" / "publish_date=2026-09"
    legacy.mkdir(parents=True)
    flash_rows_from_news(news_row("old")).write_parquet(legacy / "part-0.parquet")

    assert _covered(cfg) == (True, date(2026, 9, 27), date(2026, 9, 27))
    # Items since are only in the canonical table; the listed end follows them.
    later = news_row("new").with_columns(publish_date=pl.lit(date(2026, 9, 30)))
    later.write_parquet(canonical / "part-0.parquet")
    assert _covered(cfg) == (True, date(2026, 9, 27), date(2026, 9, 30))

    frame = load("flash_news_wire", config=cfg)
    assert set(frame["wire_id"]) == {"eastmoney:new", "eastmoney:old"}
    path = ensure_duckdb_views(cfg)
    with duckdb.connect(str(path), read_only=True) as conn:
        rows = conn.execute("SELECT wire_id FROM flash_news_wire ORDER BY wire_id").fetchall()
    assert rows == [("eastmoney:new",), ("eastmoney:old",)]


def test_sina_pages_are_archived_under_their_own_source(tmp_path, monkeypatch):
    from cnequity.steps import news_headlines as steps

    cfg = Config(data_root=tmp_path / "data")
    assert cfg.should_archive_raw("news_headlines")
    _wire(monkeypatch, "sina", [[_sina_item(1, "2026-09-27 09:00:00")]], [])
    result = steps.step_news_headlines(cfg, date(2026, 9, 27), "run-arch", {})
    assert result["rows_written"] == 1


def test_overlap_only_fetch_skips_staging_and_rewrite(tmp_path, monkeypatch):
    from cnequity.steps import news_headlines as steps

    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    part = cfg.curated_root / "news_headlines" / "publish_date=2026-09"
    part.mkdir(parents=True)
    pl.DataFrame(
        {
            "news_id": ["sina:1"],
            "publish_date": [date(2026, 9, 27)],
            "publish_time": ["09:00:00"],
        }
    ).write_parquet(part / "part-0.parquet")

    # All fetched items already exist: skip staging so compact does not rewrite the partition.
    _wire(monkeypatch, "sina", [[_sina_item(1, "2026-09-27 09:00:00")]], [])
    written: list[int] = []
    monkeypatch.setattr(
        "cnequity.steps.http_common.write_fetched",
        lambda config, run_id, dataset, df, **k: (
            written.append(df.height) or {"rows_written": df.height}
        ),
    )
    res_idle = steps.step_news_headlines(cfg, date(2026, 9, 27), "run-dup", {})
    assert res_idle["rows_read"] == 1
    assert res_idle["rows_written"] == 0
    assert written == []

    # When one new item arrives alongside an existing overlap item, stage only the new row.
    news_feed._CACHE.clear()
    news_feed._STAGED.clear()
    _wire(
        monkeypatch,
        "sina",
        [[_sina_item(2, "2026-09-27 09:10:00"), _sina_item(1, "2026-09-27 09:00:00")]],
        [],
    )
    res_new = steps.step_news_headlines(cfg, date(2026, 9, 27), "run-new", {})
    assert res_new["rows_written"] == 1
    assert written == [1]
