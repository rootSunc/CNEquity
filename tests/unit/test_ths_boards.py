"""Offline coverage for 同花顺 board catalog / kline parsers."""

from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime

import pytest

from cnequity.config import Config
from cnequity.datasets.sector_bars import ths as ths


def _serve(monkeypatch, status: int) -> tuple[dict, list[float]]:
    import httpx

    from cnequity.sources import ths as transport

    calls = {"n": 0}
    sleeps: list[float] = []

    def fake_get(self, url, **kwargs):
        calls["n"] += 1
        return httpx.Response(status, request=httpx.Request("GET", url))

    monkeypatch.setattr(httpx.Client, "get", fake_get)
    monkeypatch.setattr("time.sleep", lambda s: sleeps.append(s))
    monkeypatch.setattr(transport, "_bare", None)
    return calls, sleeps


def test_get_fails_fast_on_404_without_retrying(monkeypatch):
    """A missing year file for a young thematic board (芬太尼, 华为概念, ...)
    is routine — fetch_board_bars already treats it as normal and moves on —
    but retrying a 404 three times with backoff cannot make the file appear.
    Measured cost of not fixing this: a deep sweep (2010 onward) against a
    board created in, say, 2022 hits ~12 guaranteed-404 years, each costing
    ~12s to retry-and-give-up, turning one board into 15-20 minutes and
    making a 432-board sweep look hung."""
    calls, sleeps = _serve(monkeypatch, 404)
    with pytest.raises(ths.ThsNotFoundError, match="404"):
        ths._get("https://d.10jqka.com.cn/v6/line/zs_885805/00/2010.js", config=None)
    assert calls["n"] == 1, "404 must not be retried like a transient failure"
    assert all(s <= 1.0 for s in sleeps), "no retry means no backoff sleep either"


@pytest.mark.real_backoff
def test_get_still_retries_a_genuinely_transient_status(monkeypatch):
    """The 404 fix must not swallow real transient failures: a 500 is asked
    again with a growing pause, three attempts in all."""
    calls, sleeps = _serve(monkeypatch, 500)
    with pytest.raises(ths.ThsError):
        ths._get("https://d.10jqka.com.cn/v6/line/zs_881121/00/2010.js", config=None)
    assert calls["n"] == 3
    assert [s for s in sleeps if s in (2.0, 4.0)] == [2.0, 4.0]


def test_unwrap_jsonp_and_errors():
    payload = ths._unwrap_jsonp('quotebridge_v6_line_bk_881121_01_2025({"data":"x"});')
    assert payload == {"data": "x"}
    with pytest.raises(ths.ThsError):
        ths._unwrap_jsonp("not-jsonp")


def test_parse_industry_dedupes():
    html = """
    <a href="/code/881121/foo">煤炭</a>
    <a href="/code/881121/bar">煤炭复制</a>
    <a href="/code/881122/baz">钢铁</a>
    """
    boards = ths._parse_industry(html)
    assert [b["sector_code"] for b in boards] == ["881121", "881122"]
    assert boards[0]["board_type"] == "industry"
    assert boards[0]["detail_code"] == "881121"


def test_parse_concept_inline_and_links():
    html = """
    <input id="gnSection" value='{"1":{"platename":"AI","platecode":"885001"},"2":{"platename":"","platecode":"885002"}}'/>
    <a href="/gn/detail/code/308814/x">人形机器人</a>
    <a href="/gn/detail/code/308814/y">人形机器人</a>
    """
    inline = ths._parse_concept_inline(html)
    assert inline == {"AI": "885001"}
    assert ths._parse_concept_inline("<div/>") == {}
    assert ths._parse_concept_inline("id=\"gnSection\" value='{bad}'") == {}
    links = ths._parse_concept_links(html)
    assert links == [("308814", "人形机器人")]


def test_parse_kline_and_change_pct():
    board = {
        "sector_code": "881121",
        "sector_name": "煤炭",
        "board_type": "industry",
    }
    rows = ths._parse_kline(
        {
            "data": (
                "20250102,10,12,9,11,1000,1500000000;bad;"
                "20250103,11,13,10,12,1100,1600000000;"
                "20250104,10,12,9,nan,1000,1500000000;"
                "20250105,10,12,9,11,1e300,1500000000"
            )
        },
        board,
    )
    assert len(rows) == 2
    assert rows[0]["trade_date"] == date(2025, 1, 2)
    assert rows[1]["close"] == 12.0

    # Feed unsorted; first bar null change_pct, second derived.
    shuffled = [rows[1], rows[0]]
    out = ths._with_change_pct(shuffled)
    assert out[0]["change_pct"] is None
    assert out[1]["change_pct"] == pytest.approx((12 / 11 - 1) * 100, rel=1e-3)


def test_parse_kline_skips_impossible_positive_volume_ohlc():
    board = {"sector_code": "881121", "sector_name": "煤炭", "board_type": "industry"}

    rows = ths._parse_kline(
        {"data": "20250102,100,104,99,110,1000,1500000000"},
        board,
    )

    assert rows == []


def test_catalog_cache_roundtrip_and_seed_fallback(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    boards = [
        {
            "sector_code": "881121",
            "sector_name": "煤炭",
            "board_type": "industry",
            "detail_code": "881121",
        }
    ]
    ths._save_catalog(cfg, boards)
    assert ths.load_cached_catalog(cfg) == boards

    # Corrupt cache → seed fallback (package ships a seed).
    path = ths._catalog_path(cfg)
    path.write_text("{not-json", encoding="utf-8")
    seeded = ths.load_cached_catalog(cfg)
    assert seeded  # non-empty seed
    assert "sector_code" in seeded[0]


def test_fetch_board_bars_uses_last_window(monkeypatch):
    board = {
        "sector_code": "881121",
        "sector_name": "煤炭",
        "board_type": "industry",
        "detail_code": "881121",
    }
    calls: list[str] = []

    def fake_get(url, *, config=None, timeout=20.0):
        calls.append(url)
        return 'cb({"data":"20250102,10,12,9,11,1000,1e9;20250103,11,13,10,12,1100,1.1e9"});'

    monkeypatch.setattr(ths, "_get", fake_get)
    monkeypatch.setattr(ths, "shanghai_today", lambda: date(2025, 1, 3))
    rows = ths.fetch_board_bars(board, date(2025, 1, 2), date(2025, 1, 3))
    assert any("/last.js" in u for u in calls)
    assert len(rows) == 2
    assert rows[0]["change_pct"] is None
    assert rows[1]["change_pct"] is not None


@pytest.mark.parametrize("cached_day", [None, "20261225,10,11,9,10.5,50,500"])
def test_a_just_closed_session_never_comes_from_a_copy_the_source_cached(monkeypatch, cached_day):
    """On 2026-12-25 at 18:00 ``last.js`` still held no bar, or a midday one."""
    session = date(2026, 12, 25)
    asked: list[str] = []

    def fake_get(url, *, config):
        asked.append(url.rsplit("/", 1)[1])
        if url.endswith("today.js"):
            bar = {
                "1": "20261225",
                "7": "10",
                "8": "12",
                "9": "9",
                "11": "11",
                "13": 100,
                "19": "1000",
            }
            return f"cb({json.dumps({'bk_881101': bar})})"
        lines = ["20261224,10,11,9,10,90,900", *([cached_day] if cached_day else [])]
        return f"cb({json.dumps({'data': ';'.join(lines)})})"

    monkeypatch.setattr(ths, "_get", fake_get)
    monkeypatch.setattr(ths, "shanghai_today", lambda: session)
    monkeypatch.setattr(ths, "_session_behind_cache", lambda: session)
    board = {"sector_code": "881101", "sector_name": "x", "board_type": "industry"}
    rows = ths.fetch_board_bars(board, date(2026, 12, 21), session)
    assert asked == ["last.js", "today.js"]
    assert [(r["trade_date"].day, r["close"], r["volume"]) for r in rows] == [
        (24, 10.0, 90),
        (25, 11.0, 100),
    ]
    assert rows[1]["change_pct"] == 10.0


@pytest.mark.parametrize(
    ("clock", "expected"),
    [
        (datetime(2026, 12, 25, 14, 0), None),
        (datetime(2026, 12, 25, 18, 0), date(2026, 12, 25)),
        (datetime(2026, 12, 26, 2, 0), date(2026, 12, 25)),
        (datetime(2026, 12, 26, 11, 0), None),
    ],
)
def test_a_cached_copy_can_predate_the_close_for_twelve_hours(clock, expected):
    assert ths._session_behind_cache(clock.replace(tzinfo=ths.SHANGHAI_TZ)) == expected


def test_fetch_board_bars_uses_year_file_for_an_old_short_window(monkeypatch):
    board = {
        "sector_code": "881121",
        "sector_name": "煤炭",
        "board_type": "industry",
        "detail_code": "881121",
    }
    calls: list[str] = []

    def fake_get(url, *, config=None, timeout=20.0):
        calls.append(url)
        return 'cb({"data":"20200102,10,12,9,11,1000,1e9"});'

    monkeypatch.setattr(ths, "_get", fake_get)
    monkeypatch.setattr(ths, "shanghai_today", lambda: date(2026, 8, 15))
    rows = ths.fetch_board_bars(board, date(2020, 1, 2), date(2020, 1, 3))
    assert any("/2020.js" in url for url in calls)
    assert not any("/last.js" in url for url in calls)
    assert len(rows) == 1


def test_valid_year_file_is_shared_across_windows_and_refetched_if_damaged(tmp_path, monkeypatch):
    board = {
        "sector_code": "881121",
        "sector_name": "煤炭",
        "board_type": "industry",
        "detail_code": "881121",
    }
    cfg = Config(data_root=tmp_path / "lake")
    calls = []

    def fake_get(url, *, config=None, timeout=20.0):
        calls.append(url)
        return 'cb({"data":"20200102,10,12,9,11,1000,1e9;20200103,11,13,10,12,1100,1.1e9"});'

    monkeypatch.setattr(ths, "_get", fake_get)
    monkeypatch.setattr(ths, "shanghai_today", lambda: date(2026, 8, 15))
    with ThreadPoolExecutor(max_workers=2) as pool:
        windows = list(
            pool.map(
                lambda days: ths.fetch_board_bars(board, days[0], days[1], config=cfg),
                [(date(2020, 1, 2), date(2020, 1, 2)), (date(2020, 1, 3), date(2020, 1, 3))],
            )
        )
    assert [len(rows) for rows in windows] == [1, 1]
    assert len(calls) == 1

    from equitylake_core.rate_limit import read_state

    assert read_state(cfg.rate_limit_root / "reuse-ths.json")["hits"] == 1
    path = next((cfg.meta_root / "source_cache" / "ths_year").glob("*.json"))
    saved = json.loads(path.read_text())
    saved["sha256"] = "0" * 64
    path.write_text(json.dumps(saved))
    assert len(ths.fetch_board_bars(board, date(2020, 1, 2), date(2020, 1, 3), config=cfg)) == 2
    assert len(calls) == 2


def test_ths_empty_year_is_not_cached_and_last_remains_live(tmp_path, monkeypatch):
    board = {
        "sector_code": "881121",
        "sector_name": "煤炭",
        "board_type": "industry",
        "detail_code": "881121",
    }
    cfg = Config(data_root=tmp_path / "lake")
    monkeypatch.setattr(ths, "shanghai_today", lambda: date(2026, 8, 15))
    calls = []

    def fake_get(url, *, config=None, timeout=20.0):
        calls.append(url)
        if "/last.js" in url:
            return 'cb({"data":"20260814,10,12,9,11,1000,1e9"});'
        return 'cb({"data":""});'

    monkeypatch.setattr(ths, "_get", fake_get)
    for _ in range(2):
        assert ths.fetch_board_bars(board, date(2020, 1, 2), date(2020, 1, 3), config=cfg) == []
    assert len(calls) == 2
    assert not list((cfg.meta_root / "source_cache" / "ths_year").glob("*.json"))
    for _ in range(2):
        assert (
            len(ths.fetch_board_bars(board, date(2026, 8, 14), date(2026, 8, 14), config=cfg)) == 1
        )
    assert len(calls) == 4
    assert all("/last.js" in url for url in calls[2:])


def test_fetch_board_bars_last_window_overrides_annual_overlap(monkeypatch):
    board = {
        "sector_code": "881121",
        "sector_name": "煤炭",
        "board_type": "industry",
        "detail_code": "881121",
    }

    def fake_get(url, *, config=None, timeout=20.0):
        if "/last.js" in url:
            return 'cb({"data":"20250102,10,12,9,12,1000,1.2e9"});'
        if "/2025.js" in url:
            return 'cb({"data":"20250102,10,12,9,11,900,1.0e9"});'
        return 'cb({"data":"20240102,8,9,7,8.5,800,8e8"});'

    monkeypatch.setattr(ths, "_get", fake_get)
    monkeypatch.setattr(ths, "shanghai_today", lambda: date(2025, 1, 3))
    rows = ths.fetch_board_bars(board, date(2024, 1, 1), date(2025, 1, 3))

    latest = next(row for row in rows if row["trade_date"] == date(2025, 1, 2))
    assert latest["close"] == 12.0
    assert latest["volume"] == 1000


def test_fetch_board_bars_rejects_empty_recent_last_window(monkeypatch):
    board = {"sector_code": "881121", "sector_name": "煤炭", "board_type": "industry"}
    monkeypatch.setattr(ths, "_get", lambda *a, **k: 'cb({"data":""});')
    monkeypatch.setattr(ths, "shanghai_today", lambda: date(2025, 1, 3))
    with pytest.raises(ths.ThsError, match="no usable bars"):
        ths.fetch_board_bars(board, date(2025, 1, 2), date(2025, 1, 3))


def test_fetch_board_bars_rejects_last_window_outside_requested_range(monkeypatch):
    board = {"sector_code": "881121", "sector_name": "煤炭", "board_type": "industry"}
    monkeypatch.setattr(
        ths,
        "_get",
        lambda *a, **k: 'cb({"data":"20250105,10,12,9,11,1000,1e9"});',
    )
    monkeypatch.setattr(ths, "shanghai_today", lambda: date(2025, 1, 5))
    with pytest.raises(ths.ThsError, match="had no usable bars"):
        ths.fetch_board_bars(board, date(2025, 1, 2), date(2025, 1, 3))


def test_fetch_board_bars_does_not_treat_transport_error_as_missing_year(monkeypatch):
    board = {"sector_code": "881121", "sector_name": "煤炭", "board_type": "industry"}

    def _boom(url, *, config=None, timeout=20.0):
        raise ths.ThsError("HTTP 500")

    monkeypatch.setattr(ths, "_get", _boom)
    monkeypatch.setattr(ths, "shanghai_today", lambda: date(2026, 8, 15))
    with pytest.raises(ths.ThsError, match="500"):
        ths.fetch_board_bars(board, date(2020, 1, 2), date(2020, 1, 3))


def test_sweep_board_bars_skip_and_abort(monkeypatch):
    boards = [
        {"sector_code": "A", "sector_name": "a", "board_type": "industry"},
        {"sector_code": "B", "sector_name": "b", "board_type": "industry"},
        {"sector_code": "C", "sector_name": "c", "board_type": "industry"},
    ]
    attempts: list[str] = []

    def fake_fetch(board, start, end, *, config=None):
        attempts.append(board["sector_code"])
        if board["sector_code"] == "B":
            raise ths.ThsError("nope")
        return [
            {
                **board,
                "trade_date": start,
                "open": 1.0,
                "high": 1.0,
                "low": 1.0,
                "close": 1.0,
                "volume": 1,
                "amount": 1.0,
                "change_pct": None,
            }
        ]

    monkeypatch.setattr(ths, "fetch_board_bars", fake_fetch)
    batches: list = []
    rows, failed, done, _retired = ths.sweep_board_bars(
        date(2025, 1, 2),
        date(2025, 1, 3),
        boards=boards,
        skip_sectors={"C"},
        on_batch=lambda batch_rows, codes: batches.append((list(codes), list(batch_rows))),
    )
    assert "A" in done
    assert "B" in failed
    assert "C" not in attempts
    # Batched callers get rows drained into on_batch; returned rows empty.
    assert rows == []
    assert batches


def test_sweep_board_bars_does_not_checkpoint_empty_result(monkeypatch):
    board = {"sector_code": "A", "sector_name": "a", "board_type": "industry"}
    monkeypatch.setattr(ths, "fetch_board_bars", lambda *a, **k: [])
    batches: list = []

    rows, failed, done, _retired = ths.sweep_board_bars(
        date(2025, 1, 2),
        date(2025, 1, 3),
        boards=[board],
        on_batch=lambda batch_rows, codes: batches.append((batch_rows, codes)),
    )

    assert rows == []
    assert failed == ["A"]
    assert done == []
    assert batches == []


def test_fetch_board_catalog_refresh_and_cache(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "data")
    pages = {
        "industry": '<a href="/code/881121/x">煤炭</a>',
        "concept": (
            '<input id="gnSection" value=\'{"1":{"platename":"AI","platecode":"885001"}}\'/>'
            '<a href="/gn/detail/code/308814/x">AI</a>'
            '<a href="/gn/detail/code/308815/y">机器人</a>'
        ),
        "detail": "board index 885999 elsewhere",
    }

    def fake_get(url, *, config=None, timeout=20.0):
        if "bk_" in url or "hy" in url or "industry" in url.lower() or "881" in url:
            # Industry listing URL
            if "gn" in url or "concept" in url:
                return pages["concept"]
        if "gn" in url and "detail" in url:
            return pages["detail"]
        if "gn" in url:
            return pages["concept"]
        return pages["industry"]

    monkeypatch.setattr(ths, "_get", fake_get)
    # Point module URLs through our fake by matching substrings more simply:
    monkeypatch.setattr(ths, "_INDUSTRY_URL", "http://ths/industry")
    monkeypatch.setattr(ths, "_CONCEPT_URL", "http://ths/gn")
    monkeypatch.setattr(ths, "_CONCEPT_DETAIL_URL", "http://ths/gn/detail/code/{code}/")

    def get2(url, *, config=None, timeout=20.0):
        if url == "http://ths/industry":
            return pages["industry"]
        if url == "http://ths/gn":
            return pages["concept"]
        if "308815" in url:
            return pages["detail"]
        return ""

    monkeypatch.setattr(ths, "_get", get2)
    boards = ths.fetch_board_catalog(config=cfg, refresh=True)
    codes = {b["sector_code"] for b in boards}
    assert "881121" in codes
    assert "885001" in codes  # inline
    assert "885999" in codes  # resolved from detail page

    cached = ths.fetch_board_catalog(config=cfg, refresh=False)
    assert cached == boards


def test_fetch_board_catalog_rejects_empty_concept_listing(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "data")
    monkeypatch.setattr(ths, "_INDUSTRY_URL", "http://ths/industry")
    monkeypatch.setattr(ths, "_CONCEPT_URL", "http://ths/gn")
    monkeypatch.setattr(
        ths,
        "_get",
        lambda url, *, config=None, timeout=20.0: (
            '<a href="/code/881121/x">煤炭</a>'
            if url == "http://ths/industry"
            else "<html><body>challenge page</body></html>"
        ),
    )

    with pytest.raises(ths.ThsError, match="concept catalog returned no usable links"):
        ths.fetch_board_catalog(config=cfg, refresh=True)

    assert not (cfg.meta_root / "state" / ths._CATALOG_FILE).exists()


def test_fetch_board_catalog_rejects_unresolved_concepts_without_overwriting_cache(
    tmp_path, monkeypatch
):
    cfg = Config(data_root=tmp_path / "data")
    old = [
        {
            "sector_code": "881121",
            "sector_name": "煤炭",
            "board_type": "industry",
            "detail_code": "881121",
        }
    ]
    ths._save_catalog(cfg, old)

    monkeypatch.setattr(ths, "_INDUSTRY_URL", "http://ths/industry")
    monkeypatch.setattr(ths, "_CONCEPT_URL", "http://ths/gn")
    monkeypatch.setattr(ths, "_CONCEPT_DETAIL_URL", "http://ths/gn/detail/code/{code}/")

    def fake_get(url, *, config=None, timeout=20.0):
        if url == "http://ths/industry":
            return '<a href="/code/881121/x">煤炭</a>'
        if url == "http://ths/gn":
            return '<a href="/gn/detail/code/308815/y">机器人</a>'
        return "<html><body>challenge page</body></html>"

    monkeypatch.setattr(ths, "_get", fake_get)

    with pytest.raises(ths.ThsError, match="1 concepts without usable index codes"):
        ths.fetch_board_catalog(config=cfg, refresh=True)

    assert ths.load_cached_catalog(cfg) == old


def test_sweep_aborts_on_dead_source_streak(monkeypatch):
    boards = [
        {"sector_code": f"B{i}", "sector_name": "x", "board_type": "industry"} for i in range(15)
    ]
    monkeypatch.setattr(
        ths,
        "fetch_board_bars",
        lambda *a, **k: (_ for _ in ()).throw(ths.ThsError("dead")),
    )
    monkeypatch.setattr(ths, "_DEAD_SOURCE_STREAK", 3)
    rows, failed, done, _retired = ths.sweep_board_bars(
        date(2025, 1, 2),
        date(2025, 1, 3),
        boards=boards,
    )
    assert done == []
    assert len(failed) == 3
    assert rows == []


def test_fetch_board_bars_reports_a_board_the_source_has_emptied(monkeypatch):
    """`last.js` answering total=0 with no data is a retired board, not a
    transport failure."""
    board = {"sector_code": "886109", "sector_name": "2026一季报预增", "board_type": "concept"}

    def fake_get(url, *, config=None, timeout=20.0):
        return 'cb({"num":1,"total":0,"start":"","year":[],"data":"","today":"20261026"});'

    monkeypatch.setattr(ths, "_get", fake_get)
    monkeypatch.setattr(ths, "shanghai_today", lambda: date(2026, 10, 26))
    with pytest.raises(ths.ThsBoardRetiredError):
        ths.fetch_board_bars(board, date(2026, 10, 23), date(2026, 10, 26))


def test_sweep_board_bars_checkpoints_retired_boards_without_failing(monkeypatch):
    live = {"sector_code": "A", "sector_name": "a", "board_type": "industry"}
    gone = {"sector_code": "B", "sector_name": "b", "board_type": "concept"}

    def fake_fetch(board, *a, **k):
        if board["sector_code"] == "B":
            raise ths.ThsBoardRetiredError("THS B holds no bars (total=0)")
        return [{"sector_code": "A", "trade_date": date(2025, 1, 3)}]

    monkeypatch.setattr(ths, "fetch_board_bars", fake_fetch)
    batches: list = []
    rows, failed, done, retired = ths.sweep_board_bars(
        date(2025, 1, 2),
        date(2025, 1, 3),
        boards=[live, gone],
        on_batch=lambda batch_rows, codes: batches.append(codes),
    )

    assert failed == []
    assert done == ["A"]
    assert retired == ["B"]
    assert batches == [["A", "B"]]
