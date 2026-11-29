"""同花顺 requests must be paced per host.

`d.10jqka.com.cn` served ~1300 sequential kline requests at 1 req/s without a
failure; `q.10jqka.com.cn` started returning 401 after ~23 at the same pace.
Routing a listing request through the kline limiter is how the catalog build
gets the source to block us, so the choice is worth pinning down.
"""

from __future__ import annotations

from cnequity.datasets.sector_bars import ths as boards
from cnequity.sources import ths as transport


def test_kline_host_uses_the_fast_lane():
    assert transport.lane_of("https://d.10jqka.com.cn/v6/line/bk_881121/01/last.js") == "ths"


def test_listing_hosts_use_the_slow_lane():
    for url in (
        "https://q.10jqka.com.cn/thshy/",
        "https://q.10jqka.com.cn/gn/",
        "https://q.10jqka.com.cn/gn/detail/code/301558/",
    ):
        assert transport.lane_of(url) == "ths_pages"


def test_without_config_the_two_hosts_still_differ():
    kline = transport.policy(None, transport.SOURCE)
    pages = transport.policy(None, transport.PAGES)
    assert (kline.min_interval, pages.min_interval) == (1.0, 3.0)
    # Under a config the shared lease paces instead.
    assert transport.policy(object(), transport.PAGES).min_interval == 0.0


def test_seed_catalog_covers_the_boards_bars_need(tmp_path):
    """A cache loss must not strand bars behind an uncooperative host.

    The seed only has to carry `sector_code` (which drives the kline URL) and
    `detail_code` (listing pages); it goes stale as boards are added, which
    costs coverage of the new board rather than correctness of the rest.
    """

    class Cfg:
        meta_root = tmp_path  # deliberately empty: no cached catalog

    seeded = boards.load_cached_catalog(Cfg())
    assert len(seeded) > 400
    assert all(b["sector_code"] and b["detail_code"] for b in seeded)
    kinds = {b["board_type"] for b in seeded}
    assert kinds == {"industry", "concept"}
    # Industry boards trade and list under the same code; concepts do not.
    industry = [b for b in seeded if b["board_type"] == "industry"]
    concept = [b for b in seeded if b["board_type"] == "concept"]
    assert all(b["sector_code"] == b["detail_code"] for b in industry)
    assert all(b["sector_code"].startswith("88") for b in seeded)
    assert any(b["sector_code"] != b["detail_code"] for b in concept)
