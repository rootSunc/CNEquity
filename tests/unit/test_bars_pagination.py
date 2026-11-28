from datetime import date

import polars as pl
import pytest
from tests.tdx_fakes import daily_walk as fetch_bars_paginated

from equitylake_core.source import FetchError as TdxBarsPaginationError


class FakeClient:
    def __init__(self, pages: list[list[dict]]):
        self.pages = pages
        self.calls = 0

    def bars(self, symbol, frequency, market, start, offset):
        if self.calls >= len(self.pages):
            return None
        page = self.pages[self.calls]
        self.calls += 1
        return pl.DataFrame(page)


def test_paginated_fetch_stops_when_page_older_than_start():
    page1 = [
        {
            "datetime": date(2024, 6, 27),
            "open": 1,
            "high": 1,
            "low": 1,
            "close": 1,
            "volume": 1,
            "amount": 1,
        }
    ] + [
        {
            "datetime": date(2020, 1, 2),
            "open": 1,
            "high": 1,
            "low": 1,
            "close": 1,
            "volume": 1,
            "amount": 1,
        }
    ] * 799
    client = FakeClient([page1, []])
    rows = fetch_bars_paginated(client, "600519.SH", date(2024, 6, 26), date(2024, 6, 27))
    assert len(rows) == 1
    assert client.calls == 1


def test_paginated_fetch_skips_invalid_date_rows():
    page = [
        {
            "datetime": "not-a-date",
            "open": 1,
            "high": 1,
            "low": 1,
            "close": 1,
            "volume": 1,
            "amount": 1,
        },
        {
            "datetime": "2024-06-27",
            "open": 1,
            "high": 1,
            "low": 1,
            "close": 1,
            "volume": 1,
            "amount": 1,
        },
    ]
    rows = fetch_bars_paginated(
        FakeClient([page]), "600519.SH", date(2024, 6, 26), date(2024, 6, 27)
    )
    assert len(rows) == 1
    assert rows[0]["trade_date"] == date(2024, 6, 27)


def test_paginated_fetch_merges_pages_when_window_spans_pages():
    page1 = [
        {
            "datetime": date(2024, 6, 27),
            "open": 1,
            "high": 1,
            "low": 1,
            "close": 1,
            "volume": 1,
            "amount": 1,
        }
    ] + [
        {
            "datetime": date(2024, 6, 26),
            "open": 1,
            "high": 1,
            "low": 1,
            "close": 1,
            "volume": 1,
            "amount": 1,
        }
    ] * 799
    pages = [
        page1,
        [
            {
                "datetime": date(2024, 6, 25),
                "open": 2,
                "high": 2,
                "low": 2,
                "close": 2,
                "volume": 2,
                "amount": 2,
            }
        ],
        [],
    ]
    client = FakeClient(pages)
    rows = fetch_bars_paginated(client, "600519.SH", date(2024, 6, 25), date(2024, 6, 27))
    assert len(rows) == 3
    assert client.calls == 2


class FailOnSecondPageClient:
    def __init__(self, pages: list[list[dict]]):
        self.pages = pages
        self.calls = 0

    def bars(self, symbol, frequency, market, start, offset):
        self.calls += 1
        if self.calls == 2:
            raise RuntimeError("network jitter")
        if self.calls > len(self.pages):
            return None
        return pl.DataFrame(self.pages[self.calls - 1])


def test_backfill_mid_page_failure_raises():
    page1 = [
        {
            "datetime": date(2024, 6, 27),
            "open": 1,
            "high": 1,
            "low": 1,
            "close": 1,
            "volume": 1,
            "amount": 1,
        }
    ] * 800
    page2 = [
        {
            "datetime": date(2016, 1, 4),
            "open": 1,
            "high": 1,
            "low": 1,
            "close": 1,
            "volume": 1,
            "amount": 1,
        }
    ]
    client = FailOnSecondPageClient([page1, page2])
    with pytest.raises(TdxBarsPaginationError, match="600519.SH:800"):
        fetch_bars_paginated(
            client, "600519.SH", date(2016, 1, 1), date(2024, 6, 27), backfill=True
        )


def test_repeated_page_fails_instead_of_looping_forever():
    page = [_bar(date(2024, 6, 27))] * 800
    client = FakeClient([page, page])

    with pytest.raises(TdxBarsPaginationError, match="did not advance"):
        fetch_bars_paginated(
            client, "600519.SH", date(2016, 1, 1), date(2024, 6, 27), backfill=True
        )
    assert client.calls == 2


def test_incremental_mid_page_failure_raises_instead_of_returning_partial():
    page1 = [
        {
            "datetime": date(2024, 6, 27),
            "open": 1,
            "high": 1,
            "low": 1,
            "close": 1,
            "volume": 1,
            "amount": 1,
        },
        {
            "datetime": date(2024, 6, 26),
            "open": 1,
            "high": 1,
            "low": 1,
            "close": 1,
            "volume": 1,
            "amount": 1,
        },
    ] * 400
    page2 = [
        {
            "datetime": date(2024, 6, 25),
            "open": 2,
            "high": 2,
            "low": 2,
            "close": 2,
            "volume": 2,
            "amount": 2,
        }
    ]
    client = FailOnSecondPageClient([page1, page2])
    with pytest.raises(TdxBarsPaginationError, match="600519.SH:800"):
        fetch_bars_paginated(
            client, "600519.SH", date(2024, 6, 25), date(2024, 6, 27), backfill=False
        )
    assert client.calls == 2


def _bar(d):
    return {"datetime": d, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 1, "amount": 1}


def test_nonfinite_wire_values_are_skipped():
    client = FakeClient(
        [
            [
                {
                    "datetime": date(2024, 6, 27),
                    "open": float("nan"),
                    "high": 1,
                    "low": 1,
                    "close": 1,
                    "volume": 1,
                    "amount": 1,
                },
                {
                    "datetime": date(2024, 6, 26),
                    "open": 1,
                    "high": 1,
                    "low": 1,
                    "close": 1,
                    "volume": 1,
                    "amount": float("inf"),
                },
            ]
        ]
    )
    assert fetch_bars_paginated(client, "600519.SH", date(2024, 6, 26), date(2024, 6, 27)) == []
