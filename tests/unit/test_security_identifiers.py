from datetime import date

import polars as pl
import pytest

from cnequity.domain.security_identifiers import (
    canonical_symbol,
    canonicalize_dated_identifiers,
    daily_listing_series,
    drop_former_code_twins,
    former_codes,
    identifier_aliases,
    identifier_changes,
)


def test_601313_chain_has_primary_source_evidence():
    event = identifier_changes()[0]
    assert event.predecessor == "601313.SH"
    assert event.successor == "601360.SH"
    assert event.effective_date == date(2018, 2, 28)
    assert event.share_ratio == 1.0
    assert event.announcement_id == "1204419027"
    assert len(event.document_sha256) == 64


def test_canonical_symbol_and_aliases_follow_effective_date():
    assert identifier_aliases("601313.SH") == {"601313.SH", "601360.SH"}
    assert canonical_symbol("601360.SH", date(2018, 2, 27)) == "601313.SH"
    assert canonical_symbol("601313.SH", date(2018, 2, 28)) == "601360.SH"


def test_000043_chain_has_primary_source_evidence_and_dated_handoff():
    event = next(item for item in identifier_changes() if item.predecessor == "000043.SZ")
    assert event.successor == "001914.SZ"
    assert event.effective_date == date(2019, 12, 16)
    assert event.share_ratio == 1.0
    assert event.announcement_id == "1207164397"
    assert event.source_published_at.isoformat() == "2019-12-15T16:00:00+00:00"
    assert len(event.document_sha256) == 64
    assert identifier_aliases("001914.SZ") == {"000043.SZ", "001914.SZ"}
    assert canonical_symbol("001914.SZ", date(2019, 12, 13)) == "000043.SZ"
    assert canonical_symbol("000043.SZ", date(2019, 12, 16)) == "001914.SZ"


def test_000043_native_row_wins_over_successor_restatement():
    frame = pl.DataFrame(
        {
            "symbol": ["000043.SZ", "001914.SZ", "000043.SZ"],
            "trade_date": [date(2018, 6, 1), date(2018, 6, 1), date(2019, 12, 16)],
            "source": ["native", "restated", "stale_old"],
        }
    )
    assert canonicalize_dated_identifiers(frame, date_col="trade_date").sort(
        "trade_date"
    ).to_dicts() == [
        {"symbol": "000043.SZ", "trade_date": date(2018, 6, 1), "source": "native"},
        {"symbol": "001914.SZ", "trade_date": date(2019, 12, 16), "source": "stale_old"},
    ]


def test_000022_chain_has_issuer_dated_one_for_one_handoff():
    event = next(item for item in identifier_changes() if item.predecessor == "000022.SZ")
    assert event.successor == "001872.SZ"
    assert event.effective_date == date(2018, 12, 26)
    assert event.share_ratio == 1.0
    assert event.announcement_id == "1205690369"
    assert event.source_published_at.isoformat() == "2018-12-25T16:00:00+00:00"
    assert len(event.document_sha256) == 64
    assert canonical_symbol("001872.SZ", date(2018, 12, 20)) == "000022.SZ"
    assert canonical_symbol("000022.SZ", date(2018, 12, 26)) == "001872.SZ"


def test_native_historical_row_wins_over_vendor_restatement():
    frame = pl.DataFrame(
        {
            "symbol": ["601313.SH", "601360.SH", "601313.SH"],
            "trade_date": [date(2018, 2, 14), date(2018, 2, 14), date(2018, 2, 28)],
            "close": [10.0, 10.0, 11.0],
            "volume": [100, 101, 200],
            "source": ["native", "restated", "stale_old"],
        }
    )
    out = canonicalize_dated_identifiers(frame, date_col="trade_date")
    assert out.sort("trade_date").to_dicts() == [
        {
            "symbol": "601313.SH",
            "trade_date": date(2018, 2, 14),
            "close": 10.0,
            "volume": 100,
            "source": "native",
        },
        {
            "symbol": "601360.SH",
            "trade_date": date(2018, 2, 28),
            "close": 11.0,
            "volume": 200,
            "source": "stale_old",
        },
    ]


def test_restated_successor_is_relabelled_when_native_row_is_absent():
    frame = pl.DataFrame(
        {
            "symbol": ["601360.SH"],
            "trade_date": [date(2017, 1, 3)],
            "status": ["normal"],
        }
    )
    out = canonicalize_dated_identifiers(frame, date_col="trade_date")
    assert out["symbol"].to_list() == ["601313.SH"]


def test_avic_chengfei_changed_code_on_the_announced_day():
    """300114.SZ traded as 302132.SZ from 2025-02-17 (CNINFO 1222544408)."""
    event = next(item for item in identifier_changes() if item.predecessor == "300114.SZ")
    assert (event.successor, event.effective_date) == ("302132.SZ", date(2025, 2, 17))
    assert event.share_ratio == 1.0 and event.announcement_id == "1222544408"
    frame = pl.DataFrame(
        {
            "symbol": ["300114.SZ", "302132.SZ", "302132.SZ", "302132.SZ"],
            "trade_date": [
                date(2021, 5, 20),
                date(2021, 5, 20),
                date(2025, 2, 14),
                date(2025, 2, 17),
            ],
            "source": ["native", "restated", "restated_only", "current"],
        }
    )
    out = canonicalize_dated_identifiers(frame, date_col="trade_date").sort("trade_date")
    assert out.rows() == [
        ("300114.SZ", date(2021, 5, 20), "native"),
        ("300114.SZ", date(2025, 2, 14), "restated_only"),
        ("302132.SZ", date(2025, 2, 17), "current"),
    ]


def test_shanghai_pharma_uses_the_dated_code_and_a_single_listing():
    old, new = "600849.SH", "601607.SH"
    change = next(e for e in identifier_changes() if e.predecessor == old)
    assert change.announcement_id == "57644871" and change.share_ratio == 1
    assert canonical_symbol(new, date(2010, 3, 4)) == old
    assert canonical_symbol(old, date(2010, 3, 5)) == new
    assert identifier_aliases(new) == {old, new}
    listed = date(1994, 3, 24)
    stocks = pl.DataFrame(
        dict(
            symbol=[old, new],
            list_date=[listed, listed],
            delist_date=[date(2010, 3, 5), None],
            asset_type=["stock", "stock"],
        )
    )
    assert daily_listing_series(stocks)["symbol"].to_list() == [new]
    assert daily_listing_series(stocks.head(1)).height == 1
    assert daily_listing_series(pl.concat([stocks, stocks.tail(1)])).height == 3
    for changed in [
        stocks.with_columns(pl.Series("list_date", [listed, date(2010, 3, 5)])),
        stocks.with_columns(pl.Series("delist_date", [date(2010, 1, 4), None])),
        stocks.with_columns(pl.Series("delist_date", [date(2010, 3, 8), None])),
        stocks.with_columns(pl.Series("prev_symbol", [None, "600001.SH"])),
        stocks.with_columns(pl.Series("asset_type", ["stock", "etf"])),
    ]:
        assert daily_listing_series(changed).equals(changed)


@pytest.mark.parametrize(
    ("old", "new", "listed", "last"),
    [
        ("600849.SH", "601607.SH", date(1994, 3, 24), date(2010, 3, 4)),
        ("601313.SH", "601360.SH", date(2012, 1, 16), date(2018, 2, 14)),
        ("000022.SZ", "001872.SZ", date(1993, 5, 5), date(2018, 12, 25)),
        ("000043.SZ", "001914.SZ", date(1994, 9, 28), date(2019, 12, 13)),
        ("300114.SZ", "302132.SZ", date(2010, 8, 27), date(2025, 2, 14)),
    ],
)
def test_a_renamed_company_is_one_listing(old, new, listed, last):
    """The catalogue dates a former code's end by its last session, not the change."""
    # 601313.SH is listed from 2016 by the only source that still carries it.
    first = date(2016, 1, 4) if old == "601313.SH" else listed
    stocks = pl.DataFrame(
        {
            "symbol": [old, new],
            "list_date": [first, listed],
            "delist_date": [last, None],
            "asset_type": ["stock", "stock"],
        }
    )
    assert daily_listing_series(stocks)["symbol"].to_list() == [new]


def test_a_former_code_gives_way_to_the_current_one_on_the_same_day():
    day, alone = date(2018, 6, 1), date(2018, 6, 4)
    frame = pl.DataFrame(
        {
            "symbol": [
                "000043.SZ",
                "001914.SZ",
                "600519.SH",
                "000043.SZ",
                "833454.BJ",
                "920454.BJ",
            ],
            "trade_date": [day, day, day, alone, day, day],
            "close": [8.0, 8.0, 740.0, 8.1, 5.0, 5.0],
        }
    )
    out = drop_former_code_twins(frame)
    assert out.rows() == [
        ("001914.SZ", day, 8.0),
        ("600519.SH", day, 740.0),
        ("000043.SZ", alone, 8.1),
        ("920454.BJ", day, 5.0),
    ]
    only_old = frame.filter(pl.col("symbol") == "000043.SZ")
    assert drop_former_code_twins(only_old).equals(only_old)
    assert drop_former_code_twins(frame.clear()).is_empty()


def test_every_former_code_leads_to_one_current_code():
    codes = former_codes()
    assert codes["000043.SZ"] == "001914.SZ" and codes["833454.BJ"] == "920454.BJ"
    assert len(set(codes.values())) == len(codes)
    assert not set(codes) & set(codes.values())
