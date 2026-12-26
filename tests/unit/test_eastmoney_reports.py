"""The declared EastMoney reports: what each asks, what it keeps, what it refuses."""

from __future__ import annotations

from datetime import date, datetime, timezone

import polars as pl
import pytest
from tests.eastmoney_fakes import Datacenter

from cnequity.config import Config
from cnequity.datasets import eastmoney_reports as em
from cnequity.datasets import eastmoney_windows as sh
from cnequity.domain.schemas import DATASET_SCHEMAS
from cnequity.run_scope import set_backfill
from cnequity.sources.eastmoney_errors import EastMoneyDatacenterError
from cnequity.storage.raw_archive import RawPayloadArchive, verify_raw_archive

DAY = date(2025, 1, 2)
YEAR = date(2025, 1, 1), date(2025, 12, 31)

#: One usable vendor row per report, and the row it must become.
SAMPLES: dict[str, tuple[dict, dict]] = {
    "shareholder_counts": (
        {
            "END_DATE": "2025-06-30 00:00:00",
            "HOLDER_TOTAL_NUM": 443583,
            "TOTAL_NUM_RATIO": -12.0341,
            "AVG_FREE_SHARES": 43747,
            "AVG_HOLD_AMT": 517077.94,
            "NOTICE_DATE": "2025-08-23 00:00:00",
        },
        {
            "count_date": date(2025, 6, 30),
            "holder_count": 443583.0,
            "holder_count_change_pct": -12.0341,
            "avg_float_shares": 43747.0,
            "avg_holding_value": 517077.94,
            "announce_date": date(2025, 8, 23),
        },
    ),
    "share_structure": (
        {
            "END_DATE": "2025-06-30 00:00:00",
            "TOTAL_SHARES": 19405918198,
            "UNLIMITED_SHARES": 19405600653,
            "LIMITED_SHARES": 317545,
            "LISTED_A_SHARES": 19405600653,
            # Free float is not float: an index weights on this one.
            "FREELIQCI_SHARES": 8160481215,
            "CHANGE_REASON": "高管股份变动",
            "NOTICE_DATE": None,
        },
        {
            "change_date": date(2025, 6, 30),
            "total_shares": 19405918198.0,
            "float_shares": 19405600653.0,
            "restricted_shares": 317545.0,
            "float_a_shares": 19405600653.0,
            "free_float_shares": 8160481215.0,
            "change_reason": "高管股份变动",
            "announce_date": None,
        },
    ),
    "margin_trading": (
        {"DATE": "2025-01-02 00:00:00", "RZYE": "", "RZMRE": "bad", "RQYE": None, "RQMCL": "0"},
        {
            "trade_date": DAY,
            "margin_balance": None,
            "margin_buy": None,
            "short_balance": None,
            "short_sell_volume": 0.0,
        },
    ),
    "block_trades": (
        {
            "TRADE_DATE": "2025-01-02 00:00:00",
            "AVERAGE_PRICE": 10,
            "VOLUME": None,
            "DEAL_AMT": "inf",
            "PREMIUM_RATIO": "0",
        },
        {"trade_date": DAY, "price": 10.0, "volume": None, "amount": None, "premium_ratio": 0.0},
    ),
    "dragon_tiger": (
        {
            "TRADE_DATE": "2025-01-02 00:00:00",
            "EXPLANATION": None,
            "BILLBOARD_BUY_AMT": 1,
            "BILLBOARD_SELL_AMT": "-",
            "BILLBOARD_NET_AMT": "0",
        },
        {
            "trade_date": DAY,
            "reason": "",
            "buy_amount": 1.0,
            "sell_amount": None,
            "net_amount": 0.0,
        },
    ),
    "fund_flow": (
        {
            "TRADE_DATE": "2025-01-02 00:00:00",
            "PRIME_INFLOW": 7.0,
            "SUPERDEAL_INFLOW": 30.0,
            "SUPERDEAL_OUTFLOW": 10.0,
            "BIGDEAL_INFLOW": 5.0,
            "BIGDEAL_OUTFLOW": 18.0,
        },
        {
            "trade_date": DAY,
            "main_net_inflow": 7.0,
            "super_large_net_inflow": 20.0,
            "large_net_inflow": -13.0,
            "medium_net_inflow": None,
            "small_net_inflow": None,
        },
    ),
    "valuation_metrics": (
        {
            "TRADE_DATE": "2025-01-02 00:00:00",
            "PE_TTM": 10.0,
            "PB_MRQ": 1.5,
            "PS_TTM": 2.0,
            "TOTAL_MARKET_CAP": 1e10,
            "NOTLIMITED_MARKETCAP_A": 8e9,
        },
        {
            "trade_date": DAY,
            "pe_ttm": 10.0,
            "pb": 1.5,
            "ps_ttm": 2.0,
            "total_mv": 1e10,
            "float_mv": 8e9,
            "total_mv_basis": "vendor_reported",
            "float_mv_basis": "vendor_reported",
            "source": "eastmoney_datacenter",
        },
    ),
    "northbound_holdings": (
        {
            "TRADE_DATE": "2025-01-02 00:00:00",
            "MUTUAL_TYPE": "001",
            "HOLD_SHARES": "",
            "HOLD_MARKET_CAP": 200,
            "HOLD_SHARES_RATIO": "bad",
        },
        {
            "trade_date": DAY,
            "channel": "SH",
            "holding_shares": None,
            "holding_mv": 200.0,
            "holding_ratio": None,
        },
    ),
    "institutional_holdings": (
        {
            "REPORT_DATE": "2024-03-31",
            "ORG_TYPE_NAME": "基金",
            "HOULD_NUM": 120,
            "TOTALSHARES_RATIO": 8.5,
            "HOLD_VALUE": "nan",
        },
        {
            "holder_type": "fund",
            "report_period": "2024Q1",
            "holding_shares": 120.0,
            "holding_ratio": 8.5,
            "holding_mv": None,
        },
    ),
    "earnings_disclosure_schedule": (
        {
            "REPORT_DATE": "2026-06-30 00:00:00",
            "APPOINT_PUBLISH_DATE": "2026-08-20",
            "FIRST_APPOINT_DATE": None,
            "ACTUAL_PUBLISH_DATE": None,
        },
        {
            "report_period": "2026Q2",
            "scheduled_date": date(2026, 8, 20),
            "first_scheduled_date": date(2026, 8, 20),
            "actual_date": None,
        },
    ),
    "earnings_forecasts": (
        {
            "NOTICE_DATE": "2025-01-02 00:00:00",
            "REPORT_DATE": "2024-12-31 00:00:00",
            "PREDICT_FINANCE_CODE": "004",
            "PREDICT_TYPE": "预增",
            "ADD_AMP_LOWER": 13.71,
            "ADD_AMP_UPPER": None,
            "PREDICT_AMT_LOWER": 857000000,
            "PREDICT_CONTENT": "预计盈利",
        },
        {
            "ann_date": DAY,
            "period_end": date(2024, 12, 31),
            "forecast_type": "increase",
            "change_min_pct": 13.71,
            "change_max_pct": None,
            "net_profit_min": 857000000.0,
            "net_profit_max": None,
            "prior_net_profit": None,
            "first_ann_date": None,
            "summary": "预计盈利",
            "change_reason": None,
        },
    ),
    "pledge_stats": (
        {
            "TRADE_DATE": "2025-01-02 00:00:00",
            "PLEDGE_DEAL_NUM": 9,
            "REPURCHASE_UNLIMITED_BALANCE": 2438.48,
            "REPURCHASE_LIMITED_BALANCE": 0,
            "PLEDGE_RATIO": 0.13,
        },
        {
            "end_date": DAY,
            "pledge_count": 9,
            "unrestricted_pledged_shares": 24384800.0,
            "restricted_pledged_shares": 0.0,
            "total_shares": None,
            "pledge_ratio": 0.13,
        },
    ),
    "share_repurchases": (
        {
            "REPURCODE": "R1",
            "REPURPROGRESS": "001",
            "DIM_DATE": "2026-12-23 00:00:00",
            "REPURAMOUNTLIMIT": 150000000,
            "REPURPRICECAP": 22.8,
            "REPURPRICELOWER": 0,
        },
        {
            "event_id": "c869ca3c98780f2fd9ea",
            "ann_date": date(2026, 12, 23),
            "progress_date": None,
            "stage": "plan",
            "expiry_date": None,
            "shares": None,
            "amount": 150000000.0,
            "price_high": 22.8,
            "price_low": None,
        },
    ),
    "convertible_bonds": (
        {
            "SECURITY_NAME_ABBR": "圣晖转债",
            "CONVERT_STOCK_CODE": "603163",
            "PAR_VALUE": 100,
            "ISSUE_PRICE": 100,
            "ACTUAL_ISSUE_SCALE": 5.5,
            "COUPON_IR": 0.2,
            "INTEREST_RATE_EXPLAIN": "第一年0.20%、第二年0.40%。",
            "VALUE_DATE": "2026-11-23 00:00:00",
            "LISTING_DATE": "2026-12-14 00:00:00",
            "TRANSFER_START_DATE": "2027-05-28 00:00:00",
            "TRANSFER_END_DATE": "2028-11-22 00:00:00",
            "INITIAL_TRANSFER_PRICE": 66.46,
            "TRANSFER_PRICE": 66.4,
            "PUBLIC_START_DATE": "2026-11-23 00:00:00",
            "SECURITY_START_DATE": "2026-11-20 00:00:00",
        },
        {
            "name": "圣晖转债",
            "full_name": None,
            "bond_type": "convertible",
            "stock_symbol": "603163.SH",
            "exchange": "SH",
            "par_value": 100.0,
            "issue_price": 100.0,
            "issue_size": 550000000.0,
            "remaining_size": None,
            "term_years": 2.0,
            "coupon_rate": 0.2,
            "coupon_schedule": "20261123-20271122,票面利率:0.20%;20271123-20281122,票面利率:0.40%",
            "value_date": date(2026, 11, 23),
            "maturity_date": date(2028, 11, 23),
            "list_date": date(2026, 12, 14),
            "delist_date": None,
            "conversion_start_date": date(2027, 5, 28),
            "conversion_end_date": date(2028, 11, 22),
            "conversion_stop_date": None,
            "first_conversion_price": 66.46,
            "conversion_price": 66.4,
            "issue_announce_date": None,
            "issue_method": None,
            "subscription_date": date(2026, 11, 23),
            "holder_allotment_record_date": date(2026, 11, 20),
        },
    ),
    "analyst_consensus": (
        {
            "YEAR1": 2024,
            "EPS1": 50.5,
            "DEC_AIMPRICEMAX": 1900.0,
            "DEC_AIMPRICEMIN": 1700.0,
            "RATING_ORG_NUM": 12,
            "RATING_BUY_NUM": 10,
            "RATING_ADD_NUM": 10,
        },
        {
            "forecast_date": DAY,
            "forecast_year": 2024,
            "eps_forecast": 50.5,
            "pe_forecast": None,
            "target_price": 1800.0,
            "rating": "buy",
            "analyst_count": 12,
        },
    ),
    "sector_members": (
        {"BOARD_CODE": "BK0001", "BOARD_NAME": " 银行 ", "BOARD_TYPE_NEW": "2"},
        {"sector_code": "BK0001", "sector_name": "银行", "as_of_date": DAY},
    ),
    "industry_members": (
        {"BOARD_CODE": "BK0001", "BOARD_NAME": "银行", "BOARD_TYPE_NEW": "2"},
        {
            "classification_system": "eastmoney",
            "industry_code": "BK0001",
            "industry_name": "银行",
            "l1_code": "BK0001",
            "l1_name": "银行",
            "l2_code": None,
            "l2_name": None,
            "l3_code": None,
            "l3_name": None,
            "as_of_date": DAY,
        },
    ),
}
#: The day or window each report is asked for so that its sample row belongs to it.
ASKED = {
    "shareholder_counts": YEAR,
    "share_structure": YEAR,
    "institutional_holdings": (date(2024, 3, 31),),
    "earnings_disclosure_schedule": (date(2026, 6, 30),),
}


#: The one security of a sample; every other dataset is about stocks.
CODES = {"convertible_bonds": "113712.SH"}


def _row(name: str, code: str = "600519.SH", **more) -> dict:
    return {"SECUCODE": code, "SECURITY_CODE": code[:6], **SAMPLES[name][0], **more}


def _asked(name: str) -> tuple[date, ...]:
    return ASKED.get(name, (DAY,))


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr("equitylake_core.source.time.sleep", lambda _s: None)


def test_every_report_has_a_sample():
    assert set(SAMPLES) == set(em.REPORTS)


@pytest.mark.parametrize("name", sorted(em.REPORTS))
def test_a_row_is_mapped_missing_values_stay_null_and_other_securities_are_dropped(name):
    # A B share, a fund and an NEEQ name are listed too; the last row repeats the first.
    own = CODES.get(name, "600519.SH")
    codes = sorted(["510050.SH", own, own, "834948.NQ", "900901.SH"])
    rows = [_row(name, code) for code in codes]
    client = Datacenter(rows)
    frame = em.fetch(name, *_asked(name), client=client)
    assert frame.to_dicts() == [{"symbol": own, **SAMPLES[name][1]}]
    assert f"reportName={em.REPORTS[name].report}&" in client.urls[0]


@pytest.mark.parametrize("name", sorted(em.REPORTS))
def test_the_stored_columns_and_key_exist_in_the_dataset(name):
    stored = set(DATASET_SCHEMAS[name])
    mapped = set(SAMPLES[name][1]) | {"symbol"}
    assert mapped <= stored
    assert set(em.REPORTS[name].key) <= set(em.REPORTS[name].columns)


@pytest.mark.parametrize("name", sorted(em.REPORTS))
def test_an_empty_report_is_an_empty_frame_with_its_columns(name):
    frame = em.fetch(name, *_asked(name), client=Datacenter([]))
    assert frame.is_empty() and "symbol" in frame.columns


@pytest.mark.parametrize(
    "name", sorted(n for n, spec in em.REPORTS.items() if spec.dates or spec.stamped)
)
def test_an_answer_with_no_row_of_the_asked_date_is_refused(name):
    spec = em.REPORTS[name]
    column = spec.stamped or spec.dates.get("") or spec.dates[sh.CHANGE_DATE]
    other = _row(name, **{column: "2019-12-31 00:00:00"})
    with pytest.raises(RuntimeError, match=f"no {column} row for"):
        em.fetch(name, *_asked(name), client=Datacenter([other]))
    # One stray row among good ones is dropped, not fatal.
    frame = em.fetch(name, *_asked(name), client=Datacenter([_row(name, "600518.SH"), other]))
    assert frame["symbol"].to_list() == ["600518.SH"]


def test_a_day_is_asked_with_an_equality_and_sorted_by_code():
    client = Datacenter([])
    em.fetch("margin_trading", DAY, client=client)
    em.fetch("dragon_tiger", DAY, client=client)
    assert client.filters() == ["(DATE='2025-01-02')", "(TRADE_DATE='2025-01-02')"]
    assert "sortColumns=SECUCODE&sortTypes=1" in client.urls[0]
    assert "sortColumns=SECUCODE,EXPLANATION&sortTypes=1,1" in client.urls[1]


def test_a_window_is_swept_by_change_date_or_notice_date():
    client = Datacenter([])
    em.fetch("share_structure", *YEAR, client=client)
    em.fetch("share_structure", *YEAR, by=sh.NOTICE_DATE, client=client)
    em.fetch("share_structure", *YEAR, client=client, symbols=["603014.SH", "600601.SH"])
    changed, noticed, named = client.filters()
    assert changed == "(END_DATE>='2025-01-01')(END_DATE<='2025-12-31')"
    assert noticed == "(NOTICE_DATE>='2025-01-01')(NOTICE_DATE<='2025-12-31')"
    assert named == changed + '(SECUCODE in ("600601.SH","603014.SH"))'


def test_forecasts_ask_for_the_parents_net_profit_alone():
    client = Datacenter([])
    em.fetch("earnings_forecasts", *YEAR, client=client)
    assert client.filters()[0].endswith("(NOTICE_DATE<='2025-12-31')(PREDICT_FINANCE_CODE=\"004\")")


def test_a_plan_becomes_its_proposal_approval_and_latest_notice():
    done = {
        "REPURPROGRESS": "006",
        "SHMRSLTNOTICEDATE": "2026-12-24",
        "NOTICEDATE": "2026-12-25",
        "REPURNUM": 500,
        "REPURAMOUNT": 9000,
        "REPURPRICECAP1": 19.0,
        "REPURPRICELOWER1": 17.5,
    }

    def events(**more):
        client = Datacenter([_row("share_repurchases", **{**done, **more})])
        return em.fetch("share_repurchases", DAY, client=client)

    kept = ["stage", "ann_date", "shares", "amount", "price_high", "price_low"]
    assert events().select(kept).rows() == [
        ("plan", date(2026, 12, 23), None, 150000000.0, 22.8, None),
        # The meeting's own amount is not in the report.
        ("approved", date(2026, 12, 24), None, None, 22.8, None),
        ("completed", date(2026, 12, 25), 500.0, 9000.0, 19.0, 17.5),
    ]
    # A corrected amount is the same event; a later notice is another one.
    first, corrected = events(), events(REPURAMOUNT=9001)
    assert first["event_id"].to_list() == corrected["event_id"].to_list()
    later = events(NOTICEDATE="2026-12-26")
    assert set(first["event_id"]) & set(later["event_id"]) == set(first["event_id"][:2])


def test_a_bonds_rewritten_dates_are_not_taken_and_its_price_is_asked_as_a_quote():
    rows = [
        # Redeemed early: the report moves the last conversion day; the term stays.
        _row(
            "convertible_bonds",
            "113042.SH",
            DELIST_DATE="2027-01-25",
            TRANSFER_END_DATE="2027-01-20",
            TRANSFER_PRICE=None,
        ),
        _row("convertible_bonds", "113714.SH", INTEREST_RATE_EXPLAIN="见公告"),
        _row("convertible_bonds", "115003.SZ"),
        _row("convertible_bonds", "126006.SH"),
    ]
    client = Datacenter(rows)
    bonds = em.fetch("convertible_bonds", DAY, client=client)
    kept = ["symbol", "term_years", "maturity_date", "conversion_end_date"]
    assert bonds.select(kept).rows() == [
        ("113042.SH", 2.0, date(2028, 11, 23), None),
        ("113714.SH", None, None, date(2028, 11, 22)),
    ]
    assert "&quoteColumns=f235~10~SECURITY_CODE~TRANSFER_PRICE" in client.urls[0]


def test_undated_holder_counts_are_dropped_from_pit_data():
    rows = [_row("shareholder_counts"), _row("shareholder_counts", "600520.SH", NOTICE_DATE=None)]
    frame = em.fetch("shareholder_counts", *YEAR, client=Datacenter(rows))
    assert frame["symbol"].to_list() == ["600519.SH"]


def test_the_two_market_wide_reports_ask_for_large_pages():
    client = Datacenter([])
    for name in ("sector_members", "valuation_metrics", "margin_trading"):
        em.fetch(name, DAY, client=client)
    sizes = [url.split("pageSize=")[1].split("&")[0] for url in client.urls]
    assert sizes == ["5000", "5000", "500"]


def test_region_boards_are_not_sectors():
    rows = [_row("sector_members", BOARD_TYPE_NEW=kind, BOARD_CODE=f"BK{kind}") for kind in "1234"]
    frame = em.fetch("sector_members", DAY, client=Datacenter(rows))
    assert frame["sector_code"].to_list() == ["BK2", "BK3", "BK4"]


def test_northbound_legs_are_told_apart_and_the_total_is_dropped():
    labels = {"001": "SH", 1: "SH", "沪股通": "SH", "003": "SZ", "深股通": "SZ", "005": None}
    assert {k: em.northbound_channel({"MUTUAL_TYPE": k}) for k in labels} == labels
    assert em.northbound_channel({}) is None


def test_consensus_integers_and_targets_are_not_guessed():
    odd = {"YEAR1": "2024.5", "RATING_ORG_NUM": -1.5, "DEC_AIMPRICEMAX": None}
    row = em.fetch(
        "analyst_consensus", DAY, client=Datacenter([_row("analyst_consensus", **odd)])
    ).row(0, named=True)
    assert row["forecast_year"] is None and row["analyst_count"] is None
    assert row["target_price"] == 1700.0


def test_fund_flow_is_not_read_while_the_session_is_open(monkeypatch):
    client = Datacenter([])
    # 2025-01-02 (Thursday) 14:00 Beijing.
    now = datetime(2025, 1, 2, 6, 0, tzinfo=timezone.utc)
    from cnequity.domain import market_time

    closed, today = market_time.last_closed_session, market_time.shanghai_today
    monkeypatch.setattr(market_time, "last_closed_session", lambda: closed(now))
    monkeypatch.setattr(market_time, "shanghai_today", lambda: today(now))
    with pytest.raises(RuntimeError, match="not final"):
        em.fetch("fund_flow", DAY, client=client)
    assert client.urls == []


# --- failures -----------------------------------------------------------------------


def test_pages_before_a_failure_are_kept_only_when_progress_is_asked_for():
    page = [_row("share_structure", f"{600000 + i:06d}.SH") for i in range(500)]
    progress = sh.ShareholderProgress()
    client = Datacenter(page, "busy", count=1000)
    frame = em.fetch("share_structure", *YEAR, client=client, progress=progress)
    assert frame.height == 500
    assert (progress.failed_report, progress.valid_pages) == ("RPT_F10_EH_EQUITY", 1)
    # A busy page is asked again under the sweep's patience before it fails.
    assert len(client.urls) == 1 + sh.ATTEMPTS
    with pytest.raises(EastMoneyDatacenterError, match="RPT_F10_EH_EQUITY"):
        em.fetch("share_structure", *YEAR, client=Datacenter(page, "busy", count=1000))
    with pytest.raises(EastMoneyDatacenterError):
        em.fetch(
            "share_structure", *YEAR, client=Datacenter("busy"), progress=sh.ShareholderProgress()
        )


def test_a_dead_route_is_raised_as_it_is_and_not_asked_again():
    import httpx

    from cnequity.sources.eastmoney_dc import RouteDown

    client = Datacenter(httpx.ConnectError("refused"))
    with pytest.raises(RouteDown):
        em.fetch("margin_trading", DAY, client=client, progress=sh.ShareholderProgress())
    assert len(client.urls) == 1


def test_a_short_middle_page_or_too_many_rows_fails_the_day():
    row = _row("margin_trading")
    with pytest.raises(EastMoneyDatacenterError, match="page 1/3 returned 1 rows"):
        em.fetch("margin_trading", DAY, client=Datacenter([row], [], [], count=1001))
    two = [row, _row("margin_trading", "600520.SH")]
    with pytest.raises(EastMoneyDatacenterError, match="more than the declared 1"):
        em.fetch("margin_trading", DAY, client=Datacenter(two, count=1))


def test_busy_through_every_attempt_trips_the_breaker_and_throttling_cools_the_source(monkeypatch):
    from cnequity.sources import eastmoney_dc
    from equitylake_core.http_policy import SourceCoolingDown

    tripped, refused = [], []
    monkeypatch.setattr(
        "cnequity.sources.eastmoney_host_guard.trip",
        lambda config, url, reason: tripped.append(reason),
    )
    monkeypatch.setattr(
        eastmoney_dc,
        "record_business_refusal",
        lambda config, source, kind: refused.append((source, kind)),
    )
    client = Datacenter("busy")
    with pytest.raises(EastMoneyDatacenterError, match="busy"):
        em.fetch("margin_trading", DAY, client=client)
    assert len(client.urls) == sh.ATTEMPTS and len(tripped) == 1

    client = Datacenter("请求过于频繁，请稍后再试")
    with pytest.raises(SourceCoolingDown):
        em.fetch("margin_trading", DAY, client=client)
    assert refused == [("eastmoney_dc", "rate_limited")] and len(client.urls) == 1


def test_a_client_the_reader_opened_is_closed_when_parsing_fails(monkeypatch):
    closed = []

    class Client:
        def __init__(self, **kwargs):
            pass

        def close(self):
            closed.append(True)

    monkeypatch.setattr(em, "EastMoneyClient", Client)
    monkeypatch.setattr(em, "read_window", lambda *a, **k: [object()])
    with pytest.raises(AttributeError):
        em.fetch("sector_members", DAY)
    with pytest.raises(AttributeError):
        em.fetch_quarters("northbound_holdings", DAY)
    assert closed == [True, True]


# --- quarters -----------------------------------------------------------------------


def test_a_daily_run_reads_the_moving_quarters_and_the_owed_ones():
    client = Datacenter([])
    em.fetch_quarters("northbound_holdings", date(2026, 11, 28), client=client)
    assert client.filters() == ["(TRADE_DATE='2026-09-30')", "(TRADE_DATE='2026-06-30')"]
    client = Datacenter([])
    owed = [date(2024, 6, 30), date(2026, 9, 30)]
    em.fetch_quarters("institutional_holdings", date(2026, 11, 28), owed=owed, client=client)
    assert client.filters()[2:] == ["(REPORT_DATE='2024-06-30')"]
    # The next period's timetable appears around its period end.
    moving = em.quarters("earnings_disclosure_schedule", date(2026, 7, 16), backfill=False)
    assert moving == [date(2026, 3, 31), date(2026, 6, 30), date(2026, 9, 30)]


def test_a_backfill_reads_from_the_first_year_with_rows_and_never_ahead(tmp_path):
    floors = {
        "northbound_holdings": date(2016, 3, 31),
        "institutional_holdings": date(2001, 3, 31),
        "earnings_disclosure_schedule": date(2006, 3, 31),
    }
    config = Config(data_root=tmp_path / "data")
    for name, floor in floors.items():
        asked = em.quarters(name, date(2026, 7, 16), backfill=True, config=config)
        assert (asked[-1], asked[0]) == (floor, date(2026, 6, 30))
    set_backfill(config, active=True, start=date(2024, 1, 1), end=date(2024, 6, 30))
    for name in floors:
        assert em.quarters(name, date(2026, 7, 16), backfill=True, config=config) == [
            date(2024, 6, 30),
            date(2024, 3, 31),
        ]


# --- archive ------------------------------------------------------------------------


def _answers(config: Config, name: str) -> dict[str, list[bytes]]:
    archive = RawPayloadArchive(config.meta_root, enabled=True, datasets=[name])
    answers: dict[str, list[bytes]] = {}
    for record in archive.captures(name, "eastmoney", since=datetime.now(timezone.utc).date()):
        answers.setdefault(str(record.key), []).append(archive.read(record))
    return answers


@pytest.mark.parametrize(
    ("name", "scope"),
    [
        ("sector_members", "snapshot:2025-01-02"),
        ("industry_members", "snapshot:2025-01-02"),
        ("analyst_consensus", "snapshot:2025-01-02"),
        ("fund_flow", "daily:2025-01-02"),
    ],
)
def test_a_snapshot_keeps_its_answers_and_replays_to_the_same_rows(tmp_path, name, scope):
    config = Config(data_root=tmp_path / "data")
    # Nested boards, as EastMoney's are: size is what tells the levels apart.
    boards = {1: lambda n: 0, 2: lambda n: n // 15, 3: lambda n: n // 5}
    rows = [
        _row(name, f"{600000 + n:06d}.SH", BOARD_CODE=f"BK{level}{pick(n):03d}")
        for n in range(30)
        for level, pick in (boards.items() if name.endswith("members") else [(1, boards[1])])
    ]
    fetched = em.fetch(name, DAY, client=Datacenter(rows), config=config, run_id="run-1")
    assert fetched.height == (90 if name == "sector_members" else 30)
    assert verify_raw_archive(config, name, "run-1", source="eastmoney", request_scope=scope)
    assert em.replay(name, DAY, _answers(config, name)).equals(fetched)


def test_a_runs_days_share_one_capture_and_replay_one_by_one(tmp_path):
    config = Config(data_root=tmp_path / "data", margin_trading_source="eastmoney")
    capture = em.open_capture(config, "margin_trading", "run-1", "daily:2025-01-02")
    days = [DAY, date(2025, 1, 3)]
    first = [_row("margin_trading", f"{600000 + n:06d}.SH", RZYE=n) for n in range(500)]
    fetched = [
        em.fetch(
            "margin_trading",
            day,
            client=Datacenter(
                [{**row, "DATE": f"{day} 00:00:00"} for row in first],
                [_row("margin_trading", "688001.SH", DATE=f"{day} 00:00:00")],
            ),
            config=config,
            archive_context=capture,
        )
        for day in days
    ]
    assert [frame.height for frame in fetched] == [501, 501]
    evidence = verify_raw_archive(
        config, "margin_trading", "run-1", source="eastmoney", request_scope="daily:2025-01-02"
    )
    assert len(evidence.observation_ids) == 4
    answers = _answers(config, "margin_trading")
    for day, frame in zip(days, fetched, strict=True):
        assert em.replay("margin_trading", day, answers).equals(frame)


def test_nothing_is_captured_without_a_run_or_when_the_dataset_is_not_archived(tmp_path):
    config = Config(data_root=tmp_path / "data")
    assert em.open_capture(config, "sector_members", None, "s") is None
    assert em.open_capture(None, "sector_members", "run-1", "s") is None
    assert not config.should_archive_raw("block_trades")
    assert em.open_capture(config, "block_trades", "run-1", "s") is None


def test_a_reader_is_the_quarterly_one_only_for_a_quarterly_report():
    client = Datacenter([])
    em.reader("northbound_holdings")(date(2026, 11, 28), client=client)
    em.reader("block_trades")(DAY, client=client)
    assert len(client.urls) == 3
    assert isinstance(em.reader("block_trades")(DAY, client=client), pl.DataFrame)


def test_the_daily_margin_step_archives_every_page_under_one_capture(tmp_path, monkeypatch):
    from tests.coverage_fakes import covered

    import cnequity.steps  # noqa: F401
    from cnequity.steps import capital

    day = date(2024, 6, 28)
    covered(monkeypatch, "margin_trading", date(2024, 6, 27))
    config = Config(data_root=tmp_path / "data", margin_trading_source="eastmoney")
    config.staging_root.mkdir(parents=True)
    codes = [f"{n:06d}.SZ" for n in range(1, 301)] + [f"{600000 + n}.SH" for n in range(300)]
    rows = [_row("margin_trading", code, DATE=f"{day} 00:00:00") for code in codes]
    monkeypatch.setattr(em, "EastMoneyClient", lambda **kw: Datacenter(rows[:500], rows[500:]))

    result = capital.step_margin_trading(config, day, "run-archive", {})

    assert result["rows_written"] == 600
    assert len(list(config.staging_root.glob("margin_trading/**/*.parquet"))) == 1
    assert sorted(_answers(config, "margin_trading")) == [
        "margin_trading:2024-06-28:p1",
        "margin_trading:2024-06-28:p2",
    ]


def test_board_levels_do_not_depend_on_row_order():
    """Two boards of one size and suffix: the smaller code comes first, every time."""
    from cnequity.domain.industry_levels import em_member_levels

    rows = [
        {"symbol": f"{n:06d}.SZ", "board_code": code, "board_name": code}
        for n in range(40)
        for code in (("BK1", "BK2") if n % 2 else ("BK3", "BK4"))
    ]
    levels = em_member_levels(pl.DataFrame(rows))
    assert levels.equals(em_member_levels(pl.DataFrame(rows[::-1])))
    assert set(levels["l1_code"]) == {"BK1", "BK3"}
