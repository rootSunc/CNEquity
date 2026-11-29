from datetime import date

import polars as pl
import pytest

import cnequity.steps  # noqa: F401
from cnequity.config import Config
from cnequity.datasets.financial_statement_items.eastmoney_legacy import (
    fetch_financial_statement_items,
)
from cnequity.datasets.index_constituents.eastmoney import fetch_index_constituents
from cnequity.datasets.industry_members.eastmoney import fetch_industry_members
from cnequity.datasets.sector_members.source import fetch_sector_members
from cnequity.domain.schemas import validate_dataframe
from cnequity.query import load


@pytest.fixture(autouse=True)
def current_index_snapshot(monkeypatch):
    monkeypatch.setattr(
        "cnequity.datasets.index_constituents.eastmoney.last_closed_session",
        lambda: date(2024, 6, 28),
    )


class FakeDatacenterClient:
    def __init__(self, batches: dict[str, list[dict]]):
        self.batches = batches

    def get(self, url, **kwargs):
        class Resp:
            status_code = 200

            def __init__(self, data):
                self._data = data

            def raise_for_status(self):
                return None

            def json(self):
                return {"success": True, "result": {"data": self._data}}

            @property
            def content(self):
                import json

                return json.dumps(self.json()).encode()

        for key, rows in self.batches.items():
            if key in url:
                return Resp(rows)
        return Resp([])

    def close(self):
        return None


def test_financial_statement_items_parses_notice_date():
    client = FakeDatacenterClient(
        {
            "RPT_LICO_FN_CPD": [
                {
                    "SECURITY_CODE": "600519",
                    "SECUCODE": "600519.SH",
                    "REPORTDATE": "2024-03-31",
                    "NOTICE_DATE": "2024-04-28",
                    "TOTAL_OPERATE_INCOME": 100.0,
                    "WEIGHTAVG_ROE": 0.25,
                }
            ]
        }
    )
    df = fetch_financial_statement_items(date(2024, 4, 28), client=client)  # type: ignore[arg-type]
    assert df.height >= 2
    assert set(df["item_code"].to_list()) >= {"revenue", "roe"}
    assert df["announce_date"][0] == date(2024, 4, 28)
    assert df["report_period"][0] == "2024Q1"


def test_financial_statement_items_drops_non_a_share():
    """NEEQ (.NQ) rows dominate same-day announcements; they must be filtered out."""
    client = FakeDatacenterClient(
        {
            "RPT_LICO_FN_CPD": [
                # Ascending SECUCODE, as the datacenter serves the sorted query.
                {
                    "SECURITY_CODE": "000001",
                    "SECUCODE": "000001.SZ",
                    "REPORTDATE": "2024-03-31",
                    "NOTICE_DATE": "2024-04-28",
                    "TOTAL_OPERATE_INCOME": 200.0,
                },
                {
                    "SECURITY_CODE": "834948",
                    "SECUCODE": "834948.NQ",
                    "REPORTDATE": "2024-03-31",
                    "NOTICE_DATE": "2024-04-28",
                    "TOTAL_OPERATE_INCOME": 100.0,
                },
            ]
        }
    )
    df = fetch_financial_statement_items(date(2024, 4, 28), client=client)  # type: ignore[arg-type]
    assert set(df["symbol"].to_list()) == {"000001.SZ"}


def test_financial_statement_items_backfill_walks_report_periods():
    from cnequity.datasets.financial_statement_items.eastmoney_legacy import _report_period_dates

    periods = _report_period_dates(date(2026, 7, 7))
    assert "2001-03-31" in periods
    assert "2016-03-31" in periods
    assert "2026-03-31" in periods
    assert "2026-09-30" not in periods  # future quarter excluded
    assert periods == sorted(periods, reverse=True)


def test_financial_statement_items_backfill_walk_honors_start_end():
    from cnequity.datasets.financial_statement_items.eastmoney_legacy import _report_period_dates

    periods = _report_period_dates(
        date(2026, 7, 7),
        start=date(2010, 1, 1),
        end=date(2010, 12, 31),
    )
    assert periods[0] == "2010-12-31"
    assert periods[-1] == "2010-03-31"
    assert all(p.startswith("2010-") for p in periods)
    assert (
        _report_period_dates(date(2026, 7, 7), start=date(2027, 1, 1), end=date(2027, 6, 30)) == []
    )


def test_index_constituents_schema():
    raw = pl.DataFrame(
        {
            "index_symbol": ["000300.SH"],
            "symbol": ["600519.SH"],
            "as_of_date": [date(2024, 6, 28)],
            "weight": [0.05],
            "source": ["eastmoney"],
            "data_version": ["v1"],
            "fetched_at": ["2024-06-28T00:00:00+00:00"],
        }
    )
    out = validate_dataframe(raw, "index_constituents")
    assert out.height == 1


def test_index_constituents_fetch():
    client = FakeDatacenterClient(
        {
            "RPT_INDEX_CONSTITUENT": [
                {
                    "INDEX_CODE": "000300",
                    "SECUCODE": "600519.SH",
                    "SECURITY_CODE": "600519",
                    "TRADE_DATE": "2024-06-28",
                }
            ]
        }
    )
    df = fetch_index_constituents(date(2024, 6, 28), indices=["000300.SH"], client=client)  # type: ignore[arg-type]
    assert df.height == 1
    assert df["index_symbol"][0] == "000300.SH"
    assert df["symbol"][0] == "600519.SH"
    assert df["weight"].dtype == pl.Float64
    assert df["weight"][0] is None


def test_index_snapshot_cannot_be_backdated():
    from cnequity.orchestrator.outcomes import SourceUnavailableError

    with pytest.raises(SourceUnavailableError, match="survivorship bias"):
        fetch_index_constituents(date(2024, 6, 27), client=FakeDatacenterClient({}))


def test_index_adapter_can_be_imported_without_initializing_steps(tmp_path):
    import subprocess
    import sys

    subprocess.run(
        [
            sys.executable,
            "-c",
            "from cnequity.datasets.index_constituents.eastmoney import fetch_index_constituents; assert fetch_index_constituents",
        ],
        cwd=tmp_path,
        check=True,
        capture_output=True,
    )


@pytest.mark.parametrize(
    ("module_name", "fetcher", "reader"),
    [
        ("cnequity.datasets.sector_members.source", fetch_sector_members, "read_window"),
        ("cnequity.datasets.industry_members.eastmoney", fetch_industry_members, "read_window"),
    ],
)
def test_membership_adapters_close_owned_client_when_parsing_fails(
    monkeypatch, module_name, fetcher, reader
):
    created = []

    class _Client:
        def __init__(self):
            self.closed = False

        def close(self):
            self.closed = True

    def _factory(**kwargs):
        client = _Client()
        created.append(client)
        return client

    monkeypatch.setattr(f"{module_name}.EastMoneyClient", _factory)
    monkeypatch.setattr(
        f"{module_name}.{reader}",
        lambda *args, **kwargs: [object()],
    )
    with pytest.raises(AttributeError, match="get"):
        fetcher(date(2024, 6, 28))
    assert created[0].closed is True


def test_index_constituents_carries_forward_member_effective_dates():
    client = FakeDatacenterClient(
        {
            "RPT_INDEX_CONSTITUENT": [
                {
                    "INDEX_CODE": "000300",
                    "SECUCODE": "600519.SH",
                    "SECURITY_CODE": "600519",
                    "TRADE_DATE": "2024-06-27",
                }
            ]
        }
    )

    df = fetch_index_constituents(
        date(2024, 6, 28),
        indices=["000300.SH"],
        client=client,  # type: ignore[arg-type]
    )
    assert df["as_of_date"].to_list() == [date(2024, 6, 28)]


def test_index_constituents_rejects_preannounced_future_membership():
    client = FakeDatacenterClient(
        {
            "RPT_INDEX_CONSTITUENT": [
                {
                    "INDEX_CODE": "000300",
                    "SECUCODE": "000001.SZ",
                    "SECURITY_CODE": "000001",
                    "TRADE_DATE": "2024-07-01",
                },
                {
                    "INDEX_CODE": "000300",
                    "SECUCODE": "000002.SZ",
                    "SECURITY_CODE": "000002",
                    "TRADE_DATE": "",
                },
                {
                    "INDEX_CODE": "000300",
                    "SECUCODE": "600519.SH",
                    "SECURITY_CODE": "600519",
                    "TRADE_DATE": "2024-01-10",
                },
            ]
        }
    )

    from cnequity.orchestrator.outcomes import SourceUnavailableError

    with pytest.raises(SourceUnavailableError, match="future adjustment"):
        fetch_index_constituents(
            date(2024, 6, 28),
            indices=["000300.SH"],
            client=client,
        )


def test_index_constituents_rejects_an_empty_requested_index():
    with pytest.raises(RuntimeError, match="000300.SH"):
        fetch_index_constituents(
            date(2024, 6, 28), indices=["000300.SH"], client=FakeDatacenterClient({})
        )


def test_index_constituents_explicit_empty_selection_is_a_noop():
    class _Client:
        def get(self, url, **kwargs):
            raise AssertionError("empty index selection must not fetch the default universe")

        def close(self):
            return None

    out = fetch_index_constituents(date(2024, 6, 28), indices=[], client=_Client())
    assert out.is_empty()


def test_industry_members_fetch():
    client = FakeDatacenterClient(
        {
            "RPT_BOARD_CONSTITUENT": [
                {
                    "SECUCODE": "600519.SH",
                    "SECURITY_CODE": "600519",
                    "BOARD_CODE": "3405",
                    "BOARD_NAME": "白酒",
                    "BOARD_TYPE_NEW": "2",
                }
            ]
        }
    )
    df = fetch_industry_members(date(2024, 6, 28), client=client)  # type: ignore[arg-type]
    assert df.height == 1
    assert df["industry_name"][0] == "白酒"


def test_sector_members_dedupes_and_skips_missing_board_keys():
    client = FakeDatacenterClient(
        {
            "RPT_BOARD_CONSTITUENT": [
                {
                    "SECUCODE": "600519.SH",
                    "SECURITY_CODE": "600519",
                    "BOARD_CODE": "BK0001",
                    "BOARD_NAME": "白酒",
                    "BOARD_TYPE_NEW": "3",
                },
                {
                    "SECUCODE": "600519.SH",
                    "SECURITY_CODE": "600519",
                    "BOARD_CODE": "BK0001",
                    "BOARD_NAME": "白酒",
                    "BOARD_TYPE_NEW": "3",
                },
                {
                    "SECUCODE": "600519.SH",
                    "SECURITY_CODE": "600519",
                    "BOARD_CODE": "",
                    "BOARD_NAME": "缺少代码",
                    "BOARD_TYPE_NEW": "3",
                },
            ]
        }
    )
    df = fetch_sector_members(date(2024, 6, 28), client=client)  # type: ignore[arg-type]
    assert df.height == 1
    assert df["sector_code"].to_list() == ["BK0001"]


@pytest.fixture
def lake(tmp_path):
    root = tmp_path / "data"
    curated = root / "curated"
    fsi = curated / "financial_statement_items" / "report_period=2024Q1"
    fsi.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["600519.SH", "600519.SH"],
            "report_period": ["2024Q1", "2024Q1"],
            "statement_type": ["indicator", "indicator"],
            "item_code": ["roe", "revenue"],
            "item_value": [0.25, 100.0],
            "announce_date": [date(2024, 4, 28), date(2024, 5, 15)],
            "source": ["eastmoney", "eastmoney"],
            "data_version": ["v1", "v1"],
            "fetched_at": ["2024-04-28T00:00:00+00:00", "2024-05-15T00:00:00+00:00"],
        }
    ).write_parquet(fsi / "part-0.parquet")
    return Config(data_root=root)


def test_load_financial_statement_items_by_as_of(lake):
    df = load("financial_statement_items", as_of="2024-04-30", items=["roe"], config=lake)
    assert df.height == 1
    assert df["item_code"][0] == "roe"


def test_industry_members_is_one_sorted_query_in_large_pages():
    from urllib.parse import parse_qs, urlparse

    queries = []

    class _Recorder(FakeDatacenterClient):
        def get(self, url, **kwargs):
            queries.append({k: v[0] for k, v in parse_qs(urlparse(url).query).items()})
            return super().get(url, **kwargs)

    fetch_industry_members(date(2024, 6, 28), client=_Recorder({}))  # type: ignore[arg-type]
    (query,) = queries
    assert query["filter"] == '(BOARD_TYPE_NEW="2")'
    # Three industry boards per stock: the board code orders a stock's rows.
    assert (query["sortColumns"], query["sortTypes"]) == ("SECUCODE,BOARD_CODE", "1,1")
    assert query["pageSize"] == "5000"


def test_index_constituents_is_one_sorted_query_per_index_in_large_pages():
    from urllib.parse import parse_qs, urlparse

    queries = []
    row = {
        "INDEX_CODE": "000300",
        "SECUCODE": "600519.SH",
        "SECURITY_CODE": "600519",
        "TRADE_DATE": "2024-01-10",
    }

    class _Recorder(FakeDatacenterClient):
        def get(self, url, **kwargs):
            queries.append({k: v[0] for k, v in parse_qs(urlparse(url).query).items()})
            return super().get(url, **kwargs)

    fetch_index_constituents(
        date(2024, 6, 28),
        indices=["000300.SH"],
        client=_Recorder({"RPT_INDEX_CONSTITUENT": [row]}),  # type: ignore[arg-type]
    )
    (query,) = queries
    assert query["filter"] == '(INDEX_CODE="000300")'
    assert (query["sortColumns"], query["sortTypes"]) == ("SECUCODE", "1")
    assert query["pageSize"] == "5000"
