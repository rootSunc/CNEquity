from datetime import date

import polars as pl
import pytest
from tests.coverage_fakes import covered
from tests.macro_fakes import DatacenterReply, fake_safe, fake_sina

import cnequity.steps  # noqa: F401
from cnequity.config import Config
from cnequity.datasets.macro_indicators import source as indicators
from cnequity.datasets.macro_indicators.source import fetch_macro_indicators
from cnequity.datasets.share_unlock_schedule.source import fetch_share_unlock_schedule
from cnequity.derive.market_breadth import compute_market_breadth
from cnequity.domain.schemas import validate_dataframe
from cnequity.query import load


@pytest.fixture(autouse=True)
def _no_live_usdcnh(monkeypatch):
    fake_sina(monkeypatch)
    fake_safe(monkeypatch)


class FakeDatacenterClient:
    def __init__(self, batches: dict[str, list[dict]]):
        self.batches = batches
        self.closed = False

    def get(self, url, **kwargs):
        for key, rows in self.batches.items():
            if key in url:
                if isinstance(rows, dict):
                    return DatacenterReply(rows)
                return DatacenterReply({"success": True, "result": {"data": rows}})
        return DatacenterReply({"success": True, "result": {"data": []}})

    def close(self):
        self.closed = True


class FakeCninfoClient:
    def __init__(self, announcements: list[dict]):
        self.announcements = announcements

    def post(self, url, data=None, **kwargs):
        class Resp:
            def __init__(self, payload):
                self._payload = payload

            def raise_for_status(self):
                return None

            def json(self):
                return self._payload

        return Resp(
            {
                "announcements": self.announcements,
                "hasMore": False,
            }
        )

    def close(self):
        return None


@pytest.fixture(autouse=True)
def _no_household_deposits(monkeypatch):
    """Keep tests hermetic: 住户存款 walks the PBOC site."""
    monkeypatch.setattr(indicators, "_household_deposits_rows", lambda _td, **_kwargs: [])


def _no_social_financing(monkeypatch):
    """Keep tests hermetic — 社融 is a live MOFCOM call."""
    from cnequity.datasets.macro_indicators import source as macro_indicators

    monkeypatch.setattr(
        macro_indicators, "_social_financing_rows", lambda _td, config=None, **_kwargs: []
    )


def test_macro_indicators_parses_treasury_and_shibor(monkeypatch):
    _no_social_financing(monkeypatch)
    client = FakeDatacenterClient(
        {
            "RPTA_WEB_TREASURYYIELD": [{"SOLAR_DATE": "2024-06-28", "EMM00166466": 2.25}],
            "RPT_IMP_INTRESTRATEN": [
                {"REPORT_DATE": "2024-06-28", "INDICATOR_ID": "203", "IR_RATE": 1.85}
            ],
            "RPTA_WEB_RATE": [{"TRADE_DATE": "2024-06-28", "LPR1Y": 3.45}],
        }
    )
    df = fetch_macro_indicators(date(2024, 6, 28), client=client)  # type: ignore[arg-type]
    ids = set(df["indicator_id"].to_list())
    assert {"cnbond_yield_10y", "shibor_3m"}.issubset(ids)
    out = validate_dataframe(
        df.with_columns(
            source=pl.lit("eastmoney"),
            data_version=pl.lit("v1"),
            fetched_at=pl.lit("2024-06-28T00:00:00+00:00"),
        ),
        "macro_indicators",
    )
    assert out["obs_date"][0] == date(2024, 6, 28)


def test_macro_indicators_files_every_shibor_tenor(monkeypatch):
    _no_social_financing(monkeypatch)
    client = FakeDatacenterClient(
        {
            "RPT_IMP_INTRESTRATEN": [
                {"REPORT_DATE": "2024-06-28", "INDICATOR_ID": code, "IR_RATE": 1.0 + i / 10}
                for i, code in enumerate(indicators.SHIBOR_TENORS)
            ]
            # A code the map does not know is not filed under any tenor.
            + [{"REPORT_DATE": "2024-06-28", "INDICATOR_ID": "999", "IR_RATE": 9.9}],
        }
    )
    df = fetch_macro_indicators(date(2024, 6, 28), client=client)  # type: ignore[arg-type]
    shibor = df.filter(pl.col("indicator_id").str.starts_with("shibor_"))
    assert dict(shibor.select("indicator_id", "value").iter_rows()) == {
        tenor: 1.0 + i / 10 for i, tenor in enumerate(indicators.SHIBOR_TENORS.values())
    }


def test_macro_indicators_skips_nonfinite_source_values(monkeypatch):
    _no_social_financing(monkeypatch)
    client = FakeDatacenterClient(
        {
            "RPTA_WEB_TREASURYYIELD": [
                {"SOLAR_DATE": "2024-06-28", "EMM00166466": "nan"},
                {"SOLAR_DATE": "2024-06-28", "EMM00166466": 2.25},
                {"SOLAR_DATE": None, "EMM00166466": 2.5},
                {"SOLAR_DATE": "2024-06-27", "EMM00166466": 2.75},
            ],
            "RPT_IMP_INTRESTRATEN": [
                {"REPORT_DATE": "2024-06-28", "INDICATOR_ID": "203", "IR_RATE": "inf"}
            ],
            "RPTA_WEB_RATE": [{"TRADE_DATE": "2024-06-28", "LPR1Y": "-inf"}],
        }
    )
    df = fetch_macro_indicators(date(2024, 6, 28), client=client)  # type: ignore[arg-type]
    assert df.filter(pl.col("indicator_id") == "cnbond_yield_10y").height == 1
    assert df.filter(pl.col("indicator_id") == "shibor_3m").is_empty()
    assert df.filter(pl.col("indicator_id") == "lpr_1y").is_empty()


def test_macro_indicators_rejects_empty_fetch(monkeypatch, tmp_path):
    from cnequity.steps import macro_risk

    cfg = Config(data_root=tmp_path / "data")
    cfg.staging_root.mkdir(parents=True)
    covered(monkeypatch, "macro_indicators", date(2024, 6, 27))
    monkeypatch.setattr(
        macro_risk,
        "fetch_macro_indicators",
        lambda *_args, **_kwargs: pl.DataFrame(),
    )
    monkeypatch.setattr(macro_risk, "fetch_daily_rates_range", lambda *_a, **_k: pl.DataFrame())
    with pytest.raises(RuntimeError, match="macro_indicators: no rows returned"):
        macro_risk.step_macro_indicators(cfg, date(2024, 6, 28), "run-empty", {})


def _only_treasury(start, end, *, client=None, config=None):
    """A range read where Shibor never answers: 10Y only, every weekday."""
    days = pl.date_range(start, end, eager=True).to_list()
    return pl.DataFrame(
        {
            "indicator_id": ["cnbond_yield_10y"] * len(days),
            "obs_date": days,
            "value": [2.25] * len(days),
            "frequency": ["daily"] * len(days),
            "source": ["eastmoney"] * len(days),
        }
    )


def test_macro_indicators_warns_when_one_daily_series_is_missing(monkeypatch, tmp_path):
    from cnequity.steps import macro_risk

    cfg = Config(data_root=tmp_path / "data")
    cfg.staging_root.mkdir(parents=True)
    covered(monkeypatch, "macro_indicators", date(2024, 6, 27))
    monkeypatch.setattr(macro_risk, "fetch_daily_rates_range", _only_treasury)
    monkeypatch.setattr(
        macro_risk,
        "fetch_macro_indicators",
        lambda *_args, **_kwargs: pl.DataFrame(
            {
                "indicator_id": ["cnbond_yield_10y", "pmi_manufacturing"],
                "obs_date": [date(2024, 6, 28), date(2024, 5, 31)],
                "value": [2.25, 49.5],
                "frequency": ["daily", "monthly"],
                "source": ["eastmoney", "eastmoney"],
            }
        ),
    )

    result = macro_risk.step_macro_indicators(cfg, date(2024, 6, 28), "run-gap", {})

    # Shibor absent on sessions that have already left the run day is a gap...
    assert result["status"] == "warning"
    findings = {f["check"]: f for f in result["context_updates"]["audit_findings"]}
    gap = findings["daily_series_gap"]
    shibor = sorted(indicators.SHIBOR_TENORS.values())
    assert gap["missing_dates"]["2024-06-27"] == shibor
    assert "2024-06-28" not in gap["missing_dates"]
    # ...while the run day's own absence is only pending.
    assert findings["daily_series_pending"]["pending_dates"] == {"2024-06-28": shibor}


def test_a_rate_not_yet_published_on_the_run_day_does_not_hold_the_run(monkeypatch, tmp_path):
    """2026-09-22..24: the run-day 10Y yield was not out yet at run time, the
    step returned `warning`, and that batch kept every other row out of the
    lake for three days. The next run's lookback reads the late value."""
    from cnequity.steps import macro_risk

    cfg = Config(data_root=tmp_path / "data")
    cfg.staging_root.mkdir(parents=True)
    run_day = date(2024, 6, 28)
    covered(monkeypatch, "macro_indicators", date(2024, 6, 27))

    def _range(start, end, *, client=None, config=None):
        days = [d for d in pl.date_range(start, end, eager=True).to_list() if d.weekday() < 5]
        rows = [(tenor, d) for tenor in indicators.SHIBOR_TENORS.values() for d in days]
        rows += [("cnbond_yield_10y", d) for d in days if d != run_day]
        return pl.DataFrame(
            {
                "indicator_id": [r[0] for r in rows],
                "obs_date": [r[1] for r in rows],
                "value": [1.9] * len(rows),
                "frequency": ["daily"] * len(rows),
                "source": ["eastmoney"] * len(rows),
            }
        )

    monkeypatch.setattr(macro_risk, "fetch_daily_rates_range", _range)
    monkeypatch.setattr(
        macro_risk,
        "fetch_macro_indicators",
        lambda d, config=None, **kwargs: pl.DataFrame(
            {
                "indicator_id": ["shibor_3m"],
                "obs_date": [d],
                "value": [1.9],
                "frequency": ["daily"],
                "source": ["eastmoney"],
            }
        ),
    )

    result = macro_risk.step_macro_indicators(cfg, run_day, "run-late", {})

    assert result.get("status") != "warning"
    assert result["rows_written"] > 1
    checks = [f["check"] for f in result["context_updates"]["audit_findings"]]
    assert checks == ["daily_series_pending"]


def test_macro_indicators_honours_eastmoney_source_switch(tmp_path):
    from cnequity.steps import macro_risk

    cfg = Config(data_root=tmp_path / "data", sources={"eastmoney": False})
    with pytest.raises(RuntimeError, match="eastmoney source disabled"):
        macro_risk.step_macro_indicators(cfg, date(2024, 6, 28), "run-disabled", {})


_REJECTED = {"success": False, "message": "treasury schema changed", "code": 9501}


def test_macro_indicators_fails_loud_on_daily_source_error(monkeypatch):
    _no_social_financing(monkeypatch)
    client = FakeDatacenterClient({"RPTA_WEB_TREASURYYIELD": _REJECTED})
    with pytest.raises(RuntimeError, match="treasury schema changed"):
        fetch_macro_indicators(date(2024, 6, 28), client=client)  # type: ignore[arg-type]


def test_macro_indicators_closes_owned_client_on_source_error(monkeypatch):
    _no_social_financing(monkeypatch)
    created: list[FakeDatacenterClient] = []

    def _factory(**_kwargs):
        client = FakeDatacenterClient({"RPTA_WEB_TREASURYYIELD": _REJECTED})
        created.append(client)
        return client

    monkeypatch.setattr("cnequity.sources.eastmoney_client.EastMoneyClient", _factory)
    with pytest.raises(RuntimeError, match="treasury schema changed"):
        fetch_macro_indicators(date(2024, 6, 28))
    assert created[0].closed is True


_EM_MONTHLY_BATCHES = {
    "RPTA_WEB_TREASURYYIELD": [{"SOLAR_DATE": "2024-06-28", "EMM00166466": 2.25}],
    # EastMoney publishes monthly observations dated at month start.
    "RPT_ECONOMY_PMI": [
        {"REPORT_DATE": "2024-05-01 00:00:00", "TIME": "2024年05月份", "MAKE_INDEX": 49.5},
        {"REPORT_DATE": "2024-07-01 00:00:00", "TIME": "2024年07月份", "MAKE_INDEX": 49.0},
    ],
    "RPT_ECONOMY_CURRENCY_SUPPLY": [
        {
            "REPORT_DATE": "2024-05-01 00:00:00",
            "TIME": "2024年05月份",
            "BASIC_CURRENCY": 3010000.0,
            "BASIC_CURRENCY_SAME": 7.0,
        }
    ],
}


def test_macro_monthly_series_come_from_eastmoney_directly(monkeypatch):
    """PMI and M2 are read from the EastMoney reports, not an AkShare wrapper.

    Both wrappers requested this same datacenter endpoint, so going direct keeps
    the publisher and drops the parsing layer (issue #3).
    """
    _no_social_financing(monkeypatch)
    df = fetch_macro_indicators(
        date(2024, 6, 28),
        client=FakeDatacenterClient(_EM_MONTHLY_BATCHES),  # type: ignore[arg-type]
    )
    by_id = dict(zip(df["indicator_id"].to_list(), df["source"].to_list(), strict=True))
    assert by_id["pmi_manufacturing"] == "eastmoney"
    assert by_id["m2_yoy"] == "eastmoney"


def test_macro_m2_reads_the_yoy_column_not_a_positional_fallback(monkeypatch):
    """`m2_yoy` must be M2 年同比, i.e. BASIC_CURRENCY_SAME.

    The AkShare path matched columns by substring with a
    `next(..., columns[-1])` default. Its hint "M2-同比增长" never matched the
    real label "货币和准货币(M2)-同比增长" (the bracket breaks the substring), so
    it silently fell through to the *last* column — 流通中的现金(M0)-环比增长 —
    and the lake stored M0 month-over-month growth under the name `m2_yoy`.
    Reading a named field cannot fail that way.
    """
    _no_social_financing(monkeypatch)
    assert indicators.MONTHLY_SERIES["m2_yoy"]["value_column"] == "BASIC_CURRENCY_SAME"
    rows = fetch_macro_indicators(
        date(2024, 6, 28),
        client=FakeDatacenterClient(_EM_MONTHLY_BATCHES),  # type: ignore[arg-type]
    )
    assert rows.filter(pl.col("indicator_id") == "m2_yoy")["value"].to_list() == [7.0]


def test_macro_monthly_extracts_m1_cpi_ppi_and_lpr5y(monkeypatch):
    _no_social_financing(monkeypatch)
    batches = {
        "RPTA_WEB_TREASURYYIELD": [
            {"SOLAR_DATE": "2024-06-28", "EMM00166466": 2.25, "EMG00001310": 4.32}
        ],
        "RPT_IMP_INTRESTRATEN": [
            {"REPORT_DATE": "2024-06-28", "INDICATOR_ID": "203", "IR_RATE": 1.85}
        ],
        "RPTA_WEB_RATE": [{"TRADE_DATE": "2024-06-28", "LPR1Y": 3.45, "LPR5Y": 3.95}],
        "RPT_ECONOMY_CURRENCY_SUPPLY": [
            {
                "REPORT_DATE": "2024-05-01 00:00:00",
                "TIME": "2024年05月份",
                "BASIC_CURRENCY_SAME": 7.0,
                "CURRENCY_SAME": -4.2,
            }
        ],
        "RPT_ECONOMY_CPI": [
            {"REPORT_DATE": "2024-05-01 00:00:00", "TIME": "2024年05月份", "NATIONAL_SAME": 0.3}
        ],
        "RPT_ECONOMY_PPI": [
            {"REPORT_DATE": "2024-05-01 00:00:00", "TIME": "2024年05月份", "BASE_SAME": -1.4}
        ],
    }
    df = fetch_macro_indicators(date(2024, 6, 28), client=FakeDatacenterClient(batches))  # type: ignore[arg-type]
    values = dict(zip(df["indicator_id"].to_list(), df["value"].to_list(), strict=True))
    assert values["m1_yoy"] == -4.2
    assert values["m2_yoy"] == 7.0
    assert values["cpi_yoy"] == 0.3
    assert values["ppi_yoy"] == -1.4
    assert values["lpr_1y"] == 3.45
    assert values["lpr_5y"] == 3.95
    assert values["usbond_yield_10y"] == 4.32


def test_macro_reserves_loans_and_reserve_ratio(monkeypatch):
    _no_social_financing(monkeypatch)
    month = {"REPORT_DATE": "2024-05-01 00:00:00", "TIME": "2024年05月份"}
    batches = {
        "RPT_ECONOMY_GOLD_CURRENCY": [{**month, "FOREX": 32320.0, "GOLD_RESERVES": None}],
        "RPT_ECONOMY_RMB_LOAN": [{**month, "RMB_LOAN": 9500.0}],
        "RPT_ECONOMY_DEPOSIT_RESERVE": [
            # Announced 2024-01-24, effective 2024-02-05: filed on the effective date.
            {
                "TRADE_DATE_NEW": "2024-02-05 00:00:00",
                "TRADE_DATE": "2024年02月05日",
                "INTEREST_RATE_BA": 10.0,
                "INTEREST_RATE_SA": 7.0,
            },
            # No ISO column: the Chinese effective date is read instead.
            {"TRADE_DATE": "2023年09月15日", "INTEREST_RATE_BA": 10.5, "INTEREST_RATE_SA": 7.5},
            # Effective after the run day: not in force yet.
            {
                "TRADE_DATE_NEW": "2024-07-01 00:00:00",
                "INTEREST_RATE_BA": 9.5,
                "INTEREST_RATE_SA": 6.5,
            },
        ],
    }
    df = fetch_macro_indicators(date(2024, 6, 28), client=FakeDatacenterClient(batches))  # type: ignore[arg-type]
    got = {
        (r["indicator_id"], r["obs_date"]): (r["value"], r["frequency"])
        for r in df.iter_rows(named=True)
    }
    assert got[("fx_reserves", date(2024, 5, 31))] == (32320.0, "monthly")
    assert got[("rmb_loans_new", date(2024, 5, 31))] == (9500.0, "monthly")
    assert not any(key[0] == "gold_reserves" for key in got)
    rrr = {key: value for key, value in got.items() if key[0].startswith("rrr_")}
    assert rrr == {
        ("rrr_large", date(2024, 2, 5)): (10.0, "event"),
        ("rrr_small", date(2024, 2, 5)): (7.0, "event"),
        ("rrr_large", date(2023, 9, 15)): (10.5, "event"),
        ("rrr_small", date(2023, 9, 15)): (7.5, "event"),
    }


def test_macro_monthly_obs_dates_land_on_month_end_and_respect_trade_date(monkeypatch):
    """Month-start REPORT_DATE is converted; future months are not published early."""
    _no_social_financing(monkeypatch)
    rows = fetch_macro_indicators(
        date(2024, 6, 28),
        client=FakeDatacenterClient(_EM_MONTHLY_BATCHES),  # type: ignore[arg-type]
    )
    pmi = rows.filter(pl.col("indicator_id") == "pmi_manufacturing")
    # 2024-05 kept at month end; 2024-07 is past trade_date and dropped.
    assert pmi["obs_date"].to_list() == [date(2024, 5, 31)]


def test_social_financing_comes_from_pboc(monkeypatch):
    from cnequity.datasets.macro_indicators import source as macro_indicators

    monkeypatch.setattr(
        macro_indicators,
        "_social_financing_rows",
        lambda td, config=None, **_kwargs: [
            {
                "indicator_id": "social_financing",
                "obs_date": date(2024, 5, 31),
                "value": 2000.0,
                "frequency": "monthly",
                "source": "pboc",
            }
        ],
    )
    df = fetch_macro_indicators(
        date(2024, 6, 28),
        client=FakeDatacenterClient(_EM_MONTHLY_BATCHES),  # type: ignore[arg-type]
    )
    row = df.filter(pl.col("indicator_id") == "social_financing")
    assert row.height == 1
    assert row["source"][0] == "pboc"


def test_macro_adapter_preserves_other_series_when_pboc_fails(monkeypatch):
    from cnequity.datasets.macro_indicators import source as indicators

    def fail(*args, **kwargs):
        raise RuntimeError("2023 workbook unavailable")

    monkeypatch.setattr(indicators, "_social_financing_rows", fail)
    failures = []
    completed = set()
    frame = indicators.fetch_macro_indicators(
        date(2024, 6, 28),
        client=FakeDatacenterClient(_EM_MONTHLY_BATCHES),  # type: ignore[arg-type]
        failures=failures,
        completed_units=completed,
    )

    assert not frame.is_empty()
    assert failures == [("pboc:social_financing", "2023 workbook unavailable")]
    assert "eastmoney:pmi_manufacturing" in completed


def test_canonical_social_financing_fetch_is_strict(monkeypatch):
    from cnequity.datasets.macro_indicators import source as macro_indicators

    seen: dict[str, bool] = {}

    def _fail(_series, *, strict=False, **_kwargs):
        seen["strict"] = strict
        raise RuntimeError("partial PBOC series")

    monkeypatch.setattr(macro_indicators, "fetch_pboc_series", _fail)
    with pytest.raises(RuntimeError, match="partial PBOC series"):
        macro_indicators._social_financing_rows(date(2024, 6, 28))
    assert seen == {"strict": True}


def test_pboc_year_failure_retains_other_year_rows_and_records_specific_gap(monkeypatch):
    from cnequity.datasets.macro_indicators import source as indicators

    def partial(_series, *, failures_by_year, completed_years, **_kwargs):
        failures_by_year[2025] = "workbook timeout"
        completed_years.add(2026)
        return [{"obs_date": date(2026, 1, 31), "value": 100.0}]

    monkeypatch.setattr(indicators, "fetch_pboc_series", partial)
    failures = []
    completed = set()
    rows = indicators._social_financing_rows(
        date(2026, 9, 27), failures=failures, completed_units=completed
    )
    assert len(rows) == 1 and rows[0]["value"] == 100.0
    assert failures == [("pboc:social_financing:2025", "workbook timeout")]
    assert "pboc:social_financing:2026" in completed
    assert "pboc:social_financing" not in completed


def test_pboc_failure_keeps_eastmoney_rows_and_reports_the_failed_unit(tmp_path, monkeypatch):
    from tests.coverage_fakes import covered

    from cnequity.query.reader import load
    from cnequity.steps import macro_risk
    from cnequity.steps.finalize import step_compact

    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    day = date(2024, 6, 28)
    # Covered through the day before: the run asks only for the run day.
    covered(monkeypatch, "macro_indicators", date(2024, 6, 27))
    monkeypatch.setattr(macro_risk, "_recent_daily_rates", lambda *a, **k: (pl.DataFrame(), {}))
    calls = []

    def partial(day, *, config=None, failures=None, completed_units=None):
        calls.append(day)
        failures.append(("pboc:social_financing", "2023 workbook unavailable"))
        completed_units.add("eastmoney:shibor_3m")
        return pl.DataFrame(
            {
                "indicator_id": ["shibor_3m"],
                "obs_date": [day],
                "value": [1.9],
                "frequency": ["daily"],
                "source": ["eastmoney"],
            }
        )

    monkeypatch.setattr(macro_risk, "fetch_macro_indicators", partial)
    result = macro_risk.step_macro_indicators(cfg, day, "macro-partial", {})
    assert result["status"] == "degraded"
    assert result["batch_settled"] is True
    (failed,) = [
        item
        for item in result["context_updates"]["audit_findings"]
        if item["check"] == "macro_source_units_failed"
    ]
    assert [unit["unit"] for unit in failed["units"]] == ["pboc:social_financing"]
    assert list((cfg.staging_root / "macro_indicators").rglob("*.parquet"))

    step_compact(cfg, day, "macro-partial", result["context_updates"])
    published = load("macro_indicators", config=cfg)
    assert published["indicator_id"].to_list() == ["shibor_3m"]

    # No unit ledger: the next run reads every source again, PBOC included.
    macro_risk.step_macro_indicators(cfg, day, "macro-next", {})
    assert calls == [day, day]


def test_household_deposits_join_the_run_day_and_report_their_own_unit(monkeypatch):
    _no_social_financing(monkeypatch)
    calls = []

    def walk(series, *, failures_by_year, completed_years, **_kwargs):
        calls.append(series.indicator_id)
        failures_by_year[2025] = "workbook timeout"
        completed_years.add(2026)
        return [
            {"obs_date": date(2024, 5, 31), "value": 1500000.0},
            # Past the run day: not published early.
            {"obs_date": date(2024, 7, 31), "value": 1510000.0},
        ]

    monkeypatch.setattr(indicators, "fetch_pboc_series", walk)
    # Put back the real run-day wrapper the autouse fixture stubbed out.
    monkeypatch.setattr(
        indicators,
        "_household_deposits_rows",
        lambda td, **kw: indicators._pboc_rows(
            indicators.PBOC_SERIES["household_deposits"], td, **kw
        ),
    )
    failures, completed = [], set()
    df = fetch_macro_indicators(
        date(2024, 6, 28),
        client=FakeDatacenterClient(_EM_MONTHLY_BATCHES),  # type: ignore[arg-type]
        failures=failures,
        completed_units=completed,
    )
    rows = df.filter(pl.col("indicator_id") == "household_deposits")
    assert rows.select("obs_date", "value", "frequency", "source").rows() == [
        (date(2024, 5, 31), 1500000.0, "monthly", "pboc")
    ]
    assert calls == ["household_deposits"]
    assert ("pboc:household_deposits:2025", "workbook timeout") in failures
    assert "pboc:household_deposits:2026" in completed
    assert "pboc:household_deposits" not in completed


@pytest.mark.parametrize("enabled", [False])
def test_social_financing_honours_sources_pboc(tmp_path, enabled):
    from cnequity.datasets.macro_indicators.source import _social_financing_rows

    cfg = Config(data_root=tmp_path / "data")
    cfg.sources = {"pboc": enabled}
    assert _social_financing_rows(date(2024, 6, 28), config=cfg) == []


def test_share_unlock_schedule_parses():
    client = FakeDatacenterClient(
        {
            "RPT_LIFT_STAGE": [
                {
                    "SECURITY_CODE": "600519",
                    "FREE_DATE": "2024-08-01",
                    "ABLE_FREE_SHARES": 1_000_000,
                    "FREE_RATIO": 0.5,
                    "FREE_SHARES_TYPE": "首发原股东",
                }
            ]
        }
    )
    df = fetch_share_unlock_schedule(date(2024, 6, 28), client=client)  # type: ignore[arg-type]
    assert df.height == 1
    assert df["symbol"][0] == "600519.SH"
    assert df["unlock_date"][0] == date(2024, 8, 1)


def test_share_unlock_missing_numeric_fields_remain_null():
    client = FakeDatacenterClient(
        {
            "RPT_LIFT_STAGE": [
                {
                    "SECURITY_CODE": "600519",
                    "FREE_DATE": "2024-08-01",
                    "ABLE_FREE_SHARES": "",
                    "CURRENT_FREE_SHARES": None,
                    "FREE_RATIO": "bad",
                    "FREE_SHARES_TYPE": "首发原股东",
                }
            ]
        }
    )
    df = fetch_share_unlock_schedule(date(2024, 6, 28), client=client)  # type: ignore[arg-type]
    assert df["unlock_shares"][0] is None
    assert df["unlock_ratio"][0] is None


def test_regulatory_events_filters_titles():
    from cnequity.derive.regulatory_events import regulatory_events_from_announcements

    events = regulatory_events_from_announcements(
        pl.DataFrame(
            {
                "announcement_id": ["123", "456"],
                "symbol": ["600519.SH", "600519.SH"],
                "title": ["关于收到行政处罚决定书的公告", "2024年半年度报告摘要"],
                "announce_date": [date(2024, 6, 28), date(2024, 6, 28)],
            }
        )
    )
    assert events.height == 1
    assert events["event_type"][0] == "penalty"
    assert events["event_id"][0] == "reg-123"


@pytest.fixture
def breadth_lake(tmp_path):
    root = tmp_path / "data"
    curated = root / "curated"

    cal = curated / "trading_calendar" / "trade_date=2024-06-27"
    cal.mkdir(parents=True)
    pl.DataFrame(
        {
            "trade_date": [date(2024, 6, 27)],
            "is_trading": [True],
            "source": ["seed"],
            "data_version": ["v1"],
            "fetched_at": ["2024-06-27T00:00:00+00:00"],
        }
    ).write_parquet(cal / "part-0.parquet")

    for d, closes in (
        (date(2024, 6, 27), {"600001.SH": 10.0, "600002.SH": 20.0, "600003.SH": 30.0}),
        (date(2024, 6, 28), {"600001.SH": 11.0, "600002.SH": 18.0, "600003.SH": 30.0}),
    ):
        part = curated / "daily_bars" / f"trade_date={d.isoformat()}"
        part.mkdir(parents=True)
        pl.DataFrame(
            {
                "symbol": list(closes.keys()),
                "trade_date": [d] * 3,
                "open": list(closes.values()),
                "high": list(closes.values()),
                "low": list(closes.values()),
                "close": list(closes.values()),
                "volume": [100, 100, 100],
                "amount": [1000.0, 1000.0, 1000.0],
                "source": ["tdx"] * 3,
                "data_version": ["v1"] * 3,
                "fetched_at": ["2024-06-28T00:00:00+00:00"] * 3,
            }
        ).write_parquet(part / "part-0.parquet")

    duplicate_part = curated / "daily_bars" / "trade_date=2024-06-28"
    pl.DataFrame(
        {
            "symbol": ["600001.SH"],
            "trade_date": [date(2024, 6, 28)],
            "open": [11.0],
            "high": [11.0],
            "low": [11.0],
            "close": [11.0],
            "volume": [100],
            "amount": [1000.0],
            "source": ["tdx"],
            "data_version": ["v1"],
            "fetched_at": ["2024-06-28T00:00:01+00:00"],
        }
    ).write_parquet(duplicate_part / "part-duplicate.parquet")

    return Config(data_root=root)


def test_market_breadth_computed_from_daily_bars(breadth_lake):
    df = compute_market_breadth(breadth_lake, date(2024, 6, 28))
    assert df.height == 7
    metrics = dict(zip(df["metric_id"].to_list(), df["value"].to_list(), strict=True))
    assert metrics["advance_count"] == 1.0
    assert metrics["decline_count"] == 1.0
    assert metrics["flat_count"] == 1.0
    assert metrics["total_count"] == 3.0


def test_market_breadth_excludes_funds_indices_b_shares_and_cdrs(breadth_lake):
    extras = ["510300.SH", "399001.SZ", "900901.SH", "689009.SH", "920001.BJ"]
    for day in [27, 28]:
        part = breadth_lake.curated_root / "daily_bars" / f"trade_date=2024-06-{day}"
        base = pl.read_parquet(part / "part-0.parquet").row(0, named=True)
        rows = [
            {**base, "symbol": symbol, "close": 10.0 if day == 27 else 11.0} for symbol in extras
        ]
        pl.DataFrame(rows).write_parquet(part / "part-other-assets.parquet")
    result = compute_market_breadth(breadth_lake, date(2024, 6, 28))
    metrics = dict(zip(result["metric_id"], result["value"], strict=True))
    assert metrics["total_count"] == 4  # Three SH stocks plus the BJ stock.
    assert metrics["advance_count"] == 2


def test_market_breadth_excludes_no_trade_placeholders(tmp_path):
    root = tmp_path / "data"
    curated = root / "curated"
    calendar = curated / "trading_calendar" / "trade_date=2024-06-27"
    calendar.mkdir(parents=True)
    pl.DataFrame(
        {
            "trade_date": [date(2024, 6, 27)],
            "is_trading": [True],
            "source": ["seed"],
            "data_version": ["v1"],
            "fetched_at": ["2024-06-27T00:00:00+00:00"],
        }
    ).write_parquet(calendar / "part-0.parquet")

    for trade_date, closes in (
        (date(2024, 6, 27), [10.0, 20.0]),
        (date(2024, 6, 28), [11.0, 20.0]),
    ):
        part = curated / "daily_bars" / f"trade_date={trade_date.isoformat()}"
        part.mkdir(parents=True)
        pl.DataFrame(
            {
                "symbol": ["600001.SH", "600002.SH"],
                "trade_date": [trade_date] * 2,
                "open": closes,
                "high": closes,
                "low": closes,
                "close": closes,
                # The second row is a suspended/no-trade placeholder on the
                # requested day and must not become a breadth flat count.
                "volume": [100, 100 if trade_date == date(2024, 6, 27) else 0],
                "amount": [1000.0, 1000.0 if trade_date == date(2024, 6, 27) else 0.0],
                "source": ["tdx"] * 2,
                "data_version": ["v1"] * 2,
                "fetched_at": [f"{trade_date}T00:00:00+00:00"] * 2,
            }
        ).write_parquet(part / "part-0.parquet")

    df = compute_market_breadth(Config(data_root=root), date(2024, 6, 28))
    metrics = dict(zip(df["metric_id"].to_list(), df["value"].to_list(), strict=True))
    assert metrics["advance_count"] == 1.0
    assert metrics["flat_count"] == 0.0
    assert metrics["total_count"] == 1.0


def test_market_breadth_uses_board_and_st_specific_limit_thresholds(tmp_path):
    root = tmp_path / "data"
    curated = root / "curated"
    calendar = curated / "trading_calendar" / "trade_date=2024-06-27"
    calendar.mkdir(parents=True)
    pl.DataFrame(
        {
            "trade_date": [date(2024, 6, 27)],
            "is_trading": [True],
            "source": ["seed"],
            "data_version": ["v1"],
            "fetched_at": ["2024-06-27T00:00:00+00:00"],
        }
    ).write_parquet(calendar / "part-0.parquet")

    symbols = ["600001.SH", "300001.SZ", "688001.SH", "920001.BJ"]
    for trade_date, closes in (
        (date(2024, 6, 27), [10.0] * 4),
        (date(2024, 6, 28), [10.5, 12.0, 12.0, 13.0]),
    ):
        part = curated / "daily_bars" / f"trade_date={trade_date.isoformat()}"
        part.mkdir(parents=True)
        pl.DataFrame(
            {
                "symbol": symbols,
                "trade_date": [trade_date] * len(symbols),
                "open": closes,
                "high": closes,
                "low": closes,
                "close": closes,
                "volume": [100] * len(symbols),
                "amount": [1000.0] * len(symbols),
                "source": ["tdx"] * len(symbols),
                "data_version": ["v1"] * len(symbols),
                "fetched_at": [f"{trade_date}T00:00:00+00:00"] * len(symbols),
            }
        ).write_parquet(part / "part-0.parquet")

    status = curated / "trading_status" / "trade_date=2024-06"
    status.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": symbols,
            "trade_date": [date(2024, 6, 28)] * len(symbols),
            "status": ["st", "normal", "normal", "normal"],
            "source": ["eastmoney"] * len(symbols),
            "data_version": ["v1"] * len(symbols),
            "fetched_at": ["2024-06-28T00:00:00+00:00"] * len(symbols),
        }
    ).write_parquet(status / "part-0.parquet")

    df = compute_market_breadth(Config(data_root=root), date(2024, 6, 28))
    metrics = dict(zip(df["metric_id"].to_list(), df["value"].to_list(), strict=True))
    assert metrics["limit_up_count"] == 4.0


def test_load_macro_indicators_by_date_range(tmp_path):
    root = tmp_path / "data"
    part = root / "curated" / "macro_indicators" / "obs_date=2024-06-28"
    part.mkdir(parents=True)
    pl.DataFrame(
        {
            "indicator_id": ["shibor_3m"],
            "obs_date": [date(2024, 6, 28)],
            "value": [1.85],
            "frequency": ["daily"],
            "source": ["eastmoney"],
            "data_version": ["v1"],
            "fetched_at": ["2024-06-28T00:00:00+00:00"],
        }
    ).write_parquet(part / "part-0.parquet")
    cfg = Config(data_root=root)
    df = load("macro_indicators", start="2024-06-28", end="2024-06-28", config=cfg)
    assert df.height == 1
    assert df["indicator_id"][0] == "shibor_3m"


def test_parse_series_obs_date_handles_month_formats():
    from cnequity.datasets.macro_indicators.source import (
        parse_series_obs_date as _parse_series_obs_date,
    )

    # Monthly-only helper: every accepted form maps to the month's last day.
    # EastMoney reports monthly observations at month *start*, and curated has
    # always keyed them at month end, so the conversion has to happen here.
    assert _parse_series_obs_date("2026-07-01 00:00:00") == date(2026, 7, 31)
    assert _parse_series_obs_date(date(2026, 7, 1)) == date(2026, 7, 31)
    assert _parse_series_obs_date("2024-06-28") == date(2024, 6, 30)
    assert _parse_series_obs_date("2024-06") == date(2024, 6, 30)
    assert _parse_series_obs_date("2024年6月份") == date(2024, 6, 30)
    assert _parse_series_obs_date("2024年12月") == date(2024, 12, 31)
    assert _parse_series_obs_date("garbage") is None
    assert _parse_series_obs_date(None) is None


def test_lake_health_snapshot(tmp_path):
    import polars as pl

    from cnequity.config import Config
    from cnequity.quality.audit import lake_health

    # The health snapshot is an offline unit test. Without a curated
    # instruments file, the delisted-universe report falls back to the source
    # adapter; opt into the deterministic TDX fixture instead of letting CI
    # probe the public network.
    cfg = Config(data_root=tmp_path / "data", tdx_allow_mock=True)
    # one populated dataset up to date, calendar seed present via bundled seed
    part = cfg.curated_root / "daily_bars" / "trade_date=2024-06-28"
    part.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["600519.SH"],
            "trade_date": [date(2024, 6, 28)],
            "open": [1.0],
            "high": [1.0],
            "low": [1.0],
            "close": [1.0],
            "volume": [1],
            "amount": [1.0],
            "source": ["tdx_protocol"],
            "data_version": ["v1"],
            "fetched_at": ["2024-06-28T00:00:00+00:00"],
        }
    ).write_parquet(part / "part-0.parquet")

    health = lake_health(cfg, date(2024, 6, 28))
    assert "findings_by_severity" in health
    assert "historical_universe_validity" in health
    assert "daily_bars" not in health["empty_datasets"]
    # most datasets have no data in this minimal lake
    assert "fund_flow" in health["empty_datasets"]
    assert "economic_calendar" in health["expected_empty_datasets"]
    assert "economic_calendar" not in health["empty_datasets"]
    assert (cfg.meta_root / "quality" / "health-latest.json").exists()
    assert (cfg.meta_root / "quality" / "historical-validity-latest.json").exists()


def test_lpr_reads_the_last_year_so_a_weekend_release_and_a_new_column_land(monkeypatch):

    _no_social_financing(monkeypatch)
    from urllib.parse import parse_qs, urlsplit

    asked: list[str] = []

    class Spy(FakeDatacenterClient):
        def get(self, url, **kwargs):
            query = {k: v[0] for k, v in parse_qs(urlsplit(url).query).items()}
            if query["reportName"] == "RPTA_WEB_RATE":
                asked.append(query["filter"])
            return super().get(url, **kwargs)

    client = Spy(
        {
            "RPTA_WEB_RATE": [
                {"TRADE_DATE": "2026-10-20 00:00:00", "LPR1Y": 3, "LPR5Y": 3.5},
                # A Sunday: never a run day, so a same-day query never saw it.
                {"TRADE_DATE": "2026-09-20 00:00:00", "LPR1Y": 3, "LPR5Y": 3.5},
                # Outside the asked window: the report ignored the range.
                {"TRADE_DATE": "2019-08-19 00:00:00", "LPR1Y": 4.31, "LPR5Y": None},
            ]
        }
    )
    df = fetch_macro_indicators(date(2026, 11, 19), client=client)  # type: ignore[arg-type]
    assert asked == ["(TRADE_DATE>='2025-11-18')(TRADE_DATE<='2026-11-19')"]
    lpr = df.filter(pl.col("indicator_id").str.starts_with("lpr")).sort("indicator_id", "obs_date")
    assert lpr.select("indicator_id", "obs_date", "value").rows() == [
        ("lpr_1y", date(2026, 9, 20), 3.0),
        ("lpr_1y", date(2026, 10, 20), 3.0),
        ("lpr_5y", date(2026, 9, 20), 3.5),
        ("lpr_5y", date(2026, 10, 20), 3.5),
    ]
    # Never reaches before the reform, whatever the lookback.
    asked.clear()
    fetch_macro_indicators(date(2020, 1, 2), client=client)  # type: ignore[arg-type]
    assert asked == ["(TRADE_DATE>='2019-08-20')(TRADE_DATE<='2020-01-02')"]
