"""EastMoney F10 statements for financial_statement_items: parse, discovery, the daily step."""

from __future__ import annotations

from datetime import date, datetime, timezone

import polars as pl
import pytest

import cnequity.steps  # noqa: F401
from cnequity.config import Config
from cnequity.datasets.financial_statement_items import f10
from cnequity.steps import fundamentals as fund

DAY = date(2026, 11, 26)
START = date(2026, 10, 28)


def _row(
    code="600519.SH", org="通用", period="2026-09-30", notice="2026-10-25", **fields
):  # i18n-ignore
    return {
        "SECUCODE": code,
        "REPORT_DATE": f"{period} 00:00:00",
        "NOTICE_DATE": f"{notice} 00:00:00",
        "UPDATE_DATE": "2026-11-20 00:00:00",
        "ORG_TYPE": org,
        **fields,
    }


def test_parse_keeps_its_own_family_and_maps_fields():
    raw = [
        _row(TOTAL_OPERATE_INCOME=10.0, OPERATE_INCOME=9.0, BASIC_EPS=0.5, SALE_EXPENSE=None),
        # The general income report repeats the banks under their own ORG_TYPE.
        _row(code="601398.SH", org="银行", OPERATE_INCOME=8.0),  # i18n-ignore
        _row(code="A17348.SH", OPERATE_INCOME=1.0),
    ]
    facts = f10.parse("G", "income", raw)
    assert sorted(facts.select("item_code", "item_value").rows()) == [
        ("basic_eps", 0.5),
        ("operate_income", 9.0),
        ("revenue", 10.0),
    ]
    assert facts["report_period"].unique().to_list() == ["2026Q3"]
    assert facts["notice_date"].unique().to_list() == [date(2026, 10, 25)]

    bank = f10.parse(
        "B", "income", [_row(code="601398.SH", org="银行", OPERATE_INCOME=8.0)]
    )  # i18n-ignore
    assert bank.select("item_code", "item_value").rows() == [("revenue", 8.0)]


def test_columns_ask_only_for_dictionary_fields():
    asked = f10.columns("B", "balance").split(",")
    assert asked[:5] == ["SECUCODE", "REPORT_DATE", "NOTICE_DATE", "UPDATE_DATE", "ORG_TYPE"]
    assert "CASH_DEPOSIT_PBC" in asked and "ASSET_BALANCE" not in asked


def test_read_updated_filters_a_shares_on_the_server(monkeypatch):
    centres: dict[str, str] = {}

    def fake_read(report, columns, filter_expr, *, key, client, **kwargs):
        centres[report] = filter_expr
        if report == "RPT_F10_FINANCE_GINCOME":
            return [_row(TOTAL_OPERATE_INCOME=10.0)]
        return []

    monkeypatch.setattr(f10, "read_window", fake_read)
    facts = f10.read_updated(START, DAY, client=None)
    assert len(centres) == 12
    flt = centres["RPT_F10_FINANCE_BCASHFLOW"]
    assert "(UPDATE_DATE>='2026-10-28')(UPDATE_DATE<='2026-11-26')" in flt
    assert f10.A_SHARES in flt
    assert facts.select("item_code", "item_value").rows() == [("revenue", 10.0)]


def test_read_updated_stops_at_a_failed_report(monkeypatch):
    from cnequity.datasets.eastmoney_windows import ShareholderProgress

    asked = []

    def fake_read(report, *a, progress=None, **k):
        asked.append(report)
        if report == "RPT_F10_FINANCE_GINCOME":
            progress.failed_report = report
            progress.failure = "busy"
        return [_row(TOTAL_OPERATE_INCOME=1.0)] if report.endswith("GINCOME") else []

    monkeypatch.setattr(f10, "read_window", fake_read)
    progress = ShareholderProgress()
    facts = f10.read_updated(START, DAY, client=None, progress=progress)
    assert asked == ["RPT_F10_FINANCE_GBALANCE", "RPT_F10_FINANCE_GINCOME"]
    assert facts.height == 1


def _facts(*rows) -> pl.DataFrame:
    return pl.DataFrame(
        [
            {
                "symbol": s,
                "report_period": p,
                "statement_type": "income",
                "item_code": c,
                "item_value": v,
                "notice_date": n,
                "update_date": DAY,
            }
            for s, p, c, v, n in rows
        ],
        schema=f10.FACT_SCHEMA,
    )


def _held(*rows) -> pl.DataFrame:
    return pl.DataFrame(
        [
            {
                "symbol": s,
                "report_period": p,
                "statement_type": "income",
                "item_code": c,
                "item_value": v,
                "announce_date": d,
            }
            for s, p, c, v, d in rows
        ]
    )


def test_discover_dates_new_unchanged_and_changed_facts():
    facts = _facts(
        ("600519.SH", "2026Q3", "operate_income", 10.0, date(2026, 10, 30)),  # fresh filing
        ("600519.SH", "2024Q4", "operate_income", 7.0, date(2025, 3, 28)),  # old period
        ("000001.SZ", "2026Q3", "operate_income", 5.0 + 1e-9, date(2026, 10, 30)),  # repeat
        ("000002.SZ", "2025Q3", "operate_income", 6.0, date(2025, 10, 30)),  # restated
    )
    held = _held(
        ("000001.SZ", "2026Q3", "operate_income", 5.0, date(2026, 10, 30)),
        ("000002.SZ", "2025Q3", "operate_income", 4.0, date(2025, 10, 30)),
        ("000002.SZ", "2025Q3", "operate_income", 5.5, date(2025, 8, 1)),
    )
    out = f10.discover(facts, held, observed_on=DAY, fresh_from=START).sort(
        "symbol", "report_period"
    )
    got = out.select("symbol", "report_period", "announce_date", "vintage_kind", "evidence").rows()
    assert got == [
        ("000002.SZ", "2025Q3", DAY, "observed_change", 2),
        ("600519.SH", "2024Q4", date(2025, 3, 28), "reconstructed", 1),
        ("600519.SH", "2026Q3", date(2026, 10, 30), "original", 2),
    ]
    assert set(out["source"]) == {"eastmoney_f10"}
    assert set(out["consolidation"]) == {"consolidated"}


def test_discover_writes_rows_the_contract_accepts():
    from cnequity.domain.schemas import validate_dataframe

    out = f10.discover(
        _facts(("600519.SH", "2026Q3", "operate_income", 1.0, date(2026, 10, 30))),
        pl.DataFrame(),
        observed_on=DAY,
        fresh_from=START,
    )
    stamped = out.with_columns(
        pl.lit("v2").alias("data_version"),
        pl.lit(datetime(2026, 11, 26, tzinfo=timezone.utc)).alias("fetched_at"),
    )
    assert validate_dataframe(stamped, "financial_statement_items").height == 1


def test_compare_legacy_counts_agreement():
    facts = _facts(
        ("600519.SH", "2026Q3", "revenue", 10.0, START),
        ("600519.SH", "2026Q3", "net_profit", 3.0, START),
        ("600519.SH", "2026Q3", "operating_cost", 2.0, START),
        ("600519.SH", "2026Q3", "operate_income", 9.0, START),  # not legacy: ignored
    )
    held = _held(
        ("600519.SH", "2026Q3", "revenue", 10.0, START),
        ("600519.SH", "2026Q3", "net_profit", 2.5, START),
    )
    report = f10.compare_legacy(facts, held)
    assert (report["facts"], report["same"], report["different"], report["f10_only"]) == (
        3,
        1,
        1,
        1,
    )
    assert report["examples"][0]["item_code"] == "net_profit"


@pytest.fixture
def cfg(tmp_path):
    c = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    c.staging_root.mkdir(parents=True)
    return c


def _old_rows(trade_date, backfill=False, config=None, run_id=None, statements=True):
    rows = [("indicator", "roe", 12.0)]
    if statements:
        rows.append(("income", "revenue", 10.0))
    return pl.DataFrame(
        {
            "symbol": ["600519.SH"] * len(rows),
            "report_period": ["2026Q3"] * len(rows),
            "statement_type": [r[0] for r in rows],
            "item_code": [r[1] for r in rows],
            "item_value": [r[2] for r in rows],
            "announce_date": [date(2026, 11, 20)] * len(rows),
            "source": ["eastmoney"] * len(rows),
        }
    )


def _f10_facts(monkeypatch):
    facts = _facts(
        ("600519.SH", "2026Q3", "revenue", 10.0, date(2026, 11, 20)),
        ("600519.SH", "2026Q3", "operate_income", 9.0, date(2026, 11, 20)),
    )
    monkeypatch.setattr(f10, "read_updated", lambda *a, **k: facts)


def _staged(cfg) -> pl.DataFrame:
    files = list(cfg.staging_root.glob("financial_statement_items/**/*.parquet"))
    return pl.concat([pl.read_parquet(f) for f in files], how="diagonal_relaxed")


def test_parallel_period_writes_only_new_items_and_compares_the_rest(cfg, monkeypatch):
    monkeypatch.setattr(fund, "fetch_financial_statement_items", _old_rows)
    _f10_facts(monkeypatch)
    result = fund.step_financial_statement_items(cfg, DAY, "run-f10", {})

    staged = _staged(cfg)
    by_source = dict(staged.group_by("source").agg(pl.col("item_code").sort()).iter_rows())
    assert by_source == {"eastmoney": ["revenue", "roe"], "eastmoney_f10": ["operate_income"]}
    f10_row = staged.filter(pl.col("source") == "eastmoney_f10").row(0, named=True)
    assert (f10_row["data_version"], f10_row["evidence"], f10_row["vintage_kind"]) == (
        "v2",
        2,
        "original",
    )
    assert staged.filter(pl.col("source") == "eastmoney")["data_version"].to_list() == [
        "v1",
        "v1",
    ]
    assert result["rows_written"] == 3
    (comparison,) = [
        f
        for f in result["context_updates"]["audit_findings"]
        if f["check"] == "f10_legacy_comparison"
    ]
    assert (comparison["same"], comparison["different"]) == (1, 0)


def test_an_f10_failure_costs_only_its_own_rows_in_the_parallel_period(cfg, monkeypatch):
    from cnequity.sources.eastmoney_dc import RouteDown

    monkeypatch.setattr(fund, "fetch_financial_statement_items", _old_rows)

    def down(*a, **k):
        raise RouteDown("proxy refused")

    monkeypatch.setattr(f10, "read_updated", down)
    result = fund.step_financial_statement_items(cfg, DAY, "run-f10", {})
    assert result["rows_written"] == 2
    assert result.get("status") is None
    checks = [f["check"] for f in result["context_updates"]["audit_findings"]]
    assert checks == ["f10_statements_unavailable"]


def test_f10_mode_keeps_only_indicators_from_the_old_path(cfg, monkeypatch):
    cfg.financial_statements_source = "f10"
    monkeypatch.setattr(fund, "fetch_financial_statement_items", _old_rows)
    _f10_facts(monkeypatch)
    fund.step_financial_statement_items(cfg, DAY, "run-f10", {})
    staged = _staged(cfg)
    by_source = dict(staged.group_by("source").agg(pl.col("item_code").sort()).iter_rows())
    assert by_source == {"eastmoney": ["roe"], "eastmoney_f10": ["operate_income", "revenue"]}


def test_f10_mode_falls_back_to_tdx_when_f10_fails(cfg, monkeypatch):
    from cnequity.sources.eastmoney_dc import RouteDown

    cfg.financial_statements_source = "f10"
    monkeypatch.setattr(fund, "fetch_financial_statement_items", _old_rows)

    def down(*a, **k):
        raise RouteDown("proxy refused")

    seen = {}

    def tdx(config, run_id, trade_date, exc):
        seen["error"] = exc
        return {"rows_read": 5, "rows_written": 5, "status": "degraded"}

    monkeypatch.setattr(f10, "read_updated", down)
    monkeypatch.setattr(fund, "_financials_from_tdx_fin", tdx)
    result = fund.step_financial_statement_items(cfg, DAY, "run-f10", {})
    assert isinstance(seen["error"], RouteDown)
    assert result["status"] == "degraded"
    assert result["rows_written"] == 6


def test_the_switch_refuses_an_unknown_collection(tmp_path):
    from cnequity.config import load_config
    from cnequity.config.errors import ConfigError

    path = tmp_path / "c.toml"
    path.write_text(
        f'data_root = "{tmp_path / "d"}"\n[financial_statement_items]\nstatements = "lico"\n'
    )
    with pytest.raises(ConfigError):
        load_config(path)
    path.write_text(
        f'data_root = "{tmp_path / "d"}"\n[financial_statement_items]\nstatements = "f10"\n'
    )
    assert load_config(path).financial_statements_source == "f10"
