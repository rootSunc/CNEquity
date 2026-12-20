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


def test_a_notice_date_before_the_period_end_is_dated_when_first_seen():
    facts = _facts(("000686.SZ", "2003Q4", "cce_add", -7.0, date(1990, 1, 1)))
    listed = pl.DataFrame({"symbol": ["000686.SZ"], "list_date": [date(1997, 2, 27)]})
    out = f10.discover(facts, pl.DataFrame(), observed_on=DAY, fresh_from=None, listed=listed)
    assert out.select("announce_date", "vintage_kind").rows() == [(DAY, "reconstructed")]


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
    root = (tmp_path / "d").as_posix()
    path.write_text(f'data_root = "{root}"\n[financial_statement_items]\nstatements = "lico"\n')
    with pytest.raises(ConfigError):
        load_config(path)
    path.write_text(f'data_root = "{root}"\n[financial_statement_items]\nstatements = "f10"\n')
    assert load_config(path).financial_statements_source == "f10"


def test_discover_never_dates_a_fact_before_listing_and_a_backfill_skips_changes():
    facts = _facts(
        # 300314.SZ: FY2010 dated 2011-12-29 by F10, listed 2012-05-08.
        ("300314.SZ", "2010Q4", "operate_income", 1.0, date(2011, 12, 29)),
        ("600519.SH", "2010Q4", "operate_income", 2.0, date(2011, 3, 28)),
        ("000002.SZ", "2010Q4", "operate_income", 6.0, date(2011, 3, 30)),
    )
    held = _held(("000002.SZ", "2010Q4", "operate_income", 4.0, date(2011, 3, 30)))
    listed = pl.DataFrame(
        {
            "symbol": ["300314.SZ", "600519.SH"],
            "list_date": [date(2012, 5, 8), date(2001, 8, 27)],
        }
    )
    out = f10.discover(
        facts, held, observed_on=DAY, fresh_from=None, listed=listed, changes=False
    ).sort("symbol")
    assert out.select("symbol", "announce_date", "vintage_kind", "evidence").rows() == [
        ("300314.SZ", date(2012, 5, 8), "reconstructed", 1),
        ("600519.SH", date(2011, 3, 28), "reconstructed", 1),
    ]
    assert f10.changed(facts, held) == 1


def test_read_period_names_one_report_period(monkeypatch):
    seen = []

    def fake_read(report, columns, filter_expr, *, key, **kwargs):
        seen.append((filter_expr, key))
        return []

    monkeypatch.setattr(f10, "read_window", fake_read)
    f10.read_period(date(2010, 12, 31), ["600519.SH"], client=None)
    flt, key = seen[0]
    assert flt.startswith("(REPORT_DATE='2010-12-31')(SECUCODE in (\"600519.SH\"))")
    assert key.endswith("report_date:2010-12-31:symbols=600519.SH")


def _backfill_cfg(cfg, **kwargs):
    from cnequity.run_scope import set_backfill

    set_backfill(cfg, active=True, start=date(2010, 10, 1), end=date(2010, 12, 31), **kwargs)
    return cfg


def test_backfill_fills_each_period_once_and_leaves_changes(cfg, monkeypatch):
    read = []

    def by_period(period_end, symbols=None, **kwargs):
        read.append(period_end)
        return _facts(
            ("600519.SH", "2010Q4", "revenue", 10.0, date(2011, 3, 28)),
            ("600519.SH", "2010Q4", "operate_income", 9.0, date(2011, 3, 28)),
            ("600519.SH", "2010Q4", "basic_eps", 1.0, date(2011, 3, 28)),
        )

    monkeypatch.setattr(f10, "read_period", by_period)
    monkeypatch.setattr(
        fund,
        "_held_financials",
        lambda config, touched: _held(("600519.SH", "2010Q4", "basic_eps", 1.5, date(2011, 3, 28))),
    )
    monkeypatch.setattr(fund, "_listing_dates", lambda config: pl.DataFrame())
    _backfill_cfg(cfg)
    result = fund._f10_backfill(cfg, DAY, "run-bf", authoritative=False)

    assert read == [date(2010, 12, 31)]
    staged = _staged(cfg)
    # The legacy revenue waits for the switch; basic_eps differs and is left.
    assert staged.select("item_code", "vintage_kind", "evidence", "data_version").rows() == [
        ("operate_income", "reconstructed", 1, "v2")
    ]
    checks = {f["check"] for f in result["context_updates"]["audit_findings"]}
    assert "f10_backfill_left_differences" in checks
    assert "backfill_units_staged" in checks

    # The same run asked again reuses the period staged above.
    read.clear()
    again = fund._f10_backfill(cfg, DAY, "run-bf", authoritative=False)
    assert read == [] and again["f10_periods_reused"] == 1


def test_backfill_writes_every_item_once_f10_writes_the_statements(cfg, monkeypatch):
    monkeypatch.setattr(
        f10,
        "read_period",
        lambda *a, **k: _facts(("600519.SH", "2010Q4", "revenue", 10.0, date(2011, 3, 28))),
    )
    monkeypatch.setattr(fund, "_held_financials", lambda config, touched: pl.DataFrame())
    monkeypatch.setattr(fund, "_listing_dates", lambda config: pl.DataFrame())
    _backfill_cfg(cfg)
    fund._f10_backfill(cfg, DAY, "run-bf", authoritative=True)
    assert _staged(cfg)["item_code"].to_list() == ["revenue"]


def test_a_dead_route_stops_the_backfill_and_leaves_the_period_owed(cfg, monkeypatch):
    from cnequity.sources.eastmoney_dc import RouteDown

    def down(*a, **k):
        raise RouteDown("proxy refused")

    monkeypatch.setattr(f10, "read_period", down)
    monkeypatch.setattr(fund, "_listing_dates", lambda config: pl.DataFrame())
    _backfill_cfg(cfg)
    result = fund._f10_backfill(cfg, DAY, "run-bf", authoritative=False)
    assert result["status"] == "degraded"
    (finding,) = [
        f
        for f in result["context_updates"]["audit_findings"]
        if f["check"] == "f10_backfill_periods_failed"
    ]
    assert finding["units"] == ["f10:2010-12-31"]


def test_a_backfill_step_runs_the_old_path_then_the_f10_periods(cfg, monkeypatch):
    calls = []

    def old(*a, statements=True, **k):
        calls.append(("old", statements))
        return pl.DataFrame()

    def f10_backfill(config, trade_date, run_id, *, authoritative):
        calls.append(("f10", authoritative))
        return {"rows_read": 1, "rows_written": 1, "status": "degraded"}

    monkeypatch.setattr(fund, "fetch_financial_statement_items", old)
    monkeypatch.setattr(fund, "_f10_backfill", f10_backfill)
    cfg.financial_statements_source = "f10"
    _backfill_cfg(cfg)
    result = fund.step_financial_statement_items(cfg, DAY, "run-bf", {})
    assert calls == [("old", False), ("f10", True)]
    assert result["status"] == "degraded" and result["rows_written"] == 1
