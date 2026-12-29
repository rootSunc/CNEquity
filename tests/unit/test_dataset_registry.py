"""Invariants tying the DatasetSpec registry to schemas, PKs, and steps."""

from cnequity.domain.datasets import (
    DATASETS,
    FETCH_SEMANTICS,
    PARTITION_COLS,
    TIER_LABELS,
    TIERS,
    WATERMARK_SKIP,
    curated_dataset_names,
    datasets_by_tier,
    derived_dataset_names,
    fetch_semantics,
    get_dataset,
    history_mode,
    is_dataset_enabled,
    pit_dataset_names,
)
from cnequity.domain.schemas import DATASET_SCHEMAS, PRIMARY_KEYS


def test_every_dataset_has_schema_and_pk():
    for name in DATASETS:
        assert name in DATASET_SCHEMAS, f"{name} missing from DATASET_SCHEMAS"
        assert name in PRIMARY_KEYS, f"{name} missing from PRIMARY_KEYS"


def test_every_schema_has_registry_entry():
    for name in DATASET_SCHEMAS:
        assert name in DATASETS, f"{name} in DATASET_SCHEMAS but not in registry"


def test_partition_and_date_cols_exist_in_schema():
    for name, spec in DATASETS.items():
        schema = DATASET_SCHEMAS[name]
        if spec.partition_col is not None:
            assert spec.partition_col in schema, (
                f"{name}: partition_col {spec.partition_col!r} not in schema"
            )
        if spec.query_date_col is not None:
            assert spec.query_date_col in schema, (
                f"{name}: date_col {spec.query_date_col!r} not in schema"
            )


def test_primary_key_columns_exist_in_schema():
    for name, pk in PRIMARY_KEYS.items():
        schema = DATASET_SCHEMAS[name]
        for col in pk:
            assert col in schema, f"{name}: PK column {col!r} not in schema"


def test_legacy_tables_match_registry():
    # Guards against editing the derived dicts instead of the specs.
    assert set(PARTITION_COLS) == set(curated_dataset_names())
    assert WATERMARK_SKIP == {
        "financial_statement_items",
        # Compatibility projection of news_headlines; no independent tip.
        "flash_news_wire",
        "institutional_holdings",
        "earnings_disclosure_schedule",
        # The rolling calendar contains future event dates, so event_date is
        # not a valid freshness watermark.
        "economic_calendar",
        "economic_events",
        "market_holidays",
        # Recorded live; a session missed cannot be had again, so no date tip.
        "quote_snapshots",
        # Exchange ETF directories are observed snapshots, not dated history.
        "etf_profiles",
        # Fetched per report period, not per date — a watermark over trade dates
        # would advance daily and mean nothing.
        "share_structure",
        "shareholder_counts",
        "top_holders",
        "share_unlock_schedule",
    }
    assert set(FETCH_SEMANTICS) == {
        "etf_profiles",
        "trading_status",
        "fund_flow",
        "share_unlock_schedule",
        "valuation_metrics",
        "sector_members",
        "index_constituents",
        "industry_members",
        "analyst_consensus",
        "hot_rank",
        "sector_bars",
        "sector_fund_flow",
        "fund_flow_ths",
        "sector_fund_flow_ths",
        "news_headlines",
        "flash_news_wire",
        "economic_calendar",
        "economic_events",
        "market_holidays",
        "quote_snapshots",
    }
    assert history_mode("quote_snapshots") == "snapshot_only"
    assert fetch_semantics("fund_flow") == "snapshot"
    assert fetch_semantics("trading_status") == "snapshot"
    assert fetch_semantics("daily_bars") == "by_date"
    assert history_mode("daily_bars") == "by_date"
    assert history_mode("fund_flow") == "snapshot_only"
    assert history_mode("trading_status") == "snapshot_with_backfill"
    assert history_mode("share_unlock_schedule") == "snapshot_with_backfill"
    assert history_mode("valuation_metrics") == "snapshot_with_backfill"


def test_layer_partitions():
    assert "adj_factors" in derived_dataset_names()
    assert "adj_factors" not in curated_dataset_names()
    assert pit_dataset_names() == {
        "financial_statement_items",
        "announcement_index",
        # Disclosed weeks after the period they describe; keyed by period alone
        # a July backtest would read August's filing.
        "share_structure",
        "shareholder_counts",
        "top_holders",
    }
    assert get_dataset("daily_bars").partition_col == "trade_date"


def test_market_breadth_is_session_dense():
    assert get_dataset("market_breadth").coverage_mode == "session_dense"
    assert get_dataset("industry_index").coverage_mode == "session_dense"


def test_margin_trading_registry_matches_the_default_exchange_owner():
    spec = get_dataset("margin_trading")
    assert spec.sources.primary_source == "exchange"
    # EastMoney is a deliberate operator-selected alternative, not an
    # automatic fallback that could silently change provenance.
    assert spec.sources.backup_source is None


def test_revisable_datasets_declare_rolling_windows_and_append_only_feeds():
    """The registry is the source of truth for incremental reconciliation.

    Feeds whose source can revise an already-published key must overlap a
    bounded window; genuinely append-only feeds must opt out explicitly so a
    future fetcher cannot accidentally treat them as revisable.
    """
    assert get_dataset("daily_bars").reconcile.reconciliation_lookback_days == 5
    assert get_dataset("daily_bars").reconcile.reconciliation_lookback_mode == "trading_day"
    assert get_dataset("corporate_actions").reconcile.reconciliation_lookback_days == 30
    assert get_dataset("announcement_index").reconcile.reconciliation_lookback_days == 30
    assert get_dataset("financial_statement_items").reconcile.reconciliation_lookback_days == 30
    assert get_dataset("share_structure").reconcile.reconciliation_lookback_days == 30

    trade_ticks = get_dataset("trade_ticks")
    assert trade_ticks.append_only is True
    assert trade_ticks.reconcile.reconciliation_lookback_days == 0

    for spec in DATASETS.values():
        assert spec.reconcile.reconciliation_lookback_days >= 0
        if spec.append_only:
            assert spec.reconcile.reconciliation_lookback_days == 0


def test_every_dataset_lands_in_exactly_one_tier():
    grouped = datasets_by_tier()
    assert set(grouped) == set(TIERS)
    assert set(TIER_LABELS) == set(TIERS)
    placed = [name for names in grouped.values() for name in names]
    assert sorted(placed) == sorted(DATASETS)
    assert len(placed) == len(set(placed))


def test_futures_and_options_are_one_tier_beside_the_equity_spine():
    """Derivatives sit beside the equity universe, so they are one family."""
    family = {
        "futures_contracts",
        "option_contracts",
        "futures_trading_params",
        "futures_bars",
        "option_bars",
        "futures_continuous",
        "option_greeks",
        "commodity_bars",
        "futures_member_positions",
    }
    assert set(datasets_by_tier()["L9"]) == family
    assert TIER_LABELS["L9"] == "Derivatives"
    assert all(not DATASETS[name].required for name in family)


def test_report_period_datasets_are_partitioned_by_quarter():
    """The directories are ``2016Q1``, so anything else makes audit cry wolf.

    ``check_mixed_partition_granularity`` compares the on-disk period against
    the registry, and a report_period dataset left on the ``day`` default
    reports every one of its partitions as stale, forever.
    """
    for name, spec in DATASETS.items():
        if spec.partition_col == "report_period":
            assert spec.partition_granularity == "quarter", name


def test_registered_fetch_steps_cover_curated_datasets():
    """Every curated dataset is producible by a registered step."""
    import cnequity.steps  # noqa: F401 — register steps
    from cnequity.domain.datasets import RETIRED_STEPS
    from cnequity.orchestrator.registry import STEP_REGISTRY

    # market_breadth/sentiment_scores are derive-style steps registered under
    # their dataset names; instruments etc. match step names directly. A
    # retired dataset keeps its history but has no step left to fetch it.
    produced = [name for name in curated_dataset_names() if name not in RETIRED_STEPS]
    missing = [name for name in produced if name not in STEP_REGISTRY]
    assert not missing, f"curated datasets without a registered step: {missing}"
    invalid = [name for name in produced if not callable(STEP_REGISTRY[name].fn)]
    assert not invalid, f"curated datasets without a callable fetch step: {invalid}"


def test_is_stale_respects_per_dataset_tolerance():
    from datetime import date

    from cnequity.quality.freshness import is_stale

    anchor = date(2026, 7, 8)
    # daily default tolerance = 1 → 07-07 fresh, 07-06 stale
    assert is_stale("daily_bars", date(2026, 7, 7), anchor) is False
    assert is_stale("daily_bars", date(2026, 7, 6), anchor) is True
    # margin_trading tolerance = 2 (T+1) → 07-06 still fresh
    assert is_stale("margin_trading", date(2026, 7, 6), anchor) is False
    # northbound_holdings quarterly tolerance = 100 → last quarter-end fresh
    assert is_stale("northbound_holdings", date(2026, 6, 30), anchor) is False
    # None / unknown handled
    assert is_stale("daily_bars", None, anchor) is False
    assert is_stale("nope", date(2026, 7, 1), anchor) is True  # default tol=1


def test_is_stale_counts_one_trading_session_across_a_weekend():
    """A Friday watermark is one session behind Monday, not three calendar days."""
    from datetime import date

    from cnequity.quality.freshness import is_stale

    friday = date(2026, 9, 18)
    monday = date(2026, 9, 21)
    assert is_stale("industry_index", friday, monday) is False
    assert is_stale("daily_bars", friday, monday) is False
    # The session before Friday is two sessions behind Monday.
    assert is_stale("industry_index", date(2026, 9, 17), monday) is True
    # National Day 2026: 09-30 → 10-08 is the next session, not eight calendar days.
    assert is_stale("daily_bars", date(2026, 9, 30), date(2026, 10, 8)) is False
    assert is_stale("daily_bars", date(2026, 9, 29), date(2026, 10, 8)) is True


def test_calendar_scoped_and_quarterly_tolerances_stay_on_calendar_days():
    from datetime import date

    from cnequity.quality.freshness import is_stale

    # News publishes on weekends. Saturday → Monday is two calendar days.
    assert is_stale("news_headlines", date(2026, 9, 19), date(2026, 9, 21)) is True
    assert is_stale("news_headlines", date(2026, 9, 20), date(2026, 9, 21)) is False
    # 100 calendar days reaches the next quarter; 101 does not. That span is
    # well under 100 trading sessions, so this locks the calendar unit.
    assert is_stale("northbound_holdings", date(2026, 6, 30), date(2026, 10, 8)) is False
    assert is_stale("northbound_holdings", date(2026, 6, 30), date(2026, 10, 9)) is True


def test_optional_capture_freshness_follows_config_switches(tmp_path):
    from cnequity.config import Config

    cfg = Config(data_root=tmp_path / "data")
    assert is_dataset_enabled("trade_ticks", cfg) is False
    assert is_dataset_enabled("minute_bars", cfg) is False
    assert is_dataset_enabled("minute_bars_5m", cfg) is False

    cfg.trade_ticks_enabled = True
    cfg.minute_bars_enabled = True
    cfg.minute_bars_frequencies = ["1m"]
    assert is_dataset_enabled("trade_ticks", cfg) is True
    assert is_dataset_enabled("minute_bars", cfg) is True
    assert is_dataset_enabled("minute_bars_5m", cfg) is False

    cfg.minute_bars_frequencies = ["1m", "5m"]
    assert is_dataset_enabled("minute_bars_5m", cfg) is True


def test_row_grain_agrees_with_intraday_frequency_wherever_both_are_set():
    """The descriptive field and the behavioural one must not drift apart.

    `intraday_frequency` drives fetch, checks and the reader; `row_grain` only
    describes what a row covers. A dataset holding 5m bars that advertises "1m"
    would be a catalog lying about its own contents.
    """
    from cnequity.domain.datasets import DATASETS

    for spec in DATASETS.values():
        if spec.intraday_frequency:
            assert spec.row_grain == spec.intraday_frequency, spec.name


def test_every_intraday_dataset_declares_a_row_grain():
    """Including the one that carries no `intraday_frequency` on purpose.

    trade_ticks omits `intraday_frequency` so it cannot inherit bar-shaped
    checks (see its DatasetSpec). Without `row_grain` it would then be
    indistinguishable from a daily dataset in the catalog and the dashboard,
    which is the confusion this pair of fields exists to avoid.
    """
    from cnequity.domain.datasets import DATASETS

    assert DATASETS["trade_ticks"].row_grain == "tick"
    assert DATASETS["trade_ticks"].intraday_frequency is None
    assert DATASETS["minute_bars"].row_grain == "1m"
    assert DATASETS["daily_bars"].row_grain is None


def test_the_pit_set_is_declared_once_on_the_specs():
    """`domain/pit.py` used to hold its own hand-written copy of this set."""
    from cnequity.domain import pit
    from cnequity.domain.datasets import DATASETS, PIT_DATASET_NAMES
    from cnequity.query.reader import PIT_DATASETS

    assert PIT_DATASET_NAMES == {name for name, spec in DATASETS.items() if spec.pit}
    assert "PIT_DATASET_NAMES" not in vars(pit), "derive it; do not declare it again"
    assert pit.PIT_DATASET_NAMES is PIT_DATASET_NAMES
    assert PIT_DATASETS == PIT_DATASET_NAMES


def test_each_dataset_declares_its_facts_on_its_own_entry():
    """Support levels, value rules, units and data versions used to sit in side
    tables keyed by name, applied with `replace()` after the specs were built."""
    from cnequity.domain import datasets
    from cnequity.domain.datasets import DATASETS, SUPPORT_LEVELS

    for table in ("_SUPPORT", "_VALUE_RULES", "_UNIT_CONTRACT_DEFAULTS", "FUTURES_DATASETS"):
        assert not hasattr(datasets, table), table
    assert all(spec.support in SUPPORT_LEVELS for spec in DATASETS.values())
    # pit and pit_grade are read from pit_quality, so they cannot disagree.
    for spec in DATASETS.values():
        assert spec.pit == (spec.pit_quality in ("strict", "reconstructed"))
        assert spec.pit_grade == {"strict": "strict", "reconstructed": "partial"}.get(
            spec.pit_quality, "none"
        )


def test_optional_captures_are_switched_by_their_entry():
    from types import SimpleNamespace

    from cnequity.domain.datasets import DATASETS, is_dataset_enabled

    switched = {name for name, spec in DATASETS.items() if spec.enable_switch}
    off = SimpleNamespace(best_effort_enabled=None)
    # futures_options defaults on, but it needs futures_enabled first.
    assert {name for name in DATASETS if not is_dataset_enabled(name, off)} == switched
    on = SimpleNamespace(
        futures_enabled=True,
        futures_params=True,
        trade_ticks_enabled=True,
        quote_snapshots_enabled=True,
        minute_bars_enabled=True,
        minute_bars_frequencies=("1m", "5m"),
        best_effort_enabled=None,
    )
    assert all(is_dataset_enabled(name, on) for name in DATASETS)


def test_what_load_offers_is_declared_on_the_entry():
    """These were dataset names written into `query/reader.py`."""
    from cnequity.domain.datasets import DATASETS, intraday_dataset_names
    from cnequity.query.reader import ADJUSTABLE_DATASETS

    def declaring(field):
        return {name for name, spec in DATASETS.items() if getattr(spec.read, field)}

    assert ADJUSTABLE_DATASETS == declaring("adjustable")
    assert set(intraday_dataset_names()) <= ADJUSTABLE_DATASETS
    assert declaring("universe_filter") == declaring("total_return") == {"daily_bars"}
    # Not every session-dense dataset: fetched bars have real historical
    # closures, so capping at the first gap would end daily_bars in the 1990s.
    assert declaring("coverage_end_contiguous") == {"market_breadth", "industry_index"}
