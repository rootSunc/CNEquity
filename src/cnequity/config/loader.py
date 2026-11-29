from __future__ import annotations

import logging
import math
import os
from collections.abc import Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Literal

from cnequity.config.errors import ConfigError
from cnequity.config.failure_policy import (
    DEFAULT_DAILY_FAILURE_STREAK,
    DEFAULT_RUN_FAILURE_STREAK,
    DEFAULT_RUN_FAILURE_WINDOW_HOURS,
)
from cnequity.config.logging import LoggingSettings, parse_logging
from cnequity.config.resources import (
    DEFAULT_READ_MEMORY,
    DEFAULT_READ_THREADS,
    DEFAULT_SCAN_BUDGET_ROWS,
    DuckDBResources,
    parse_resources,
)
from cnequity.config.retention import (
    DEFAULT_KEEP_DAYS,
    DEFAULT_KEEP_GENERATIONS,
    revision_keep,
    revision_keep_days,
)
from cnequity.domain.rate_limit import RateLimitSpec
from cnequity.domain.symbols import INGEST_UNIVERSES
from cnequity.meta_layout import MANIFEST_FILE, META_DIR
from cnequity.run_scope import (
    BackfillWindow,
    RunFlags,
)

logger = logging.getLogger(__name__)

#: `[financial_statement_items].statements`: which collection writes the statement items.
FINANCIAL_STATEMENT_SOURCES = frozenset({"dmsk", "f10"})
DEFAULT_WORKERS = 8
DEFAULT_BATCH_SIZE = 100
DEFAULT_MAX_RETRIES = 3
DEFAULT_RETRY_BACKOFF_SECONDS = 5
DEFAULT_BATCH_STALE_SECONDS = 3600
DEFAULT_BATCH_STALL_SECONDS = 600

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib  # type: ignore


@dataclass
class WaveConfig:
    name: str
    parallel: bool
    steps: list[str]


@dataclass
class ScheduleGroup:
    at: str
    steps: list[str]
    # Groups use the same dependency DAG as configured waves.  The default is
    # parallel so a group invocation does not silently discard independent
    # source lanes; callers may opt out for a particularly fragile source.
    parallel: bool = True
    # "daily" or "weekly" (see orchestrator/cadence.py): a weekly group fetches
    # its history datasets on the last session of each week up to ISO
    # ``weekday``; its snapshot datasets still run every session.
    cadence: str = "daily"
    weekday: int = 5


@dataclass
class EventSchedule:
    """One ``[[job.events.schedules]]`` entry: how often the timer runs an event group.

    ``group`` None runs every event group in config order, as ``cne run events``
    does. Inside ``quiet_hours`` (Beijing hours, ``"1-7"`` = 01:00-06:59,
    ``"23-6"`` wraps midnight) the spacing is ``quiet_every_minutes``. Each run
    pushes the next one out by a random 0..``jitter_seconds``, so a 15-minute
    feed does not reach the upstream on a metronome.
    """

    every_minutes: int
    group: str | None = None
    jitter_seconds: int = 0
    quiet_hours: str | None = None
    quiet_every_minutes: int = 60

    @property
    def id(self) -> str:
        return self.group or "all"


@dataclass
class FailoverDatasetSpec:
    name: str
    primary: str
    backup: str
    compare_fields: list[str] = field(default_factory=lambda: ["close"])
    price_tolerance_bps: float = 10.0
    # ``on_demand`` snapshots are written only when a route/gap-fill invokes
    # the backup source. Their absence for a clean primary day is informative,
    # not a primary-data failure. ``daily`` requires a same-day peer.
    snapshot_cadence: Literal["on_demand", "daily"] = "on_demand"
    # When true, a candidate compact is not published if the independent
    # snapshot exceeds the configured drift gate.  Missing/on-demand snapshots
    # remain informational and never create a false failure.
    revision_gate: bool = False
    # ``0`` means compare the full comparable universe; otherwise use a
    # deterministic stratified sample of this many keys.
    sample_limit: int = 500
    # Fraction of unique comparable keys allowed to exceed field tolerance.
    # The default 0.0 is intentionally fail-closed for enabled gates.
    max_drift_fraction: float = 0.0


@dataclass
class Config:
    data_root: Path
    # "demo" / "sample" for the tiny lakes `cne init --profile demo|sample`
    # writes. Whole-lake judgements read it: a five-symbol lake measured
    # against the full dataset registry reports forty absences and exits 1,
    # which tells a new user their first run failed when it did exactly what
    # it promised. Nothing else branches on it, and a production config has
    # no reason to set it.
    lake_profile: str | None = None
    workers: int = DEFAULT_WORKERS
    batch_size: int = DEFAULT_BATCH_SIZE
    max_retries: int = DEFAULT_MAX_RETRIES
    retry_backoff_seconds: int = DEFAULT_RETRY_BACKOFF_SECONDS
    batch_stale_seconds: int = DEFAULT_BATCH_STALE_SECONDS
    batch_stall_seconds: int = DEFAULT_BATCH_STALL_SECONDS
    tdx_enabled: bool = True
    tdx_min_interval_ms: int = 100
    tdx_lock_timeout_sec: float = 15.0
    tdx_servers: str = "auto"
    tdx_connect_timeout_sec: int = 10
    # Preferred standard-market host pool ("ip:port"). When set and servers=auto,
    # these are probed (in parallel) before the bundled fallback list.
    tdx_host_pool: list[str] = field(default_factory=list)
    # Test/demo escape hatch only: lets TDX adapters return fabricated rows
    # (labeled source="mock") instead of failing the batch.
    tdx_allow_mock: bool = False
    sources: dict[str, bool] = field(default_factory=dict)
    source_intervals: dict[str, float] = field(default_factory=dict)
    # Optional HTTP(S) proxy for EastMoneyClient (e.g. mainland egress for push2his).
    # Env HTTPS_PROXY / HTTP_PROXY still work when this is unset.
    # Hidden from repr like the credentials below: a proxy URL can carry
    # user:password.
    eastmoney_proxy: str | None = field(default=None, repr=False)
    # Per-request timeout for EastMoneyClient (connect+read). Keep modest so
    # overseas daily groups fail fast instead of 30s × max_retries hangs.
    eastmoney_timeout_sec: float = 15.0
    # baostock free-API pacing (full-market history sweeps).
    baostock_batch_size: int = 20
    baostock_batch_rest_seconds: float = 120.0
    # Bound direct historical ST step calls. Init uses current snapshots;
    # explicit `cne backfill trading_status` removes this bound and checkpoints
    # the full sweep while retaining the provider pacing above.
    st_history_symbols_per_run: int = 400
    # Optional Tushare Pro token: TUSHARE_TOKEN, then [sources.tushare].token_file,
    # then .token (see `_credential`). Never written to manifests, checkpoints,
    # or provenance. Every Tushare path stays off without it.
    tushare_token: str | None = field(default=None, repr=False)
    tushare_timeout_sec: float = 30.0
    # [sources.tushare].api_url: any server speaking the Tushare Pro protocol;
    # None means api.tushare.pro. Rows are stamped ``tushare`` either way.
    tushare_api_url: str | None = None
    # Optional 同花顺 official API key: HITHINK_FINANCE_API_KEY, then
    # [sources.ths_official].api_key_file, then .api_key. Never written to
    # manifests, checkpoints, or provenance. The whole source is optional: with no key every path that
    # uses it degrades to silence and the lake keeps its existing sources.
    ths_official_api_key: str | None = field(default=None, repr=False)
    #: Dotted keys of credentials written inline in the config file (`cne doctor` warns).
    inline_credentials: tuple[str, ...] = ()
    #: Where each keyed source's credential came from: env, file, inline or none.
    credential_origins: dict[str, str] = field(default_factory=dict)
    #: ``[sources.tushare].daily``: the user asked for Tushare datasets in the
    #: daily run. They join it only while the last key check passed.
    tushare_daily: bool = False
    ths_official_timeout_sec: float = 30.0
    # Verification (arbitration, cross-checks) is safe to run whenever a key is
    # present — it writes source snapshots and findings, never curated rows.
    # Backfilling content is not: it changes what the lake holds, so it stays
    # off until asked for explicitly. One flag for each, never one for both.
    ths_official_verify_enabled: bool = True
    ths_official_backfill_enabled: bool = False
    # Which instrument classes the *ingest* covers.  `instruments` lists every code TDX
    # returns, a quarter of which are ETF/LOF/fund codes that no research
    # profile selects and that no configured vendor reliably serves.  Fetching
    # them costs a quarter of every sweep, trips the EastMoney and Sina circuit
    # breakers on symbols nobody needs, and leaves their unfillable keys in the
    # interior-gap gate — which then refuses to checkpoint the whole day.
    # "all_a" keeps ST, suspended, CDR and delisted names: those are exactly
    # what this lake exists to retain.
    ingest_universe: str = "all_a"
    # An explicit extension of the daily-bar ingest scope: only ETFs with a
    # recent, replayable, positively eligible exchange-directory snapshot.
    # Keep this off by default so existing A-share lakes do not acquire a
    # fund-wide fetch obligation merely by upgrading.
    ingest_eligible_etfs: bool = False
    # Fetch exchange-listed ETF/LOF quotes independently of research eligibility.
    ingest_listed_funds: bool = False
    # How many trailing sessions the per-symbol Sina leg reconciles on a daily
    # run. TDX has no Beijing route, so all ~580 BJ symbols come through that
    # one-request-per-symbol endpoint; running daily_bars' full 5-session
    # lookback through it is ~2,900 requests a run, which is what earns HTTP
    # 456 and a vendor-wide cooldown. The tip itself now comes from the BSE
    # board snapshot (~30 paginated requests), so this only governs how deep
    # the per-symbol backstop reaches behind it.
    bj_history_lookback_days: int = 1
    daily_waves: list[WaveConfig] = field(default_factory=list)
    schedule_groups: dict[str, ScheduleGroup] = field(default_factory=dict)
    # Beijing wall-clock times the scheduled daily pipeline and its snapshot
    # catch-up run each session (orchestrator/run_window.py). The host's own
    # timezone and daylight saving never enter into it.
    daily_run_at: str = "17:30"
    stale_run_at: str = "21:00"
    # [job.maintenance]: what `cne run maintain` does after a session's daily run.
    # ISO weekday (1-7) of the whole-lake audit; 0 never runs it.
    maintenance_full_audit_weekday: int = 6
    maintenance_backup_dir: Path | None = None
    maintenance_backup_retention_days: int = 14
    maintenance_backup_retention_count: int = 30
    # Daily groups whose failed run fails maintenance at once; any other failed
    # group fails it after this many consecutive sessions (0 never escalates).
    maintenance_gate_groups: tuple[str, ...] = ("core",)
    maintenance_soft_fail_max_days: int = DEFAULT_DAILY_FAILURE_STREAK
    # [source_health].vantage: the egress label probes and health records carry.
    source_vantage: str | None = None
    # Continuous event streams. Same shape as a daily schedule group, but the
    # job they belong to runs on the natural calendar and takes its own
    # ingestion lock, so a disclosure or news sweep neither waits for the
    # evening batch nor is skipped because the market was closed.
    events_groups: dict[str, ScheduleGroup] = field(default_factory=dict)
    event_schedules: list[EventSchedule] = field(default_factory=list)
    #: Steps the config removed on purpose (``steps_remove``, ``enabled = false``).
    opted_out_steps: frozenset[str] = frozenset()
    #: ``best_effort`` datasets this config turned on (see config/layers.py).
    #: None on a hand-built Config: every dataset stays on, as before.
    best_effort_enabled: frozenset[str] | None = None
    #: ``[datasets.history_from]``: where this lake's history of a dataset begins.
    #: Days before it are not owed, though the source may serve them; a fact
    #: about this lake, so it lives here rather than in the dataset spec.
    history_from: dict[str, date] = field(default_factory=dict)
    #: ``[datasets.history_until]``: the last day this lake's history of a
    #: dataset runs to, when its only source is gone (EastMoney push2 for
    #: ``fund_flow``). Later days are not owed until a new source is set up.
    history_until: dict[str, date] = field(default_factory=dict)
    init_phases: list[str] = field(default_factory=list)
    on_demand_enabled: bool = True
    on_demand_datasets: list[str] = field(default_factory=list)
    duckdb_path: Path | None = None
    duckdb_memory_limit: str = DEFAULT_READ_MEMORY
    duckdb_threads: int = DEFAULT_READ_THREADS
    # Who owns `margin_trading` rows: "exchange" (SSE + SZSE, the bodies that
    # compile the balances) or "eastmoney". The exchange path matched EastMoney
    # exactly on every compared field and carries more securities, but SSE does
    # not publish 融券余额, so `short_balance` is null on SH rows there.
    margin_trading_source: str = "exchange"
    # Which collection writes the statement items of `financial_statement_items`:
    # "dmsk" (EastMoney's results and DMSK reports, the old path; F10 meanwhile
    # adds only the items DMSK never had and reports how it agrees on the rest)
    # or "f10" (EastMoney's F10 statements; the results report keeps only the
    # per-share and ratio indicators).
    financial_statements_source: str = "dmsk"
    adj_factors_source: str = "sina"
    adj_factors_types: list[str] = field(default_factory=lambda: ["hfq"])
    # Recompute each factor step from curated corporate_actions and report the
    # disagreement. The tolerance is a materiality threshold, not an equality
    # test: the two vendors round differently and a sub-tolerance gap says
    # nothing useful. Advisory only — it never fails the derive.
    adj_factors_crosscheck_enabled: bool = True
    adj_factors_crosscheck_tolerance_bps: float = 50.0
    adj_factors_crosscheck_error_bps: float = 200.0
    sentiment_use_snownlp: bool = False
    sentiment_news_symbol_limit: int = 50
    # Intraday capture is off by default and scoped when on. Full market 1m is
    # ~1.3M rows and ~30MB a day (6-8GB a year, several times the whole daily
    # lake), so the default scope is an index rather than every symbol.
    minute_bars_enabled: bool = False
    minute_bars_scope: str = "index:000300.SH"
    minute_bars_symbols: list[str] = field(default_factory=list)
    # Which frequencies to capture. Each lands in its own registered dataset
    # (1m -> minute_bars, 5m -> minute_bars_5m) because their horizons differ:
    # the source keeps 95 trading days of 1m against 491 of 5m.
    minute_bars_frequencies: list[str] = field(default_factory=lambda: ["1m"])
    # Concurrent TDX connections for intraday capture. 1 = one connection,
    # today's behaviour. This does NOT raise the request rate — the limiter
    # is cross-process and paces every request regardless — it only stops a
    # single lane idling on network latency between calls.
    minute_bars_fetch_workers: int = 4
    # Transaction records (分笔) get their own block rather than riding on
    # [minute_bars]. Both are opt-in intraday capture, but they are different
    # decisions by an order of magnitude: enabling 1m for an index is ~2MB a
    # day, enabling ticks for the whole market is ~60MB a day and ~20 minutes
    # of wire time. One switch must not turn on both.
    # Coverage warning thresholds retained for existing configurations. They
    # measure unresolved scope; they do not forbid independent validated facts
    # from publishing or turn a partial scope into complete evidence.
    daily_bars_unresolved_tolerance: float = 0.01
    daily_bars_tip_unresolved_tolerance: float = 0.002
    trade_ticks_enabled: bool = False
    # No 'all'. The guard is `trade_ticks_max_symbols` below, and a scope that
    # cannot be counted before it is resolved would slip past it.
    trade_ticks_scope: str = "watchlist"
    trade_ticks_symbols: list[str] = field(default_factory=list)
    # Hard ceiling on the resolved scope. A CSI300 scope resolves to ~300 and
    # therefore fails here until the user raises this deliberately — the
    # friction is the point, because the cost is theirs to accept.
    trade_ticks_max_symbols: int = 200
    trade_ticks_fetch_workers: int = 4
    # Futures and options. Off by default and outside `cne init`:
    # the equity lake does not pay for a family nobody asked for. `exchanges`
    # empty means every exchange this release can read.
    futures_enabled: bool = False
    futures_exchanges: list[str] = field(default_factory=list)
    futures_options: bool = True
    # DCE's own endpoints answer with an access challenge; "sina" fills its
    # futures from Sina, "off" leaves DCE out.
    futures_dce_route: str = "sina"
    # One-minute bars for a watchlist: `minute_products` takes each product's
    # main and second contract ("CU.SHF"), `minute_contracts` names contracts.
    futures_minute_enabled: bool = False
    futures_minute_products: list[str] = field(default_factory=list)
    futures_minute_contracts: list[str] = field(default_factory=list)
    futures_minute_max_contracts: int = 100
    # `[research] holdout_start`: evidence inventories (`cne decision-data`)
    # refuse any window reaching this date, keeping an out-of-sample period
    # unseen. Unset, every window is allowed.
    research_holdout_start: date | None = None
    failover_enabled: bool = True
    # Backfill source snapshots are an optional audit artifact. Keeping them
    # off the canonical backfill path prevents a slow backup vendor from
    # blocking the primary historical fetch.
    failover_backfill_snapshots: bool = False
    failover_datasets: list[FailoverDatasetSpec] = field(default_factory=list)
    # `daily_bars` against the exchanges' own published closes. Prices measured
    # exactly equal across the shared universe, so the price tolerance is tight
    # and a breach is an error. Turnover carries a real definitional gap — the
    # exchange daily total folds in trading a continuous-auction bar excludes —
    # so it is judged on the *share* of the universe that diverges, not on any
    # single symbol.
    exchange_audit_price_tolerance_bps: float = 10.0
    exchange_audit_turnover_tolerance_bps: float = 100.0
    exchange_audit_turnover_max_fraction: float = 0.15
    config_path: Path | None = None
    _rate_limiters: object | None = field(default=None, repr=False)
    # ``workers`` is the legacy/global scheduler budget.  Source-specific
    # pools below deliberately do not inherit platform-specific process
    # restrictions from this value; in particular, macOS daily bars use a
    # thread pool when ``tdx_daily_backend=auto``.
    #
    # These fields intentionally live after the historical dataclass fields so
    # positional Config(...) callers keep their old argument order.
    # ``None`` means "follow the legacy workers value" for daily bars and
    # derives (with the macOS HTTP exception documented in the method below).
    tdx_daily_workers: int | None = None
    tdx_daily_backend: str = "auto"
    adj_factor_workers: int | None = None
    derive_workers: int | None = None
    # Maximum in-flight requests per source.  The pacing limiter remains the
    # authoritative QPS guard; this map only bounds concurrent callers from
    # parallel DAG waves and derive pools.  ``http_workers`` is retained as a
    # spelling aliases for configs written during the migration.
    source_concurrency: dict[str, int] = field(default_factory=dict)
    http_workers: dict[str, int] = field(default_factory=dict)
    source_workers: dict[str, int] = field(default_factory=dict)
    # Immutable wire-payload archive for high-value/snapshot-only feeds.  The
    # archive lives under ``meta/raw`` and redacts request secrets before it
    # writes metadata; an empty dataset list means use the built-in critical
    # set (resolved by ``should_archive_raw``).
    raw_archive_enabled: bool = True
    raw_archive_datasets: list[str] = field(default_factory=list)
    raw_archive_compression: str = "gzip"
    raw_archive_max_payload_bytes: int | None = 32 * 1024 * 1024
    # `cne run maintain` packs archive days at least this old into two Parquet
    # files each (storage/raw_pack.py); 0 leaves every day as loose files.
    raw_archive_pack_after_days: int = 7
    # How long a source-empty observation may suppress another expensive
    # per-symbol retry.  The evidence is still invalidated by instrument /
    # status identity changes; this TTL is only a bound on a quiet source.
    # Keep the option at the end so historical positional Config(...) callers
    # retain their argument order.
    negative_evidence_ttl_days: int = 7
    # ISO weekday (1=Mon..7=Sun) on which datasets that declare a shallow
    # reconciliation window walk their full one instead. 0 disables tiering.
    deep_reconciliation_dow: int = 6
    # Probe keys this deployment's network cannot reach at all. They are still
    # measured and reported, but under `not_applicable` rather than as SLO
    # failures: a source that is absent is not a source that is degraded, and a
    # gate held open on one never closes. An egress whose IP EastMoney push2 has
    # banned lists its probes here while the ban lasts — the same host behind a
    # proxy onto an unbanned IP does not, which is exactly why this is declared
    # rather than inferred.
    slo_unreachable_sources: tuple[str, ...] = ()
    # "off" | "shadow" | "block".  The audit runs after compact, so it has
    # never been able to stop bad data reaching curated; "shadow" records what
    # it would have blocked so the gate can be switched on with evidence
    # rather than optimism.  See [quality].audit_gate.
    audit_gate: str = "shadow"
    # Full offline candidate audit; independent of post-publication run status.
    publication_gate: str = "off"
    # Keep new compatibility options at the end for the same reason. If an
    # explicit proxy fails only for push2his, this permits one retry without
    # proxy/environment routing; default-off avoids bypassing mandatory proxy
    # policies in existing deployments.
    eastmoney_direct_fallback: bool = False
    # Refuse every push2 / push2his / push2delay request before it is sent.
    # push2 bans an egress IP that crawls it too hard, and a daily run that
    # keeps knocking may keep the ban alive; this lets the IP rest while the
    # affected datasets fail fast exactly as they do under the ban.
    eastmoney_push2_paused: bool = False
    # After the first push2 refusal (403/429/5xx, a dropped connection, a
    # timeout), refuse every push2 request, on every host, until local
    # midnight. A failover to the backup hosts is what spread the 2026-09 ban.
    eastmoney_push2_breaker: bool = True
    # Hard cap on push2 requests per local day, across processes; 0 = no cap.
    # Size a deployment from its own ledger, not from another lake's counts.
    eastmoney_push2_daily_budget: int = 150
    # Serve every full-market clist caller (instruments list_date, valuation,
    # fund_flow, the clist bar fallback) from one union-field sweep per
    # closed market session instead of one sweep each.
    eastmoney_push2_shared_snapshot: bool = True
    # datacenter-web: breaker trips after this many refusals in a row (403/429/
    # 5xx, a refused/reset/dropped connection; not a slow-report timeout), or at
    # once on "busy" through every backoff. It serves most EastMoney datasets.
    eastmoney_datacenter_breaker: bool = True
    eastmoney_datacenter_breaker_strikes: int = 3
    # Fast-news lane (handshake + list host): after this many refused sweeps in a
    # row it is closed until local midnight instead of probing on every tick.
    eastmoney_news_breaker: bool = True
    eastmoney_news_breaker_strikes: int = 3
    # Requests per local day; 0 counts them (meta/rate_limits/eastmoney_guard.json)
    # without a cap. Set a cap from measured usage, not a guess: backfills of the
    # large reports legitimately need thousands.
    eastmoney_datacenter_daily_budget: int = 0
    # Optional egress-wide cap across push2 and datacenter; 0 = observe only.
    eastmoney_daily_budget: int = 0
    # Deno binary for the 同花顺 hexin-v token (adapters/ths/hexin.py); None
    # finds it on PATH or in the usual install locations.
    ths_js_runtime: str | None = None
    # Generations kept after ``cne backfill`` and ``cne run daily``. Matches
    # the existing retention count of 5. 0 keeps every generation.
    revision_keep_generations: int = DEFAULT_KEEP_GENERATIONS
    # A superseded revision is kept only if it was current within this many
    # days (0: no limit). The current revision and held ones always stay.
    revision_keep_days: int = DEFAULT_KEEP_DAYS
    # [storage.free_space]: below warn_gb retention keeps one day and `run
    # maintain` reports it; below stop_gb nothing is fetched or published. 0 is off;
    # None ("auto") scales with the disk, see storage.free_space.
    free_space_warn_gb: float | None = None
    free_space_stop_gb: float | None = None
    # Hosts that use ``eastmoney_proxy`` (a name also covers its subdomains);
    # the others connect directly. Empty sends every EastMoney host through it.
    eastmoney_proxy_hosts: tuple[str, ...] = ()
    # ``[storage].publish``: "generation" publishes revision generations (and
    # syncs the lake catalog); "catalog" has migrated writers publish into the
    # lake catalog only, through ``storage.lake_write``.
    storage_publish: str = "generation"
    # The run's backfill window: one frozen value instead of loose
    # ``_backfill*`` attributes. Read it with ``run_scope.backfill_of`` and
    # change it with ``run_scope.set_backfill``. Last, so positional callers
    # keep their argument order; hidden from repr like other runtime state.
    backfill_window: BackfillWindow = field(default_factory=BackfillWindow, repr=False)
    # One-off switches a command sets for this run; see ``run_scope.RunFlags``.
    run_flags: RunFlags = field(default_factory=RunFlags, repr=False)
    duckdb_resources: dict[str, DuckDBResources] = field(default_factory=dict)
    query_scan_budget_rows: int = DEFAULT_SCAN_BUDGET_ROWS
    run_failure_window_hours: int = DEFAULT_RUN_FAILURE_WINDOW_HOURS
    run_failure_streak: int = DEFAULT_RUN_FAILURE_STREAK
    logging: LoggingSettings = field(default_factory=LoggingSettings)

    def __post_init__(self) -> None:
        """Normalize path-like fields for programmatic configurations.

        ``load_config`` already constructs ``Path`` objects, but callers that
        instantiate ``Config(data_root="...")`` should get the same effective
        behaviour.  This is especially important for the cross-process source
        limiter, which derives its shared ledger below ``meta_root``.
        """
        # ``load_config`` resolves data roots before constructing Config.  Do
        # the same for programmatic callers so manifests, staging and shared
        # limiter ledgers never depend on the process working directory.
        # ``absolute`` removes cwd dependence while preserving a configured
        # symlink.  Storage boundaries intentionally inspect that lexical path
        # and reject symlinked lake roots instead of silently following them.
        self.data_root = _absolute(Path(self.data_root).expanduser())
        if self.duckdb_path is not None:
            self.duckdb_path = Path(self.duckdb_path).expanduser().resolve()
        if self.config_path is not None:
            self.config_path = Path(self.config_path).expanduser().resolve()

    def rate_limit(self, source: str) -> None:
        self._validate_source_limits()
        if self._rate_limiters is None:
            from cnequity.adapters.throttle import SourceRateLimiters

            self._rate_limiters = SourceRateLimiters(self)
        self._rate_limiters.wait(source)  # type: ignore[union-attr]

    def defer_source(self, source: str, seconds: float) -> None:
        """Share a source cooling-off deadline with all local processes."""
        self._validate_source_limits()
        if self._rate_limiters is None:
            from cnequity.adapters.throttle import SourceRateLimiters

            self._rate_limiters = SourceRateLimiters(self)
        limiters = self._rate_limiters
        if hasattr(limiters, "defer"):
            limiters.defer(source, seconds)  # type: ignore[union-attr]

    @contextmanager
    def source_slot(
        self, source: str, *, metrics: dict | None = None, timeout: float | None = None
    ):
        """Hold one in-flight slot for an upstream request, without pacing it."""
        self._validate_source_limits()
        if self._rate_limiters is None:
            from cnequity.adapters.throttle import SourceRateLimiters

            self._rate_limiters = SourceRateLimiters(self)
        limiters = self._rate_limiters
        if hasattr(limiters, "slot"):
            with limiters.slot(source, metrics=metrics, timeout=timeout):  # type: ignore[union-attr]
                yield
        else:
            # Keep custom limiter doubles working; the real implementation is
            # always SourceRateLimiters and therefore always has a slot.
            yield

    @contextmanager
    def source_request(
        self, source: str, *, metrics: dict | None = None, timeout: float | None = None
    ):
        """Pace and bound one actual request to *source*.

        The context is deliberately request-scoped: callers must enter it
        immediately around ``get``/``post``/wire calls and leave it in a
        ``finally`` path.  This makes a slow request count toward the same
        cap as concurrent DAG waves and separate worker processes.
        """
        self._validate_source_limits()
        if self._rate_limiters is None:
            from cnequity.adapters.throttle import SourceRateLimiters

            self._rate_limiters = SourceRateLimiters(self)
        limiters = self._rate_limiters
        if hasattr(limiters, "request"):
            with limiters.request(source, metrics=metrics, timeout=timeout):  # type: ignore[union-attr]
                yield
        else:
            self.rate_limit(source)
            with self.source_slot(source, metrics=metrics, timeout=timeout):
                yield

    def _validate_source_limits(self) -> None:
        """Reject invalid explicit source caps before a limiter is built."""
        errors = _interval_errors(self)
        if errors:
            raise ValueError("; ".join(errors))
        for field_name, limits in (
            ("source_concurrency", self.source_concurrency),
            ("http_workers", self.http_workers),
            ("source_workers", self.source_workers),
        ):
            if not isinstance(limits, Mapping):
                raise ValueError(
                    f"orchestrator source concurrency {field_name} must be a mapping; "
                    f"got {limits!r}"
                )
            for source, value in limits.items():
                if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                    raise ValueError(
                        f"orchestrator source concurrency {field_name}[{source!r}] "
                        f"must be a positive integer; got {value!r}"
                    )

    def tdx_daily_worker_count(self) -> int:
        """Return the effective daily-bars lane count.

        ``tdx_daily_workers`` is intentionally optional for backwards
        compatibility.  Old Linux configs therefore retain their previous
        process-pool width, while old macOS configs remain conservative (the
        platform backend below uses threads and can be raised explicitly).
        """
        value = self.workers if self.tdx_daily_workers is None else self.tdx_daily_workers
        return max(1, int(value))

    def tdx_daily_executor(self) -> str:
        """Resolve the daily-bars executor to ``thread`` or ``process``."""
        import sys

        mode = str(self.tdx_daily_backend or "auto").strip().lower()
        if mode in {"thread", "threads", "threadpool"}:
            return "thread"
        if mode in {"process", "processes", "processpool"}:
            # Keep the public API safe even when a caller bypasses
            # ``validate_config`` and constructs Config directly.  The wire
            # client starts a heartbeat thread and must never be forked on
            # macOS.
            return "thread" if sys.platform == "darwin" else "process"
        # The wire client owns a heartbeat thread and is not fork-safe.  A
        # thread pool is therefore the safe default on macOS/Windows; Linux
        # keeps the established process isolation unless explicitly changed.
        return "thread" if sys.platform in {"darwin", "win32"} else "process"

    def source_concurrency_for(self, source: str, default: int | None = None) -> int:
        """Return a positive in-flight cap for *source*.

        ``source_concurrency`` wins over the migration alias ``http_workers``.
        A caller may provide a pool-local fallback; without one the global
        derive/scheduler budget is the conservative fallback.
        """
        self._validate_source_limits()
        value = self.source_concurrency.get(source)
        if value is None:
            value = self.http_workers.get(source)
        if value is None:
            value = self.source_workers.get(source)
        if value is None:
            value = default if default is not None else self.workers
        # Never turn an invalid explicit limit into one usable worker.  That
        # silently defeats the operator's safety budget and can overload a
        # source; ``validate_config`` reports the same condition before a CLI
        # run starts, while programmatic callers get a fail-closed error here.
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError(
                f"source concurrency for {source!r} must be a positive integer; got {value!r}"
            )
        return value

    # Public aliases used by callers that describe this setting as a worker
    # cap rather than a concurrency cap.  Keep one implementation so both
    # spellings have identical precedence and fallback behaviour.
    def should_archive_raw(self, dataset: str) -> bool:
        """Whether source payloads for *dataset* should be retained."""
        if not self.raw_archive_enabled:
            return False
        if self.raw_archive_datasets:
            return dataset in self.raw_archive_datasets
        # Keep the default focused: these payloads are either hard to replay,
        # point-in-time sensitive, or have no honest historical source.
        from cnequity.domain.datasets import DATASETS, history_mode_for

        # ``regulatory_events`` is absent on purpose: it is derived from
        # ``announcement_index`` rows, so the wire capture that backs it is the
        # announcement one. Archiving it again would store the same CNINFO
        # pages twice under two dataset names.
        if dataset == "margin_trading":
            # The EastMoney path is on the core source protocol (stage 4): its
            # pages (about nine a day) are kept so a parser change is replayed
            # offline. The exchange path keeps nothing yet.
            return self.margin_trading_source == "eastmoney"
        return dataset in {
            "announcement_index",
            "financial_statement_items",
            "share_structure",
            "shareholder_counts",
            "top_holders",
            "corporate_actions",
            # Backfillable, but a day's consensus is only seen live: the
            # rolling capture is the point-in-time record of each forecast.
            "economic_calendar",
        } or (
            # A snapshot this config can replay by date (a keyed history source
            # with its credentials) has an honest historical source after all.
            dataset in DATASETS and history_mode_for(DATASETS[dataset], self) == "snapshot_only"
        )

    def adj_factor_worker_count(self) -> int:
        """Return the effective adjustment-factor worker budget."""
        import sys

        value = self.adj_factor_workers
        if value is None:
            if self.derive_workers is not None:
                value = self.derive_workers
            elif sys.platform == "darwin":
                # The legacy macOS default is ``workers = 1`` because it
                # guarded the TDX process pool.  Adjustment factors use
                # independent HTTP clients, so retaining that value here
                # needlessly serialized a safe network-bound derive.
                value = 4
            else:
                value = self.workers
        return max(1, int(value))

    def tdx_rate_limit_spec(self) -> RateLimitSpec | None:
        if not self.tdx_enabled:
            return None
        self._validate_source_limits()
        return RateLimitSpec(
            str(self.rate_limit_root),
            "tdx_protocol",
            max(
                self.tdx_min_interval_ms / 1000.0,
                self.source_intervals.get("tdx_protocol", 0.0),
            ),
            self.tdx_lock_timeout_sec,
            # Fall back to the TDX lane width, not the global ``workers``
            # budget.  This cap is a socket-level semaphore; when it is
            # tighter than the pool feeding it, every TDX lane serializes
            # behind it.  ``cne config create`` writes ``workers = 1`` on
            # macOS/Windows, so the old fallback silently collapsed the whole
            # L0/L1 fan-out to one in-flight request on a default install.
            self.source_concurrency_for("tdx_protocol", self.tdx_daily_worker_count()),
            str(self.rate_limit_root),
            self.tdx_lock_timeout_sec,
        )

    @property
    def rate_limit_root(self) -> Path:
        """One local ledger directory for HTTP and wire traffic on this egress."""
        return rate_limit_root_override() or self.meta_root / "rate_limits"

    @property
    def manifest_path(self) -> Path:
        return self.meta_root / MANIFEST_FILE

    @property
    def staging_root(self) -> Path:
        return self.data_root / "staging"

    @property
    def curated_root(self) -> Path:
        return self.data_root / "curated"

    @property
    def derived_root(self) -> Path:
        return self.data_root / "derived"

    @property
    def meta_root(self) -> Path:
        return self.data_root / META_DIR

    @property
    def backup_root(self) -> Path:
        """Where `cne run maintain` writes metadata archives."""
        return self.maintenance_backup_dir or self.data_root / "backups"


def _expand(path_str: str, data_root: Path, base: Path | None = None) -> Path:
    path = Path(path_str.replace("{data.root}", str(data_root))).expanduser()
    if base is not None and not path.is_absolute():
        path = base / path
    return path.resolve()


def _credential(
    sources_raw: dict, table: str, key: str, env: str, base: Path
) -> tuple[str | None, bool]:
    """A credential, and whether the config file holds it inline.

    The environment variable wins, then ``<key>_file`` (read relative to the
    config's directory), then the inline value. A file is what a scheduled run
    needs: launchd and cron do not start from the login shell, so a credential
    exported in ``~/.zshrc`` never reaches them, while an inline one sits in a
    file that gets copied, backed up and pasted into bug reports.
    """
    section = sources_raw.get(table)
    section = section if isinstance(section, dict) else {}
    inline = str(section.get(key) or "").strip() or None
    value = os.environ.get(env, "").strip() or None
    if value is None and section.get(f"{key}_file"):
        path = Path(str(section[f"{key}_file"])).expanduser()
        if not path.is_absolute():
            path = base / path
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except OSError:
            raise ConfigError(f"[sources.{table}].{key}_file: cannot read {path}") from None
        value = lines[0].strip() if lines and lines[0].strip() else None
        if value is None:
            raise ConfigError(f"[sources.{table}].{key}_file: {path} is empty")
    return value or inline, inline is not None


def _credential_origin(sources_raw: dict, keyed, value: str | None) -> str:
    """``env``, ``file``, ``inline`` or ``none``, in the order ``_credential`` prefers them."""
    if value is None:
        return "none"
    if os.environ.get(keyed.env, "").strip():
        return "env"
    section = sources_raw.get(keyed.id)
    if isinstance(section, dict) and section.get(f"{keyed.key}_file"):
        return "file"
    return "inline"


def _absolute(path: Path) -> Path:
    """Normalize a path to an absolute lexical path without following links."""
    return Path(os.path.abspath(os.fspath(path)))


def rate_limit_root_override() -> Path | None:
    """The shared egress ledger directory, including for callers without a lake."""
    value = os.environ.get("CNE_RATE_LIMIT_ROOT")
    return _absolute(Path(value).expanduser()) if value else None


def _parse_proxy_hosts(raw: object) -> tuple[str, ...]:
    """``[sources.eastmoney].proxy_hosts``: a list of bare host names."""
    if not isinstance(raw, list) or not all(isinstance(item, str) for item in raw):
        raise ConfigError("[sources.eastmoney].proxy_hosts must be a list of host names")
    hosts = tuple(item.strip().lower().rstrip(".") for item in raw)
    bad = [host for host in hosts if not host or "/" in host or ":" in host]
    if bad:
        raise ConfigError(f"[sources.eastmoney].proxy_hosts: {bad!r} — give host names, not URLs")
    return hosts


def _parse_tdx_host_pool(hosts_raw: object) -> list[str]:
    """Parse ``[tdx_protocol.hosts]``: a flat list, or {standard, extended}.

    Only ``standard`` (A-share main sites) feed stock/index fetches; extended
    (HK/futures) hosts do not serve A-share bars, so they are ignored here.
    """
    if isinstance(hosts_raw, list):
        entries = hosts_raw
    elif isinstance(hosts_raw, dict):
        entries = hosts_raw.get("standard", [])
    else:
        entries = []
    pool: list[str] = []
    for entry in entries:
        text = str(entry).strip()
        if ":" in text:
            pool.append(text)
    return pool


def _optional_date(value) -> date | None:
    """A TOML date (bare `2025-01-01`) or its quoted string form."""
    if value is None or value == "":
        return None
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


def push2_paused_by_env() -> bool:
    """Whether ``CNE_PUSH2_PAUSED`` forces push2 off, ahead of the config file."""
    return os.environ.get("CNE_PUSH2_PAUSED", "").strip().lower() in {"1", "true", "yes", "on"}


_WARNED_LEGACY_ROOTS: set[Path] = set()


def _data_root(raw: dict, base: Path | None = None) -> Path:
    """``[data].root``, a relative value read against *base* (the config's directory).

    Relative roots used to resolve against the working directory, so the same
    file named a different lake depending on where the command ran — a cron
    line without its ``cd`` built a second, empty lake. Anchoring them to the
    file is what every other config format does. A root written under the old
    rule keeps working while only its working-directory reading exists, with
    a warning until ``cne config upgrade`` pins it.
    """
    value = Path(raw.get("data", {}).get("root", "./data/cnequity")).expanduser()
    if value.is_absolute() or base is None:
        return _absolute(value)
    anchored = _absolute(base / value)
    legacy = legacy_relative_root(value, base)
    if legacy is not None:
        if legacy not in _WARNED_LEGACY_ROOTS:
            # Once per process: `cne serve` re-reads the root on every poll.
            _WARNED_LEGACY_ROOTS.add(legacy)
            logger.warning(
                "[data].root = %r is relative and now resolves against the config file's "
                "directory (%s), which does not exist; using %s, where it resolved before. "
                "Run `cne config upgrade` to write the absolute path.",
                value.as_posix(),
                anchored,
                legacy,
            )
        return legacy
    return anchored


def legacy_relative_root(value: Path, base: Path) -> Path | None:
    """The working-directory reading of a relative root, when only that one exists."""
    if value.is_absolute():
        return None
    anchored = _absolute(base / value)
    legacy = _absolute(value)
    if anchored != legacy and not anchored.exists() and legacy.exists():
        return legacy
    return None


def configured_data_root(path: str | Path) -> Path:
    """The ``data.root`` *path* names now, resolved exactly as ``load_config`` does.

    A long-running process holds the lake it started on; this lets it notice
    the file has since been pointed somewhere else without loading the rest.
    """
    config_path = Path(path).expanduser().resolve()
    with open(config_path, "rb") as f:
        return _data_root(tomllib.load(f), config_path.parent)


#: Old key spellings the loader still reads, as ``(table, old key, table, new
#: key)``; ``sources.*`` stands for every ``[sources.<name>]`` table. Within a
#: table the new key wins, so an old key next to it is ignored.
#: ``cne config upgrade`` rewrites them; loading one logs a warning.
RENAMED_KEYS: tuple[tuple[str, str, str, str], ...] = (
    ("orchestrator", "tdx_daily_executor", "orchestrator", "tdx_daily_backend"),
    ("derive", "workers", "orchestrator", "derive_workers"),
    # A source's in-flight cap; the loader takes the first spelling present.
    ("sources.*", "concurrency", "sources.*", "max_concurrency"),
    ("sources.*", "max_in_flight", "sources.*", "max_concurrency"),
    ("sources.*", "workers", "sources.*", "max_concurrency"),
)


@dataclass(frozen=True)
class RenamedKey:
    """An old key found in a config, and the key that replaces it."""

    old_table: str
    old_key: str
    new_table: str
    new_key: str
    #: The new key, or an earlier old spelling, already sets the value: the
    #: old key is ignored and only needs deleting.
    shadowed: bool


def renamed_keys(raw: Mapping) -> list[RenamedKey]:
    """Each old key spelling *raw* uses, in ``RENAMED_KEYS`` order."""
    found: list[RenamedKey] = []
    claimed: set[tuple[str, str]] = set()
    sources = raw.get("sources")
    source_tables = (
        [f"sources.{name}" for name, val in sources.items() if isinstance(val, Mapping)]
        if isinstance(sources, Mapping)
        else []
    )
    for old_table, old_key, new_table, new_key in RENAMED_KEYS:
        tables = (
            [(t, t) for t in source_tables]
            if old_table == "sources.*"
            else [(old_table, new_table)]
        )
        for old, new in tables:
            table = _dotted_table(raw, old)
            if not isinstance(table, Mapping) or old_key not in table:
                continue
            target = _dotted_table(raw, new)
            shadowed = (new, new_key) in claimed or (
                isinstance(target, Mapping) and new_key in target
            )
            claimed.add((new, new_key))
            found.append(RenamedKey(old, old_key, new, new_key, shadowed))
    return found


def _dotted_table(raw: Mapping, dotted: str):
    node = raw
    for part in dotted.split("."):
        node = node.get(part) if isinstance(node, Mapping) else None
    return node


_WARNED_RENAMES: set[tuple[str, str]] = set()


def _warn_renamed_keys(raw: Mapping) -> None:
    for item in renamed_keys(raw):
        if (item.old_table, item.old_key) in _WARNED_RENAMES:
            continue
        # Once per process: `cne serve` re-reads the config on every poll.
        _WARNED_RENAMES.add((item.old_table, item.old_key))
        logger.warning(
            "[%s] %s is an old name for [%s] %s%s; run `cne config upgrade` to rewrite it.",
            item.old_table,
            item.old_key,
            item.new_table,
            item.new_key,
            " (ignored: the new name is already set)" if item.shadowed else "",
        )


#: ``[datasets]`` keys of the switch from ``meta/state`` to the coverage planner
#: (0.25). Every dataset now plans from the coverage ledger; a config that still
#: names them loads, and is told the keys do nothing.
RETIRED_DATASET_KEYS = ("planned", "planner_only")


def _warn_retired_dataset_keys(datasets_raw: Mapping) -> None:
    for key in RETIRED_DATASET_KEYS:
        if key in datasets_raw and ("datasets", key) not in _WARNED_RENAMES:
            _WARNED_RENAMES.add(("datasets", key))
            logger.warning(
                "[datasets] %s no longer does anything: every dataset's coverage comes from "
                "the coverage planner; remove the key.",
                key,
            )


def _dataset_dates(section, key: str) -> dict[str, date]:
    """``[datasets.<key>]``: dataset name to a date this lake bounds its history by."""
    from cnequity.domain.datasets import DATASETS

    if not isinstance(section, dict):
        raise ConfigError(f"datasets.{key} must be a table of dataset = date")
    out: dict[str, date] = {}
    for name, value in section.items():
        if name not in DATASETS:
            raise ConfigError(f"datasets.{key} names an unknown dataset: {name}")
        if isinstance(value, str):
            try:
                value = date.fromisoformat(value)
            except ValueError:
                raise ConfigError(f"datasets.{key}.{name} must be a date, not {value!r}") from None
        if type(value) is not date:
            raise ConfigError(f"datasets.{key}.{name} must be a date, not {value!r}")
        out[name] = value
    return out


def _minimum_int(raw: dict, key: str, default: int, minimum: int) -> int:
    value = raw.get(key, default)
    if type(value) is not int or value < minimum:
        raise ConfigError(f"{key} must be an integer >= {minimum}")
    return value


def load_config(path: str | Path) -> Config:
    from cnequity.config.layers import BEST_EFFORT_KEY, OPTED_OUT_KEY, effective_raw

    config_path = Path(path).expanduser().resolve()
    with open(config_path, "rb") as f:
        raw = effective_raw(tomllib.load(f))
    opted_out_steps = frozenset(raw.pop(OPTED_OUT_KEY, ()))
    best_effort_enabled = frozenset(raw.pop(BEST_EFFORT_KEY, ()))
    datasets_raw = raw.pop("datasets", None) or {}
    history_from = _dataset_dates(datasets_raw.get("history_from", {}), "history_from")
    history_until = _dataset_dates(datasets_raw.get("history_until", {}), "history_until")
    for name in history_from.keys() & history_until.keys():
        if history_until[name] < history_from[name]:
            raise ConfigError(f"datasets.history_until.{name} is before its history_from")
    _warn_retired_dataset_keys(datasets_raw)
    _warn_renamed_keys(raw)

    data_root = _data_root(raw, config_path.parent)
    lake_profile = raw.get("data", {}).get("profile") or None
    orch = raw.get("orchestrator", {})
    tdx = raw.get("tdx_protocol", {})
    sources_raw = raw.get("sources", {})
    derive_raw = raw.get("derive", {})

    # Worker budgets are deliberately parsed independently.  ``workers`` is
    # the legacy/global budget; specialized pools may opt in without changing
    # the behaviour of an existing config.  Accept both ``http_workers`` and
    # ``source_concurrency`` while the latter becomes the canonical spelling.
    source_concurrency: dict[str, int] = {}
    http_workers: dict[str, int] = {}
    http_raw = raw.get("http", {})
    source_workers: dict[str, int] = {}
    for key, target in (
        ("source_concurrency", source_concurrency),
        ("http_workers", http_workers),
        ("source_workers", source_workers),
    ):
        candidate_maps = (
            derive_raw.get(key, {}) if isinstance(derive_raw, dict) else {},
            http_raw.get(key, {}) if isinstance(http_raw, dict) else {},
            raw.get(key, {}),
            orch.get(key, {}),
        )
        for raw_limits in candidate_maps:
            if not isinstance(raw_limits, dict):
                if raw_limits not in ({}, None):
                    # Preserve a malformed map as a validation sentinel.  If
                    # it were dropped here, the limiter would silently fall
                    # back to the global worker budget.
                    target[f"<invalid:{key}>"] = raw_limits  # type: ignore[assignment]
                continue
            for source, value in raw_limits.items():
                # Preserve malformed values so ``validate_config`` can report
                # the offending source/key instead of silently dropping the
                # safety limit and falling back to the global worker count.
                # TOML integer values remain ints; floats, strings and bools
                # are intentionally left untouched and fail validation.
                target[str(source)] = value  # type: ignore[assignment]

    sources: dict[str, bool] = {}
    source_intervals: dict[str, float] = {}
    eastmoney_proxy: str | None = None
    eastmoney_direct_fallback = False
    eastmoney_proxy_hosts: tuple[str, ...] = ()
    eastmoney_push2_paused = False
    eastmoney_push2_breaker = True
    eastmoney_push2_daily_budget = 150
    eastmoney_push2_shared_snapshot = True
    eastmoney_datacenter_breaker = True
    eastmoney_datacenter_breaker_strikes = 3
    eastmoney_news_breaker = True
    eastmoney_news_breaker_strikes = 3
    eastmoney_datacenter_daily_budget = 0
    eastmoney_daily_budget = 0
    # datacenter's own lane (source "eastmoney_dc"). It ran at 0.5 s / 4 in
    # flight for months without a busy reply; this halves the peak rate.
    datacenter_interval = 1.0
    datacenter_concurrency: object = 2
    ths_js_runtime: str | None = None
    # push2's own pacing lane (source "eastmoney_push2"): one request in flight,
    # one every few seconds. A ~60-page sweep takes ~4 minutes this way.
    push2_interval = 4.0
    push2_concurrency: object = 1
    eastmoney_timeout_sec = 15.0
    baostock_batch_size = 20
    baostock_batch_rest_seconds = 120.0
    from cnequity.config.keyed_sources import (
        KEYED_SOURCES,
        TUSHARE_DAILY_GROUP,
        tushare_daily_steps,
    )

    credentials: dict[str, str | None] = {}
    credential_origins: dict[str, str] = {}
    inline_names: list[str] = []
    for keyed in KEYED_SOURCES.values():
        value, inline = _credential(sources_raw, keyed.id, keyed.key, keyed.env, config_path.parent)
        credentials[keyed.attr] = value
        if inline:
            inline_names.append(f"sources.{keyed.id}.{keyed.key}")
        credential_origins[keyed.id] = _credential_origin(sources_raw, keyed, value)
    inline_credentials = tuple(inline_names)
    tushare_token = credentials["tushare_token"]
    ths_official_api_key = credentials["ths_official_api_key"]
    tushare_timeout_sec = 30.0
    tushare_api_url: str | None = None
    tushare_daily = False
    ths_official_timeout_sec = 30.0
    ths_official_verify_enabled = True
    ths_official_backfill_enabled = False
    for name, val in sources_raw.items():
        if isinstance(val, dict):
            sources[name] = bool(val.get("enabled", True))
            if "min_interval_seconds" in val:
                source_intervals[name] = val["min_interval_seconds"]
            # Source-local caps are convenient for operators because the
            # interval and the concurrency contract live beside each other.
            # ``max_concurrency`` is canonical; the shorter spellings are
            # accepted for compatibility with early migration configs.
            for key in ("max_concurrency", "concurrency", "max_in_flight", "workers"):
                if key in val:
                    # Keep the raw value for fail-closed validation.  A
                    # malformed source-local value must not disappear and
                    # silently inherit the global worker budget.
                    source_concurrency[name] = val[key]  # type: ignore[assignment]
                    break
            if name == "eastmoney" and val.get("proxy"):
                eastmoney_proxy = str(val["proxy"]).strip() or None
            if name == "eastmoney" and val.get("proxy_hosts") is not None:
                eastmoney_proxy_hosts = _parse_proxy_hosts(val["proxy_hosts"])
            if name == "eastmoney" and val.get("direct_fallback") is not None:
                eastmoney_direct_fallback = bool(val["direct_fallback"])
            if name == "eastmoney" and val.get("push2_paused") is not None:
                eastmoney_push2_paused = bool(val["push2_paused"])
            if name == "eastmoney" and val.get("push2_breaker") is not None:
                eastmoney_push2_breaker = bool(val["push2_breaker"])
            if name == "eastmoney" and val.get("push2_daily_budget") is not None:
                eastmoney_push2_daily_budget = int(val["push2_daily_budget"])
            if name == "eastmoney" and val.get("push2_shared_snapshot") is not None:
                eastmoney_push2_shared_snapshot = bool(val["push2_shared_snapshot"])
            if name == "eastmoney" and val.get("push2_min_interval_seconds") is not None:
                push2_interval = val["push2_min_interval_seconds"]
            if name == "eastmoney" and val.get("push2_max_concurrency") is not None:
                push2_concurrency = val["push2_max_concurrency"]
            if name == "eastmoney" and val.get("datacenter_breaker") is not None:
                eastmoney_datacenter_breaker = bool(val["datacenter_breaker"])
            if name == "eastmoney" and val.get("datacenter_breaker_strikes") is not None:
                eastmoney_datacenter_breaker_strikes = int(val["datacenter_breaker_strikes"])
            if name == "eastmoney" and val.get("news_breaker") is not None:
                eastmoney_news_breaker = bool(val["news_breaker"])
            if name == "eastmoney" and val.get("news_breaker_strikes") is not None:
                eastmoney_news_breaker_strikes = int(val["news_breaker_strikes"])
            if name == "eastmoney" and val.get("datacenter_daily_budget") is not None:
                eastmoney_datacenter_daily_budget = int(val["datacenter_daily_budget"])
            if name == "eastmoney" and val.get("daily_budget") is not None:
                eastmoney_daily_budget = int(val["daily_budget"])
            if name == "eastmoney" and val.get("datacenter_min_interval_seconds") is not None:
                datacenter_interval = val["datacenter_min_interval_seconds"]
            if name == "eastmoney" and val.get("datacenter_max_concurrency") is not None:
                datacenter_concurrency = val["datacenter_max_concurrency"]
            if name == "ths" and val.get("js_runtime"):
                ths_js_runtime = str(val["js_runtime"]).strip() or None
            if name == "eastmoney" and val.get("timeout_sec") is not None:
                eastmoney_timeout_sec = float(val["timeout_sec"])
            # No eastmoney batch_size / batch_rest_seconds: the batch cool-down
            # is a baostock mechanism. Parsing them here made them look wired up
            # while every EastMoney sweep ran on min_interval_seconds alone.
            # Unknown keys are ignored, so configs still carrying them load fine.
            if name == "baostock":
                if val.get("batch_size") is not None:
                    baostock_batch_size = int(val["batch_size"])
                if val.get("batch_rest_seconds") is not None:
                    baostock_batch_rest_seconds = float(val["batch_rest_seconds"])
            if name == "tushare":
                if val.get("timeout_sec") is not None:
                    tushare_timeout_sec = float(val["timeout_sec"])
                if val.get("api_url"):
                    tushare_api_url = str(val["api_url"]).strip().rstrip("/") or None
                tushare_daily = bool(val.get("daily", False))
            if name == "ths_official":
                if val.get("timeout_sec") is not None:
                    ths_official_timeout_sec = float(val["timeout_sec"])
                if val.get("verify") is not None:
                    ths_official_verify_enabled = bool(val["verify"])
                if val.get("backfill") is not None:
                    ths_official_backfill_enabled = bool(val["backfill"])
        else:
            sources[name] = bool(val)
    # An explicit [sources.eastmoney_push2] or source_concurrency entry wins.
    source_intervals.setdefault("eastmoney_push2", push2_interval)
    source_concurrency.setdefault("eastmoney_push2", push2_concurrency)  # type: ignore[arg-type]
    source_intervals.setdefault("eastmoney_dc", datacenter_interval)
    source_concurrency.setdefault("eastmoney_dc", datacenter_concurrency)  # type: ignore[arg-type]
    # 同花顺 data pages (money-flow fallback): one page every 3 s. Its list pages
    # have returned 401 after ~20 quick requests; the lane shares the `ths`
    # in-flight cap, which ths_pages keeps at 1.
    source_intervals.setdefault("ths_data", 3.0)
    # Historical constituent files are also network requests. These lanes
    # were absent from the example and previously ran without any spacing.
    source_intervals.setdefault("sw", 1.0)
    source_intervals.setdefault("cni", 1.0)
    source_concurrency.setdefault("sw", 1)
    source_concurrency.setdefault("cni", 1)
    # The scheduler's late stale-only pass sets this so it never touches push2.
    if push2_paused_by_env():
        eastmoney_push2_paused = True

    daily_waves: list[WaveConfig] = []
    for wave in raw.get("job", {}).get("daily", {}).get("waves", []):
        daily_waves.append(
            WaveConfig(
                name=wave["name"],
                parallel=bool(wave.get("parallel", True)),
                steps=list(wave.get("steps", [])),
            )
        )

    schedule_groups: dict[str, ScheduleGroup] = {}
    daily_run_at = str(raw.get("job", {}).get("daily", {}).get("run_at", "17:30")).strip()
    stale_run_at = str(raw.get("job", {}).get("stale", {}).get("run_at", "21:00")).strip()
    maintenance_raw = raw.get("job", {}).get("maintenance", {}) or {}
    backup_dir_raw = str(maintenance_raw.get("backup_dir") or "").strip()
    maintenance_backup_dir = (
        _expand(backup_dir_raw, data_root, config_path.parent) if backup_dir_raw else None
    )
    groups_raw = raw.get("job", {}).get("daily", {}).get("groups", {})
    for name, group in groups_raw.items():
        schedule_groups[name] = ScheduleGroup(
            at=group.get("at", "16:00"),
            steps=list(group.get("steps", [])),
            parallel=bool(group.get("parallel", True)),
            cadence=str(group.get("cadence", "daily")).strip().lower(),
            weekday=int(group.get("weekday", 5)),
        )

    if tushare_daily and TUSHARE_DAILY_GROUP not in schedule_groups:
        # The user's switch, not a default: the group runs only while the
        # Tushare key passes its check (see `cadence.group_is_runnable`).
        schedule_groups[TUSHARE_DAILY_GROUP] = ScheduleGroup(
            at=daily_run_at, steps=tushare_daily_steps(), parallel=True
        )

    events_groups: dict[str, ScheduleGroup] = {}
    events_raw = raw.get("job", {}).get("events", {}).get("groups", {})
    for name, group in events_raw.items():
        events_groups[name] = ScheduleGroup(
            at=group.get("at", "08:00"),
            steps=list(group.get("steps", [])),
            parallel=bool(group.get("parallel", True)),
        )

    event_schedules: list[EventSchedule] = []
    for entry in raw.get("job", {}).get("events", {}).get("schedules", []) or []:
        if not isinstance(entry, dict):
            raise ValueError("[[job.events.schedules]] entries must be tables")
        group = entry.get("group")
        event_schedules.append(
            EventSchedule(
                every_minutes=int(entry.get("every_minutes", 60)),
                group=str(group) if group not in (None, "", "all") else None,
                jitter_seconds=int(entry.get("jitter_seconds", 0)),
                quiet_hours=str(entry["quiet_hours"]) if entry.get("quiet_hours") else None,
                quiet_every_minutes=int(entry.get("quiet_every_minutes", 60)),
            )
        )

    query_raw = raw.get("query", {})
    if not isinstance(query_raw, dict):
        raise ConfigError("[query] must be a table")
    scan_budget = _minimum_int(query_raw, "scan_budget_rows", DEFAULT_SCAN_BUDGET_ROWS, 1)
    duckdb_raw = raw.get("duckdb", {})
    if not isinstance(duckdb_raw, dict):
        raise ConfigError("[duckdb] must be a table")
    duckdb_resources = parse_resources(
        duckdb_raw, lambda value: _expand(value, data_root, config_path.parent)
    )
    duckdb_path_str = duckdb_raw.get("path")
    duckdb_path = (
        _expand(duckdb_path_str, data_root, config_path.parent)
        if duckdb_path_str
        else data_root / "duckdb" / "cnequity.duckdb"
    )

    on_demand = raw.get("on_demand", {})
    adj_raw = raw.get("adj_factors", {})
    margin_raw = raw.get("margin_trading", {})
    fsi_raw = raw.get("financial_statement_items", {})
    statements_source = str(fsi_raw.get("statements", "dmsk"))
    if statements_source not in FINANCIAL_STATEMENT_SOURCES:
        raise ConfigError(
            "[financial_statement_items].statements must be one of "
            f"{sorted(FINANCIAL_STATEMENT_SOURCES)}, got {statements_source!r}"
        )
    sentiment_raw = raw.get("sentiment", {})
    failover_raw = raw.get("failover", {})
    exchange_audit_raw = raw.get("exchange_audit", {})
    incremental_raw = raw.get("incremental", {})
    quality_raw = raw.get("quality", {})
    if not isinstance(quality_raw, dict):
        quality_raw = {}
    raw_archive_raw = raw.get("raw_archive", {})
    if not isinstance(raw_archive_raw, dict):
        raw_archive_raw = {}
    pack_after_days = raw_archive_raw.get("pack_after_days", 7)
    if (
        isinstance(pack_after_days, bool)
        or not isinstance(pack_after_days, int)
        or pack_after_days < 0
    ):
        raise ValueError("[raw_archive].pack_after_days must be an integer >= 0")
    failover_datasets: list[FailoverDatasetSpec] = []
    for item in failover_raw.get("datasets", []):
        failover_datasets.append(
            FailoverDatasetSpec(
                name=str(item["name"]),
                primary=str(item.get("primary", "tdx_protocol")),
                backup=str(item.get("backup", "eastmoney")),
                compare_fields=list(item.get("compare_fields", ["close"])),
                price_tolerance_bps=float(item.get("price_tolerance_bps", 10.0)),
                snapshot_cadence=str(item.get("snapshot_cadence", "on_demand")),
                revision_gate=bool(item.get("revision_gate", False)),
                sample_limit=int(item.get("sample_limit", 500)),
                max_drift_fraction=float(item.get("max_drift_fraction", 0.0)),
            )
        )

    minute_raw = raw.get("minute_bars", {})
    ticks_raw = raw.get("trade_ticks", {})
    futures_raw = raw.get("futures", {})
    init_raw = raw.get("job", {}).get("init", {})
    phases_block = init_raw.get("phases", init_raw)
    init_phases = list(phases_block.get("names", init_raw.get("names", [])))
    adj_factor_workers_raw = orch.get(
        "adj_factor_workers",
        adj_raw.get("workers", adj_raw.get("fetch_workers")),
    )
    derive_workers_raw = orch.get("derive_workers", derive_raw.get("workers"))

    storage_raw = raw.get("storage") or {}
    if not isinstance(storage_raw, dict):
        raise ValueError("[storage] must be a table")
    retention_raw = storage_raw.get("retention") or {}
    if not isinstance(retention_raw, dict):
        raise ValueError("[storage.retention] must be a table")
    revision_keep_generations = revision_keep(
        None, retention_raw.get("keep_generations", DEFAULT_KEEP_GENERATIONS)
    )
    revision_keep_days_value = revision_keep_days(
        None, retention_raw.get("keep_days", DEFAULT_KEEP_DAYS)
    )
    free_space_raw = storage_raw.get("free_space") or {}
    if not isinstance(free_space_raw, dict):
        raise ValueError("[storage.free_space] must be a table")
    free_space_gb = {}
    for key in ("warn_gb", "stop_gb"):
        value = free_space_raw.get(key, "auto")
        if value == "auto":
            free_space_gb[key] = None
            continue
        if isinstance(value, bool) or not isinstance(value, int | float) or value < 0:
            raise ValueError(f'[storage.free_space].{key} must be "auto" or a number >= 0')
        free_space_gb[key] = float(value)
    warn_gb, stop_gb = free_space_gb["warn_gb"], free_space_gb["stop_gb"]
    if warn_gb and stop_gb is not None and stop_gb > warn_gb:
        raise ValueError("[storage.free_space].stop_gb must not be above warn_gb")
    storage_publish = storage_raw.get("publish", "generation")
    if storage_publish not in ("generation", "catalog"):
        raise ValueError('[storage].publish must be "generation" or "catalog"')

    if "default" in raw.get("universe", {}):
        # Parsed into `universe_default` for a long time and read by nothing:
        # `load()` resolves its universe from the call and the profile, never
        # from config. Keep loading the file — an operator who wrote this down
        # is not wrong about wanting it, only about it working.
        logger.warning(
            "[universe].default is not read by anything and has no effect; "
            "pass profile= (or universe=) to load() instead"
        )

    ingest_eligible_etfs = raw.get("universe", {}).get("ingest_eligible_etfs", False)
    if not isinstance(ingest_eligible_etfs, bool):
        raise ValueError("[universe].ingest_eligible_etfs must be true or false")
    ingest_listed_funds = raw.get("universe", {}).get("ingest_listed_funds", False)
    if not isinstance(ingest_listed_funds, bool):
        raise ValueError("[universe].ingest_listed_funds must be true or false")

    cfg = Config(
        data_root=data_root,
        lake_profile=str(lake_profile) if lake_profile else None,
        workers=int(orch.get("workers", DEFAULT_WORKERS)),
        tdx_daily_workers=(
            int(orch["tdx_daily_workers"]) if orch.get("tdx_daily_workers") is not None else None
        ),
        tdx_daily_backend=str(
            orch.get("tdx_daily_backend", orch.get("tdx_daily_executor", "auto"))
        ),
        adj_factor_workers=(
            int(adj_factor_workers_raw) if adj_factor_workers_raw is not None else None
        ),
        derive_workers=(int(derive_workers_raw) if derive_workers_raw is not None else None),
        source_concurrency=source_concurrency,
        http_workers=http_workers,
        source_workers=source_workers,
        raw_archive_enabled=bool(raw_archive_raw.get("enabled", True)),
        raw_archive_datasets=[str(item) for item in raw_archive_raw.get("datasets", [])],
        raw_archive_compression=str(raw_archive_raw.get("compression", "gzip")),
        raw_archive_pack_after_days=pack_after_days,
        raw_archive_max_payload_bytes=(
            int(raw_archive_raw["max_payload_bytes"])
            if raw_archive_raw.get("max_payload_bytes") is not None
            else None
        ),
        batch_size=int(orch.get("batch_size", DEFAULT_BATCH_SIZE)),
        max_retries=int(orch.get("max_retries", DEFAULT_MAX_RETRIES)),
        retry_backoff_seconds=int(orch.get("retry_backoff_seconds", DEFAULT_RETRY_BACKOFF_SECONDS)),
        batch_stale_seconds=int(orch.get("batch_stale_seconds", DEFAULT_BATCH_STALE_SECONDS)),
        batch_stall_seconds=int(orch.get("batch_stall_seconds", DEFAULT_BATCH_STALL_SECONDS)),
        tdx_enabled=bool(tdx.get("enabled", True)),
        tdx_min_interval_ms=int(tdx.get("min_interval_ms", 100)),
        tdx_lock_timeout_sec=float(tdx.get("lock_timeout_sec", 15.0)),
        tdx_servers=str(tdx.get("servers", "auto")),
        tdx_connect_timeout_sec=int(tdx.get("connect_timeout_sec", 10)),
        tdx_host_pool=_parse_tdx_host_pool(tdx.get("hosts", {})),
        tdx_allow_mock=bool(tdx.get("allow_mock", False)),
        sources=sources,
        source_intervals=source_intervals,
        eastmoney_proxy=eastmoney_proxy,
        eastmoney_direct_fallback=eastmoney_direct_fallback,
        eastmoney_proxy_hosts=eastmoney_proxy_hosts,
        eastmoney_push2_paused=eastmoney_push2_paused,
        eastmoney_push2_breaker=eastmoney_push2_breaker,
        eastmoney_push2_daily_budget=eastmoney_push2_daily_budget,
        eastmoney_push2_shared_snapshot=eastmoney_push2_shared_snapshot,
        eastmoney_datacenter_breaker=eastmoney_datacenter_breaker,
        eastmoney_datacenter_breaker_strikes=eastmoney_datacenter_breaker_strikes,
        eastmoney_news_breaker=eastmoney_news_breaker,
        eastmoney_news_breaker_strikes=eastmoney_news_breaker_strikes,
        eastmoney_datacenter_daily_budget=eastmoney_datacenter_daily_budget,
        eastmoney_daily_budget=eastmoney_daily_budget,
        ths_js_runtime=ths_js_runtime,
        revision_keep_generations=revision_keep_generations,
        revision_keep_days=revision_keep_days_value,
        free_space_warn_gb=free_space_gb["warn_gb"],
        free_space_stop_gb=free_space_gb["stop_gb"],
        storage_publish=storage_publish,
        eastmoney_timeout_sec=eastmoney_timeout_sec,
        baostock_batch_size=baostock_batch_size,
        baostock_batch_rest_seconds=baostock_batch_rest_seconds,
        tushare_token=tushare_token,
        tushare_timeout_sec=tushare_timeout_sec,
        tushare_api_url=tushare_api_url,
        ths_official_api_key=ths_official_api_key,
        inline_credentials=inline_credentials,
        credential_origins=credential_origins,
        tushare_daily=tushare_daily,
        ths_official_timeout_sec=ths_official_timeout_sec,
        ths_official_verify_enabled=ths_official_verify_enabled,
        ths_official_backfill_enabled=ths_official_backfill_enabled,
        ingest_universe=str(raw.get("universe", {}).get("ingest", "all_a")).strip().lower(),
        ingest_eligible_etfs=ingest_eligible_etfs,
        ingest_listed_funds=ingest_listed_funds,
        bj_history_lookback_days=int(
            raw.get("sources", {}).get("sina_bars", {}).get("reconciliation_lookback_days", 1)
        ),
        daily_waves=daily_waves,
        schedule_groups=schedule_groups,
        daily_run_at=daily_run_at,
        stale_run_at=stale_run_at,
        maintenance_full_audit_weekday=int(maintenance_raw.get("full_audit_weekday", 6)),
        maintenance_backup_dir=maintenance_backup_dir,
        maintenance_backup_retention_days=int(maintenance_raw.get("backup_retention_days", 14)),
        maintenance_backup_retention_count=int(maintenance_raw.get("backup_retention_count", 30)),
        maintenance_gate_groups=tuple(
            str(g) for g in maintenance_raw.get("gate_groups", ["core"]) or []
        ),
        maintenance_soft_fail_max_days=int(
            maintenance_raw.get("soft_fail_max_days", DEFAULT_DAILY_FAILURE_STREAK)
        ),
        source_vantage=str((raw.get("source_health") or {}).get("vantage") or "").strip() or None,
        events_groups=events_groups,
        event_schedules=event_schedules,
        opted_out_steps=opted_out_steps,
        best_effort_enabled=best_effort_enabled,
        history_from=history_from,
        history_until=history_until,
        init_phases=init_phases,
        on_demand_enabled=bool(on_demand.get("enabled", True)),
        on_demand_datasets=list(on_demand.get("datasets", [])),
        duckdb_path=duckdb_path,
        duckdb_memory_limit=duckdb_resources["read"].memory_limit,
        duckdb_threads=duckdb_resources["read"].threads,
        duckdb_resources=duckdb_resources,
        query_scan_budget_rows=scan_budget,
        logging=parse_logging(raw.get("logging", {})),
        margin_trading_source=str(margin_raw.get("source", "exchange")),
        financial_statements_source=statements_source,
        adj_factors_source=str(adj_raw.get("source", "sina")),
        adj_factors_types=list(adj_raw.get("adjust_types", ["hfq"])),
        adj_factors_crosscheck_enabled=bool(adj_raw.get("crosscheck_enabled", True)),
        adj_factors_crosscheck_tolerance_bps=float(adj_raw.get("crosscheck_tolerance_bps", 50.0)),
        adj_factors_crosscheck_error_bps=float(adj_raw.get("crosscheck_error_bps", 200.0)),
        sentiment_use_snownlp=bool(sentiment_raw.get("use_snownlp", False)),
        sentiment_news_symbol_limit=int(sentiment_raw.get("news_symbol_limit", 50)),
        minute_bars_enabled=bool(minute_raw.get("enabled", False)),
        minute_bars_scope=str(minute_raw.get("scope", "index:000300.SH")),
        minute_bars_symbols=list(minute_raw.get("symbols", [])),
        minute_bars_frequencies=list(minute_raw.get("frequencies", ["1m"])),
        minute_bars_fetch_workers=int(minute_raw.get("fetch_workers", 4)),
        trade_ticks_enabled=bool(ticks_raw.get("enabled", False)),
        trade_ticks_scope=str(ticks_raw.get("scope", "watchlist")),
        trade_ticks_symbols=list(ticks_raw.get("symbols", [])),
        trade_ticks_max_symbols=int(ticks_raw.get("max_symbols", 200)),
        trade_ticks_fetch_workers=int(ticks_raw.get("fetch_workers", 4)),
        futures_enabled=bool(futures_raw.get("enabled", False)),
        futures_exchanges=[str(x).strip().upper() for x in futures_raw.get("exchanges", [])],
        futures_options=bool(futures_raw.get("options", True)),
        futures_dce_route=str(futures_raw.get("dce_route", "sina")).strip().lower(),
        futures_minute_enabled=bool(futures_raw.get("minute_enabled", False)),
        futures_minute_products=[
            str(x).strip().upper() for x in futures_raw.get("minute_products", [])
        ],
        futures_minute_contracts=[
            str(x).strip().upper() for x in futures_raw.get("minute_contracts", [])
        ],
        futures_minute_max_contracts=int(futures_raw.get("minute_max_contracts", 100)),
        research_holdout_start=_optional_date(raw.get("research", {}).get("holdout_start")),
        failover_enabled=bool(failover_raw.get("enabled", True)),
        failover_backfill_snapshots=bool(failover_raw.get("backfill_snapshots", False)),
        failover_datasets=failover_datasets,
        exchange_audit_price_tolerance_bps=float(
            exchange_audit_raw.get("price_tolerance_bps", 10.0)
        ),
        exchange_audit_turnover_tolerance_bps=float(
            exchange_audit_raw.get("turnover_tolerance_bps", 100.0)
        ),
        exchange_audit_turnover_max_fraction=float(
            exchange_audit_raw.get("turnover_max_fraction", 0.15)
        ),
        negative_evidence_ttl_days=int(incremental_raw.get("negative_evidence_ttl_days", 7)),
        deep_reconciliation_dow=int(incremental_raw.get("deep_reconciliation_dow", 6)),
        slo_unreachable_sources=tuple(
            str(value).strip()
            for value in (raw.get("sources", {}).get("slo", {}).get("unreachable", []) or [])
            if str(value).strip()
        ),
        run_failure_window_hours=_minimum_int(
            quality_raw, "run_failure_window_hours", DEFAULT_RUN_FAILURE_WINDOW_HOURS, 1
        ),
        run_failure_streak=_minimum_int(
            quality_raw, "run_failure_streak", DEFAULT_RUN_FAILURE_STREAK, 0
        ),
        audit_gate=str(quality_raw.get("audit_gate", "shadow")).strip().lower(),
        publication_gate=str(quality_raw.get("publication_gate", "off")).strip().lower(),
        config_path=config_path,
    )
    return cfg


def _interval_errors(cfg: Config) -> list[str]:
    values = {
        "tdx_protocol.min_interval_ms": cfg.tdx_min_interval_ms,
        **{
            f"sources.{key}.min_interval_seconds": value
            for key, value in cfg.source_intervals.items()
        },
    }
    return [
        f"{key} must be a finite number >= 0"
        for key, value in values.items()
        if isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value < 0
    ]


def validate_config(cfg: Config) -> list[str]:
    import sys

    import cnequity.steps  # noqa: F401 — register steps
    from cnequity.orchestrator.registry import STEP_REGISTRY

    errors: list[str] = _interval_errors(cfg)
    if cfg.workers < 1:
        errors.append("orchestrator.workers must be >= 1")
    if cfg.tdx_daily_workers is not None and cfg.tdx_daily_workers < 1:
        errors.append("orchestrator.tdx_daily_workers must be >= 1")
    if cfg.adj_factor_workers is not None and cfg.adj_factor_workers < 1:
        errors.append("orchestrator.adj_factor_workers must be >= 1")
    if cfg.derive_workers is not None and cfg.derive_workers < 1:
        errors.append("orchestrator.derive_workers must be >= 1")
    backend = str(cfg.tdx_daily_backend or "auto").strip().lower()
    if backend not in {
        "auto",
        "thread",
        "threads",
        "threadpool",
        "process",
        "processes",
        "processpool",
    }:
        errors.append("orchestrator.tdx_daily_backend must be 'auto', 'thread', or 'process'")
    import re as _re

    for key in ("daily_run_at", "stale_run_at"):
        value = str(getattr(cfg, key, ""))
        match = _re.fullmatch(r"(\d{1,2}):(\d{2})", value)
        if not match or int(match.group(1)) > 23 or int(match.group(2)) > 59:
            section = "job.daily" if key == "daily_run_at" else "job.stale"
            errors.append(f"{section}.run_at must be Beijing time HH:MM; got {value!r}")
    seen_schedules: set[str] = set()
    for spec in getattr(cfg, "event_schedules", None) or []:
        where = f"job.events.schedules[{spec.id}]"
        if spec.id in seen_schedules:
            errors.append(f"{where}: two schedules for the same event group")
        seen_schedules.add(spec.id)
        if spec.group is not None and spec.group not in (cfg.events_groups or {}):
            errors.append(f"{where}: unknown event group {spec.group!r}")
        if not 1 <= spec.every_minutes <= 1440 or not 1 <= spec.quiet_every_minutes <= 1440:
            errors.append(f"{where}: every_minutes and quiet_every_minutes must be 1-1440")
        if not 0 <= spec.jitter_seconds <= 3600:
            errors.append(f"{where}: jitter_seconds must be 0-3600")
        if spec.quiet_hours is not None:
            match = _re.fullmatch(r"(\d{1,2})-(\d{1,2})", spec.quiet_hours)
            if not match or int(match[1]) > 23 or int(match[2]) > 23 or match[1] == match[2]:
                errors.append(f"{where}: quiet_hours must be Beijing hours like '1-7' or '23-6'")
    vantage = getattr(cfg, "source_vantage", None)
    if vantage:
        from cnequity.diagnostics.source_health import validate_vantage

        try:
            validate_vantage(vantage)
        except ValueError as exc:
            errors.append(f"source_health.vantage: {exc}")
    if not 0 <= int(getattr(cfg, "maintenance_full_audit_weekday", 6)) <= 7:
        errors.append("job.maintenance.full_audit_weekday must be 0 (never) or an ISO weekday 1-7")
    unknown_gate = sorted(
        set(getattr(cfg, "maintenance_gate_groups", ()) or ())
        - set(getattr(cfg, "schedule_groups", {}) or {})
    )
    # The default names `core`; only a list someone wrote is held to the schedule.
    explicit_gate = tuple(getattr(cfg, "maintenance_gate_groups", ())) != ("core",)
    if unknown_gate and explicit_gate and getattr(cfg, "schedule_groups", None):
        errors.append(
            "job.maintenance.gate_groups names groups the schedule does not have: "
            + ", ".join(unknown_gate)
        )
    for key in ("backup_retention_days", "backup_retention_count", "soft_fail_max_days"):
        if int(getattr(cfg, f"maintenance_{key}", 0)) < 0:
            errors.append(f"job.maintenance.{key} must be 0 (no limit) or positive")
    for name, group in (getattr(cfg, "schedule_groups", None) or {}).items():
        if getattr(group, "cadence", "daily") not in {"daily", "weekly"}:
            errors.append(
                f"job.daily.groups.{name}.cadence must be 'daily' or 'weekly'; "
                f"got {group.cadence!r}"
            )
        if not 1 <= int(getattr(group, "weekday", 5)) <= 7:
            errors.append(
                f"job.daily.groups.{name}.weekday must be an ISO weekday 1-7; got {group.weekday!r}"
            )
    for field_name, limits in (
        ("source_concurrency", cfg.source_concurrency),
        ("http_workers", cfg.http_workers),
        ("source_workers", cfg.source_workers),
    ):
        if not isinstance(limits, Mapping):
            errors.append(
                f"orchestrator source concurrency {field_name} must be a mapping; got {limits!r}"
            )
            continue
        for source, value in limits.items():
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                errors.append(
                    f"orchestrator source concurrency {field_name}[{source!r}] "
                    f"must be a positive integer; "
                    f"got {value!r}"
                )
                continue
            if str(source).strip().lower() == "baostock" and value > 1:
                errors.append(
                    f"orchestrator source concurrency {field_name}[{source!r}] "
                    "must be 1: BaoStock allows one connection at a time"
                )
    # The TDX client is not fork-safe; ProcessPool on macOS is the OOM / BrokenProcessPool
    # footgun that wiped notes under load. Refuse the unsafe combo loudly.
    if sys.platform == "darwin" and cfg.workers > 1:
        errors.append(
            "orchestrator.workers must be 1 on macOS "
            "(TDX client + ProcessPool fork is unsafe; use workers = 1)"
        )
    if sys.platform == "darwin" and backend in {"process", "processes", "processpool"}:
        errors.append(
            "orchestrator.tdx_daily_backend must not be process on macOS "
            "(TDX client is not fork-safe; use thread or auto)"
        )
    if cfg.batch_size < 1:
        errors.append("orchestrator.batch_size must be >= 1")
    if cfg.batch_stall_seconds < 0:
        errors.append("orchestrator.batch_stall_seconds must be >= 0")
    if not 0 <= cfg.deep_reconciliation_dow <= 7:
        errors.append("[incremental].deep_reconciliation_dow must be 0-7 (0 disables tiering)")
    if cfg.negative_evidence_ttl_days < 0:
        errors.append("[incremental].negative_evidence_ttl_days must be >= 0")
    if cfg.bj_history_lookback_days < 1:
        errors.append("[sources.sina_bars].reconciliation_lookback_days must be >= 1")
    if cfg.ingest_universe not in INGEST_UNIVERSES:
        known = ", ".join(sorted(INGEST_UNIVERSES))
        errors.append(f"[universe].ingest must be one of: {known}")
    if cfg.audit_gate not in {"off", "shadow", "block"}:
        errors.append("[quality].audit_gate must be one of: off, shadow, block")
    if cfg.publication_gate not in {"off", "shadow", "block"}:
        errors.append("[quality].publication_gate must be one of: off, shadow, block")
    if cfg.raw_archive_compression not in {"gzip", "none"}:
        errors.append("[raw_archive].compression must be 'gzip' or 'none'")
    if cfg.raw_archive_max_payload_bytes is not None and cfg.raw_archive_max_payload_bytes < 1:
        errors.append("[raw_archive].max_payload_bytes must be >= 1")
    if cfg.raw_archive_datasets:
        from cnequity.domain.datasets import DATASETS

        unknown_raw = sorted(set(cfg.raw_archive_datasets) - set(DATASETS))
        if unknown_raw:
            errors.append(
                "[raw_archive].datasets contains unknown dataset(s): " + ", ".join(unknown_raw)
            )
    servers = cfg.tdx_servers.strip()
    if servers.lower() != "auto" and ":" not in servers:
        errors.append("[tdx_protocol].servers must be 'auto' or host:port")
    if cfg.tdx_connect_timeout_sec < 1:
        errors.append("[tdx_protocol].connect_timeout_sec must be >= 1")
    if cfg.tdx_min_interval_ms < 0:
        errors.append("[tdx_protocol].min_interval_ms must be >= 0")
    if cfg.tdx_lock_timeout_sec <= 0:
        errors.append("[tdx_protocol].lock_timeout_sec must be > 0")
    # Demo/sample configs support reading a small lake and deliberately omit
    # production scheduling. `run daily` checks for waves before executing.
    if not cfg.daily_waves and cfg.lake_profile not in {"demo", "sample"}:
        errors.append("job.daily.waves must define at least one wave")

    from cnequity.domain.datasets import DATASETS, intraday_datasets

    known_sources: set[str] = set()
    for ds_spec in DATASETS.values():
        known_sources.add(ds_spec.primary_source)
        if ds_spec.backup_source:
            known_sources.add(ds_spec.backup_source)
        if ds_spec.backfill_source:
            known_sources.add(ds_spec.backfill_source)

    seen_failover_names: set[str] = set()
    for spec in cfg.failover_datasets:
        if spec.snapshot_cadence not in {"on_demand", "daily"}:
            errors.append(
                f"failover dataset {spec.name!r}: snapshot_cadence must be 'on_demand' or 'daily'"
            )
        if spec.sample_limit < 0:
            errors.append(f"failover dataset {spec.name!r}: sample_limit must be >= 0")
        if not 0.0 <= spec.max_drift_fraction <= 1.0:
            errors.append(
                f"failover dataset {spec.name!r}: max_drift_fraction must be between 0 and 1"
            )
        if spec.name in seen_failover_names:
            errors.append(f"[[failover.datasets]]: duplicate entry for {spec.name!r}")
        seen_failover_names.add(spec.name)
        if spec.name not in DATASETS:
            errors.append(
                f"[[failover.datasets]]: {spec.name!r} is not a registered dataset "
                f"(available: {', '.join(sorted(DATASETS))})"
            )
        if spec.primary not in known_sources:
            errors.append(
                f"failover dataset {spec.name!r}: unknown primary source {spec.primary!r} "
                f"(known sources: {', '.join(sorted(known_sources))})"
            )
        if spec.backup not in known_sources:
            errors.append(
                f"failover dataset {spec.name!r}: unknown backup source {spec.backup!r} "
                f"(known sources: {', '.join(sorted(known_sources))})"
            )

    # Each frequency must have a dataset to land in, or its rows would have
    # nowhere to go and its horizon nowhere to be declared.
    known_frequencies = intraday_datasets()
    for frequency in cfg.minute_bars_frequencies:
        if frequency not in known_frequencies:
            errors.append(
                f"[minute_bars].frequencies: {frequency!r} has no registered dataset "
                f"(available: {', '.join(sorted(known_frequencies))})"
            )
    if cfg.minute_bars_enabled and not cfg.minute_bars_frequencies:
        errors.append("[minute_bars].enabled = true but frequencies is empty")
    if cfg.minute_bars_fetch_workers < 1:
        errors.append("[minute_bars].fetch_workers must be >= 1")

    scope = (cfg.trade_ticks_scope or "").strip()
    if scope == "all":
        # Rejected here rather than at run time: a full-market tick sweep is
        # ~9,600 requests and ~60MB a day, and finding that out twenty minutes
        # into a run is finding out too late.
        errors.append(
            "[trade_ticks].scope = 'all' is not supported — a full-market tick sweep "
            "is ~9,600 requests and ~60MB per session. Use 'watchlist' or "
            "'index:<symbol>', and raise [trade_ticks].max_symbols deliberately."
        )
    elif scope and scope != "watchlist" and not scope.startswith("index:"):
        errors.append(
            f"[trade_ticks].scope {scope!r} is not understood "
            "(expected 'watchlist' or 'index:<symbol>')"
        )
    if cfg.trade_ticks_enabled and scope == "watchlist" and not cfg.trade_ticks_symbols:
        errors.append("[trade_ticks].scope = 'watchlist' but symbols is empty")
    if cfg.trade_ticks_max_symbols < 1:
        errors.append("[trade_ticks].max_symbols must be >= 1")
    if cfg.trade_ticks_fetch_workers < 1:
        errors.append("[trade_ticks].fetch_workers must be >= 1")

    from cnequity.adapters.futures_exchange import SUPPORTED_EXCHANGES

    for exchange in cfg.futures_exchanges:
        if exchange not in SUPPORTED_EXCHANGES:
            errors.append(
                f"[futures].exchanges: {exchange!r} is not readable by this release "
                f"(available: {', '.join(SUPPORTED_EXCHANGES)})"
            )
    if cfg.futures_minute_max_contracts < 1:
        errors.append("[futures].minute_max_contracts must be >= 1")
    if (
        cfg.futures_minute_enabled
        and not cfg.futures_minute_products
        and not cfg.futures_minute_contracts
    ):
        errors.append(
            "[futures].minute_enabled = true but minute_products and minute_contracts are empty"
        )
    if cfg.futures_dce_route not in {"sina", "official", "off"}:
        errors.append(
            f"[futures].dce_route: {cfg.futures_dce_route!r} is not understood "
            "(expected 'sina', 'official' or 'off')"
        )

    referenced: list[tuple[str, str]] = []
    for wave in cfg.daily_waves:
        if not wave.steps:
            errors.append(f"wave '{wave.name}' has no steps")
        for step in wave.steps:
            referenced.append((f"wave '{wave.name}'", step))

    for group_name, group in cfg.schedule_groups.items():
        for step in group.steps:
            referenced.append((f"group '{group_name}'", step))

    for group_name, group in cfg.events_groups.items():
        if not group.steps:
            errors.append(f"events group '{group_name}' has no steps")
        for step in group.steps:
            referenced.append((f"events group '{group_name}'", step))

    for location, step in referenced:
        if step not in STEP_REGISTRY:
            errors.append(f"{location}: unknown step '{step}' (not registered)")

    errors.extend(_events_group_errors(cfg, STEP_REGISTRY))
    return errors


def _events_group_errors(cfg: Config, step_registry: Mapping[str, object]) -> list[str]:
    """Check what may be scheduled as a 7x24 event stream.

    The events job is exempt from the trading-day gate, and that exemption is
    only honest for feeds whose date axis is the natural calendar. Scheduling a
    session dataset there would ask a source for a day the market never held —
    and, because the two jobs hold different locks, scheduling the same step in
    both would let the daily batch and an event sweep ingest one dataset at the
    same time. Both are configuration mistakes, caught before a run starts.
    """
    from cnequity.domain.datasets import calendar_scope_datasets
    from cnequity.orchestrator.registry import FINALIZE_STEP_GROUPS

    if not cfg.events_groups:
        return []

    calendar_steps = calendar_scope_datasets()
    daily_steps = {step for wave in cfg.daily_waves for step in wave.steps}
    daily_steps |= {step for group in cfg.schedule_groups.values() for step in group.steps}

    errors: list[str] = []
    for group_name, group in cfg.events_groups.items():
        for step in group.steps:
            entry = step_registry.get(step)
            if entry is None or getattr(entry, "group", "") in FINALIZE_STEP_GROUPS:
                # Unknown steps are reported by the caller; a finalize step
                # (compact) publishes whatever the group staged and belongs to
                # every job.
                continue
            if step not in calendar_steps:
                errors.append(
                    f"events group '{group_name}': '{step}' is a trading-session dataset. "
                    "The events job runs on natural days, so only calendar-scoped feeds "
                    f"belong here ({', '.join(sorted(calendar_steps))})"
                )
            elif step in daily_steps:
                errors.append(
                    f"events group '{group_name}': '{step}' is also scheduled in the daily "
                    "job. The two jobs hold different locks and would ingest it twice — "
                    "remove it from [job.daily]"
                )
    return errors
