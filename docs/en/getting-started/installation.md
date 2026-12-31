# Install and upgrade

Install and confirm the version with two commands; if you are upgrading an existing lake, look up the target version in the table below.

Use Python 3.11 or newer on macOS, Linux, or Windows. The package installs DuckDB 2.0 or newer as a dependency. Real collection requires access to the configured upstream sources. The [offline sample](quickstart.md#offline-sample) verifies installation and querying. On a machine with little memory or disk, read [Machines with little memory or disk](configuration.md#small-machines) first.

```bash
python -m pip install cnequity
cne --version
```

To develop the software, install from the [source repository](https://github.com/rootSunc/CNEquity) with `python -m pip install -e ./src/equitylake_core -e .` (the lake engine, `equitylake-core`, is a separate distribution in the same repository), or just `uv sync`. `pip install .` of the repository root resolves the pinned engine from PyPI, so that engine version must already be published. Published packages include the dashboard bundle.

## Choose the upgrade instructions {#upgrades-and-compatibility}

Check the installed version with `cne --version`. Read the target version's [release notes](https://github.com/rootSunc/CNEquity/releases) and [dataset migrations](https://github.com/rootSunc/CNEquity/tree/main/contracts/migrations). The software, dataset schemas, and published data revisions are versioned independently.

| Target | Lake upgrade entry point |
|---|---|
| 0.28.0 | Run `cne upgrade --apply` once after upgrading: `trading_status` moves from one file per month to one per year (rows unchanged, about 1.5 minutes); the catalog is backed up and the pre-upgrade snapshot held first, and daily runs continue until then. Fast news now comes from Sina; news missed since 13 November can be backfilled from THS for the last ~25 days with `cne backfill news_headlines --start … --end …`, while 5–9 November cannot be recovered. `news_breaker` and `news_breaker_strikes` under `[sources.eastmoney]` no longer have an effect and can be removed. |
| 0.29.0 | Run `cne upgrade --apply` once after upgrading: it publishes the delisting evidence strict research profiles check into the lake as the `delisting_evidence` dataset. `pip install -U cnequity` also installs the lake engine `equitylake-core`. `cne repair` `status-traded`, `stock-listing-dates`, `fund-volume` and `corporate-action-gaps` are gone and now run in daily maintenance; remove them from scripts. `cne run daily` and `cne backfill` still work and suggest `cne sync`. Maintenance merges the small files of partitions that ended more than 35 days ago; its first run on an existing lake takes longer than usual. If the operations page kept every start button disabled with “a scheduled daily update or closing catch-up is running” while nothing ran (#78), upgrading clears it; no lock needs deleting by hand. |
| 0.30.0 | This release has no lake migration to run by hand. `pip install -U cnequity` installs the lake engine `equitylake-core` 0.3.3. Wait for any running `cne` process, including the old timer and old `cne serve` jobs, to finish, then run `cne schedule install` again. Bare `cne derive` only lists targets; publishing needs a name. A `degraded` derive now exits non-zero. Update scripts that depended on either behaviour. The first daily run after upgrading re-derives the last 45 days of `industry_index` and `market_breadth`. The optional `quote_snapshots` dataset stays off unless you enable it. |
| 0.31.0 | This release has no lake migration to run by hand. `pip install -U cnequity` installs the lake engine `equitylake-core` 0.4.0. If an existing lake has Beijing daily bars for only the last session, run `cne backfill daily_bars --start <the lake's start date>` to fill them. A daily run or event stream exits 1 when a dataset was not fetched, and `cne status --datasets --gate` lets only the core datasets decide the result by default. Update scripts that depended on the old exit code or gate. |
| 0.34.0 | This release has no lake migration to run by hand, and existing lakes stay readable. `pip install -U cnequity` installs the lake engine `equitylake-core` 0.5.1. Code that reads financial statements, share structure, shareholder counts, top holders or announcements through `open_lake()` must now pass `as_of=`, or `versions=True` for every historical version. Pass `include_otc=True` to read the daily bars and adjustment factors of Beijing securities from before their listing. The same question now returns the same data as `load()`, so rerun research that relied on the old results. |
| 0.33.0 | Requires equitylake-core 0.5.x. Daily updates write a release manifest to meta/latest_release.json. Existing snapshots remain readable. Record new receipts when using the new reader. The first daily update recomputes the last 45 days of `market_breadth` as `v2`; run `cne derive market_breadth` once for older days. If your config lists the `core` steps itself, move `market_breadth` from `macro_risk` to `core`. |
| 0.32.0 | This release has no lake migration to run by hand. `pip install -U cnequity` installs the lake engine `equitylake-core` 0.4.1. On macOS, run `cne schedule install` again so existing scheduled tasks are no longer throttled on CPU and disk I/O. Default TDX concurrency rises to 16 with a 20 ms interval, and `fetch_workers` under `[minute_bars]` and `[trade_ticks]` is now unset by default (using the TDX in-flight cap); raise `[tdx_protocol].min_interval_ms` back to 100 if servers throttle or time out. Configs that list explicit group steps instead of using `extends = "builtin"` can run `cne config upgrade` to add new steps such as `etf_shares` and `convertible_bonds`. Existing lakes can optionally backfill new history: `cne backfill etf_shares --start 2012-01-04` for ETF shares, `cne repair index-snapshots --refresh-sources --apply` for the five CSI indices, `cne backfill instruments` followed by `daily_bars` for public REITs, STAR bond ETFs and STAR LOFs, and `cne backfill valuation_metrics --start 2001-01-01 --end 2015-12-31` for pre-2016 delisted valuations. |
| Other versions | Use the matching release notes. When skipping releases, check each intervening version for compatibility changes. |

??? note "0.24.0–0.27.0"

    | Target | Lake upgrade entry point |
    |---|---|
    | 0.24.0 | See the [0.24.0 release notes](https://github.com/rootSunc/CNEquity/releases/tag/v0.24.0). This release added no required routine data migrations. Use `cne migrate` to preview any migrations the lake still owes from older releases. |
    | 0.25.0 | See [Upgrade to 0.25.0](upgrade-0.25.md) and use `cne upgrade`. An existing lake may refuse write commands until it is upgraded. New production lakes use the lake catalog from the start. The 0.25.x series is the last that upgrades lakes built by 0.24.0 or earlier. |
    | 0.26.0 | A lake that finished the 0.25 upgrade has no new required migration. A lake built before 0.25.0 that never finished that upgrade cannot be upgraded by this release: install 0.25.x, run `cne upgrade --apply`, then upgrade to 0.26.0. |
    | 0.27.0 | No migration to run by hand. On the first write, the catalog's revision tables gain their new columns; existing revisions are unchanged. Factor diagnostic snapshots are rebuilt on the next `cne repair adj_factors`, whose batched resume starts over once, and the first daily run after the upgrade recomputes all of `option_greeks`, then only new sessions. Remove `northbound_flows` and `futures_minute_bars` from any daily group when told to; the minute-bar settings under `[futures]` no longer have an effect. An empty `<data root>/raw` folder in an existing lake can be deleted. |

## Upgrade to 0.25.0 {#cne-upgrade}

0.25.0 changes how data is stored; an existing lake needs one run of `cne upgrade --apply`. The 0.25.x series is the last that upgrades lakes built by 0.24.0 or earlier. Preparation, steps, what the migrations do and what changes afterwards are in [Upgrade to 0.25.0](upgrade-0.25.md).

## Next steps {#next}

| Goal | Read |
|---|---|
| Run the first query offline, then build a real lake | [Quickstart](quickstart.md) |
| Set the data root, resources and collection scope | [Configuration reference](configuration.md) |
| Upgrade from 0.24.0 or earlier | [Upgrade to 0.25.0](upgrade-0.25.md) |
