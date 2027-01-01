# EquityLake Core compatibility

A market package requires a range of `equitylake-core`: `>=FLOOR,<NEXT`. FLOOR
is the oldest core the market is tested on; NEXT is the core's next breaking
line (the next minor while the core is 0.x). A core patch or feature release
inside the range reaches installed markets with `pip install -U`, so it must
keep everything below. A market raises FLOOR only when it needs the newer core.

## Verified pairs

| Core | CNEquity | USEquity |
|---|---|---|
| 0.3.3 | 0.30.0 | not released |
| 0.3.4 | checked on the unreleased tree; package version still 0.30.0 | checked on the unreleased 0.2.0 tree |
| 0.4.0 | 0.31.0 | 1.0.0 (unreleased) |
| 0.4.1 | 0.32.0 | 1.0.0 (unreleased; full 836-test wheel check passed) |
| 0.5.0 | 0.33.0 (unreleased) | 1.1.0 (unreleased) |
| 0.5.1 | 0.33.0 (unreleased) | 1.2.0 (unreleased) |

0.5.1 is a backward-compatible patch release (within `>=0.5.0,<0.6`):
- Adds `equitylake_core.app.serve.sql`: market-neutral read-only DuckDB SQL studio helpers (`SqlPreset`, `guard_select`, `lock_readonly_connection`, `run_readonly_sql`, `SQL_DEFAULT_LIMIT`, `SQL_MAX_LIMIT`), re-exported from `equitylake_core.app.serve`.
- Adds optional `sql_presets` and `sql_runner` attributes on `equitylake_core.app.serve.Console`, `views.sql_presets` / `views.sql_query`, and read-only `GET /api/sql/presets` and `GET /api/sql` endpoints on `create_app`.
- Lets a `Lake` apply two market rules it is given: `sources` (`market.SourceRules`, `market.Arbitration`) settles rows several sources answered, before the latest version is kept and before a filter that could change who wins; `scope` (`market.DefaultScope`, which `market.ReadScope` now extends) leaves out rows the market's readers do not get by default, unless a read says `scoped=False`. A lake given neither reads exactly as on 0.5.0.

0.5.0 is a minor bump:
- Adds `split_only` to `equitylake_core.adjust.MODES` (and exports `MODES` in `adjust.__all__`), separating split/spinoff price and volume adjustment from cash dividend reinvestment.
- Prunes non-partitioned and compacted data files via catalog column statistics (`ducklake_file_column_stats`) during date-range and `as_of` scans in `equitylake_core.read`.
- Makes `Lake.scan(..., identify=True, symbols=None, as_of=...)` fail loud with `ValueError` when the dataset declares no `available` column (instead of silently ignoring `as_of`), and accepts the identity security column in `columns=`.
- Adds optional `types` filtering to `equitylake_core.sql.LiquidUniverse` and `split_only` support to `adjustment_macros`.
- Adds lightweight multi-lake snapshot pinning (`SnapshotPin`, `SnapshotBundle`, `capture_bundle`, `verify_bundle`) to `equitylake_core.research`.
- Adds `equitylake_core.release`: `build_release` binds the caller's required tables, their current revisions and rule versions, and the check result to one snapshot. `publish_release` writes that to the path the caller names, atomically, and keeps the published release while none of it changed. `also` names tables whose change makes a new release but which a lake may lack. `stable_lake_id` names a lake by its record or its place. `released_objects` gives retention the released snapshot to hold until the next release.
- Adds `equitylake_core.source.Policy.disabled` and `SourceDisabled`: a source the user switched off is refused before a request is sent, waited for or counted. `RealtimeClient` skips such a source, records why in its `Attempt`, and does not count it as a failure; a pushed watch whose vendor is off is polled.
- Adds to `equitylake_core.app.batch` what a program needs to run a job in a child process it supervises: `hold_slot` takes the slot without watching, `child_environment` lends it to the child, `MemoryGuard` says when the child must stop, and `process_memory` and `memory_pressure` read the counters. A `batch_slot` with a budget of at most an eighth of the memory takes one of two small slots and starts at the warning level; a larger job waits there for at most a minute.
- Adds `equitylake_core.app.batch.stopped_for_memory`: why the memory guard interrupted this process, so a job can tell that interrupt from a cancel.
- Adds `Timer.swap` and `Timer.definition` to `equitylake_core.app.schedule`: an entry is replaced only when the new one is confirmed active, and otherwise goes back in as it was. `equitylake_core.app.install.check_command` runs a market's own check that a new install reads the lake.
- Adds `market_cap` and `indicator_id` to `equitylake_core.concepts.CONCEPTS`, with their synonyms, for new tables. A market that already publishes another name lists it as a departure in its own check.
- Tightens `catalog_cache` file-stamp verification (`mtime_ns` + `size` with post-read recheck) and bounds the per-snapshot memo table.

0.3.4 adds public names and keeps the 0.3.3 `Lake.load` arguments. On one lake
written by 0.3.3, reads by window, columns, filter, snapshot and `as_of`
matched 0.3.3. `load` and `scan` also accept `sort`, which defaults to the
dataset order.

0.4.0 keeps the 0.3.4 public names. It bounds the read cache, keeps a pinned
install while a process still runs from it, and retries a Windows path replace.
A lake written by 0.3.4 stays readable.

0.4.1 keeps the 0.4.0 public names and lake format. A realtime source
that pages is asked for a board's batches side by side, up to its concurrency.
`equitylake_core.realtime_stream` is new: a `QuoteHub` shares pushed quotes, and
`RealtimeClient.watch(via="stream")` reads them; `watch` still polls by default.
It creates record
tables with their full schema in one DDL statement, opens `LakeWrite`'s
read-only catalog lazily, defers whole-lake column-stats prefetching until
multiple tables are read, avoids redundant `fsync` on ephemeral rate-limit
state, and moves raw archiving out of `Fetcher`'s lock with faster gzip and
single-pass hit verification. A launchd timer it installs is no longer
throttled; one installed earlier stays valid and changes when reinstalled.
A cancel request reaches a job started with SIGINT ignored (a script's
`command &`); its Ctrl-C stays ignored. Pruning pinned installs also keeps
any copy named by a scheduled timer, not only one with a running process.

CNEquity 0.30.0 stays on its exact 0.3.3 pin. CNEquity 0.31.0 requires
`>=0.4.0,<0.5`. CNEquity 0.32.0 requires `>=0.4.1,<0.5`. Two market packages
install together when their core ranges overlap.

## What a core change must keep

- Market packages may import only names listed in each module's `__all__`.
  `tests/core_public_api.txt` pins that list.
- Removing a public name, or changing its arguments, result or errors, is a
  breaking change.
- A public name whose result changes is also a breaking change, even when the
  name stays.
- A lake format change is applied only by an explicit upgrade. A core release
  does not rewrite an existing lake by itself.

## Release order

1. Change the core, its tests, `core_public_api.txt` and this file.
2. Build the candidate wheel and run `scripts/dev/check_core_consumers.py`
   against CNEquity. Run USEquity's `scripts/check_core_wheel.sh` on the same
   wheel.
3. Publish the core with tag `core-vX.Y.Z`, or let a CNEquity release tag
   publish it first from the same commit. A floor must be on PyPI before it
   reaches main; `scripts/dev/land_main.sh` publishes it when it is not.
4. A market raises its floor only when it needs the new core; CNEquity's
   `tests (engine floor)` CI job fails when the floor is too old.
