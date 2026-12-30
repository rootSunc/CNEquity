# Configuration reference

Read this page to find where a setting lives and how it takes effect: first the lookup order and inheritance, then a table per section.

The configuration is a TOML file. The packaged template is authoritative for every key and default, and each of its sections is commented: see the repository copy [`configs/cnequity.example.toml`](https://github.com/rootSunc/CNEquity/blob/main/configs/cnequity.example.toml), or run `cne config show --defaults`.

```bash
cne config create      # write a per-user config holding only extends and [data].root
cne config path        # the active config, why it was chosen, and the lake it points to
cne config show        # the full effective config, marking values set in the file, with credentials masked
cne config validate    # validate
cne config diff        # report steps and settings a full config lacks compared with the built-in defaults
```

## Lookup order {#lookup}

The CLI, `load()`, MCP, and the timers share one rule: `--config` (`config=` in Python) → the `CNE_CONFIG` environment variable → `configs/cnequity.toml` in the working directory → the per-user `~/.config/cnequity/config.toml` (honoring `XDG_CONFIG_HOME`; `%APPDATA%\cnequity\config.toml` on Windows). A bare command therefore points at the same lake from any directory.

Relative paths in a config (`[data].root`, `[duckdb].path`, credential files) resolve against the config file's directory. `cne config create` and `cne init` write absolute paths.

## Extending the built-in defaults {#extends-builtin}

```toml
extends = "builtin"

[data]
root = "/abs/path/to/lake"
```

A config with `extends = "builtin"` holds only what differs from the defaults; everything else comes from the packaged template of the installed version, adjusted for the platform (for example, `workers = 1` on macOS and Windows). Settings and schedule steps added by a new release take effect after upgrading.

- Tables merge key by key; scalars, arrays, and arrays of tables (such as `[[failover.datasets]]`) replace the default whole.
- `[data].root` never comes from the defaults and must be in the file.
- Change schedule groups with `steps_add`, `steps_remove`, and `enabled = false`, so swapping one step does not freeze the rest of the group. `steps = [...]` replaces the whole group, and `cne config diff` reports when it hides steps a new release added.

```toml
[job.daily.groups.capital]
steps_remove = ["fund_flow"]
steps_add = ["fund_flow_ths"]

[job.daily.groups.research]
enabled = false
```

A full config without `extends` still works, with missing keys falling back to built-in values. When upgrading, run `cne config upgrade` to add new steps, or `cne config upgrade --minimize` to rewrite it in the extending form once (`--dry-run` previews; the original is backed up).

## Lake and resources {#lake-and-resources}

| Section | Meaning |
|---|---|
| `[data]` | `root`: the lake root. Use different paths for different lakes (production, demo). `profile` is written by `cne init --profile demo` or `sample` and marks a demo or sample lake; a full lake has none |
| `[duckdb]` | `path` (accepts the `{data.root}` placeholder), `memory_limit` (default 2GB), `threads`: resources for query connections. `threads` is unset by default, so queries use every core |
| `[duckdb.<workload>]` | Optional overrides of `memory_limit`, `threads`, `temp_directory`, and `max_temp_directory_size` for `write`, `audit`, `export`, and `maintenance` connections. Built-in values: 4GB for write and export, 512MB and one thread for audit, 8GB for maintenance |
| `[query]` | `scan_budget_rows` (default 4000000): the most rows dashboard browsing and MCP `query_dataset` may select before paging |
| `[logging]` | `console_level` and `file_level` (default `INFO`); `heartbeat_seconds` (default 30; report progress after this long without output, 0 turns it off); `retention_days` (default 30; `cne run clean` removes older command logs, 0 keeps them) |

## Collection scope {#ingest-scope}

| Section | Meaning |
|---|---|
| `[universe]` | `ingest`: the security classes the daily update covers, `all_a` (Shanghai, Shenzhen, and Beijing A shares, default), `all_a_sh_sz`, or `all_instruments`. It limits what is fetched and is unrelated to research universes; ST, suspended, CDR, and delisted stocks are always kept. `ingest_listed_funds` and `ingest_eligible_etfs` add ETFs and LOFs |
| `[datasets]` | `best_effort`: best-effort datasets are not scheduled unless listed here (`["all"]` enables all of them). `fund_flow_ths` and `sector_fund_flow` are in no default schedule group; add them to one with `steps_add`. Datasets not enabled show freshness `removed` rather than stale |
| `[datasets.history_from]` | Where this lake's history of a dataset begins, such as `fund_flow = 2023-09-11`; the planner stops counting earlier days as gaps. Move the date earlier to backfill further back |
| `[datasets.history_until]` | For a dataset whose only source has stopped, where its history ends; later days are no longer owed. Remove the line once a new source is set up |
| `[incremental]` | `deep_reconciliation_dow` (default 6): the weekday of the weekly deep reconciliation, 0 for every run |
| `[minute_bars]`, `[trade_ticks]`, `[futures]` | Minute bars, ticks, and futures and options, off by default. Request volume and disk use grow with scope; check usage on a small scope first |
| `[quote_snapshots]` | Intraday quote recording, off by default: `scope` (`watchlist` uses the codes in `symbols`, `all` every A-share) and `interval` (seconds; a watchlist defaults to 10, at least 3; the whole market to 60, at least 30). `cne schedule` starts `cne realtime record` on trading days and the daily update publishes it; a missed stretch cannot be recovered, see [Realtime quotes](../query/realtime.md#record) |
| `[financial_statement_items]` | `statements`: who writes the three statements, `dmsk` (default, 30 items) or `f10` (every item) |
| `[margin_trading]` | `source`: margin detail from `exchange` (default, the SSE and SZSE) or `eastmoney` |
| `[adj_factors]` | Source and types of adjustment factors, and their cross-check against corporate actions: `crosscheck_enabled`, `crosscheck_tolerance_bps` (default 50), `crosscheck_error_bps` (default 200) |
| `[sentiment]` | `use_snownlp` (default off; the daily update scores with the lexicon only) and `news_symbol_limit` (default 50, the most securities whose news is fetched on demand) |
| `[orchestrator]` | Concurrency and retries: `workers`, `tdx_daily_workers`, `source_concurrency` (in-flight requests per source), `batch_size`, `max_retries`, `batch_stale_seconds`, `batch_stall_seconds` |
| `[on_demand]` | Datasets fetched on demand (default `stock_news`, `research_reports`), triggered by `cne query --dataset X --symbol Y` |
| `[raw_archive]` | Raw source responses are compressed into `meta/raw`. Request credentials, proxy settings, cookies, and authorization headers are never archived. Register large originals in an external directory with `cne storage raw-external`. `pack_after_days` (default 7, 0 off): `cne run maintain` packs each day older than this into two Parquet files, read in place; preview or run it with `cne storage raw-pack`. The audit re-parses the last 7 days of archived announcement-index, margin, concept-board and industry-membership answers and warns when they do not match the published rows |

## Sources {#sources}

Each `[sources.<name>]` section controls one source or request channel. `enabled` and `min_interval_seconds` (the cross-process request interval) are common to all of them; EastMoney adds per-host pacing, daily budgets, circuit breakers, and proxy settings, and Baostock adds batch cooldowns. The template comments explain each key. These are conservative client settings, not safe quotas promised by the sources. Write `enabled = false` for sources you do not use instead of deleting their section: a source the config does not mention is on, except `tushare` and `ths_official`, which need your own credential and start off. Switching a source off switches off all its channels (`ths` includes `ths_pages`, `sina` includes `sina_bars`), and ingestion, audits, and realtime quotes stop sending it requests. For TDX, write `enabled = false` under `[tdx_protocol]`.

`[tdx_protocol]` controls the TDX market data protocol (hosts, pacing, timeouts), and `[tdx_protocol.hosts]` lists the hosts probed first; the demo lake uses the same list. `[failover]` configures primary and backup source snapshots and comparisons and never switches the primary source automatically (daily bars compare against Sina batch quotes, about 8 requests for the market). `[exchange_audit]` compares daily bars with the closing prices the exchanges publish; its findings are advisory and never fail a run.

The EastMoney datacenter breaker trips after 3 refused or dropped requests in a row (`datacenter_breaker_strikes`) and is shared by every process. Server errors and dropped connections rest the source for 5, 15, then 60 minutes; an explicit refusal (403, 429, or "system busy" through every retry) rests it for an hour, and a second one until the next day. When the rest ends, one request tests the source, and an answer reopens it. Failures caused by this machine being offline or asleep do not count.

While this machine is offline, a command that writes the lake waits for the network and then continues, for up to 30 minutes (`CNE_OFFLINE_WAIT_SECONDS`), not counting time asleep. The daily-bar worker processes on Linux do not wait; their failed batches are retried as usual. The timer that `cne schedule` installs starts no job that needs the network while offline, and starts it once the machine is back online.

!!! tip "Several lakes on one network egress"

    When several lakes or processes share one network egress, give them the same `CNE_RATE_LIMIT_ROOT` so they share pacing, cooldown, and budget ledgers.

### Credentials {#credentials}

Optional paid sources (the `[sources.tushare]` token and the `[sources.ths_official]` key) are read in this order: the environment variable `TUSHARE_TOKEN` / `HITHINK_FINANCE_API_KEY` → the file `token_file` / `api_key_file` (first line only) → a value written in the config. Timers do not see variables exported in your login shell, so a scheduled lake should use a file with mode 600. On loopback access, the `cne serve` settings page can also save, replace, or remove these keys directly: it writes the secret to a separate local file with mode 600, records only `token_file` / `api_key_file` in the config, and checks the key immediately. `cne doctor` warns when a credential is written in the config or the config file is readable by other users. Without credentials, these sources send no requests.

Tushare is used only for on-demand backfill by default (`[sources.tushare].daily = false`). When set to `true` (or enabled in `cne serve` settings), the daily update runs the `tushare` group only while the token check passes, and Tushare-primary datasets count toward freshness only while daily collection is active and verified.

## Scheduling {#schedule}

| Section | Meaning |
|---|---|
| `[[job.daily.waves]]` | The dependency order of the daily backbone |
| `[job.daily.groups.<name>]` | Daily schedule groups: `steps`, `cadence` (`daily` or `weekly`), `weekday`. A weekly group rests only datasets that can catch up by date; snapshot datasets still run every session, because a missed day cannot be recovered. Every group runs together at `[job.daily] run_at`; a group's `at` does nothing, and a config that still sets it gets one warning to remove it |
| `[job.daily]`, `[job.stale]` | `run_at` in Beijing time: 17:30 for the daily update and 21:00 for the snapshot catch-up by default. The system timer runs each once per trading day after that time, regardless of the machine's time zone; while a snapshot is still missing, the catch-up runs again every 30 minutes until it is filled or the next session opens at 09:15 |
| `[job.events.groups.<name>]` | Event stream groups (announcements, regulatory events, news): they ignore the trading calendar and use a separate run lock, so they can run alongside the daily update |
| `[[job.events.schedules]]` | The timer installed by `cne schedule install --events` follows these: `group`, `every_minutes`, `jitter_seconds`, `quiet_hours`, `quiet_every_minutes` |
| `[job.maintenance]` | `cne run maintain`: `full_audit_weekday` (weekday of the whole-lake audit, 0 never), `backup_dir`, `backup_retention_days`, `backup_retention_count`, `gate_groups` (failures of these groups fail maintenance at once), `soft_fail_max_days` |
| `[job.init.phases]` | The phase order of `cne init` |
| `[source_health]` | `vantage`: a label for this machine's network egress; source probe results are read per label |

`cne sync` (or `cne run daily`) without arguments first fetches the snapshots that have no historical source and exist only that day (`daily:snapshots` in the run record), then runs every daily group in config order, then every event group; a snapshot missed the first time is tried again in its own group. `--group <name>` runs one group.

## Quality and storage {#quality-and-storage}

| Section | Meaning |
|---|---|
| `[quality]` | `publication_gate`: audit candidate data before publishing, `off` (default), `shadow`, or `block`. `audit_gate`: what a run does when the post-publication audit reports `error`, `off`, `shadow` (default; records to `meta/quality/audit_gate.jsonl`), or `block` (the run fails, but published data is not retracted). `run_failure_window_hours` (default 24) and `run_failure_streak` (default 3, 0 turns it off): report when this many consecutive runs inside the window are unhealthy |
| `[storage.retention]` | `keep_generations` (default 5): the latest revisions kept per dataset, 0 for no automatic cleanup. `keep_days` (default 7, 0 for no limit): a replaced revision is kept only if it was current within this many days. The current revision and revisions registered with `cne storage hold` are always kept |
| `[storage.free_space]` | Free space on the lake's disk, in GB. Below `warn_gb`, retention keeps replaced revisions for one day and `cne run maintain` fails; below `stop_gb`, runs, backfills, derives and repairs refuse to start. 0 turns either check off. The default `"auto"` scales with the disk: `warn_gb` is 15% of it (at most 50) and `stop_gb` 5% (at most 10) |
| `[research]` | `holdout_start`: `cne decision-data` refuses windows reaching this date, keeping out-of-sample data hidden from evidence inventories |

See [Design](../architecture/overview.md#quality) for how the two gates divide the work. Before switching to `block`, read the shadow-mode records to learn how often the gate would fire.

## Machines with little memory or disk {#small-machines}

The defaults assume at least 16GB of memory and a few hundred GB of free disk. On a smaller machine, adjust the settings below first, start with a narrow collection scope, and widen it while watching `cne storage usage`.

**Memory (4GB or 8GB).** Each DuckDB connection has its own memory limit: 2GB for queries, 4GB for writes and exports, 8GB for maintenance. On Linux, daily-bar collection also starts 4 processes by default, each with its own memory. On 8GB, lower at least the maintenance limit; on 4GB, lower all of them and cut concurrency to 1 or 2:

```toml
[orchestrator]
workers = 2
tdx_daily_workers = 1

[duckdb]
memory_limit = "1GB"
threads = 2

[duckdb.write]
memory_limit = "1.5GB"

[duckdb.export]
memory_limit = "1.5GB"

[duckdb.maintenance]
memory_limit = "2GB"    # "4GB" on an 8GB machine
```

DuckDB spills what exceeds a limit to its temporary directory, which is slower but does not fail; `temp_directory` and `max_temp_directory_size` set where and how much. When memory runs out the system may end a process and the log shows `worker pool broke`; see [Troubleshooting](../operations/troubleshooting.md).

**Disk (around 50GB).** The lake grows with the instrument scope, the datasets enabled, and the revisions kept. On a small disk:

- Narrow the scope: `[universe].ingest = "all_a_sh_sz"`, and leave `[minute_bars]`, `[trade_ticks]` and `[futures]` off.
- Keep fewer old revisions: set `[storage.retention].keep_generations` to 2 or 3.
- The space checks scale with the disk by default (`"auto"` under `[storage.free_space]`): on a 50GB disk they warn below about 7.5GB free and stop writes below 2.5GB. A config that sets `warn_gb = 50` explicitly warns all the time on a small disk and fails daily maintenance; set it back to `"auto"` or to a smaller value.
- Run `cne run clean` regularly.

**How much a copy takes depends on the file system.** Snapshots and rehearsal copies are clones on macOS APFS and on Linux btrfs and XFS (reflink), and take almost no extra space. On Windows with Python 3.12 or newer, ReFS and Dev Drive volumes (from Windows 11 24H2) clone as well. Linux ext4 and Windows NTFS cannot clone, so each copy takes its full size; on a tight disk, make fewer snapshots and rehearsal copies. On Windows, repairs and derives also copy the partitions they check out instead of hard-linking them (Windows cannot make a linked file read-only to protect it), so those partitions take extra space while they are rewritten.

## Environment variables {#environment}

| Variable | Purpose |
|---|---|
| `CNE_CONFIG` | Config path, lower precedence than `--config` |
| `CNE_LANG` | Interface language: `zh_CN` or `en`; follows the system language by default |
| `CNE_LOG_DIR` | Command log directory, default `{data.root}/logs`. Log files are named `cne-<command>-<UTC time>-<pid>.log` |
| `CNE_OFFLINE_WAIT_SECONDS` | How many seconds a command that writes the lake waits while this machine is offline, default 1800; 0 never waits, and requests fail at once |
| `CNE_RATE_LIMIT_ROOT` | Directory of the shared pacing, cooldown, and budget ledgers |
| `CNE_SOURCE_VANTAGE` | Override `[source_health].vantage` for one run |
| `CNE_ALLOW_SLEEP` | `1` lets the system go to idle sleep while `cne init` runs |
| `CNE_SKIP_PREFLIGHT` | `1` skips the network preflight of `cne init`, like `--no-preflight` |
| `EQUITYLAKE_BATCH_SLOT` | `0` lets jobs that write a lake on macOS run without queueing and without a memory limit. By default one user's jobs run in turn and wait up to 1 minute to start while system memory is tight; an event group that only fetches news has a 3 GB budget and, from 24 GB of memory, neither queues behind them nor waits; demo and sample lakes do not queue |
| `EQUITYLAKE_EXTENSION_DIR`, `EQUITYLAKE_EXTENSION_MIRROR` | A local directory or mirror for the DuckDB extensions the catalog needs, when the official extension site is unreachable |
| `EQUITYLAKE_READ_CACHE` | `0` turns off this machine's read cache; it is on by default |

The read cache keeps small results computed from the lake (each dataset's coverage, the verdict of `cne status`) so the next command does not compute them again. It lives in `~/.cache/equitylake/read-cache` (under `XDG_CACHE_HOME` when that is set, `%LOCALAPPDATA%` on Windows), not in the lake, takes a few MB per lake and does not grow with the number of revisions. It can be deleted at any time; the next read computes the results again.

## Settings with no effect {#retired}

These settings no longer take effect; the table says how each is handled.

??? note "Retired settings (0.25.0, 0.27.0)"

    | Setting | Note |
    |---|---|
    | `[storage].publish` | Since 0.25.0 every write publishes into the catalog; keeping it is not an error |
    | `[datasets].planned`, `[datasets].planner_only` | Trial settings; since 0.25.0 coverage planning always applies. Keeping them only warns |
    | `minute_enabled`, `minute_products`, `minute_contracts`, `minute_max_contracts` under `[futures]` | Futures minute bars (`futures_minute_bars`) were removed in 0.27.0: Sina keeps only about the last two sessions per contract, so history cannot be backfilled. Keeping them is not an error |
    | `northbound_flows`, `futures_minute_bars` in a daily group | No longer daily steps from 0.27.0; loading skips them and asks you to remove them. The exchanges stopped publishing daily northbound net flow after 2024-08-16; stored history stays queryable |

## Next steps {#next}

| Goal | Read |
|---|---|
| Build a lake and run the first query | [Quickstart](quickstart.md) |
| Schedule daily updates and handle gaps | [Daily updates](../operations/runbook.md) |
| Diagnose a failing run | [Troubleshooting](../operations/troubleshooting.md) |
