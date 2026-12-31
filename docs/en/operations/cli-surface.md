# Network and write inventory

Checked against the Click command registry by `scripts/dev/sync_docs.py`. “When run” means when the command body executes; `--help` executes nothing. Run `cne <command> --help` for options. See [Update and troubleshoot](../operations/runbook.md) for common tasks.

| Command | Third-party fetching | Local effects |
|---|---|---|
| `cne audit` | conditional | Reads the lake and prints the audit; accesses sources when external comparison is enabled |
| `cne backfill` | when run | Backfills history, writing staging and published data; --plan only reads config and state |
| `cne check` | none | Reads status, freshness, audit results and stats; recomputes stale stats, --full reruns the full-lake audit |
| `cne config create` | none | Writes a personal config that extends the built-in defaults; needs --force if one exists |
| `cne config diff` | none | Read-only: reports the steps and settings a config lacks against the built-in defaults |
| `cne config path` | none | Read-only: shows the config in effect, where it came from and the lake it points to |
| `cne config show` | none | Read-only: prints the effective config; --defaults lists every default |
| `cne config upgrade` | none | Backs up, then adds this version's schedule steps; --minimize rewrites it to extend the defaults; --dry-run writes nothing |
| `cne config validate` | none | Read-only: validates the config |
| `cne contract diff` | none | Reads contracts and prints the diff |
| `cne contract layers` | none | Read-only: lists registered datasets grouped into core and optional layers |
| `cne contract show` | none | Reads the contract; writes a file when an output path is given |
| `cne contract validate` | none | Validates the contract |
| `cne decision-data cash-rights` | none | Reads the lake and prints decision data |
| `cne decision-data payment-gaps` | none | Reads the lake and prints decision data |
| `cne decision-data stock-terms` | none | Reads the lake and prints decision data |
| `cne delisted status` | none | Reads delisting status |
| `cne derive` | conditional | Without a name, lists the targets; a name writes derived data. Modes such as adj_factors may access sources |
| `cne doctor` | conditional | Checks config and environment offline; --online asks PyPI for a newer version and probes TDX, SSE, SZSE and EastMoney |
| `cne import minute-bars` | none | Read-only preview by default; --apply writes local minute bars older than the source horizon, each symbol-day checked against daily_bars, without overwriting days the lake holds; records file hashes |
| `cne import shfe-archive` | none | Read-only preview by default; --apply verifies a local SHFE annual package and writes its partial-field daily rows without overwriting existing keys, keeping the package as evidence |
| `cne init` | conditional | sample is offline; demo/quick/full fetch data; layout-only creates directories |
| `cne locks` | none | Read-only: tries each lock without waiting and names the holders |
| `cne mcp` | conditional | Reads the lake by default; --live may fetch source data; --http listens on a local port |
| `cne migrate` | conditional | Previews pending migrations by default; --only selects migrations; --apply runs them and records results. Selected migrations can contact sources or remove superseded data files |
| `cne profile list` | none | Lists built-in scopes |
| `cne profile show` | none | Shows a built-in scope |
| `cne query` | conditional | SQL reads the lake; fetches data on an on-demand cache miss or refresh |
| `cne quote` | when run | Requests realtime quotes, a sector ranking, the limit pool, the fastest movers or an option chain from Tencent/Sina/TDX and prints them; with a lake, reads names, price limits, market caps, limit-up streaks, the interest rate and option expiries from it; writes nothing |
| `cne realtime record` | when run | During the session, requests the [quote_snapshots] scope from Tencent/Sina/TDX every interval and spools changed rows under the data root; exits after the close; the next daily update publishes them |
| `cne repair adj-factors` | --refresh-sources only | Offline preview with a saved plan by default; --apply publishes supported corrections, retains old revisions and unresolved diagnostics, and saves bounded historical progress |
| `cne repair bar-amounts` | only with --apply | Read-only preview by default; --apply requests TDX to cross-check Sina-filled daily bars and fills turnover only, never prices or volumes |
| `cne repair bar-turnover` | only with --apply | Read-only preview by default; --apply requests Baostock (with --peer-review also exchange history, TDX and EastMoney) and replaces whole Shanghai/Shenzhen stock bars with bad turnover |
| `cne repair bse-tip-turnover` | only with --apply | Read-only preview by default; --apply requests the BSE quote board and fills turnover for the latest session only |
| `cne repair delisted-actions` | only with --apply | Read-only preview by default; --apply fills delisted securities' historical dividends and ex-rights from Baostock (Shanghai/Shenzhen) or THS (Beijing) and writes the lake |
| `cne repair ex-dates` | only with --apply | Read-only preview by default; --apply requests historical ex-rights rows from EastMoney day by day for the given ex-dates and writes the lake |
| `cne repair financial-originals` | --refresh-sources only | Replays original periodic reports offline by default; --apply appends identifiable current-period consolidated figures, publishes through the repair gate and retains existing vintages and honest observation times |
| `cne repair fund-no-print` | --refresh-sources only | Offline preview by default; source refresh archives reports and updates caches; --apply approves explicit official fund auction-bar coverage evidence, retires corresponding debts and refreshes watermarks without creating bars or halt rows |
| `cne repair fund-no-trade` | Yes | Asks TDX's daily K-line and the exchange's own fund day K about owed fund sessions; a session neither lists is a day the fund did not trade, and --apply records it as answered empty without creating bars; a session either lists stays owed for a backfill |
| `cne repair index-history` | --refresh-sources only | Replays the reviewed official attachment catalog for the selected SZSE Component or STAR 50 index offline by default; --apply replaces whole books on effective dates, retaining official dated weights and old revisions; unknown historical weights remain null |
| `cne repair index-snapshots` | --refresh-sources only | Replays official files offline by default; --apply replaces complete dated constituent snapshots and real weights, publishes through the repair gate and retains old revisions |
| `cne repair mark-lost` | none | Previews the cells still owed in the window by default; --apply records them in the lake's answer ledger as known lost with the --reason, so the planner stops asking and the audit and dataset list show them; futures and option bars are owed by per-exchange receipts, and those still owed in the window are marked lost the same way; --withdraw --apply takes it back and they are owed again; rows that arrive later count as covered as usual |
| `cne repair minute-bars` | --fetch-ticks only | Preview minute reconciliation offline. Use --apply to publish and log changes, --history to list batches, --show to inspect evidence and --undo with --apply to reverse a batch. |
| `cne repair payment-dates` | only with --apply | Read-only preview by default; --apply repairs cash payment dates from reviewed issuer announcements (CNINFO, BSE) and Baostock, published through the backfill gate |
| `cne repair session-rows` | none | Previews by default the futures and option rows still published for a session whose latest full read (its receipt) no longer lists them; --apply drops them, publishes a new revision and settles the receipt, archiving the dropped rows under meta/repairs/removed; a session is changed only when it then matches its receipt exactly |
| `cne repair statement-dates` | none | Previews by default the old financial statement figures EastMoney dates by the next year's report although the disclosure schedule or another statement of the same report shows the real day; --apply moves them there in one revision, marks them reconstructed and archives the rows as they were; restatements and periods without such evidence stay as they are |
| `cne repair ths-bars` | only with --apply | Read-only preview by default; --apply refetches THS bars that the session's Sina quotes contradict and replaces a whole bar only when the new one matches Sina |
| `cne repair valuation-outage` | only with --apply | Read-only preview by default; --apply requests the EastMoney datacenter valuation report for the outage window and writes only when the whole market is retrieved |
| `cne run clean` | none | Previews expired files first; an interactive terminal confirms historical generations and compacted staging that is not in use as two separate questions; data and staging currently in use are never deleted automatically; a scheduled or non-interactive run only previews; an explicit --reconcile-runs may modify run state |
| `cne run compact` | none | Publishes finished, unpublished staging data to the lake |
| `cne run daily` | when run | Fetches incrementally and writes the lake; includes all schedule groups and event streams by default |
| `cne run events` | when run | Fetches events and writes the lake |
| `cne run maintain` | when run | Post-update maintenance: retries older outstanding keys, applies the repairs the lake's own evidence supports (including deciding by rule the sessions without a bar), derives again the days whose inputs that changed, checks audit and freshness, probes sources, applies catalog retention, rotates metadata backups, backs up finished raw capture days, deletes week-old lock files nobody holds, and previews routine cleanup |
| `cne run retry` | when run | Retries failed scopes and writes the lake |
| `cne schedule install` | none | After confirmation, registers the current user's system timer (launchd/cron/Task Scheduler) and writes schedule settings; keeps the backup and event schedules set on the dashboard; --events runs event streams on the config's [[job.events.schedules]] |
| `cne schedule remove` | none | After confirmation, pauses scheduling and unregisters the system task; jobs already running continue |
| `cne schedule status` | none | Read-only: the system timer's state and its last check |
| `cne serve` | conditional | Starts the lake dashboard. On a loopback address the operations page can start allowlisted fetches and daily updates; --read-only disables write endpoints; remote fetches require --allow-remote-ops; storage cleanup still needs web confirmation; fetch toggles are written back to the config, with a backup, after preview confirmation and do not start a fetch |
| `cne snapshot create` | none | Creates a local snapshot |
| `cne snapshot delete` | none | Deletes a local snapshot and releases the stale retention references it contributed |
| `cne snapshot export` | none | Exports a local snapshot |
| `cne snapshot import` | none | Imports a local snapshot |
| `cne snapshot restore` | none | Restores a local snapshot to the target directory |
| `cne snapshot verify` | none | Verifies a local snapshot |
| `cne sources limits` | none | Reads egress budgets, cooldowns and local debt; does not probe sources |
| `cne sources policy` | none | Reads source policies |
| `cne sources probe` | conditional | --list is offline; probing accesses sources and writes a report |
| `cne sources resilience` | none | Reads registered sources and probe evidence; may write a report |
| `cne sources slo` | none | Reads probe history and writes stats |
| `cne sources substitutes` | conditional | Reads reports by default; --probe accesses sources |
| `cne stats rebuild` | none | Rebuilds local stats |
| `cne stats show` | none | Reads local stats; recomputes automatically when stale or when a detail view needs it |
| `cne status` | none | Reads run state and dataset coverage |
| `cne storage catalog-retention` | none | Read-only preview; --apply expires old lake catalog snapshots and deletes files past the grace period |
| `cne storage compact` | none | Read-only preview; --apply merges small files of settled partitions into files of about 64 MB and publishes them as a new revision with the same rows |
| `cne storage explain` | none | Reads the retention reasons for versions |
| `cne storage export` | none | Reads the lake only; exports published datasets from the lake catalog to plain Parquet and writes only under --out |
| `cne storage hold` | none | Adds object protection, with --until for its last day; automatic retention does not delete it while held |
| `cne storage import` | none | Validates and registers reviewed holds and cases; only adds protection |
| `cne storage inspect` | none | Reads versions and retention reasons |
| `cne storage plan` | none | Previews which generations retention would delete now; deletes no data |
| `cne storage raw-external` | none | Registers external payload storage; retains local source sidecars and does not move or delete files |
| `cne storage raw-pack` | none | Packs raw-archive days older than [raw_archive].pack_after_days into Parquet and deletes their loose files once checked; previews without --apply |
| `cne storage release` | none | Drops manual holds on the named versions (case dependencies stay); `case/<id>` releases a whole case and all its holds |
| `cne storage usage` | none | Reads disk use: each part's files, space on disk and what deleting it frees at least (APFS clones seen), and the lake data files by catalog state |
| `cne storage verify-catalog` | none | Read-only; checks that each revision published into the lake catalog still holds, at its snapshot, the rows whose digest was recorded at publish |
| `cne sync` | when run | The daily update (resuming an unfinished init first), catching datasets up, or filling a window; writes staging and published data; --plan only reads config and state |
| `cne ths-official backfill` | when run | Calls the credentialed source and fills gaps |
| `cne ths-official capture` | when run | Calls the credentialed source and writes comparison evidence |
| `cne ths-official repair-bars` | when run | Fetches even in a dry run; --apply writes repairs |
| `cne ths-official resource-sectors` | when run | Fetches even in a dry run; --apply writes staging |
| `cne upgrade` | conditional | Preview checks extensions and disk and can download missing extensions; --apply backs up lake records by default, then runs owed migrations and clears superseded files. Migrations can fetch data |
| `cne verify` | conditional | Local validation by default; --repair accesses sources and repairs |

## Renamed commands

| Previous command | Current command |
|---|---|
| `cne clean` | `cne run clean` |
| `cne compact` | `cne run compact` |
| `cne demo` | `cne init --profile demo` |
| `cne retry` | `cne run retry` |
| `cne servers` | `cne sources probe --only tdx_protocol` |
| `cne stability` | `cne verify --runs` |
| `cne verify-bars` | `cne verify --bars --start <date>` |
