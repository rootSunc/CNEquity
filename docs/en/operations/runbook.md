# Daily updates

Read this page after building the lake: how to update daily, read results, fill gaps, and take snapshots and restore.

## Configuration and daily updates {#install-schedule}

```bash
cne sync
cne status --datasets
cne check
```

On trading days, `cne sync` without extra options runs the daily groups and then the configured event streams; if an init did not finish and its process is gone, it resumes that first. On non-trading days, it skips the daily groups and can still run the event streams. `cne sync --plan` prints the day's update and fetches nothing. `cne sync --datasets a,b` catches those datasets up to the last trading day; add `--plan` to print that catch-up. `cne run daily`, `cne backfill`, and `cne run retry` still work and print the matching `sync` form when run.

Use `cne schedule install` to install the current user's system timer and `cne schedule status` to inspect it. The system timer checks once per minute. Daily and catch-up `run_at` times use China Standard Time. See `cne schedule install --help` for research packs, event streams, and catch-up options. Custom schedulers use their own timezone settings.

Snapshots such as money flow, hot rank, and sector members exist only as the day's page, with no historical source. The daily update fetches them first. The catch-up job asks again for any it missed every 30 minutes until the next session opens at 09:15 Beijing time; time spent offline does not count. A session still missing after that is recorded as lost by the next daily update, with the last failure as the reason. `cne status --datasets` lists it, and it is neither retried nor reported as a failure again. A day that was fetched but never published because the run died is not lost: its raw response is still in the archive.

Run `cne config path` to see the active config and `cne config validate` to check it. With `extends = "builtin"`, keep local overrides such as `[data].root` in your config. See the [configuration reference](../getting-started/configuration.md) for what each section controls.

## Results and coverage {#results}

The first lines of `cne status` say how far the core data reaches, whether the latest update missed anything, and what you need to do. When there is nothing to do, it says so.

How a run ended and what earlier days still owe are separate:

- **The run** (`run_state` in `--json`) only asks whether this run fetched what was due: `ok`, `failed`, or `offline` when this machine lost its network. The exit code of the daily update and event streams follows it alone: 0 for `ok`, 1 otherwise. `causes` gives a reason code per dataset, and `next_command` the suggested next step.
- **Debts** are gaps from earlier days, listed per dataset. They change neither the run's result nor an exit code: fillable (later updates ask again; the command beside it fills it now), undated (stocks with no listing date, whose missing bars cannot be seen), unverified (came back short and never confirmed), lost (with the reason), and source retired. See `cne status --datasets`.

When more of the day's securities are missing than `daily_bars_tip_unresolved_tolerance` allows (0.2% by default), the daily bars count as not fetched and the run is `failed`.

| Signal | Meaning and next step |
|---|---|
| `success` | Everything due was fetched. Older gaps do not affect it. |
| `degraded` | In the daily update and event streams, a dataset was not fetched this time: `run_state` is `failed` or `offline`, and the exit code is 1. In a backfill, part of the range is still missing; what was fetched is usable, and the exit code is 0. In `cne derive`, some securities or sessions were not computed, and the exit code is non-zero; when only the input has gaps, the result is published, the exit code is 0, and a note names the input to fill. A daily command takes the worst exit code across its stages. `cne derive` without a name lists the targets and writes nothing. |
| `skipped` | Read the `reason_code`, for example `non_trading_day` or `locked`. |
| `failed` or `blocked` | Inspect `cne status --run <run ID>` (`--json` prints the full record) and the logs. Address the cause before retrying. |

Freshness, coverage of the requested scope, and data quality are separate checks. Use `cne status --datasets` to inspect local coverage and `cne check` to evaluate readiness. In both `cne check` and `cne status --datasets --gate`, only core datasets decide the result and the rest are listed; add `--all-datasets` to let every dataset count. With `--groups`, every dataset of the named schedule groups counts. For an individual run, check its result and the affected datasets.

The Today tab in `cne serve` opens with the daily update, schedule, sources, writes, and failed jobs that still need a look. Coverage and freshness collapse to one line when nothing is behind; a gap or a stale dataset expands the range and the catch-up action. The job timeline sits beside recent jobs, with the last 14 sessions of daily groups below. Recent coverage gives the date range from the lake's coverage plan and opens a backfill preview for that range. Use the quality reports link to see existing findings.

## Session release {#session-release}

When the group that computes market breadth ends (`core` by default), the daily update checks the tables a reader of the close needs and writes the verdict to `meta/latest_release.json`. It checks again after each later group and when the whole update ends. A program that reads after the close should look at this file first: once `session_date` is the session it expects and `quality_gate_ok` is `true`, read at `snapshot`. Retention keeps that snapshot until a newer release replaces it.

The tables are `daily_bars`, `adj_factors`, `index_bars`, `market_breadth`, `trading_status`, `instruments` and `trading_calendar`. One that is missing, has no rows for the session, still owes securities or waits to be derived again fails the check, and `quality_issues` says why. Failures in other data, such as news and rankings, do not count.

`valuation_metrics` usually lands after the first release of a session. `revisions` lists it too, so a new release follows once it lands, but its absence never fails the check. A program that needs the day's valuations should confirm that the snapshot has rows for the session.

| Field | Meaning |
|---|---|
| `schema_version` | Format of this file, currently 1 |
| `market`, `lake_id` | The market (`cn`) and the lake. The id is `lake_id` in `meta/lake.json`, or else follows from the data root's path |
| `session_date` | The session that was checked |
| `snapshot` | The lake snapshot that was checked |
| `revisions` | Each table's revision at that snapshot |
| `data_versions` | Each table's rule version, raised when its definition changes. `cnequity.query.data_versions()` gives the versions of this install; a higher one in the manifest means the lake was written by newer rules |
| `quality_gate_ok`, `quality_issues` | Whether the check passed, and what failed |
| `release_id` | Follows from everything above except `snapshot`: it stays the same while the closing data does, so use it to avoid processing a session twice |
| `published_at_utc` | When it was written |

While none of these tables changes, later updates keep the file and its snapshot. Once that snapshot has expired, only the snapshot number and the time are renewed.

## Backfill and retry {#backfill}

Inspect the plan before sending requests to a provider. This example limits the scope to one symbol. Use dates that match the actual gap.

```bash
cne sync --datasets daily_bars --symbols 600519.SH --start 2026-06-01 --end 2026-06-30 --plan
```

The plan fetches no data and writes nothing to the lake. After reviewing it, remove `--plan` to collect data. `--datasets` can list several datasets; they are filled in turn and the first failure stops the rest. After interrupted initialization, rerun the same `cne init` or just `cne sync`. The next `cne sync` asks again for the days a failed update missed; rerun a specific run with `cne run retry --run-id`. Options that belong to a few datasets, such as `--profile delisted`, `--exchange`, and `--workers`, remain on `cne backfill`. A provider that only offers current snapshots may be unable to fill earlier gaps.

??? note "Importing older minute bars"

    `minute_bars` can be filled back only about 95 trading days, and `minute_bars_5m` about 491. Older history can be imported from your own files:

    ```bash
    cne import minute-bars bars-2021.parquet --frequency 1m
    ```

    Files are parquet or csv with the columns of `cne contract show minute_bars`: bars labelled by their closing minute (09:31 to 15:00, no 13:00), volume in shares, unadjusted prices. Convert h5 and other formats first. Without `--apply` it only reports which symbol-days would be accepted or rejected; with it, it writes the lake.

    Each symbol-day is accepted or rejected whole. Its turnover, volume and last close must agree with the lake's `daily_bars`, so files in lots, adjusted prices or bars labelled by their opening minute are rejected. Fill days the source still serves with `cne sync`; symbol-days the lake already holds are not overwritten. Imported rows carry `source` `user_import`, and each import's file sha256 and rejection reasons are recorded under `meta/imports/`.

| Symptom | Check |
|---|---|
| A query misses new data | Check `cne config path`, the configured `data.root`, coverage, and publication state. |
| The provider rejects or times out | Start with `cne doctor --online` (newer version and main sources) and `cne sources limits`. To check connectivity, use `cne sources probe --list`, then run a targeted probe such as `cne sources probe --only tdx_protocol`. |
| The command first prints "Waiting for its turn" | Commands that write the lake (`sync`, `backfill`, `run …`, `derive`, repairs with `--apply`, and so on) queue in the lake's job queue: when they conflict with a running or earlier job they wait for it, then run in this terminal, instead of failing as busy. The queue goes by priority: today's daily and event runs first, then the maintenance and retries that follow them, then `sync` and `derive`, and backfills, repairs and the rest last; a running job is never interrupted. Press Ctrl-C to cancel while it waits; the console lists it and can cancel it. To keep it running after the terminal closes, add `--detach`: the executor runs it and the output goes to the log files it names. |
| A writer or lock is active | Check run status and processes, then allow the holder to finish. A lock file by itself does not prove a process is active. |
| The command asks for an upgrade | Follow the [upgrade instructions](../getting-started/installation.md) for the target release. |

See [troubleshooting](troubleshooting.md) for more symptoms. Run `cne <command> --help` for options, and check [network and write effects](../operations/cli-surface.md) before execution.

## Snapshots, inspection, and recovery {#backup-and-restore}

```bash
cne snapshot create baseline --dataset daily_bars
cne snapshot verify baseline
cne snapshot restore baseline /path/to/empty-restored-lake
```

!!! warning "Restore into a new or empty directory"

    Restore into a new or empty directory, then point a separate config at it and verify your queries.

A snapshot contains the selected datasets. A metadata backup preserves records. Recovering the data also requires the corresponding files. Maintenance also backs up each finished capture day of `meta/raw` once, as `raw/<dataset>/source=<source>/captured_date=<day>.tar` under the backup directory, never rotated; put a lost day back with `tar -xf <file> -C <data root>/meta`. Updates and maintenance can remove old versions under the retention policy. Save a snapshot of the inputs you need to reproduce a result.

Local `cne serve` can start supported jobs from its operations page and manage paid-source credentials and collection switches from its settings page (see [credentials](../getting-started/configuration.md#credentials)). Use `--read-only` for browsing. Before an upgrade, keep an independently restorable data copy. See [install and upgrade](../getting-started/installation.md).

## Next steps {#next}

| Goal | Read |
|---|---|
| Diagnose errors by symptom | [Troubleshooting](troubleshooting.md) |
| Adjust configuration and credentials | [Configuration reference](../getting-started/configuration.md) |
| Upgrade to a new release | [Install and upgrade](../getting-started/installation.md) |
| Check a command's network and write effects | [Network and write effects](../operations/cli-surface.md) |
