# Python API

Module: `cnequity.query`. Read [Query and research](../query/guide.md) for the semantics first; this page lists parameters, return values, and version boundaries. Every function accepts `config=` or `data_root=` to choose a lake. With neither, the lookup is `CNE_CONFIG` → `configs/cnequity.toml` in the working directory → the per-user config, the same as the CLI. Current prices are not in the lake; for those use `cne.quote()` and the other realtime functions, see [Realtime quotes](realtime.md).

```python
from cnequity.query import load, scan, read_scope, list_datasets, dataset_state
```

## load() {#load}

```python
load(
    dataset, *, start=None, end=None,
    adjust=None,            # "qfq" | "hfq" | "total_return"
    profile=None,           # versioned universe
    universe=None,          # compatibility: "all_a_sh_sz"
    as_of=None, pit_mode=None, all_vintages=False,
    items=None, symbols=None,
    strict_adj=False, strict_universe=False, include_otc=False,
    revision=None, revision_map=None,
    config=None, data_root=None,
) -> polars.DataFrame
```

| Parameter | Meaning |
|---|---|
| `start`, `end` | Inclusive date window on the dataset's main date column |
| `adjust` | `qfq` forward-adjusted, `hfq` backward-adjusted, for daily, minute, and other price-volume datasets. `total_return` applies to `daily_bars` only: fund cash distributions are reinvested, and stocks read as `hfq`. Adds `adj_open`, `adj_high`, `adj_low`, `adj_close`, and `adj_is_exact` |
| `strict_adj` | Raise when an adjustment factor is missing instead of returning `adj_is_exact=False`. It checks factor coverage only and cannot prove historical factors correct |
| `profile` | A versioned universe such as `cn_a_sh_sz_research_v1`. List them with `cne profile list` or `list_universe_profiles()`; research profiles turn on strict evidence checks |
| `universe` | Legacy parameter that only accepts `all_a_sh_sz` (the Shanghai/Shenzhen subset). `universe="all_a"` was removed in 0.25.0 and now raises an error; pass `profile="legacy_all_a"` for the same rows |
| `strict_universe` | Raise when the universe lacks security master data, daily trading status, or historical ST evidence |
| `as_of`, `pit_mode` | PIT cutoff. `best_effort` (default) keeps values backfilled later but disclosed before the cutoff and marks them `pit_is_exact=False`; `strict` returns only versions the lake had observed by the cutoff. When one announcement has copies from several sources, one is kept: a copy in the current data version first, then the original filing, then a copy observed within 30 days of the announcement, then a later capture; within a class the later observation wins |
| `all_vintages` | Return every version before the cutoff (only the winning source's rows of each), for studying restatements; leave it off for cross-sectional screens, where it counts one fact several times |
| `items` | Financial statement item codes |
| `include_otc` | By default, OTC quotes from before a Beijing exchange security entered the exchange market are excluded |
| `revision`, `revision_map` | Pin revisions; see below |

PIT datasets also return `available_at`, `source_published_at`, `observed_at`, `revision_id`, `pit_is_exact`, and `pit_quality`. An unknown dataset, no data, or a failed strict check raises `ReaderError`, a subclass of `ValueError`. To add the current session the lake does not hold yet to daily bars, use [`cne.bars(..., include_now=True)`](realtime.md#bars).

## previous_close() {#previous-close}

```python
from cnequity.query import previous_close

previous_close(start="2015-01-01", end="2015-12-31", symbols=["600519.SH"])
```

`daily_bars.pre_close` holds only a previous close that a source gave, so most of history is empty. This function returns `symbol`, `trade_date`, `previous_close`, and `basis` for every daily bar in the window and writes nothing to the lake. `end` and `symbols` are optional.

| `basis` | Meaning |
|---|---|
| `published` | The exchange's previous close stored in the lake |
| `derived` | The last traded close, taken through that day's adjustment factor step on an ex-date; a fund's cash distribution that day is also deducted |
| null | Unknown, and `previous_close` is null too: a first session, a halt of more than 400 days, a missing adjustment factor, or an ex-date inside a halt. In that last case the exchanges have sometimes used the close before the halt and sometimes the adjusted price, so neither is assumed |

In the 14 years sampled since 2007, 99.997% of derived values agree with the previous close implied by the exchange's price limits. Most of the rest are on ex-dates: where a company holds repurchased shares, the exchange uses the diluted dividend, which can differ by a few cents. Funds were checked only from September 2026; if a fund distribution is missing from the lake, that day gets the close without the deduction.

## Pinning revisions {#revisions}

An adjusted or universe query can depend on `daily_bars`, `adj_factors`, `instruments`, `trading_status`, `trading_calendar`, and more. `revision` pins only the main dataset; `revision_map={"daily_bars": 12, "adj_factors": 7}` pins each dependency by its own revision number or revision id. A pinned revision that retention has removed raises `RevisionConsistencyError` rather than falling back to the latest. Dependencies left out read their current revision.

### load_with_receipt() {#load-with-receipt}

```python
from cnequity.query import load_with_receipt

result = load_with_receipt(
    "daily_bars", start="2024-01-01", end="2024-12-31",
    symbols=["600519.SH"], adjust="hfq", require_replayable=True,
)
bars, receipt = result.frame, result.receipt
```

It takes the same parameters as `load()`. It first captures the committed revision of every dependency, then reads with that set; the receipt records the selected revisions and contract fingerprints, the canonical rule version each dependency was read under (`canonical_policies`; the same revisions under the same rule versions return the same rows), the sources and fetch times of the returned rows, the PIT mode, the requested window, and the actual date bounds. `receipt_id` is a stable digest of these. `coverage.completeness` is `not_assessed`: the date bounds do not prove that every day is complete. With `require_replayable=True`, a dependency that cannot be pinned is refused before reading. The receipt pins data only; it does not freeze quality reports, configuration, or software versions.

A local `cne serve` also offers `GET /api/read/{dataset}`, returning rows with the receipt of the same read. The window is at most 366 days and more than 1000 rows are refused; use Python for bulk research.

## scan() and read_scope() {#scan}

```python
import polars as pl
from cnequity.query import read_scope, scan

with read_scope():
    lf = scan("daily_bars", start="2020-01-01", symbols=["600519.SH"])
    df = lf.filter(pl.col("close") > 0).collect()
```

`symbols` takes one symbol or a list. `600519` and `sh600519` are read as `600519.SH`; in `index_bars` a six-digit code is an index. A spelling that is not a symbol, such as a company name, raises an error instead of returning an empty table.

`scan()` returns a raw `polars.LazyFrame` with date-partition and symbol filtering only; it applies no adjustment, universe, or PIT. Its parameters are `start`, `end`, `symbols`, `revision`, `revision_map`, `config`, and `data_root`.

!!! warning "Collect lazy queries inside `read_scope()`"

    A lazy query reads files only when it is collected. Build and collect it inside `read_scope()` so retention cannot delete the files it needs in the meantime; collecting outside the scope can fail on files that were cleaned up.

## load_profile() {#load-profile}

Returns what was knowable about several securities, at several cutoffs, for several fields, as a long table with one row per `(symbol, as_of, field)`.

```python
from datetime import date
from cnequity.query import load_profile

p = load_profile(
    ["listed", "status.st", "shares.total", "fsi:net_profit", "industry.sw.l1"],
    symbols=["600519.SH"], as_of_dates=[date(2024, 4, 30)],
    pit_mode="best_effort",    # or "strict", "published"
)
```

| Field | Source |
|---|---|
| `listed` | `instruments`: 1 when the cutoff falls within the listing period |
| `status.trading`, `status.st` | `trading_status`: the latest row on or before the cutoff; an empty ST means unknown |
| `shares.total`, `shares.float`, `shares.free_float` | `share_structure`: both the change date and the announcement date have passed |
| `holders.count` | `shareholder_counts`: known after announcement |
| `fsi:<item code>` | `financial_statement_items`: the latest report period visible at the cutoff |
| `industry.<sw\|eastmoney>.l<1\|2\|3>` | `industry_members`: the latest snapshot on or before the cutoff |

Returned columns are `value_num`, `value_str`, `label`, `field_date`, `visible_from`, `source`, `pit_quality`, `age_days`, and `missing_reason`. `missing_reason` distinguishes before listing, after delisting, outside coverage, not yet published, value unknown, missing PIT evidence, and no record. `pit_mode="published"` accepts only values with a recorded publication time, and `cutoff=time(15)` requires that time to be before 15:00 Beijing time on the cutoff day. `canonical=True` first maps each symbol to the code in effect on that day.

## Lake state {#lake-state}

| Function | Returns |
|---|---|
| `list_datasets()` | One row per dataset: layer, main date column, history mode, backfill source, PIT declaration, whether it has data, coverage bounds, watermark, current revision, and contract fingerprint. Date bounds do not prove there are no gaps in between |
| `dataset_state(dataset)` | `DatasetState`: current revision number, revision id, commit time, run id, schema version, contract fingerprint, content digest, and changed partitions. Downstream caches use it to tell whether data changed; do not rely on the latest date alone |
| `dataset_revisions(dataset, after=revision_id)` | Committed revisions after that one, oldest first. Raises `ValueError` when the history after it is incomplete; callers should then treat the dataset as changed |
| `dataset_attempt(dataset)` | The most severe step outcome for the dataset in the latest collection (stage, status, reason, run id). A failed collection does not remove the previous readable data, so show the data date and the failure reason together |
| `dataset_schema(dataset)` | Declared columns and Polars types |
| `dataset_coverage(dataset)` | First and last date as `(date, date)`, or `None` with no data. Read from the catalog's file statistics, so it costs the same however long the history is. It does not prove there are no gaps either |
| `dataset_contract(dataset)`, `data_contract_fingerprint(dataset)` | What the dataset declares (primary key, date column, units, PIT, allowed staleness and so on), and a fingerprint of its row shape |

### Run record {#runs}

A latest date cannot say whether last night's job ran, or whether all of it did. The run record can. `cnequity.query.runs.open_run_log()` opens it read-only: it creates and migrates nothing and takes no write lock. It raises `FileNotFoundError` when no job has run in the lake.

| Method | Returns |
|---|---|
| `runs(job=None)` | Runs, newest first; `job` is a name such as `daily:core` or `init` |
| `dataset_results(run_id)` | What the run did with each dataset at each stage |
| `verdict(run_id)` | Whether everything due arrived, why not, and the totals |
| `incomplete_init()` | The `cne init` that still has an unfinished step, or `None` |

### What the data can support {#evidence}

`cnequity.query.evidence` reads what the lake already holds and never uses the network. The first argument of each function is the config that `resolve_config(...)` returns.

| Function | Answers |
|---|---|
| `historical_universe_validity(config, start, end)` | Whether the universe over this history is fit for strict research |
| `st_evidence_coverage_report(config, start, end)` | Whether ST evidence covers this window |
| `st_evidence_supported_window(config)` | The window ST evidence does support, with each source's interval |
| `current_st_universe(config)` | The securities that need ST evidence |
| `unexplained_factor_steps(config, upto=day)` | Recent factor steps with no corporate action behind them |
| `reviewed_rights_inventory(...)` | The inventory of reviewed cash rights |

`cnequity.query.trading_status` holds the shared rules for reading `trading_status` rows: `is_risk_warning`, `risk_warning_expr`, `not_trading_expr`, `evidence_rank`, and others. `cnequity.query.symbols` tells a code's market and kind, and `cnequity.query.sources` reads the register of source terms.

### Price-limit rules {#price-limits}

`limit_band_expr(day)` returns a Polars expression for the daily limit as a fraction, reading the `symbol` and `risk_warning` columns; `day` is one date or `pl.col("trade_date")`. It is null where the market had no limit. `limit_price_exprs(reference, band)` gives the upper and lower prices under the exchanges' rounding. Neither knows that a new listing's first sessions have no limit; for published results read `limit_prices`.

### Portable snapshots {#portable-snapshots}

`SnapshotStore(config, snapshot_root=directory)` saves chosen datasets with checksums as a standalone snapshot: `create(name, datasets)`, `verify(name)`, `restore(name, target_data_root=...)`. The snapshot goes under `snapshot_root`; creating one holds the lake's write lock briefly while it lists the files, not while it copies them.

## Minute resampling {#resample}

`resample_trade_bars(frame, "5m")` resamples complete 1m trade bars to 5m, 15m, 30m, or 60m, and 5m bars to 15m, 30m, or 60m. Morning and afternoon sessions align separately, and incomplete constituent minutes raise an error. `resample_minute_history(minute_1m, minute_5m, "15m")` uses 1m where a symbol-day has it and 5m otherwise, recording the input in `resampled_from`. Neither writes to the lake; to store the result, run `cne derive minute_bars_15m`.

`resample_minute_history(minute_1m, minute_5m, "5m")` also builds full 5-minute sessions. It uses 240 1-minute bars per symbol-day, falling back to 48 native 5-minute bars only when the entire 1-minute session is absent. Incomplete inputs raise an error. This function operates on the supplied data. See [minute bars](../datasets/schema.md#minute_bars) for cross-frequency checks and corrections.

`resample_trade_bars(frame, "1d")` builds daily bars labelled at 15:00 from complete 1m or 5m sessions. The first interval with trades sets the open. High, low and close also use only intervals with positive volume or turnover. A day without trades produces no daily bar. Missing minutes raise an error. Volume and turnover are sums of the input bars and may differ from exchange totals due to rounding.

## Security identifier continuity {#identifiers}

`canonical_symbol`, `canonicalize_dated_identifiers`, and `identifier_changes` can be imported from `cnequity.query` directly. `cnequity.domain.security_identifiers` is a public read contract offering `canonical_symbol`, `canonicalize_dated_identifiers`, `identifier_aliases`, `identifier_changes`, `transitions_on`, `former_codes`, and `drop_former_code_twins`. The registry lists only code changes whose effective date and exchange ratio are supported by announcements. `canonicalize_dated_identifiers(frame, date_col=..., key_columns=...)` maps dated rows to the code in effect on that day. `drop_former_code_twins(frame, date_col=...)` goes the other way: when a day holds both codes it keeps the current one. `former_codes()` returns former code to current code, Beijing included. Removing or renaming these functions requires a deprecation period.

## SQL {#sql}

`cne query --sql` and the DuckDB view database read published data, with one view per dataset under its own name. `daily_bars_adj` adds adjusted columns, anchoring forward adjustment at each symbol's latest bar in the lake; for an explicit window, use the table macros `daily_bars_qfq(DATE '2020-01-01', DATE '2020-12-31')` (anchored in that window), `daily_bars_hfq(...)` and `daily_bars_total_return(...)`, which match `load()` and read only the window; add `symbols := ['600519.SH']` to read only those symbols, several times faster over long windows (for example `daily_bars_hfq(DATE '2020-01-01', DATE '2026-12-10', symbols := ['600519.SH'])`). Minute bars (`minute_bars`, `minute_bars_5m` through `minute_bars_60m`) and `trade_ticks` have `<dataset>_hfq` and `<dataset>_qfq` macros of the same shape, matching `load(..., adjust=...)` with adjusted columns named `adj_<price>`. `index_constituents_as_of(DATE '2024-06-30')` returns each index's latest whole book on or before that date, matching `load('index_constituents', as_of=...)`; add `index_symbols := ['000300.SH']` to read only those indexes. SQL does not apply the strict PIT, universe, or missing-factor checks that `load()` applies to ordinary tables.

## Next steps {#next}

| To do this | Read |
|---|---|
| Semantics of adjustment, PIT, and universes | [Query and research](../query/guide.md) |
| Get current prices and board rankings | [Realtime quotes](realtime.md) |
| Let an AI agent read the lake | [MCP](mcp.md) |
| How revisions and retention work | [Design](../architecture/overview.md#revisions) |
