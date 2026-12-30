# Quickstart

Three steps: run one offline query to confirm the install, pick a live collection scope and build the lake, then inspect it in the browser and keep it updated daily.

## ① Run an offline query {#offline-sample}

Run these commands in an empty working directory; no network fetching and no credentials are needed. See [installation](installation.md) for system requirements.

```bash
python -m pip install cnequity
cne init --profile sample
cne query --sql "SELECT symbol, trade_date, close, source FROM daily_bars ORDER BY trade_date DESC LIMIT 5"
```

The sample writes synthetic data to `data/cnequity-sample/`. The result identifies its rows as `source=mock`, for checking installation and queries.

While no other config exists, `cne query`, `status`, `check`, `serve`, `doctor`, and `cne mcp --print-config` open the demo or sample lake in the working directory and say which one they used; the demo lake wins when both exist. Once you have a real config, or from another directory, add `--config configs/cnequity.sample.toml`. Commands that fetch or write, the MCP server, and `load()` in Python always need the config named.

!!! tip "Fully offline machines"

    DuckDB downloads `ducklake` and `sqlite_scanner` the first time you build a lake. For a fully offline setup, place the `.duckdb_extension` files for your DuckDB version and platform in one directory and set `EQUITYLAKE_EXTENSION_DIR` to that directory. If initialization fails because an extension is missing, supply it and rerun the command in the same directory.

## ② Choose a live collection scope {#init-scope}

| Command | Scope |
|---|---|
| `cne init --profile demo` | Collect the last 30 trading days of daily bars for 5 stocks from real sources into a separate demo lake, in about a minute, with its config in `configs/cnequity.demo.toml`. |
| `cne init` | The `quick` profile, with about three years of baseline data across the configured universe. |
| `cne init --profile full` | The same universe with deeper history. The default backfill starts on 2016-01-01, with actual coverage varying by dataset and source. |

Live initialization time depends on the history window, source responses, and network. Rerun the same `cne init` command to resume an interrupted initialization. For a `degraded` result, use `cne check` and `cne status --datasets` to inspect gaps. See [run results](../operations/runbook.md#results) for exit codes and verification.

!!! note "Choose the data directory first"

    To choose a data directory before initializing a production lake, run `cne config create --data-root /path/to/lake`. The default lookup uses an existing `configs/cnequity.toml` in the working directory or the user config. Run `cne config path` to see the active path.

## ③ Inspect and update the lake {#browser}

```bash
cne serve --read-only
```

From a terminal on this machine the browser opens by itself (`--no-open` turns that off); you can also visit <http://127.0.0.1:8787> to inspect rows, coverage, and run status. After initializing a production lake, use `cne sync` to update it.

![The cne serve dashboard showing offline sample daily bars and their source](../assets/cne-serve-sample.en.png)

## Next steps {#next}

| To do this | Read |
|---|---|
| Read adjusted prices, PIT financials, historical universes | [Queries and research](../query/guide.md) |
| See what data exists and how far it goes | [Data coverage](../datasets/catalog.md) |
| Update daily and handle gaps | [Daily updates](../operations/runbook.md) |
| Understand how the lake works | [Design](../architecture/overview.md) |
