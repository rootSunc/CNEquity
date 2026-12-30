---
description: Connect a local China A-share data lake to Claude, ChatGPT, Cursor, and other AI agents over read-only MCP.
---

# MCP

`cne mcp` serves the lake as read-only tools to any MCP client. It has no way to start collection, retries, or cleanup; fetching starts from the CLI or the `cne serve` operations page. The server speaks standard MCP JSON-RPC and is not tied to any model.

```bash
cne mcp --config /abs/path/to/cnequity.toml            # an existing lake
cne init --profile demo                                 # no lake yet: build a 5-stock demo lake first
cne mcp --config /abs/path/to/cnequity.toml --live      # no lake: fetch on demand without writing, limited scope
```

Write `--config` as an absolute path: you cannot know which directory a client starts the process from. A relative `[data].root` in the config resolves against the config file's directory. When the lake has no published data, the command exits and prints the resolved config and data directory instead of serving an empty lake.

## Connect a client {#clients}

The easiest way is to let CNEquity print the setup, with the absolute paths of `cne` and the config filled in:

```bash
cne mcp --print-config claude-code   # or codex, claude-desktop, cursor, gemini, windsurf, vscode
```

Claude Code and Codex get a command to run; the other clients get a JSON block and the file it belongs in. The command only prints and changes no client's configuration.

To set it up by hand, every stdio client uses the same command and arguments; only the config file location differs:

```json
{
  "mcpServers": {
    "cnequity": {
      "command": "cne",
      "args": ["mcp", "--config", "/abs/path/to/cnequity.toml"]
    }
  }
}
```

| Client | Setup |
|---|---|
| Claude Code | `claude mcp add cnequity -- cne mcp --config /abs/path/to/cnequity.toml`; add `-s user` to enable it for every project |
| Codex | `codex mcp add cnequity -- cne mcp --config /abs/path/to/cnequity.toml`, or `[mcp_servers.cnequity]` in `~/.codex/config.toml` |
| Claude Desktop, Cursor, Gemini CLI, Windsurf | The JSON above, in `claude_desktop_config.json`, `~/.cursor/mcp.json`, `~/.gemini/settings.json`, or `~/.codeium/windsurf/mcp_config.json` respectively |
| VS Code | `.vscode/mcp.json`, with the top-level key `servers` and `"type": "stdio"` |
| Clients that only accept a remote URL (such as ChatGPT) | See HTTP mode below |

If a desktop app cannot find `cne`, set `command` to the absolute path (`which cne`, or `where cne` on Windows): apps started from the Dock or Start menu do not inherit your shell's `PATH`.

### HTTP mode {#http}

```bash
TOKEN=$(python -c "import secrets; print(secrets.token_urlsafe(24))")
cne mcp --config /abs/path/to/cnequity.toml --http --token "$TOKEN"   # listens on 127.0.0.1:8788 by default
cloudflared tunnel --url http://localhost:8788                         # in another terminal: expose it over HTTPS
```

Give the client `https://<tunnel host>/mcp/<token>`. The server also accepts `Authorization: Bearer <token>` and `?token=<token>`. Listening on a non-loopback address requires `--token`. Without a token, only direct local connections are accepted, and requests with forwarding headers or a foreign Origin get 403.

!!! warning "The URL is a key"

    The URL is a key: anyone holding it can run any read-only SQL against the lake. Stop the tunnel when you are not using it.

In HTTP mode each `POST /mcp` returns JSON directly, with no SSE stream and no session.

## Tools {#tools}

| Tool | Purpose |
|---|---|
| `describe_lake` | The datasets in the lake with their coverage, history mode, and freshness, plus the semantics that make an answer correct. `readiness` is the verdict `cne status --gate` or `cne check` last reached (usable / failing / unproven) and when, or null before the first. Call it first in every session; `include_empty` lists registered datasets that have no data yet |
| `resolve_symbol` | Maps a company name or partial code to a standard code, such as 茅台 → `600519.SH`; includes delisted stocks |
| `query_bars` | Daily, index, and minute bars, with `adjust` and `universe` |
| `query_fundamentals` | Financial statement items; `as_of` is required and `pit_mode` defaults to `best_effort` |
| `query_dataset` | Any other dataset, filtered by date and symbol |
| `run_sql` | One read-only DuckDB `SELECT`, with every dataset as a view under its own name; for ranking, aggregation, percentiles, and joins across datasets |
| `get_quote` | Realtime quotes for up to 80 securities: last price, change, open/high/low, volume and amount, price limits, turnover rate, volume ratio, and market caps; codes and names are spelled as in `cne quote`, and `depth` adds the five-level book |
| `get_market_snapshot` | Realtime quotes for a whole board (all, sh, sz, bj, main, chinext, star, etf, cb), ranked by one column and cut to the first `top` rows (default 20, at most 200) |
| `get_intraday` | One security's minute line for the session, one bar per minute (240 in all); `every` of 5, 15, 30, or 60 merges them into larger bars; a futures contract works too, its night session first, with open interest |
| `get_ticks` | One security's latest trades in the session (default 100, at most 2,000): time, price, volume and amount, and the aggressor side; Shanghai and Shenzhen stocks and funds only, not indexes or Beijing |
| `get_futures_quote` | Realtime futures quotes (all six exchanges, from Sina): up to 80 contracts such as `RB2705` or `SA705`, or a board (all, an exchange, or a product) ranked by `sort`; `prev_close` is the previous settlement, and each row carries its own product's `session_state`. Use `mode=params` for opening and closing sizes and rates, or `mode=cost` to estimate opening funds with optional `capital` and `affordable_only`. |
| `get_options` | Realtime option quotes (commodity, index, and ETF, from Sina): `underlying` (such as `cu2702`, `000300`, or `510300`) with `expiry` gives the whole chain with implied volatility and Greeks, or `symbols` quotes up to 80 contracts |
| `get_sectors` | Sectors ranked right now, from Tencent: `kind` is industry, industry_l2, concept, or region, ranked by one column and cut to `top` rows; with members up, turnover, estimated main-force inflow, and the leading stock |
| `get_limit_pool` | The stocks at the upper limit (up), fallen back from it (broken), or at the lower limit (down), with the orders queued and the limit-up streak, largest queue first; `counts` is the total before the cut |
| `get_movers` | The fastest movers: a board's stocks ranked by their change over the last `window` seconds (default 300, from 30 to 900). The default answers at once; another window compares with a snapshot the server took earlier, so the first call says how many seconds are left, and it adds the turnover in the window and how that compares with the earlier pace |

The semantics are in the responses, not only in these docs:

- `query_bars` warns when `adjust` is missing and, when it is present, reports how many rows have `adj_is_exact=false`; responses echo `adjust` and `universe`. `include_now=true` (`daily_bars` and `index_bars`, with symbols) appends today's session so far from the live quote, as a row with `origin=realtime` whose close is the latest price and whose volume and amount are running totals; for `minute_bars` and `minute_bars_5m` it appends the session's minute bars from TDX.
- `query_fundamentals` refuses a call without `as_of`: defaulting to today would answer a historical question with today's information. When a strict query is empty but backfilled rows exist, `note` says so.
- Every response carries `total`, `returned`, and `truncated`. When a result is truncated, aggregate with `run_sql` instead of averaging the truncated rows.
- Provenance is summarized by source in `sources`; pass `include_provenance: true` for per-row provenance.
- The nine realtime tools fetch from Tencent, Sina, and TDX on the spot, write nothing to the lake, and do not need `--live`. Responses carry `origin: realtime` and the trading day and phase in `session`; on a non-trading day, before the open, or after the close, `live` is false and `warning` says these are that session's last prices.

`query_dataset` and dashboard browsing share one row limit, `[query].scan_budget_rows` (default 4,000,000 rows selected before paging). A request over the limit that names more than 20 symbols, or none, is refused with the latest date window that fits.

## run_sql boundaries {#run-sql}

It accepts exactly one `SELECT`, as judged by DuckDB's own parser, so a second statement hidden behind a comment is still detected. The lake holds vendor text such as news, and SQL reaching this tool may be influenced by that content, so the connection is also restricted: it is read-only, it may read only the directories holding published data, external access and extension auto-install and auto-load are off, and the settings are locked. `read_csv`, `read_parquet`, and similar calls pointing outside the lake or at URLs fail. This is not an operating-system sandbox; use process or container isolation for untrusted agents.

The `daily_bars_adj` view carries adjusted columns; over an explicit window, use `daily_bars_qfq(DATE '2020-01-01', DATE '2020-12-31')`, `daily_bars_hfq(...)` or `daily_bars_total_return(...)`; each takes `symbols := ['600519.SH']` to read only those symbols. Minute bars (`minute_bars`, `minute_bars_5m` through `minute_bars_60m`) and `trade_ticks` have `<dataset>_hfq` and `<dataset>_qfq` macros of the same shape, such as `minute_bars_5m_qfq(...)`. For index members on a date, use `index_constituents_as_of(DATE '2024-06-30', index_symbols := ['000300.SH'])`.

## --live {#live}

`--live` fetches data the lake does not have straight from the source, without writing it. It supports only `resolve_symbol` (current security master data, without delisted stocks) and unadjusted `daily_bars`. Minute bars, indexes, financial statements, other datasets, and `run_sql` all fail explicitly, because an agent reads an empty result as "this never happened". Passing `adjust` or `universe` also fails: adjustment factors are a separately derived dataset in the lake, and treating unadjusted prices as adjusted is wrong across every ex-date.

Every response carries `origin` (`live` or `lake`), and live responses describe what is missing. Each call is limited to 50 symbols and 800 days and must name `symbols` explicitly. Apart from the rate limiter's own state file, nothing is written. `--live` is off by default and never turned on automatically: a broken lake should produce an error, not a quietly different answer.

## Troubleshooting {#troubleshooting}

| Symptom | Fix |
|---|---|
| The client reports a parse error | stdout is the JSON-RPC channel and logs already go to stderr; a `print` you added corrupts it |
| A tool says a dataset has no data | The dataset is still empty in this lake; check with `describe_lake` and `include_empty: true`, or run its collection |
| The answers come from the wrong lake | The first field `describe_lake` returns is `data_root`; check that `--config` is absolute |

!!! tip "Before answering a research question"

    Before answering a research question, check coverage with `describe_lake` and read the semantics and truncation notes in each response. When data was not collected or evidence is insufficient, an empty result does not show that an event did not happen.

## Next steps {#next}

| To do this | Read |
|---|---|
| No lake yet: build one first | [Quick start](../getting-started/quickstart.md) |
| Read the same data from Python | [Python API](python-api.md) |
| See what data exists and how far it goes | [Data and coverage](../datasets/catalog.md) |
