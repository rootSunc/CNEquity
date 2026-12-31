<div align="center">
  <img src="docs/assets/logo.svg" width="60" height="60" alt="CNEquity logo">
  <h1>CNEquity · China A-share local data lake</h1>
  <p><b>One command turns Shanghai, Shenzhen, and Beijing A-share data into a data lake on your own disk for quant research and backtesting: updated daily, reproducible, and queryable from Python, SQL, and AI.</b></p>

<sub>`90 Datasets` · `SH · SZ · BJ Full Market` · `Delisted Stocks Preserved` · `Point-in-Time Financials` · `Python · DuckDB SQL · Web Console · MCP`</sub>

<br>

[![CI](https://github.com/rootSunc/CNEquity/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/rootSunc/CNEquity/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/cnequity?logo=pypi&logoColor=white)](https://pypi.org/project/cnequity/)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue)](docs/en/getting-started/installation.md)
[![Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
[![PyPI downloads](https://img.shields.io/pypi/dm/cnequity?label=downloads)](https://pypistats.org/packages/cnequity)
[![GitHub stars](https://img.shields.io/github/stars/rootSunc/CNEquity?style=flat)](https://github.com/rootSunc/CNEquity/stargazers)
[![Glama MCP score](https://glama.ai/mcp/servers/rootSunc/CNEquity/badges/score.svg)](https://glama.ai/mcp/servers/rootSunc/CNEquity)

[中文](README.md) · [Documentation](https://rootsunc.github.io/CNEquity/en/) · [Dataset catalog](docs/en/datasets/catalog.md) · [Changelog](CHANGELOG.md) · [Releases](https://github.com/rootSunc/CNEquity/releases)

<br>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme-hero.dark.en.svg">
  <img src="docs/assets/readme-hero.light.en.svg" width="900" alt="CNEquity open-source China A-share local data lake: free public sources with no sign-up or token flow through cne sync, which fetches only the gaps, validates and publishes atomically; Shanghai, Shenzhen and Beijing prices, adjustment factors, financial statements, announcements, fund flows, Stock Connect, indices, sectors, macro, futures and options land incrementally in local Parquet, queried from Python, SQL, MCP and a browser dashboard">
</picture>
</div>

Free A-share data APIs are easy to find, yet every quant researcher ends up writing the same plumbing: loops over endpoints, rate limits and restarts, files on disk, delisted stocks patched back in, adjustment factors lined up, and look-ahead in financial statements to guard against. **CNEquity turns that plumbing into a local data lake** for quant research, quantitative trading, and backtesting.

## Highlights

- **No sign-up, no token**: basic collection uses public sources only; Tushare and other paid sources backfill history only when you turn them on.
- **90 datasets**: Shanghai, Shenzhen, and Beijing stock prices, adjustment factors, financial statements, announcements and corporate events, fund flows, dragon-tiger lists, Stock Connect, indices and sectors, macro, and futures and options, organized by research use into L0–L9 ([dataset catalog](docs/en/datasets/catalog.md)).
- **Resumable, fetches only the gaps**: a coverage ledger records how far each partition has been fetched, so rerunning the same command picks up where it stopped; each batch publishes atomically once its checks pass, so nobody reads half-written data ([coverage and planning](docs/en/architecture/overview.md#coverage)).
- **Backtest-safe**: adjustment built in, financials strictly point-in-time by disclosure date, and versioned historical universes that keep delisted stocks ([query semantics](docs/en/query/guide.md#pit)).
- **Row-level provenance and replay**: every row carries `source`, `data_version`, and `fetched_at`; pin a revision and keep a read receipt ([revisions and reproducibility](docs/en/architecture/overview.md#revisions)).
- **Ask AI directly**: `cne mcp` hands the lake read-only to Claude, ChatGPT, Cursor, and other MCP clients ([MCP guide](docs/en/query/mcp.md)).
- **Self-hosted and easy to run**: your data is Parquet on your own disk; `cne serve` opens a browser dashboard, `cne schedule install` sets up a daily job, and `cne check` verifies the result ([daily updates](docs/en/operations/runbook.md)).

## Quick start

Requires Python 3.11+ on macOS, Linux, or Windows.

**1. Data right after install**, no lake required:

```bash
pip install cnequity
cne quote 600519 300750    # live quotes
```

```python
import cnequity as cne

cne.quote("600519")                     # live quote
cne.bars("600519", start="2024-01-01")  # unadjusted daily bars
```

**2. Try the lake in a minute**: fetch the last 30 trading days for 5 stocks into a separate directory under the current one that never touches your real lake (use `--profile sample` offline).

```bash
cne init --profile demo    # about a minute
cne serve                  # opens the dashboard in your browser
```

**3. Build the full lake**: every Shanghai, Shenzhen, and Beijing A-share, last 3 years. Then run `cne sync` once a day or let `cne schedule install` do it:

```bash
cne init     # the first run can take hours; rerun it after an interruption to resume
cne check    # confirm the data is complete and usable
```

Once a lake exists, read with adjustment and the research conventions:

```python
from cnequity.query import load

bars = load("daily_bars", symbols=["600519.SH"], adjust="hfq")
```

For deeper history (`cne init --profile full`) and collection scopes, see the [quickstart](docs/en/getting-started/quickstart.md#init-scope); on a machine with little memory or disk, read [Machines with little memory or disk](docs/en/getting-started/configuration.md#small-machines) first.

## Backtests without the usual traps

On the same rebalance date, fetching by disclosure date and fetching by period end return different financial statements; using today's stock list drops stocks that were trading then and delisted later.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme-pit.dark.en.svg">
  <img src="docs/assets/readme-pit.light.en.svg" width="900" alt="Avoiding look-ahead and survivorship bias in A-share backtests: CNEquity aligns financial statements to disclosure dates, so a rebalance date gets the published Q3 report rather than the not-yet-published annual report, and historical universes keep stocks that later delisted">
</picture>

The bias is not small: across three five-year windows in 2016–2025, dropping delisted stocks overstates equal-weight A-share returns by 6–7 percentage points. The method and code you can run are in [Research examples](docs/en/query/examples.md).

## Ask AI about A-shares

Connect the lake read-only to any MCP client. This prints the setup with your paths filled in, ready to paste:

```bash
cne mcp --print-config claude-code    # or codex, cursor, claude-desktop, vscode, gemini, windsurf
```

Then ask: "Which day had CATL's highest close in the last 30 trading days?" See the [MCP guide](docs/en/query/mcp.md) for every client.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme-mcp-chat.dark.en.svg">
  <img src="docs/assets/readme-mcp-chat.light.en.svg" width="900" alt="Querying a local A-share data lake read-only through cne mcp from Claude, ChatGPT, Cursor and other AI assistants: resolve_symbol maps CATL to 300750.SZ, run_sql reads daily_bars, and the answer is a highest close of CNY 348.20 in the last 30 trading days">
</picture>

## How it differs from common data tools

AKShare, Tushare, and Baostock are data APIs, made for fetching on demand; CNEquity is a data lake, made for building up history and querying it repeatedly (see [Design](docs/en/architecture/overview.md#scope) for scope and trade-offs).

| | AKShare | Tushare Pro | Baostock | CNEquity |
|---|---|---|---|---|
| Account and token | Not needed | Registration + token, unlocked by points | Anonymous login | Not needed |
| Storage and incremental resume | Your job | Your job | Your job | Built in |
| Delisted stocks and PIT financials | Depends on the interface | Depends on the interface | Partly provided | Built in |
| Row-level provenance and replay | None | None | None | Yes |
| Use by AI | Wrap it yourself | Wrap it yourself | Wrap it yourself | `cne mcp` |
| Real-time / intraday quotes | Yes | Some endpoints | No | Live snapshots, the five-level book, minute lines, and trades |
| First data in hand | One line of code | One line after sign-up | One line after login | One line for live quotes and unadjusted daily bars; a lake for the rest, with a one-minute demo |

## Data coverage

90 datasets (80 collected, 10 derived). Minutes, trade snapshots, futures and options, and [best-effort](docs/en/datasets/catalog.md#coverage) datasets such as money flow, news, and popularity ranks are off by default; turn them on in the config when you need them. Keys, history starts, and sources are in the [dataset catalog](docs/en/datasets/catalog.md) and [fields and units](docs/en/datasets/schema.md).

<details>
<summary><b>What each layer L0–L9 contains</b></summary>

| Tier | Research use | Representative datasets |
|---|---|---|
| L0 | Reference | Instruments, trading calendar, trading status, name history, convertible bonds, executives |
| L1 | Market data | Daily, index, and convertible-bond bars, price limits, adjustment factors, optional minutes and trade snapshots, delisting events |
| L2 | Corporate events | Corporate actions, announcement index, earnings forecasts and disclosure schedule, insider trades, share repurchases, bond calls and conversions |
| L3 | Fundamentals | Financials, business segments, valuations, share structure, holder counts and top holders, executive pay, consensus and broker forecasts |
| L4 | Capital and flows | Northbound holdings and top-10 turnover (daily northbound net flow history through 2024-08-16), margin trading, dragon-tiger lists, hot-money rosters and trades, limit-up ladders, chip distribution, block trades, fund flows |
| L5 | Industry structure | Index constituents, industry and sector membership, industry index |
| L6 | Macro | Macro indicators, market breadth |
| L7 | News and rotation | News, wires, investor Q&A, sentiment, popularity and strongest sectors, sector prices and flows, economic calendar |
| L8 | Risk and regulation | Share pledges, share unlocks, regulatory events |
| L9 | Derivatives | Futures and options contracts, contract bars, commodity bars, member positions, continuous futures, Greeks, minute bars |

</details>

## FAQ

**Can I get real-time quotes?** Yes. `cne.quote("600519")` gives the current price, `cne.market(board="star", sort="pct_change")` ranks a board, `cne.sectors()`, `cne.limit_pool()` and `cne.movers()` show sector rankings, the limit-up/down pool and fast movers, `cne.watch()` follows quotes (including `via="stream"` push), and `cne.option_chain()` / `cne.futures_intraday()` cover option chains and futures intraday bars; on the command line use `cne quote`, and AI agents use realtime MCP tools such as `get_quote`. Quotes are fetched on the spot from Tencent, Sina, and TDX, never written to the lake, and need no lake. `cne.bars("600519", start="2024-01-01")` fetches unadjusted daily bars when there is no lake. `cne.intraday()` and `cne.ticks()` give the session's minute line and trades; historical minute bars and trade snapshots are optional datasets. See [Realtime quotes](docs/en/query/realtime.md).

**Can it run backtests or place orders?** No, it is only the data layer. The tables `load()` returns and the Parquet that `cne storage export` writes plug into any backtesting framework.

**Can I use the data commercially?** The code is [Apache-2.0](LICENSE); upstream data has [separate terms](docs/en/legal-and-data-sources.md). No data lake is distributed with the repository.

**How do I upgrade?** `pip install -U cnequity`, then run `cne upgrade` to preview and add `--apply` to carry it out. Upgrading from 0.24.0 or earlier? Back up first and read [Upgrade to 0.25.0](docs/en/getting-started/upgrade-0.25.md).

## Ecosystem & Sister Project

- **US Equities Sister Project — [USEquity](https://github.com/rootSunc/USEquity)** shares the same `equitylake-core` (DuckLake + Parquet) engine and MCP contract, providing 33 US datasets, 21,500+ delisted stocks, ticker lineage, and point-in-time SEC EDGAR financials.
- **Local Console & Read-Only SQL** — `cne serve` opens the local dashboard and exposes coverage heatmaps alongside sandboxed read-only `/api/sql` queries.

## Documentation and contributions

[Quickstart](docs/en/getting-started/quickstart.md) · [Install and upgrade](docs/en/getting-started/installation.md) · [Configuration](docs/en/getting-started/configuration.md) · [Dataset catalog](docs/en/datasets/catalog.md) · [Query guide](docs/en/query/guide.md) · [Python API](docs/en/query/python-api.md) · [MCP](docs/en/query/mcp.md) · [Daily updates](docs/en/operations/runbook.md) · [Troubleshooting](docs/en/operations/troubleshooting.md) · [Commands and side effects](docs/en/operations/cli-surface.md) · [Design](docs/en/architecture/overview.md)

The project is in **0.x**. Found a problem or have an idea? Just open an [issue](https://github.com/rootSunc/CNEquity/issues); cite [CITATION.cff](CITATION.cff) for research, and report vulnerabilities privately using the [security policy](SECURITY.md). If it helps you, [star CNEquity](https://github.com/rootSunc/CNEquity).
