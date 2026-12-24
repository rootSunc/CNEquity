---
title: CNEquity · China A-share local data lake
description: Open-source China A-share local data lake for quant research and backtesting. No sign-up or token; one command builds Shanghai, Shenzhen, and Beijing prices, adjustment factors, financials, announcements, fund flows, indices, sectors, macro, and futures and options into local Parquet, queried from Python, SQL, and AI over MCP.
hide:
  - navigation
  - toc
---

<div class="cne-home" markdown>

<section class="cne-hero" markdown>

<span class="cne-eyebrow">Open source · Apache-2.0 · no sign-up, no token</span>

<h1>CNEquity<br><span class="cne-accent">China A-share local data lake</span></h1>

<p class="cne-lead">One command turns Shanghai, Shenzhen, and Beijing A-share data into a data lake on your own disk for quant research and backtesting: updated daily, reproducible, and queryable from Python, SQL, and AI.</p>

<div class="cne-actions" markdown>

[Get started :material-arrow-right:](getting-started/quickstart.md){ .md-button .md-button--primary }
[:fontawesome-brands-github: GitHub](https://github.com/rootSunc/CNEquity){ .md-button }
<span class="cne-install">`pip install cnequity`</span>

</div>

<p class="cne-search-hint">Press <kbd>/</kbd> to search the docs, for example "northbound", "adjustment", "PIT", or "rate limit".</p>

<div class="cne-hero-figure" markdown>

![CNEquity open-source China A-share local data lake: public sources flow through cne sync, which fetches only the gaps, validates and publishes atomically; prices, adjustment factors, financials, announcements, fund flows, indices, sectors, macro, futures and options land in local Parquet, queried from Python, SQL, MCP and a browser dashboard](assets/readme-hero.light.en.svg#only-light)
![CNEquity open-source China A-share local data lake: public sources flow through cne sync, which fetches only the gaps, validates and publishes atomically; prices, adjustment factors, financials, announcements, fund flows, indices, sectors, macro, futures and options land in local Parquet, queried from Python, SQL, MCP and a browser dashboard](assets/readme-hero.dark.en.svg#only-dark)

</div>

</section>

<div class="cne-stats">
  <div><b>88</b><span>datasets in tiers L0–L9</span></div>
  <div><b>3</b><span>exchanges: Shanghai, Shenzhen, Beijing</span></div>
  <div><b>0</b><span>sign-ups, tokens, or fees</span></div>
  <div><b>4</b><span>ways to query: Python · SQL · MCP · browser</span></div>
</div>

<div class="cne-section" markdown>

<div class="cne-head" markdown>
<span class="cne-kicker">Start</span>

## Up and running in a minute {#get-started}

Requires Python 3.11+ on macOS, Linux, or Windows. Try the demo first, then build the full lake.
</div>

=== "① Try it in a minute"

    Fetch the last 30 trading days for 5 stocks from live sources into a separate directory that never touches your real lake.

    ```bash
    pip install cnequity
    cne init --profile demo    # about a minute
    cne serve                  # opens the dashboard in your browser
    ```

=== "② Hand it to AI"

    Connect the lake read-only to Claude, ChatGPT, Cursor, or any other MCP client, then ask. See [MCP](query/mcp.md) for every client.

    ```bash
    # prints the setup with your paths filled in; or codex, cursor, claude-desktop, vscode...
    cne mcp --print-config claude-code
    ```

    ![Querying a local A-share data lake read-only through cne mcp from an AI assistant: resolve_symbol maps CATL to 300750.SZ and run_sql reads daily_bars](assets/readme-mcp-chat.light.en.svg#only-light)
    ![Querying a local A-share data lake read-only through cne mcp from an AI assistant: resolve_symbol maps CATL to 300750.SZ and run_sql reads daily_bars](assets/readme-mcp-chat.dark.en.svg#only-dark)

=== "③ Build the full lake"

    Every Shanghai, Shenzhen, and Beijing A-share, last 3 years (`--profile full` backfills to 2016). Rerun the same command to resume after a break, then run `cne sync` daily or let `cne schedule install` do it.

    ```bash
    cne init     # the first run can take hours
    cne check    # confirm the data is complete and usable
    cne sync     # once a day from then on
    ```

=== "Offline"

    No network or credentials: build a synthetic sample lake and run a first query to verify the install.

    ```bash
    python -m pip install cnequity
    cne init --profile sample
    cne query --sql "SELECT symbol, trade_date, close, source FROM daily_bars ORDER BY trade_date DESC LIMIT 5"
    ```

</div>

<div class="cne-section" markdown>

<div class="cne-head" markdown>
<span class="cne-kicker">Why</span>

## A lake, not an API call every time {#why}

Loops over endpoints, rate limits and restarts, delisted stocks, adjustment, look-ahead: the plumbing every quant researcher rewrites, done once.
</div>

<div class="cne-split" markdown>
<div markdown>

<span class="cne-tag">Resumable</span>

### Resumes after a break, never leaves half-written data

A coverage ledger records how far each partition has been fetched, so `cne sync` only fills the gaps. After a network drop, rate limit, or Ctrl-C, rerun the same command to pick up where it stopped; each batch publishes atomically once its checks pass, so readers always see a complete snapshot.

[Coverage and planning :material-arrow-right:](architecture/overview.md#coverage)

</div>
<div markdown>

![Resume illustration: the first run is cut off by a network failure, the next run fetches only unfinished partitions and publishes atomically once checks pass](assets/site-resume.light.en.svg#only-light)
![Resume illustration: the first run is cut off by a network failure, the next run fetches only unfinished partitions and publishes atomically once checks pass](assets/site-resume.dark.en.svg#only-dark)

</div>
</div>

<div class="cne-split cne-flip" markdown>
<div markdown>

<span class="cne-tag">Backtest-safe</span>

### PIT, delisted stocks, and adjustment built in

Financials are strictly point-in-time by disclosure date, so a rebalance only sees what was published; versioned historical universes keep stocks that delisted later, and dropping them overstates 2016–2025 equal-weight returns by 6–7 percentage points; adjustment factors land with prices, and one argument switches the method.

[Query semantics :material-arrow-right:](query/guide.md#pit) · [Research examples :material-arrow-right:](query/examples.md)

</div>
<div markdown>

![Avoiding look-ahead and survivorship bias in A-share backtests: financials aligned to disclosure dates, historical universes keep stocks that later delisted](assets/site-pit.light.en.svg#only-light)
![Avoiding look-ahead and survivorship bias in A-share backtests: financials aligned to disclosure dates, historical universes keep stocks that later delisted](assets/site-pit.dark.en.svg#only-dark)

</div>
</div>

<div class="cne-split" markdown>
<div markdown>

<span class="cne-tag">Provenance</span>

### Every row traceable, every backtest rerunnable

Every row carries `source`, `data_version`, and `fetched_at`. Each publication is a revision you can pin and read with a read receipt, so results reproduce on exactly the same data months later.

[Revisions and reproducibility :material-arrow-right:](architecture/overview.md#revisions)

</div>
<div markdown>

![Provenance and replay illustration: every row carries its source, data version and fetch time; reading a pinned revision yields a read receipt](assets/site-provenance.light.en.svg#only-light)
![Provenance and replay illustration: every row carries its source, data version and fetch time; reading a pinned revision yields a read receipt](assets/site-provenance.dark.en.svg#only-dark)

</div>
</div>

</div>

<div class="cne-section" markdown>

<div class="cne-head" markdown>
<span class="cne-kicker">Data</span>

## 88 datasets, tiered by research use {#coverage}

Minutes, trade snapshots, futures and options, and best-effort datasets are off by default; turn them on in the config. Click a tier to jump to it in the [dataset catalog](datasets/catalog.md).
</div>

| Tier | Research use | Datasets | Main datasets |
|---|---|---|---|
| [L0](datasets/catalog.md#l0-reference) | Reference | <span class="cne-bar" style="--n:8"></span>8 | `instruments` `trading_calendar` `trading_status` `name_history` |
| [L1](datasets/catalog.md#l1-prices) | Market data | <span class="cne-bar" style="--n:13"></span>13 | `daily_bars` `adj_factors` `index_bars` `minute_bars` `delisting_events` |
| [L2](datasets/catalog.md#l2-corporate-events) | Corporate events | <span class="cne-bar" style="--n:9"></span>9 | `corporate_actions` `announcement_index` `earnings_forecasts` `holder_trades` |
| [L3](datasets/catalog.md#l3-fundamentals) | Fundamentals | <span class="cne-bar" style="--n:9"></span>9 | `financial_statement_items` `valuation_metrics` `share_structure` `top_holders` |
| [L4](datasets/catalog.md#l4-capital-flows) | Capital and flows | <span class="cne-bar" style="--n:17"></span>17 | `northbound_holdings` `margin_trading` `dragon_tiger` `block_trades` `fund_flow` |
| [L5](datasets/catalog.md#l5-industry-structure) | Industry structure | <span class="cne-bar" style="--n:4"></span>4 | `index_constituents` `industry_members` `sector_members` |
| [L6](datasets/catalog.md#l6-macro) | Macro | <span class="cne-bar" style="--n:2"></span>2 | `macro_indicators` `market_breadth` |
| [L7](datasets/catalog.md#l7-sentiment--rotation) | News and rotation | <span class="cne-bar" style="--n:13"></span>13 | `news_headlines` `investor_qa` `popularity_ranks` `sector_bars` |
| [L8](datasets/catalog.md#l8-risk-and-compliance) | Risk and regulation | <span class="cne-bar" style="--n:3"></span>3 | `pledge_stats` `share_unlock_schedule` `regulatory_events` |
| [L9](datasets/catalog.md#l9-derivatives) | Derivatives | <span class="cne-bar" style="--n:8"></span>8 | `futures_bars` `option_bars` `futures_continuous` `option_greeks` |

#### Common research recipes {#recipes}

=== "Adjusted bars"

    ```python
    from cnequity.query import load

    bars = load("daily_bars", symbols=["600519.SH"],
                start="2024-01-01", end="2024-12-31",
                adjust="hfq", strict_adj=True)   # "qfq" for forward-adjusted
    ```

=== "PIT financials"

    ```python
    facts = load("financial_statement_items", symbols=["000001.SZ"],
                 items=["revenue"], as_of="2026-05-07",
                 pit_mode="strict")   # only versions the lake had seen by then
    ```

=== "Historical universe"

    ```python
    bars = load("daily_bars", start="2018-01-01", end="2018-12-31",
                profile="cn_a_sh_sz_research_v1")   # keeps stocks that delisted later
    ```

=== "SQL / export"

    ```bash
    cne query --sql "SELECT * FROM daily_bars_hfq(DATE '2024-01-01', DATE '2024-06-30', symbols := ['600519.SH'])"
    cne storage export daily_bars --out ./parquet-export
    ```

More in the [query guide](query/guide.md) and the [Python API](query/python-api.md).

??? note "How is it different from AKShare, Tushare, and Baostock?"

    They are data APIs, made for fetching on demand; CNEquity is a data lake, made for building up history and querying it repeatedly (trade-offs in [Design](architecture/overview.md#scope)).

    | | AKShare | Tushare Pro | Baostock | CNEquity |
    |---|---|---|---|---|
    | Account and token | Not needed | Registration + token, unlocked by points | Anonymous login | Not needed |
    | Storage and incremental resume | Your job | Your job | Your job | Built in |
    | Delisted stocks and PIT financials | Depends on the interface | Depends on the interface | Partly provided | Built in |
    | Row-level provenance and replay | None | None | None | Yes |
    | Use by AI | Wrap it yourself | Wrap it yourself | Wrap it yourself | `cne mcp` |
    | Real-time / intraday quotes | Yes | Some endpoints | No | Live snapshots, the five-level book, minute lines, and trades |
    | First data in hand | One line of code | One line after sign-up | One line after login | One line for live quotes and unadjusted daily bars; a lake for the rest, with a one-minute demo |

</div>

<div class="cne-section" markdown>

<div class="cne-head" markdown>
<span class="cne-kicker">Help</span>

## Find the docs, or start with the FAQ {#navigation}
</div>

<div class="cne-two" markdown>
<div markdown>

### I want to… {#by-question}

| | |
|---|---|
| Install and run a first query | [Quickstart](getting-started/quickstart.md) |
| Pick a scope or move the data directory | [Collection scope](getting-started/quickstart.md#init-scope) · [Configuration](getting-started/configuration.md#lake-and-resources) |
| Run on a small machine | [Small machines](getting-started/configuration.md#small-machines) |
| Find which dataset holds some data | [Dataset catalog](datasets/catalog.md) |
| Look up a field's meaning and unit | [Fields and units](datasets/schema.md) · [Financial items](datasets/financial-items.md) |
| Connect an AI assistant | [MCP](query/mcp.md) |
| Update automatically every day | [Daily updates](operations/runbook.md) |
| Fix failures, rate limits, or gaps | [Troubleshooting](operations/troubleshooting.md) |
| Upgrade to a new version | [Install and upgrade](getting-started/installation.md) |
| Know what a command touches | [Commands and side effects](operations/cli-surface.md) |
| Understand the design | [Design](architecture/overview.md) |

</div>
<div markdown>

### FAQ {#faq}

??? question "Can I get real-time quotes?"

    Yes. `cne.quote("600519")` gives the current price, `cne.market(board="star", sort="pct_change")` ranks a board, and `cne.watch()` follows quotes as they move; on the command line use `cne quote`, and AI agents use the MCP tool `get_quote`. Quotes are fetched on the spot from Tencent, Sina, and TDX, never written to the lake, and need no lake. `cne.bars("600519", start="2024-01-01")` fetches unadjusted daily bars when there is no lake. `cne.intraday()` and `cne.ticks()` give the session's minute line and trades; historical minute bars and trade snapshots are optional datasets. See [Realtime quotes](query/realtime.md).

??? question "Do I need an account or a token?"

    No. Basic collection uses public sources only; Tushare and other paid sources backfill history only when you turn them on.

??? question "Where is the data stored, and how much space does it take?"

    In the local data directory you configure: set it with `cne config create --data-root /path/to/lake` and check the active config with `cne config path`. `cne storage usage` shows the footprint; on a small machine read [Small machines](getting-started/configuration.md#small-machines) first.

??? question "Can it run backtests or place orders?"

    No, it is only the data layer. The tables `load()` returns and the Parquet that `cne storage export` writes plug into any backtesting framework.

??? question "What if collection fails or gets rate-limited?"

    Rerun the same command to resume; finished partitions are never downloaded again. `cne check` and `cne status --datasets` show the gaps, and [Troubleshooting](operations/troubleshooting.md) maps errors to fixes.

??? question "How do I upgrade?"

    `pip install -U cnequity`, then run `cne upgrade` to preview and add `--apply` to carry it out. Upgrading from 0.24.0 or earlier? Back up first and read [Upgrade to 0.25.0](getting-started/upgrade-0.25.md).

??? question "Can I use the data commercially?"

    The code is Apache-2.0; upstream data has [separate terms](legal-and-data-sources.md). No data lake is distributed with the repository.

</div>
</div>

</div>

<div class="cne-cta" markdown>

**Build your first A-share data lake on your own machine in a minute.**

[Get started :material-arrow-right:](getting-started/quickstart.md){ .md-button .md-button--primary }
[:fontawesome-brands-github: Star on GitHub](https://github.com/rootSunc/CNEquity){ .md-button }

<p class="cne-fine">Code under Apache-2.0; upstream data has separate terms · <a href="https://github.com/rootSunc/CNEquity/releases">Releases</a></p>

</div>

</div>
