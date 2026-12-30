# Realtime quotes

Use `cne.quote()` for what a few securities trade at now, `cne.market()` to rank a whole board, `cne.sectors()` to rank sectors, `cne.limit_pool()` for the stocks at their price limits, `cne.movers()` for what is moving fastest, `cne.watch()` to follow quotes as they move, and `cne.intraday()` and `cne.ticks()` for the session's minute line and trades. Quotes are fetched on the spot from Tencent, Sina, and TDX and never written to the lake; no lake is needed.

```python
import cnequity as cne

cne.quote("600519")                                  # one security
cne.quote(["茅台", "000001.SZ", "sz300750", "gzmt"])  # any spelling, names and pinyin too
cne.quote("600519", depth=True)                      # with the five-level order book
cne.market(board="star", sort="pct_change", top=20)  # the STAR Market's top 20 gainers
cne.sectors(top=10)                                  # the 10 best Shenwan level-1 industries
cne.limit_pool()                                     # limit-up stocks, with queues and streaks
for frame in cne.watch(["600519", "000001"], interval=3):
    print(frame)                                     # every row first, then only rows that moved
cne.watch(["600519", "000001"], via="stream")        # pushed by Sina instead
cne.movers(top=20)                                   # the 20 fastest risers of the last five minutes
cne.intraday("600519")                               # the session's minute line, 240 one-minute bars
cne.intraday("600519", every=5)                      # merged into five-minute bars
cne.ticks("600519", last=50)                         # the latest 50 trades
cne.bars("600519", start="2026-01-01")  # no lake: unadjusted daily bars, fetched now
cne.bars("600519", start="2026-01-01", adjust="qfq", include_now=True)  # lake: adjusted bars plus today
cne.futures_quote(["rb2705", "IF2701", "SA705"])    # futures contracts
cne.futures_intraday("rb2705", every=15)            # a contract's minute line, night session included
cne.options_quote(["io2701C3900", "10012880"])      # option contracts
cne.option_chain("510300", "2701")                  # a whole chain, with implied volatility and Greeks
```

`quote()`, `market()`, `intraday()`, and `ticks()` return a `polars.DataFrame`, and `watch()` yields one per round; see [Columns](#columns), [the minute line](#intraday), and [trades](#ticks). The command-line equivalent is `cne quote` (`--intraday` and `--ticks` for the minute line and trades); AI agents use the MCP tools `get_quote`, `get_market_snapshot`, `get_sectors`, `get_limit_pool`, `get_movers`, `get_intraday`, and `get_ticks`, see [MCP](mcp.md#tools). Futures and options have their own calls, see [Futures](#futures) and [Options](#options).

!!! warning "Outside trading hours you get the last session's prices"

    On weekends, holidays, before the open, and after the close, the result holds the latest session's last prices, without an error. Read the `session_state` column, or `receipt.session.live` in the receipt forms, to tell whether prices can still move.

## Symbol spellings {#symbols}

All of these name Kweichow Moutai, `600519.SH`: `600519`, `600519.SH`, `600519.sh`, `SH600519`, `sh600519`, `600519.SS`, `贵州茅台`, `茅台`, `gzmt`.

- A bare six-digit code gets its suffix from the exchange numbering rules: `000001` is Ping An Bank, `000001.SZ`, and `920002` is `920002.BJ` on the Beijing Stock Exchange.
- An index needs its suffix, such as `000001.SH` (the SSE Composite), `000300.SH`, or `399006.SZ`. A bare `000001` is Ping An Bank.
- A name is looked up first as an exact short name in the lake's security master, then in Tencent's security search by full name, short name, or pinyin, and finally as a partial match in the lake.
- A name that fits several securities raises `UnknownSymbol` with the matches in `candidates`; `平安`, for example, lists Ping An Bank, Ping An Electric, and others. Pass the code with its suffix instead.
- Tencent's search has no names for Beijing securities; without a lake, quote them by code.

Stocks, B shares, funds (ETFs, LOFs, and others), indexes, and convertible bonds (exchangeable bonds included: Shanghai codes starting 110, 111, 113, 118, and 132, Shenzhen 120, 123, 127, and 128) are supported. A convertible bond's prices are per 100 yuan of face value and its volumes, book included, are in bonds (张), as in the lake's `convertible_bond_bars`; names such as `福新转债` are looked up in the TDX security list, fetched once a session the first time a bond is asked for by name (about 12 seconds).

## quote() {#quote}

```python
cne.quote(symbols, *, depth=False, source="auto", config=None) -> polars.DataFrame
```

| Parameter | Meaning |
|---|---|
| `symbols` | One symbol or a list, spelled as above; at most 800 per call |
| `depth` | When `True`, adds the five-level book: `bid1`–`bid5`, `ask1`–`ask5`, and `bid_vol1` … `ask_vol5` |
| `source` | `auto` picks sources in the default order, skipping any switched off in the config; or ask one only: `tencent`, `sina`, `tdx_protocol` |
| `config` | The lake's config or the path to its config file. By default it is found the way `load()` finds it, and no lake is used when there is none; `config=False` asks for no lake |

Rows come in the order asked, and a symbol given twice comes back once. A symbol no source answers is left out and named, with the reason, in the receipt's `missing`; when none is answered, `RealtimeUnavailable` is raised. Asking for the same symbol again within a second reuses the last answer without a request.

## market() {#market}

```python
cne.market(
    *, board=None, sort=None, descending=True, top=None,
    where=None, depth=False, source="auto", config=None,
) -> polars.DataFrame
```

| `board` | Covers |
|---|---|
| `all` (default) | Every A-share stock: Shanghai, Shenzhen, and Beijing |
| `sh`, `sz`, `bj` | One exchange's stocks |
| `main` | The Shanghai and Shenzhen main boards: codes starting `60` and `00` |
| `chinext` | ChiNext: codes starting `30` |
| `star` | The STAR Market: codes starting `68` |
| `etf` | ETFs |
| `cb` | Convertible and exchangeable bonds |

`where` is a Polars expression applied before sorting; `sort` names the column to rank by, with nulls last; `top` keeps the first rows.

```python
import polars as pl

cne.market(board="chinext", sort="amount", top=10)                  # ChiNext's 10 largest by turnover
cne.market(sort="pct_change", descending=False, top=10)             # the market's 10 biggest losers
cne.market(where=pl.col("turnover_rate") > 20, sort="turnover_rate")  # turnover rate above 20%
```

A board's snapshot is reused for 10 seconds, so another sort or filter in that time costs no request. Requests go out at a fixed pace to spare the vendors: the whole market's ~5,500 securities take about 4 seconds from Tencent, 2 from Sina and 3 from TDX (which has no Beijing). How many requests to a source overlap comes from `source_concurrency` in the config, with the same defaults when there is no lake.

The board's members come from the lake's security master when there is one. Without a lake, the listings come from TDX (Shanghai and Shenzhen) and the Beijing exchange's quotation board and are cached per session in `~/.cache/cnequity/realtime/`: the first call of each session takes about 20 seconds more, and weekends and holidays reuse the last session's listing. When the Beijing listing cannot be fetched, `all` leaves Beijing stocks out (with a warning in the log) and `bj` raises `RealtimeUnavailable`.

## sectors() {#sectors}

```python
cne.sectors(
    kind="industry", *, sort="pct_change", descending=True,
    top=None, where=None, config=None,
) -> polars.DataFrame
```

Sectors ranked right now, from Tencent, one row each. `sort`, `top`, and `where` work as in `market()`, and the whole ranking is likewise reused for 10 seconds.

| `kind` | Covers |
|---|---|
| `industry` (default) | The 31 Shenwan level-1 industries |
| `industry_l2` | The Shenwan level-2 industries, about 120 |
| `concept` | Concepts and styles, about 800; a style, such as yesterday's limit-up stocks, has `style` in the `kind` column |
| `region` | 31 regions |

```python
cne.sectors("concept", sort="est_main_net_inflow", top=10)          # largest estimated main-force inflow
cne.sectors("industry_l2", descending=False, top=10)                # the weakest level-2 industries
cne.sectors("concept", where=pl.col("kind") == "concept", top=20)   # without the styles
```

| Column | Type | Meaning |
|---|---|---|
| `code`, `name`, `kind` | str | The Shenwan index code for an industry (banks are `801780`), Tencent's own code otherwise |
| `last`, `change`, `pct_change` | float | Level, change in points, and percent change of Tencent's index for the sector |
| `speed` | float | Recent rate of rise, %; Tencent does not say over how many minutes |
| `volume`, `amount` | int / float | The members' volume (shares) and turnover (yuan) |
| `turnover_rate`, `volume_ratio` | float | Turnover rate (%) and volume ratio |
| `up_count`, `member_count` | int | Members up today, and all members |
| `float_mcap`, `total_mcap` | float | Float and total market cap, yuan |
| `est_main_net_inflow`, `_5d`, `_20d` | float | Main-force net inflow in yuan: today, over 5 sessions, over 20 |
| `pct_change_5d`, `_20d`, `_60d`, `_ytd`, `_52w` | float | Percent change over 5, 20, and 60 sessions, the year to date, and 52 weeks |
| `leader_symbol`, `leader_name`, `leader_last`, `leader_pct_change` | | The leading stock's code, name, last price, and percent change |
| `session_date`, `is_stale` | date / bool | The trading day of the ranking, and whether it is behind the current one. The ranking carries no time, so an index quote fetched beside it (banks) dates it; null when that quote is missing |
| `fetched_at`, `source`, `origin` | | As in [Columns](#columns) |

- **Main-force inflow is an estimate.** Tencent splits trades into main-force and retail by size; nothing of the kind is disclosed and vendors differ, hence the `est_` prefix.
- Tencent leaves out a few of the lake's Shenwan members. Checked against the lake after the 2026-12-25 close, turnover was within 2% for 30 of the 31 level-1 industries and 4% off for beauty care (美容护理); for banks, turnover, volume, risers, and members all agreed.
- Tencent is the only source: when it does not answer, `RealtimeUnavailable` is raised. `Client(sources=...)` does not affect it.
- For past industry returns, read the lake's `industry_index`; for concept boards, `sector_bars`.

## limit_pool() {#limit-pool}

```python
cne.limit_pool(state="up", *, board=None, top=None, config=None) -> polars.DataFrame
```

The stocks at their price limits right now. There is no source of its own: the pool is read off the whole board's quotes and order books, so it takes about as long as `market()`, and asking again within 10 seconds costs no request. With a lake, the day's first call spends another second or two reading the streaks.

| `state` | The stock |
|---|---|
| `up` (default) | Last price equals the upper limit |
| `broken` | Reached the upper limit today and is below it now (炸板) |
| `down` | Last price equals the lower limit |
| `all` | All of the above |

`board` is one of `all`, `sh`, `sz`, `bj`, `main`, `chinext`, and `star`. Rows come with the largest queue at the limit first.

| Column | Type | Meaning |
|---|---|---|
| `state` | str | `up`, `broken`, or `down` |
| `sealed` | bool | Whether the limit holds: no sellers at the upper limit, no buyers at the lower; null for `broken` |
| `seal_volume`, `seal_amount` | int / float | The orders queued at the limit while it holds, in shares and yuan |
| `limit_up_streak` | int | Limit-up sessions in a row, see below |
| the rest | | `symbol`, `name`, `name_flag`, `last`, `pct_change`, `limit_up`, `limit_down`, `open`, `high`, `low`, `volume`, `amount`, `turnover_rate`, `float_mcap`, `total_mcap`, `quote_time`, `session_date`, `is_stale`, `source`, and `origin`, as in [Columns](#columns) |

- **The streak comes from the lake**: the sessions in a row that closed at the upper limit, skipping suspended days. For `up` it includes today, for `broken` it stops at the previous session, and for `down` it is null. It is also null without a lake, or when the lake does not hold the previous session's bars yet.
- **The time a stock first reached its limit, and how often it broke, are not given**: one snapshot cannot show them.
- Tencent supplies the limits. When Sina or TDX answers instead, they come from the day's `limit_prices` in the lake. If nothing on the board has limits, `RealtimeUnavailable` is raised; single stocks without them are named in the receipt's `missing`.
- New listings in their days without limits do not appear.

After the 2026-12-25 close the pool held 29 limit-up, 22 broken, and 94 limit-down stocks; the limit-up and limit-down lists were identical to those worked out from the lake's daily bars.

On the command line, use `cne quote --sectors concept --top 10` and `cne quote --limit-pool up`; AI agents use `get_sectors` and `get_limit_pool`.

## movers() {#movers}

```python
cne.movers(
    window=300, *, board=None, sort="speed", descending=True,
    top=None, where=None, wait=False, config=None,
) -> polars.DataFrame
```

What is moving fastest: a board's stocks ranked by their change over the last `window` seconds. `board` takes the values `market()` does, and `sort`, `top`, and `where` work the same way; `descending=False` gives the fastest fallers.

```python
cne.movers(top=20)                                         # fastest risers of the last five minutes
cne.movers(board="star", descending=False, top=10)         # fastest fallers on STAR
cne.movers(60, wait=True, sort="amount_pace", top=20)      # the sharpest pickup in turnover, last minute
```

The change comes from one of two places, and the `basis` column says which:

- `vendor`: the figure Tencent sends with each quote, over about the last five minutes. `window=300` (the default) uses it, so one snapshot of the board is enough.
- `snapshots`: the board against a snapshot from `window` seconds ago. Any other window (30 to 900 seconds) works only this way and needs a snapshot that old. Each call keeps one; until one is old enough, `RealtimeUnavailable` says how many seconds are left, and `wait=True` waits for it. `window=300` also uses snapshots once one is old enough.

| Column | Type | Meaning |
|---|---|---|
| `speed` | float | Percent change over the window |
| `window_amount` | float | Turnover in the window, yuan; null for `vendor` |
| `amount_pace` | float | Turnover per second in the window over turnover per second earlier in the session: 3 is three times the earlier pace; null for `vendor` |
| `window_seconds` | float | Seconds between the two snapshots; null for `vendor` |
| `basis` | str | `vendor` or `snapshots` |
| the rest | | `symbol`, `name`, `last`, `pct_change`, `volume_ratio`, `amount`, `turnover_rate`, `float_mcap`, `quote_time`, `session_date`, `is_stale`, `source`, and `origin`, as in [Columns](#columns) |

- Snapshots stay in the process for about 22 minutes and are never written to disk. Each command is a new process, so `cne quote --movers 60` waits 60 seconds first; `--movers 300` does not wait.
- The window runs on the clock, so one that reaches across the lunch break covers less trading; `amount_pace` leaves the break out.
- After the close and on non-trading days only `window=300` works, and it gives the change over the session's last five minutes.
- Tencent does not say how many minutes its figure covers. For the 18 fastest movers after the 2026-12-25 close it was nearest to the change from the price five minutes earlier on the minute line, though not always equal to it.

On the command line, use `cne quote --movers 300 --top 20`, with `--asc` for the fastest fallers; AI agents use `get_movers`.

## watch() {#watch}

```python
cne.watch(
    symbols, *, interval=None, until=None, rounds=None,
    depth=False, source="auto", via="poll", on_change=None, config=None,
)
```

Asks for `symbols`, at most 200, every `interval` seconds (default 3, at least 3). The first round gives every row; later rounds give only the rows whose price, volume, book, or trading phase changed, and a round with no change gives nothing.

It ends at whichever comes first:

- `until` (a timezone-aware `datetime`);
- `rounds` rounds;
- the end of the day's trading, when the phase becomes one in which prices no longer move, such as `closed` or `non_trading_day`. The lunch break (`break`) does not count; watching resumes in the afternoon.

Called before the open or outside trading hours, it gives every row once and ends. Three rounds in a row with no source answering raise `RealtimeUnavailable`.

Without `on_change` it returns an iterator, one frame per round; with a function it calls that function each round and returns when the watch ends:

```python
cne.watch(["600519", "300750"], interval=5, on_change=lambda f: print(f.select("symbol", "last")))
```

### Pushed quotes {#stream}

With `via="stream"` Sina pushes each change as it happens, instead of being asked every few seconds:

```python
for frame in cne.watch(["600519", "300750"], via="stream"):
    print(frame.select("symbol", "last", "quote_time"))
```

- `interval` becomes the shortest time between two frames, 0.5 seconds by default and at least. Changes in between are merged into the newest row per symbol. `rounds` counts frames given.
- **The symbols are still asked for every 15 seconds, to check that no push was missed.** If the connection fails or drops, or the pushes have not caught up with the volume asked for after 5 seconds, the watch goes back to polling every `interval` seconds (at least 3) and returns to the pushes once they recover. With `cne.watch_with_receipt()`, `receipt.via` says whether a frame came by `stream` or `poll`, and `receipt.warnings` says why it is polling.
- For the columns Sina does not push, the name and price limits stay as first fetched, market caps and turnover rate are recomputed from the new price and volume, and `volume_ratio` and `speed` are null.
- `source` can only be `auto` or `sina`. Watches in one process share connections.
- For futures, use `cne.futures_watch(..., via="stream")`.
- It needs `curl_cffi` 0.17 or later; with an older one the watch keeps polling and `warnings` says to upgrade.

!!! warning "How fast A-shares are pushed during a session has not been measured"

    Connecting, content, and disconnects were tested on 2026-12-27, with the market closed: for codes that trade round the clock, only the ones that changed were pushed. How often A-shares are pushed during a session is not known yet, so polling stays the default.

On the command line, use `cne quote 600519 000001 --stream`.

## intraday() {#intraday}

```python
cne.intraday(symbol, *, every=1, source="auto", config=None) -> polars.DataFrame
```

One security's minute line for the session: one bar per minute, labelled by the minute it ends, as the lake's `minute_bars`. The 9:31 bar holds the opening call auction and the 15:00 bar the closing one, 240 bars in a full session; during the session it runs to the latest minute, and the last bar may still be forming. On a non-trading day it is the previous session's line. Only Tencent offers it, for stocks, funds, and indexes on Shanghai, Shenzhen, and Beijing.

With `every` of 5, 15, 30, or 60 the one-minute bars merge into larger ones, cut from the open of each half-session so that none spans the lunch break (30-minute bars end at 10:00, 10:30, … 11:30, 13:30, … 15:00). Each bar takes its last minute's time, price, and average price and the sum of the volumes and amounts, as the lake's `minute_bars_5m` and up do (the 48 five-minute bars of 600519.SH on 2026-12-18 match them bar for bar in close and volume). On the command line: `cne quote 600519 --intraday --every 5`.

| Column | Type | Meaning |
|---|---|---|
| `symbol` | str | Standard code |
| `minute` | datetime | The minute the bar ends (Beijing time) |
| `price` | float | The bar's last price |
| `avg_price` | float | The average price since the open; null for indexes and Beijing securities |
| `volume` | int | The bar's volume in shares (bonds for a convertible bond); an index keeps the number the vendors agree on |
| `amount` | float | The bar's turnover in yuan; null for Beijing securities |
| `session_date`, `fetched_at`, `source`, `origin` | | As in [Columns](#columns) |

The bars' volumes add up to the quote's `volume`. After-hours fixed-price trading (from 15:05) is left out, as from the quote.

## ticks() {#ticks}

```python
cne.ticks(symbol, *, last=None, source="auto", config=None) -> polars.DataFrame
```

One security's trades for the session, oldest first; with `last`, only the latest `last`. Each row is the exchange's roughly 3-second summary of trades, not an individual order. Shanghai and Shenzhen stocks, B shares, and funds are covered; indexes and Beijing securities have no trade list.

| Column | Type | Meaning |
|---|---|---|
| `symbol` | str | Standard code |
| `time` | datetime | Trade time; to the second from Tencent, to the minute from TDX |
| `price` | float | Trade price |
| `volume` | int | Volume in shares (converted from lots) |
| `amount` | float | Turnover in yuan; null from TDX, which gives none |
| `side` | str | `buy` buyer-initiated, `sell` seller-initiated, `neutral` when it cannot be told (a call auction, for example) |
| `session_date`, `fetched_at`, `source`, `origin` | | As in [Columns](#columns) |

Tencent hands out 70 trades a page, and an active stock has fifty or sixty pages a day: a whole day takes several to a dozen-odd seconds, while `last=50` fetches the last two or three pages in about a second. When Tencent cannot answer, TDX fills in with 1,800 trades a request, but stamped only to the minute and without turnover; the receipt's `precision` says so. After-hours fixed-price trading is left out.

## bars() {#bars}

```python
cne.bars(
    symbols, *, start=None, end=None, adjust=None,
    include_now=False, freq="1d", config=None,
) -> polars.DataFrame
```

With a lake, the lake's daily bars: `daily_bars` for stocks and funds, `index_bars` for indexes, with parameters as in [`load()`](python-api.md#load) and symbols spelled as above. With `include_now=True`, the current session the lake does not hold yet (during it, or after the close before the daily update) gets one more row from the live quote: open, high, low, the latest price as the close, the exchange's previous close, and volume and amount so far. A new `origin` column tells the lake's rows (`lake`) from the added one (`realtime`); during the session that row is still moving, and it is never written to the lake.

With no lake, `cne.bars()` / `cne.load_bars()` fetches unadjusted daily bars from TDX, then Sina for a name TDX does not serve, and caches the window under `~/.cache/cnequity/bars` for the day. `origin` is `live`. At most 50 symbols; without `start`, the last 60 days. `adjust=` raises: adjustment factors are derived in the lake. Delisted history, the historical universe and point-in-time fundamentals still need a lake. `config=False` skips the lake on purpose.

When adjusting, the lake has no factor for the session yet, so it is derived from the exchange's previous close: the session's backward factor = the previous factor × the lake's previous close ÷ the exchange's previous close. Checked on 600519.SH's ex-dividend date, 2026-12-18: the derived factor equals the one the lake later wrote (8.882513 × 1512.0 ÷ 1486.4 = 9.035495).

- No corporate action that day (previous close = the lake's previous close): the factor carries over, and `adj_is_exact` is the previous row's.
- An ex-date: the derived factor is used with `adj_is_exact=False`, until the daily update writes the session's own factor.
- Forward adjustment (`qfq`) anchors on the last bar, now the added row, so the history before an ex-date is rescaled by one ratio, as the lake will do once it holds the session.
- A fund's backward factor counts splits only, and a fallen previous close cannot tell a split from a distribution: the factor carries over with `adj_is_exact=False`; `total_return` takes the derived factor.
- A lake that misses the previous session (the daily update is behind) carries the factor over with `adj_is_exact=False`.

Indexes are not adjusted, and their `adj_*` columns are null. An index's volume is converted to the lake's `index_bars` unit (the quote's number ÷ 100); for some indexes (399006.SZ, for example) the lake's bar and the quote count differently, so the session's volume and amount will differ from what the daily update writes.

`freq="1m"` or `"5m"` reads minute bars from `minute_bars` or `minute_bars_5m` instead, sorted by `bar_time`. With `include_now=True`, a session the lake does not hold yet comes from TDX's minute bars, the same source the daily update writes these datasets from, so they carry the OHLC the lake will store; the latest bar keeps moving until its minute ends. Adjustment uses the factor the session's daily row would get (see above), and `qfq` re-anchors the lake's minutes in the same way. Checked against 2026-12-18, with that session hidden from the lake: 600519.SH (an ex-dividend day) and 510300.SH, 480 one-minute bars, matched the lake's close, volume, and `hfq` prices exactly. Minute bars cover Shanghai and Shenzhen stocks and funds, and Beijing stocks (TDX market 2). Index minute bars are unavailable.

## Futures {#futures}

```python
cne.futures_quote(symbols, *, depth=False, config=None) -> polars.DataFrame
cne.futures_market(*, board=None, sort=None, descending=True, top=None, where=None, depth=False, config=None)
cne.futures_watch(symbols, *, interval=None, until=None, rounds=None, depth=False, via="poll", on_change=None, config=None)
cne.futures_intraday(symbol, *, every=1, config=None) -> polars.DataFrame
```

Quotes for the futures of all six exchanges (SHFE, INE, DCE, CZCE, CFFEX, GFEX), from Sina, with `*_with_receipt` forms as for stocks. Symbols are spelled as in the lake's `futures_bars` (`RB2705.SHF`, `SA2705.CZC`, `IF2701.CFE`). `rb2705`, `RB2705.SHFE`, CZCE's own three digits `SA705`, and `螺纹钢2705` all resolve; the exchange is found from the product. A board is `all`, an exchange (`shf`, `ine`, `dce`, `czc`, `cfe`, `gfe`; `shfe` and the like also work), or a product (`rb`). The day's contract list is found by asking Sina for every month of every product, and is kept for the day: about five requests on the first board call. Contracts that have never traded are not on it, because Sina does not quote them (54 on 2026-12-18).

The columns are the stock quote's, plus `open_interest`, `settle` (null until the exchange settles), `pre_settle`, `product`, and `exchange`. Differences from stocks:

- `prev_close` is the **previous settlement**, which is what the exchanges measure a change against, so `change` and `pct_change` match their screens.
- `volume` and `open_interest` are lots counted one side, as in `futures_bars`. On 2026-12-18 the volumes of AP2705, IF2701, LC2701, LH2701, and T2703 matched the lake exactly.
- `amount` is exact for CFFEX. Sina gives no turnover for the commodity exchanges, so there it is VWAP × volume × multiplier, which the receipt's `precision` notes (AP2705: 1.9495e10 against the lake's 1.9497e10). `avg_price` is the VWAP. Only CFFEX sends `limit_up` and `limit_down`.
- Each row's `session_state` is its own product's. Day sessions are 9:00–10:15, 10:30–11:30, and 13:30–15:00 for commodities, 9:30–11:30 and 13:00–15:00 for CFFEX index futures, and until 15:15 for treasury futures. Night sessions start at 21:00 and end at 23:00, 1:00, or 2:30 depending on the product (as measured from Sina's timestamps on 2026-12-18 and 19); some products have none. A night session counts toward the next trading day, so `session_date` for Friday night's quotes is Monday. Between Friday's night session and Monday's open, a product with a night session is in `break`; one without is in `non_trading_day`. No night session is held on the eve of a holiday.
- `is_stale` marks a row that is behind its product's session, or one whose product is trading but which has gone quiet for longer than `stale_after`.

`receipt.session` is the most active session of any product, so on Friday night it says `continuous` even though CFFEX is closed. Use each row's `session_state` instead. Futures have no trades here.

On the command line, `cne quote rb2705 IF2701` switches to futures by itself when every symbol is a contract; `--board shf` (or any exchange) and `--futures` do too. Agents use `get_futures_quote`.

### Futures terms and opening costs {#futures-cost}

```python
import cnequity as cne

cne.futures_params("AP701")                  # opening and closing sizes, fees, margins
cne.futures_params(board="czc")              # an exchange or a product code
cne.futures_cost(capital=5000, affordable_only=True)
cne.futures_cost("rb2705", price=3000, side="short",
                 margin_rate=0.12, fee_rate=0.0001, fee_per_lot=1)
```

```bash
cne quote AP701 --params
cne quote --board all --cost --capital 5000 --affordable-only --top 20
```

Open “Futures opening costs” on the Quotes page and submit to fetch. The MCP tool `get_futures_quote` and HTTP endpoint `/api/realtime/futures` take `mode=params` or `mode=cost` with `symbols` or `board`. Python also provides `*_with_receipt` and async forms. The first [Shinny directory](https://openmd.shinnytech.com/t/md/symbols/latest_slim.json) download can take minutes. The client caches the extracted limit order sizes locally. Ordinary quotes do not trigger this download.

Each estimate covers one minimum-size opening limit order for a general position. The contract value is price × multiplier × `min_open_lots`. The default price is the latest trade in the same session. Pass `price` for one contract to use your own price. Set `side` to `long` (default) or `short`.

- `min_margin` is value times the margin rate for the chosen side. Override with `margin_rate`.
- `min_open_fee` is value times the opening rate plus the per-lot charge times the number of lots. Passing either `fee_rate` or `fee_per_lot` replaces the entire fee schedule for this estimate, with the other component defaulting to zero. Rates are fractions, so one basis point is `0.0001`.
- `min_capital` adds those amounts in CNY. With `capital`, `within_budget` indicates whether each individual estimate fits. Set `affordable_only=True` to filter. Estimates exclude slippage, closing costs and reserves. Your broker determines permissions, fees and actual frozen funds.

Order sizes come from contract-specific opening and closing limit order fields. SHFE and INE use trading margins when available. CFFEX uses the nearest earlier published schedule. Other fees and margins use [9qihuo](https://www.9qihuo.com/qihuoshouxufei) with row timestamps. Check `order_source`, `fee_source`, `margin_source` and their `*_updated_at` timestamps. The snapshot window runs from 18:00 on the preceding trading day up to 18:00 on the requested day, Shanghai time. Check `params_status` and `cost_status` for stale data, missing sizes and missing prices. Unavailable amounts and budget decisions stay null.

#### Saving and replaying terms {#futures-param-history}

Set both `enabled = true` and `params = true` in `[futures]` for daily [futures_trading_params](../datasets/schema.md#futures_trading_params) collection. Add that step to custom schedules. Replay dated files with `cne backfill futures_trading_params --start 2026-12-21 --end 2026-12-25`. SHFE (including INE) publishes trading and settlement files. CZCE publishes settlements. CFFEX uses the last settlement table dated on or before the requested day and retains the original date.

DCE and GFEX settlement margins come from the exchange column of [Guosheng Futures reports](https://www.guoshengqh.com/jiaoyitishi.html), recorded as `guosheng_futures`. Only standard monthly contracts are included. Broker markups are excluded. Missing reports, conflicting dates and unrecognized layouts leave gaps. Public replay supplies no historical commissions or minimum order sizes for these two exchanges. Current observations never fill historical gaps.

To import licensed [RQData trading parameters](https://www.ricequant.com/doc/rqdata/python/futures-mod), export the monthly contracts returned by `futures.get_trading_parameters` with explicit start and end dates to Parquet, keeping the `order_book_id` and `trading_date` index columns. Set `rqdata_params = "futures-parameters.parquet"` under `[futures]` relative to the config file. Run `cne backfill futures_trading_params --source rqdata --start 2023-12-01 --end 2023-12-05`. This reads only the local file. Use `--exchange` to narrow the selection. Reimport replaces only matching contract and date keys in the `reference` phase.

`min_order_quantity` is the minimum to open. Daily opening caps do not set per-order limits. Fees retain their per-lot or turnover basis. The export includes post-close fees and lacks row publication times. Historical estimates use it only from the next calendar day to fill gaps in order sizes, fees or margins after exchange trading terms and fresh snapshots.

Use `cnequity.query.load("futures_trading_params", start=..., end=...)` for all phases. `futures_params("AP701", trade_date="2026-12-29")` reads local trading terms only, excluding same-day settlements. Pass `revision` to pin the data and a timezone-aware `as_of` to limit the result to records captured and published by then. Historical `futures_cost` requires one contract and an explicit price.

### The futures minute line {#futures-intraday}

`cne.futures_intraday("rb2705")` gives one contract's minute line for the current trading day. The columns and parameters are those of the [stock minute line](#intraday), plus `open_interest`, `product`, and `exchange`. The differences:

- The night session comes first, dated by the night itself; `session_date` is the trading day it belongs to. From the end of Friday's night session until Monday's open, the line is the night part of Monday's trading day.
- Each bar is labelled by the minute it ends. A minute without a trade has no row, so a quiet contract has fewer rows.
- `every` cuts from the start of each stretch of trading, and no bar spans a break: rebar's 30-minute bars include one ending at 10:15 that holds only 15 minutes.
- `amount` is null, because Sina gives no turnover by the minute. `avg_price` is the trading day's average price up to that minute.

On the command line: `cne quote rb2705 --intraday --every 15`. Agents use `get_intraday`.

## Options {#options}

```python
cne.options_quote(symbols, *, depth=False, config=None) -> polars.DataFrame
cne.option_chain(underlying, expiry=None, *, config=None) -> polars.DataFrame
```

Quotes for commodity options (SHFE, INE, DCE, CZCE, GFEX), CFFEX index options, and the ETF options of Shanghai and Shenzhen, from Sina. Both have `*_with_receipt` forms, and neither needs a lake. Symbols are spelled as in the lake's `option_bars` (`IO2701C3900.CFE`, `CU2702P98000.SHF`, `10012880.SH`); `io2701c3900`, `m2705-C-3000`, and `SR705C5400` also resolve.

### options_quote() {#options-quote}

Quotes the contracts you name. The columns are the futures quote's, plus `underlying_symbol`, `option_type` (`C` for a call, `P` for a put), `strike`, `expiry_date`, and `multiplier`.

- `prev_close` is the **previous settlement**, and changes are measured from it. Prices are per unit of the underlying, and one lot is `multiplier` units; `volume` and `open_interest` are in lots and `amount` in yuan.
- A row keeps the figures of the day the contract last traded. A quiet strike can be days or months behind: `session_date` is that day, and `is_stale` is true.
- A contract that has never traded has no quote and is listed in the receipt's `missing`.

### option_chain() {#option-chain}

Every strike of one expiry on an underlying, by expiry and strike, calls first:

```python
cne.option_chain("cu2702")            # commodity options: the futures contract
cne.option_chain("io2701")            # index options: IO, HO, or MO and the month, or the index code
cne.option_chain("000300", "2701")    # the same
cne.option_chain("510300")            # ETF options: the nearest expiry when none is given
cne.option_chain("510300", "all")     # every expiry
```

Besides the quote, it has these columns:

| Column | Meaning |
|---|---|
| `underlying_last` | The underlying's last price |
| `forward`, `forward_source` | The forward the options are priced on: the underlying future's last price for commodity options (`future_last`), or put-call parity for index and ETF options (`parity`) |
| `mark`, `mark_basis` | The option price used: the middle of the best bid and ask when they are close (`mid`), otherwise the last trade (`last`); null when the current trading day has no usable price |
| `iv` | Implied volatility as a fraction (0.15 is 15%) |
| `delta`, `gamma`, `vega`, `theta` | Greeks; `vega` is per 1.00 of volatility and `theta` per year |
| `greeks_status` | `ok`, or why there are none, such as `no_price`, `below_intrinsic`, `no_underlying`, or `no_expiry` |
| `time_to_expiry`, `rate`, `rate_source`, `model` | Years left, the interest rate and where it came from, and the pricing model |

CNEquity works out the implied volatility and Greeks itself, with the method and units of the lake's `option_greeks` but from current prices instead of settlements, so intraday values differ from those stored after the close. The rate is the lake's three-month Shibor, or 2% without a lake. Expiries follow the exchanges' rules; for a series the rules do not cover, the date comes from the lake's `option_contracts`, and without a lake it is null and the status is `no_expiry`.

Sina supplies the list of strikes, and for a few products it lacks the newest ones. Strikes on the list that have no quote are left out of the table, and the receipt's `warnings` say how many. `cne.watch()` does not cover options yet.

On the command line: `cne quote --chain 510300 --expiry 2701`, with `--sort volume --top 20` to rank, or `cne quote io2701C3900 10012880` for contracts by name. Agents use `get_options`.

## Columns {#columns}

| Column | Type | Meaning |
|---|---|---|
| `symbol` | str | Standard code, such as `600519.SH` |
| `name` | str | Short name, with prefixes like XD removed |
| `last` | float | Last price in yuan; null before the first trade |
| `prev_close` | float | Previous close |
| `open`, `high`, `low` | float | Today's open, high, and low |
| `change`, `pct_change` | float | Change in yuan and percent change (2.5 means 2.5%) |
| `avg_price` | float | Average price |
| `volume` | int | Volume in shares (bonds for a convertible bond); an index keeps the number the vendors agree on |
| `amount` | float | Turnover in yuan |
| `bid1` … `ask_vol5` | float / int | Five-level book, only with `depth=True`; volumes in shares |
| `limit_up`, `limit_down` | float | Upper and lower price limits |
| `turnover_rate` | float | Turnover rate, %; null for a convertible bond |
| `volume_ratio` | float | Volume ratio |
| `float_mcap`, `total_mcap` | float | Float and total market cap, yuan |
| `speed` | float | Percent change over about the last five minutes; from Tencent only, and not a futures column |
| `session_date` | date | The trading day the quote belongs to |
| `quote_time` | datetime | The time the source stamped the quote with (Beijing time); null for TDX, which stamps none |
| `fetched_at` | datetime | When the quote was fetched |
| `session_state` | str | The trading phase when asked; see [Trading phases](#session) |
| `status` | str | `delisted` when the source says so, otherwise null |
| `is_stale` | bool | The quote is not from the current session, or, during continuous trading, is stamped more than 60 seconds ago |
| `source` | str | The source that gave the row: `tencent`, `sina`, `tdx_protocol` |
| `origin` | str | Always `realtime` |
| `lake_name` | str | The short name in the lake; null when there is no lake or the lake does not hold the symbol. A sample lake's mock names appear only in this column |
| `name_flag` | str | The name's prefix: `XD` ex-dividend day, `XR` ex-rights day, `DR` both, `N` first trading day, `C` a new listing's early days without price limits; null when there is none |

Prices are unadjusted. A column a source does not provide is null; Sina, for example, gives no price limits or market caps.

### Columns filled from the lake {#enrichment}

With a lake, values the source left out are filled from it (nulls only; a source's values are never overwritten):

- `name`: the short name in the security master. A sample lake leaves the vendor name in place and puts the lake name in `lake_name`;
- `limit_up`, `limit_down`: the day's `limit_prices`;
- `float_mcap`, `total_mcap`, `turnover_rate`: the last price times the latest share counts in `share_structure` on or before the day.

A lake that cannot be read only means nothing is filled; it raises no error.

## Sources {#sources}

Sources are asked in the order Tencent → Sina → TDX. Symbols one source does not answer go to the next; a source that fails 3 times in a row rests for 30 seconds and is skipped meanwhile.

| Source | `source` name | Covers | Notes |
|---|---|---|---|
| Tencent | `tencent` | Shanghai, Shenzhen, Beijing | The fullest: price limits, turnover rate, volume ratio, and market caps. Volume and book volumes come in lots and are converted to shares; market caps are exact to a million yuan |
| Sina | `sina` | Shanghai, Shenzhen, Beijing | Volume exact to the share and turnover to the fen, with a quote time; no price limits, turnover rate, volume ratio, or market caps |
| TDX | `tdx_protocol` | Shanghai, Shenzhen | Volume comes in lots and is converted to shares, turnover is a single-precision float; no quote time, and no book for indexes |

Only Tencent offers minute lines; trades are asked of Tencent first, then TDX. Sina offers quotes only.

`Client(sources=("sina", "tdx_protocol"))` changes the order or leaves a source out.

## Receipts {#receipt}

`quote_with_receipt()`, `market_with_receipt()`, `sectors_with_receipt()`, `limit_pool_with_receipt()`, `movers_with_receipt()`, `watch_with_receipt()`, `intraday_with_receipt()`, and `ticks_with_receipt()` take the same parameters as their plain forms and return a `RealtimeResult`: `frame` is the same table, and `receipt` records how it was fetched.

```python
result = cne.quote_with_receipt(["600519", "000300.SH", "999999"])
quotes, receipt = result.frame, result.receipt
receipt.session.state, receipt.session.live   # ('closed', False)
receipt.missing                              # {'999999.SZ': 'tencent: does not cover it'}
```

| Field | Meaning |
|---|---|
| `kind` | `quote`, `sectors`, `limit_pool`, `movers`, `intraday`, `ticks`, or `option_chain` |
| `session` | A `Session`: `date` is the trading day the quotes belong to, `state` the trading phase, and `live` whether prices can still move |
| `asked_at` | When the request was made |
| `attempts` | For each source, how many symbols it was asked for and answered, why requests failed, or why it was skipped |
| `missing` | Symbols with no quote, and why |
| `precision` | The returned columns that are not exact, and how exact they are, per source, such as `{"amount": {"tdx_protocol": "float32"}, "volume": {"tencent": "lot"}}`. `lot` means exact to the lot, `1e6` exact to a million yuan, `minute` a time to the minute only. Only columns the source actually filled are listed |
| `age` | Seconds since the oldest row in the answer was fetched; 0 when all are new |
| `warnings` | Other notes |
| `via` | `poll` for rows asked for, `stream` for rows pushed |

## Trading phases {#session}

Judged by Beijing time and the trading calendar:

| `state` | When | Prices move |
|---|---|---|
| `pre_open` | Before 9:15 on a trading day; quotes are the previous session's | No |
| `opening_auction` | 9:15–9:25, the opening call auction | Yes |
| `break` | 9:25–9:30 and 11:30–13:00 | No |
| `continuous` | 9:30–11:30 and 13:00–14:57, continuous trading | Yes |
| `closing_auction` | 14:57–15:00, the closing call auction | Yes |
| `closed` | After 15:00 | No |
| `non_trading_day` | Weekends and holidays; quotes are the previous session's | No |

## Client {#client}

The module functions share one `Client` per lake, opened on first use and closed at exit. It keeps the vendor connections, so a loop of calls is cheap. Open one yourself to change the source order or the caps, or to close the connections when you are done:

```python
from cnequity.realtime import Client, Limits

with Client(config=False, sources=("tencent", "sina"), limits=Limits(max_symbols=200)) as client:
    quotes = client.quote(["600519", "000001"])
    board = client.market(board="sz", sort="amount", top=50)
```

`Client`'s `quote`, `market`, `sectors`, `limit_pool`, `movers`, `watch`, `intraday`, `ticks`, `bars`, the `futures_*` calls, `options_quote`, `option_chain`, and their `_with_receipt` forms take the module functions' parameters, without `config` or `output`.

| `Limits` field | Default | Meaning |
|---|---|---|
| `max_symbols` | 800 | Symbols per `quote()` call |
| `watch_symbols` | 200 | Symbols a `watch()` may follow |
| `watch_interval` | 3.0 | The shortest `watch()` interval, seconds |
| `stream_interval` | 0.5 | The shortest time between two pushed frames, seconds |
| `stream_check` | 15.0 | Seconds between the quotes asked for to check the pushes |
| `stream_lag` | 5.0 | Seconds the pushes may trail an asked quote before the watch polls |
| `market_every` | 10.0 | Seconds a board snapshot is reused |
| `quote_ttl` | 1.0 | Seconds a symbol's quote is reused |
| `series_ttl` | 3.0 | Seconds a minute line or trade list is reused |
| `stale_after` | 60.0 | Seconds behind after which a quote in continuous trading is stale (`is_stale`) |
| `breaker_failures`, `breaker_cooldown` | 3, 30.0 | Failures in a row that rest a source, and for how many seconds |

## pandas output {#pandas}

Frames are `polars.DataFrame` by default. Pass `output="pandas"` to any module function (`cne.quote(..., output="pandas")`), or open `Client(output="pandas")`, to get a `pandas.DataFrame` instead; timestamps keep their `Asia/Shanghai` time zone. Each output has its own shared client per lake. The `_with_receipt` forms keep a polars frame, so convert it with `result.frame.to_pandas()`.

## asyncio {#asyncio}

```python
import asyncio
import cnequity as cne

async def main():
    quotes, futures = await asyncio.gather(
        cne.aquote(["600519", "000001"]),
        cne.afutures_quote(["rb2705", "IF2701"]),
    )
    async for frame in cne.awatch(["600519"], interval=3):
        print(frame)

asyncio.run(main())
```

`aquote`, `amarket`, `asectors`, `alimit_pool`, `amovers`, `aintraday`, `aticks`, `abars`, `afutures_quote`, `afutures_market`, `afutures_intraday`, `aoptions_quote`, and `aoption_chain` are awaitable versions of the module functions, with the same parameters. `awatch` and `afutures_watch` return async iterators. `AsyncClient` has the same methods as `Client` (`async with AsyncClient() as client: await client.quote(...)`). Each call runs the synchronous client in a worker thread (`asyncio.to_thread`). Concurrent calls overlap their waits but share the same connections and pacing, so they do not add load on the vendors. A watch occupies one thread while it runs; when cancelled, it stops once the current round ends.

## Recording into the lake {#record}

Realtime queries write nothing. To keep the session's snapshots, turn on `[quote_snapshots]` in the config:

```toml
[quote_snapshots]
enabled = true
scope = "watchlist"          # or "all": every A-share
symbols = ["600519", "茅台", "000300.SH"]
interval = 10                # seconds; a watchlist at least 3, the whole market 60 by default and at least 30
```

Once `cne schedule` has installed the timer, it starts `cne realtime record` between 09:14 and 15:00 on trading days (only one runs at a time), and the recorder exits at 15:01, once the closing auction's price is in. While it runs, it writes only rows that changed since the previous poll, under `spool/quote_snapshots/` in the data root. The next daily update's `quote_snapshots` step publishes each finished session to the `quote_snapshots` dataset, keyed `(symbol, trade_date, quote_time)`, with five levels of depth. You can also run `cne realtime record` by hand; `--once` polls once, to check the scope and the sources.

A missed stretch cannot be recovered, because no vendor replays its quote page. Only the latest session is owed. A session with nothing recorded is marked `lost` with its reason. A partly recorded session is published as usual, and the stretches it is missing (longer than three intervals and than a minute: the recorder was down, the machine slept, no source answered) are marked `lost` too; `cne check` lists their times, such as `10:02-10:31 (not polled)`. Neither is reported as owed, and `cne sync` does not chase them. The columns are in [Fields and units](../datasets/schema.md#quote_snapshots).

## cne serve {#serve}

`cne serve`'s Quotes page (`#/realtime`) keeps a watchlist on the left, refreshed every 3 seconds until the close (the list is kept in the browser). Add a code, name or pinyin; remove with ×. Click a watchlist or ranking row to see the quote, minute chart, five-level book and latest 30 trades on the right. The ranking below can be folded; it switches board and sort with buttons, and Watch adds a name to the list. The endpoints behind the page return what the MCP tools return, and can be called directly:

| Endpoint | Returns |
|---|---|
| `GET /api/realtime/quote?symbols=600519,茅台&depth=false` | Quotes, up to 80 symbols |
| `GET /api/realtime/market?board=star&sort=pct_change&descending=true&top=20` | A board ranking, `top` up to 200 |
| `GET /api/realtime/sectors?kind=concept&sort=pct_change&descending=true&top=20` | An industry, concept, or region ranking, `top` up to 200 |
| `GET /api/realtime/limit-pool?state=up&board=all&top=20` | Limit-up, broken, or limit-down stocks; `counts` has the totals |
| `GET /api/realtime/movers?window=300&board=all&sort=speed&descending=true&top=20` | The fastest movers; a `window` other than 300 works only once the server has seen that board long enough ago |
| `GET /api/realtime/intraday/{symbol}?every=1` | The minute line, `every` 1, 5, 15, 30 or 60 minutes; a futures contract works too |
| `GET /api/realtime/ticks/{symbol}?last=100` | The latest trades, up to 2,000 |
| `GET /api/realtime/futures?symbols=RB2705,IF2701` or `?board=shf&sort=volume&top=20` | Futures quotes: up to 80 contracts, or a board ranking |
| `GET /api/realtime/options?underlying=510300&expiry=2701` or `?symbols=IO2701C3900` | An option chain (with `sort` and `top`), or quotes for up to 80 contracts |
| `GET /api/stream/realtime?symbols=…&interval=3` | Server-sent events. The first frame has every row, later frames only rows that changed. The stream continues through the lunch break and sends an `end` event after the close. The interval is at least 3 seconds |

A bad argument returns 400. No source answering returns 503, and `detail` says for each source whether it failed or is switched off in the config. With `--token` set, a token is required here too.

## Errors {#errors}

| Exception | When |
|---|---|
| `UnknownSymbol` (`LookupError`) | A code or name is not recognized, or a name is ambiguous; `query` is the spelling given and `candidates` the matches |
| `RealtimeLimitError` (`ValueError`) | Over a cap: too many symbols, a `watch` interval too short, or `top` or `last` below 1 |
| `RealtimeUnavailable` (`RuntimeError`) | No source answered, a board's members could not be fetched, or `movers()` has no snapshot old enough yet; `attempts` records what each source did |

All three can be imported from `cnequity.realtime`. A `sort` column that does not exist raises `ValueError`.

## Next steps {#next}

| To do this | Read |
|---|---|
| See quotes in the terminal | `cne quote` in [Commands and side effects](../operations/cli-surface.md) |
| Let an AI agent ask for realtime quotes | [MCP](mcp.md#tools) |
| Query historical prices and adjustment, or earlier minute bars | [Python API](python-api.md#load); with today included, [`bars()`](#bars) |
