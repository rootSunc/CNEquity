"""Tool descriptors: what the agent reads when deciding which tool to call.

The descriptions are load-bearing. A tool list is the only documentation an
agent gets, and it is read *before* any data, so anything not said here is
something it will assume. Two things are therefore stated in the descriptions
rather than left to `describe_lake`: that bar prices are unadjusted unless
asked, and that `as_of` is what keeps fundamentals free of look-ahead. Both
produce confident wrong answers when missed, and an agent that skips the
describe step would otherwise never see them.

Schemas are hand-written JSON Schema rather than generated from the signatures.
The generated version would be accurate about types and silent about meaning,
and meaning is the whole reason an agent picks the right argument.
"""

from __future__ import annotations

from cnequity.mcp_server import realtime, tools

_LIMIT = {
    "type": "integer",
    "description": f"Max rows to return (default {tools.DEFAULT_LIMIT}, cap {tools.MAX_LIMIT}). "
    "Responses always report the true total and set `truncated`.",
}
_OFFSET = {"type": "integer", "description": "Rows to skip, for paging with `limit`."}
_SYMBOLS = {
    "type": "array",
    "items": {"type": "string"},
    "description": "Symbols as '<code>.<EX>', e.g. ['600519.SH', '000001.SZ']. "
    "Omit for every symbol in range. Use resolve_symbol to turn a company name into a code.",
}
_START = {"type": "string", "description": "Inclusive start date, YYYY-MM-DD."}
_END = {"type": "string", "description": "Inclusive end date, YYYY-MM-DD."}
_PROVENANCE = {
    "type": "boolean",
    "description": "Include per-row source/data_version/fetched_at. Off by default — "
    "the response lists the distinct sources instead, at a fraction of the size.",
}


TOOLS: list[dict] = [
    {
        "name": "describe_lake",
        "description": (
            "START HERE. Returns what this lake actually holds — every dataset with "
            "its coverage window, history mode and freshness — plus the query "
            "contract that makes an answer correct (adjustment, point-in-time, "
            "which series have no real history). Cheap, reads no data. Call it "
            "before answering anything factual about A-share data, and use its "
            "coverage_start/coverage_end to tell 'this lake has no such data' apart "
            "from 'this did not happen'. It also reports `live_mode` — when that is "
            "on, some answers come from the vendor rather than the lake and say so. "
            "Then pick a tool: resolve_symbol for names, query_bars for prices, "
            "query_fundamentals for financials, query_dataset for everything else, "
            "run_sql for aggregation, and get_quote / get_market_snapshot / "
            "get_intraday / get_ticks / get_futures_quote / get_options / get_sectors / get_limit_pool "
            "/ get_movers for what is trading right now (no "
            "lake holds that)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "include_empty": {
                    "type": "boolean",
                    "description": "Also list registered datasets with no data yet. Use it to tell "
                    "an empty dataset from an unknown name.",
                }
            },
        },
        "handler": tools.describe_lake,
    },
    {
        "name": "resolve_symbol",
        "description": (
            "Look up a symbol by company name or partial code — '茅台', 'maotai', "
            "'600519' all resolve to 600519.SH. Do this before any query when the "
            "user named a company rather than a code: a guessed suffix returns an "
            "empty result rather than an error. Delisted names are included and "
            "flagged with delist_date. Returns the canonical symbol, name and "
            "delist_date; several rows mean the fragment is ambiguous, so pick by "
            "name before querying."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Company-name fragment, or a code prefix with or without "
                    "the exchange suffix (.SH/.SZ/.BJ). The match returns the canonical "
                    "suffixed symbol to use in later calls.",
                },
                "limit": _LIMIT,
            },
            "required": ["query"],
        },
        "handler": tools.resolve_symbol,
    },
    {
        "name": "query_bars",
        "description": (
            "Daily or intraday price bars. PRICES ARE STORED UNADJUSTED: pass "
            "adjust='hfq' for any comparison across time (returns, charts, "
            "drawdowns) or a split reads as a crash. Use adjust='qfq' when the "
            "levels must match what a quote screen shows today. Pass "
            "universe='all_a' for cross-sectional work to drop names that were "
            "not tradable that day. datasets: daily_bars, index_bars, "
            "minute_bars (1m), minute_bars_5m (5m), and minute_bars_15m / _30m / "
            "_60m when the user has derived them (each bar's `resampled_from` says "
            "whether 1m or 5m built it). Every response carries "
            "`origin`: 'lake' is stored and validated; 'live' was fetched just now "
            "and cannot be adjusted or universe-filtered — read its warning before "
            "using the numbers for anything but a current quote. Not for financial "
            "statements (query_fundamentals), other datasets such as fund flow "
            "(query_dataset), or ranking and aggregating across many symbols "
            "(run_sql)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "dataset": {
                    "type": "string",
                    "enum": list(tools.BAR_DATASETS),
                    "description": "Default daily_bars.",
                },
                "symbols": _SYMBOLS,
                "start": _START,
                "end": _END,
                "adjust": {
                    "type": "string",
                    "enum": ["qfq", "hfq", "total_return"],
                    "description": "hfq = back-adjusted, the correct choice for return series. "
                    "qfq = forward-adjusted to today's price level. total_return "
                    "(daily_bars only) = hfq with fund cash distributions reinvested; "
                    "stocks read as hfq, whose factor already reinvests dividends. Omit "
                    "only when you specifically want raw traded prices for a single day.",
                },
                "universe": {
                    "type": "string",
                    "enum": ["all_a", "all_a_sh_sz"],
                    "description": "Drop rows for names unlisted/delisted that day, and "
                    "ST/suspended ones where trading_status covers it. `all_a` includes "
                    "SH/SZ/BJ; `all_a_sh_sz` is an explicit SH/SZ-only research subset "
                    "that excludes BJ. The lake path also requires versioned historical "
                    "ST evidence; incomplete research fails instead of treating unknown "
                    "names as normal. daily_bars only.",
                },
                "limit": _LIMIT,
                "offset": _OFFSET,
                "include_provenance": _PROVENANCE,
                "include_now": {
                    "type": "boolean",
                    "description": "daily_bars/index_bars/minute_bars/minute_bars_5m with "
                    "symbols: append today's session so far (origin='realtime'): the daily "
                    "bar from the live quote, minute bars from TDX, adjusted the way the "
                    "lake will adjust them. Not with universe.",
                },
            },
        },
        "handler": tools.query_bars,
    },
    {
        "name": "query_fundamentals",
        "description": (
            "Financial statement items, point-in-time. `as_of` is REQUIRED and is "
            "what prevents look-ahead: only figures publicly announced on or "
            "before that date come back, and a restated figure returns the "
            "vintage that was current then. For a present-day view pass today's "
            "date; for a historical study pass the date being studied, never today. "
            "Results are paged with limit/offset. For prices use query_bars; for "
            "valuation ratios read valuation_metrics through query_dataset. Set "
            "pit_mode='strict' only to audit what the lake itself held on that date."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "as_of": {
                    "type": "string",
                    "description": "YYYY-MM-DD knowledge cutoff, applied to announce_date.",
                },
                "symbols": _SYMBOLS,
                "items": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "item_code filter, e.g. ['roe', 'net_profit'].",
                },
                "all_vintages": {
                    "type": "boolean",
                    "description": "Return every vintage announced by as_of instead of only "
                    "the one current then. For studying restatements; it double-counts "
                    "a fact in any cross-sectional screen.",
                },
                "pit_mode": {
                    "type": "string",
                    "enum": ["best_effort", "strict"],
                    "description": "best_effort (default) also returns rows a later "
                    "backfill recorded, flagged pit_is_exact=false; strict keeps only "
                    "rows the lake held by as_of, which is none for a backfilled history.",
                },
                "limit": _LIMIT,
                "offset": _OFFSET,
            },
            "required": ["as_of"],
        },
        "handler": tools.query_fundamentals,
    },
    {
        "name": "query_dataset",
        "description": (
            "Read any other dataset by date window and symbol — fund_flow, "
            "margin_trading, etf_shares, dragon_tiger, block_trades, northbound_holdings, "
            "share_unlock_schedule, corporate_actions, valuation_metrics, "
            "index_constituents and the rest. Call describe_lake for the full "
            "list and each one's coverage. Bars go through query_bars and "
            "financial statements through query_fundamentals. Results are paged with "
            "limit/offset and the response reports the true total and a truncated "
            "flag; for cross-sectional ranking use run_sql instead of paging. "
            "A call that would read more than 64 MiB of Parquet without a short "
            "symbol list is refused with the window that fits; pass start/end or "
            "symbols on large datasets."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "dataset": {"type": "string", "description": "Dataset name from describe_lake."},
                "start": _START,
                "end": _END,
                "symbols": _SYMBOLS,
                "limit": _LIMIT,
                "offset": _OFFSET,
                "include_provenance": _PROVENANCE,
            },
            "required": ["dataset"],
        },
        "handler": tools.query_dataset,
    },
    {
        "name": "run_sql",
        "description": (
            "One read-only DuckDB SELECT over every dataset, each exposed as a "
            "view under its own name. Use this for ranking, aggregation, "
            "percentiles and joins across datasets — computing them here is both "
            "correct and far cheaper than paging thousands of rows back and "
            "adding them up. `daily_bars_adj` is a ready-made view carrying "
            "hfq_open/high/low/close and open-lake qfq_* beside the raw columns; "
            "for a bounded window use `daily_bars_qfq(start_date, end_date)` "
            "so the anchor matches that window, or `daily_bars_hfq(start_date, "
            "end_date)`, which reads only the window; add `symbols := ['600519.SH']` "
            "to read only those symbols (far faster over long windows). Minute bars "
            "and trade_ticks have `<dataset>_hfq`/`_qfq` macros of the same shape "
            "(e.g. `minute_bars_5m_qfq`). For index members on a date use "
            "`index_constituents_as_of(as_of, index_symbols := [...])`. Prefer these over "
            "joining adj_factors yourself. Single SELECT only: no writes, DDL or "
            "multiple statements. For one symbol's bars use query_bars, and for "
            "plain dataset reads query_dataset."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "sql": {
                    "type": "string",
                    "description": "A single DuckDB SELECT. Table names are dataset names "
                    "(see describe_lake).",
                },
                "limit": _LIMIT,
            },
            "required": ["sql"],
        },
        "handler": tools.run_sql,
    },
]

TOOLS += [
    {
        "name": "get_quote",
        "description": (
            "The current quote of up to 80 securities, fetched from the vendors now and "
            "not stored: last price, change and percent change, open/high/low, previous "
            "close, volume, amount, price limits, turnover rate, volume ratio and market "
            "caps. Use it for 'what is X trading at', never query_bars, whose newest bar "
            "is the last close. Symbols in any spelling: '600519.SH', '600519', '茅台', "
            "'gzmt'; an index needs its suffix ('000300.SH'); convertible bonds too ('111012', "
            "'福新转债'). An ambiguous name is refused "
            "with candidates. Read `session`: when `live` is false the prices are that "
            "session's last ones (a weekend, before the open, after the close) and the "
            "payload says so in `warning`. Unadjusted; for history use query_bars."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "symbols": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Codes or names, at most 80, e.g. ['600519.SH', '宁德时代'].",
                },
                "depth": {
                    "type": "boolean",
                    "description": "Add the five-level order book (bid1..5, ask1..5 and volumes).",
                },
            },
            "required": ["symbols"],
        },
        "handler": realtime.get_quote,
    },
    {
        "name": "get_market_snapshot",
        "description": (
            "Every listed security on a board, fetched now, ranked by one column and cut "
            "to the first `top` rows (default 20, cap 200): today's top gainers, losers, "
            "most traded. Not stored, and reused for 10 seconds, so asking again with "
            "another sort costs nothing. Boards: all (every A-share stock), sh, sz, bj, "
            "main, chinext, star, etf, cb (convertible bonds, priced per 100 yuan face, "
            "volume in 张). For a ranking over history use run_sql on the lake."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "board": {
                    "type": "string",
                    "enum": list(realtime.BOARDS),
                    "description": "Default all.",
                },
                "sort": {
                    "type": "string",
                    "description": "Column to rank by: pct_change (default), amount, volume, "
                    "turnover_rate, volume_ratio, total_mcap, last...",
                },
                "descending": {
                    "type": "boolean",
                    "description": "Largest first (default); false for the smallest, e.g. losers.",
                },
                "top": {"type": "integer", "description": "Rows to return, default 20, cap 200."},
            },
        },
        "handler": realtime.get_market_snapshot,
    },
    {
        "name": "get_intraday",
        "description": (
            "One security's minute line for the current session, fetched now and not "
            "stored: one row per bar, labelled by the minute it ends (09:31 holds the "
            "opening auction, 15:00 the closing one), with the bar's last price, the "
            "running average price, and the bar's volume and amount. 240 one-minute bars "
            "for a full session; pass every=5, 15, 30 or 60 for fewer, larger bars. Use "
            "it for 'how did X trade today'; for earlier days use query_bars on the "
            "lake's minute_bars. A futures contract (RB2705) works too: its night session "
            "comes first and each bar has the open interest. Read `session`: when `live` is "
            "false this is the last session's line, and `warning` says so."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "symbol": {
                    "type": "string",
                    "description": "One code or name, e.g. '600519.SH', '茅台', '000300.SH', 'RB2705'.",
                },
                "every": {
                    "type": "integer",
                    "enum": list(realtime.EVERY),
                    "description": "Minutes per bar, default 1.",
                },
            },
            "required": ["symbol"],
        },
        "handler": realtime.get_intraday,
    },
    {
        "name": "get_ticks",
        "description": (
            "One security's latest trades in the current session, fetched now and not "
            "stored, oldest first: time, price, volume, amount and side (buy, sell or "
            "neutral, e.g. an auction). Each row is the exchange's roughly three-second "
            "trade summary, not individual orders. Default the latest 100, cap 2000. Use "
            "it for 'who is buying X right now' or the closing auction print; SH and SZ "
            "stocks and funds only (indexes and Beijing have no trades). For earlier days "
            "use query_dataset on the lake's trade_ticks. Read `session` and `precision`: "
            "a TDX fallback gives times to the minute and no amount."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "symbol": {
                    "type": "string",
                    "description": "One code or name, e.g. '600519.SH', '茅台'.",
                },
                "last": {
                    "type": "integer",
                    "description": "How many of the latest trades, default 100, cap 2000.",
                },
            },
            "required": ["symbol"],
        },
        "handler": realtime.get_ticks,
    },
    {
        "name": "get_futures_quote",
        "description": (
            "Current quotes of China's futures (SHFE, INE, DCE, CZCE, CFFEX, GFEX), fetched "
            "from Sina now and not stored: of up to 80 contracts named ('RB2705', 'rb2705', "
            "'IF2701.CFE', 'SA705', '螺纹钢2705'), or of a whole board ranked by `sort` "
            "(all, an exchange: shf ine dce czc cfe gfe, or a product such as 'rb'), cut to "
            "`top` (default 20, cap 200). Last price, change against the previous "
            "settlement, open/high/low, settle, volume and open interest (lots, one side), "
            "amount, VWAP, CFFEX price limits. Each row's session_state is its own "
            "product's: night sessions differ by product. For history use query_bars on "
            "futures_bars. Set mode=params for minimum opening lots, fees and margins, "
            "or cost for estimated capital at minimum size, lowest first. "
            "A budget check does not confirm trading eligibility."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "mode": {"type": "string", "enum": ["quote", "params", "cost"]},
                "affordable_only": {
                    "type": "boolean",
                    "description": "Require an estimate within capital.",
                },
                "side": {"type": "string", "enum": ["long", "short"]},
                "capital": {"type": "number", "description": "Budget in yuan."},
                "price": {"type": "number", "description": "Price for a single contract."},
                "margin_rate": {"type": "number", "description": "Account margin fraction."},
                "fee_rate": {"type": "number", "description": "Opening fee fraction."},
                "fee_per_lot": {"type": "number", "description": "Opening fee in yuan per lot."},
                "symbols": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Contracts, at most 80, e.g. ['RB2705', 'IF2701'].",
                },
                "board": {
                    "type": "string",
                    "description": "Instead of symbols: all, shf, ine, dce, czc, cfe, gfe, or "
                    "a product code (rb).",
                },
                "sort": {
                    "type": "string",
                    "description": "With board: volume (default), open_interest, pct_change, "
                    "amount...",
                },
                "descending": {"type": "boolean", "description": "Largest first (default)."},
                "top": {"type": "integer", "description": "With board: rows, default 20, cap 200."},
                "depth": {
                    "type": "boolean",
                    "description": "With symbols: add the five-level order book.",
                },
            },
        },
        "handler": realtime.get_futures_quote,
    },
    {
        "name": "get_options",
        "description": (
            "Current quotes of China's exchange-traded options (commodity, CFFEX index, SSE and "
            "SZSE ETF), fetched from Sina now and not stored. Give `underlying` for the "
            "whole chain with implied volatility and Greeks: a futures contract ('cu2702'), an "
            "index ('000300', '000852', '000016') or an ETF ('510300'), with `expiry` ('2701', "
            "or 'all') for an index or ETF, the nearest month by default. Or give `symbols` for "
            "up to 80 contracts named ('IO2701C3900', 'm2705-C-3000', '10012880'). Many "
            "strikes hardly trade: read is_stale and greeks_status before quoting a row. For "
            "history use query_dataset on option_bars and option_greeks."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "symbols": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Contracts, at most 80, instead of underlying.",
                },
                "underlying": {
                    "type": "string",
                    "description": "A futures contract, an index or an ETF: its chain.",
                },
                "expiry": {
                    "type": "string",
                    "description": "Expiry month of an index or ETF chain, e.g. '2701'; 'all'.",
                },
                "sort": {
                    "type": "string",
                    "description": "With underlying: a column such as volume or open_interest; "
                    "default by expiry and strike.",
                },
                "descending": {"type": "boolean", "description": "With sort: default true."},
                "top": {"type": "integer", "description": "With underlying: rows, cap 200."},
            },
        },
        "handler": realtime.get_options,
    },
    {
        "name": "get_sectors",
        "description": (
            "Sectors ranked right now, from Tencent, not stored: which industries or concepts "
            "lead or lag today, how many of their stocks are up, turnover, estimated "
            "main-force net inflow, 5/20-day and year-to-date moves, and the leading stock. "
            "kind: industry (31 Shenwan level-1 industries, default), industry_l2 (level 2), "
            "concept (some 800 concepts and styles), region. Reused for 10 seconds. For "
            "history use run_sql on industry_index or sector_bars."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "kind": {"type": "string", "enum": list(realtime.SECTOR_KINDS)},
                "sort": {
                    "type": "string",
                    "description": "Column to rank by: pct_change (default), amount, "
                    "est_main_net_inflow, up_count, turnover_rate, pct_change_5d...",
                },
                "descending": {
                    "type": "boolean",
                    "description": "Largest first (default); false for the weakest.",
                },
                "top": {"type": "integer", "description": "Rows to return, default 20, cap 200."},
            },
        },
        "handler": realtime.get_sectors,
    },
    {
        "name": "get_limit_pool",
        "description": (
            "The stocks at their daily price limits right now (涨停池 / 炸板 / 跌停池), worked "
            "out from the whole board's quotes, not stored: state up (at the upper limit, "
            "default), broken (touched it today and fell back), down (at the lower limit), "
            "or all. Each row has the orders queued at the limit and the limit-up streak "
            "(连板数), largest queue first. `counts` is the whole number of stocks; the rows "
            "are cut to `top`. The first call of a session can take several seconds."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "state": {"type": "string", "enum": list(realtime.POOL_STATES)},
                "board": {
                    "type": "string",
                    "enum": list(realtime.POOL_BOARDS),
                    "description": "Default all.",
                },
                "top": {"type": "integer", "description": "Rows to return, default 20, cap 200."},
            },
        },
        "handler": realtime.get_limit_pool,
    },
    {
        "name": "get_movers",
        "description": (
            "What is moving right now (异动: 快速拉升 / 快速下跌 / 放量): a board's stocks "
            "ranked by their change over the last minutes, not stored. The default window of "
            "300 seconds answers at once. Another window compares with the board as this "
            "server saw it that long ago, so the first call says how long to wait before "
            "asking again; it also gives the yuan traded in the window and how that compares "
            "with the stock's pace earlier today. descending=false for the fastest fallers."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "window": {
                    "type": "number",
                    "description": "Seconds, 30 to 900; default 300.",
                },
                "board": {
                    "type": "string",
                    "enum": list(realtime.BOARDS),
                    "description": "Default all (stocks).",
                },
                "sort": {
                    "type": "string",
                    "description": "Column to rank by: speed (default), window_amount, "
                    "amount_pace, pct_change, amount...",
                },
                "descending": {"type": "boolean", "description": "Default true."},
                "top": {"type": "integer", "description": "Rows to return, default 20, cap 200."},
            },
        },
        "handler": realtime.get_movers,
    },
]

HANDLERS = {tool["name"]: tool["handler"] for tool in TOOLS}

# What goes on the wire: the same list without the Python callable. Every tool
# is read-only, and saying so is what lets a client such as ChatGPT run a call
# without asking the user to confirm each one.
DESCRIPTORS = [
    {**{k: v for k, v in tool.items() if k != "handler"}, "annotations": {"readOnlyHint": True}}
    for tool in TOOLS
]
