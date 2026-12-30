# 实时行情

用 `cne.quote()` 查几只证券现在的价格，用 `cne.market()` 看整个板块的排行，用 `cne.sectors()` 看板块排行，用 `cne.limit_pool()` 看涨停、炸板和跌停，用 `cne.movers()` 看异动，用 `cne.watch()` 盯盘，用 `cne.intraday()` 和 `cne.ticks()` 看当天的分时和逐笔。数据当场从腾讯、新浪、通达信取，不写入湖；不建湖也能用。

```python
import cnequity as cne

cne.quote("600519")                                  # 一只
cne.quote(["茅台", "000001.SZ", "sz300750", "gzmt"])  # 写法随意，名称、拼音都行
cne.quote("600519", depth=True)                      # 加五档盘口
cne.market(board="star", sort="pct_change", top=20)  # 科创板涨幅前 20
cne.sectors(top=10)                                  # 申万一级行业涨幅前 10
cne.limit_pool()                                     # 涨停池，带封单和连板数
for frame in cne.watch(["600519", "000001"], interval=3):
    print(frame)                                     # 第一次是全部行，之后只给有变化的行
cne.watch(["600519", "000001"], via="stream")        # 改由新浪推送
cne.movers(top=20)                                   # 最近五分钟涨得最快的 20 只
cne.intraday("600519")                               # 当天分时，240 根一分钟线
cne.intraday("600519", every=5)                      # 合并成 5 分钟线
cne.ticks("600519", last=50)                         # 最新 50 笔成交
cne.bars("600519", start="2026-01-01")  # 没有湖：当场取未复权日线
cne.bars("600519", start="2026-01-01", adjust="qfq", include_now=True)  # 有湖：复权日线加上今天
cne.futures_quote(["rb2705", "IF2701", "SA705"])    # 期货合约
cne.futures_intraday("rb2705", every=15)            # 期货分时，含夜盘
cne.options_quote(["io2701C3900", "10012880"])      # 期权合约
cne.option_chain("510300", "2701")                  # 整条期权链，带隐含波动率和希腊字母
```

`quote()`、`market()`、`intraday()`、`ticks()` 返回 `polars.DataFrame`，`watch()` 每一轮给出一个，列见[返回的列](#columns)、[分时](#intraday)和[逐笔](#ticks)。命令行的同等写法是 `cne quote`（`--intraday`、`--ticks` 看分时和逐笔），AI agent 用 MCP 工具 `get_quote`、`get_market_snapshot`、`get_sectors`、`get_limit_pool`、`get_movers`、`get_intraday` 和 `get_ticks`，见 [MCP](mcp.md#tools)。期货和期权另有各自的调用，见[期货](#futures)和[期权](#options)。

!!! warning "休市时拿到的是最后一个交易日的价格"

    周末、节假日、开盘前和收盘后，返回的是最近一个交易日的最后价格，不会报错。看 `session_state` 列，或带凭证的写法里的 `receipt.session.live`，判断价格是否还在变动。

## 代码怎么写 {#symbols}

以下写法都指向贵州茅台 `600519.SH`：`600519`、`600519.SH`、`600519.sh`、`SH600519`、`sh600519`、`600519.SS`、`贵州茅台`、`茅台`、`gzmt`。

- 六位代码按交易所规则推断后缀：`000001` 是平安银行 `000001.SZ`，`920002` 是北交所的 `920002.BJ`。
- 指数要带后缀，如 `000001.SH`（上证指数）、`000300.SH`、`399006.SZ`。光写 `000001` 得到的是平安银行。
- 名称先在湖的证券主数据里找精确的简称，再用腾讯的证券搜索按全称、简称或拼音找，最后在湖里做部分匹配。
- 名称对应多只证券时抛 `UnknownSymbol`，`candidates` 列出候选，例如 `平安` 会列出平安银行、平安电工等。改用带后缀的代码即可。
- 北交所证券在腾讯搜索里没有名称，没有湖时请用代码查。

支持股票、B 股、基金（ETF、LOF 等）、指数和可转债（含可交换债，沪市 110、111、113、118、132 开头，深市 120、123、127、128 开头）。可转债的价格是每百元面值的价格，成交量、盘口量的单位是张，和湖里的 `convertible_bond_bars` 一致；名称（如 `福新转债`）从通达信的证券列表里找，每个交易日第一次按名称查可转债时取一次，约 12 秒。

## quote() {#quote}

```python
cne.quote(symbols, *, depth=False, source="auto", config=None) -> polars.DataFrame
```

| 参数 | 说明 |
|---|---|
| `symbols` | 一个代码或代码列表，写法见上文；每次最多 800 只 |
| `depth` | 为 `True` 时附加五档盘口：`bid1`–`bid5`、`ask1`–`ask5` 和对应的 `bid_vol1`… `ask_vol5` |
| `source` | `auto` 按默认顺序选源，跳过配置中关闭的源；也可以只问一家：`tencent`、`sina`、`tdx_protocol` |
| `config` | 湖的配置或配置文件路径；默认按 `load()` 的顺序查找，找不到就不用湖。`config=False` 明确不用湖 |

行的顺序与传入的顺序一致，重复的代码只返回一行。哪家都没给出行情的代码不出现在结果里，原因写在凭证的 `missing` 里；全部没有结果时抛 `RealtimeUnavailable`。1 秒内重复查同一只代码直接用上次的结果，不再请求。

## market() {#market}

```python
cne.market(
    *, board=None, sort=None, descending=True, top=None,
    where=None, depth=False, source="auto", config=None,
) -> polars.DataFrame
```

| `board` | 范围 |
|---|---|
| `all`（默认） | 全部 A 股股票：沪、深、北交所 |
| `sh`、`sz`、`bj` | 一个交易所的股票 |
| `main` | 沪深主板：`60`、`00` 开头 |
| `chinext` | 创业板：`30` 开头 |
| `star` | 科创板：`68` 开头 |
| `etf` | ETF |
| `cb` | 可转债和可交换债 |

`where` 是一个 Polars 表达式，先筛选再排序；`sort` 按某一列排，空值排在最后；`top` 只保留前几行。

```python
import polars as pl

cne.market(board="chinext", sort="amount", top=10)                  # 创业板成交额前 10
cne.market(sort="pct_change", descending=False, top=10)             # 全市场跌幅前 10
cne.market(where=pl.col("turnover_rate") > 20, sort="turnover_rate")  # 换手率超过 20%
```

整个板块的快照取一次复用 10 秒，这期间换排序、换筛选不再请求。为了不给数据源添压力，请求按固定间隔发出：全市场约 5,500 只，腾讯要 4 秒左右，新浪 2 秒左右，通达信 3 秒左右（不含北交所）。每个源同时在途的请求数取自配置的 `source_concurrency`，没有湖时用同样的默认值。

板块名单优先读湖里的证券主数据。没有湖时从通达信（沪、深）和北交所行情板取名单，按交易日缓存在 `~/.cache/cnequity/realtime/`：每个交易日第一次调用多花约 20 秒，周末和节假日沿用上一个交易日的名单。北交所名单取不到时，`all` 不含北交所股票（日志里有警告），`bj` 抛 `RealtimeUnavailable`。

## sectors() {#sectors}

```python
cne.sectors(
    kind="industry", *, sort="pct_change", descending=True,
    top=None, where=None, config=None,
) -> polars.DataFrame
```

板块的实时排行，来自腾讯，每个板块一行。`sort`、`top`、`where` 的用法同 `market()`，整张排行同样复用 10 秒。

| `kind` | 范围 |
|---|---|
| `industry`（默认） | 申万一级行业，31 个 |
| `industry_l2` | 申万二级行业，约 120 个 |
| `concept` | 概念和风格，约 800 个；风格（如昨日涨停、红利股）的 `kind` 列是 `style` |
| `region` | 地域，31 个 |

```python
cne.sectors("concept", sort="est_main_net_inflow", top=10)          # 主力净流入估算最多的概念
cne.sectors("industry_l2", descending=False, top=10)                # 跌幅最大的二级行业
cne.sectors("concept", where=pl.col("kind") == "concept", top=20)   # 不要风格板块
```

| 列 | 类型 | 说明 |
|---|---|---|
| `code`、`name`、`kind` | str | 行业用申万指数代码（银行是 `801780`），其余用腾讯自己的编号 |
| `last`、`change`、`pct_change` | float | 腾讯编制的板块指数的点位、涨跌点数和涨跌幅（%） |
| `speed` | float | 涨速，%；腾讯没有说明按几分钟计算 |
| `volume`、`amount` | int / float | 成分股合计成交量（股）、成交额（元） |
| `turnover_rate`、`volume_ratio` | float | 换手率（%）、量比 |
| `up_count`、`member_count` | int | 上涨家数、成分股数 |
| `float_mcap`、`total_mcap` | float | 流通市值、总市值，元 |
| `est_main_net_inflow`、`_5d`、`_20d` | float | 主力净流入，元：当天、近 5 日、近 20 日 |
| `pct_change_5d`、`_20d`、`_60d`、`_ytd`、`_52w` | float | 近 5、20、60 日，今年以来，近 52 周的涨跌幅，% |
| `leader_symbol`、`leader_name`、`leader_last`、`leader_pct_change` | | 领涨股的代码、名称、最新价和涨跌幅 |
| `session_date`、`is_stale` | date / bool | 排行所属的交易日，以及是否早于当前交易日；腾讯的排行不带时间，由同时取的银行指数行情确定，取不到时为空 |
| `fetched_at`、`source`、`origin` | | 同[返回的列](#columns) |

- **主力净流入是估算**：腾讯按单笔成交大小划分主力和散户，不是披露的数据，各家口径不同，所以列名带 `est_`。
- 腾讯的成分股比湖里的申万分类略少。2026-12-25 收盘后与湖逐个核对 31 个一级行业的成交额：30 个相差不到 2%，美容护理差 4%；银行的成交额、成交量、上涨家数和成分股数都一致。
- 只有腾讯一个源，取不到就抛 `RealtimeUnavailable`；`Client(sources=...)` 不影响它。
- 历史上的行业涨跌查湖里的 `industry_index`，概念板块查 `sector_bars`。

## limit_pool() {#limit-pool}

```python
cne.limit_pool(state="up", *, board=None, top=None, config=None) -> polars.DataFrame
```

此刻在涨跌停价上的股票。没有单独的数据源，由整个板块带盘口的行情推出，所以耗时与 `market()` 相当，10 秒内重复调用不再请求。有湖时，当天第一次调用另需一两秒读连板数。

| `state` | 股票 |
|---|---|
| `up`（默认） | 最新价等于涨停价 |
| `broken` | 炸板：当天最高价到过涨停价，现在低于它 |
| `down` | 最新价等于跌停价 |
| `all` | 以上全部 |

`board` 可以是 `all`、`sh`、`sz`、`bj`、`main`、`chinext`、`star`。结果按封单金额从大到小排列。

| 列 | 类型 | 说明 |
|---|---|---|
| `state` | str | `up`、`broken` 或 `down` |
| `sealed` | bool | 是否封住：涨停时没有卖盘、跌停时没有买盘；炸板为空 |
| `seal_volume`、`seal_amount` | int / float | 封单：封住时排在涨停价（跌停价）上的一档委托，股和元 |
| `limit_up_streak` | int | 连板数，见下文 |
| 其余 | | `symbol`、`name`、`name_flag`、`last`、`pct_change`、`limit_up`、`limit_down`、`open`、`high`、`low`、`volume`、`amount`、`turnover_rate`、`float_mcap`、`total_mcap`、`quote_time`、`session_date`、`is_stale`、`source`、`origin`，同[返回的列](#columns) |

- **连板数来自湖**：连续以涨停价收盘的交易日数，停牌日跳过。`up` 把当天算在内，`broken` 只算到上一个交易日，`down` 为空。没有湖，或湖里还没有上一个交易日的日线时为空。
- **没有首次封板时间和炸板次数**：一次快照里看不出来，所以不给。
- 涨跌停价由腾讯给出。腾讯没应答、改由新浪或通达信给出行情时，要靠湖里当天的 `limit_prices`；整个板块都没有涨跌停价时抛 `RealtimeUnavailable`，个别股票没有时列在凭证的 `missing` 里。
- 上市初期不设涨跌幅限制的新股不会出现。

2026-12-25 收盘后实测：涨停 29 只、炸板 22 只、跌停 94 只，涨停和跌停名单与用湖里日线算出的完全相同。

命令行是 `cne quote --sectors concept --top 10` 和 `cne quote --limit-pool up`；AI agent 用 `get_sectors` 和 `get_limit_pool`。

## movers() {#movers}

```python
cne.movers(
    window=300, *, board=None, sort="speed", descending=True,
    top=None, where=None, wait=False, config=None,
) -> polars.DataFrame
```

异动：一个板块的股票按最近 `window` 秒的涨跌幅排序。`board` 的取值同 `market()`，`sort`、`top`、`where` 的用法也相同；`descending=False` 看跌得最快的。

```python
cne.movers(top=20)                                         # 最近五分钟涨得最快
cne.movers(board="star", descending=False, top=10)         # 科创板跌得最快
cne.movers(60, wait=True, sort="amount_pace", top=20)      # 最近一分钟放量最明显
```

窗口的涨跌幅有两种算法，`basis` 列写明用的是哪种：

- `vendor`：腾讯随行情给出的涨速，约为最近五分钟。`window=300`（默认）用它，取一次全市场行情就有结果。
- `snapshots`：和 `window` 秒之前的那次快照相比。其他窗口（30 到 900 秒）只能这样算，所以要先有一份够旧的快照：每次调用会留下一份，不够旧时抛 `RealtimeUnavailable` 并写明还差几秒；`wait=True` 则等够了再返回。`window=300` 有够旧的快照时也用快照。

| 列 | 类型 | 说明 |
|---|---|---|
| `speed` | float | 窗口内的涨跌幅，% |
| `window_amount` | float | 窗口内的成交额，元；`vendor` 时为空 |
| `amount_pace` | float | 放量倍数：窗口内每秒成交额 ÷ 当天窗口之前的每秒成交额，3 表示是此前节奏的 3 倍；`vendor` 时为空 |
| `window_seconds` | float | 两次快照实际相隔的秒数；`vendor` 时为空 |
| `basis` | str | `vendor` 或 `snapshots` |
| 其余 | | `symbol`、`name`、`last`、`pct_change`、`volume_ratio`、`amount`、`turnover_rate`、`float_mcap`、`quote_time`、`session_date`、`is_stale`、`source`、`origin`，同[返回的列](#columns) |

- 快照只留在进程里，最多约 22 分钟，不写盘。命令行每次都是新进程，所以 `cne quote --movers 60` 会先等 60 秒；`--movers 300` 不用等。
- 窗口按钟表时间算，跨过午休时，实际交易的时间比窗口短；`amount_pace` 已扣除午休。
- 收盘后和休市时只有 `window=300`，给出的是收盘前五分钟的涨速。
- 腾讯没有说明涨速按几分钟算。2026-12-25 收盘后取涨跌最快的 18 只与分时线比对，与五分钟前价格算出的涨跌幅最接近，但不完全相同。

命令行是 `cne quote --movers 300 --top 20`，跌得最快的加 `--asc`；AI agent 用 `get_movers`。

## watch() {#watch}

```python
cne.watch(
    symbols, *, interval=None, until=None, rounds=None,
    depth=False, source="auto", via="poll", on_change=None, config=None,
)
```

每隔 `interval` 秒（默认 3，最少 3）查一次 `symbols`，最多 200 只。第一次给出全部行，之后只给价格、成交量、盘口或交易时段有变化的行，没有变化的那一轮不给。

结束条件有三种，满足任一即结束：

- 到了 `until`（带时区的 `datetime`）；
- 查满 `rounds` 轮；
- 当天交易结束，即进入 `closed`、`non_trading_day` 等价格不再变动的时段；午间休市（`break`）不算，下午开盘后继续。

所以在开盘前或休市时调用，只给出一次全部行就结束。连续三轮都没有任何源应答时抛 `RealtimeUnavailable`。

不传 `on_change` 时返回一个迭代器，用 `for` 取每一轮；传了函数则每一轮调用它一次，盯盘结束才返回：

```python
cne.watch(["600519", "300750"], interval=5, on_change=lambda f: print(f.select("symbol", "last")))
```

### 推送 {#stream}

`via="stream"` 改由新浪主动推送，有变化就给出，不用等下一轮：

```python
for frame in cne.watch(["600519", "300750"], via="stream"):
    print(frame.select("symbol", "last", "quote_time"))
```

- `interval` 变成两次输出的最短间隔，默认 0.5 秒，也是最小值。间隔内的多次变化合并，每只只给最新的一行。`rounds` 数的是给出的次数。
- **每 15 秒主动查一次，核对推送有没有漏。** 连不上、断开，或 5 秒后仍赶不上查到的成交量，就退回按 `interval`（至少 3 秒）轮询，恢复后自动切回。用 `cne.watch_with_receipt()` 时，`receipt.via` 写明这一次来自 `stream` 还是 `poll`，退回轮询的原因在 `receipt.warnings` 里。
- 新浪不推的列，名称和涨跌停价沿用第一次查到的，市值和换手率按最新价和成交量重算，量比和 `speed` 为空。
- `source` 只能是 `auto` 或 `sina`。同一进程里的多个盯盘共用连接。
- 期货用 `cne.futures_watch(..., via="stream")`。
- 需要 `curl_cffi` 0.17 以上；版本太旧时一直轮询，并在 `warnings` 里提示升级。

!!! warning "A 股盘中的推送速度还没有实测"

    2026-12-27 休市时测过连接、内容和断线：全天交易的品种确实只推有变化的代码。A 股盘中多久推一次还不知道，所以默认仍是轮询。

命令行是 `cne quote 600519 000001 --stream`。

## intraday() {#intraday}

```python
cne.intraday(symbol, *, every=1, source="auto", config=None) -> polars.DataFrame
```

一只证券当天的分时：每分钟一根，用这一分钟结束的时刻标记，和湖里的 `minute_bars` 一致。9:31 那根包含开盘集合竞价，15:00 那根是收盘集合竞价，一个完整交易日共 240 根；盘中只到最新一分钟，最后一根可能还在变。休市日给出上一个交易日的分时。只有腾讯提供，覆盖沪、深、北交所的股票、基金和指数。

`every` 取 5、15、30 或 60 时，把一分钟线合并成更粗的 K 线：上午、下午各自从开盘起切，不跨午休（30 分钟线是 10:00、10:30……11:30、13:30……15:00），每根用最后一分钟的时刻、价格和均价，量额相加，和湖里的 `minute_bars_5m` 等一致（600519.SH 2026-12-18 的 48 根 5 分钟线收盘价、成交量逐根相同）。命令行是 `cne quote 600519 --intraday --every 5`。

| 列 | 类型 | 说明 |
|---|---|---|
| `symbol` | str | 标准代码 |
| `minute` | datetime | 这一分钟结束的时刻（北京时间） |
| `price` | float | 这一分钟的最后价格 |
| `avg_price` | float | 开盘以来的均价；指数和北交所证券为空 |
| `volume` | int | 这一分钟的成交量，股（可转债为张）；指数用各家一致的原值 |
| `amount` | float | 这一分钟的成交额，元；北交所证券为空 |
| `session_date`、`fetched_at`、`source`、`origin` | | 同[返回的列](#columns) |

各分钟的成交量相加等于行情的 `volume`。盘后固定价格交易（15:05 以后）不计入，和行情一致。

## ticks() {#ticks}

```python
cne.ticks(symbol, *, last=None, source="auto", config=None) -> polars.DataFrame
```

一只证券当天的逐笔成交，从早到晚排列；给了 `last` 只取最新的 `last` 笔。每一行是交易所约 3 秒一次的成交汇总，不是逐笔委托。覆盖沪、深的股票、B 股和基金；指数和北交所证券没有逐笔。

| 列 | 类型 | 说明 |
|---|---|---|
| `symbol` | str | 标准代码 |
| `time` | datetime | 成交时间；腾讯精确到秒，通达信只到分钟 |
| `price` | float | 成交价 |
| `volume` | int | 成交量，股（按手换算） |
| `amount` | float | 成交额，元；通达信不给，为空 |
| `side` | str | `buy` 主动买、`sell` 主动卖、`neutral` 无法区分（如集合竞价） |
| `session_date`、`fetched_at`、`source`、`origin` | | 同[返回的列](#columns) |

腾讯每页 70 笔，一只活跃股票一天有五六十页：取全天要几秒到十几秒，`last=50` 只取最后两三页，约 1 秒。腾讯取不到时由通达信补上，通达信一次给 1,800 笔，但时间只到分钟、没有成交额，取数凭证的 `precision` 会标明。盘后固定价格交易不计入。

## bars() {#bars}

```python
cne.bars(
    symbols, *, start=None, end=None, adjust=None,
    include_now=False, freq="1d", config=None,
) -> polars.DataFrame
```

有湖时读湖里的日线：股票、基金读 `daily_bars`，指数读 `index_bars`，参数含义同 [`load()`](python-api.md#load)，代码写法同上文。`include_now=True` 时，湖里还没有的当前交易日（盘中，或收盘后日更之前）用实时行情补一行：开高低、最新价作收盘价、交易所前收盘、到目前为止的量额。新加的列 `origin` 区分湖里的行（`lake`）和补上的行（`realtime`）；盘中这一行还在变，不写入湖。

没有湖时，`cne.bars()` / `cne.load_bars()` 当场从通达信取未复权日线，通达信没有的代码改问新浪，结果缓存在 `~/.cache/cnequity/bars`，当天再取同一窗口不再请求。`origin` 为 `live`。一次最多 50 只；不给 `start` 时取最近 60 天。`adjust=` 会报错：复权因子在湖里派生。退市股的历史、历史股票池和 PIT 仍要建湖。`config=False` 明确不走湖。

复权时，湖里还没有当天的因子，按交易所前收盘推出：当天的后复权因子 = 前一天的因子 × 湖里的前一天收盘价 ÷ 交易所前收盘。用 600519.SH 2026-12-18 除息日核对过，推出的因子和湖后来写入的一致（8.882513 × 1512.0 ÷ 1486.4 = 9.035495）。

- 当天没有除权除息（前收盘 = 湖里的前一天收盘价）：因子沿用，`adj_is_exact` 和前一行相同。
- 当天除权除息：用推出的因子，`adj_is_exact=False`，等日更写入当天的因子后以湖为准。
- 前复权（`qfq`）以最后一根为锚，现在是补上的这一行，所以除权日前的历史价格整体按同一比例调整，和湖写入当天后的结果相同。
- 基金的后复权只计拆分，前收盘下降时分不清是拆分还是分红，因子沿用并标 `adj_is_exact=False`；`total_return` 用推出的因子。
- 湖缺了前一个交易日（日更落后）时，因子沿用并标 `adj_is_exact=False`。

指数不复权，`adj_*` 列为空。指数成交量换算成湖里 `index_bars` 的单位（行情的数值 ÷ 100）；个别指数（如 399006.SZ）湖里的日线和行情统计口径不同，当天的量额与日更写入的会有差别。

`freq="1m"` 或 `"5m"` 改读湖里的 `minute_bars`、`minute_bars_5m` 分钟线，按 `bar_time` 排序。`include_now=True` 时，湖里还没有的交易日取通达信的分钟 K 线，也就是日更写这两个数据集的来源，开高低收与之后入湖的一致；最新一根在这一分钟结束前还会变。复权因子与这一天的日线行相同（见上文），`qfq` 同样把湖里的分钟线改锚到这一天。以 2026-12-18 实测（把这一天从湖里隐去）：600519.SH（除息日）和 510300.SH 共 480 根一分钟线，收盘价、成交量和后复权价与湖里完全一致。分钟 K 线支持沪深股票、基金和北交所股票，不含指数。北交所股票使用通达信市场码 2。

## 期货 {#futures}

```python
cne.futures_quote(symbols, *, depth=False, config=None) -> polars.DataFrame
cne.futures_market(*, board=None, sort=None, descending=True, top=None, where=None, depth=False, config=None)
cne.futures_watch(symbols, *, interval=None, until=None, rounds=None, depth=False, via="poll", on_change=None, config=None)
cne.futures_intraday(symbol, *, every=1, config=None) -> polars.DataFrame
```

六家交易所（上期所、上期能源、大商所、郑商所、中金所、广期所）的期货行情，取自新浪；和股票一样有 `*_with_receipt` 写法。代码与湖里的 `futures_bars` 一致（`RB2705.SHF`、`SA2705.CZC`、`IF2701.CFE`）。`rb2705`、`RB2705.SHFE`、郑商所自己的三位写法 `SA705` 和 `螺纹钢2705` 都能识别，交易所由品种推出。板块可以是 `all`、一家交易所（`shf`、`ine`、`dce`、`czc`、`cfe`、`gfe`，也认 `shfe` 等写法）或一个品种（`rb`）。当天的合约清单靠向新浪逐个询问每个品种的各个月份得到，当天内复用：第一次查板块约 5 个请求。从没成交过的合约不在清单里，因为新浪不给它们报价（2026-12-18 有 54 个）。

列与股票行情相同，另加 `open_interest`（持仓量）、`settle`（交易所结算前为空）、`pre_settle`、`product` 和 `exchange`。与股票不同的地方：

- `prev_close` 是**昨结算价**，交易所按它计算涨跌，所以 `change` 和 `pct_change` 与行情软件一致。
- `volume` 和 `open_interest` 是单边手数，与 `futures_bars` 相同。2026-12-18 AP2705、IF2701、LC2701、LH2701、T2703 的成交量与湖里完全一致。
- 中金所的 `amount` 是精确值。商品交易所新浪不给成交额，用均价 × 成交量 × 合约乘数算出，凭证的 `precision` 会注明（AP2705：1.9495e10，湖里是 1.9497e10）。`avg_price` 是均价。只有中金所给出 `limit_up` 和 `limit_down`。
- 每一行的 `session_state` 按它自己的品种算。日盘：商品 9:00–10:15、10:30–11:30、13:30–15:00；中金所股指期货 9:30–11:30、13:00–15:00；国债期货到 15:15。夜盘 21:00 开始，按品种在 23:00、1:00 或 2:30 结束（据 2026-12-18、19 新浪的时间戳实测），也有品种没有夜盘。夜盘算作下一个交易日，所以周五夜盘行情的 `session_date` 是周一。周五夜盘之后到周一开盘前，有夜盘的品种处于 `break`，没有的处于 `non_trading_day`。节假日前一晚没有夜盘。
- `is_stale` 标出落后于本品种交易时段的行，以及品种正在交易、但超过 `stale_after` 没有更新的行。

`receipt.session` 取所有品种里最活跃的那个时段，所以周五夜里它是 `continuous`，哪怕中金所已经收盘。请看每一行的 `session_state`。期货没有逐笔。

命令行里，`cne quote rb2705 IF2701` 在所有代码都是期货合约时自动切换到期货；`--board shf`（或任一交易所）和 `--futures` 也会切换。AI agent 用 `get_futures_quote`。

### 期货交易参数与开仓资金 {#futures-cost}

```python
import cnequity as cne

cne.futures_params("AP701")                  # 最小开平仓手数、手续费、保证金率
cne.futures_params(board="czc")              # 一家交易所，也可以填品种代码
cne.futures_cost(capital=5000, affordable_only=True)
cne.futures_cost("rb2705", price=3000, side="short",
                 margin_rate=0.12, fee_rate=0.0001, fee_per_lot=1)
```

```bash
cne quote AP701 --params
cne quote --board all --cost --capital 5000 --affordable-only --top 20
```

控制台「行情」页展开「期货开仓资金估算」，提交时才取数。MCP 的 `get_futures_quote` 和 HTTP 的 `/api/realtime/futures` 使用 `mode=params` 或 `mode=cost`，支持 `symbols` 或 `board`。Python 另有 `*_with_receipt` 和异步写法。首次读取[信易合约目录](https://openmd.shinnytech.com/t/md/symbols/latest_slim.json)可能需要几分钟，本机缓存提取的限价手数。普通行情不触发这些请求。

按单个合约、一般持仓、最小限价开仓量估算。合约价值为价格 × 乘数 × `min_open_lots`。默认使用同一交易日的最新成交价，可用 `price` 指定一个合约的价格。方向 `side` 默认为 `long`，做空传 `short`。

- `min_margin` 是合约价值乘对应方向的保证金率，`margin_rate` 可覆盖。
- `min_open_fee` 是合约价值乘开仓费率，再加每手固定费用乘手数。传入 `fee_rate` 或 `fee_per_lot` 会整体替换开仓手续费标准，未传的一项按零。所有比例按小数填写，万分之一填 `0.0001`。
- `min_capital` 是上述两项之和，单位为元。传入 `capital` 后，`within_budget` 标记是否在预算内，`affordable_only=True` 仅保留符合预算的合约。不会把多个合约的资金合并使用。结果不包含滑点、平仓费和风险预留，账户权限、实际费率和冻结额以期货公司为准。

开平仓手数取自逐合约限价指令字段。上期所和上期能源优先使用交易参数中的保证金，中金所使用已发布的较早日期的最近合约参数表。其他费率、保证金参考[九期网](https://www.9qihuo.com/qihuoshouxufei)，保留各行更新时间。查看 `order_source`、`fee_source`、`margin_source` 和对应的 `*_updated_at`。仅使用上一交易日 18 时起至当日 18 时前（北京时间）更新的快照。过期、缺少手数或价格时查看 `params_status` 和 `cost_status`，未知金额和预算判断留空。

#### 保存与回放 {#futures-param-history}

在 `[futures]` 下同时打开 `enabled = true` 和 `params = true`，日更采集 [futures_trading_params](../datasets/schema.md#futures_trading_params)。自定义日更步骤需加入同名步骤。按交易日回补有日期的文件，例如 `cne backfill futures_trading_params --start 2026-12-21 --end 2026-12-25`。上期所（含上期能源）有交易与结算两种参数，郑商所有结算参数，中金所按最近一份不晚于目标日的结算表保存并保留原表日期。

大商所和广期所读取[国盛期货每日结算报告](https://www.guoshengqh.com/jiaoyitishi.html)中的交易所保证金率，来源记为 `guosheng_futures`。只保存标准月度合约的结算保证金，排除公司加收部分。报告日期冲突、表格无法识别或缺失时保留缺口。公开回补不提供这两家交易所的历史手续费和最低开仓手数，最新快照不能补以前的空白。

如有已获授权的[米筐交易参数](https://www.ricequant.com/doc/rqdata/python/futures-mod)数据，可将 `futures.get_trading_parameters` 指定起止日期返回的月度合约表保存为 Parquet，保留 `order_book_id`、`trading_date` 索引列。在 `[futures]` 下设置 `rqdata_params = "futures-parameters.parquet"`（相对配置文件），运行 `cne backfill futures_trading_params --source rqdata --start 2023-12-01 --end 2023-12-05`。该命令只读取本地文件，可用 `--exchange` 限定范围。重新导入只更新相同合约和交易日的 `reference` 记录。

`min_order_quantity` 是最小开仓手数，日内最大开仓量不作为单笔上限。手续费按成交金额或按手分别保存。文件含盘后更新的手续费，没有逐行发布时间，因此从交易日次日开始才可用于历史估算。交易所交易参数及有效快照优先，缺少的手数、手续费或保证金可由该文件补充。

`cnequity.query.load("futures_trading_params", start=..., end=...)` 读取所有原始阶段。`futures_params("AP701", trade_date="2026-12-29")` 只从本地取交易可用参数，同日盘后结算不提前使用。可传 `revision` 固定修订，传带时区的 `as_of` 限制到当时已采集并公开的记录。历史 `futures_cost` 需指定单一合约和价格。

### 期货分时 {#futures-intraday}

`cne.futures_intraday("rb2705")` 给出一个合约当前交易日的分时，列和写法同[股票分时](#intraday)，另加 `open_interest`、`product` 和 `exchange`。不同的地方：

- 夜盘在前，日期是夜盘当晚的日期，`session_date` 是它所属的交易日。周五夜盘收盘后到周一开盘前，拿到的是周一这个交易日的夜盘部分。
- 每根用这一分钟结束的时刻标记。没有成交的分钟没有行，所以不活跃的合约行数较少。
- `every` 从每一段交易时间的开头切起，任何一根都不跨休息时间：螺纹钢的 30 分钟线在 10:15 有一根只含 15 分钟的线。
- `amount` 为空：新浪不给每分钟的成交额。`avg_price` 是当前交易日到这一分钟的均价。

命令行是 `cne quote rb2705 --intraday --every 15`，AI agent 用 `get_intraday`。

## 期权 {#options}

```python
cne.options_quote(symbols, *, depth=False, config=None) -> polars.DataFrame
cne.option_chain(underlying, expiry=None, *, config=None) -> polars.DataFrame
```

商品期权（上期所、上期能源、大商所、郑商所、广期所）、中金所股指期权和沪深 ETF 期权的行情，取自新浪；都有 `*_with_receipt` 写法，不建湖也能用。代码与湖里的 `option_bars` 一致（`IO2701C3900.CFE`、`CU2702P98000.SHF`、`10012880.SH`），`io2701c3900`、`m2705-C-3000`、`SR705C5400` 也能识别。

### options_quote() {#options-quote}

查指定的合约，列与期货行情相同，另加 `underlying_symbol`、`option_type`（`C` 认购、`P` 认沽）、`strike`、`expiry_date` 和 `multiplier`。

- `prev_close` 是**昨结算价**，涨跌按它计算。价格是每一单位标的的报价，一手是 `multiplier` 个单位；`volume` 和 `open_interest` 是手数，`amount` 是元。
- 每一行保留它最后一次成交那天的数据。不活跃的行权价可能停在几天甚至几个月前：`session_date` 是那一天，`is_stale` 为真。
- 从没成交过的合约没有行情，列在凭证的 `missing` 里。

### option_chain() {#option-chain}

一个标的同一到期月的全部行权价，按到期日、行权价排列，认购在前：

```python
cne.option_chain("cu2702")            # 商品期权：写期货合约
cne.option_chain("io2701")            # 股指期权：IO、HO、MO 加月份，或指数代码
cne.option_chain("000300", "2701")    # 同上
cne.option_chain("510300")            # ETF 期权：不给到期月时取最近的一个
cne.option_chain("510300", "all")     # 全部到期月
```

除报价外，还有这些列：

| 列 | 说明 |
|---|---|
| `underlying_last` | 标的的最新价 |
| `forward`、`forward_source` | 计算用的远期价格：商品期权取标的期货的最新价（`future_last`），股指和 ETF 期权由认购认沽平价推出（`parity`） |
| `mark`、`mark_basis` | 计算用的期权价格：买一卖一价差不大时取中间价（`mid`），否则取最新成交价（`last`）；当前交易日没有可用价格时为空 |
| `iv` | 隐含波动率，小数（0.15 即 15%） |
| `delta`、`gamma`、`vega`、`theta` | 希腊字母；`vega` 对应波动率变动 1.00，`theta` 按年计 |
| `greeks_status` | `ok`，或没算出来的原因，如 `no_price`、`below_intrinsic`、`no_underlying`、`no_expiry` |
| `time_to_expiry`、`rate`、`rate_source`、`model` | 剩余年数、利率及其来源、定价模型 |

隐含波动率和希腊字母由 CNEquity 计算，方法和单位同湖里的 `option_greeks`，只是用现价代替结算价，所以盘中的值和收盘后入湖的会有差别。利率取湖里的 3 个月 Shibor，没有湖时按 2%。到期日按交易所规则推算；规则覆盖不到的系列从湖里的 `option_contracts` 读取，没有湖就为空，状态是 `no_expiry`。

行权价清单来自新浪，个别品种会缺最新挂牌的几个。清单里没有行情的行权价不在表中，数量写在凭证的 `warnings` 里。`cne.watch()` 暂不支持期权。

命令行是 `cne quote --chain 510300 --expiry 2701`，加 `--sort volume --top 20` 排序；`cne quote io2701C3900 10012880` 查指定合约。AI agent 用 `get_options`。

## 返回的列 {#columns}

| 列 | 类型 | 说明 |
|---|---|---|
| `symbol` | str | 标准代码，如 `600519.SH` |
| `name` | str | 简称，已去掉 XD 等前缀 |
| `last` | float | 最新价，元；没有成交时为空 |
| `prev_close` | float | 昨收价 |
| `open`、`high`、`low` | float | 今开、最高、最低 |
| `change`、`pct_change` | float | 涨跌额（元）、涨跌幅（%，2.5 表示 2.5%） |
| `avg_price` | float | 均价 |
| `volume` | int | 成交量，股（可转债为张）；指数用各家一致的原值 |
| `amount` | float | 成交额，元 |
| `bid1`…`ask_vol5` | float / int | 五档盘口，只在 `depth=True` 时出现；量是股 |
| `limit_up`、`limit_down` | float | 涨停价、跌停价 |
| `turnover_rate` | float | 换手率，%；可转债为空 |
| `volume_ratio` | float | 量比 |
| `float_mcap`、`total_mcap` | float | 流通市值、总市值，元 |
| `speed` | float | 涨速，约最近五分钟的涨跌幅，%；只有腾讯给，期货没有这一列 |
| `session_date` | date | 行情所属的交易日 |
| `quote_time` | datetime | 数据源给出的行情时间（北京时间）；通达信不给，为空 |
| `fetched_at` | datetime | 取到这条行情的时间 |
| `session_state` | str | 取数时的交易时段，见[交易时段](#session) |
| `status` | str | 数据源标明退市时为 `delisted`，其余为空 |
| `is_stale` | bool | 行情不是当前交易日的，或连续竞价时段里行情时间落后 60 秒以上 |
| `source` | str | 给出这一行的数据源：`tencent`、`sina`、`tdx_protocol` |
| `origin` | str | 总是 `realtime` |
| `lake_name` | str | 湖里的简称；没有湖或湖里没有这只证券时为空。样例湖的模拟名称只出现在这一列 |
| `name_flag` | str | 名称前缀：`XD` 除息日、`XR` 除权日、`DR` 除权除息日、`N` 上市首日、`C` 上市初期不设涨跌幅限制；没有为空 |

价格都是未复权的原价。某个源不提供的列为空，例如新浪不给涨跌停价和市值。

### 有湖时补充的列 {#enrichment}

有湖时，数据源没给的值用湖补上（只补空值，不覆盖数据源的值）：

- `name`：证券主数据里的简称。样例湖不改写行情源给出的名称，湖里的名称放在 `lake_name`；
- `limit_up`、`limit_down`：当天的 `limit_prices`；
- `float_mcap`、`total_mcap`、`turnover_rate`：用最新价乘以 `share_structure` 里截至当天最近一次的股本算出。

湖读不出来时只是不补，不会报错。

## 数据源 {#sources}

默认按腾讯 → 新浪 → 通达信的顺序取。一家没给出的代码自动交给下一家；一家连续失败 3 次后歇 30 秒，期间直接跳过。

| 源 | `source` 名 | 覆盖 | 说明 |
|---|---|---|---|
| 腾讯 | `tencent` | 沪、深、北交所 | 列最全：带涨跌停价、换手率、量比、市值。成交量和盘口量以手为单位换算成股，市值精确到百万元 |
| 新浪 | `sina` | 沪、深、北交所 | 成交量精确到股、成交额精确到分，带行情时间；不给涨跌停价、换手率、量比、市值 |
| 通达信 | `tdx_protocol` | 沪、深 | 成交量以手为单位换算成股，成交额是单精度浮点；不给行情时间，指数没有盘口 |

分时只有腾讯提供；逐笔先问腾讯，取不到再问通达信。新浪只提供行情。

用 `Client(sources=("sina", "tdx_protocol"))` 可以改变顺序或去掉某一家。

## 取数凭证 {#receipt}

`quote_with_receipt()`、`market_with_receipt()`、`sectors_with_receipt()`、`limit_pool_with_receipt()`、`movers_with_receipt()`、`watch_with_receipt()`、`intraday_with_receipt()`、`ticks_with_receipt()` 参数与对应函数相同，返回 `RealtimeResult`：`frame` 是同样的表，`receipt` 记录这次取数的情况。

```python
result = cne.quote_with_receipt(["600519", "000300.SH", "999999"])
quotes, receipt = result.frame, result.receipt
receipt.session.state, receipt.session.live   # ('closed', False)
receipt.missing                              # {'999999.SZ': 'tencent: does not cover it'}
```

| 字段 | 说明 |
|---|---|
| `kind` | `quote`、`sectors`、`limit_pool`、`movers`、`intraday`、`ticks` 或 `option_chain` |
| `session` | `Session`：`date` 是行情所属的交易日，`state` 是交易时段，`live` 表示价格是否还在变动 |
| `asked_at` | 发出请求的时间 |
| `attempts` | 每个源各问了多少只、答了多少只、失败原因，或为什么跳过 |
| `missing` | 没有行情的代码及原因 |
| `precision` | 结果中不精确的列及其精度，按源列出，如 `{"amount": {"tdx_protocol": "float32"}, "volume": {"tencent": "lot"}}`。`lot` 表示精确到手，`1e6` 表示精确到百万元，`minute` 表示时间只到分钟。只列出这个源实际给了值的列 |
| `age` | 结果中最早的一行是多少秒前取的；全是新取的为 0 |
| `warnings` | 其余提示 |
| `via` | 主动查到的为 `poll`，推送来的为 `stream` |

## 交易时段 {#session}

按北京时间和交易日历判断：

| `state` | 时间 | 价格是否变动 |
|---|---|---|
| `pre_open` | 交易日 9:15 之前；行情是上一个交易日的 | 否 |
| `opening_auction` | 9:15–9:25 开盘集合竞价 | 是 |
| `break` | 9:25–9:30、11:30–13:00 | 否 |
| `continuous` | 9:30–11:30、13:00–14:57 连续竞价 | 是 |
| `closing_auction` | 14:57–15:00 收盘集合竞价 | 是 |
| `closed` | 15:00 之后 | 否 |
| `non_trading_day` | 周末和节假日；行情是上一个交易日的 | 否 |

## Client {#client}

模块函数共用一个按湖区分的 `Client`，第一次调用时打开，进程退出时关闭；它保持与数据源的连接，所以循环调用很便宜。要换数据源顺序、改上限，或用完就关闭连接，自己开一个：

```python
from cnequity.realtime import Client, Limits

with Client(config=False, sources=("tencent", "sina"), limits=Limits(max_symbols=200)) as client:
    quotes = client.quote(["600519", "000001"])
    board = client.market(board="sz", sort="amount", top=50)
```

`Client` 的 `quote`、`market`、`sectors`、`limit_pool`、`movers`、`watch`、`intraday`、`ticks`、`bars`、`futures_*`、`options_quote`、`option_chain` 及各自的 `_with_receipt` 写法与模块函数参数相同，只是没有 `config` 和 `output`。

| `Limits` 字段 | 默认 | 说明 |
|---|---|---|
| `max_symbols` | 800 | `quote()` 每次最多几只 |
| `watch_symbols` | 200 | `watch()` 最多盯几只 |
| `watch_interval` | 3.0 | `watch()` 最短间隔，秒 |
| `stream_interval` | 0.5 | 推送时两次输出的最短间隔，秒 |
| `stream_check` | 15.0 | 推送时每隔几秒主动查一次来核对 |
| `stream_lag` | 5.0 | 推送落后查到的行情几秒后改为轮询 |
| `market_every` | 10.0 | 板块快照复用几秒 |
| `quote_ttl` | 1.0 | 单只行情复用几秒 |
| `series_ttl` | 3.0 | 分时和逐笔复用几秒 |
| `stale_after` | 60.0 | 连续竞价时行情落后几秒算过期（`is_stale`） |
| `breaker_failures`、`breaker_cooldown` | 3、30.0 | 一个源连续失败几次后歇几秒 |

## pandas 输出 {#pandas}

默认返回 `polars.DataFrame`。模块函数传 `output="pandas"`（`cne.quote(..., output="pandas")`），或开 `Client(output="pandas")`，就返回 `pandas.DataFrame`，时间戳保留 `Asia/Shanghai` 时区。不同输出各用一个按湖区分的共享客户端。`_with_receipt` 写法里的 frame 仍是 polars，用 `result.frame.to_pandas()` 转换。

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

`aquote`、`amarket`、`asectors`、`alimit_pool`、`amovers`、`aintraday`、`aticks`、`abars`、`afutures_quote`、`afutures_market`、`afutures_intraday`、`aoptions_quote`、`aoption_chain` 是模块函数的 await 版本，参数相同；`awatch`、`afutures_watch` 返回异步迭代器。`AsyncClient` 的方法与 `Client` 一一对应（`async with AsyncClient() as client: await client.quote(...)`）。每次调用都在工作线程里运行同步客户端（`asyncio.to_thread`）：并发调用的等待相互重叠，但共用同一套连接和限速，不会给数据源增加压力。一个 watch 运行期间占用一个线程，取消后在当前这一轮结束时停止。

## 录制到湖里 {#record}

实时查询不写盘。要留下盘中的快照，在配置里打开 `[quote_snapshots]`：

```toml
[quote_snapshots]
enabled = true
scope = "watchlist"          # 或 "all"：全部 A 股
symbols = ["600519", "茅台", "000300.SH"]
interval = 10                # 秒；自选至少 3，全市场默认 60、至少 30
```

`cne schedule` 装好定时器后，交易日 9:14 到 15:00 之间会自动启动 `cne realtime record`（同一时间只跑一个），15:01 收盘集合竞价的成交价出来后退出。录制期间只把与上一次相比有变化的行写到数据目录下的 `spool/quote_snapshots/`；下一次日更的 `quote_snapshots` step 把已收盘的交易日发布到数据集 `quote_snapshots`，键为 `(symbol, trade_date, quote_time)`，带五档。也可以手动运行 `cne realtime record`，`--once` 只取一次，用来核对范围和数据源。

漏录的时段补不回来：行情源不回放快照。只有最近一个交易日算欠；一整天都没录到时记为 `lost` 并写明原因。录了一部分的交易日照常发布，中途断了哪几段（超过三个间隔且超过一分钟：录制没在跑、机器睡眠、所有源都没应答）也记为 `lost`，`cne check` 会列出起止时间，例如 `10:02-10:31 (not polled)`。两种都不会报成待补，`cne sync` 也不会去追。字段见[字段与单位](../datasets/schema.md#quote_snapshots)。

## cne serve {#serve}

`cne serve` 的「行情」页（`#/realtime`）左侧是自选（每 3 秒刷新，收盘后停止；代码表存在浏览器里），输入代码、名称或拼音即可添加，点 × 移除。点自选或排行中的一只，右侧显示报价、分时、五档和最新 30 笔成交。下方市场排行可收起，用板块和涨幅、跌幅、成交额等按钮切换，点「加入自选」即可盯上。页面背后的接口与 MCP 工具返回相同的内容，可直接调用：

| 接口 | 内容 |
|---|---|
| `GET /api/realtime/quote?symbols=600519,茅台&depth=false` | 行情，最多 80 只 |
| `GET /api/realtime/market?board=star&sort=pct_change&descending=true&top=20` | 板块排行，`top` 最多 200 |
| `GET /api/realtime/sectors?kind=concept&sort=pct_change&descending=true&top=20` | 行业、概念或地域排行，`top` 最多 200 |
| `GET /api/realtime/limit-pool?state=up&board=all&top=20` | 涨停、炸板或跌停的股票，`counts` 是总数 |
| `GET /api/realtime/movers?window=300&board=all&sort=speed&descending=true&top=20` | 异动；`window` 不是 300 时，服务看过这个板块且隔够时间才有结果 |
| `GET /api/realtime/intraday/{symbol}?every=1` | 分时，`every` 为 1、5、15、30、60 分钟；期货合约也可以 |
| `GET /api/realtime/ticks/{symbol}?last=100` | 最新逐笔，最多 2000 笔 |
| `GET /api/realtime/futures?symbols=RB2705,IF2701` 或 `?board=shf&sort=volume&top=20` | 期货行情：最多 80 个合约，或一个板块的排行 |
| `GET /api/realtime/options?underlying=510300&expiry=2701` 或 `?symbols=IO2701C3900` | 期权链（可加 `sort`、`top`），或最多 80 个合约的行情 |
| `GET /api/stream/realtime?symbols=…&interval=3` | 服务器推送事件：第一帧是全部行，之后只推有变化的行；午休时继续，收盘后发 `end` 事件并结束；间隔至少 3 秒 |

参数有误返回 400；没有源给出行情时返回 503，`detail` 写明每个源是请求失败还是已在配置中关闭。设置了 `--token` 时同样需要令牌。

## 错误 {#errors}

| 异常 | 何时 |
|---|---|
| `UnknownSymbol`（`LookupError`） | 代码或名称认不出，或名称有歧义；`query` 是原写法，`candidates` 是候选 |
| `RealtimeLimitError`（`ValueError`） | 超过上限：代码太多、`watch` 间隔太短、`top` 或 `last` 小于 1 |
| `RealtimeUnavailable`（`RuntimeError`） | 没有任何源给出行情，板块名单取不到，或 `movers()` 还没有够旧的快照；`attempts` 记录每个源的情况 |

三者都可以从 `cnequity.realtime` 导入。`sort` 指定的列不存在时抛 `ValueError`。

## 下一步 {#next}

| 想做什么 | 去看 |
|---|---|
| 在终端里看行情 | [命令与副作用](../operations/cli-surface.md)里的 `cne quote` |
| 让 AI agent 查实时行情 | [MCP](mcp.md#tools) |
| 查历史行情、复权，或以前的分钟线 | [Python API](python-api.md#load)；要带上今天用 [`bars()`](#bars) |
