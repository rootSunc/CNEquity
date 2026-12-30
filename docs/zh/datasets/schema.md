# 字段与单位

此页用于查列名、类型、单位与数据语义。主键、版本、分区字段和历史能力可用 `cne contract show <数据集>` 查阅。见[数据与覆盖](catalog.md)和[查询与研究](../query/guide.md)。

- A 股个股日线成交量单位为股。使用旧版数据时查阅[目标版本说明](https://github.com/rootSunc/CNEquity/releases)。
- `fetched_at` 是最后写入这一行的那次抓取的 UTC 时间。一次抓取发现值没变，不会为此改写分区，行保留原来的时间；同一分区因为别的行变了而重写时，重新抓到的行带上新时间。PIT 数据集的可选时间列和可见性规则见[财报的时点口径](../query/guide.md#pit)。

## 按分层速查 {#tier-index}

核心（`core`）数据集在下方默认展开；其余档位（`extended`、`best_effort`、`optional`、`on_demand`）默认收起为折叠框，点击速查表链接、右侧目录或折叠栏即可展开。

<!-- schema-tier-index:start -->

| 分层 | 数据集 |
|---|---|
| **L0 基础参考** | [`instruments`](#instruments) · [`name_history`](#name_history) · [`convertible_bonds`](#convertible_bonds) · [`convertible_bond_coupons`](#convertible_bond_coupons) · [`executives`](#executives) · [`etf_profiles`](#etf_profiles) · [`trading_calendar`](#trading_calendar) · [`trading_status`](#trading_status) |
| **L1 行情** | [`convertible_bond_bars`](#convertible_bond_bars) · [`limit_prices`](#limit_prices) · [`daily_bars`](#daily_bars) · [`index_bars`](#index_bars) · [`minute_bars`](#minute_bars) · [`minute_bars_5m`](#minute_bars) · [`trade_ticks`](#trade_ticks) · [`quote_snapshots`](#quote_snapshots) · [`adj_factors`](#adj_factors) · [`minute_bars_15m`](#minute_bars_15m) · [`minute_bars_30m`](#minute_bars_15m) · [`minute_bars_60m`](#minute_bars_15m) · [`delisting_events`](#delisting_events) · [`delisting_evidence`](#delisting_evidence) · [`cell_decisions`](#cell_decisions) |
| **L2 公司事件** | [`holder_trades`](#holder_trades) · [`share_repurchases`](#share_repurchases) · [`earnings_forecasts`](#earnings_forecasts) · [`investor_visits`](#investor_visits) · [`convertible_bond_calls`](#convertible_bond_calls) · [`convertible_bond_conversions`](#convertible_bond_conversions) · [`corporate_actions`](#corporate_actions) · [`announcement_index`](#announcement_index) · [`earnings_disclosure_schedule`](#earnings_disclosure_schedule) |
| **L3 基本面** | [`business_segments`](#business_segments) · [`executive_compensation`](#executive_compensation) · [`financial_statement_items`](#financial_statement_items) · [`share_structure`](#share_structure) · [`shareholder_counts`](#shareholder_counts) · [`top_holders`](#top_holders) · [`valuation_metrics`](#valuation_metrics) · [`analyst_consensus`](#analyst_consensus) · [`broker_forecasts`](#broker_forecasts) |
| **L4 资金面** | [`fund_flow_tushare`](#fund_flow_tushare) · [`chip_distribution`](#chip_distribution) · [`northbound_top10`](#northbound_top10) · [`limit_events`](#limit_events) · [`hot_money_traders`](#hot_money_traders) · [`hot_money_trades`](#hot_money_trades) · [`limit_ladder`](#limit_ladder) · [`kpl_limit_ups`](#kpl_limit_ups) · [`fund_flow_ths_tushare`](#fund_flow_ths_tushare) · [`fund_flow`](#fund_flow) · [`margin_trading`](#margin_trading) · [`etf_shares`](#etf_shares) · [`northbound_holdings`](#northbound_holdings) · [`northbound_flows`](#northbound_flows) · [`dragon_tiger`](#dragon_tiger) · [`block_trades`](#block_trades) · [`institutional_holdings`](#institutional_holdings) · [`fund_flow_ths`](#fund_flow_ths) |
| **L5 结构行业** | [`sector_members`](#sector_members) · [`index_constituents`](#index_constituents) · [`industry_members`](#industry_members) · [`industry_index`](#industry_index) |
| **L6 宏观** | [`macro_indicators`](#macro_indicators) · [`market_breadth`](#market_breadth) |
| **L7 舆情 / 轮动** | [`popularity_ranks`](#popularity_ranks) · [`strongest_sectors`](#strongest_sectors) · [`investor_qa`](#investor_qa) · [`sentiment_scores`](#sentiment_scores) · [`hot_rank`](#hot_rank) · [`sector_bars`](#sector_bars) · [`sector_fund_flow`](#sector_fund_flow) · [`sector_fund_flow_ths`](#sector_fund_flow_ths) · [`news_headlines`](#news_headlines) · [`flash_news_wire`](#flash_news_wire) · [`economic_calendar`](#economic_calendar) · [`economic_events`](#economic_events) · [`market_holidays`](#market_holidays) |
| **L8 风险合规** | [`pledge_stats`](#pledge_stats) · [`share_unlock_schedule`](#share_unlock_schedule) · [`regulatory_events`](#regulatory_events) |
| **L9 衍生品** | [`futures_member_positions`](#futures_member_positions) · [`commodity_bars`](#commodity_bars) · [`futures_contracts`](#futures_contracts) · [`option_contracts`](#option_contracts) · [`futures_trading_params`](#futures_trading_params) · [`futures_bars`](#futures_bars) · [`option_bars`](#option_bars) · [`futures_continuous`](#futures_continuous) · [`option_greeks`](#option_greeks) |

<!-- schema-tier-index:end -->

## 数据集字段

#### instruments

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 主键 |
| name | string | 证券简称，不含交易所当天加的 `XD`、`XR`、`DR`、`N`、`C` 前缀 |
| exchange | string | SH/SZ/BJ |
| asset_type | string | stock/etf/index；旧 `etf` 值也包含部分 LOF 和沪深公募 REIT（上海 `508`、深圳 `180` 和 `181` 开头），不可据此判定 ETF 研究资格 |
| list_date | date | 可空；行情来源没给日期的代码，由巨潮 IPO 日历或交易所公布的日期补上，`source` 仍是整行的来源；补了哪些代码记在该次修订的元数据 `listing_dates` |
| delist_date | date | 可空；最后一个上市交易日（含当天，停牌占位也算），即摘牌日的前一个交易日 |
| prev_symbol | string | 可空；换代码前的旧代码。沪深按公告登记，北交所按官方对照表 |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### etf_profiles

交易所**当前目录快照**，不回填过去的分类。上交所目录给出 ETF 细分类和跟踪指数；
仅其单市场股票、沪深京跨市场股票及科创板股票类别标为 `eligible`。跨境、债券、
商品等明确不在范围内的类别为 `excluded`。深交所 ETF 列表提供基金和拟合指数，
另一份官方基金列表给出投资类别：债券、货币等非股票基金可排除；股票基金还需按
跟踪指数代码关联官方编制方案。已逐代码核验
[399006 创业板指](https://www.cnindex.com.cn/docs/gz_399006_e.pdf)、
[399330 深证100](https://www.cnindex.com.cn/docs/gz_399330_e.pdf)；
[399673 创业板50](https://www.cnindex.com.cn/docs/gz_399673_e.pdf)的样本空间是创业板指成分股，
须同时归档并核验 399006 的 A 股样本空间，才能标为 `eligible`。其他指数仍为 `unverified`。
两份深交所清单必须逐代码一致。
缺少目录记录也不能按代码前缀推断资格。数据来自[上交所 ETF 列表](https://www.sse.com.cn/assortment/fund/etf/list/)、
[深交所 ETF 列表](https://fund.szse.cn/marketdata/etf/)和[深交所基金列表](https://fund.szse.cn/marketdata/fundslist/)。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 证券代码，与 as_of_date 组成快照主键 |
| as_of_date | date | 本湖观察日，与 symbol 组成快照主键 |
| exchange | string | 交易所 |
| name | string | 基金简称 |
| list_date | date | 来源给出的上市日期，可空 |
| tracking_index_code | string | 来源指数代码，可空 |
| tracking_index_name | string | 来源指数名称，可空 |
| fund_category | string | 官方基金类别 |
| investment_category | string | 官方投资类别，无法单独证明股票指数的市场范围 |
| eligibility_status | string | `eligible` / `excluded` / `unverified` |
| classification_basis | string | 分类依据；深市已核验行包含指数代码、官方方案 PDF 的 SHA-256 与 URL；不能仅用名称或代码前缀 |
| source_url | string | 官方目录页面 |
| source | string | 数据来源 |
| data_version | string | 数据版本 |
| fetched_at | timestamp | 本湖采集时间 |

#### trading_calendar

| 列 | 类型 | 说明 |
|--------|------|-------|
| trade_date | date | 主键 |
| is_trading | bool |  |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### trading_status

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date |  |
| is_trading | bool |  |
| status | string | **交易状态**：`normal` / `suspended` / `delisted` |
| risk_warning | bool | **风险警示**（`ST` / `*ST`），与 status 正交；可为 null（无证据） |
| source | string | 退市行由 `instruments` 判定，标 `derived_delisted` |
| data_version | string |  |
| fetched_at | timestamp |  |

`status` 表示交易状态，`risk_warning` 表示风险警示，两者独立。停牌不能清除 ST 标志；已知退市证券不应被作为正常交易证券处理。

`derived_traded` 表示已提交日线证明当天有实际成交（成交量大于零），不是一手状态快照。
它只补已知上市期间、没有任何状态行的股票或 ETF 键，写 `normal`、`is_trading=true`，
股票写 `risk_warning=null`，ETF/基金写 `risk_warning=false`（ST 制度不适用于基金，不是未知）。
股票行的 `normal` 不表示“确认非 ST”。可信的当日一手状态优先于此派生行；
它不参与东财中断时的一手记录沿用，也不生成历史 ST 覆盖凭证。零成交量、未知成交量、
未知上市日期和上市期间之外的日线不会生成此类行；已有矛盾状态需另行修复。

历史快照只覆盖本湖开始采集之后的日期，不能根据第一条状态记录宣称此前完整。
`cne check --full` 的 `trading_state_historical_coverage` 按资产类别及月份统计成交键，
包括每只证券首次状态记录之前的历史；缺状态、派生成交、ST 未知和排除原因分别报告。
该报告只检查有成交的键，不证明停牌日期或全部历史 ST 已完整覆盖。

每日维护（`cne run maintain`）会离线找出这类缺行并补上：先按当前已提交版本重新核对，
再发布新版本，旧版本保留。严格的历史股票池读取仍需独立 ST 证据，成交补行不会解除该要求。

**读旧湖不会出错。** 旧行把 ST 编码成 `status="st"`，`validate_dataframe` 在读入时
自动升级（见 `cnequity/domain/trading_status.py`），物理文件不需要改写。

迁移**不会**给历史补 `delisted` 行：某一天的状态是当时观测到的事实，用今天的退市日期
倒填会凭空造出当时并不存在的 point-in-time 事实。要修某段历史，重跑那段日更即可。

#### daily_bars

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date |  |
| open | float64 | 未复权 |
| high | float64 |  |
| low | float64 |  |
| close | float64 |  |
| pre_close | float64 | 可空。交易所公布的前收盘；除权日即除权参考价（见下「前收盘」） |
| volume | int64 | **股**（见下「成交量单位」）；`data_version=v2` 才保证 |
| amount | float64 | 人民币 |
| source | string |  |
| data_version | string | `v2`=volume 为股；`v1`=按源而异，已弃用 |
| fetched_at | timestamp |  |

##### 成交量单位（`daily_bars.volume`）

各家供应商的原生单位并不一致，而 payload 里没有任何字段声明它，所以混在一列里会**正好差 100 倍**——足以毁掉一切换手率/流动性因子，却小到行数、主键、OHLC 检查都发现不了。

**契约：一律存「股」。** 这也是唯一能让 `amount ≈ close × volume` 成立的选择，而这个恒等式正是质量检查赖以从数据本身发现单位错误的依据。每个 adapter 在自己的边界完成换算。

源数据在采集边界统一换算。TDX 日线与分钟线的原生单位不同，不能跨频率复用换算规则。`minute_bars` / `minute_bars_5m` 的成交量同样为股。

质量检查按来源核对量价关系，缺少成交额的数据无法做此项检查。`index_bars` / `sector_bars` 的指数点位不适用个股量价关系。

**迁移（v1 → v2）。** 0.12 及更早版本写入的湖需要把 v1 行改写为股；这个一次性脚本已移除，这样的湖请先用 0.19 或更早版本迁移后再升级。

##### 前收盘（`pre_close`）

交易所行情公布的当日前收盘，来自上交所行情快照、北交所行情板和通达信实时行情（深市股票和沪深基金经通达信），从 0.13.0 起随日更写入；北交所行情板取不到时改用新浪的批量行情，它给出同一个前收盘。K 线历史（通达信历史、新浪、Baostock、同花顺）不提供，这些行和既有历史为空。除权除息日的前收盘就是交易所算出的除权参考价，所以 `前一交易日收盘 ÷ pre_close` 就是当日应有的复权因子台阶，平日为 1。派生复权因子时按此核对，偏离超过容差（另加前收盘半分钱的舍入）报 `adj_factor_pre_close_divergence`。之后用 K 线回补同一交易日时，已有的前收盘会保留。北交所日线缺前收盘或成交额时，`cne run maintain` 用当天归档的北交所行情板补上，没有归档的只从通达信补成交额，前收盘留空。备用源的成交量比归档的行情板少一手以上、价格又全部一致时（例如当晚还没计入大宗交易），成交量和成交额改用行情板的。沪深日线缺前收盘时同样用当天归档的上交所、深交所行情板补：价格与看板一致才补，成交额不取；深交所可以按日期补取没有归档的日子，上交所只提供当前交易日，没有归档就留空。`index_bars` 共用这一列，目前没有写入来源。历史上为空的前收盘可以用 [`previous_close()`](../query/python-api.md#previous-close) 按收盘价和复权因子推导，结果不写回这一列。

##### 北交所的成交量和成交额含大宗交易

北交所日线的 `volume` / `amount` 把当日大宗交易也算进去——TDX、北交所官网、同花顺都如此；沪深日线不含。大宗交易常以折价成交，所以北交所某天的 `amount / volume` 可以落在当日最低价之下（溢价时高于最高价）。按沪深口径算北交所的均价、换手率时，先扣掉当日大宗交易（`block_trades` 单位是万股 / 万元）。2021-11-15 开市前的精选层时期，`block_trades` 没有北交所记录（东财不提供），那段日线无法这样扣。

#### index_bars

与 daily_bars 同构，另加 `frequency`（默认 `1d`）。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date |  |
| open | float64 |  |
| high | float64 |  |
| low | float64 |  |
| close | float64 |  |
| pre_close | float64 | 与日线共用的可空前收盘列；当前指数来源不写入 |
| volume | int64 | **不是股**：TDX `index()` 原值，单位未确证（见下） |
| amount | float64 |  |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |
| frequency | string | 默认 `1d` |

**例外：`volume` 不是股。** `index_bars` / `sector_bars` 保留上游指数接口原值，单位未确证，不可直接用于个股换手率或与成分股成交量相加。这两个数据集仍是 `data_version=v1`。

#### minute_bars / minute_bars_5m {#minute_bars}

日内 K 线，两个数据集共用同一份 schema。**可选**，默认关闭（`[minute_bars].enabled = false`），不在默认 daily wave 上。

| 数据集 | frequency | 一个交易日 bar 数 | 源端视野 |
|--------|-----------|-----------------|---------|
| `minute_bars` | `1m` | 240 | 95 个交易日 |
| `minute_bars_5m` | `5m` | 48 | 491 个交易日（约 2 年） |

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date | 分区列；A 股无夜盘，恒等于 `bar_time` 的日期 |
| bar_time | timestamp（naive） | **bar 的收盘分钟**，`Asia/Shanghai` 墙钟；见下「bar 语义」 |
| frequency | string | `1m` / `5m` / `15m` / `30m` / `60m`；一个数据集只放一个频率 |
| open | float64 | **未复权**；用 `load(..., adjust="hfq")` 在查询侧按 `(symbol, trade_date)` 关联当日因子 |
| high | float64 | **未复权**；用 `load(..., adjust="hfq")` 在查询侧按 `(symbol, trade_date)` 关联当日因子 |
| low | float64 | **未复权**；用 `load(..., adjust="hfq")` 在查询侧按 `(symbol, trade_date)` 关联当日因子 |
| close | float64 | **未复权**；用 `load(..., adjust="hfq")` 在查询侧按 `(symbol, trade_date)` 关联当日因子 |
| volume | int64 | **股**。TDX 日 K 是手、日内 K 原生就是股——日内路径**不得**复用日频的 ×100 换算 |
| amount | float64 | 人民币元 |
| source | string | 溯源列 |
| data_version | string | 溯源列 |
| fetched_at | timestamp | 溯源列 |

**bar 语义。** 标签是 bar 的**收盘时刻**（右标签）：1m 的 `09:31` 覆盖 09:30–09:31，5m 的 `09:35` 覆盖 09:30–09:35；`15:00` 含收盘集合竞价。交易时段为 `09:31–11:30` + `13:01–15:00`，午休无 bar。

落在时段外的 bar 会被过滤，audit 的 `minute_bars_off_session` 会报告违规数据。

**分钟边界可能变化。** 对相同窗口重新采集时，部分成交可能在相邻分钟之间重新归属。使用分钟绝对量做因子时应考虑这一限制，按日汇总后与日线核对；重复采集不保证逐 bar 字节一致。

**无成交分钟。** TDX 的 volume 打包浮点解码把原始 0 映射成 `2**-127`（≈5.88e-39）而非 0.0（见 `_wire/helper.get_volume`）。日内路径显式归零，`volume=0`、`amount=0`，与全湖的停牌约定一致。冷门股一天有几十个这样的分钟，停牌股则是一整个交易日。

**北交所开盘价。** 开盘后没有成交的分钟可能沿用前收价。历史采集按同日未复权日线、实时拼接按当日行情核对开盘价。仅在首个有成交的区间修正开盘价，并把开盘集合竞价纳入高低价。5 分钟线的高低价如含无成交分钟的沿用价，先用湖内完整的 1 分钟线核对，缺少时可从通达信补查。只有成交量、成交额和收盘价吻合才去除沿用价。无成交分钟的报价和各分钟的量额保持原样。按日汇总用 `resample_trade_bars(frame, "1d")`。

**历史视野。** 当前客户端按 1m 95 个交易日、5m 491 个交易日限制回填窗口。上游按根数保留数据，实际最早日期受标的交易活跃度影响，不能把窗口长度当作连续覆盖保证。完整机制与例外见 [catalog.md 历史视野](catalog.md)；`cne backfill` 会直接拒绝越界窗口，`list_datasets()` 的 `history_horizon_days` 是程序化契约。

**为什么一个数据集只放一个频率。** 1m 视野 95 天、5m 视野 491 天，而一个数据集只有一个水位、一个 `coverage_start`、一个 `history_horizon_days`。混在一起，这三样对两个频率都是错的。`frequency` 仍在 schema 与主键里，所以两者共用同一份列定义、同一套质量检查。

**历史分钟线的核对与撤销**

通达信历史 1m 和 5m 原始报文默认归档，可用已有的原始归档开关或数据集白名单调整。原始报文与发布的分钟线分开保留。审计按交易日对照未复权日线，并逐根检查相邻周期之间的价格、成交量和成交额。即使相邻两根的量差互相抵消也会报告。

历史分钟线合并时，以证券和交易日为单位选取输入。完整的 240 根 1m 通过价格检查后，可据此核对整天的 48 根 5m：缺失或数值不同的区间换成聚合结果（`source=derived`），一致的区间保留原生行。通达信在 5m 区间首分钟没有成交时，会用沿用报价作开盘价，沪深约 5% 的区间因此被替换。若未配置 5m，只核对已有的 5m。缺少整天 1m 时保留原生 5m。有部分 1m 缺失或日线价格有冲突时，不自动覆盖该证券日。若已有 5m 与聚合结果的区间量额或收盘价有明显差异，默认保留原生 5m。聚合后的成交额可能包含舍入差异。

`cne repair minute-bars --start 2025-01-02 --end 2025-01-03` 默认离线预览，可加 `--symbols 920001.BJ` 限定范围。加 `--fetch-ticks --limit 20` 仅为有价格冲突或相邻区间量额错位的北交所证券日补查通达信历史分笔，上限为 20 个证券日。日常合并的上限由 `[minute_bars].verify_ticks` 设置，默认 0。两个不同节点须返回相同的分笔记录，所在区间的股数和末价也须吻合。价格订正须有对应区间的证据，不根据日线极值推测盘中成交。分笔是快照，可能漏掉区间内的成交。

开启分笔核对后，若通达信 1m 和原生 5m 都完整，1m 汇总价格与日线一致且可比的日成交额未超差，可进一步核实相邻 5m 区间。所有量额或收盘价冲突都必须能按相邻两根配对。每对的股数差须等量反向，金额差须与各自的股数差同向，合计金额差不得超过 0.01 元加上原生两段合计金额的百万分之一。每段分笔的合计股数和末价都须与 1m 聚合值一致。全部通过才按 1m 重建该日的 5m，金额取自 1m。配对区间以 `aggregate_1m+snapshot` 记录核对依据。只要有一段证据不足，就保留该证券日原生 5m。

加 `--apply` 发布。用 `--history` 查看批次，`--show BATCH` 查看逐根原值、新值、依据和规则版本。订正或合成的行以订正时刻记录 `fetched_at`。`--undo BATCH` 预览整批撤销，另加 `--apply` 执行。任一目标行已变更则整批拒绝撤销。撤销后同版本规则会跳过对应数据集和证券日。

#### minute_bars_15m / minute_bars_30m / minute_bars_60m {#minute_bars_15m}

由湖里的 1m 和 5m 重采样得到的派生数据集（`derive/minute_resample.py`）。需要首次入湖时运行 `cne derive minute_bars_15m`（30m、60m 同理）。此后盘中组在发布分钟线输入后增量维护。不入湖时也可以在查询时用 `resample_minute_history` 按同一规则现算。

某只股票某天有 1m 就用 1m，否则用 5m；那一天有 1m 但某个区间缺组成 K 线时整天跳过，不改用 5m。停牌股的 1m 常少一根，整天无成交的跳过计入 `skipped_halted_1m`，盘中停复牌（K 线不间断、只缺开头或结尾）计入 `skipped_partial_session_1m`；有成交而 K 线中间断档的计入 `skipped_incomplete_1m`，运行记为降级。不给窗口时只重算还没算过、或 1m / 5m 内容与计算规则有变化的交易日（按内容判断，回滚和恢复也会触发），所以后来补回的 1m 会让对应交易日改用 1m 重算；`--start` / `--end` 限定窗口，`--full` 重算全部。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date | 分区列 |
| bar_time | timestamp（naive） | 区间的收盘分钟；上午从 09:30、下午从 13:00 对齐，不跨午休 |
| frequency | string | `15m` / `30m` / `60m`，与数据集一致 |
| open | float64 | **未复权**；OHLC 只计入有成交的输入 K 线，区间内全无成交时沿用末报价 |
| high | float64 | **未复权** |
| low | float64 | **未复权** |
| close | float64 | **未复权** |
| volume | int64 | 股 |
| amount | float64 | 人民币元 |
| resampled_from | string | `1m` 或 `5m`：这根 K 线由哪个输入算出。5m 的开高低价已含未成交分钟沿用的报价，少数区间会与 1m 的结果不同 |
| source | string | 溯源列，恒为 `derived` |
| data_version | string | 溯源列 |
| fetched_at | timestamp | 溯源列；派生时刻 |

#### trade_ticks

分笔成交记录。**可选**，默认关闭（`[trade_ticks].enabled = false`），**独立的**配置节与 step 组（`ticks`），不搭 `[minute_bars]` 的车。

**先说清楚它不是什么：不是逐笔成交。** A 股 Level-1 是**每 3 秒一帧的快照**，一条记录是那一帧里所有真实成交的聚合。
没有逐笔委托，没有十档。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date | 分区列；A 股无夜盘，恒等于 `trade_time` 的日期 |
| tick_seq | int32 | **当日时间升序的 0-based 稠密序号**，行的身份所在（见下） |
| trade_time | timestamp（naive） | **分钟精度**，秒位恒为 `00`——不是被截断，是协议从来没带过秒 |
| price | float64 | **未复权**；`load(..., adjust="hfq")` 会给出 `adj_price` |
| volume | int64 | **股**。源端是手，适配器 ×100，并由与日频的对账确证而非假定 |
| direction | string | `buy` / `sell` / `neutral` / `after_hours`（见下） |
| source | string | 溯源列 |
| data_version | string | 溯源列 |
| fetched_at | timestamp | 溯源列 |

**为什么主键是 `tick_seq` 而不是 `trade_time`。** 时间戳没有秒，一分钟里最多 20 条记录时间戳完全相同。
用 `(symbol, trade_date, trade_time)` 会丢掉绝大多数行，而**同一分钟内的先后正是分笔的价值所在**。

`tick_seq` 是完整 symbol-day 内的顺序编号。分页失败时不能把半天的数据作为完整结果发布；读取时不要把分钟精度的时间戳当作唯一键。

**`direction` 是推断值，不是交易所字段。** 通达信按 tick rule 判断谁主动成交。

`after_hours` 是 15:05–15:30 的**盘后固定价格成交**：价格恒等于当日最后成交价，且**不在交易所当日成交量口径内**。
与 `daily_bars` 对账必须先剔除盘后成交。

**交易时段是四段**，与分钟线的两段不同：`09:25`（开盘集合竞价，每个 symbol-day 恰好 1 条）、`09:30–11:30`、`13:00–15:00`、`15:05–15:30`。
注意 09:25 与 13:00 都是**真实成交**——分钟线里它们不是合法 bar 标签，因为 bar 按收盘分钟标注。
落在外面的会被适配器拒绝，audit 的 `trade_ticks_off_session` 报 error。

**没有 `amount` 列。** 源端不提供。`price × volume` 可以自己算，但要知道它是近似——
一帧里多笔不同价成交被合并成一个代表价。不能把估算值当作上游发布的真实成交额。
落一个看起来像事实的近似值进湖，比让使用者自己算更糟。

**价格标度按品种。** 个股 ÷100、基金 ÷1000（`SECURITY_COEFFICIENT`）。
适配器遇到无法识别的前缀**直接报错而不是回落到个股系数**——错误的标度是隐形的，数字看起来全都像价格。

**历史底是固定日期，不是滚动窗口。** 当前客户端使用 **2024-01-02** 作为最早请求日期；实际覆盖应检查已采集数据。
这是 `history_floor_date`，与分钟线的 `history_horizon_days` 是两种机制，详见 [catalog.md 历史视野](catalog.md)。

**北交所分笔。** `trade_ticks` 目前只采集沪深证券。北交所的部分历史分笔可以查到，但集合竞价可能有价格而手数为零。未验证完整覆盖和数量口径前，适配器会明确拒绝北交所分笔采集。


**容量。** 行数随标的范围、交易活跃度和频率增长；压缩率及最终磁盘占用还受原始归档、staging 和版本保留影响。默认 `scope = "index:000300.SH"` 只取一个指数的成分股，扩大到全市场前应从小样的实际分区大小估算。

#### futures_trading_params

主键为 `(symbol, trade_date, phase)`。限价手数与费率快照从采集当日开始积累。交易、结算和本地导入的参考参数独立保存。大商所和广期所的公开结算表只补交易所保证金率。查询示例见[开仓资金](../query/realtime.md#futures-cost)。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 合约代码 |
| exchange | string | 交易所 |
| exchange_code | string | 来源原始合约代码 |
| product | string | 品种代码 |
| trade_date | date | 交易日 |
| phase | string | 交易 trading、结算 settlement、限价手数 orders、补充费率 fees、历史参考参数 reference |
| source_date | date | 文件日期或快照更新日 |
| published_at | timestamp | 来源更新时间（UTC），未知为空 |
| min_open_lots | int64 | 每笔限价开仓最小手数 |
| min_close_lots | int64 | 每笔限价平仓最小手数 |
| max_open_lots | int64 | 每笔限价开仓最大手数 |
| max_close_lots | int64 | 每笔限价平仓最大手数 |
| long_margin_rate | float64 | 一般多头保证金率，小数 |
| short_margin_rate | float64 | 一般空头保证金率，小数 |
| hedge_long_margin_rate | float64 | 套保多头保证金率，小数 |
| hedge_short_margin_rate | float64 | 套保空头保证金率，小数 |
| open_fee_rate | float64 | 开仓手续费率，小数 |
| open_fee_per_lot | float64 | 开仓固定手续费，元/手 |
| close_fee_rate | float64 | 平昨手续费率，小数 |
| close_fee_per_lot | float64 | 平昨固定手续费，元/手 |
| close_today_fee_rate | float64 | 平今手续费率，小数 |
| close_today_fee_per_lot | float64 | 平今固定手续费，元/手 |
| hedge_fee_rate | float64 | 套保交易手续费率，小数 |
| hedge_fee_per_lot | float64 | 套保交易固定手续费，元/手 |
| source | string | 发布者标识 |
| data_version | string | 数据版本 |
| fetched_at | timestamp | 采集时间（UTC） |

#### futures_bars

期货、期权**逐合约**日线，取自交易所自己发布的每日行情文件（[产品边界](catalog.md#derivative-coverage)）。每个文件列出当天所有在市合约，**没成交也有结算价**。期货与期权分成 `futures_bars` / `option_bars` 两个数据集，共有列口径相同。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 规范符号：期货 `CU2511.SHF` / `TA2601.CZC` / `IF2512.CFE`；期权 `IO2512C4000.CFE`（标的 + 月份 + C/P + 行权价） |
| exchange | string | `SHF` / `INE` / `DCE` / `CZC` / `GFE` / `CFE` |
| exchange_code | string | 交易所原始代码（`cu2511`、`TA601`、`IO2512-C-4000`） |
| product | string | 品种代码，大写 |
| trade_date | date | 交易日；夜盘归下一交易日（交易所口径） |
| open | float64 | **未成交为空**：没有成交就没有价格 |
| high | float64 | **未成交为空**：没有成交就没有价格 |
| low | float64 | **未成交为空**：没有成交就没有价格 |
| close | float64 | **未成交为空**：没有成交就没有价格 |
| settle | float64 | 结算价。期货为正数；期权到期当天虚值合约按交易所文件存 **0**（真实价格，不是缺失），极少数到期合约文件里没有结算价时为空 |
| pre_settle | float64 | 前结算价，口径同 `settle` |
| volume | int64 | 手，**单边**。上期所/能源/大商所/郑商所 2020-01-01 前按双边统计，已折半（双边值必为偶数，出现奇数则拒收） |
| amount | float64 | 元（交易所发布万元，×10⁴；同样单边） |
| open_interest | int64 | 持仓，单边 |
| oi_change | int64 | 持仓变化，单边 |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### option_bars

期权逐合约日线，与 `futures_bars` 同源同口径，另有期权字段。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 规范符号：期货 `CU2511.SHF` / `TA2601.CZC` / `IF2512.CFE`；期权 `IO2512C4000.CFE`（标的 + 月份 + C/P + 行权价） |
| exchange | string | `SHF` / `INE` / `DCE` / `CZC` / `GFE` / `CFE` |
| exchange_code | string | 交易所原始代码（`cu2511`、`TA601`、`IO2512-C-4000`） |
| product | string | 品种代码，大写 |
| underlying_symbol | string | 标的期货合约；中金所期权为指数（IO→`000300.SH`、MO→`000852.SH`、HO→`000016.SH`） |
| option_type | string | `C` / `P` |
| strike | float64 | 行权价（报价单位） |
| trade_date | date | 交易日；夜盘归下一交易日（交易所口径） |
| open | float64 | **未成交为空**：没有成交就没有价格 |
| high | float64 | **未成交为空**：没有成交就没有价格 |
| low | float64 | **未成交为空**：没有成交就没有价格 |
| close | float64 | **未成交为空**：没有成交就没有价格 |
| settle | float64 | 结算价。期货为正数；期权到期当天虚值合约按交易所文件存 **0**（真实价格，不是缺失），极少数到期合约文件里没有结算价时为空 |
| pre_settle | float64 | 前结算价，口径同 `settle` |
| volume | int64 | 手，**单边**。上期所/能源/大商所/郑商所 2020-01-01 前按双边统计，已折半（双边值必为偶数，出现奇数则拒收） |
| amount | float64 | 元（交易所发布万元，×10⁴；同样单边） |
| open_interest | int64 | 持仓，单边 |
| oi_change | int64 | 持仓变化，单边 |
| exercise_volume | int64 | 行权量（中金所文件不提供，为空） |
| delta | float64 | **交易所发布值**；本湖重算的见 `option_greeks` |
| implied_vol | float64 | **交易所发布的** IV，小数 |
| series_implied_vol | float64 | 上期所/能源按到期系列发布的 IV（不分行权价），小数 |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

两个数据集主键都是 `(symbol, trade_date)`。分区：`trade_date`（futures_bars 按月、option_bars 按日）。
校验：期货结算价 > 0，期权结算价 ≥ 0；成交价 > 0；成交行可以只有收盘价（交割月、期转现），否则 OHLC 满足包络；期权 |delta| ≤ 1.0001（上期所深度实值认沽印成 −1.000001）。违反的行隔离，不拖垮整个交易日。
`required=false`，由 `[futures]` 开启。

#### futures_contracts

期货合约表，单文件 merge，主键 `symbol`，由 `futures_bars` 重建。期权合约见 `option_contracts`，两表共有列口径相同。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 规范符号：期货 `CU2511.SHF` / `TA2601.CZC` / `IF2512.CFE`；期权 `IO2512C4000.CFE`（标的 + 月份 + C/P + 行权价） |
| exchange | string | `SHF` / `INE` / `DCE` / `CZC` / `GFE` / `CFE` |
| exchange_code | string | 交易所原始代码（`cu2511`、`TA601`、`IO2512-C-4000`） |
| product | string | 品种代码，大写 |
| product_name | string | 品种中文名，来自 `domain/futures_products.py`（带生效日期）；未知品种为空并产生审计 finding |
| delivery_month | date | 交割月（当月 1 日） |
| list_date | date | 上市日，见 `dates_basis` |
| last_trade_date | date | 最后交易日，见 `dates_basis` |
| multiplier | float64 | 合约乘数，来自 `domain/futures_products.py`（带生效日期）；未知品种为空并产生审计 finding |
| tick_size | float64 | 最小变动价位，来自 `domain/futures_products.py`（带生效日期）；未知品种为空并产生审计 finding |
| quote_unit | string | 报价单位，来自 `domain/futures_products.py`（带生效日期）；未知品种为空并产生审计 finding |
| dates_basis | string | `exchange`：交易所参考文件给出；`observed` / `observed_truncated` / `vendor_observed` / `open`：仅描述观测证据；无权威参考的上市/最后交易日为空，观测边界另存 first_seen_date/last_seen_date |
| first_seen_date | date | 湖里首次出现的交易日 |
| last_seen_date | date | 湖里最后出现的交易日 |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### option_contracts

期权合约表，单文件 merge，主键 `symbol`，由 `option_bars` 重建。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 规范符号：期货 `CU2511.SHF` / `TA2601.CZC` / `IF2512.CFE`；期权 `IO2512C4000.CFE`（标的 + 月份 + C/P + 行权价） |
| exchange | string | `SHF` / `INE` / `DCE` / `CZC` / `GFE` / `CFE` |
| exchange_code | string | 交易所原始代码（`cu2511`、`TA601`、`IO2512-C-4000`） |
| product | string | 品种代码，大写 |
| product_name | string | 品种中文名，来自 `domain/futures_products.py`（带生效日期）；未知品种为空并产生审计 finding |
| underlying_symbol | string | 标的期货合约；中金所期权为指数（IO→`000300.SH`、MO→`000852.SH`、HO→`000016.SH`） |
| underlying_kind | string | `future` / `index`（中金所指数期权） |
| option_type | string | `C` / `P` |
| strike | float64 | 行权价（报价单位） |
| exercise_style | string | `american` / `european`，来自 `domain/futures_products.py`（带生效日期）；未知品种为空并产生审计 finding |
| expiry_month | date | 兼容名称：标的合约月份（当月 1 日），不是实际到期月；真实到期用 expiry_date |
| list_date | date | 上市日，见 `dates_basis` |
| expiry_date | date | 到期日，见 `dates_basis` |
| multiplier | float64 | 合约乘数，来自 `domain/futures_products.py`（带生效日期）；未知品种为空并产生审计 finding |
| tick_size | float64 | 最小变动价位，来自 `domain/futures_products.py`（带生效日期）；未知品种为空并产生审计 finding |
| dates_basis | string | `exchange`：交易所参考文件给出；`observed` / `observed_truncated` / `vendor_observed` / `open`：仅描述观测证据；无权威参考的上市/到期日为空，不能由最后一根行情推断到期 |
| first_seen_date | date | 湖里首次出现的交易日 |
| last_seen_date | date | 湖里最后出现的交易日 |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### futures_continuous

主力 / 次主力连续合约（派生，`derive/futures_continuous.py`，规则 `oi_t-1_v2`）。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 品种，如 `CU.SHF`、`IF.CFE` |
| series | string | `main` / `second` |
| trade_date | date | 交易日 |
| contract_symbol | string | 当天所用的具体合约 |
| open | float64 | 该合约当天的原始行情 |
| high | float64 | 该合约当天的原始行情 |
| low | float64 | 该合约当天的原始行情 |
| close | float64 | 该合约当天的原始行情 |
| settle | float64 | 该合约当天的原始行情 |
| volume | int64 | 该合约当天的原始行情 |
| open_interest | int64 | 该合约当天的原始行情 |
| rolled | bool | 当天是否换月 |
| adj_ratio | float64 | 累计换月比例因子（缺换月价格或前一交易日后为 null）：原价 × `adj_ratio` 得到连续序列（最早的价格保持原样）；除以最新因子即为后向调整视图 |
| adj_diff | float64 | 累计换月差值因子（失效后为 null）：原价 + `adj_diff` 得到连续序列；减去最新因子即为后向调整视图 |
| roll_yield | float64 | 仅 main：ln(主力/次主力) ÷ 两者交割月间隔（年），正值为贴水结构（backwardation） |
| rule | string | `oi_t-1_v2` |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

换月只用 T-1 收盘的持仓决定，T 日本身的数据不参与；只向更远月份换；已知最后交易日的合约在其前 5 个自然日让位，未知的在进入交割月时让位。没有合法更远月份就缺该序列，不回退；缺失前一交易日不会用更早观测日代替。主键 `(symbol, series, trade_date)`，按月分区，每次由 futures_bars 全量重建。

#### option_greeks

本湖自己的期权隐含波动率与希腊字母（派生，`derive/option_greeks.py`）。交易所发布的 Delta/IV 原样留在 `option_bars`，这里是一套口径统一的重算。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 期权规范符号，同 `option_bars` |
| trade_date | date | 交易日 |
| underlying_symbol | string | 同 `option_bars` |
| underlying_price | float64 | 商品期权取同日标的期货结算价；中金所指数期权为看涨看跌平价倒推的远期 |
| forward_source | string | `future_settle` / `parity`（最接近平值的 3 个行权价取中位数） |
| time_to_expiry | float64 | 自然日 ÷ 365，到期当天计 1 天（该日不反解 IV，见 `status`） |
| rate | float64 | `shibor_3m`（小数）；湖里没有时用 2% |
| rate_source | string | `shibor_3m` / `fallback_constant` |
| model | string | `black76`（欧式）/ `baw`（美式，Barone-Adesi–Whaley，零持有成本）/ `unknown`（行权方式缺失，不计算） |
| iv | float64 | 用结算价反解，小数 |
| delta | float64 | 每单位标的价格变动 |
| gamma | float64 | 每单位标的价格变动 |
| vega | float64 | 对应波动率变动 1.00 |
| theta | float64 | 每年 |
| rho | float64 | 对应利率变动 1.00 |
| status | string | `ok`；否则说明原因：`expiry_day`（到期当天，结算价就是行权价值，没有时间价值可反解）、`below_intrinsic`（结算价低于模型下界，常见于深度实值：广期所向下取整到网格、差 1 个最小变动价位，中金所深度实值认沽与平价远期不一致）、`above_bound`、`no_underlying`、`no_expiry`、`no_exercise_style`、`no_price` |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

主键 `(symbol, trade_date)`，按日分区。保存行情、合约、利率、模型代码与输出内容指纹；任一依赖改变、收据缺失或结果过旧均触发重算。`--start/--end` 指定窗口，`--full` 强制全量；局部重算不把其他日期错误标为已更新，也不回拨水位。详见 [衍生品研究指南](../query/guide.md#intraday-and-derivatives)。

#### commodity_bars

国内商品期货**主力连续**日 K（新浪主连；2026-08 之前的行来自东财）+ 窄口径外盘（新浪 COMEX 金 ``GC0.CMX``）。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 国内 `{根}0.{交易所}`（如 `AU0.SHF`）；外盘 `GC0.CMX`（COMEX 金连续） |
| name | string | 合约中文名 |
| exchange | string | `SHF` / `DCE` / `CZC` / `INE` / `GFE` / `CMX` |
| trade_date | date | 源交易所会话日（外盘为 COMEX 日历；与 A 股对齐在研究侧 as-of） |
| open | float64 |  |
| high | float64 |  |
| low | float64 |  |
| close | float64 |  |
| volume | int64 | 手（新浪外盘常为 0） |
| amount | float64 | 成交额（新浪不提供，为空；只有 2026-08 之前的东财行有值） |
| open_interest | float64 | 可空 |
| source | string | 溯源（`eastmoney` / `sina`） |
| data_version | string | 溯源（`eastmoney` / `sina`） |
| fetched_at | timestamp | 溯源（`eastmoney` / `sina`） |

主键：`(symbol, trade_date)`。分区：`trade_date`。

日更：`macro_risk` 组。历史：`cne backfill commodity_bars [--start 2020-01-01 --end …]`。

`required=false`。外盘 v1 **仅黄金**；不进 A 股回测引擎。

#### corporate_actions

| 列 | 类型 | 说明 |
|--------|------|-------|
| payment_date | date | 可空；来源报告的现金到账日，不早于 `ex_date`；未知不以除权日代替 |
| payment_source | string | 可空；到账日证据：`issuer_notice:…`（发行人公告）或 `baostock:dividPayDate`；合并时证据等级优先于抓取新旧 |
| symbol | string |  |
| ex_date | date |  |
| action_type | string | cash_dividend/bonus/transfer/allotment/unit_split/reorg_transfer/exchange_reference |
| cash_dividend | float64 | **每股**（元，税前） |
| bonus_ratio | float64 | **每股**（送股：每持有 1 股送出股数） |
| transfer_ratio | float64 | **每股**（转股：每持有 1 股转增股数） |
| split_factor | float64 | 份额拆分/合并：新份额 ÷ 原份额；中性值 1 |
| allotment_ratio | float64 | **每股**（配股：每持有 1 股可配股数），可空 |
| allotment_price | float64 | 配股价（元/股），**不是**比率，可空 |
| reference_price | float64 | 仅 `reorg_transfer` 和 `exchange_reference`：除权（息）参考价（元/股）；其他类型必须为空 |
| source | string | `<来源>_redated`：来源记录的日期差几天，修复按两家复权因子同日跳变挪到了跳变那天；原日期记在该次修订的元数据 `moved_rows` |
| data_version | string |  |
| fetched_at | timestamp |  |

> **单位契约（每股）。** 所有比率/金额均相对于「持有 1 股」，
> 不是通达信（`xdxr`）/东财常见的「每 10 股」口径。Adapter 在入 staging 前
> 把源侧「每 10 股」数值除以 10（例如「10 派 8.5 元」→ 0.85，「10 送 8 股」→ 0.8，
> 「10 转 4 股」→ 0.4，「10 配 3 股」→ 0.3）。通达信这些数是单精度浮点，除以 10 之前先四舍五入到 6 位小数（尾巴不超过 4e-8）；配股价和份额折算比例同样收到 6 位小数，但不除以 10。下游按真实持股统一核算，无需再除 10：
> `shares_after = shares × (1 + bonus_ratio + transfer_ratio) × split_factor`，
> `cash = shares × cash_dividend`。`allotment_price` 是每股价格而非比率，不做除 10。
> `cash_dividend` 是方案公告的每股派现。公司持有回购专户股份时，交易所按总股本折算的「虚拟分派」计算除权参考价，比公告金额小，复权因子的跳变会相应略小。
> 注意：TDX `xdxr` 不拆分送/转，会把送转合计写入 `bonus_ratio`（`transfer_ratio=0`）；
> 总乘数正确，但送/转拆分仅在东财日更路径可区分。东财一条同时包含派息、送股、
> 转增的方案会拆成多条 `(symbol, ex_date, action_type)` 记录，避免单一 `action_type`
> 把其它分配分量置零。

`unit_split` 单独表达基金份额拆分或合并：1 份变 3 份记 `split_factor=3`，
10 份合为 1 份记 `0.1`，不假称送股或转增。旧记录缺失/空的 `split_factor` 按 1 解释；
新拆分记录必须给出明确、有限、正且不等于 1 的比例。复权核验把拆分乘数纳入除权
参考价计算；彼此冲突的拆分比例不能靠取最大值自动解决。拆分日期须为交易除权生效日，
不能混用权益登记日或公告日期。此字段不代表金额，不应用“每 10 股除以 10”的换算。

`reorg_transfer` 表达破产重整中的资本公积金转增：`transfer_ratio` 仍是每持有 1 股转增的股数，
按上式核算持股；但转增股份多数分给债权人和重整投资人，除权价不按 `1 + transfer_ratio` 计算，
而由发行人按交易所规则公布的除权（息）参考价决定。复权核验对这类记录使用
`前收盘 ÷ reference_price` 作为当日台阶，不再套用送转公式。`reference_price` 缺失、非正，
或出现在其他类型上，写入时即被拒绝。

`exchange_reference` 不带任何分红送转条款，只记录交易所在除权日公布的前收盘（即除权除息参考价）。当某个除权日已记录的条款算出的台阶与交易所前收盘不符时，用它把台阶定为 `前一交易日收盘 ÷ reference_price`。目前由 Tushare 日线的 `pre_close` 取证（`source=tushare`）。

#### adj_factors

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date |  |
| adjust_type | string | qfq/hfq |
| factor | float64 | 累计因子；qfq：`1/sina_qfq_factor`，hfq：`sina_hfq_factor` |
| source | string | sina（默认） |
| data_version | string |  |
| fetched_at | timestamp |  |

#### financial_statement_items

时点（PIT）查询在读侧 **必须** 过滤 `announce_date <= as_of`
（`load(..., as_of=)`）；切勿仅按 `report_period` 对齐基本面。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| report_period | string | 如 ``2024Q1`` |
| statement_type | string | income / balance / cashflow / indicator |
| item_code | string | 全部科目见[财务报表科目](financial-items.md)；原有 30 项见下表 |
| item_value | float64 | 金额单位人民币元；比率类为百分数；每股类为元/股 |
| announce_date | date | **PIT 轴** — 首次披露日（取自业绩报表 `RPT_LICO_FN_CPD`；F10 行取 `NOTICE_DATE`；两者把旧报告期标成次年报告日时，取财报预约披露表或同一份报告其他报表的日期，都没有时保留较晚的日期）。F10 观测到数值变化时，新版本的日期是观测日 |
| consolidation | string | `consolidated`（合并报表）或 `parent`（母公司报表）；目前只采合并报表。空值是 schema v2 之前写入的行，都是合并报表 |
| vintage_kind | string | 版本类型：`original` 首次披露、`correction` 更正公告、`restated_comparative` 后一期报告追溯调整的上期数、`observed_change` 观测到数值变化但没有对应公告、`reconstructed` 厂商回补；空值是 schema v2 之前写入的行 |
| evidence | int8 | 证据等级：3 原始公告解析，2 日常采集（观测时间精确），1 厂商回补（日期取首次披露，数值可能已重述），0 推算值。`pit_mode="strict"` 不接受 1 和 0；空值时按 `source` 判断，与 v2 之前相同 |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

**原有的 30 个 item_code**（按 `statement_type`；东方财富 F10 每日采集另写入约 470 个科目，见[财务报表科目](financial-items.md)）：

| statement_type | item_code |
|----------------|-----------|
| income | `revenue` `operating_cost` `operating_profit` `total_profit` `net_profit` `net_profit_deducted` `income_tax` `sale_expense` `manage_expense` `finance_expense` |
| balance | `total_assets` `total_equity` `total_liabilities` `inventory` `accounts_receivable` `monetary_funds` `fixed_assets` |
| cashflow | `net_cash_operate` `net_cash_invest` `net_cash_finance` `capex` `end_cash` |
| indicator | `roe` `eps` `eps_deducted` `bps` `gross_margin` `ocf_per_share` `revenue_yoy` `net_profit_yoy` |

口径提醒：

- `total_equity` 是**股东权益合计**（含少数股东权益），不是归母净资产；做 B/P 时注意分子口径，
  或改用 `bps`（每股净资产）× 股本。
- `capex` 取「购建固定资产、无形资产和其他长期资产支付的现金」，是代理量而非严格资本开支。
- **回填值是修订后的**：东财只提供某期财务数据的*当前*版本。回填拿到的是修订值，
  但配的是首次披露日，因此注册表将 `financial_statement_items` 标为
  `pit_quality="reconstructed"`（旧别名 `pit_grade="partial"`），而不是严格 PIT。
  `load(..., pit_mode="strict")` 会拒绝这类行；`pit_mode="best_effort"` 可以读取，
  但必须检查返回的 `pit_is_exact` / `pit_quality`。只有逐日累积、同时保存真实
  `available_at`/`observed_at` 的版本才可称为严格 PIT。
- **历史深度**：`cne backfill financial_statement_items` 默认走东财报告期自 **2001** 起
  （可用 `--start` / `--end` 分块）；不走 baostock。盘上实际起点见 `list_datasets().coverage_start`。

#### fund_flow

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date |  |
| main_net_inflow | float64 | 人民币 |
| super_large_net_inflow | float64 |  |
| large_net_inflow | float64 |  |
| medium_net_inflow | float64 |  |
| small_net_inflow | float64 |  |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### fund_flow_ths

同花顺个股资金流，在东方财富取不到 `fund_flow` 时写入（`steps/fund_flow_ths.py`）。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date | 同花顺页面不带日期，按收盘后到下一交易日开盘前所描述的交易日盖戳 |
| inflow | float64 | 流入资金，元（4 位有效数字） |
| outflow | float64 | 流出资金，元 |
| net_inflow | float64 | 净额 = 流入 − 流出，元；**不是**东财的主力净流入 |
| amount | float64 | 成交额，元 |
| change_pct | float64 | 涨跌幅，% |
| turnover_pct | float64 | 换手率，% |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### margin_trading

交易所来源分别采集沪、深两市。单个交易所暂未提供数据或后续分页失败时，已校验的数据仍可发布，但该日期标记为部分覆盖并保留补数缺口；完整重试发布后清除缺口。东财来源也检查两市覆盖，单市场响应不会视为完整日期。上交所未提供的 `short_balance` 保持为空。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date |  |
| margin_balance | float64 |  |
| margin_buy | float64 |  |
| short_balance | float64 |  |
| short_sell_volume | float64 |  |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### etf_shares

沪深 ETF 每日总份额，来自两家交易所的基金规模表，含上交所单列的交易型货币基金。沪市从 2012-01-04 起，深市从 2016-12-28 起。

- **次日才能用**：这是当日清算后的数字，深交所的最终版要到下一个工作日早上才发布，所以每个交易日的份额由下一次日更补入。回测里请从下一个交易日起使用。沪深都发布最终版后才写入当天，不存深交所当晚的参考版。
- **未复权**：份额拆分、合并会让数字跳变，不等于申购赎回。跳变出现在除权日的**前一个交易日**，价格则到除权日才调整，所以这一天的「份额 × 收盘价」会偏差一个拆分比例，算规模和净申购时要按 `corporate_actions` 的 `unit_split` 处理。
- **照交易所原数保存**：个别小基金会出现某天翻倍、次日恢复的数字，个别日期也会缺几只基金（如 2025-05-19 深市少约 20 只），交易所就是这样发布的。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date | 份额所属交易日 |
| total_shares | float64 | 总份额，份（上交所原表为万份，已换算） |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### northbound_holdings

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date |  |
| channel | string | 沪/深股通 |
| holding_shares | float64 |  |
| holding_mv | float64 |  |
| holding_ratio | float64 |  |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### northbound_flows

| 列 | 类型 | 说明 |
|--------|------|-------|
| trade_date | date |  |
| channel | string | SH / SZ |
| net_buy | float64 |  |
| buy_amount | float64 |  |
| sell_amount | float64 |  |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### valuation_metrics

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date |  |
| pe_ttm | float64 | 滚动十二个月市盈率（TTM）；历史上来自东方财富 push2 的行为空 |
| pb | float64 |  |
| ps_ttm | float64 |  |
| total_mv | float64 | 元；口径见 `total_mv_basis` |
| float_mv | float64 | 元；口径见 `float_mv_basis` |
| pe_dynamic | float64 | 动态市盈率（最新一期年化，历史 push2 行的 `f9`）；与 `pe_ttm` 口径不同，不可混用 |
| total_mv_basis | string | `vendor_reported`、`close_x_share_structure`（收盘价 × 当日有效总股本）或 `close_x_year_end_shares_estimate`（收盘价 × 上一年末总股本，估算）；旧行可空 |
| float_mv_basis | string | `vendor_reported`、`close_x_turn_implied_shares`（收盘价 × 换手率反推流通股）或 `close_x_turn_implied_shares_repaired`（由旧成交均价口径按收盘价/均价换算）或 `vwap_x_turn_implied_shares`（旧成交均价口径，无一致行情可换算）；旧行可空 |
| shares_as_of | date | 计算总市值所用股本的生效或统计日期；供应商报告值为空 |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### sector_members

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| sector_code | string |  |
| sector_name | string |  |
| as_of_date | date | 快照日 |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### announcement_index

PIT 查询过滤 `announce_date <= as_of`。

| 列 | 类型 | 说明 |
|--------|------|-------|
| announcement_id | string | 主键 |
| symbol | string |  |
| title | string |  |
| announce_date | date | **PIT 轴** |
| category | string |  |
| url | string |  |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### earnings_disclosure_schedule

预约披露时间表（EM datacenter `RPT_PUBLIC_BS_APPOIN`，镜像沪深交易所披露日历）。
现值语义、非 PIT：预约变更覆盖 `scheduled_date`，`first_scheduled_date` 保留首次预约，
`actual_date` 实际披露后回填（此前为 null）。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| report_period | string | 如 ``2026Q2``（分区键） |
| scheduled_date | date | 当前有效预约披露日 |
| first_scheduled_date | date | 首次预约披露日 |
| actual_date | date | 实际披露日，未披露为 null |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### dragon_tiger

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date |  |
| reason | string |  |
| buy_amount | float64 |  |
| sell_amount | float64 |  |
| net_amount | float64 |  |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### block_trades

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date |  |
| price | float64 | 元/股 |
| volume | float64 | **万股**（东财原表口径，交易所备用源同样保留） |
| amount | float64 | **万元** |
| premium_ratio | float64 | 相对收盘价折溢价 |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### index_constituents

每日取官网成分的指数：上证指数、上证 50、沪深 300、科创 50、中证 100、中证 500、中证 800、中证 1000（中证指数公司）和深证成指、创业板指（国证）。官网取不到时用东方财富的当日成分。

| 列 | 类型 | 说明 |
|--------|------|-------|
| index_symbol | string | 如 ``000300.SH`` |
| symbol | string | 成分股 |
| as_of_date | date | 快照 / 调样日 |
| weight | float64 | 权重比例，可空；东财与国证调样史缺失时写 null；官方权重文件百分数转比例，总和约 1 |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### industry_members

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| classification_system | string | 如 ``sw``、``eastmoney`` |
| industry_code | string | 三级（末级）行业代码；`data_version=v1` 的东财行见下文 |
| industry_name | string | 三级行业名称；申万行等于代码 |
| l1_code | string | 一级行业代码，可为空 |
| l1_name | string | 一级行业名称，可为空 |
| l2_code | string | 二级行业代码，可为空 |
| l2_name | string | 二级行业名称，可为空 |
| l3_code | string | 三级行业代码，可为空 |
| l3_name | string | 三级行业名称，可为空 |
| as_of_date | date | 分类快照日 |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

每只证券每个分类体系每个快照日一行。东财数据中心把每只股票同时列在一、二、三级三个行业板块下，且不标层级：
板块越大层级越高；一级只有一个下级时两者成员相同，靠名称后缀（`Ⅱ`/`Ⅲ`）区分。
申万行只有六位三级代码，一、二级代码由它补零得到（`480101` → `480100` → `480000`），申万文件不发布名称，名称列为空。

`data_version=v1`（0.20 之前写入）的东财行只保存了三个板块中的一个，由来源分页顺序决定，层级逐日不定。
`cne migrate` 的 `industry-levels` 为这些行补上所存板块本身及其上级的层级列，下级保持为空，`industry_code` 不改；
按层级统计请读 `l1_*`..`l3_*`，不要读这些行的 `industry_code`。

行业代码本身不是身份：申万 2021-07-30 换代时复用了旧代码字符串。SQL 视图 `industry_taxonomy` 把每个行业写成
`industry_id = 体系:版本:代码`（如 `sw:2014:480101`、`sw:2021:480101`、`eastmoney:board:1279`），
含层级、名称、上级 `parent_id`、首末出现的快照日和最大成员数；申万版本按快照日判定。
视图 `industry_crosswalk` 在两边都有完整快照的每一天比较申万与东财同层级行业的成员，给出每对行业的重叠证据和关系
（`equivalent`、`left_within_right`、`right_within_left`、`partial`）；只是证据，不合并身份。
两者都在读取时由 `industry_members` 算出，跟随读取方固定的快照，例如 `cne query --sql "SELECT * FROM industry_taxonomy"`。

#### macro_indicators

长表：一行是一个指标在一个观测日的值，按 `indicator_id` 筛选。全部指标如下（起点是来源端最早的值，不代表本地湖已回填到那一天）。

| indicator_id | 含义 | 单位 | 频率 | 来源 | 起点 |
|---|---|---|---|---|---|
| `shibor_on`、`shibor_1w`、`shibor_2w`、`shibor_1m`、`shibor_3m`、`shibor_6m`、`shibor_9m`、`shibor_1y` | Shibor 隔夜至 1 年八个期限 | % | daily | eastmoney | 2006-10-08 |
| `cnbond_yield_10y` | 中国 10 年期国债收益率 | % | daily | eastmoney | 2002-01-04 |
| `usbond_yield_10y` | 美国 10 年期国债收益率（同一报表） | % | daily | eastmoney | — |
| `usdcnh` | 美元兑离岸人民币，新浪外汇日 K 收盘 | 人民币/美元 | daily | sina | 2014-11-07 |
| `usdcny` | 美元兑在岸人民币即期，新浪外汇日 K 收盘：夜盘结束时的最后成交价（2023 年起为次日 03:00，之前为 23:30），不是 CFETS 16:30 官方收盘价 | 人民币/美元 | daily | sina | 1994-08-30 |
| `dxy` | 美元指数，新浪日 K 收盘 | 指数 | daily | sina | 1985-11-08 |
| `cny_central_parity_usd`、`_eur`、`_jpy`、`_hkd` | 人民币汇率中间价（CFETS 每日 9:15 公布，取自外管局），按 1 单位外币折算 | 人民币/外币 | daily | safe | 1994-01-03；欧元 2002-04-02 |
| `lpr_1y`、`lpr_5y` | 贷款市场报价利率；`obs_date` 是公布日 | % | monthly | eastmoney | 2019-08-20 |
| `cpi_yoy` | 全国 CPI 同比 | % | monthly | eastmoney | — |
| `ppi_yoy` | PPI 同比 | % | monthly | eastmoney | — |
| `m1_yoy`、`m2_yoy` | M1、M2 同比 | % | monthly | eastmoney | — |
| `pmi_manufacturing` | 制造业 PMI | 指数 | monthly | eastmoney | — |
| `social_financing` | 社会融资规模当月增量 | 亿元 | monthly | pboc | — |
| `household_deposits` | 住户存款余额（人行《金融机构人民币信贷收支表》） | 亿元 | monthly | pboc | 2015-01 |
| `rmb_loans_new` | 新增人民币贷款（当月增量） | 亿元 | monthly | eastmoney | 2008-01 |
| `fx_reserves`、`gold_reserves` | 外汇储备、黄金储备 | 亿美元 | monthly | eastmoney | 2008-01；黄金 2015-06 |
| `rrr_large`、`rrr_small` | 大型、中小型金融机构存款准备金率（调整后）；`obs_date` 是生效日，两次调整之间没有行 | % | event | eastmoney | 2007-01-15 |

除 LPR 外，月度指标的 `obs_date` 是所属月份的月末，不是公布日；做时点研究时需自行加上发布滞后。

| 列 | 类型 | 说明 |
|--------|------|-------|
| indicator_id | string | 见上表 |
| obs_date | date | 观测 / 发布日 |
| value | float64 |  |
| frequency | string | ``daily`` / ``monthly`` / ``event``（只在调整生效日有值） |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### market_breadth

由已发布的 ``daily_bars`` 相对前一交易日计算。日更的 `core` 组在复权因子之后计算，补上还没算的交易日，并重算最近 45 天里输入有变化的日子。

涨跌以交易所前收为准：用当天日线的 ``pre_close``，没有时用前一日收盘价按 ``adj_factors`` 的当日变动折算，除权日因此按除权参考价计算。``limit_up_count``、``limit_down_count`` 统计收盘价等于涨跌停价的股票，涨跌停价按板块、日期和风险警示状态计算；收盘价超出涨跌停价说明当天不设限（新股前几日、退市整理首日），不计入。未完成股改的 S 股按 10% 计算，实际为 5%。

``data_version=v2`` 是以上口径；`v1` 的行按较早的口径统计，数值不可与 `v2` 混用。`cne derive market_breadth` 把更早的日子一并重算为 `v2`。

| 列 | 类型 | 说明 |
|--------|------|-------|
| trade_date | date |  |
| metric_id | string | ``advance_count``、``decline_count``、``limit_up_count`` 等 |
| value | float64 |  |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### share_unlock_schedule

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| unlock_date | date | 计划解禁日 |
| unlock_shares | float64 |  |
| unlock_ratio | float64 | 占流通/总股本比例（依源） |
| unlock_type | string | 如 IPO 限售、定向增发 |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### regulatory_events

| 列 | 类型 | 说明 |
|--------|------|-------|
| event_id | string | 主键 |
| symbol | string |  |
| event_date | date | 公告日 |
| event_type | string | ``penalty``、``investigation``、``regulatory_letter`` 等 |
| title | string |  |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### institutional_holdings

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| holder_type | string | ``fund``、``qfii``、``social_security`` 等 |
| report_period | string | 如 ``2024Q1`` |
| holding_shares | float64 | 持股数量或家数（依源） |
| holding_ratio | float64 | 占流通/总股本百分比 |
| holding_mv | float64 | 市值 |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### analyst_consensus

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| forecast_date | date | 发布 / 更新日期 |
| forecast_year | int64 | 目标财年 |
| eps_forecast | float64 | 一致预期 EPS |
| pe_forecast | float64 | 隐含 PE |
| target_price | float64 | 平均目标价 |
| rating | string | 如 买入/增持 |
| analyst_count | int64 | 覆盖机构数 |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### sentiment_scores

双通道：``announcement_keywords``（公告标题）与 ``stock_news_nlp``（东财个股新闻 + 关键词/SnowNLP）。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date |  |
| score_channel | string | 主键维度；``announcement_keywords`` / ``stock_news_nlp`` |
| sentiment_score | float64 | [-1, 1] |
| headline_count | int64 | 计入评分的标题数 |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### stock_news（按需缓存） {#stock_news}

缓存 JSON：``meta/on_demand/stock_news/{symbol}.json``；经 ``cne query --dataset stock_news --symbol`` 拉取。

| 字段 | 类型 | 说明 |
|-------|------|-------|
| symbol | string | |
| items[].news_id | string | |
| items[].title | string | |
| items[].publish_time | string | |
| items[].publish_date | string | 可解析时为 ISO 日期 |
| items[].sentiment_score | float64 | 单条 NLP 分 |
| items[].sentiment_method | string | ``keyword`` / ``snownlp`` / ``keyword+snownlp`` |
| aggregate_sentiment | float64 | 条目分数均值 |
| headline_count | int64 | |
| source / data_version / fetched_at | | 溯源 |

#### share_structure

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| change_date | date |  |
| total_shares | float64 |  |
| float_shares | float64 |  |
| restricted_shares | float64 |  |
| float_a_shares | float64 |  |
| free_float_shares | float64 |  |
| change_reason | string |  |
| announce_date | date |  |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### shareholder_counts

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| count_date | date |  |
| holder_count | float64 |  |
| holder_count_change_pct | float64 |  |
| avg_float_shares | float64 |  |
| avg_holding_value | float64 |  |
| announce_date | date |  |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### top_holders

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| record_date | date |  |
| holder_scope | string |  |
| holder_rank | int32 |  |
| holder_name | string |  |
| holding_shares | float64 |  |
| holding_pct | float64 |  |
| is_institution | bool |  |
| holder_type | string |  |
| announce_date | date |  |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### industry_index

| 列 | 类型 | 说明 |
|--------|------|-------|
| trade_date | date |  |
| industry_code | string |  |
| level | string |  |
| weighting | string |  |
| ret | float64 |  |
| n_members | int64 |  |
| n_priced | int64 |  |
| n_excluded | int64 |  |
| amount | float64 |  |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### hot_rank

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date |  |
| rank | int64 |  |
| rank_change | int64 |  |
| hist_rank | int64 |  |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### sector_bars

| 列 | 类型 | 说明 |
|--------|------|-------|
| sector_code | string |  |
| sector_name | string |  |
| board_type | string |  |
| trade_date | date |  |
| open | float64 |  |
| high | float64 |  |
| low | float64 |  |
| close | float64 |  |
| volume | int64 |  |
| amount | float64 |  |
| change_pct | float64 |  |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### sector_fund_flow

| 列 | 类型 | 说明 |
|--------|------|-------|
| sector_code | string |  |
| sector_name | string |  |
| board_type | string |  |
| trade_date | date |  |
| main_net_inflow | float64 |  |
| change_pct | float64 |  |
| turnover_pct | float64 |  |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### sector_fund_flow_ths

同花顺行业与概念板块资金流，`sector_fund_flow` 停止日更后的日常来源；板块分类是同花顺的，和东财板块代码不对应。

| 列 | 类型 | 说明 |
|--------|------|-------|
| sector_code | string | 同花顺板块代码（行业 881xxx；概念取自详情页链接） |
| sector_name | string |  |
| board_type | string | industry / concept |
| trade_date | date | 同 fund_flow_ths |
| sector_index | float64 | 板块指数点位 |
| change_pct | float64 | 涨跌幅，% |
| inflow | float64 | 流入资金，元（页面单位亿，精确到 0.01） |
| outflow | float64 | 流出资金，元 |
| net_inflow | float64 | 净额，元 |
| company_count | int64 | 公司家数 |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### news_headlines

| 列 | 类型 | 说明 |
|--------|------|-------|
| news_id | string |  |
| publish_date | date |  |
| publish_time | string |  |
| title | string |  |
| summary | string |  |
| related_symbols | string |  |
| channel | string |  |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### flash_news_wire

| 列 | 类型 | 说明 |
|--------|------|-------|
| wire_id | string |  |
| wire_source | string |  |
| item_hash | string |  |
| publish_date | date |  |
| publish_time | string |  |
| title | string |  |
| summary | string |  |
| related_symbols | string |  |
| importance | int8 |  |
| channel | string |  |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### economic_calendar

| 列 | 类型 | 说明 |
|--------|------|-------|
| event_id | string |  |
| indicator_code | string |  |
| event_date | date |  |
| event_time | string |  |
| country | string |  |
| indicator | string |  |
| importance | int8 |  |
| forecast | float64 |  |
| previous | float64 |  |
| actual | float64 |  |
| unit | string |  |
| withdrawn | bool |  |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### delisting_events

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| first_trade_date | date |  |
| last_trade_date | date |  |
| ending_pattern | string |  |
| final_close | float64 |  |
| halt_gap_days | int64 |  |
| worst_final_return | float64 |  |
| final_window_return | float64 |  |
| bars | int64 |  |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### economic_events

| 列 | 类型 | 说明 |
|--------|------|-------|
| event_id | string |  |
| event_date | date |  |
| event_time | string |  |
| time_status | string |  |
| country | string |  |
| importance | int8 |  |
| people | string |  |
| content | string |  |
| withdrawn | bool |  |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### market_holidays

| 列 | 类型 | 说明 |
|--------|------|-------|
| holiday_id | string |  |
| holiday_date | date |  |
| country | string |  |
| exchange | string |  |
| name | string |  |
| note | string |  |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### broker_forecasts

Tushare `report_rc` 卖方盈利预测，需在 `[sources.tushare]` 配置自己的 Tushare 令牌。一份研报 × 一个预测财年一行；按 `report_date` 可重建任一历史日期已知的一致预期。

| 列 | 类型 | 说明 |
|--------|------|-------|
| forecast_id | string | 主键；源字段整行哈希（研报没有自带 ID） |
| symbol | string |  |
| report_date | date | 研报发布日；可用日 |
| fiscal_year | int16 | 预测财年，由 quarter 取年 |
| name | string | 股票简称 |
| report_title | string | 研报标题 |
| report_type | string | 研报类型 |
| classify | string | 报告分类 |
| org_name | string | 券商 |
| author_name | string | 分析师 |
| quarter | string | 预测期，如 2024Q4 |
| rating | string | 评级，如 买入/增持 |
| op_rt | float64 | 营业收入，万元 |
| op_pr | float64 | 营业利润，万元 |
| tp | float64 | 利润总额，万元 |
| np | float64 | 净利润，万元 |
| eps | float64 | 每股收益，元 |
| pe | float64 | 市盈率 |
| rd | float64 | 股息率，% |
| roe | float64 | ROE，% |
| ev_ebitda | float64 | EV/EBITDA |
| max_price | float64 | 目标价上限，元 |
| min_price | float64 | 目标价下限，元 |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### name_history

Tushare `namechange` 证券名称史，需在 `[sources.tushare]` 配置自己的 Tushare 令牌。每个简称一行；ST 标记就是交易所给的简称前缀，所以停牌期间也有，派生停牌行的 `risk_warning` 优先取这里。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 代码变更过的证券记在新代码下 |
| name | string | 证券简称 |
| start_date | date | 该简称生效日；可用日 |
| end_date | date | 该简称最后一天；仍在用为空 |
| announce_date | date | 变更公告日；早年记录多为空 |
| change_reason | string | 源给出的变更原因（如 `*ST`、`撤销ST`、`其他`），原样保存 |
| risk_warning | bool | 简称带 ST/*ST 前缀（含 2005–2007 年的 S、G 前缀形式）；PT 不算 |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### limit_prices

涨停价、跌停价，每只股票每个交易日一行。日更用湖里的日线按交易所规则推算（`source = derived`），不需要令牌：前收盘价 × 板块涨跌幅，含风险警示、未股改和新股规则。配了 Tushare 令牌时，`cne backfill limit_prices` 读 `stk_limit`，从 2007-01-04 起；没有令牌时从 2020-08-24 起推算。

没有涨跌幅限制的日子沿用交易所的写法：涨停价是极大值（沪 99999.999、深 999999.999、京 99999.99），跌停价是 0.01（北交所为空）。包括新股上市初期（沪深 5 个交易日，北交所首日）和退市整理期首日。后者只能从成交价超出正常区间看出来。前收盘价不可靠的股票不写入。推算只覆盖当天有日线的股票。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 北交所旧代码记在 920 代码下 |
| trade_date | date | 交易日 |
| up_limit | float64 | 涨停价（元） |
| down_limit | float64 | 跌停价（元） |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### fund_flow_tushare

Tushare `moneyflow` 自算口径的个股资金流，需在 `[sources.tushare]` 配置自己的 Tushare 令牌。与 `fund_flow`（东财口径）不同，不混用。量为股，额为元。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 北交所旧代码记在 920 代码下 |
| trade_date | date | 交易日 |
| buy_small_volume | float64 | 小单买入量（股） |
| buy_small_amount | float64 | 小单买入额（元） |
| sell_small_volume | float64 | 小单卖出量（股） |
| sell_small_amount | float64 | 小单卖出额（元） |
| buy_medium_volume | float64 | 中单买入量（股） |
| buy_medium_amount | float64 | 中单买入额（元） |
| sell_medium_volume | float64 | 中单卖出量（股） |
| sell_medium_amount | float64 | 中单卖出额（元） |
| buy_large_volume | float64 | 大单买入量（股） |
| buy_large_amount | float64 | 大单买入额（元） |
| sell_large_volume | float64 | 大单卖出量（股） |
| sell_large_amount | float64 | 大单卖出额（元） |
| buy_xlarge_volume | float64 | 特大单买入量（股） |
| buy_xlarge_amount | float64 | 特大单买入额（元） |
| sell_xlarge_volume | float64 | 特大单卖出量（股） |
| sell_xlarge_amount | float64 | 特大单卖出额（元） |
| net_volume | float64 | 净流入量（股） |
| net_amount | float64 | 净流入额（元） |
| source | string | 溯源 |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### convertible_bonds

可转债条款，每只债一行，来自东方财富，不需要令牌。湖里已有的债只更新上市日、摘牌日、当前票面利率和转股价，其他字段只补空值；新发的债整行写入。东方财富不提供剩余规模、债券全称、暂停转股日、发行公告日和发行方式，也没有可交换债和定向发行的债；配了 Tushare 令牌时，`cne backfill convertible_bonds` 读 `cb_basic` + `cb_issue` 补齐这些。定向发行的债没有公开发行信息和上市日。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 债券代码，如 `113001.SH` |
| name | string | 债券简称 |
| full_name | string | 债券全称 |
| bond_type | string | `convertible`（可转债）或 `exchangeable`（可交换债） |
| stock_symbol | string | 正股代码 |
| exchange | string | `SH` / `SZ` |
| par_value | float64 | 面值（元） |
| issue_price | float64 | 发行价（元） |
| issue_size | float64 | 发行规模（元） |
| remaining_size | float64 | 剩余规模（元）；只在 Tushare 回填时更新 |
| term_years | float64 | 期限（年） |
| coupon_rate | float64 | 当前票面利率（%） |
| coupon_schedule | string | 分年票息条款，原文 |
| value_date | date | 起息日 |
| maturity_date | date | 到期日 |
| list_date | date | 上市日 |
| delist_date | date | 摘牌日 |
| conversion_start_date | date | 转股起始日 |
| conversion_end_date | date | 转股截止日 |
| conversion_stop_date | date | 暂停转股日 |
| first_conversion_price | float64 | 初始转股价（元/股） |
| conversion_price | float64 | 读取时的转股价（元/股），不是历史 |
| issue_announce_date | date | 发行公告日 |
| issue_method | string | 发行方式，原文 |
| subscription_date | date | 网上申购日 |
| holder_allotment_record_date | date | 老股东配售股权登记日 |
| source | string | 溯源（eastmoney、tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### convertible_bond_bars

Tushare `cb_daily` 可转债日线，2004-01-02 起；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。没有成交的交易日（`volume` 为 0）保留该行，`open`、`high`、`low`、`close` 为空；Tushare 用 0 表示没有价格，这些 0 一律存为空值，不当作价格。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 债券代码 |
| trade_date | date | 交易日 |
| open | float64 | 开盘价（元/百元面值） |
| high | float64 | 最高价 |
| low | float64 | 最低价 |
| close | float64 | 收盘价 |
| pre_close | float64 | 前收盘价 |
| volume | int64 | 成交量（张） |
| amount | float64 | 成交额（元） |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### holder_trades

Tushare `stk_holdertrade` 重要股东与高管增减持公告，2006 起；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。逐字重复的行只留一行。

| 列 | 类型 | 说明 |
|--------|------|-------|
| event_id | string | 全部字段的哈希 |
| symbol | string | 北交所旧代码记在 920 代码下 |
| ann_date | date | 公告日，可用日期 |
| holder_name | string | 股东名称 |
| holder_type | string | `company`（公司）、`individual`（个人）、`executive`（高管） |
| direction | string | `increase` / `decrease` |
| change_shares | float64 | 变动股数 |
| change_ratio | float64 | 变动占总股本比例（%） |
| after_shares | float64 | 变动后持股数 |
| after_ratio | float64 | 变动后持股比例（%） |
| avg_price | float64 | 成交均价（元/股） |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### share_repurchases

回购方案和进展公告。日更来自东方财富，不需要令牌。它对每个方案只保留最新状态，所以每个方案最多写预案、股东大会通过和最新一次进展三条；两次更新之间被覆盖的进展公告取不到。配了 Tushare 令牌时，`cne backfill share_repurchases` 读 `repurchase`，有 2005 年以来的逐条公告；东方财富的行不写入 Tushare 已覆盖的日期范围。

| 列 | 类型 | 说明 |
|--------|------|-------|
| event_id | string | 事件标识。Tushare 行是全部字段的哈希，东方财富行是方案、阶段和公告日的哈希 |
| symbol | string | 北交所旧代码记在 920 代码下 |
| ann_date | date | 公告日，可用日期 |
| progress_date | date | 进展截止日；东方财富行为空 |
| stage | string | `plan`、`approved`、`in_progress`、`completed`、`stopped` |
| expiry_date | date | 回购期限截止日；东方财富行为空 |
| shares | float64 | 已回购（或计划）股数；东方财富的预案和股东大会通过两类为空 |
| amount | float64 | 已回购（或计划，取上限）金额（元）；东方财富的股东大会通过一类为空 |
| price_high | float64 | 回购价格上限；进展和完成公告为已成交的最高价（元/股） |
| price_low | float64 | 回购价格下限；进展和完成公告为已成交的最低价（元/股） |
| source | string | 溯源（eastmoney、tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### pledge_stats

中国结算每周股权质押统计，2014-03-07 起，来自东方财富，不需要令牌。配了 Tushare 令牌时，回填读 `pledge_stat`。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 北交所旧代码记在 920 代码下 |
| end_date | date | 统计截止日，当周最后一个交易日 |
| pledge_count | int64 | 质押笔数 |
| unrestricted_pledged_shares | float64 | 无限售股质押数（股） |
| restricted_pledged_shares | float64 | 限售股质押数（股） |
| total_shares | float64 | 总股本（股）；东方财富行为空 |
| pledge_ratio | float64 | 质押比例（%） |
| source | string | 溯源（eastmoney、tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### chip_distribution

Tushare `cyq_perf` 筹码分布估计，2018-01-02 起；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。Tushare 的模型结果，不是交易所数据。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 北交所旧代码记在 920 代码下 |
| trade_date | date | 交易日 |
| history_low | float64 | 历史最低价（元） |
| history_high | float64 | 历史最高价（元） |
| cost_5pct | float64 | 5 分位成本（元） |
| cost_15pct | float64 | 15 分位成本（元） |
| cost_50pct | float64 | 50 分位成本（元） |
| cost_85pct | float64 | 85 分位成本（元） |
| cost_95pct | float64 | 95 分位成本（元） |
| cost_mean | float64 | 加权平均成本（元） |
| winner_rate | float64 | 获利比例：成本低于收盘价的筹码占比（%） |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### northbound_top10

Tushare `hsgt_top10` 沪深股通每日十大成交股，2014-11-17 起；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| trade_date | date | 交易日 |
| channel | string | `sh_connect`（沪股通）/ `sz_connect`（深股通） |
| symbol | string | 股票代码 |
| rank | int64 | 名次 |
| close | float64 | 收盘价（元） |
| change | float64 | 涨跌幅（%） |
| amount | float64 | 成交额（元） |
| net_amount | float64 | 净买入额（元）；2024-08-16 后为空 |
| buy_amount | float64 | 买入额（元）；2024-08-16 后为空 |
| sell_amount | float64 | 卖出额（元）；2024-08-16 后为空 |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### limit_events

Tushare `limit_list_d` 涨跌停与炸板，2020-01-02 起；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 北交所旧代码记在 920 代码下 |
| trade_date | date | 交易日 |
| limit_type | string | `up`（涨停）/ `down`（跌停）/ `up_broken`（触及涨停后打开） |
| close | float64 | 收盘价（元） |
| pct_change | float64 | 涨跌幅（%） |
| amount | float64 | 成交额（元） |
| amount_at_limit | float64 | 板上成交额（元） |
| seal_amount | float64 | 封单金额（元） |
| float_market_cap | float64 | 流通市值（元） |
| total_market_cap | float64 | 总市值（元） |
| turnover_rate | float64 | 换手率（%） |
| first_limit_time | string | 首次封板时间 `HH:MM:SS` |
| last_limit_time | string | 最后封板时间 `HH:MM:SS` |
| open_count | int64 | 炸板次数 |
| consecutive_limits | int64 | 连板数 |
| recent_limit_ups | int64 | 近期涨停次数（源 `up_stat` 的 N） |
| recent_window_days | int64 | 统计天数（源 `up_stat` 的 T） |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### futures_member_positions

Tushare `fut_holding` 期货会员成交量与多空持仓排名，2010-01-04 起；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。不在某张榜上的会员，该榜三列为空。

| 列 | 类型 | 说明 |
|--------|------|-------|
| trade_date | date | 交易日 |
| exchange | string | SHF / INE / DCE / CZC / CFE / GFE |
| product | string | 品种代码 |
| symbol | string | 合约（`AG2606.SHF`）或品种（`AG.SHF`） |
| level | string | `contract` / `product` |
| member | string | 会员名称；全角括号改为半角 |
| volume | int64 | 成交量（手） |
| volume_change | int64 | 成交量增减（手） |
| long_open_interest | int64 | 持买单量（手） |
| long_change | int64 | 持买单增减（手） |
| short_open_interest | int64 | 持卖单量（手） |
| short_change | int64 | 持卖单增减（手） |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### earnings_forecasts

业绩预告中的归母净利润预测，来自东方财富，不需要令牌。配了 Tushare 令牌时，回填读 `forecast`，2004 起。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 北交所旧代码记在 920 代码下 |
| ann_date | date | 公告日 |
| period_end | date | 报告期末 |
| forecast_type | string | `increase`（预增）/ `slight_increase`（略增）/ `continued_profit`（续盈）/ `turnaround`（扭亏）/ `decrease`（预减）/ `slight_decrease`（略减）/ `first_loss`（首亏）/ `continued_loss`（续亏）/ `loss_narrowed`（减亏）/ `loss_widened`（增亏）/ `uncertain`（不确定）/ `other`（其他） |
| change_min_pct | float64 | 净利润变动幅度下限（%）；东方财富保留两位小数 |
| change_max_pct | float64 | 净利润变动幅度上限（%）；东方财富保留两位小数 |
| net_profit_min | float64 | 预计净利润下限（元） |
| net_profit_max | float64 | 预计净利润上限（元） |
| prior_net_profit | float64 | 上年同期归母净利润（元） |
| first_ann_date | date | 首次公告日；东方财富行为空 |
| summary | string | 业绩预告摘要 |
| change_reason | string | 业绩变动原因 |
| source | string | 溯源（eastmoney、tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### business_segments

Tushare `fina_mainbz_vip` 主营业务构成，2004 起；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 北交所旧代码记在 920 代码下 |
| period_end | date | 报告期末 |
| segment_type | string | `product`（产品）/ `region`（地区）/ `industry`（行业） |
| segment | string | 分部名称 |
| revenue | float64 | 主营业务收入（`currency` 单位） |
| cost | float64 | 主营业务成本 |
| gross_profit | float64 | 主营业务利润（收入减成本） |
| currency | string | 货币，几乎全为 CNY |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### investor_visits

Tushare `stk_surv` 机构调研，2021-08 起；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| event_id | string | 全部字段的哈希 |
| symbol | string | 股票代码 |
| visit_date | date | 调研日期 |
| visitor_org | string | 来访机构 |
| org_type | string | 机构类型（源原文） |
| visitors | string | 来访人员 |
| place | string | 接待地点 |
| method | string | 接待方式 |
| company_hosts | string | 公司接待人员 |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### hot_money_traders

Tushare `hm_list` 游资名录；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| trader | string | 游资名称 |
| description | string | 简介 |
| seats | string | 营业部（源原文） |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### hot_money_trades

Tushare `hm_detail` 游资每日交易，2022-08 起；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| trade_date | date | 交易日 |
| symbol | string | 代码；北交所旧代码记在 920 代码下 |
| trader | string | 游资名称 |
| seats | string | 营业部（源原文） |
| buy_amount | float64 | 买入额（元） |
| sell_amount | float64 | 卖出额（元） |
| net_amount | float64 | 净额（元） |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### convertible_bond_calls

Tushare `cb_call` 可转债赎回公告；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 代码；北交所旧代码记在 920 代码下 |
| ann_date | date | 公告日 |
| call_type | string | `forced`（强赎）/ `maturity`（到期赎回） |
| stage | string | `condition_met` / `reminder` / `not_calling` / `calling` / `maturity_redemption` |
| call_date | date | 赎回日 |
| call_price | float64 | 赎回价（含息，元/100 元面值） |
| call_price_after_tax | float64 | 税后赎回价 |
| call_volume | float64 | 赎回张数 |
| call_amount | float64 | 赎回金额（元） |
| record_date | date | 登记日 |
| payment_date | date | 兑付日 |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### convertible_bond_conversions

Tushare `cb_share` 可转债转股情况；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 代码；北交所旧代码记在 920 代码下 |
| end_date | date | 截止日 |
| publish_date | date | 公告日 |
| issue_size | float64 | 发行规模（元） |
| first_conversion_price | float64 | 初始转股价（元） |
| conversion_price | float64 | 当期转股价（元） |
| converted_amount | float64 | 本期转股金额（元） |
| converted_shares | float64 | 本期转股数（股） |
| converted_pct | float64 | 本期转股比例（占发行规模 %） |
| total_converted_amount | float64 | 累计转股金额（元） |
| total_converted_shares | float64 | 累计转股数（股） |
| total_converted_pct | float64 | 累计转股比例（%） |
| remaining_size | float64 | 剩余规模（元） |
| total_shares | float64 | 总股本（股） |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### convertible_bond_coupons

Tushare `cb_rate` 可转债票面利率；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 代码；北交所旧代码记在 920 代码下 |
| start_date | date | 起始日 |
| end_date | date | 截止日 |
| coupon_rate | float64 | 票面利率（%） |
| payments_per_year | int64 | 每年付息次数 |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### popularity_ranks

Tushare `ths_hot` / `dc_hot` 人气榜，2023-11 起；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| trade_date | date | 交易日 |
| provider | string | `ths` / `eastmoney` |
| list | string | 榜单，见目录 |
| symbol | string | 代码；北交所旧代码记在 920 代码下 |
| name | string | 名称 |
| rank | int64 | 名次 |
| pct_change | float64 | 涨跌幅（%） |
| price | float64 | 现价（当地货币） |
| heat | float64 | 热度值（源口径） |
| concepts | string | 概念 |
| reason | string | 上榜或涨停原因 |
| rank_time | string | 快照时间 |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### limit_ladder

Tushare `limit_step` 连板天梯，2023-11 起；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 代码；北交所旧代码记在 920 代码下 |
| trade_date | date | 交易日 |
| consecutive_limits | int64 | 连板数 |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### strongest_sectors

Tushare `limit_cpt_list` 最强板块，2023-11 起；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| trade_date | date | 交易日 |
| sector_code | string | 同花顺板块代码 |
| sector_name | string | 板块名称 |
| rank | int64 | 名次 |
| days_listed | int64 | 上榜天数 |
| limit_stat | string | 连板统计（源原文，如 7天4板） |
| consecutive_limit_stocks | int64 | 连板家数 |
| limit_up_stocks | int64 | 涨停家数 |
| pct_change | float64 | 涨跌幅（%） |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### kpl_limit_ups

Tushare `kpl_list` 开盘啦涨停榜，2018-01 起；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 代码；北交所旧代码记在 920 代码下 |
| trade_date | date | 交易日 |
| status | string | 连板状态（源原文，如 首板、2连板） |
| first_limit_time | string | 首次封板时间 |
| last_limit_time | string | 最后封板时间 |
| reason | string | 上榜或涨停原因 |
| theme | string | 题材 |
| amount | float64 | 成交额（元） |
| turnover_rate | float64 | 换手率（%） |
| free_float_cap | float64 | 实际流通市值（元） |
| main_net_amount | float64 | 主力净额（元） |
| limit_order_amount | float64 | 封单金额（元） |
| max_limit_order_amount | float64 | 最大封单金额（元） |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### fund_flow_ths_tushare

Tushare `moneyflow_ths` 同花顺个股资金流，2024-12 起；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string | 代码；北交所旧代码记在 920 代码下 |
| trade_date | date | 交易日 |
| close | float64 | 收盘价（元） |
| change_pct | float64 | 涨跌幅（%） |
| net_amount | float64 | 净额（元） |
| net_amount_5d | float64 | 5 日净额（元） |
| large_net_amount | float64 | 大单净额（元） |
| large_net_rate | float64 | 大单净额占比（%） |
| medium_net_amount | float64 | 中单净额（元） |
| medium_net_rate | float64 | 中单净额占比（%） |
| small_net_amount | float64 | 小单净额（元） |
| small_net_rate | float64 | 小单净额占比（%） |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### investor_qa

Tushare `irm_qa_sh` / `irm_qa_sz` 投资者问答；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| qa_id | string | 股票、时间、问题、回答的哈希 |
| symbol | string | 代码；北交所旧代码记在 920 代码下 |
| exchange | string | `SH` / `SZ` |
| trade_date | date | 交易日 |
| published_at | string | 发布时间 |
| question | string | 提问 |
| answer | string | 回复 |
| industry | string | 行业（仅深市） |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### executives

Tushare `stk_managers` 董监高；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| record_id | string | 全部标识字段的哈希 |
| symbol | string | 代码；北交所旧代码记在 920 代码下 |
| ann_date | date | 公告日 |
| name | string | 名称 |
| gender | string | 性别 M/F |
| role_group | string | 类别（源原文，如 董事会成员、高管） |
| title | string | 职务 |
| education | string | 学历 |
| nationality | string | 国籍 |
| birth_year | string | 出生年份 |
| start_date | date | 起始日 |
| end_date | date | 截止日 |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### executive_compensation

Tushare `stk_rewards` 高管薪酬与持股；需在 `[sources.tushare]` 配置自己的 Tushare 令牌。

| 列 | 类型 | 说明 |
|--------|------|-------|
| record_id | string | 全部标识字段的哈希 |
| symbol | string | 代码；北交所旧代码记在 920 代码下 |
| period_end | date | 报告期末 |
| name | string | 名称 |
| title | string | 职务 |
| ann_date | date | 公告日 |
| pay | float64 | 薪酬（元） |
| shares_held | float64 | 持股数（股） |
| source | string | 溯源（tushare） |
| data_version | string | 溯源 |
| fetched_at | timestamp | 溯源 |

#### delisting_evidence

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| status | string | `sina` 行：`delisted`（已退市）或 `never_issued`（代码从未发行）；`baostock` 行恒为 `delisted` |
| last_traded_date | date | `sina` 行：最后一个有成交的交易日 |
| list_date | date | `baostock` 行：上市日期 |
| delist_date | date | `baostock` 行：正式退市日期 |
| source | string | `sina`（退市目录探测）或 `baostock`（证券基本资料） |
| data_version | string |  |
| fetched_at | timestamp |  |

#### cell_decisions

按规则订正日线和交易状态、补上缺失的日线及其复权因子时留下的记录：几个来源各说了什么、规则得出什么结论、那一行改之前和改之后的样子。它和被改的行在同一次提交里发布，所以每处订正都查得到依据，也能整批撤销。没有被订正规则看过的交易日没有记录；一个交易日可以有多条，以 `decided_at` 最晚的为准（`disputed` 不改变之前的结论）。

`cne run maintain` 每天判定一次没有日线、但已缓存的来源应答提到的交易日。订正过或确认过的行，之后取到的单一来源数据不会盖掉它，直到该结论被撤销。

`verdict` 的取值：`settled`（证据一致，行已改）、`agrees`（证据与已有的行一致）、`disputed`（证据说不通，什么都没改，原因在 `reason`）、`reverted`（之前的订正已撤销，同一版规则不会再改它）。

| 列 | 类型 | 说明 |
|--------|------|-------|
| dataset | string | 说的是哪张表的行：`daily_bars`、`adj_factors` 或 `trading_status` |
| symbol | string |  |
| trade_date | date |  |
| decided_at | timestamp | 作出结论的时间 |
| verdict | string | `settled`、`agrees`、`disputed` 或 `reverted` |
| state | string | 当天的状态：`traded`（有成交）、`no_print`（开市但没有成交，不欠日线）、`halted`（停牌）；没有结论时为空 |
| reason | string | 没有结论的原因；行已改但来源给出的昨收无法确认时也写在这里 |
| rule | string | 哪条规则：`print`（成交量价和昨收）、`missing_print`（补上缺失的日线和因子）或 `session`（当天状态） |
| rule_version | int64 | 规则版本；撤销按规则和版本进行 |
| before | string | 改之前的整行（JSON），原来没有这一行时为空 |
| after | string | 改之后的整行（JSON） |
| evidence | string | 规则用到的全部来源读数（JSON） |
| source | string |  |
| data_version | string |  |
| fetched_at | timestamp |  |

#### quote_snapshots

盘中行情快照。**可选**，默认关闭（`[quote_snapshots].enabled = false`）。`cne realtime record` 在交易时段按间隔轮询配置的范围（自选股或全部 A 股），只记下与上一次相比有变化的行，先写到数据目录下的暂存区；下一次日更的 `quote_snapshots` step（组 `realtime`）发布已收盘的交易日。`cne schedule` 会在交易日自动启动录制。

**补不回来**：行情源不回放快照，录制没跑的时段事后无法补抓。只有最近一个交易日算欠；一整天都没录到，或中途断了几段，都记为 `lost`（附原因和起止时间），`cne check` 会列出但不报成待补，`cne sync` 也不会去追。这是行情源的 Level-1 快照（交易所约 3 秒一帧），不是逐笔成交。

| 列 | 类型 | 说明 |
|--------|------|-------|
| symbol | string |  |
| trade_date | date | 分区列；行情所属交易日 |
| quote_time | timestamp（naive） | 行情源给的行情时间（北京时间，到秒）；源没有给时用轮询时间。主键的一部分：同一时间只记一次 |
| last | float64 | 最新价，**未复权** |
| prev_close | float64 | 交易所前收盘价 |
| open | float64 |  |
| high | float64 |  |
| low | float64 |  |
| volume | int64 | 当日累计成交量，**股** |
| amount | float64 | 当日累计成交额，元 |
| bid1 | float64 | 买1价 |
| bid2 | float64 | 买2价 |
| bid3 | float64 | 买3价 |
| bid4 | float64 | 买4价 |
| bid5 | float64 | 买5价 |
| bid_vol1 | int64 | 买1量，股 |
| bid_vol2 | int64 | 买2量，股 |
| bid_vol3 | int64 | 买3量，股 |
| bid_vol4 | int64 | 买4量，股 |
| bid_vol5 | int64 | 买5量，股 |
| ask1 | float64 | 卖1价 |
| ask2 | float64 | 卖2价 |
| ask3 | float64 | 卖3价 |
| ask4 | float64 | 卖4价 |
| ask5 | float64 | 卖5价 |
| ask_vol1 | int64 | 卖1量，股 |
| ask_vol2 | int64 | 卖2量，股 |
| ask_vol3 | int64 | 卖3量，股 |
| ask_vol4 | int64 | 卖4量，股 |
| ask_vol5 | int64 | 卖5量，股 |
| status | string | `trading` / `suspended` 等；不知道时为空 |
| source | string | 溯源列（腾讯、新浪或通达信） |
| data_version | string |  |
| fetched_at | timestamp |  |

### 导出 Parquet

从已发布的数据导出，见[导出 Parquet](../query/guide.md#parquet)。

## 下一步 {#next}

| 想做什么 | 去看 |
|---|---|
| 查有哪些数据、覆盖到哪 | [数据与覆盖](catalog.md) |
| 读取并按研究口径查询 | [查询与研究](../query/guide.md) |
| 查财报科目代码 | [财务报表科目](financial-items.md) |
