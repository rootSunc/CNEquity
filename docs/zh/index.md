---
title: CNEquity · 中国 A股本地数据湖
description: 开源 A股本地数据湖，面向量化研究与回测：免注册、免 Token，一条命令把沪深京行情、复权因子、财报、公告、资金面、指数行业、宏观与期货期权数据建在本地 Parquet，用 Python、SQL 和 AI（MCP）查询。
hide:
  - navigation
  - toc
---

<div class="cne-home" markdown>

<section class="cne-hero" markdown>

<span class="cne-eyebrow">开源 · Apache-2.0 · 免注册、免 Token</span>

<h1>CNEquity<br><span class="cne-accent">中国 A股本地数据湖</span></h1>

<p class="cne-lead">一条命令，把沪深京 A股数据建成你自己的本地数据湖，面向量化研究与回测：每天续上、可以复现，Python、SQL 和 AI 都能直接查。</p>

<div class="cne-actions" markdown>

[快速开始 :material-arrow-right:](getting-started/quickstart.md){ .md-button .md-button--primary }
[:fontawesome-brands-github: GitHub](https://github.com/rootSunc/CNEquity){ .md-button }
<span class="cne-install">`pip install cnequity`</span>

</div>

<p class="cne-search-hint">按 <kbd>/</kbd> 搜索全站，例如「北向」「复权」「PIT」「限流」。</p>

<div class="cne-hero-figure" markdown>

![CNEquity 开源 A股本地数据湖：公开数据源经 cne sync 只补缺口、校验后原子发布，沪深京行情、复权因子、财报、公告、资金面、指数行业、宏观与期货期权数据增量写入本地 Parquet，用 Python、SQL、MCP 和浏览器控制台查询](assets/readme-hero.light.zh.svg#only-light)
![CNEquity 开源 A股本地数据湖：公开数据源经 cne sync 只补缺口、校验后原子发布，沪深京行情、复权因子、财报、公告、资金面、指数行业、宏观与期货期权数据增量写入本地 Parquet，用 Python、SQL、MCP 和浏览器控制台查询](assets/readme-hero.dark.zh.svg#only-dark)

</div>

</section>

<div class="cne-stats">
  <div><b>88</b><span>个数据集，L0–L9 十层</span></div>
  <div><b>3</b><span>个交易所：沪、深、京</span></div>
  <div><b>0</b><span>注册、Token 与付费</span></div>
  <div><b>4</b><span>种查法：Python · SQL · MCP · 浏览器</span></div>
</div>

<div class="cne-section" markdown>

<div class="cne-head" markdown>
<span class="cne-kicker">上手</span>

## 一分钟跑起来 {#get-started}

需要 Python 3.11+，支持 macOS / Linux / Windows。先用 demo 试，再建正式湖。
</div>

=== "① 一分钟试用"

    用真实来源抓 5 只股票最近 30 个交易日，建在独立目录里，不影响以后的正式湖。

    ```bash
    pip install cnequity
    cne init --profile demo    # 约 1 分钟
    cne serve                  # 自动在浏览器里打开控制台
    ```

=== "② 接给 AI"

    把湖以只读方式接给 Claude、ChatGPT、Cursor 等 MCP 客户端，然后直接提问。各家写法见 [MCP 接入](query/mcp.md)。

    ```bash
    # 打印接入配置，路径已填好；也可以换成 codex、cursor、claude-desktop、vscode 等
    cne mcp --print-config claude-code
    ```

    ![在 AI 助手里通过 cne mcp 只读查询本地 A股数据湖：resolve_symbol 解析宁德时代为 300750.SZ，run_sql 查询 daily_bars](assets/readme-mcp-chat.light.zh.svg#only-light)
    ![在 AI 助手里通过 cne mcp 只读查询本地 A股数据湖：resolve_symbol 解析宁德时代为 300750.SZ，run_sql 查询 daily_bars](assets/readme-mcp-chat.dark.zh.svg#only-dark)

=== "③ 建正式湖"

    沪深京全市场、最近 3 年（`--profile full` 回填到 2016 年）。中断后重跑同一条命令即可续上，之后每天 `cne sync`，或交给 `cne schedule install`。

    ```bash
    cne init     # 首次可能要数小时
    cne check    # 检查数据是否完整、可用
    cne sync     # 之后每天一次
    ```

=== "离线体验"

    不联网、不需要任何凭证，生成合成样例湖并执行第一条查询，用来验证安装。

    ```bash
    python -m pip install cnequity
    cne init --profile sample
    cne query --sql "SELECT symbol, trade_date, close, source FROM daily_bars ORDER BY trade_date DESC LIMIT 5"
    ```

</div>

<div class="cne-section" markdown>

<div class="cne-head" markdown>
<span class="cne-kicker">为什么</span>

## 建一个湖，而不是每次调接口 {#why}

循环调接口、处理限流和断点、补退市股、对齐复权、提防未来函数，这些每个量化研究者都在重写的东西，CNEquity 一次做好。
</div>

<div class="cne-split" markdown>
<div markdown>

<span class="cne-tag">断点续跑</span>

### 断了能接着跑，写一半不留坏数据

覆盖台账记下每个分区抓到了哪里，`cne sync` 只补缺口。网络中断、限流或 Ctrl-C 之后，重跑同一条命令即可续上；每批校验通过才原子发布，读到的永远是完整快照。

[覆盖与规划 :material-arrow-right:](architecture/overview.md#coverage)

</div>
<div markdown>

![断点续跑示意：第一次运行网络中断，再次运行只补没抓完的分区，全部校验通过后原子发布](assets/site-resume.light.zh.svg#only-light)
![断点续跑示意：第一次运行网络中断，再次运行只补没抓完的分区，全部校验通过后原子发布](assets/site-resume.dark.zh.svg#only-dark)

</div>
</div>

<div class="cne-split cne-flip" markdown>
<div markdown>

<span class="cne-tag">回测口径</span>

### 回测不踩坑：PIT、退市股、复权都内置

财报按披露日严格 PIT，调仓日只看得到当时已披露的值；版本化历史股票池保留后来退市的股票，漏掉它们会让 2016–2025 年的等权收益高估 6–7 个百分点；复权因子和价格一起落盘，一个参数切换口径。

[查询口径 :material-arrow-right:](query/guide.md#pit) · [研究示例 :material-arrow-right:](query/examples.md)

</div>
<div markdown>

![A股回测如何避免未来函数与幸存者偏差：财报按披露日 PIT 对齐，历史股票池保留之后退市的股票](assets/site-pit.light.zh.svg#only-light)
![A股回测如何避免未来函数与幸存者偏差：财报按披露日 PIT 对齐，历史股票池保留之后退市的股票](assets/site-pit.dark.zh.svg#only-dark)

</div>
</div>

<div class="cne-split" markdown>
<div markdown>

<span class="cne-tag">溯源与复现</span>

### 每一行都能追溯，回测可以原样重跑

每行带 `source`、`data_version`、`fetched_at`。每次发布是一个修订，固定修订读取并留下读取凭证，几个月后仍能在同一批数据上复现结果。

[修订与复现 :material-arrow-right:](architecture/overview.md#revisions)

</div>
<div markdown>

![行级溯源与复现示意：每行带来源、数据版本和采集时间，固定修订读取并生成读取凭证](assets/site-provenance.light.zh.svg#only-light)
![行级溯源与复现示意：每行带来源、数据版本和采集时间，固定修订读取并生成读取凭证](assets/site-provenance.dark.zh.svg#only-dark)

</div>
</div>

</div>

<div class="cne-section" markdown>

<div class="cne-head" markdown>
<span class="cne-kicker">数据</span>

## 88 个数据集，按研究用途分层 {#coverage}

分钟线、分笔、期货期权和尽力而为数据集默认关闭，需要时在配置中打开。点层次跳到[数据集目录](datasets/catalog.md)对应位置。
</div>

| 层次 | 研究用途 | 数据集 | 主要数据集 |
|---|---|---|---|
| [L0](datasets/catalog.md#l0-基础参考) | 基础参考 | <span class="cne-bar" style="--n:8"></span>8 | `instruments` `trading_calendar` `trading_status` `name_history` |
| [L1](datasets/catalog.md#l1-行情) | 行情 | <span class="cne-bar" style="--n:13"></span>13 | `daily_bars` `adj_factors` `index_bars` `minute_bars` `delisting_events` |
| [L2](datasets/catalog.md#l2-公司事件) | 公司事件 | <span class="cne-bar" style="--n:9"></span>9 | `corporate_actions` `announcement_index` `earnings_forecasts` `holder_trades` |
| [L3](datasets/catalog.md#l3-基本面) | 基本面 | <span class="cne-bar" style="--n:9"></span>9 | `financial_statement_items` `valuation_metrics` `share_structure` `top_holders` |
| [L4](datasets/catalog.md#l4-资金面) | 资金面 | <span class="cne-bar" style="--n:17"></span>17 | `northbound_holdings` `margin_trading` `dragon_tiger` `block_trades` `fund_flow` |
| [L5](datasets/catalog.md#l5-结构行业) | 结构行业 | <span class="cne-bar" style="--n:4"></span>4 | `index_constituents` `industry_members` `sector_members` |
| [L6](datasets/catalog.md#l6-宏观) | 宏观 | <span class="cne-bar" style="--n:2"></span>2 | `macro_indicators` `market_breadth` |
| [L7](datasets/catalog.md#l7-舆情--轮动) | 舆情与轮动 | <span class="cne-bar" style="--n:13"></span>13 | `news_headlines` `investor_qa` `popularity_ranks` `sector_bars` |
| [L8](datasets/catalog.md#l8-风险合规) | 风险合规 | <span class="cne-bar" style="--n:3"></span>3 | `pledge_stats` `share_unlock_schedule` `regulatory_events` |
| [L9](datasets/catalog.md#l9-衍生品) | 衍生品 | <span class="cne-bar" style="--n:8"></span>8 | `futures_bars` `option_bars` `futures_continuous` `option_greeks` |

#### 常见研究写法 {#recipes}

=== "复权日线"

    ```python
    from cnequity.query import load

    bars = load("daily_bars", symbols=["600519.SH"],
                start="2024-01-01", end="2024-12-31",
                adjust="hfq", strict_adj=True)   # 前复权用 "qfq"
    ```

=== "PIT 财报"

    ```python
    facts = load("financial_statement_items", symbols=["000001.SZ"],
                 items=["revenue"], as_of="2026-05-07",
                 pit_mode="strict")   # 只返回当天湖里已观察到的版本
    ```

=== "历史股票池"

    ```python
    bars = load("daily_bars", start="2018-01-01", end="2018-12-31",
                profile="cn_a_sh_sz_research_v1")   # 保留当时在市、后来退市的股票
    ```

=== "SQL / 导出"

    ```bash
    cne query --sql "SELECT * FROM daily_bars_hfq(DATE '2024-01-01', DATE '2024-06-30', symbols := ['600519.SH'])"
    cne storage export daily_bars --out ./parquet-export
    ```

更多写法见[查询指南](query/guide.md)和 [Python API](query/python-api.md)。

??? note "和 AKShare、Tushare、Baostock 有什么区别？"

    它们是取数接口，适合即取即用；CNEquity 是数据湖，适合持续积累、反复查询（取舍见[整体设计](architecture/overview.md#scope)）。

    | | AKShare | Tushare Pro | Baostock | CNEquity |
    |---|---|---|---|---|
    | 账号与 Token | 不需要 | 注册 + Token，按积分开放 | 匿名登录 | 不需要 |
    | 落盘与增量续跑 | 自己做 | 自己做 | 自己做 | 内置 |
    | 退市股与 PIT 财报 | 取决于接口 | 取决于接口 | 部分提供 | 内置 |
    | 行级溯源与版本复现 | 无 | 无 | 无 | 有 |
    | 给 AI 用 | 自己封装 | 自己封装 | 自己封装 | `cne mcp` |
    | 实时 / 盘中行情 | 有 | 部分接口有 | 无 | 实时快照、五档、分时与逐笔 |
    | 第一次拿到数据 | 一行代码 | 注册后一行代码 | 登录后一行代码 | 实时行情和未复权日线一行代码；其余先建湖，demo 约 1 分钟 |

</div>

<div class="cne-section" markdown>

<div class="cne-head" markdown>
<span class="cne-kicker">帮助</span>

## 找文档，或者先看常见问题 {#navigation}
</div>

<div class="cne-two" markdown>
<div markdown>

### 我想… {#by-question}

| | |
|---|---|
| 安装、跑通第一条查询 | [快速开始](getting-started/quickstart.md) |
| 选采集范围、换数据目录 | [采集范围](getting-started/quickstart.md#init-scope) · [配置](getting-started/configuration.md#lake-and-resources) |
| 在小内存、小磁盘机器上跑 | [资源配置建议](getting-started/configuration.md#small-machines) |
| 查数据在哪个数据集 | [数据集目录](datasets/catalog.md) |
| 查字段含义和单位 | [字段与单位](datasets/schema.md) · [财报科目](datasets/financial-items.md) |
| 接给 AI 助手 | [MCP 接入](query/mcp.md) |
| 每天自动更新 | [日常更新](operations/runbook.md) |
| 采集失败、限流、有缺口 | [故障排查](operations/troubleshooting.md) |
| 升级到新版本 | [安装与升级](getting-started/installation.md) |
| 知道命令会不会联网、写哪里 | [命令与副作用](operations/cli-surface.md) |
| 了解设计和取舍 | [整体设计](architecture/overview.md) |

</div>
<div markdown>

### 常见问题 {#faq}

??? question "能拿到实时行情吗？"

    能。`cne.quote("600519")` 查现在的价格，`cne.market(board="star", sort="pct_change")` 看板块排行，`cne.watch()` 盯盘；命令行用 `cne quote`，AI 用 MCP 工具 `get_quote`。行情当场从腾讯、新浪、通达信取，不写入湖，不建湖也能用。`cne.bars("600519", start="2024-01-01")` 在没有湖时当场取未复权日线。`cne.intraday()` 和 `cne.ticks()` 看当天的分时和逐笔；历史分钟线和分笔是可选的数据集。详见[实时行情](query/realtime.md)。

??? question "需要注册账号或 Token 吗？"

    不需要。基础采集只用公开数据源；Tushare 等付费源只在你开启时用于回填历史。

??? question "数据放在哪？占多大空间？"

    放在你配置的本地数据目录，用 `cne config create --data-root /path/to/lake` 指定，`cne config path` 查看生效的配置。`cne storage usage` 显示占用；机器较小时先看[资源配置建议](getting-started/configuration.md#small-machines)。

??? question "能直接做回测或下单吗？"

    不能，项目只负责数据。`load()` 返回的数据表和 `cne storage export` 导出的 Parquet 可以接进任何回测框架。

??? question "采集失败或被限流怎么办？"

    重跑同一条命令即可续上，已完成的分区不会重复下载。`cne check` 和 `cne status --datasets` 显示缺口，按报错定位见[故障排查](operations/troubleshooting.md)。

??? question "怎么升级？"

    `pip install -U cnequity`，再运行 `cne upgrade` 预览、加 `--apply` 执行。从 0.24.0 及更早版本升级，先备份并阅读[升级到 0.25.0](getting-started/upgrade-0.25.md)。

??? question "数据可以商用吗？"

    代码采用 Apache-2.0；数据另受[上游许可](legal-and-data-sources.md)约束，仓库不附带数据湖。

</div>
</div>

</div>

<div class="cne-cta" markdown>

**一分钟，在你自己的电脑上建第一个 A股数据湖。**

[快速开始 :material-arrow-right:](getting-started/quickstart.md){ .md-button .md-button--primary }
[:fontawesome-brands-github: 在 GitHub 上 Star](https://github.com/rootSunc/CNEquity){ .md-button }

<p class="cne-fine">代码采用 Apache-2.0，数据另受上游许可约束 · <a href="https://github.com/rootSunc/CNEquity/releases">发布记录</a></p>

</div>

</div>
