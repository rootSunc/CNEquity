<!-- Generated from README.md by scripts/dev/sync_docs.py; edit README.md. -->

<div align="center">
  <img src="https://raw.githubusercontent.com/rootSunc/CNEquity/main/docs/assets/logo.svg" width="60" height="60" alt="CNEquity 图标">
  <h1>CNEquity · 中国 A股本地数据湖</h1>
  <p><b>一条命令，把沪深京 A股数据建成你自己的本地数据湖，面向量化研究与回测：每天续上、可以复现，Python、SQL 和 AI 都能直接查。</b></p>

<sub>`90 个数据集` · `沪深京全市场` · `退市股保留` · `财报 PIT 披露日对齐` · `Python · DuckDB SQL · Web 控制台 · MCP`</sub>

<br>

[![CI](https://github.com/rootSunc/CNEquity/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/rootSunc/CNEquity/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/cnequity?logo=pypi&logoColor=white)](https://pypi.org/project/cnequity/)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue)](https://rootsunc.github.io/CNEquity/getting-started/installation/)
[![Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue)](https://github.com/rootSunc/CNEquity/blob/main/LICENSE)
[![GitHub stars](https://img.shields.io/github/stars/rootSunc/CNEquity?style=flat)](https://github.com/rootSunc/CNEquity/stargazers)
[![Glama MCP score](https://glama.ai/mcp/servers/rootSunc/CNEquity/badges/score.svg)](https://glama.ai/mcp/servers/rootSunc/CNEquity)

[English](https://github.com/rootSunc/CNEquity/blob/main/README.en.md) · [完整文档](https://rootsunc.github.io/CNEquity/) · [数据集目录](https://rootsunc.github.io/CNEquity/datasets/catalog/) · [更新日志](https://github.com/rootSunc/CNEquity/blob/main/CHANGELOG.md) · [发布记录](https://github.com/rootSunc/CNEquity/releases)

<br>

<img src="https://raw.githubusercontent.com/rootSunc/CNEquity/main/docs/assets/readme-hero.light.zh.svg" width="900" alt="CNEquity 开源 A股本地数据湖：免注册、免 Token 的公开数据源经 cne sync 只补缺口、校验后原子发布，沪深京行情、复权因子、财报、公告、资金面、龙虎榜、北向、指数行业、宏观与期货期权数据增量写入本地 Parquet，用 Python、SQL、MCP 和浏览器控制台查询">
</div>

免费的 A股接口不少，但做量化研究的人都在重复写同一套东西：循环调接口、处理限流和断点、自己存文件、补退市股、对齐复权、提防财报里的未来函数。**CNEquity 把这些做成一个本地数据湖**，面向量化研究、量化交易与回测。

## 亮点

- **免注册、免 Token**：基础采集只用公开数据源；Tushare 等付费源只在你开启时用于回填。
- **90 个数据集**：沪深京股票行情、复权因子、财务数据、公告与公司事件、资金流向、龙虎榜、北向、指数行业、宏观、期货期权，按研究用途分为 L0–L9（[数据集目录](https://rootsunc.github.io/CNEquity/datasets/catalog/)）。
- **断点续跑，只补缺口**：覆盖台账记下每个分区抓到了哪里，中断后重跑同一条命令即可续上；每批校验通过后原子发布，不会读到写了一半的数据（[覆盖与规划](https://rootsunc.github.io/CNEquity/architecture/overview/#coverage)）。
- **回测不踩坑**：复权内置，财报按披露日严格 PIT，版本化历史股票池保留退市股（[查询口径](https://rootsunc.github.io/CNEquity/query/guide/#pit)）。
- **行级溯源与复现**：每行带 `source`、`data_version`、`fetched_at`，可固定修订读取并留下凭证（[修订与复现](https://rootsunc.github.io/CNEquity/architecture/overview/#revisions)）。
- **AI 直接查**：`cne mcp` 把湖以只读方式接给 Claude、ChatGPT、Cursor 等 MCP 客户端（[MCP 接入](https://rootsunc.github.io/CNEquity/query/mcp/)）。
- **自托管、好运维**：数据是你硬盘上的 Parquet；`cne serve` 浏览器控制台、`cne schedule install` 每日定时、`cne check` 验收（[日常更新](https://rootsunc.github.io/CNEquity/operations/runbook/)）。

## 快速开始

需要 Python 3.11+，支持 macOS / Linux / Windows。

**① 装好就能取数**，不用建湖：

```bash
pip install cnequity
cne quote 600519 宁德时代    # 实时行情
```

```python
import cnequity as cne

cne.quote("600519")                     # 实时行情
cne.bars("600519", start="2024-01-01")  # 未复权日线
```

**② 一分钟试用数据湖**：抓 5 只股票最近 30 个交易日，建在当前目录下的独立目录里，不影响以后的正式湖（离线环境可用 `--profile sample`）。

```bash
cne init --profile demo    # 约 1 分钟
cne serve                  # 自动在浏览器里打开控制台
```

**③ 建正式湖**：沪深京全市场、最近 3 年。之后每天运行一次 `cne sync`，或用 `cne schedule install` 交给定时任务：

```bash
cne init     # 首次可能要数小时，中断后重跑即续上
cne check    # 检查数据是否完整、可用
```

有湖之后就能用复权和研究口径：

```python
from cnequity.query import load

bars = load("daily_bars", symbols=["600519.SH"], adjust="hfq")
```

更长的历史（`cne init --profile full`）和 `init` 的范围见[快速开始](https://rootsunc.github.io/CNEquity/getting-started/quickstart/#init-scope)；小内存或小磁盘机器先看[资源配置建议](https://rootsunc.github.io/CNEquity/getting-started/configuration/#small-machines)。

## 回测不踩坑

同一个调仓日，按披露日取数和按报告期取数，拿到的财报不一样；只用今天的股票名单，会漏掉当时还在交易、后来退市的股票。

<img src="https://raw.githubusercontent.com/rootSunc/CNEquity/main/docs/assets/readme-pit.light.zh.svg" width="900" alt="A股回测如何避免未来函数与幸存者偏差：CNEquity 财报按披露日 PIT 对齐，调仓日取到已披露的三季报而不是尚未披露的年报；历史股票池保留之后退市的股票">

偏差不小：在 2016–2025 年的三个五年区间里，漏掉退市股会把 A股等权持有收益高估 6–7 个百分点。算法和可以直接运行的代码见[研究示例](https://rootsunc.github.io/CNEquity/query/examples/)。

## 让 AI 直接查 A股

把湖以只读方式接给支持 MCP 的客户端。下面的命令打印接入配置，路径已经填好，照着粘贴即可：

```bash
cne mcp --print-config claude-code    # 或 codex、cursor、claude-desktop、vscode、gemini、windsurf
```

然后直接问：「宁德时代最近 30 个交易日的最高收盘价是哪天？」各家客户端的写法见 [MCP 接入指南](https://rootsunc.github.io/CNEquity/query/mcp/)。

<img src="https://raw.githubusercontent.com/rootSunc/CNEquity/main/docs/assets/readme-mcp-chat.light.zh.svg" width="900" alt="在 Claude、ChatGPT、Cursor 等 AI 助手里通过 cne mcp 只读查询本地 A股数据湖：resolve_symbol 解析宁德时代为 300750.SZ，run_sql 查询 daily_bars，回答最近 30 个交易日最高收盘价 348.20 元">

## 和常用取数工具的区别

AKShare、Tushare、Baostock 是取数接口，适合即取即用；CNEquity 是数据湖，适合持续积累、反复查询（设计取舍见[整体设计](https://rootsunc.github.io/CNEquity/architecture/overview/#scope)）。

| | AKShare | Tushare Pro | Baostock | CNEquity |
|---|---|---|---|---|
| 账号与 Token | 不需要 | 注册 + Token，按积分开放 | 匿名登录 | 不需要 |
| 落盘与增量续跑 | 自己做 | 自己做 | 自己做 | 内置 |
| 退市股与 PIT 财报 | 取决于接口 | 取决于接口 | 部分提供 | 内置 |
| 行级溯源与版本复现 | 无 | 无 | 无 | 有 |
| 给 AI 用 | 自己封装 | 自己封装 | 自己封装 | `cne mcp` |
| 实时 / 盘中行情 | 有 | 部分接口有 | 无 | 实时快照、五档、分时与逐笔 |
| 第一次拿到数据 | 一行代码 | 注册后一行代码 | 登录后一行代码 | 实时行情和未复权日线一行代码；其余先建湖，demo 约 1 分钟 |

## 数据范围

90 个数据集（80 个采集、10 个派生）。分钟线、分笔、期货期权，以及资金流、新闻、人气榜等[尽力而为数据集](https://rootsunc.github.io/CNEquity/datasets/catalog/#coverage)默认关闭，需要时在配置中打开。主键、历史起点和来源见[数据集目录](https://rootsunc.github.io/CNEquity/datasets/catalog/)与[字段与单位](https://rootsunc.github.io/CNEquity/datasets/schema/)。

<details>
<summary><b>L0–L9 各层包含哪些数据</b></summary>

| 层次 | 研究用途 | 代表数据集 |
|---|---|---|
| L0 | 基础参考 | 证券主数据、交易日历、交易状态、曾用名、可转债与高管资料 |
| L1 | 行情 | 日线、指数、可转债行情、涨跌停价、复权因子、可选分钟线与分笔、退市事件 |
| L2 | 公司事件 | 公司行为、公告索引、业绩预告与披露预约、股东增减持、股份回购、可转债转股与强赎 |
| L3 | 基本面 | 财报、主营构成、估值、股本、股东人数与十大股东、高管薪酬、一致预期与券商预测 |
| L4 | 资金面 | 北向持股与十大成交（北向每日净额历史至 2024-08-16）、融资融券、龙虎榜、游资名录与明细、涨停与连板天梯、筹码分布、大宗交易、资金流 |
| L5 | 结构行业 | 指数成分、行业与板块成分、行业指数 |
| L6 | 宏观 | 宏观指标、市场宽度 |
| L7 | 舆情与轮动 | 新闻、快讯、互动易问答、情绪、人气与最强板块、板块行情与资金流、财经日历 |
| L8 | 风险合规 | 股权质押、解禁日程、监管事件 |
| L9 | 衍生品 | 期货与期权合约、逐合约行情、商品日线、期货会员持仓、连续合约、Greeks、分钟线 |

</details>

## 常见问题

**能拿到实时行情吗？** 能。`cne.quote("600519")` 查现在的价格，`cne.market(board="star", sort="pct_change")` 看板块个股排行，`cne.sectors()`、`cne.limit_pool()`、`cne.movers()` 看行业概念排行、涨跌停池和短线异动，`cne.watch()` 盯盘（支持 `via="stream"` 推送），`cne.option_chain()` 和 `cne.futures_intraday()` 看期权链与期货分时；命令行用 `cne quote`，AI 用 `get_quote` 等 MCP 实时工具。行情当场从腾讯、新浪、通达信取，不写入湖，不建湖也能用。`cne.bars("600519", start="2024-01-01")` 在没有湖时当场取未复权日线。`cne.intraday()` 和 `cne.ticks()` 看当天的分时和逐笔；历史分钟线和分笔是可选的数据集。详见[实时行情](https://rootsunc.github.io/CNEquity/query/realtime/)。

**能直接做回测或下单吗？** 不能，项目只负责数据。`load()` 返回的数据表和 `cne storage export` 导出的 Parquet 可以接进任何回测框架。

**数据可以商用吗？** 代码采用 [Apache-2.0](https://github.com/rootSunc/CNEquity/blob/main/LICENSE)；数据另受[上游许可](https://rootsunc.github.io/CNEquity/legal-and-data-sources/)约束，仓库不附带数据湖。

**怎么升级？** `pip install -U cnequity`，再运行 `cne upgrade` 预览、加 `--apply` 执行。从 0.24.0 及更早版本升级，请先备份并阅读[升级到 0.25.0](https://rootsunc.github.io/CNEquity/getting-started/upgrade-0.25/)。

## 生态与姐妹项目

- **美股姐妹项目 · [USEquity](https://github.com/rootSunc/USEquity)** — 与 CNEquity 共用同一套 `equitylake-core`（DuckLake + Parquet）数据湖引擎与 MCP 协议，提供 33 个美股数据集、21,500+ 只退市股、代码更名谱系与 SEC EDGAR 严格 PIT 财报。
- **本地控制台与只读 SQL** — `cne serve` 启动本地仪表盘，提供数据集覆盖率热力图与沙箱化只读 `/api/sql` 查询接口。

## 文档与参与

[快速开始](https://rootsunc.github.io/CNEquity/getting-started/quickstart/) · [安装与升级](https://rootsunc.github.io/CNEquity/getting-started/installation/) · [配置](https://rootsunc.github.io/CNEquity/getting-started/configuration/) · [数据集目录](https://rootsunc.github.io/CNEquity/datasets/catalog/) · [查询指南](https://rootsunc.github.io/CNEquity/query/guide/) · [Python API](https://rootsunc.github.io/CNEquity/query/python-api/) · [MCP 接入](https://rootsunc.github.io/CNEquity/query/mcp/) · [日常更新](https://rootsunc.github.io/CNEquity/operations/runbook/) · [故障排查](https://rootsunc.github.io/CNEquity/operations/troubleshooting/) · [命令与副作用](https://rootsunc.github.io/CNEquity/operations/cli-surface/) · [整体设计](https://rootsunc.github.io/CNEquity/architecture/overview/)

项目处于 **0.x**。遇到问题或有想法，直接开 [Issue](https://github.com/rootSunc/CNEquity/issues)；研究引用见 [CITATION.cff](https://github.com/rootSunc/CNEquity/blob/main/CITATION.cff)，安全问题请按[安全策略](https://github.com/rootSunc/CNEquity/blob/main/SECURITY.md)私下报告。觉得有用的话，[点一个 Star](https://github.com/rootSunc/CNEquity)。

<!-- mcp-name: io.github.rootSunc/cnequity -->
