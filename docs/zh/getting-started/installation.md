# 安装与升级

先用两条命令装好并确认版本；已有旧湖要升级时，再按目标版本查下面的表。

需要 Python 3.11 或更高版本。安装包要求 DuckDB 2.0 或更高版本，随依赖安装。本项目在 macOS、Linux 和 Windows 上运行。真实采集需要访问配置的上游来源，[离线样例](quickstart.md#offline-sample)可用于检查安装和查询。内存或磁盘较小的机器先看[小内存和小磁盘的机器](configuration.md#small-machines)。

```bash
python -m pip install cnequity
cne --version
```

修改代码时可从[源码仓库](https://github.com/rootSunc/CNEquity)安装 `python -m pip install -e ./src/equitylake_core -e .`（湖引擎 `equitylake-core` 是同一仓库里的独立发行包），或直接 `uv sync`。只对仓库根目录执行 `pip install .` 时，pip 会按钉住的版本从 PyPI 安装引擎，该版本必须已经发布。发布包已包含控制台资源。

## 选择升级说明 {#升级与兼容性}

用 `cne --version` 确认当前软件版本，再阅读目标版本的[发布说明](https://github.com/rootSunc/CNEquity/releases)和[数据契约迁移说明](https://github.com/rootSunc/CNEquity/tree/main/contracts/migrations)。软件、数据集 schema 和已发布数据修订有各自的版本。

| 目标版本 | 数据湖升级入口 |
|---|---|
| 0.28.0 | 升级后运行一次 `cne upgrade --apply`：`trading_status` 由每月一个文件改为每年一个（行不变，约 1.5 分钟），升级前会备份目录库并保留升级前的快照；运行前日更照常进行。快讯改从新浪获取，11 月 13 日以来缺的快讯可用 `cne backfill news_headlines --start … --end …` 从同花顺补回最近约 25 天，11 月 5 日至 9 日已补不回来。`[sources.eastmoney]` 下的 `news_breaker`、`news_breaker_strikes` 不再生效，可以删掉。 |
| 0.29.0 | 升级后运行一次 `cne upgrade --apply`，把严格研究口径用的退市证据发布进湖，成为数据集 `delisting_evidence`。`pip install -U cnequity` 会一并装上湖引擎 `equitylake-core`。`cne repair` 的 `status-traded`、`stock-listing-dates`、`fund-volume`、`corporate-action-gaps` 已删除，改由每日维护自动执行，脚本里调用它们的要删掉；`cne run daily`、`cne backfill` 照常可用，会提示改用 `cne sync`。维护会把结束超过 35 天的分区的小文件合并，第一次在已有湖上运行会比平时久。操作页启动按钮一直是灰的、提示「定时日更或收尾补抓正在运行」而实际没有任务的（#78），升级后自动恢复，不用手动删锁。 |
| 0.30.0 | 本版没有要手动运行的湖迁移。`pip install -U cnequity` 会装上湖引擎 `equitylake-core` 0.3.3。升级前先等正在运行的 `cne`（包括旧定时器和旧 `cne serve` 发起的任务）结束，升级后重新运行 `cne schedule install`。不带名字的 `cne derive` 只列出可重算的目标，要发布必须给出名字；`cne derive` 的结果为 `degraded` 时退出码非 0。脚本里若依赖这两处，按新行为改。升级后第一次日更会把 `industry_index` 和 `market_breadth` 最近 45 天重算一遍。可选数据集 `quote_snapshots` 默认关闭，不打开就不写这张表。 |
| 0.31.0 | 本版没有要手动运行的湖迁移。`pip install -U cnequity` 会装上湖引擎 `equitylake-core` 0.4.0。已经建好的湖若北交所日线只有最后一个交易日，运行 `cne backfill daily_bars --start <湖的起始日期>` 补上。日更和事件流有数据集没取到时退出码为 1；`cne status --datasets --gate` 默认只让核心数据集决定是否通过。脚本里若依赖旧的退出码或门槛，按新行为改。 |
| 0.34.0 | 本版没有要手动运行的湖迁移，已有数据湖保持可读。`pip install -U cnequity` 会装上湖引擎 `equitylake-core` 0.5.1。用 `open_lake()` 读取财报、股本、股东户数、十大股东和公告的代码要加上 `as_of=`，确实需要全部历史版本时写 `versions=True`；读取北交所证券上市前的新三板日线和复权因子时加 `include_otc=True`。同一问题现在与 `load()` 得到相同的数据，依赖旧结果的研究应重新运行。 |
| 0.33.0 | 需要 equitylake-core 0.5.x。日更会在 meta/latest_release.json 留下发布清单。旧快照保持可读，使用新版读取规则时应重新记录凭据。升级后首次日更把最近 45 天的 `market_breadth` 重算为 `v2`，更早的运行一次 `cne derive market_breadth`；自行列出 `core` 步骤的配置，把 `market_breadth` 从 `macro_risk` 移到 `core`。 |
| 0.32.0 | 本版没有要手动运行的湖迁移。`pip install -U cnequity` 会装上湖引擎 `equitylake-core` 0.4.1。macOS 上已经装好的定时任务请重新运行 `cne schedule install`，解除系统对后台任务 CPU 和磁盘读写的限制。通达信默认在途上限提至 16、请求间隔降为 20ms，`[minute_bars]` 与 `[trade_ticks]` 的 `fetch_workers` 不再设默认值（用满通达信在途上限）；若遇到限流或频繁超时，把 `[tdx_protocol].min_interval_ms` 调回 100。没有用 `extends = "builtin"`、自己列了日更组步骤的配置，运行 `cne config upgrade` 补上新增的 `etf_shares`、`convertible_bonds` 等步骤。已有湖可按需补历史：ETF 份额用 `cne backfill etf_shares --start 2012-01-04`，五只中证指数用 `cne repair index-snapshots --refresh-sources --apply`，公募 REIT、科创债 ETF 与科创板 LOF 先运行 `cne backfill instruments` 再补 `daily_bars`，2016 年前的退市股估值用 `cne backfill valuation_metrics --start 2001-01-01 --end 2015-12-31`。 |
| 其他版本 | 使用对应 Release 的说明。跨版本升级时检查中间各版的兼容性变更。 |

??? note "0.24.0–0.27.0"

    | 目标版本 | 数据湖升级入口 |
    |---|---|
    | 0.24.0 | 参见 [0.24.0 发布说明](https://github.com/rootSunc/CNEquity/releases/tag/v0.24.0)。本版没有新增必须运行的常规数据迁移。若旧湖仍欠迁移，可用 `cne migrate` 预览。 |
    | 0.25.0 | 见[升级到 0.25.0](upgrade-0.25.md)，使用 `cne upgrade`。已有旧湖的写入命令在升级完成前可能被拒绝。新建正式湖直接使用湖目录。0.25.x 是能升级 0.24.0 及更早湖的最后一个版本系列。 |
    | 0.26.0 | 已完成 0.25 升级的湖没有新的必须运行的迁移。0.25.0 之前建立、且没有完成那次升级的湖不能由本版本升级：先安装 0.25.x，运行 `cne upgrade --apply`，再升级到 0.26.0。 |
    | 0.27.0 | 没有要手动运行的迁移。第一次写入时，湖目录的修订记录表自动补上新列，已有修订不变。复权因子诊断快照下次运行 `cne repair adj_factors` 时重新生成，该命令的分批续跑从头开始一次；升级后第一次日更会全量重算 `option_greeks`，之后只算新交易日。日更分组里还写着 `northbound_flows`、`futures_minute_bars` 的，按提示删掉；`[futures]` 下的分钟线设置不再生效。湖里空的 `<数据目录>/raw` 文件夹可以直接删除。 |

## 升级到 0.25.0 {#cne-upgrade}

0.25.0 改变了数据的存放方式，已有的湖要运行一次 `cne upgrade --apply`。0.25.x 是最后一个能升级 0.24.0 及更早湖的版本系列。准备、步骤、迁移内容和升级后的用法变化见[升级到 0.25.0](upgrade-0.25.md)。

## 下一步 {#next}

| 想做什么 | 去看 |
|---|---|
| 离线跑通第一条查询，再建真实湖 | [快速开始](quickstart.md) |
| 指定数据目录、调整资源和采集范围 | [配置参考](configuration.md) |
| 从 0.24.0 及更早版本升级 | [升级到 0.25.0](upgrade-0.25.md) |
