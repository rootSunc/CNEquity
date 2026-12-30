# 配置参考

想知道某个设置写在哪、怎么生效时读本页：先看配置的查找顺序和继承方式，再按段查表。

配置是 TOML 文件。完整的键和默认值以随包模板为准，模板里每段都有注释：仓库副本见 [`configs/cnequity.example.toml`](https://github.com/rootSunc/CNEquity/blob/main/configs/cnequity.example.toml)，或运行 `cne config show --defaults`。

```bash
cne config create      # 写出用户级配置，只含 extends 和 [data].root
cne config path        # 当前生效的配置、选中原因和指向的湖
cne config show        # 生效的完整配置，标出文件里写的值，凭证打码
cne config validate    # 校验
cne config diff        # 报告完整配置相对内置默认值缺少的步骤和设置
```

## 查找顺序 {#lookup}

CLI、`load()`、MCP 和定时任务用同一套规则：`--config`（Python 为 `config=`）→ 环境变量 `CNE_CONFIG` → 当前目录的 `configs/cnequity.toml` → 用户级 `~/.config/cnequity/config.toml`（遵循 `XDG_CONFIG_HOME`；Windows 为 `%APPDATA%\cnequity\config.toml`）。所以在任何目录运行，裸命令都指向同一个湖。

配置里的相对路径（`[data].root`、`[duckdb].path`、凭证文件）按配置文件所在目录解析。`cne config create` 和 `cne init` 写出的是绝对路径。

## 继承内置默认值 {#extends-builtin}

```toml
extends = "builtin"

[data]
root = "/abs/path/to/lake"
```

`extends = "builtin"` 的配置只写和默认值不同的部分，其余取当前安装版本的随包模板（已按本机平台调整，例如 macOS 和 Windows 上 `workers = 1`）。升级后新版本加入的设置和调度步骤直接生效。

- 表按键逐层合并；标量、数组和表数组（如 `[[failover.datasets]]`）整体替换默认值。
- `[data].root` 从不取默认值，必须写在文件里。
- 调度组用 `steps_add`、`steps_remove`、`enabled = false` 修改，换掉一个步骤不会冻结组内其他步骤。写 `steps = [...]` 表示整组替换，遮住新版本加入的步骤时 `cne config diff` 会报出来。

```toml
[job.daily.groups.capital]
steps_remove = ["fund_flow"]
steps_add = ["fund_flow_ths"]

[job.daily.groups.research]
enabled = false
```

没有 `extends` 的完整配置照旧工作，缺少的键回退到内置值；升级时用 `cne config upgrade` 补上新步骤，或用 `cne config upgrade --minimize` 一次改写成继承形式（`--dry-run` 预览，原文件自动备份）。

## 湖与资源 {#lake-and-resources}

| 段 | 说明 |
|---|---|
| `[data]` | `root`：湖根目录。不同的湖（正式湖、演示湖）用不同路径。`profile` 由 `cne init --profile demo` 或 `sample` 写入，标明这是演示湖或样例湖，正式湖不写 |
| `[duckdb]` | `path`（支持 `{data.root}` 占位符）、`memory_limit`（默认 2GB）、`threads`：查询连接的资源。`threads` 默认不设上限，用满全部核 |
| `[duckdb.<工作负载>]` | 可选，分别覆盖 `write`、`audit`、`export`、`maintenance` 连接的 `memory_limit`、`threads`、`temp_directory`、`max_temp_directory_size`。内置值：写入和导出 4GB，审计 512MB 单线程，维护 8GB |
| `[query]` | `scan_budget_rows`（默认 4000000）：控制台数据浏览和 MCP `query_dataset` 在分页前可选中的行数上限 |
| `[logging]` | `console_level`、`file_level`（默认 `INFO`）；`heartbeat_seconds`（默认 30，安静这么久后报告进度，0 关闭）；`retention_days`（默认 30，`cne run clean` 清理更早的命令日志，0 不清理） |

## 采集范围 {#ingest-scope}

| 段 | 说明 |
|---|---|
| `[universe]` | `ingest`：日更覆盖的证券类别，`all_a`（沪深北 A 股，默认）、`all_a_sh_sz`、`all_instruments`。它只约束取数范围，与研究用的股票池无关；ST、停牌、CDR 和退市股始终保留。`ingest_listed_funds`、`ingest_eligible_etfs` 追加 ETF/LOF |
| `[datasets]` | `best_effort`：尽力而为档的数据集默认不调度，列在这里才启用（`["all"]` 全部启用）。`fund_flow_ths` 和 `sector_fund_flow` 不在默认的调度组里，另用 `steps_add` 加进一个组。未启用的数据集新鲜度显示为 `removed` 而不是落后 |
| `[datasets.history_from]` | 按数据集写这个湖的历史从哪天开始，如 `fund_flow = 2023-09-11`；规划器不再把更早的日子算作缺口，改早即可往前补 |
| `[datasets.history_until]` | 唯一来源已经停止的数据集，写历史到哪天为止；之后的日子不再算欠着，接上新来源后删掉这一行 |
| `[incremental]` | `deep_reconciliation_dow`（默认 6）：每周做一次深度对账的星期，0 每次都做 |
| `[minute_bars]`、`[trade_ticks]`、`[futures]` | 分钟线、分笔、期货与期权，默认关闭。请求量和磁盘量随范围增长，先在小范围核对用量 |
| `[quote_snapshots]` | 盘中行情快照录制，默认关闭：`scope`（`watchlist` 用 `symbols` 里的代码，`all` 为全部 A 股）、`interval`（秒，自选默认 10、至少 3；全市场默认 60、至少 30）。`cne schedule` 在交易日自动启动 `cne realtime record`，日更发布；漏录的时段补不回来，见[实时行情](../query/realtime.md#record) |
| `[financial_statement_items]` | `statements`：三张报表由谁写入，`dmsk`（默认，30 个科目）或 `f10`（全部科目） |
| `[margin_trading]` | `source`：融资融券明细取自 `exchange`（默认，沪深交易所）或 `eastmoney` |
| `[adj_factors]` | 复权因子的来源和类型，以及与公司行动的交叉核对：`crosscheck_enabled`、`crosscheck_tolerance_bps`（默认 50）、`crosscheck_error_bps`（默认 200） |
| `[sentiment]` | `use_snownlp`（默认关闭，日更只用词典打分）、`news_symbol_limit`（默认 50，按需抓新闻的证券数上限） |
| `[orchestrator]` | 并发与重试：`workers`、`tdx_daily_workers`、`source_concurrency`（每个来源的在途请求上限）、`batch_size`、`max_retries`、`batch_stale_seconds`、`batch_stall_seconds` |
| `[on_demand]` | 按需抓取的数据集（默认 `stock_news`、`research_reports`），由 `cne query --dataset X --symbol Y` 触发 |
| `[raw_archive]` | 来源原始响应压缩存到 `meta/raw`。请求凭证、代理设置、Cookie 和 authorization 头一律不存档。大原文可用 `cne storage raw-external` 登记到外置目录。`pack_after_days`（默认 7，0 关闭）：`cne run maintain` 把早于这个天数的日期各打包成两个 Parquet 文件，原地读取，可用 `cne storage raw-pack` 预览或手动执行。审计会把最近 7 天公告索引、两融、概念板块和行业成分的存档响应重新解析，与已发布的行比对，对不上就报警告 |

## 来源 {#sources}

`[sources.<名称>]` 每段管一个来源或请求通道：`enabled` 和 `min_interval_seconds`（跨进程的请求间隔）是共同的键，东方财富另有分主机的限速、每日预算、熔断和代理设置，Baostock 有批次冷却。模板注释说明了每个键。这些是客户端的保守设置，不是来源承诺的安全配额；不用的来源写 `enabled = false`，不要靠删配置段表示关闭：没写的来源视为开启，只有需要自备凭证的 `tushare` 和 `ths_official` 默认关闭。关闭一个来源会连同它的所有通道一起关（关 `ths` 也就关了 `ths_pages`，关 `sina` 也就关了 `sina_bars`），采集、审计和实时行情都不再向它发请求。通达信在 `[tdx_protocol]` 下写 `enabled = false`。

`[tdx_protocol]` 管通达信行情协议（主机、限速、超时），`[tdx_protocol.hosts]` 是优先探测的主机，演示湖用同一份；`[failover]` 配置主备来源快照与比对，不会自动切换主来源（日线用新浪批量行情做同日对照，全市场约 8 次请求）；`[exchange_audit]` 把日线与交易所发布的收盘价对照，结果只作提示，不让运行失败。

东方财富数据中心连续 3 次（`datacenter_breaker_strikes`）拒绝或断开请求后会熔断，各进程共用：服务器错误或断线依次停 5、15、60 分钟，明确拒绝（403、429、反复返回“系统繁忙”）先停一小时，再被拒则停到第二天。到时先放一个请求试探，成功即恢复。本机离线或睡眠造成的失败不计入。

本机离线时，写湖的命令会等网络恢复再继续，最多等 30 分钟（`CNE_OFFLINE_WAIT_SECONDS`），睡眠时间不计入；Linux 上日线的多进程采集不等待，失败的批次照常补采。`cne schedule` 的定时检查在离线时不启动联网任务，联网后再补上。

!!! tip "多个湖共用一个网络出口"

    同一网络出口上有多个湖或多个进程时，设同一个 `CNE_RATE_LIMIT_ROOT`，让它们共用限速、冷却和预算账本。

### 凭证 {#credentials}

可选的付费来源（`[sources.tushare]` 的令牌、`[sources.ths_official]` 的密钥）按以下顺序读取：环境变量 `TUSHARE_TOKEN` / `HITHINK_FINANCE_API_KEY` → 文件 `token_file` / `api_key_file`（只读第一行）→ 配置里直接写的值。定时任务读不到登录 shell 里 export 的变量，所以定时运行的湖建议用权限为 600 的文件。本机访问 `cne serve` 时，也可在设置页直接填写、更换或移除密钥：密钥写入本机权限为 600 的独立文件，配置只记录 `token_file` / `api_key_file` 路径，保存后立即检测一次。凭证写在配置里，或配置文件其他用户可读时，`cne doctor` 会提示。没有凭证时这些来源不发请求。

Tushare 默认只用于按需回填（`[sources.tushare].daily = false`）。设为 `true`（或在 `cne serve` 设置页打开「Tushare 进入日更」）后，只有在密钥检测通过时，日更才会运行 `tushare` 分组；以 Tushare 为主来源的数据集也只在此时计入新鲜度。

## 调度 {#schedule}

| 段 | 说明 |
|---|---|
| `[[job.daily.waves]]` | 日更的骨干依赖顺序 |
| `[job.daily.groups.<名称>]` | 日更调度组：`steps`、`cadence`（`daily` 或 `weekly`）、`weekday`。每周组只让能按日期补的数据集休息；快照类数据集照常每天跑，因为漏掉的一天补不回来。所有组都在 `[job.daily] run_at` 一起跑；组的 `at` 已不起作用，配置里还有时只提示一次，请删除 |
| `[job.daily]`、`[job.stale]` | `run_at`：北京时间，日更默认 17:30，补抓快照类默认 21:00。系统定时任务每个交易日过了这个时间各跑一次，与本机时区无关；快照还有缺时，补抓每 30 分钟再试，直到补齐或下一交易日 09:15 |
| `[job.events.groups.<名称>]` | 事件流组（公告、监管事件、新闻）：不看交易日历，用另一把运行锁，可以和日更并行 |
| `[[job.events.schedules]]` | `cne schedule install --events` 安装的定时任务按这里运行：`group`、`every_minutes`、`jitter_seconds`、`quiet_hours`、`quiet_every_minutes` |
| `[job.maintenance]` | `cne run maintain`：`full_audit_weekday`（全湖审计的星期，0 不跑）、`backup_dir`、`backup_retention_days`、`backup_retention_count`、`gate_groups`（这些组失败时维护立即判失败）、`soft_fail_max_days` |
| `[job.init.phases]` | `cne init` 的阶段顺序 |
| `[source_health]` | `vantage`：本机网络出口的标签，来源探测结果按标签分开解读 |

不带参数的 `cne sync`（或 `cne run daily`）先抓没有历史接口、只能当天取的快照（运行记录里的 `daily:snapshots`），再按配置顺序跑完全部日更组，最后跑事件流组；快照没抓到的会在原来的组里再试一次。`--group <名称>` 只跑一个组。

## 质量与存储 {#quality-and-storage}

| 段 | 说明 |
|---|---|
| `[quality]` | `publication_gate`：发布前审计候选数据，`off`（默认）、`shadow`、`block`。`audit_gate`：发布后审计报 `error` 时运行怎么办，`off`、`shadow`（默认，只记录到 `meta/quality/audit_gate.jsonl`）、`block`（运行失败，但不撤回已发布数据）。`run_failure_window_hours`（默认 24）和 `run_failure_streak`（默认 3，0 关闭）：窗口内连续这么多次运行不健康时报告 |
| `[storage.retention]` | `keep_generations`（默认 5）：每个数据集保留的最近修订数，0 不自动清理。`keep_days`（默认 7，0 为不限）：被替换的修订只有在这么多天内当过当前修订才保留。当前修订和 `cne storage hold` 登记过的修订始终保留 |
| `[storage.free_space]` | 湖所在磁盘的可用空间（GB）。低于 `warn_gb` 时，保留策略对被替换的修订只保留一天，`cne run maintain` 判为失败；低于 `stop_gb` 时，运行、回补、派生和修复都拒绝开始。0 关闭对应检查。默认 `"auto"` 按磁盘大小取值：`warn_gb` 为磁盘的 15%（最多 50），`stop_gb` 为 5%（最多 10） |
| `[research]` | `holdout_start`：`cne decision-data` 拒绝触及这一天的窗口，让留作样本外检验的数据不被证据盘点看到 |

两种门禁的分工见[整体设计](../architecture/overview.md#quality)。切换到 `block` 之前，先读 shadow 模式的记录，了解它会多频繁触发。

## 小内存和小磁盘的机器 {#small-machines}

默认值按至少 16GB 内存、几百 GB 空闲磁盘设定。内存或磁盘更小的机器先调下面几项，再从小范围开始采集，用 `cne storage usage` 观察占用后逐步放开。

**内存（4GB 或 8GB）。** DuckDB 连接的内存上限是各自独立的：查询 2GB，写入和导出 4GB，维护 8GB。Linux 上日线采集默认还会起 4 个进程，每个进程各占一份内存。8GB 的机器至少把维护降下来；4GB 的机器把各项都降下来，并把并发减到 1 到 2：

```toml
[orchestrator]
workers = 2
tdx_daily_workers = 1

[duckdb]
memory_limit = "1GB"
threads = 2

[duckdb.write]
memory_limit = "1.5GB"

[duckdb.export]
memory_limit = "1.5GB"

[duckdb.maintenance]
memory_limit = "2GB"    # 8GB 机器可用 "4GB"
```

超出上限的部分 DuckDB 写到临时目录，较慢但不会失败；也可以用 `temp_directory`、`max_temp_directory_size` 指定位置和上限。内存不足时进程可能被系统结束，日志里出现 `worker pool broke`，见[故障排查](../operations/troubleshooting.md)。

**磁盘（50GB 左右）。** 湖的大小随标的范围、数据集和保留的修订数增长。小磁盘上：

- 缩小范围：`[universe].ingest = "all_a_sh_sz"`，不开 `[minute_bars]`、`[trade_ticks]`、`[futures]`。
- 少留旧修订：`[storage.retention]` 的 `keep_generations` 调到 2 到 3。
- 空间检查默认按磁盘大小取值（`[storage.free_space]` 的 `"auto"`），50GB 的盘上约为剩 7.5GB 告警、剩 2.5GB 停止写入。显式写过 `warn_gb = 50` 的配置在小盘上会一直告警并让每日维护判为失败，改回 `"auto"` 或更小的值。
- 定期运行 `cne run clean`。

**副本占多少空间取决于文件系统。** 快照和演练副本在 macOS 的 APFS、Linux 的 btrfs 和 XFS（reflink）上是克隆，几乎不占额外空间；Windows 上用 Python 3.12 或更高版本时，ReFS 和开发驱动器（Dev Drive，Windows 11 24H2 起）同样克隆。Linux 的 ext4 和 Windows 的 NTFS 不支持克隆，每个副本占满整份空间，磁盘紧张时少建快照和演练副本。Windows 上修复和派生改写分区时，取出的分区也是复制而不是硬链接（Windows 无法把链接出的文件设为只读来防止改写），改写期间临时多占这些分区的空间。

## 环境变量 {#environment}

| 变量 | 作用 |
|---|---|
| `CNE_CONFIG` | 配置路径，优先级低于 `--config` |
| `CNE_LANG` | 界面语言：`zh_CN` 或 `en`，默认跟随系统语言 |
| `CNE_LOG_DIR` | 命令日志目录，默认 `{data.root}/logs`。日志文件名为 `cne-<命令>-<UTC 时间>-<进程号>.log` |
| `CNE_OFFLINE_WAIT_SECONDS` | 写湖的命令在本机离线时最多等待的秒数，默认 1800；0 表示不等，请求直接失败 |
| `CNE_RATE_LIMIT_ROOT` | 共享限速、冷却和预算账本的目录 |
| `CNE_SOURCE_VANTAGE` | 单次运行覆盖 `[source_health].vantage` |
| `CNE_ALLOW_SLEEP` | 设为 `1` 时，`cne init` 运行期间不阻止系统空闲睡眠 |
| `CNE_SKIP_PREFLIGHT` | 设为 `1` 时跳过 `cne init` 的网络预检，等同 `--no-preflight` |
| `EQUITYLAKE_BATCH_SLOT` | 设为 `0` 时，macOS 上写湖的任务不排队，也不受内存上限约束。默认同一用户的写湖任务依次运行，系统内存紧张时最多等 1 分钟再开始；只抓新闻快讯的事件组预算为 3 GB，物理内存 24 GB 起不排在它们后面，也不等；演示湖和样例湖不排队 |
| `EQUITYLAKE_EXTENSION_DIR`、`EQUITYLAKE_EXTENSION_MIRROR` | 湖目录需要的 DuckDB 扩展的本地目录或镜像，官方扩展站点连不上时使用 |
| `EQUITYLAKE_READ_CACHE` | 设为 `0` 时不使用本机的读缓存，默认使用 |

读缓存保存从湖目录算出的小结果（各数据集的覆盖范围、`cne status` 的结论等），让下一条命令不必重算。它在 `~/.cache/equitylake/read-cache`（设置了 `XDG_CACHE_HOME` 时在该目录下，Windows 在 `%LOCALAPPDATA%` 下），不在湖里；每个湖约几 MB，不随修订数增长。可以随时整个删除，只是下一次读取要重新计算。

## 已不起作用的设置 {#retired}

以下设置已不再生效，各自的处理见表。

??? note "已退役的设置（0.25.0、0.27.0）"

    | 设置 | 说明 |
    |---|---|
    | `[storage].publish` | 0.25.0 起所有写入都发布进湖目录；保留它不会报错 |
    | `[datasets].planned`、`[datasets].planner_only` | 试验期的设置，0.25.0 起覆盖规划总是生效；保留只会告警 |
    | `[futures]` 下的 `minute_enabled`、`minute_products`、`minute_contracts`、`minute_max_contracts` | 0.27.0 起期货分钟线（`futures_minute_bars`）已删除：新浪只保留每个合约最近约两个交易日的分钟线，无法回补；保留不会报错 |
    | 日更分组里的 `northbound_flows`、`futures_minute_bars` | 0.27.0 起不再是日更步骤，加载时跳过并提示删掉。北向资金净额的交易所数据在 2024-08-16 之后停发，已存历史照常可查 |

## 下一步 {#next}

| 想做什么 | 去看 |
|---|---|
| 建湖并跑通第一条查询 | [快速开始](quickstart.md) |
| 设置每天自动更新、处理缺口 | [日常更新](../operations/runbook.md) |
| 运行出错时排查 | [故障排查](../operations/troubleshooting.md) |
