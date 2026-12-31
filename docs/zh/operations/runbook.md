# 日常更新

建湖之后读这页：每天怎么更新、怎么看结果、怎么补缺口，以及怎么做快照和恢复。

## 配置与日更 {#install-schedule}

```bash
cne sync
cne status --datasets
cne check
```

无额外参数的 `cne sync` 在交易日运行日更组，再运行已配置的事件流；有没跑完、进程已退出的 init 时先续跑它。非交易日跳过日更组，仍可运行事件流。`cne sync --plan` 打印当天日更计划，不取数、不写湖。`cne sync --datasets a,b` 把这些数据集补到最近一个交易日；加上 `--plan` 只打印这次补抓。`cne run daily`、`cne backfill`、`cne run retry` 仍然可用，运行时会提示对应的 `sync` 写法。

可用 `cne schedule install` 安装当前用户的系统定时任务，`cne schedule status` 查看状态。系统任务每分钟检查一次，日更与补抓的 `run_at` 按北京时间判断。用 `cne schedule install --help` 查看研究包、事件流和补抓选项。自定义调度器用自己的时区设置。

资金流、人气榜、板块成分这类快照只有当天的页面，没有历史接口。日更先抓它们，没抓到的由补抓任务每 30 分钟再试，直到下一交易日 09:15 开盘；断网时不消耗次数。过了这个时间仍没有的，下次日更记为永久缺失（附最后一次失败原因），列在 `cne status --datasets` 里，不再重试或报错。取数成功但运行中断、没有发布的日子不算永久缺失，原始响应还在归档里。

用 `cne config path` 查看当前配置，`cne config validate` 校验。配置通过 `extends = "builtin"` 继承随包默认值时，可以只写需要覆盖的设置，例如 `[data].root`。各段的含义见[配置参考](../getting-started/configuration.md)。

## 结果与覆盖 {#results}

`cne status` 开头几行回答：核心数据到哪一天，最近一次更新有没有没取到的，需要你做什么。没有要做的就写“无”。

一次运行的结果和以前留下的缺口是两件事：

- **本次运行**（`--json` 里的 `run_state`）只看这次该取的数据有没有取到：`ok`、`failed`，或本机断网的 `offline`。日更和事件流的退出码只看它：`ok` 为 0，其余为 1。`causes` 写明每个数据集的原因代码，`next_command` 是建议的下一条命令。
- **欠账**是湖里以前的缺口，按数据集列出，不影响运行结果和退出码：可补（之后的更新会再取，旁边是现在就补上的命令）、无法判断（股票没有上市日期，缺了日线看不出来）、待核（返回不全且之后没有确认）、永久缺失（附原因）、来源停更。用 `cne status --datasets` 查看。

当日缺失的证券超过 `daily_bars_tip_unresolved_tolerance`（默认 0.2%）时，日线算没取到，本次运行为 `failed`。

| 信号 | 含义与下一步 |
|---|---|
| `success` | 该取的都取到了。以前的缺口不影响它。 |
| `degraded` | 日更和事件流里表示这次有数据集没取到，`run_state` 为 `failed` 或 `offline`，退出码为 1。回补里表示仍有没补上的范围，已取得的结果可用，退出码为 0。`cne derive` 里表示有证券或交易日没算出来，退出码非 0；只是输入有缺口时照常发布，退出码为 0，并提示先补哪个输入。日更包含多阶段，整条命令取各阶段中最差的退出码。不带名字的 `cne derive` 只列出目标，不写湖。 |
| `skipped` | 结合 `reason_code` 判断，例如 `non_trading_day` 或 `locked`。 |
| `failed` 或 `blocked` | 查看 `cne status --run <运行 ID>`（加 `--json` 输出完整记录）和日志，处理阻断原因，再决定是否重试。 |

水位新鲜、目标范围覆盖完整和质量合格是三个检查项。用 `cne status --datasets` 看当前湖范围，用 `cne check` 查看验收结果。`cne status --datasets --gate` 和 `cne check` 都只让核心数据集决定是否通过，其他数据集只列出；要让所有数据集参与，加 `--all-datasets`；用 `--groups` 点名调度组时，按这些组的全部数据集判定。需要判断某次运行时，检查对应运行与数据集的结果。

`cne serve` 的「操作 → 今日」先给出日更、定时、数据源、写入和待处理失败。没有缺口或落后时，覆盖和新鲜度各占一行；有问题时再展开范围和补抓入口。时间线和最近任务并排，下面是近 14 个交易日的日更。「近期日线覆盖」按湖里的覆盖计划列出待补范围，支持从该范围打开回填预览。页面上的质量报告入口可查看已有检查结果。

## 收盘发布清单 {#session-release}

日更在算出市场宽度的那一组（默认 `core`）结束后检查收盘所需的表，把结论写入 `meta/latest_release.json`；之后每组结束和全部日更结束时各再检查一次。要在收盘后读数的程序，先看这个文件：`session_date` 是期望的交易日，且 `quality_gate_ok` 为 `true`，再按 `snapshot` 读取。清理会保留这个快照，直到新的清单替换它。

检查的表是 `daily_bars`、`adj_factors`、`index_bars`、`market_breadth`、`trading_status`、`instruments` 和 `trading_calendar`。缺失、没有当天的行、仍有欠缺证券或待重算时不通过，原因列在 `quality_issues`；新闻、热榜等其他数据失败不影响结论。

`valuation_metrics` 通常在首份清单之后才落湖。它的版本也列在 `revisions` 里，落湖后清单随即更新，但缺少它不影响结论；要用当天估值的程序，自行确认快照里有当天的行。

| 字段 | 含义 |
|---|---|
| `schema_version` | 清单格式，当前为 1 |
| `market`、`lake_id` | 市场（`cn`）和湖的标识。标识取自 `meta/lake.json` 的 `lake_id`，没有时由数据目录的路径生成 |
| `session_date` | 检查的交易日 |
| `snapshot` | 通过检查的湖快照 |
| `revisions` | 各表在该快照的版本 |
| `data_versions` | 各表的口径版本，口径变化时提升。`cnequity.query.data_versions()` 返回当前安装的版本；清单里的更高，说明湖由更新的规则写成 |
| `quality_gate_ok`、`quality_issues` | 是否通过，以及未通过的原因 |
| `release_id` | 由以上除 `snapshot` 外的内容得出；收盘数据没变就不变，可用来避免重复处理 |
| `published_at_utc` | 写入时间 |

这些表没有变化时，日更保留原清单和原快照；原快照过期后只更新快照号和写入时间。

## 补数与重试 {#backfill}

先查看计划，再执行需要的数据源请求。以下是缩小到一个标的的例子，日期应替换成实际缺口。

```bash
cne sync --datasets daily_bars --symbols 600519.SH --start 2026-06-01 --end 2026-06-30 --plan
```

`--plan` 不取数、不写湖。确认计划后去掉它会发起采集。`--datasets` 可以列多个数据集，逐个回补，遇到第一个失败就停。初次建湖中断可重跑相同的 `cne init`，或直接 `cne sync`；日更失败的日期会被下一次 `cne sync` 重新补问，要重跑某个运行用 `cne run retry --run-id`。`--profile delisted`、`--exchange`、`--workers` 等只属于个别数据集的选项仍在 `cne backfill` 上。只提供当前快照的数据集可能无法补回过去的缺口。

??? note "导入更早的分钟线"

    `minute_bars` 只能回补到约 95 个交易日前，`minute_bars_5m` 约 491 个交易日，更早的历史可以从自己的文件导入：

    ```bash
    cne import minute-bars bars-2021.parquet --frequency 1m
    ```

    文件为 parquet 或 csv，列与 `cne contract show minute_bars` 一致：K 线按收盘分钟标注（09:31 到 15:00，没有 13:00），成交量单位是股，价格不复权。h5 等其他格式需要先自行转换。不加 `--apply` 只报告每个「股票-交易日」会被收下还是拒绝；加上后才写湖。

    每个股票-交易日要么整天收下，要么整天拒绝。成交额、成交量和最后一根 K 线的收盘价必须与湖里的 `daily_bars` 一致，所以单位为手、复权价格、按开盘分钟标注的文件都会被拒绝。源端仍能提供的日期请用 `cne sync` 回补；湖里已有的股票-交易日不会被覆盖。导入的行 `source` 为 `user_import`，每次导入的文件 sha256 和拒绝原因记录在 `meta/imports/` 下。

| 现象 | 检查 |
|---|---|
| 查询不到新数据 | 确认 `cne config path`、配置的 `data.root`、覆盖区间与发布状态。 |
| 源拒绝请求或超时 | 先运行 `cne doctor --online`（查新版本和主要数据源）和 `cne sources limits`。需要验证连通性时用 `cne sources probe --list` 选源，再做有限探测，例如 `cne sources probe --only tdx_protocol`。 |
| 命令先显示「等待轮到它」 | 写湖的命令（`sync`、`backfill`、`run …`、`derive`、带 `--apply` 的修复等）都在湖的任务队列里排队：与正在运行或排在前面的任务冲突时等它们结束，再在当前终端里运行，不再报「被占用」。排队按优先级：当天的日更和事件流最先，其次日更后的维护、重试，再次 `sync`、`derive`，回补、修复等最后；正在运行的任务不会被打断。等候时按 Ctrl-C 取消；操作页能看到并取消它。要关掉终端后继续跑，加 `--detach` 交给执行进程，输出写到提示的日志文件。 |
| 有活动写入或锁冲突 | 查运行状态和进程，等待持锁任务结束。锁文件存在本身不能证明仍有活动进程。 |
| 提示需要升级 | 按对应版本的[升级说明](../getting-started/installation.md)处理。 |

更多症状见[故障排查](troubleshooting.md)。参数以 `cne <命令> --help` 为准，执行前可查[联网与写入清单](../operations/cli-surface.md)。

## 快照、查看与恢复 {#backup-and-restore}

```bash
cne snapshot create baseline --dataset daily_bars
cne snapshot verify baseline
cne snapshot restore baseline /path/to/empty-restored-lake
```

!!! warning "恢复到新目录或空目录"

    恢复目标须为新目录或空目录，恢复后用独立配置指向该目录并验证查询。

快照包含选定数据集。元数据备份只能恢复记录，完整的数据恢复还需数据文件。维护还把 `meta/raw` 里已结束的原文采集日各备份一次，存成备份目录下的 `raw/<数据集>/source=<来源>/captured_date=<日期>.tar`，不轮换；丢失的一天可用 `tar -xf <文件> -C <数据目录>/meta` 放回原处。日更和维护可能按保留设置清理旧版本。需要长期重现研究结果时，提前保存对应快照。

本机 `cne serve` 的操作页可以发起支持的维护任务，设置页可管理付费来源密钥与取数开关（见[凭证配置](../getting-started/configuration.md#credentials)）；只查看时可以使用 `--read-only`。升级前保留可独立恢复的数据副本，参见[安装与升级](../getting-started/installation.md)。

## 下一步 {#next}

| 想做什么 | 去看 |
|---|---|
| 按症状排查错误 | [故障排查](troubleshooting.md) |
| 调整配置与凭证 | [配置参考](../getting-started/configuration.md) |
| 升级到新版本 | [安装与升级](../getting-started/installation.md) |
| 查看命令的联网与写入 | [联网与写入清单](../operations/cli-surface.md) |
