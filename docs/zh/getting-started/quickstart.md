# 快速开始

三步：先离线跑通一条查询确认安装没问题，再选真实采集范围建湖，最后在浏览器里查看并保持每天更新。

## ① 离线读到第一条结果 {#offline-sample}

在空的工作目录运行以下命令，不需要联网取数，也不需要任何凭证。系统要求见[安装](installation.md)。

```bash
python -m pip install cnequity
cne init --profile sample
cne query --config configs/cnequity.sample.toml --sql "SELECT symbol, trade_date, close, source FROM daily_bars ORDER BY trade_date DESC LIMIT 5"
```

`sample` 将合成数据写入 `data/cnequity-sample/`。结果中的 `source=mock` 表明它只适用于安装和查询验证。

!!! tip "完全离线的机器"

    首次建湖时，DuckDB 会下载 `ducklake` 和 `sqlite_scanner` 扩展。完全离线时，先把与 DuckDB 版本和平台匹配的 `.duckdb_extension` 文件放进同一个目录，再将 `EQUITYLAKE_EXTENSION_DIR` 设置为该目录。缺扩展导致初始化失败时，补齐扩展后可在原目录重跑。

## ② 选择真实采集范围 {#init-scope}

| 命令 | 范围 |
|---|---|
| `cne init --profile demo` | 用真实来源采集少量标的和近期日线，写入独立 demo 湖。查询时使用 `configs/cnequity.demo.toml`。 |
| `cne init` | `quick`，在配置的证券范围内建立最近约三年的主干数据。 |
| `cne init --profile full` | 同一证券范围，更深的历史。默认回填起点为 2016-01-01，实际覆盖依数据集和来源而定。 |

真实初始化的耗时取决于历史范围、源端响应和网络。中断后重跑同一条 `cne init` 续跑。结果为 `degraded` 时，用 `cne check` 和 `cne status --datasets` 查看覆盖缺口；[日常更新](../operations/runbook.md#results)说明退出码与验收。

!!! note "先定数据目录"

    正式初始化前，如需指定数据目录，可先运行 `cne config create --data-root /path/to/lake`。默认会使用当前目录已有的 `configs/cnequity.toml`，或用户级配置。用 `cne config path` 确认生效路径。

## ③ 查看湖并保持更新 {#browser}

```bash
cne serve --read-only
```

打开 <http://127.0.0.1:8787> 查看样例行、覆盖与运行状态。打开样例湖或演示湖时，添加对应的 `--config`。正式湖完成初始化后，可用 `cne sync` 更新。

![cne serve 控制台中的离线样例日线与数据来源](../assets/cne-serve-sample.zh.png)

## 下一步 {#next}

| 想做什么 | 去看 |
|---|---|
| 取复权行情、PIT 财报、历史股票池 | [查询与研究](../query/guide.md) |
| 查有哪些数据、覆盖到哪 | [数据覆盖](../datasets/catalog.md) |
| 设置每天自动更新、处理缺口 | [日常更新](../operations/runbook.md) |
| 了解湖怎么工作 | [整体设计](../architecture/overview.md) |
