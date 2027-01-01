# 联网与写入清单

由 `scripts/dev/sync_docs.py` 从 Click 命令注册表核对。‘执行时’指运行命令主体；`--help` 不执行。参数以 `cne <命令> --help` 为准，常见操作见[更新与排障](../operations/runbook.md)。

| 命令 | 第三方取数 | 本地效果 |
|---|---|---|
| `cne audit` | 条件 | 读取湖、输出审计；启用外部对照时访问源 |
| `cne backfill` | 执行时 | 补历史并写暂存与发布数据；--plan 仅读配置和状态 |
| `cne check` | 无 | 读取状态、新鲜度、审计结果与统计；统计过期时重算，--full 重跑全湖审计 |
| `cne config create` | 无 | 写一个继承内置默认值的个人配置；已存在时需 --force |
| `cne config diff` | 无 | 只读：报告配置相对内置默认值缺少的步骤和设置 |
| `cne config path` | 无 | 只读：显示生效的配置、来源和指向的湖 |
| `cne config show` | 无 | 只读：打印生效配置，--defaults 列出全部默认值 |
| `cne config upgrade` | 无 | 先备份再加入新版本的调度步骤；--minimize 改写为继承默认值；--dry-run 不写文件 |
| `cne config validate` | 无 | 只读：校验配置 |
| `cne contract diff` | 无 | 读取契约并输出差异 |
| `cne contract layers` | 无 | 只读：按 core / optional 两层列出注册数据集 |
| `cne contract show` | 无 | 读取契约；指定输出路径时写文件 |
| `cne contract validate` | 无 | 校验契约 |
| `cne decision-data cash-rights` | 无 | 读取湖并输出决策资料 |
| `cne decision-data payment-gaps` | 无 | 读取湖并输出决策资料 |
| `cne decision-data stock-terms` | 无 | 读取湖并输出决策资料 |
| `cne delisted status` | 无 | 读取退市状态 |
| `cne derive` | 条件 | 不带名字只列出目标；带名字才写派生数据。adj_factors 等模式可访问源 |
| `cne doctor` | 条件 | 离线检查配置与环境；--online 向 PyPI 查询新版本，并探测通达信、上交所、深交所和东方财富 |
| `cne import minute-bars` | 无 | 默认只读预览；--apply 写入早于源端历史范围的本地分钟线，每个股票-交易日都与日线核对，不覆盖湖里已有的日期；记录文件哈希 |
| `cne import shfe-archive` | 无 | 默认只读预览；--apply 校验本地上期所年度包后写入缺字段的日线行，不覆盖已有主键，保存原包证据 |
| `cne init` | 条件 | sample 离线；demo/quick/full 取数；layout-only 创建目录 |
| `cne locks` | 无 | 只读：逐个尝试锁、不等待，列出持有者 |
| `cne mcp` | 条件 | 默认读湖；--live 可取源数据；--http 监听本地端口 |
| `cne migrate` | 条件 | 默认预览待执行的迁移；--only 指定迁移；--apply 执行并记录结果。所选迁移可访问来源或清理被取代的数据文件 |
| `cne profile list` | 无 | 列出内置范围 |
| `cne profile show` | 无 | 显示内置范围 |
| `cne query` | 条件 | SQL 读湖；按需数据缓存未命中或刷新时取数 |
| `cne quote` | 执行时 | 向腾讯/新浪/通达信请求实时行情、板块排行、涨跌停池、异动或期权链并输出；有湖时只读补名称、涨跌停、市值、连板数、利率和期权到期日；不写入 |
| `cne realtime record` | 执行时 | 交易时段内按间隔向腾讯/新浪/通达信请求 [quote_snapshots] 范围的行情，变化的行写到数据目录下的暂存区，收盘后退出；下一次日更发布 |
| `cne repair adj-factors` | 仅 --refresh-sources 联网 | 默认离线预览并保存计划；--apply 发布有证据支持的修正、保留旧版本和未解决提示，分批保存历史进度 |
| `cne repair bar-amounts` | 仅 --apply 时 | 默认只读预览；--apply 请求通达信核对新浪补的日线，只补成交额，不改价格与成交量 |
| `cne repair bar-turnover` | 仅 --apply 时 | 默认只读预览；--apply 请求 Baostock（--peer-review 另请求交易所历史、通达信与东财）整行替换成交额异常的沪深股票日线 |
| `cne repair bse-tip-turnover` | 仅 --apply 时 | 默认只读预览；--apply 请求北交所行情板，只补最近一个交易日的成交额 |
| `cne repair delisted-actions` | 仅 --apply 时 | 默认只读预览；--apply 从 Baostock（沪深）或同花顺（北交所）补已退市证券的历史分红除权并写湖 |
| `cne repair ex-dates` | 仅 --apply 时 | 默认只读预览；--apply 按给定除权日逐日向东财请求历史除权行并写湖 |
| `cne repair financial-originals` | 仅 --refresh-sources 联网 | 默认离线回放原始定期报告；--apply 追加能明确识别的合并报表当期数，经修复门禁发布并保留已有版本和真实采集时间 |
| `cne repair fund-no-print` | 仅 --refresh-sources 联网 | 默认离线预览；联网采证会归档报表并更新缓存；--apply 保存基金竞价日线覆盖证明、结清对应欠账并刷新水位，不生成日线或停牌行 |
| `cne repair fund-no-trade` | 是 | 对欠着的基金交易日，同时问 TDX 日 K 与交易所自己的基金日 K；两者都不列的交易日即当天无成交，--apply 记为"已答复、无数据"，不生成日线；任一来源列出的交易日仍欠着，留给回补 |
| `cne repair index-history` | 仅 --refresh-sources 联网 | 默认离线回放所选深证成指或科创50的已核验官方附件目录；--apply 按生效日替换完整历史名单，保留官方实际日期权重及旧版本；未知历史权重为空 |
| `cne repair index-snapshots` | 仅 --refresh-sources 联网 | 默认离线回放官方文件；--apply 按实际日期替换完整指数成分快照及真实权重，经修复门禁发布并保留旧版本 |
| `cne repair mark-lost` | 无 | 默认只预览窗口里仍欠着的格；--apply 在湖的答复账里把它们记为「已确认丢失」并附上 --reason，规划器不再问，审计和数据集列表会列出；期货、期权日线按交易所回执算欠，窗口里仍欠着的回执同样记为丢失；--withdraw --apply 撤回，重新算欠；之后真有数据写入照常算已覆盖 |
| `cne repair minute-bars` | 仅 --fetch-ticks | 默认离线预览分钟线核对结果，--apply 发布并记录订正。--history 查看批次，--show 查看逐根证据，--undo 配合 --apply 撤销整批 |
| `cne repair payment-dates` | 仅 --apply 时 | 默认只读预览；--apply 用已审发行人公告（巨潮、北交所）与 Baostock 修复现金到账日，经回填门禁发布 |
| `cne repair session-rows` | 无 | 默认只预览：期货、期权日线里某个交易日最近一次完整读取（回执）不再列出、却仍在湖里的行；--apply 删掉这些行、发布新版本并结清回执，删掉的行归档在 meta/repairs/removed；只有删掉后该交易日与回执完全一致才动 |
| `cne repair statement-dates` | 无 | 默认只预览：东财标成次年报告日、而财报预约披露表或同一份报告的其他报表给出真实日期的历史财报数据；--apply 在一个版本内改回真实披露日，标为重建（reconstructed）并归档原行；重述和没有这类证据的报告期保持不变 |
| `cne repair ths-bars` | 仅 --apply 时 | 默认只读预览；--apply 对与当天新浪行情对不上的同花顺日线重新请求同花顺，新取的与新浪一致才整行替换 |
| `cne repair valuation-outage` | 仅 --apply 时 | 默认只读预览；--apply 请求东财数据中心估值报表补断档窗口，取到全市场才写入 |
| `cne run clean` | 无 | 先预览过期文件；交互终端分两次确认历史版本和已合并且不在使用中的 staging；正在使用的数据和 staging 不自动删除；定时和非交互只预览；显式 --reconcile-runs 可修改运行状态 |
| `cne run compact` | 无 | 将已结束、未发布的暂存数据发布到湖 |
| `cne run daily` | 执行时 | 增量取数并写湖；默认含全部调度组与事件流 |
| `cne run events` | 执行时 | 事件取数并写湖 |
| `cne run maintain` | 执行时 | 日更后的维护：重试旧欠账、执行湖内证据足以支持的修复（包括按规则判定没有日线的交易日）、重算输入因此变化的派生数据、检查审计与新鲜度、探测源、应用湖目录保留策略、轮换元数据备份、备份已结束的原文采集日、删除超过 7 天且无人持有的锁文件，并预览常规清理 |
| `cne run retry` | 执行时 | 重试失败范围并写湖 |
| `cne schedule install` | 无 | 确认后为当前用户注册系统定时任务（launchd/cron/任务计划），写定时设置；保留面板设置的备份与事件流；--events 按配置的 [[job.events.schedules]] 运行事件流 |
| `cne schedule remove` | 无 | 确认后停用定时并注销系统任务；正在运行的任务继续 |
| `cne schedule status` | 无 | 只读：系统定时任务状态与最近一次检查 |
| `cne serve` | 条件 | 启动湖面板。回环地址可从操作页发起白名单内的取数与日更；--read-only 关闭写入口；远程取数须 --allow-remote-ops；存储清理仍须网页确认；取数开关经预览确认后写回配置并备份，不因此启动取数 |
| `cne snapshot create` | 无 | 创建本地快照 |
| `cne snapshot delete` | 无 | 删除本地快照，并解除它带来的失效保留引用 |
| `cne snapshot export` | 无 | 导出本地快照 |
| `cne snapshot import` | 无 | 导入本地快照 |
| `cne snapshot restore` | 无 | 恢复本地快照到目标目录 |
| `cne snapshot verify` | 无 | 校验本地快照 |
| `cne sources limits` | 无 | 读取出口预算、冷却及本地欠账；不探测源 |
| `cne sources policy` | 无 | 读取源政策 |
| `cne sources probe` | 条件 | --list 离线；探测时访问源并写报告 |
| `cne sources resilience` | 无 | 读取登记源与探测证据；可写报告 |
| `cne sources slo` | 无 | 读取探测历史并写统计 |
| `cne sources substitutes` | 条件 | 默认读报告；--probe 访问源 |
| `cne stats rebuild` | 无 | 重建本地统计 |
| `cne stats show` | 无 | 读取本地统计；过期或明细视图需要时自动重算 |
| `cne status` | 无 | 读取运行状态与数据集覆盖 |
| `cne storage catalog-retention` | 无 | 预演只读；--apply 让湖目录过期旧快照，并删除超过宽限期的文件 |
| `cne storage compact` | 无 | 预演只读；--apply 把已稳定分区的小文件合并成约 64 MB 的文件并发布为新版本，行不变 |
| `cne storage explain` | 无 | 读取版本保留依据 |
| `cne storage export` | 无 | 只读湖；把湖目录里已发布的数据集导出成普通 Parquet，只写 --out 指定的目录 |
| `cne storage hold` | 无 | 增加对象保护，可用 --until 指定最后一天；保护期间自动清理不删除它 |
| `cne storage import` | 无 | 校验并登记已审核的保留与案例；只增加保护 |
| `cne storage inspect` | 无 | 读取版本与保留原因 |
| `cne storage plan` | 无 | 预览自动清理现在会删除哪些代；不删除数据 |
| `cne storage raw-external` | 无 | 登记外置原文目录；本地保留来源记录，不移动或删除文件 |
| `cne storage raw-pack` | 无 | 把早于 [raw_archive].pack_after_days 的原始归档日期打包成 Parquet，核对后删除散文件；不加 --apply 只预览 |
| `cne storage release` | 无 | 解除指定版本的手动保留（案例依赖保留不变）；`case/<编号>` 解除整个案例及其全部保留 |
| `cne storage usage` | 无 | 读取磁盘占用：各部分的文件数、占用和删除至少能释放的空间（识别 APFS 克隆），以及湖数据文件的目录状态 |
| `cne storage verify-catalog` | 无 | 只读；核对发布进湖目录的每个修订，其快照里的行与发布时记录的摘要是否一致 |
| `cne sync` | 执行时 | 日更（先续跑没完成的 init）、按数据集补到最新或回补窗口，写暂存与发布数据；--plan 仅读配置和状态 |
| `cne ths-official backfill` | 执行时 | 调用凭证源并补缺 |
| `cne ths-official capture` | 执行时 | 调用凭证源并写对照证据 |
| `cne ths-official repair-bars` | 执行时 | 预演也取数；--apply 写修复 |
| `cne ths-official resource-sectors` | 执行时 | 预演也取数；--apply 写暂存 |
| `cne upgrade` | 条件 | 预览检查扩展和磁盘，可能下载缺少的扩展；--apply 默认先备份湖的记录，再运行所欠迁移并清理已被取代的旧文件。迁移可能取数 |
| `cne verify` | 条件 | 默认本地校验；--repair 访问源并修复 |

## 改名对照

| 旧命令 | 当前命令 |
|---|---|
| `cne clean` | `cne run clean` |
| `cne compact` | `cne run compact` |
| `cne demo` | `cne init --profile demo` |
| `cne retry` | `cne run retry` |
| `cne servers` | `cne sources probe --only tdx_protocol` |
| `cne stability` | `cne verify --runs` |
| `cne verify-bars` | `cne verify --bars --start <date>` |
