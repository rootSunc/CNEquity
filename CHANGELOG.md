# 更新日志

这里记录面向用户的主要功能、修复与兼容性变化。历史版本中的命令名反映当时的接口；当前用法以 [联网与写入清单](docs/zh/reference/cli-surface.md)为准。升级前阅读[升级与兼容性](docs/zh/getting-started/installation.md#升级与兼容性)。

## [Unreleased]

- 前十大股东（`top_holders`）改由统一的取数内核请求东方财富十大股东和十大流通股东报表：回补按季度取窗口，超过 100 页时按证券代码接着往后取；日更照旧先按公告日读流通股东，再按每个出现的报告期读十大股东。某一页失败时照旧保留已取到的行、窗口记为仍欠，长时间的取数照旧每 20 页记一行进度。至此三个股东类数据集都不再使用旧的数据中心翻页代码。与原实现实测对照：日更一周 2,365 行、2025 年三季度 110,600 行（247 页）、2010 年二季度 34,186 行，逐行一致。
- 股东户数（`shareholder_counts`）改由统一的取数内核请求东方财富股东户数报表。2016 年以来每年的户数披露都超过数据中心 100 页的上限（2025 年 133 页、66,221 行），取数内核的东方财富报表请求现在能按证券代码接着往后取，被上限截断的那组代码会单独补齐；股本结构也改用这个办法。分页途中报表条数变多、但去重后没有超过声明数时照常接受。与原实现实测对照：日更窗口 8,489 行、2025 年 52,710 行、2016 年 23,574 行、2010 年 7,430 行，逐行一致。
- 股本结构（`share_structure`）的东方财富股本变动报表改由统一的取数内核请求：每个日期窗口一个按代码排序的分页查询，服务器繁忙时最多问 5 次；某一页失败时照旧保留前面已取到的行、这个窗口记为仍欠。线路不通时现在第一次就报来源不可用。与原实现实测对照：日更 30 天窗口 782 行、2016 年 10,126 行（66 页）、2025 年 12,687 行、两只证券的全部历史 79 行，逐行一致。
- 日线补缺用的上交所日 K（交易所基金按股计的成交量）和换手率复核用的上交所日 K、深交所历史日行情，改由统一的取数内核请求：仍走交易所的共享限速，连接中断时重试两次。换手率复核照旧把每份答复存进原始归档；补缺的答复在 `[raw_archive]` 列出 `daily_bars` 时保存。同花顺、Baostock、同花顺官方接口留到各自的来源族一起迁，东方财富 push2his（已由 `push2_paused` 暂停）不动。与原实现实测对照：4 只基金的日 K 共 9,581 行、换手率复核的 4 个目标，逐行一致。
- 新浪日线（K 线补缺、退市证券历史与存续探测、日线修订门的同日对照快照）改由统一的取数内核请求。K 线每次只发一次，重试、429/456 冷却和本次运行的熔断仍由调用方按原来的新浪规则处理；批量行情改走和商品期货相同的新浪线路，5xx 和限流按新浪规则重试。`cne sources probe` 和新浪重试现在也认得内核返回的 HTTP 状态。与原实现实测对照：35 只证券（含退市、北交所、基金和从未上市的代码）的全量与近期 K 线共 94,151 行、存续探测结果、全市场批量行情 7,655 行，逐行一致。
- 交易所官方看板（上交所股票与基金看板、深交所股票与基金日报表、北交所行情分页）改由统一的取数内核请求：日线的当天快照和交易状态共用同一套请求，原来各自的解析不变。每份看板的原始答复都存进原始归档（`meta/raw/exchange_boards`，不论 `[raw_archive]` 怎么设置都会保存），5 分钟内校验通过的那份直接复用，一次运行里每份看板只下载一次，替代原来的 `meta/source_cache/exchange` 和 `meta/source_cache/bse`（这两个目录已不再读取，可以删除）。2026-11-26 收盘后实测，交易所日线快照 5,222 行、北交所日线快照 357 行、交易所交易状态 5,224 行、基金状态 2,077 行、北交所状态 357 行，与原实现逐行一致；每天的归档约 550KB。
- 日线逐只向通达信取 K 线（日更主扫描、北交所历史、成交额与换手率修复、`cne sources probe`、MCP 实时查询）改由统一的取数内核请求：每只证券按页往回翻，回补时照旧先定位窗口；某一页发送失败时先重连再试一次。一批证券共用一条连接；某只证券总共超过 30 秒时关闭这条连接，这批剩下的证券留给覆盖检查和其他来源，和原来一样。Linux 进程池里原来用 `SIGALRM` 打断卡住的读取，现在各平台都用同一个超时办法：实测通达信客户端在等 socket 时不占用 GIL，等待中的线程不会卡住其他线程。`[raw_archive]` 列出 `daily_bars` 时，服务器回的原帧存进原始归档。与原实现实测对照（224 只证券，含 25 只北交所），单日、11 月增量、2016 年回补、2001 年至今回补逐行一致，请求数也相同。
- 通达信批量行情（每包 80 只）改由统一的取数内核请求：日线收盘后的当天快照和除权除息每天识别除权证券共用同一套请求与解帧。除权识别此前不经过通达信的共享限速，现在和其他通达信请求一样排队。2026-11-26 收盘后实测，7,979 只沪深证券的 6,798 根当天日线与原实现逐字段一致，识别出的 9 只除权证券相同。
- 分钟线（`minute_bars`、`minute_bars_5m` 等）改由统一的取数内核向通达信请求：每只证券一个逻辑请求，按页往回翻，回补时照旧先定位窗口；`[minute_bars].fetch_workers` 条线程各持一条连接并发发送，仍受通达信的共享限速。某一页发送失败时先重连再试一次，不再直接判这只证券失败。每批开始时先建一条连接，线路不通时整批照旧立即失败。`[raw_archive]` 列出分钟线数据集时，服务器回的原帧存进原始归档（全市场每周约 450MB，默认不存）。与原实现对 161 只证券实测对照：1 分钟、5 分钟、回补三种窗口的分钟键完全相同，每只每天的成交量和成交额合计逐一相同；少数分钟的价格和成交量在两次抓取之间不同，是通达信按抓取时刻归属分钟边界成交造成的，原实现连抓两次也会出现。
- 指数日线（`index_bars`）改由统一的取数内核向通达信请求：8 个指数每只一个逻辑请求，按页往回翻，回补时照旧先定位窗口、最后复查最新一页。某只指数失败或为空时只重问这一只，最多换三次服务器，不再每次把 8 只全部重问一遍。与原实现实测对照，单日、11 月增量、2016 年回补、2005 年至今全量回补（37,091 行）逐行一致。`[raw_archive]` 列出 `index_bars` 时，服务器回的原帧存进原始归档，可以离线重放。
- 除权除息（`corporate_actions`）向通达信请求 xdxr 改由统一的取数内核发送：每只证券一个请求，原始归档里存的仍是服务器回的原帧，现在可以离线重放还原成事件行。用 2026-11-20 周扫归档的 8,133 只证券重放，74,409 行事件与原实现逐行一致。全市场周扫每个分块仍只建一条连接，连接断开时重连一次再算失败。东方财富分红报表（`RPT_SHAREBONUS_DET`）同样改由取数内核请求：每日窗口一个请求、指定除权日一个请求，回补按除权日倒序翻页到 2015-09-29（实测 78 页）；与原实现对同样的查询逐行一致。东方财富线路不通（超时、连接被拒）时现在第一次就报错，不再算作解析失败。
- 公告索引（`announcement_index`）改由统一的取数内核请求巨潮：每天一个查询，超过 100 页时照旧按市场、板块、行业、公告类别切分并核对总数，切分对不上再按排序和股票分组补齐；每一页都存进原始归档，可以离线重放整天的切分。用归档里 2,987 次单日抓取对照：2,899 次与原实现逐行一致，62 次是当时就没走完的抓取，两边都无法还原；另有 23 个年报季的密集日，原来的离线重放无法还原，现在能还原，并与湖里的数据一致。行为变化：同一条公告在一个板块下带正常代码、在另一个板块下带"股票代码,债券代码"时，原实现保留后者、因代码无效丢掉整条，现在保留代码正常的那条（2017-04-20、2017-08-29 的回补各多出 4 条）。不再使用分页检查点，`meta/checkpoints/announcement_index` 可以删除。
- 商品期货主连日线（`commodity_bars`）每次运行每个合约只请求一次。新浪的接口每次返回合约的全部历史，此前周度运行按天逐日取数，再复查一遍外盘，同样的 16 份历史要下载约 6 遍（2026-11-20 的运行约 81 个请求）；现在响应存进原始归档（`meta/raw/commodity_bars`，每次约 1.4MB），10 分钟内直接复用。2020 年以来的 25,985 行与原实现逐行一致。东方财富 push2his 的可选路径（自 2026-08 起没有再写入过数据）一并移除。
- 社融（人民银行统计表）不再使用 `meta/source_cache/pboc` 缓存，改为存进原始归档（`meta/raw/macro_indicators/source=pboc`）并在有效期内直接复用：统计索引 1 小时，最近两年的栏目页和工作簿 1 天，更早的 30 天。不论 `[raw_archive]` 怎么设置都会保存，因为它替代的就是原来的缓存。实测首次 37 个请求，之后的运行为 0；取到的 142 个月份与原实现完全一致。旧目录 `meta/source_cache/pboc` 已不再读取，可以删除。
- `[margin_trading] source = "eastmoney"` 时，融资融券每天的原始响应（约 9 页，压缩后约 140KB）存进原始归档（`meta/raw`），解析规则修正后可以离线重放，不必重新请求。取数结果不变：2026-11-24 新旧两条取数路径各 3,895 行逐行一致。默认的交易所路径（`source = "exchange"`）不受影响。
- 日线修订门的同日对照源默认改为新浪批量行情（`[[failover.datasets]]` 的 `backup = "sina"`）：全市场约 8–10 次请求，不再依赖东方财富 push2。2026-11-24 实测对比 7,669 只，收盘价全部一致。比对成交量时，不足一手（100 股）的差异不再算作偏差：TDX 行情和东方财富按手计、新浪按股计，小基金的零头会被误判。已有配置里写了 `backup = "eastmoney"` 的照旧使用东方财富。
- 日线补缺不再请求东方财富 push2：最新一天 TDX 缺的股票不再用 push2 的全市场快照补，多日补缺链里去掉了东方财富 K 线（push2his）这一环。缺口改由交易所、新浪、同花顺、Baostock 依次补。东方财富作为日线对照源的每日快照（`[[failover.datasets]]` 的 `backup = "eastmoney"`）不变，现在有缺口的日子也照常抓取。
- ETF/LOF 的上市日期改为先查沪深交易所的官方基金列表（两次请求，覆盖绝大多数基金），不再只在开启 `ingest_listed_funds` 时才查。此前默认配置下没有日期的基金直接问东方财富 push2，push2 不可用时就一直没有日期。
- 原始归档（`meta/raw`）按天打包：`cne run maintain` 把早于 `[raw_archive].pack_after_days`（默认 7，0 关闭）的日期目录各合成两个 zstd 压缩的 Parquet 文件（原始响应和请求记录各一个），写完逐条核对哈希后才删除原来的散文件；读取、重放、快照导出和按请求查找都照旧可用，记录路径不变。此前每个响应单独存一个 gzip 和一个 JSON，绝大多数只有几 KB，按块分配后占用远大于内容；同一天的响应彼此相似，合在一起压缩后磁盘占用通常降到原来的四分之一左右，每天只剩两个文件。新增 `cne storage raw-pack`（不加 `--apply` 只预览）。
- 修复：全新的 `cne init` 只取到退市股票的日线，在市的几千只股票一行都没取（结果为 `degraded`）。建湖时退市股票的回补先把这一百来只证券发布成了证券列表，而本次运行取到的完整列表还在暂存区，日线的取数范围只读了已发布的那份。现在取数范围同时包含暂存区里已发布列表还没有的证券。
- **行为变化：** `[storage.free_space]` 的 `warn_gb`、`stop_gb` 默认改为 `"auto"`，按湖所在磁盘的大小取值：`warn_gb` 为磁盘的 15%（最多 50GB），`stop_gb` 为 5%（最多 10GB）。此前固定为 50GB 和 10GB，50GB 左右的磁盘上会一直告警并让每日维护判为失败。显式写了数字的配置不受影响。
- `cne doctor` 在 DuckDB 某项内存上限超过本机内存一半时给出警告，并指向小内存机器的配置建议。在 Linux 容器里按容器的内存限制计算。
- `cne status` 的运行摘要新增 `peak_memory_bytes`：这次运行的峰值内存，用来判断内存上限还能不能调高。
- Linux 上 `cne storage usage` 的「删除后至少能释放」能识别 btrfs、XFS 的 reflink 克隆，不再把共享的块算成可释放。
- Windows 上也能查看卡住的运行停在哪里：按日志提示在临时目录创建 `cne-stack-<pid>` 文件，所有线程的调用栈写到 stderr（Linux 和 macOS 仍用 `kill -USR1`）。
- `cne run maintain --notify` 和定时维护的桌面通知扩展到 Linux 桌面（`notify-send`）和 Windows（系统通知），此前只有 macOS。
- **不兼容变更**：不再升级 0.25.0 之前建立、且没有完成 0.25 升级的湖。这样的湖在写入、`cne migrate`、`cne upgrade` 时报错，`cne doctor` 报错误，提示先安装 cnequity 0.25.x 运行 `cne upgrade --apply`，再装回本版本；已完成 0.25 升级的湖不受影响。0.25 的 26 个迁移及只为它们存在的修复代码一并移除，`cne upgrade` 只运行之后版本新增的迁移；0.25.0 之前格式的快照（format 1）也只能用 0.25.x 恢复。
- **不兼容变更**：湖只从湖目录读取修订，不再读 `meta/revisions` 下的指针和回执文件，也不再有按代目录管理的历史版本。`cne storage plan` 改为预览自动清理会让多少个历史快照过期（输出 `snapshots_expired`、`snapshots_kept`）；`cne run clean` 不再预览或询问删除历史代，JSON 去掉 `revision_generations`，湖目录快照的过期照旧；面板的历史版本删除只处理湖目录快照，旧版本生成的、选了代目录的删除计划会被拒绝，需要重新生成。没有 `meta/storage.json` 的目录不算湖，`load()` 和 SQL 视图照旧直接读其中的 Parquet。
- 修复：按修订号读取一个已被自动清理过期的修订时，此前报“没有数据，请运行 `cne init`”，现在说明该修订已不再保留，并提示用 `cne storage hold` 保留修订；发布后的自动清理报告实际释放的字节数（此前恒为 0）。面板的历史版本删除如果在湖目录快照已过期、日志还没记下时中断，重试时会被当成计划已过时而永远无法继续，并挡住之后所有清理；现在重试会认出已过期的快照，接着完成。

## [0.25.0] — 2026-11-24 · 数据、修订和抓取台账全部收进湖目录，旧目录布局退役，升级需运行一次 `cne upgrade --apply`

- **升级步骤（不兼容变更）：** 升级后运行一条命令：`cne upgrade --apply`（不加 `--apply` 先预览）。它先检查这台机器能不能完成升级（湖目录需要的 DuckDB 扩展、磁盘空间），检查未通过时停止迁移并报告原因；然后把湖的记录备份到 `backups/upgrade-<时间>/`，把每个已发布的数据集登记进湖目录、逐行核对，全部一致后才切换，再运行其余还欠的迁移（其中 `revision-records` 把修订记录导入湖目录，`drop-generations` 删除旧发布方式留下的目录，不可恢复，见下），全程显示进度。支持硬链接时链接数据文件，否则需要空间复制；中途停下可以重跑，从停下的地方继续。升级完成前 `cne run`、`cne backfill`、`cne derive`、`cne repair --apply` 都拒绝写入并提示运行 `cne upgrade`，读取不受影响，定时任务在升级后的下一次运行自动恢复。升级会清理旧布局，需要回退时使用升级前的数据副本。扩展首次使用自动下载；官方扩展站点连不上时设置 `EQUITYLAKE_EXTENSION_DIR` 或 `EQUITYLAKE_EXTENSION_MIRROR`。
- **升级路线**：0.25.x 是能升级 0.24.0 及更早湖的最后一个版本系列。之后的版本只升级 0.25.0 起的湖格式；更早的湖先装 0.25.x 并完成 `cne upgrade --apply`，再继续升级。
- 新增[升级到 0.25.0](https://rootsunc.github.io/CNEquity/getting-started/upgrade-0.25/) 页面：是否需要升级、升级前准备、步骤、每个迁移做什么、升级后需要调整的用法和出问题时怎么办。
- 新迁移 `archive-held-revisions`（`cne upgrade` 会运行，排在 `drop-generations` 之后）：仍被保留（`cne storage hold` 或案例依赖）的 0.25.0 之前的修订，各自转进湖目录里的一张表，文件链接而不复制，逐行核对一致后删除旧目录和回执；之后按修订号读取同样从湖目录读。保留解除后，湖目录的保留清理会删掉这张表。此前它们一直留在 `meta/revisions/data` 下，只能从磁盘目录读。
- **不兼容变更**：直接读 `curated/`、`derived/` 目录的外部工具请改用 `cne storage export`。升级会删除这两个目录下各数据集的文件。`[storage].publish` 不再决定发布方式（由湖自己的 `meta/storage.json` 决定），配置里保留它不会报错。
- **不兼容变更**：快照（`cne snapshot create`）改为新格式：每个数据集只存一份当前修订的文件，修订号和修订 id 写进 manifest，不再附带指针、回执和一份代目录副本（此前湖目录里的数据集在快照里存了两份）。只能对已在湖目录上的湖建快照，旧湖先运行 `cne upgrade --apply`。`cne snapshot restore` 恢复出的是能直接写入的湖目录湖，每个数据集保留原来的修订号和修订 id，研究里按 `revision_map` 固定的读取在恢复后的湖上照样读得到。0.25.0 之前做的快照仍能校验和恢复：恢复时会自动登记旧格式的修订和只有 Parquet 文件的数据集，再清理旧布局。其余欠下的迁移（有的要联网）留给 `cne upgrade`。
- **不兼容变更**：删除增量包命令 `cne snapshot delta create`、`verify`、`apply`。它逐字节比对 `curated/` 目录并读 `meta/revisions` 下的回执，这些在湖目录上都已不存在，在任何已升级的湖上都用不了；有保留登记的湖上它本来就拒绝运行。同步一个湖改用完整快照或 `cne storage export`。
- 修复：配置了有效 Tushare 令牌后，所有 Tushare 数据集的回补逐日返回 404、一行都写不进（[#64](https://github.com/rootSunc/CNEquity/issues/64)）。请求改为按官方协议 POST 到 `api_url` 根地址、`api_name` 放在请求体里；此前请求 `{api_url}/{api_name}`，官方服务器对有效令牌返回 404，无效令牌则在认证这一步先被拒，所以一直看起来可用。自定义 `[sources.tushare].api_url` 的兼容中继不受影响。
- 修复：按报告期（文本列）记水位的数据集（如 `financial_statement_items`）建快照时，校验把水位日期和文本报告期直接比较，报成“水位超过数据”而拒绝建快照。
- 新增 `cne upgrade`：把较早版本建的湖一步升级到当前版本，取代「读更新日志、按顺序跑若干命令」。`cne doctor` 发现湖还欠迁移时也指向它。`cne migrate` 保留，用于单独预览或重跑某一个迁移；`lake-catalog` 迁移排在所有迁移最前面，不再是可选。
- 所有写入都发布进湖目录（`lake/`），存储方式为「文件即分区」：湖里的数据文件就是写入方按数据集分区产出的文件，放在 `lake/data/main/<数据集>/<分区值>/` 下，一个文件只属于一个分区。发布时只登记新写的文件、整文件删除被替换的旧文件；取出分区是把现有文件硬链接出来，不复制。一个改动的分区在 0.24.0 的实验性湖目录里要写 3 到 4 遍（取出、合并、发布门预演、正式发布），现在只在合并时写一遍，分区里没被改到的文件原样保留。
- 新建的湖直接从湖目录开始：`cne init` 建湖时记下发布进湖目录，第一次发布时创建目录库，不写代目录，也不需要升级。
- 在 0.24.0 开启过实验性湖目录的湖，升级时会把由湖目录自己写的表重排成新布局（预览里的 `to_lay_out`），重排前后逐表核对行摘要一致，不一致就回滚。重排会临时增加磁盘占用，旧文件在保留期过后再清理。
- 所有修复和派生都不再把整个数据集还原成工作目录：计划阶段直接读已发布的行，发布时只取出要改的分区，过发布门后在一个目录事务里替换。涉及全部 `cne repair` 修复和 `adj_factors`、`industry_index`、`futures_continuous`、`option_greeks`、`minute_bars_15m/30m/60m` 的派生（日更步骤和 `cne derive` 都是）。发布门拦下时已发布数据不变，取出的分区移到 `_quarantine/` 供检查。
- 修复和派生不再在整个计算期间持有湖锁：读取、合并和发布门都不持锁，只有提交的一小段持锁。提交时若这次读过或要发布的数据集已被别的写入发布过，就拒绝并提示重跑，已发布数据不变。此前一次长的修复（如要联网取数的）会让同时运行的日更在发布时一直等待。
- 全量重算的派生（如 `futures_continuous`）只发布内容真的变了的分区：重算出的行与已发布的行除 `fetched_at` 外完全相同时不再重写。此前每次重算都会因为取数时间不同而把所有分区重新发布一遍。
- 发布门（`[quality].publication_gate`）和独立来源比对门（`revision_gate`）都可以和湖目录一起用。发布前把这次运行要改的分区照正式发布的方式登记进一份目录库的副本，审计读这份副本；副本只复制目录库，数据文件直接读湖里的，不复制也不重写。出现新增或加重的错误时，再逐个去掉候选数据集重新预演，只拦下造成错误的那个，其余照常发布。
- 新增 `cne storage export <数据集…> --out <目录> [--start 日期] [--end 日期]`：把已发布的数据集导出成普通 Parquet，供直接读文件的工具使用。按日期分区的数据集导出到 `year=YYYY/month=M/` 目录，其余导出为一个文件；目标子目录非空时拒绝。行顺序不保证。
- 分区文件一律按主键排序写出，按代码过滤的读取可以跳过行组。
- 修复读取湖目录时每次都要读几百 KB：旧的同步记录表每行带着整个数据集的文件清单，任何读取要确认「目录里是哪个版本」都得读它。记录表改为存在目录库里按键读取；第一次写入时自动迁移。
- 修复数据集只存在湖目录时几处读取找不到数据：退市后占位行、上市区间外的状态、停牌补录这几个修复读 `instruments`、`daily_bars` 是按目录找文件的，目录不存在就当作没有数据而静默不做事；复权因子派生判断「哪些代码当天还没有因子」读的是工作目录，没有工作目录时会把所有代码都当成缺因子；修复门的审计视图读不到只在湖目录里的数据集，会拦下所有 `cne repair --apply`。现在统一按已发布行读取。
- 修复从湖目录读出的时间列带的是本机时区：目录连接现在固定为 UTC，读出的 `fetched_at` 等列与写入时一致，由时间推出的日期也不随机器所在时区变化。存储的时刻本身一直是正确的。
- `cne storage catalog-retention` 报告的删除文件数改为清理前后实际减少的文件数。
- 日更维护的元数据备份（`backups/meta-*.tar.gz`）现在包含湖目录数据库，存为 `lake/catalog.sqlite`：它记录着发布进湖目录的每个修订，此前不在备份里。用 SQLite 备份接口复制，运行中写入也能得到一致的副本；数据文件不在其中。
- `cne storage catalog-retention --apply`（日更维护会运行）也删除写入中途崩溃留下、没有登记进湖目录的数据文件，同样等过 24 小时宽限期；只在已切换到湖目录的湖上、持湖锁时进行，输出新增 `orphans_deleted`。
- 修复湖目录保留从不过期快照、旧文件越积越多：快照是全湖共享的，此前给每个数据集各留一个快照保住它最近的修订，一个很少更新的数据集会因此一直留着旧快照，连带别的表被替换掉的文件都删不掉，实际上一个快照都不过期。现在一个修订从发布起到它的表下一次变化之间的任一快照都能读它，保留时为尽量多的保留修订共用最新的那一个，并把这些修订的读取移过去（记在湖目录的 `_revision_reads` 里），按修订号固定的读取照常可用。新增 `[storage.retention].keep_days`（默认 7，0 为不限）：被替换的修订只有在这么多天内当过当前修订才保留，当前修订和被持有的修订始终保留。`cne storage catalog-retention` 输出新增 `keep_days` 和 `bytes_freed`（宽限期过后可删除的字节数）。
- **不兼容变更**：保留（hold）只能有意登记：`cne storage hold`（新增 `--until 日期`，过了这一天自动解除并记入解除记录）或案例依赖。此前 `meta/` 和登记的笔记目录里任何文本文件只要出现修订号，该修订就被永久保留，扫描只增不减，快照清单、缓存、校验报告和审计笔记因此把大部分旧文件一直留在湖里；这些目录里的文件变动还会让清理和保留预览拒绝运行，直到重新登记。现在不再扫描，删除 `cne storage refresh`，`cne storage import` 只登记保留和案例，不再接受引用目录。新迁移 `explicit-holds`（`cne upgrade` 会运行，排在 `drop-generations` 之前）解除这些由文件引用得来的保留并逐条记录，手动保留和案例依赖不变；预览列出失去保护的修订、引用它们的目录，以及之后保留清理和 `drop-generations` 能释放的字节数。解除后被删掉的数据无法恢复，研究里需要长期按修订号读取的数据请先用 `cne storage hold` 登记。
- 新增 `cne storage usage`（只读，`--json` 输出完整明细）：按部分列出数据根下的文件数、占用空间和删除后至少能释放的空间，并把湖数据文件按目录状态分成当前快照在用、为旧修订保留、已过期待删除、未登记四类。快照和演练副本是 APFS 克隆、与湖共享数据块，按文件大小相加（`du`）会把能释放的空间算多；在 macOS 上这里用文件系统自己的未共享字节数，硬链接只在所有链接都在同一部分时才计入。
- 新增 `[storage.free_space]`（`warn_gb` 默认 50，`stop_gb` 默认 10，单位 GB，0 关闭）：湖所在磁盘可用空间低于 `warn_gb` 时，日更、回补和 `cne run maintain` 里的保留清理对被替换的修订只保留一天（当前修订和被持有的修订不受影响），`cne run maintain` 新增“磁盘可用空间”一节并判为失败；低于 `stop_gb` 时，运行、回补、派生和修复在取数或发布前拒绝开始并说明原因，避免把磁盘写满留下写了一半的目录库或检出。
- Linux 上快照和演练副本改用 reflink 克隆：btrfs、XFS 等支持的文件系统上几乎不占额外空间，ext4 等不支持的仍整份复制。此前 Linux 上一律整份复制。
- Windows 上运行指标记录进程的峰值内存，此前一直记为 0。
- 配置文档新增[小内存和小磁盘的机器](https://rootsunc.github.io/CNEquity/getting-started/configuration/#small-machines)：4GB、8GB 内存和 50GB 左右磁盘上建议调整的设置，以及各文件系统上副本占用的空间。
- `top_holders` 的日更不再按记录日回看 240 天。流通股东按公告日回看 30 天，全口径只取这些公告对应的记录日；回填仍按记录日分季扫描。取数时会记下每次请求、每 20 页的进度，以及每个记录日保留和因没有披露日而丢弃的行数。
- 新迁移 `drop-generations`（由 `cne upgrade` 执行，**不可恢复**）：删除旧发布方式留下、湖目录已经取代的文件，即 `curated/` 和 `derived/` 下各数据集的目录、`meta/revisions/data` 下的代目录、`meta/revisions/<数据集>/` 下的指针和回执。用 `cne migrate --only drop-generations` 单独预览清理范围。被持有的修订（`cne storage hold`、案例依赖）的代目录和回执暂时留下，随后由 `archive-held-revisions` 转进湖目录并删除，按修订号读取不受影响；`curated/` 下不是数据集的目录、湖目录没有记录的数据集原样留下并列出。仍在直接读 `curated/`、`derived/` 的外部工具必须先改用 `cne storage export`。
- 修复 `cne storage verify-catalog` 在还没有任何发布进湖目录的修订时报错（`_revisions` 表还没有摘要列）；现在返回 0 个修订。
- 新迁移 `revision-records`（`cne upgrade` 会运行；完成前 `cne run`、`cne backfill`、`cne derive`、`cne repair --apply` 拒绝写入）：把每个已发布修订的回执记进湖目录，核对每个数据集的当前修订与指针一致后，读取修订改以湖目录为准，不再读 `meta/revisions` 下的指针和回执文件。
- 新迁移 `legacy-datasets`（`cne upgrade` 会运行，排在 `revision-records` 之后）：0.24.0 及更早的离线样例湖、演示湖把数据直接写在 `curated/<数据集>/` 下、没有修订号，此前升级不登记它们，升级后读取仍能读到，但 `cne storage export`、快照和之后的写入都看不到这些数据。现在升级把这些目录发布进湖目录、核对行数后删除；已经升级过的湖再运行一次 `cne upgrade --apply` 即可补上。
- **不兼容变更**：已切换到湖目录的湖（新建的湖，或升级完成 `revision-records` 的湖）只从湖目录读取已发布的数据：`load()`、`cne query` 与 MCP 的 SQL 视图、质量检查和派生都不再扫描 `curated/`、`derived/` 下的目录。湖目录没有记录的数据集一律视为没有数据，那里残留或手工放进去的文件不会再被读到；读取当前版本时湖目录答不出来就报错，不再退回旧的代目录。按修订号固定读取（`revision=`、研究里的 `revision_map`）仍可读到升级前被持有的旧修订：`archive-held-revisions` 完成后从湖目录读，此前从磁盘上的代目录读。尚未升级的 0.24 湖照旧从目录读取。
- 修复：`cne backfill --profile delisted` 把 `delisting_events` 直接写进 `derived/delisting_events/` 目录，湖目录湖从不读那里，这一步的结果此前一直没有发布出去。现在它在自己的检出里合并（同一代码以新的分类为准）并发布进湖目录。
- 已切换到湖目录的湖里，`curated/`、`derived/` 下不能再写入任何数据文件：写到那里的文件读不到，此前会静默"写成功"。写入方一律写进检出再发布；Python 里直接调用派生函数（`compute_adj_factors`、`derive_industry_index`、`derive_option_greeks`、`derive_futures_continuous`、`derive_minute_resample`）现在必须传入 `output`（运行 id 打开的 `DerivedOutput`），不再默认写进无人发布的目录。
- 长时间运行的进程（`cne serve`、`cne mcp`）读多个湖时，只保留最近用到的少数几个湖目录连接，不再每读一个湖就多留一个（每个约占几十个线程）；修订记录的读取只用一个 DuckDB 线程。
- 读取不再在尚未升级、或还没有任何发布的湖里建出 `lake/` 目录和 `lake/maintenance.lock`（此前 `cne query`、`cne status` 等只读命令都会建）；这类湖的读取改为锁住数据目录旁的 `lake.readers.lock`。`cne upgrade --apply` 会等正在进行的读取最多 30 秒，仍有进程在读写这个湖（`cne serve`、`cne mcp`、查询或定时任务）就停下并说明，什么都不改；升级完成后删掉这个锁文件。
- `cne check` 在湖还欠升级时于结论处提示 `cne upgrade --apply`：读取不受影响，但写入（包括下一次日更）在升级前都会被拒绝。离线样例湖不再列出“欠着的键”并建议回补。
- 发布不再写 `meta/revisions/<数据集>/` 下的指针（`current.json`）和回执文件：修订只记在湖目录里，和这次发布的数据在同一个事务里提交。此前发布要先写回执、提交目录、再移动指针，中途停下会留下没有发布的回执或落后的指针，要靠维护任务修正；现在发布要么完整生效，要么不留痕迹。已有的指针和回执文件由 `drop-generations` 迁移删除。
- **不兼容变更**：`load_with_receipt()` 返回的 `revision_receipt` 和 `dataset_state()` 的 `revision_receipt`，对发布进湖目录的修订为 `None`（没有回执文件可指向）；修订号、修订 id、内容摘要等字段不变。`meta/state/<数据集>.json` 里不再有 `revision_receipt`、`revision_pointer` 两个字段。
- **不兼容变更**：移除 `load(universe="all_a")`，传入会报错。改用 `profile="legacy_all_a"`，返回同样的行；需要严格证据的研究改用版本化股票池，如 `cn_a_sh_sz_research_v1`。`universe="all_a_sh_sz"` 和 MCP `query_bars` 的 `universe` 参数不变。
- **不兼容变更**：移除 0.24.0 弃用的股票池函数第二名字 `get_universe_profile`、`list_profiles`、`show_profile`、`profile_json`，改用 `resolve_universe_profile`、`list_universe_profiles`、`show_universe_profile`；`load(universe_profile=...)` 也已移除，改用 `profile=...`。
- 维护任务检查旧版状态文件中遗留的修订字段。现行修订由湖目录记录。
- `cne storage` 的保留持有（hold）可以指向只存在湖目录里的修订；此前只认有回执文件或代目录的修订。
- 发布门的预演视图不再靠复制指针文件决定读哪份数据：视图直接读自己那份目录库副本里的修订记录，预演发布后读到的就是预演结果。
- 所有写入只走湖目录：删除了把数据集还原成工作目录、写代目录的旧发布路径，修复、派生和日更都只取出要改的分区。环境变量 `CNE_READ_CATALOG` 不再起作用。
- **不兼容变更**：删除 `cne storage sync-catalog`、`cne storage merge-files`、`cne repair layout`、`cne repair repartition` 和只用来报错的 `cne storage apply`：湖目录的发布本身保证文件布局，它们已无事可做。脚本或定时任务里还调用它们的，直接去掉即可。`cne run maintain` 不再运行文件合并和湖目录同步。七个 `*-month-partitions` 迁移已移除，它们在湖目录上本就不做事。
- **不兼容变更**：删除 `cne audit` 已弃用的隐藏选项 `--research-universe`，改用 `--universe-profile legacy_all_a` 或 `legacy_all_a_sh_sz`。
- `cne migrate` 在没有欠下的迁移时说清楚原因：新建的湖不需要迁移，升级过的湖需要的迁移都已记录；此前升级后仍写「湖由 0.24.0 建立」，读起来像没升级。`cne init --profile demo` 不再打印湖目录的内部路径。
- 修复：从湖目录起步的新湖（没有 `curated/` 目录）发布后水位不前进，下次运行会重抓同一段；审计把这类湖的每个数据集报成“没有数据”。
- 修复：只存在湖目录里的修订没有目录，按目录找文件的检查什么也看不到：`cne audit --full` 的列结构和占位值检查跳过了这些数据集，ST 覆盖证据得到空的股票池，按日回补判断“哪些日期已有”时读的是 0.25.0 起不再更新的 `curated/`。现在都读已发布的文件。
- 修复：按报告期分区的数据集（如 `financial_statement_items`）在新湖上第一次发布时，分区校验把字符串的报告期当成日期而失败。
- 修复：升级到湖目录后，一批读取仍在按目录读 `curated/`，而这个目录升级后不再更新，读到的是升级那天的数据：复权因子派生判断「当天哪些代码除权、哪些新上市」（升级后的除权日一只都查不到，这些代码当天不再重取整段历史的因子；当天的因子本身仍照常算出）、板块路由取最新板块、财经日历标记撤回事件和判断已有日期、估值回补判断哪些代码缺数据、融资融券和指数成分与申万行业判断已有日期、`cne stats show` 的分区统计。从湖目录起步的新湖没有 `curated/`，这些读取以及市场宽度、情绪分数、交易日历推算、MCP 实时模式判断会把湖当成没有数据。现在都读已发布的文件。
- 交易日历不再把 1990-12-19（上交所第一个交易日）之前的工作日当成交易日：日历不够、从种子重建时，此前会把 1990 年开市前的每个工作日都算成交易日。
- `margin_trading` 声明源头起点 2010-03-31（融资融券开闸日），这一天之前不会去回补。
- 新配置 `[datasets.history_from]`：按数据集写这个湖的历史从哪天开始，例如 `fund_flow = 2023-09-11`。覆盖规划不再把更早的日子算作缺口；想往前补，把日期改早即可。
- 修复 `corporate_actions` 抓取失败过的日子永远留在缺失日期台账里：日更从东方财富补抓回来后从不清账，此后每次日更都重抓这些日子，数据集一直显示 `incomplete`。现在补抓成功、发布后（没有行时当场）就从台账去掉。
- 修复 `corporate_actions` 把一次转增存成两条：通达信把送股和转增合记成“送”，东方财富分开记，两者不在同一次运行写入时（比如东方财富那天不通），“送 0.42”和“转 0.42”会同时留下，把送股和转增相加的研究会算出两倍的稀释。现在同一只股票同一除权日，另一来源的送加转等于通达信的合计时，只保留分开记的那几条，不论哪一边先写入；同一事件的行总在同一个文件里合并。复权因子不受影响。可用 `cne repair ex-dates` 处理已有记录。
- 修复 `macro_indicators` 的 LPR 缺期：每次运行只按运行当天去查 LPR，发布日落在周末的一期（如 2026-09-20）永远查不到；5 年期 LPR 加进东方财富解析后，此前的各期也从没补上，可能触发 `lpr_5y` 停更提示。现在每次运行取最近一年的 LPR（不早于 2019-08-20 的报价改革），缺的期数下一次运行自动补齐。
- 新配置 `[datasets.history_until]`：按数据集写这个湖的历史到哪天为止，用于唯一来源已经没有了的数据集。覆盖规划和审计不再把之后的日子算作欠着；接上新来源后删掉这一行即可。
- 基金（ETF、LOF）某个交易日只有一行成交量和成交额都是 0 的日线时，这一行就算这一天的答复：日线覆盖检查（`cne verify --bars`）和覆盖规划不再把这一天算作缺日线，也不再要求交易所的“当天无成交”证明。股票不变，没有成交的股票日仍要停牌证据。
- 修复退市后的日线欠账永远不清：股票的退市日在退市之后几天才进 `instruments` 时，此前记下的待补键一直留着，每次补抓都白跑。现在发布时，退市日之后的待补键直接去掉，除非退市日之后还有成交，说明退市日记错了。同样的情况也会留下数据源中断期间沿用旧读数写入、日期在退市之后的“交易中”状态行，迁移 `status-listing-window` 现在也删除这些行。
- **不兼容变更**：运行状态统一成一套词：`running`、`success`、`degraded`、`failed`、`skipped`、`blocked`、`interrupted`、`superseded`（批次另有 `queued`、`stale`）。`warning` 并入 `degraded`（都是“结果能用，但没有覆盖要求的全部范围”）；`skipped_non_trading_day`、`skipped_not_scheduled`、`skipped_locked`、`skipped_disabled` 改为 `skipped`，原因写进 `reason_code`（`non_trading_day`、`not_scheduled`、`locked`、`disabled`）。命令行 JSON、清单库的运行、批次和数据集结果都只出现这套词；清单库在新版本第一次打开时把旧记录改写过来，运行记录新增 `reason_code` 列。退出码不变：`degraded` 和非交易日、未到期、被占用、已关闭的跳过都是 0。按 `status` 判断的外部脚本要把 `warning` 当成 `degraded`，把 `skipped_*` 改成看 `reason_code`。
- 数据集的修订号、修订 id、内容摘要等不再重复写进 `meta/state/<数据集>.json`：湖目录是它们唯一的记录，`dataset_state()`、`cne` 的数据集目录和各处读取都从湖目录取。旧版本留在状态文件里的这些字段，在该数据集下次发布时或由 `cne run maintain` 删除。
- **不兼容变更**：抓什么、补什么改由湖目录里的覆盖台账（`_attempts`）一处决定，`meta/state/<数据集>.json` 不再记覆盖。每个数据集的水位从已发布的行现算；来源问到为空的日子（日线按日期和代码）记进台账，过了确认期不再追问，抓取失败的格子不记、下次仍会补；来源只答一部分或有行被隔离的一天记为 `partial`，仍算欠着；回看窗口的深扫、尾扫也记进台账。随之去掉的旧台账：缺失日期、待补键、缺失单元、“确认无数据”缓存、暂存请求日和暂存单元。`cne run daily` 在各调度组之后补抓最近 45 天欠着的日线；`cne backfill` 跳过已覆盖、记为空或不到期的日子，新参数 `--redo empty|all` 连同记为空的日子再问或每天都问；基本面回补的续跑点记在湖目录的 `_resume_units` 表（7 天）。停牌推断排除没有任何回答的日线格子。试验期的配置 `[datasets] planned`、`planner_only` 不再起作用，配置里留着只会告警。`attempts-ledger` 迁移把旧台账里的欠账和已回答的格子灌进覆盖台账（`cne upgrade` 会运行）。
- **不兼容变更**：`meta/state/` 退役，其中不是覆盖的记录搬到各自的目录：`meta/lake.json`（迁移记录）、`meta/scheduler/`（调度标记、看板定时器、软失败计数）、`meta/checkpoints/`（回补和扫描的续跑点）、`meta/source_cache/`（退市清单、同花顺板块、来源证据等缓存）、`meta/decisions/`（复权因子的来源裁决）。新迁移 `meta-layout`（`cne upgrade` 会运行，排在最后）先把整个 `meta/state/` 打包到 `meta/repair_backups/`，再搬家并删掉各数据集的旧状态文件；已安装的看板定时器仍往原处写日志，重装定时器前那两个日志文件留在原处。直接读 `meta/state/` 的外部脚本要改用 `cne status`、`dataset_state()` 或新路径。
- 湖的提交、保留和维护各有明确的锁。日更合并与发布预演可以和其他任务的准备工作并行，提交前复核输入修订。与发布相关的覆盖答复、续跑记录和数据同一快照提交。已登记的文件即使在读取提交结果失败时仍保留，保留清理也会在锁内重读保护记录。
- 长查询、导出和快照创建期间，保留清理会避开它们正在读取的文件。Python 的延迟扫描可用 `read_scope()` 保护。运行升级前先停止旧版任务和读者。Windows 文件锁权限问题会报告为本地锁错误，demo 会显示锁路径及原始系统错误，不再归为 TDX 连不上。
- 离线样例的日线写入单个 Parquet 文件。DuckDB 直接读取时会保留完整的交易日。
- 缺少 DuckDB 扩展导致首次初始化失败时，补齐扩展后可以在原数据目录重跑。
- `cne serve` 打开和切换页面不再等待：概览、数据集、运维页的汇总改为按湖的版本（湖目录快照、最近完成的运行、统计和体检文件）缓存，湖没有变化时直接返回（浏览器同时用 ETag 复用）；湖变化后先返回上一次的结果并在后台重建，顶栏提示「数据后台更新中」，完成后可一键刷新。服务启动后在后台预先算好，并把上次结果存在用户缓存目录里，重启后打开即有数据。
- `cne serve` 运维页：顶栏状态不再每次重扫数据湖；任务列表不再附带每个任务的完整结果和生效配置（在任务详情里查看）；研究就绪检查按湖的版本缓存。
- 付费数据源（Tushare、同花顺官方 API）可以在设置页直接填写、更换、移除密钥（仅限本机访问）。密钥写入本机单独的密钥文件（权限 0600），配置文件只记录 `token_file` / `api_key_file` 路径，不写明文；保存后立即检测一次。页面显示密钥末四位和来源（环境变量、密钥文件或明文配置）。
- 修复：同花顺资金流（`fund_flow_ths`、`sector_fund_flow_ths`）翻页中偶尔返回空白占位表（无数据行、无页码、表头是多日排行的「阶段涨跌幅」），此前被当成列结构变更，整次抓取失败、当天数据缺失。现在换新令牌重取该页一次，仍是占位表才失败。
- 修复：`cne backfill daily_bars --outstanding`（`cne run maintain` 每天运行）回补早年日线时，平价零成交的历史行被当成「收盘前抓取的占位行」，整个月度修复失败并中止后面所有月份。现在只判当天的交易日。各月修复后不再各自重算复权因子和停牌派生，而是全部修复完成后统一算一次；失败但已发布了行的月份也会同步。
- 新增 `[sources.tushare].daily`（设置页「Tushare 进入日更」，默认关闭）：Tushare 默认只用于回填；打开后，只有在密钥检测通过时，日更才会运行新增的 `tushare` 分组，日更前若上次检测已超过 12 小时会先重新检测。Tushare 数据集只在进入日更且密钥检测通过时才计入落后。

- 修复 2027 交易日历：按国务院办公厅国办发明电〔2026〕10 号更正。此前 2027 年是预估表，漏了 2 月 5 日、5 月 4 日、5 月 5 日、6 月 9 日、9 月 15 日五个休市日，又把 6 月 14 日、9 月 20 日两个交易日标成休市；现在 2027 年共 243 个交易日。已发布的 `trading_calendar` 在下一次日更的 `trading_calendar` 步骤里改正。
- 节假日表改为每年一份、注明出处的官方安排，只录入已公布的年份，不再录入预估：日历只覆盖表里的年份，之后的日子拒绝判定，不再按预估当成事实。随包发布的 `trading_calendar.csv` 种子表已删除，改由节假日表直接生成，不再有两份要同步的副本；`cnequity.adapters.calendar.ensure_seed_csv` 随之移除。湖里 `meta/seeds/trading_calendar.csv`（研究快照恢复时带回）仍会优先使用。
- 交易日历用深交所自己公布的日历核对和延伸：日更的 `trading_calendar` 步骤（`[sources].exchange` 打开时）每天向深交所取当月及之后 12 个月的日历，每月一次请求，存在 `meta/source_cache/szse_calendar/`。节假日表覆盖的年份里两者有任何一天不一致，`cne audit` 报错误 `trading_calendar_disagrees_with_szse`（节假日表照旧生效，需人工核对公告）；节假日表之后，深交所已公布的整月直接作为交易日历，不必等新版本，这些行的 `source` 为 `szse_calendar`。深交所尚未公布的月份仍视为未知，日历不会延伸过去。取数失败不影响这一步，只是不延伸。
- 修复 `cne serve` 面板在机器繁忙时把刚启动的任务误报为“已终止”：任务进程启动后、取得面板锁之前超过 15 秒，此前就被当成进程已消失。现在任务进程一开始就记下自己的进程号，只要它还在就显示为启动中。
- 修复 Windows 上湖目录的写入：DuckLake 在 Windows 上用反斜杠记录数据文件路径，此前替换已有文件的发布、整理和修复都因“要删除的文件不再是表的数据文件”被拒绝。另修复 Windows 上 `cne storage usage` 报错（没有 `st_blocks`），以及升级完成后 `<湖>.readers.lock` 留在磁盘上。

## [0.24.0] — 2026-11-13 · 最低要求升到 Python 3.11 与 DuckDB 2.0，新增实验性的湖目录

- **升级步骤：** 先确认环境是 Python 3.11 或更高，再 `pip install -U cnequity`，然后重启 `cne serve` 和已在运行的 `cne mcp`。数据集的列、主键和分区都没有变，本版没有迁移要跑。`extends = "builtin"` 的配置不用改；完整展开的旧配置运行 `cne config upgrade` 改写改过名的键，并手动把 `name_history` 从 core 组里去掉，否则日更仍会读 Tushare。升级后第一次日更会把 `option_greeks` 和 `minute_bars_15m/30m/60m` 的全部历史重算一遍，之后只重算内容变了的交易日。湖目录（`lake/`）是实验性的：不建它，读写与以前完全一样；`[storage].publish = "catalog"` 对每个数据集单向生效，打开前先做快照，暂不建议用在不能重建的湖上。
- 发布进湖目录的一次运行现在只产生一个快照，并且这个快照本身就能按文件直接读取：替换某个分区时，持有这些行的数据文件整体换掉，文件里不属于该分区的行原样重写，不再留下删除记录等事后合并。此前一次发布要三个快照（写入、合并删除记录、登记历史），后两步之间中断会丢掉「修订对应哪个快照」的记录，而只存在于湖目录里的修订没有别处可读。修订所在的快照改由 `_revisions` 表中该行自带的快照号给出，与数据同时提交。代价是重抓已有日期时变慢：真实湖克隆上重抓一天分钟线（所在月文件 2,970 万行）4.1 秒，旧写法 1.1 秒，全表内容逐行一致；新增日期的追加不受影响。
- 新增 `cne storage verify-catalog [--dataset 名称]`：发布进湖目录的每个修订现在随数据记下所改分区的行内容摘要（行数加逐行哈希的异或与求和，与文件布局和行顺序无关），这个命令在修订自己的快照上重算并比对，有不一致时退出 1。此前回执里的 SHA-256 只对应运行暂存的文件，湖目录入库时会重排重写，核对不了实际存储的内容。摘要用 DuckDB 的行哈希，换了 DuckDB 主次版本后记下的摘要报告为 `other_algorithm`，不判为不一致；快照已过期的报告为 `expired`。
- `cne snapshot create` 复制文件时不再持有湖锁：持锁期间只读取各数据集的状态、指针和回执并列出要复制的文件，放锁后再复制。代目录和原始响应存档写入后不再改动，所以复制到的仍是持锁时看到的内容；复制前后文件的大小或修改时间变了、或文件被清理掉，快照失败并提示重试。此前整个复制过程都持锁，原始存档放在网络盘上时会让日更和事件流等上几个小时。
- 新增实验性开关 `[storage].publish = "catalog"`：压缩步骤从湖目录取出本次要改的分区，合并后在一个目录事务里替换这些分区，同一次运行的数据集同一快照发布，不再写代目录。真实湖克隆上的同一次运行，两种方式发布的 8 个数据集逐行一致。默认仍为 `"generation"`。开启后湖在 `meta/storage.json` 记下这一点，派生和修复此后也从核对过的工作目录发布进目录。
- 修复北交所涨跌幅越限检查自 11-05 起失效：`daily_bars` 改按月分区后，检查从分区目录名推算市场交易日，结果总是空，单日日更里每一行都被当成「前一交易日不明」而不判断。现在交易日取自交易日历。
- 新增 `[sources.eastmoney].proxy_hosts`：只让列出的主机（含子域名）走 `proxy`，其余东财主机直连。可以只把 push2 留在代理上，数据中心、公告等直连可达的主机不再因代理停掉而失败。未设时与以前一样，所有东财主机都走代理。
- 日更不再读 Tushare：`name_history` 移出默认 core 组，`sector_fund_flow` 在 push2 暂停时也不再改从 Tushare 取当日数据。Tushare 只用于按需补全历史（`cne backfill <数据集>`），令牌过期不会再让日更失败；所有以 Tushare 为主来源的数据集都不计入新鲜度。
- 新增 `cne storage catalog-retention`：湖目录为每个数据集保留最近的修订（`[storage.retention].keep_generations`，默认 5 个）和被 `cne storage hold` 保护的修订，其余快照过期，不再引用的文件等 24 小时后才删除；`cne run maintain` 每天执行。湖目录保存了创建时的绝对数据路径，搬迁、恢复或复制过的湖会去读原湖的文件，现在总是读湖目录自身目录下的文件。
- `option_greeks` 与 `minute_bars_15m/30m/60m` 判断哪些交易日要重算时，改为比较当天数据的内容摘要，不再比较分区文件和修改时间；只挪动文件、合并文件不会再触发重算。计算规则改用显式版本号，代码重构不再让全部历史重算。升级后第一次运行会重算一遍全部历史（期权希腊值约 50 分钟），之后只重算内容变了的交易日。
- MCP `query_dataset` 和控制台行查看器的读取预算从「64 MiB Parquet」改为「400 万行」。内存随读取的行数增长，同样的行在湖目录里占的字节可以少 60%，按字节算会放过实际很大的读取。拒绝信息里的大小也改为行数。
- `load()` 的行顺序现在完全确定：仍按日期和代码排序，并列的行再按主键其余列排序。此前并列行的先后取决于文件和扫描顺序。
- 新增实验性的湖目录（`lake/`）：`cne storage sync-catalog --create` 把每个数据集的已发布版本复制进一个带快照的目录库，之后每次发布都会把变动的分区同步进目录，`cne run maintain` 每天再核对一遍。建了湖目录的湖，读取在目录与所读版本一致时改从目录取数，否则照旧扫描；`CNE_READ_CATALOG=0` 可关闭。质量检查、派生和日更步骤内部的扫描，以及 `cne query` 与 MCP `run_sql` 背后的 SQL 视图，也一样改读目录里的数据文件。读取结果的行内容不变。
- **不兼容变更**：最低 Python 版本从 3.10 提高到 3.11，DuckDB 最低版本从 1.5 提高到 2.0。DuckDB 2.0 不再支持 Python 3.10；仍在 3.10 上的环境请先升级 Python 再升级 CNEquity。
- 修复 `economic_calendar` 日更失败：回补过早年历史后，早年文件没有 `withdrawn` 列，日更读取时报 `SchemaError: extra column ... withdrawn`。现在逐文件读取并按列名对齐，已标记撤回的事件不会被重复标记。
- 修复公告高峰日回补失败（#59）：`announcement_index` 的某一桶按板块、行业、公告分类拆到底后仍超过巨潮 100 页上限时（如 2026-04-29 深市主板 + 制造业 + 日常经营，共 3024 条），不再报 `slice exceeded 100 pages` 退出，而是以默认翻页结果为底，按代码排序翻页补齐缺的行，凑齐即停；每页都要求总数与原查询一致，合并后仍按巨潮总数精确对账，对不上照样失败。超过两次翻页能读到的条数时直接报错。分区之间的缺口也改用同一逻辑补齐，并且凑齐即停，不再四种排序全部翻完。原始响应存档可重放这类补齐。
- 公告索引新增按股票分组的最后一级拆分（#59）：排序翻页仍凑不齐，或一桶超过两次翻页能读到的条数时，按巨潮股票目录把当前板块的股票每 40 只分为一组查询，合并后同样按总数精确对账。巨潮在一次传入超过约 50 只股票时会忽略股票条件、返回整桶结果，因此一旦返回组外股票的公告就直接失败。股票目录里没有的股票（如早已退市的公司）会造成短缺，结果仍是失败，不会少数据入库。
- 修复安全问题：`cne serve` 未设 `--token` 时，只有操作页和存储页检查请求的 Host，数据接口（`/api/datasets`、`/api/read`、`/rows`、运行记录、质量、事件流等）和页面不检查。恶意网页可借 DNS 重绑定把自己的域名指向 127.0.0.1，以同源身份读取湖数据和运行记录。现在未设令牌时，Host 不是 localhost、127.0.0.1 或 ::1 的请求一律返回 403；在本机浏览器打开不受影响，远程访问仍需 `--token`。
- 网页控制台（`cne serve`）的操作页改版，先给出今天的状况，再给出要做的事：
  - 「今日」新增任务时间线，按北京时间画出今天或昨天每个任务的起止和结果，标出定时日更、收尾补抓和备份的时间；
  - 新增近 14 个交易日的日更矩阵：每格是一个调度组在一个交易日的最后一次尝试，按成功、降级、失败着色，重试过的格子另有标记，点开进入那次运行；
  - 落后的数据集直接列在操作页，按落后天数排列：按日期的数据集给出预填起止日期的回填，快照数据集给出补抓落后，并注明漏掉的日子补不回来；
  - 「要做什么」只保留跑日更、补一段历史、补抓落后三个主按钮，其余收进「更多」；表单改在右侧抽屉里打开，不再把页面往下推，执行计划默认折叠；填写时当场检查：起点晚于终点、交易日晚于今天时不预览，给快照数据集填旧起点或终点晚于今天时给出提醒；
  - 最近的任务把同一天的事件流合成一行，写明成功和部分交付的次数及常缺的数据集；日更任务写明哪些组失败或降级，收尾补抓等任务写明哪些数据集失败及原因；每条带耗时、写入行数和到运行的链接；可以按类型和「有问题」筛选。此前最近 50 条几乎全是每小时一次的事件流，日更和回填看不到；
  - 「巡检」改成卡片，每项写明上次结果；命令模板和只能在终端运行的命令收进「命令参考」；
  - 标签从四个合成三个：今日、巡检，以及定时、数据源与备份；今天是否交易日、定时会话有没有跑过只写在日更状态卡里，不再在操作区重复；
  - 每个数据源开关旁标出今天的状态（开启、关闭、暂停、熔断或缺少密钥），写明东财各主机的今日请求数和预算，以及主源为它的数据集今天失败了几批；定时任务的检查时间改按北京时间显示；push2 暂停只在数据源状态卡里提示一次，不再在页面顶部重复。
- 新增只读接口 `GET /api/runs/daily-matrix?sessions=N`，返回每个日更调度组在最近 N 个交易日的最后一次尝试；`GET /api/ops/jobs` 新增 `since`、`op`、`exclude_op` 参数，`limit` 上限从 50 提高到 500，每个任务带上 `rows_written` 和 `failed_datasets`；`GET /api/ops` 的 `occupancy.sources` 增加各主机请求数、付费源是否配置了密钥（不含密钥本身）和今日按数据源统计的失败批次。
- 付费数据源（Tushare、同花顺官方接口）在取数设置里单列一组，默认关闭，可以单独开关，开关只改各自的 `enabled`，令牌和密钥不动。每个付费源标出是否配置了密钥和上次检测的结果（可用、有效但套餐不含检测接口、被拒绝或没有结果）；「检测密钥」只发一次小请求，不改湖里的数据，结果记在 `meta/sources/key-checks.json`，只存密钥的短摘要，换了密钥就重新算作未检测。新增接口 `POST /api/ops/sources/{source}/check-key`，`occupancy.sources.key_checks` 带上次检测结果。
- 只由 `cne backfill` 采集的 Tushare 数据集不再算落后：没有打开 Tushare、没有令牌、令牌检测被拒绝，或者这个数据集没有排进日更时，概览、操作页和 `cne status` 都不再把它列为落后，也不按它的水位提示。此前默认安装也会把这些数据集算进落后。
- `cne serve` 在当天定时日更时间之前，仍按上一个交易日判断数据集是否落后；当天日更已经跑完则立即按当天判断。此前一到 15:05 就按当天判断，日更开始前的两个多小时里，所有日更数据集都显示为落后。
- `cne status --datasets` 和网页控制台改用同一套规则判断数据集是否落后，结果一致。此前两边各有一份判断，已经不一致：
  - 源端已停更的数据集（如 2024-08-16 之后的 `northbound_flows`），`cne status` 标为 `retired`，控制台却显示「最新」。现在控制台显示「源已停更」，`/api/health` 新增 `retired`、`removed`、`sample` 三个计数；
  - 样例湖（`profile = "sample"`）的合成数据，控制台此前按真实日期判断，现在与 `cne status` 一样标为样例数据；
  - `cne status --datasets` 也像控制台一样，在当天定时日更开始或完成之前按上一个交易日判断，不再在收盘后、日更前把所有日更数据集报为落后。
- `cne check` 和 `cne audit` 改用同一条规则判断审计 error 是否不合格，同一份审计结果不再一个通过、一个失败。此前 `cne check` 不计「缺数据」一类的覆盖 error，核心数据集 `daily_bars` 缺了交易日时 `cne audit` 失败，`cne check` 却给出「湖可用」。现在核心数据集的覆盖 error 也让 `cne check` 退出 1；核心之外数据集的 error 仍不计入 `cne check`，但会报出条数，由 `cne audit` 列出。发布和日更的 audit 步骤仍只计数据本身有误的 error，缺数据不影响已有行。
- 旧版本清理只保留一种规则：回补和日更后每个数据集保留最近 `[storage.retention].keep_generations` 代（默认 5），更早的代当场删除；要提前删除选定的历史，仍在网页存储页勾选并确认。原先并存的「标记后等 7 天再删」已移除：自动清理会在 7 天到期前就删掉被标记的代，观察期形同虚设，已有的标记在读取登记时丢弃。
  - 只合并文件、行内容不变的版本（`cne storage merge-files` 发布的）不再占用保留名额：它夹在保留的代之间时一起保留，随它们一起过期。此前每次合并都会挤掉一个真实的历史版本；
  - `cne storage plan` 改为只读预览，输出 `keep`、`candidate_ids`、`logical_bytes_selected`，`--keep` 默认取配置值；`--phase` 不再使用。`cne storage apply` 已移除，调用时报错并说明替代做法。`cne storage inspect --keep` 也默认取配置值；
  - 网页存储页去掉「检查到期项目」「检查待标记项目」，页头写明保留几代，超出保留代数的版本标为「下次回补或日更时删除」。此前页头写着「不自动删除」，与实际不符。`/api/storage` 不再返回 `grace_days` 和 `not_before`，新增 `automatic_retention`，`keep` 取配置值；版本的 `status` 改为 `scheduled`、`deletable` 或 `protected`，暂存的 `unmarked` 改为 `deletable`；`POST /api/storage/reviews` 必须带 `object_ids` 或 `resume_plan_id`，不再接受 `phase: "mark"`；
  - `cne run clean` 的 JSON 去掉总为 0 的 `revision_generations[].marked`。
- 修复 `cne repair valuation-outage` 每次运行都报错退出（`AttributeError: 'tuple' object has no attribute 'split'`），预览和 `--apply` 都无法使用。
- `cne backfill financial_statement_items --source tdx_fin --plan` 不再直接开始回补：此前 `--source tdx_fin` 先于 `--plan` 处理，加了 `--plan` 也会下载并写入。现在只打印起止日期和要下载的报告期。
- `cne backfill` 的 `--source`、`--refetch`、`--workers` 是否可用，改由各数据集自己声明，回补命令和各个 `cne repair` 子命令共用同一处检查。行为不变，只有报错措辞变了：
  - 给不支持的数据集用 `--source` 时，报错列出所有支持的数据集及其来源（含此前漏写的 `option_bars (tushare)`）；给 `financial_statement_items` 或 `option_bars` 传了它们不接受的来源时，改为指出该数据集可用的来源，退出码由 1 变为 2（参数错误）；
  - `--refetch` 不适用时列出的数据集按注册表顺序排列。
- `futures_continuous`（期货连续合约）写入和体检时也按期货行情的规则校验：结算价必须为正，成交量和持仓量不能缺失或为负，有完整 K 线时最高、最低价必须包住开盘和收盘。此前只有 `futures_bars`、`option_bars`、`futures_minute_bars` 校验，连续合约照单全收。现有数据全部通过（41.5 万行），无需迁移。
- 访问新浪的四处重试改用同一套规则：遇到限流（HTTP 429/456）先让所有新浪通道一起冷却 30 秒再重试，遇到 5xx 依次等 5 秒、10 秒再重试，最多 3 次。此前退市股历史恢复遇到限流只在本线程睡几秒就再次请求，容易招致更长的封禁；美元离岸人民币（USD/CNH）和国内期货行情遇到 5xx 则立即重试，不做等待。日线补缺在同一只股票第二次被限流时停止本次补缺的做法保持不变。
- 自行构造 `DatasetSpec` 的代码不能再传 `pit` 和 `pit_grade`：二者改由 `pit_quality` 推出（`strict` 与 `reconstructed` 为点时数据集），读取这两个属性的结果不变，导出的数据集契约逐字节不变。每个数据集的支持级别、取值规则、单位和 `data_version` 也都写回各自的注册项，不再分散在按名字查找的旁表里。
- 复权因子的 `stock_event_factor` 和 `fund_share_factor` 发现项补上了说明文字（哪只证券、哪天、因子是保留、按比例修正还是核对无误），此前没有 `message`，在 `cne audit` 和网页控制台上显示为空行，而它们占了发现项的大多数。审计写入发现项前统一检查：严重级别只能是 error、warning、info，必须有检查名；缺说明的发现项改用检查名代替并记一条日志，不会让审计失败。
- `cne run maintain` 每天清理中断的提交留下的东西：复制中途断掉留下的临时目录、写完收据却没来得及切换指针的未发布代（收据保留，作为失败记录；人工保留的不删），并按当前指针重建对不上的状态文件；没有收据的代只列出不删。此前代码注释说这些由 `gc` 回收，但并没有这个命令。
- `cne status --datasets` 新增 `--json`：stdout 只输出一个 JSON（`last_trading_day`、各数据集的 freshness 等列，freshness 为小写，以及 `--hide-empty` 折叠掉的 `folded`），之后的截面核对与门禁说明改走 stderr，退出码不变，脚本不必再解析表格。
- `cne` 启动更快：读 Excel 和 PDF 的适配器改为用到时才导入 pandas 和 pypdf（连带 pyarrow），`cne --help`、`cne status` 等不解析表格的命令不再为此等待。
- 移除两个只做转发的内部模块：`cnequity.query.canonical` 改从 `cnequity.domain.canonical` 导入，`cnequity.adapters.calendar.holidays_cn` 改从 `cnequity.domain.holidays_cn` 导入，内容不变。`Config` 上旧的 `_backfill*` 和修复开关私有属性也已去掉，改用 `cnequity.run_scope` 的 `backfill_of` / `set_backfill` 和 `run_flags_of` / `set_run_flags`；旧名字记录的重试范围仍能读取。
- 移除 `cnequity.universe_profiles`，改从 `cnequity.domain.universe_profiles` 导入（文档早已改用这个路径）。
- `cne config upgrade` 把改了名的配置项改成现名：`[orchestrator] tdx_daily_executor` → `tdx_daily_backend`，`[derive] workers` → `[orchestrator] derive_workers`，`[sources.<名>]` 里的 `concurrency` / `max_in_flight` / `workers` → `max_concurrency`；现名已经写了时旧名本来不起作用，直接删掉。旧名仍然有效，加载时提示运行 `cne config upgrade`。
- wheel 只带当前版本的数据集契约（`share/cnequity/contracts/v<版本>.json`），不再附带全部历史契约，安装后少占约 3.3 MB；历史契约仍在仓库和源码包（sdist）的 `contracts/` 目录。运行时不读这些文件。
- 文档首页的覆盖范围卡片和「与同类项目对比」页把数据集数写成 55（47 个采集），已改为当前的 86（78 个采集 + 8 个派生）。README、首页、指南、对比页和运维手册里引用的数据集数今后由 `scripts/dev/sync_docs.py` 按注册表生成，不再手改。
- 修复数据湖目录路径含 `#` 或 `?` 时读不到运行记录：控制台、操作页任务、`cne schedule`、存储统计、发布门禁等以只读方式打开 `manifest.db` 时把路径直接拼进 SQLite URI，`#` / `?` 之后被当成片段或参数，打开的是另一个空库，不报错只显示没有运行。现在统一按 URI 转义路径。
- `cnequity.query` / `cnequity.domain` 里画像函数的第二个名字 `get_universe_profile`、`list_profiles`、`show_profile`、`profile_json` 已弃用，使用时发出 `DeprecationWarning` 并指出替代（`resolve_universe_profile`、`list_universe_profiles`、`show_universe_profile`），0.25.0 移除；`load(universe_profile=...)` 同样弃用，改用 `profile=...`。
- 交互终端里的 `cne run clean` 在预览后还会分别询问是否删除过期运行日志（`logs/cne-*.log`，超过 `--log-retention-days`）、过期来源快照（每个数据集和来源保留最新一份）和无人持有的过期运行锁文件，默认都不删。此前这三类只列出、没有任何删除途径，日志和锁文件会一直累积。预览 JSON 新增 `stale_run_locks.candidates`。`--force` 仍只扩大预览范围；它原有的“删除未合并 staging 并把成功批次降级”代码从未被调用，已移除。
- 移除只有测试在调用的函数：`cnequity.query.universe.tradable_symbols_on_date`（研究选股请用 `load(..., profile=...)`），以及内部的 `snapshot_daily_bars_backup`、`fetch_flash_news_wire`、`fetch_northbound_flows`（单日版本，区间版本 `fetch_northbound_flows_range` 保留）、`record_source_overrides`、`tradable_a_cash` 和四个 `Manifest` 方法。
- 存储生命周期登记表不再保存旧版本留下的 `experiments`、`artifacts` 和 `experiment_pending`：这些条目没有任何代码处理，指向的临时目录也早已不存在。下次写登记表时自动去掉；案例对 `artifact/` 对象的保留仍在，因为案例清单不可修改。快照导出的保护依赖也不再带这两个字段，旧快照照常可读；引用导入清单里的 `experiments` 不再读取。
- 移除 0.19.0 起弃用的 `scripts/scheduler/`（`daily_pipeline.sh`、`install_scheduler.sh`、`health_notify.sh`、`backup_meta.sh` 等），打包定时任务 `cne schedule install` 已承担它的全部工作：日更、收尾补抓、事件流，以及 `cne run maintain` 的审计、门禁、源探针和元数据备份。还装着旧 launchd 任务的机器，先用 `launchctl bootout gui/$(id -u)/com.cnequity.daily`（`stale`、`events`、`events-news` 同理）卸载并删掉 `~/Library/LaunchAgents` 里对应的 plist，cron 里的条目手工删掉，再运行 `cne schedule install`；`cne schedule status` 仍会提示残留的旧任务。旧脚本的 `CNE_GATE_GROUPS`、`CNE_BACKUP_DIR`、`CNE_BACKUP_RETENTION_*` 改写成 `[job.maintenance]` 的 `gate_groups`、`backup_dir`、`backup_retention_days` / `backup_retention_count`；按日重跑全部调度组用 `cne run daily --trade-date YYYY-MM-DD`。
- `cne audit --full` 新增 `--universe-profile <画像名>`，按 `cne profile list` 里的画像判定历史研究有效性，默认 `legacy_all_a`，结果与原来的 `all_a` 相同；健康快照多一个 `historical_universe_profile`。旧的 `--research-universe all_a|all_a_sh_sz` 仍可用，对应 `legacy_all_a` / `legacy_all_a_sh_sz`，会提示改用新选项。`load(universe="all_a")` 将在 0.25.0 移除，改用 `profile="legacy_all_a"` 可得到同样的行。
- `cne config` 的 validate、create、show、diff、upgrade、path 改为真正的子命令，写法不变；`cne config <子命令> --help` 只列出该子命令自己的选项。把选项写在子命令前面（如 `cne config --config X validate`）不再有效，请写在子命令后面。
- 网页控制台切换页面时，前一个页面晚到的请求不再覆盖当前页面：此前从概览打开操作页，地址栏停在操作页，内容却会被加载较慢的概览替换。
- 期货和期权行情的成交量、持仓量、持仓变化、成交额单元格为空时，不再读成 0：各交易所文件和新浪接口都用 0 表示没有成交或持仓，空单元格是损坏的数据。此前空成交量会让一个有成交的合约被存成无成交行，价格被清空。现在空值保持为空，成交量或持仓量为空的行按行隔离并报 `futures_row_rejected` 警告，同一交易日的其他合约照常写入。已有数据不需要迁移：正常文件里不会出现空的计数单元格，郑商所、上期所、中金所和广期所文件还会按小计核对成交量和持仓量。
- 数据集版本号不再重复使用：一次发布若在写下版本回执之后、切换 `current.json` 之前中断，下一次成功发布此前会沿用同一个版本号，同一编号就有两份回执，按编号固定读取的查询和 `dataset_revisions()` 可能读到从未发布的那一份。现在编号跳过中断留下的号码，`dataset_revisions()` 沿已发布版本的链回溯，按编号或 id 固定读取一个比当前版本更新、从未发布的版本时直接报错。已有的湖不受影响，无需迁移。
- 网页控制台数据集页的「数据」一次要读超过 64 MiB Parquet、又没有填标的时，直接拒绝并提示选择时段或输入标的，与 MCP `query_dataset` 使用同一预算。此前分页前要把所选数据全部载入内存，一个交易日的 `trade_ticks` 就可能占用数 GB，不带时段的请求会选中整个数据集，足以让 `cne serve` 内存耗尽。
- `load()` 读取按时点数据集（`financial_statement_items`、`top_holders`、`share_structure`、`shareholder_counts`、`announcement_index`）时，只扫描 `start`/`end` 需要的分区，结果逐行相同。此前无论时段多短都先读入整个数据集、合并版本后再筛选：一个季度的 `financial_statement_items` 峰值内存 5.9 GB，一年的 `top_holders` 4.2 GB，一个季度的 `announcement_index` 4.7 GB；现在分别为 0.5 GB、0.7 GB 和 0.4 GB。`announcement_index` 按公告日分区，`end` 之后、`as_of` 之前发布的更正仍会替换原行，所以扫描到 `as_of` 为止。原排序键相同的行（如同一天公告的多名股东）改按主键其余列排序，此前取决于扫描顺序。`scan("financial_statement_items", start=…, end=…)` 不再因拿日期比较报告期字符串而报错。网页控制台数据集页的「数据」对这些数据集按所选时段计算读取量，选了时段就不必再填标的。

## [0.23.0] — 2026-11-06 · 供应商占位 0 改为空值，日线等数据集改为按月存放

- **升级步骤：** `pip install -U cnequity` 后重启 `cne serve` 和已在运行的 `cne mcp`。`daily_bars`、`adj_factors`、`margin_trading`、`valuation_metrics` 升到 schema 版本 2：列和主键不变，分区从按日改为按月（目录 `trade_date=YYYY-MM`）。旧湖先 `cne migrate` 预览，再 `cne migrate --apply`。本版迁移为 `daily-bars-month-partitions`、`adj-factors-month-partitions`、`margin-trading-month-partitions`、`valuation-metrics-month-partitions`、`limit-prices-month-partitions`、`fund-flow-tushare-month-partitions`、`chip-distribution-month-partitions`（历史改写成月文件，行不变）和 `vendor-zero-nulls`（把供应商用来占位的 0 改写成空值）。迁移前 `cne audit` 会报告 `stored_value_placeholders`；月文件和旧的日目录并存时，每周体检会报 `mixed_partition_granularity`。直接读 Parquet 的程序对这几张表要关掉 Hive 分区推断，按文件里的日期列过滤。说明见 `contracts/migrations/0.23.0/`。`extends = "builtin"` 的配置不用改；完整展开的旧配置运行 `cne config upgrade`，把 `name_history` 加进 core 组。新增的 Tushare 数据集需要自己的令牌，多数只由 `cne backfill` 采集、不进日更。升级前中断且尚未跑完的 `sector_bars` 回补，用 `cne backfill sector_bars --force` 重跑一次。日更曾写出没有对应公司行为的因子跳变时，用 `cne repair adj-factors --apply` 改写整段历史。停牌行的 ST 标记用 `cne derive trading_status --start <日期> --end <日期>` 按年更新。配置里有集合项时，升级后第一次运行会得到新的 `config_fingerprint`，此后不变。
- MCP `run_sql` 在 DuckDB 2 上可以计数了：Relation 不再提供 `fetchone()`，总数改为取 `limit(1).fetchall()` 的一行。DuckDB 1.5 照常可用。新安装会解析到 DuckDB 2，此前这条命令直接报 `query failed`。
- 旧版本清理恢复自动运行：只要登记过的引用目录（湖的 `meta/` 和 `private/`）里有任何文本文件改动，清理就一直报 `Reference inventory changed` 而什么都不删，自 10-31 起每天如此。现在清理前会自动重新扫描引用目录，给其中提到的每个版本加上保留，再按保留代数清理；重新扫描只增加保留、从不解除，所以不会删掉任何仍被引用的版本。新增 `cne storage refresh` 可手动执行同样的扫描。Tushare 权限缓存（`meta/tushare`）也不再计入引用扫描，它每次体检都会被改写。
- 新增 `cne snapshot delete <名称>`：删除快照，并解除由快照内文件带来的、已失效的保留引用。手动保留和来自其他位置的引用照旧保留；快照曾保住的旧版本会在下次清理时回收。删除前需要确认，`--yes` 可跳过。此前快照只能创建不能删除，只能手动删除目录后再逐个解除保留。
- 新增 `cne storage release <版本…> --note <说明>`，用来解除不再需要的版本保留。它只去掉手动保留，以及引用文件已删除或不再提到该版本的引用保留；案例依赖和仍然有效的引用照旧保留，并会列在输出里。每次解除都会记入保留登记表。此前保留只能增加、无法解除，被保留的旧版本永远无法被清理。
- 供应商用 0 表示“没有值”的字段，统一存为空值，不再当作真实数值：可转债日线的开高低收和前收、同花顺/东财人气榜的价格、筹码分布的价位、`fund_flow_ths_tushare` 和 `limit_events` 的收盘价、涨跌停价、一致预期目标价、卖方预测的目标价区间、回购价格区间，以及原有的估值指标和东财/中证指数权重。此前这些 0 会被当作价格读出，例如跨过收盘价为 0 的一天算收益率会得到 −100%；同花顺可转债、ETF、港美股和板块榜单上 99% 的价格都是 0。可转债没有成交的交易日保留该行，开高低收为空。规则写在数据集注册表里，在统一的写入和读取校验中执行，不再由各个 adapter 和看板各自维护：读取时立即生效，已有的湖升级后运行一次 `cne migrate --apply`（迁移 `vendor-zero-nulls`），把存量的 0 改写为空值并作为新版本发布；迁移前 `cne audit` 会报告 `stored_value_placeholders`。可转债日线也开始执行与日线相同的价格合理性检查。
- 看板按交易日判断缺口、日期选择和热力图的数据集改由注册表决定：除原有的几个外，`index_bars`、`adj_factors`、`industry_index` 和 `market_breadth` 也按交易日判断，此前它们按年或按月目录判断，缺了某一天看不出来。
- `cne backfill announcement_index` 改为逐日拉取、逐日入库（[#58](https://github.com/rootSunc/CNEquity/issues/58)）：此前每个约 31 天的窗口要整月拉完才写入，中途停止时已拉的页全部作废，下次要向巨潮重新拉取，公告密集的 4、8、12 月一次中断就损失数小时。现在每天单独请求、单独留证、拉完即暂存，中断最多损失正在拉的那一天，重跑时自动跳过已入库的日期；某一天失败也不再连带重拉同一窗口的其他日期。没有公告的日子每天多一次请求。
- 逐日回补（`margin_trading`、`limit_prices`、`fund_flow_tushare`、`broker_forecasts`、`market_breadth`、各 Tushare 补充数据集、`futures_bars`、`option_bars` 等）按 Ctrl-C 或被终止时，先把已拉完的日期写入再退出：这些回补每 60 天写入一次，此前中断会丢掉最近一次写入后已拉的最多 59 天，下次要重新请求；拉取出错时本来就会先写入，中断现在与之一致。
- `financial_statement_items`、`share_structure`、`shareholder_counts`、`top_holders` 的回补中断后重跑，不再从头重拉：此前已完成的“报告期 × 报表”或时间窗只在同一次运行内跳过，重新执行 `cne backfill` 会从 2001 年起全部重新请求，而这些数据入湖时又会被去重。现在 7 天内已入湖的单元会被跳过（按 schema 版本和证券范围区分，限定证券的修复不会代替全市场），财报的完整性检查对跳过的报告期按湖里已有的数据判断。`cne backfill <名称> --refetch` 可忽略这些记录、全部重拉。
- `cne backfill financial_statement_items` 不再在 F10 现金流表处报 `invalid report unit …|RPT_F10_FINANCE_GCASHFLOW` 退出（[#57](https://github.com/rootSunc/CNEquity/issues/57)）：0.21.0 起回补会拉取 F10 四张现金流表（取期末现金），但回补校验只认原来的四张报表，第一个 F10 单元就让整次回补中止。现在校验直接按拉取的报表清单判断，以后新增报表也不会再出现这个问题；日更不受影响。
- 派生 `adj_factors` 时，`share_structure` 也算作输入：股改窗口的因子要读它，但它此前不在输入清单里，计算期间它发布了新版本也照常发布结果，它的部分覆盖状态也不会传到 `adj_factors`。现在它和其他输入一样会被记录、校验和传递；派生和因子修复共用同一份输入清单。
- 网页控制台（`cne serve`）补齐 29 个数据集的中文名称：此前这几个版本新增的数据集（多为 Tushare 数据集，以及 `limit_prices`、`name_history`）只显示英文 ID，按中文名也搜不到。健康页 TDX 探针的覆盖列表补上 `corporate_actions`、`trading_calendar` 和 `minute_bars_5m`。
- `sector_fund_flow_ths` 的行业行往前补到 2024-09-10：来自 Tushare `moneyflow_ind_ths`，标 `source=tushare`，每天附原始响应作证据；金额只精确到 1 亿元，比同花顺页面的 0.01 亿元粗。
- 再新增十三个可选的 Tushare 数据集，同样只由 `cne backfill` 采集、不排日更：游资名录与每日交易（`hot_money_traders`、`hot_money_trades`）、可转债赎回、转股与票息（`convertible_bond_calls`、`convertible_bond_conversions`、`convertible_bond_coupons`）、同花顺与东财人气榜（`popularity_ranks`）、连板天梯（`limit_ladder`）、最强板块（`strongest_sectors`）、开盘啦涨停榜（`kpl_limit_ups`）、同花顺口径分单资金流（`fund_flow_ths_tushare`）、互动问答（`investor_qa`）、董监高与薪酬持股（`executives`、`executive_compensation`）。
- 巨潮公告回补的续传断点改为压缩存储（有 zstd 时用 zstd，否则用标准库 gzip）：一个长时间窗口的断点包含所有已整理的分页，原来是明文 JSON、每抓一页就整份重写一次，单个文件达 239 MB，全部合计 7.2 GB；zstd 压缩后约小 19 倍，回补时的写入量也相应减少。旧的明文断点照常读取，下次写入时替换。超过有效期（默认 7 天）的断点不会再被续用，公告步骤运行时会自动删除；有效期设为不限时不删除。
- `margin_trading`、`valuation_metrics`、`limit_prices`、`fund_flow_tushare`、`chip_distribution` 也改为按月分区：合计约 2.4 万个日文件改写为约 1,060 个月文件，读取单只股票的完整历史从 0.3–0.7 秒降到 0.05–0.3 秒。看板对这几个数据集的缺口、日期选择和热力图仍按交易日判断。`cne repair repartition` 修复估值口径（`valuation-basis`）时改为按数据中的交易日读取日线，按日或按月存放都能正确处理。已有的湖升级后运行一次 `cne migrate --apply`，五个迁移（`*-month-partitions`）逐个把历史改写为月文件并作为新版本发布，数据不变。
- `adj_factors` 也改为按月分区：8,758 个日文件改写为约 430 个月文件，体积从约 225 MB 降到约 81 MB；带 `adjust="hfq"` 读取单只股票的完整历史从约 0.9 秒降到约 0.2 秒。复权因子派生改为按分区周期读写，按月存放时仍从最新一个月的数据里读出已派生到哪天，日更只追加新的交易日。已有的湖升级后运行一次 `cne migrate --apply`（迁移 `adj-factors-month-partitions`），历史逐月改写并作为一个新版本发布，数据不变。
- 新增五个可选的 Tushare 数据集，只由 `cne backfill` 采集、不排日更：`limit_events`（2020 起每日涨停、跌停与炸板）、`futures_member_positions`（2010 起各交易所期货会员成交量与多空持仓排名）、`earnings_forecasts`（2004 起业绩预告）、`business_segments`（2004 起按产品、地区、行业的主营业务构成）和 `investor_visits`（2021-08 起机构调研）。
- `daily_bars` 改为按月分区：历史从 1.1 万个日文件（平均 44 KiB）改写为约 430 个月文件，读取单只股票的完整日线历史从约 0.9 秒降到约 0.12 秒，DuckDB 按股票或按日查询从约 1 秒降到 0.1 秒以内；每日整理把当天合并进当月文件，多花约 30 毫秒。已有的湖升级后运行一次 `cne migrate --apply`（迁移 `daily-bars-month-partitions`）把历史改写为月文件：逐月改写并作为一个新版本发布，数据不变；改写前新写入的月文件会与旧的日目录并存，读取不受影响，但每周体检会报 `mixed_partition_granularity`。
- `cne snapshot create` 对发布过多个版本的数据集不再报 `dataset contains unsupported link or special file(s)`：0.21.0 起，各版本之间未改动的文件用硬链接共享。快照此前只在复制版本目录时放行硬链接，在复制数据集当前目录时仍拒绝它们，所以真实湖上的 `daily_bars` 等数据集无法做快照。现在这些文件按普通文件逐个复制成独立文件；符号链接和特殊文件仍被拒绝，快照包里的硬链接在校验时也仍被拒绝。
- `cne repair repartition` 对已发布（有版本）的数据集改为逐个周期重写历史并作为一个经过发布闸门的新版本提交；此前它直接替换工作目录，读取方看到的仍是旧版本，下一次整理还会把改写覆盖掉。重写只合并同一主键的重复行（与整理一致），不改动数据，每次只在内存中保留一个周期。
- 读取单只股票的完整日线历史快了一半多：`load("daily_bars", symbols=[...])` 在本机湖上从约 2.3 秒降到约 0.9 秒（同一进程里的后续读取），带 `adjust="hfq"` 从约 4.1 秒降到约 1.6 秒。日线的 1.1 万个日分区文件有新旧两种列结构（早期缺 `pre_close`），按日期交错，读取时原来要拼接约 4,000 段扫描；现在一次扫描补齐缺列，同一进程内也不再重复读取每个文件的元数据。返回的数据逐行一致。
- 修订回执和湖快照里记录的 `config_fingerprint` 不再每次运行都变：配置里像 `[datasets] best_effort` 这样的集合项此前按进程随机的顺序参与哈希，同一份配置每次算出不同指纹，来源记录看起来像是配置一直在改。现在先排序再哈希；含集合项的配置在升级后的第一次运行会得到一个新指纹，此后保持不变。
- MCP `query_dataset` 不再为一页结果把整个数据集读进内存：一次调用要读的 Parquet 超过 64 MiB、又没有给 20 个以内的 symbol 时，直接拒绝，并说明这个数据集覆盖的日期和能装下的最近窗口（如 `start=2023-03-29 end=2026-11-03 fits`）。此前不带日期范围调用会先加载全部数据再切出 200 行：`margin_trading` 要占约 2.6 GB 内存，`option_greeks` 约 4.8 GB，`trade_ticks` 则根本装不下。带日期范围或少量 symbol 的调用不受影响。
- 新增 7 个可选的 Tushare 数据集，都需要你自己的 Tushare 令牌，只由 `cne backfill <名称>` 采集，不进任何日更组；没有令牌时不发请求：
  - `convertible_bonds`：可转债与可交换债条款（`cb_basic` + `cb_issue`），每只债一行；`conversion_price` 是读取时的转股价，不是历史。
  - `convertible_bond_bars`：可转债日线（`cb_daily`），2004 起；价格按每 100 元面值，量为张、额为元。
  - `holder_trades`：重要股东与高管增减持公告（`stk_holdertrade`），2006 起；源里逐字重复的行只留一行，`event_id` 为全部字段的哈希。
  - `share_repurchases`：回购进展公告（`repurchase`），2005 起，每个阶段一行。
  - `pledge_stats`：每周股权质押统计（`pledge_stat`），2014-03 起；股数换算为股。
  - `chip_distribution`：Tushare 的筹码分布估计（`cyq_perf`），2018 起；是模型结果，不是交易所数据。
  - `northbound_top10`：沪深股通每日十大成交股（`hsgt_top10`），2014-11-17 起；2024-08-16 后交易所不再公布净买入、买入、卖出额，这三列为空。
- 等待湖锁时会说明是谁占着：`compact.lock` 和各运行锁被占用时，日志的“waiting for …”一行、超时报错和“运行已被锁定”的提示现在写出持有者的进程号、正在跑的步骤、开始持有的时间和命令行，例如 `held by pid 4242, step derive_option_greeks, since … (12m03s)` 后接命令行；排队结束后再记一行实际等了多久。此前只能看到“被另一个进程占用”，一次等满 1 小时超时失败的运行事后查不出是谁占的锁。持有者信息记在锁旁的 `<锁名>.holder.json`，释放锁时删除；进程崩溃留下的会被忽略，并随过期锁文件一起清理。Windows 上不再把已退出进程的说明当成仍有人持有。
- `cne serve` 和 `cne mcp --http` 的访问日志不再记下令牌：URL 里的 `/mcp/<token>` 和 `?token=` 会写成 `<redacted>`，此前令牌原样出现在每一行访问日志里，也会进入转发 stdout 的隧道或代理日志。用 URL 传令牌的接入方式照常可用。
- MCP `run_sql` 不再能读到未发布的数据：原始 `read_parquet` 只放行各数据集已提交的版本目录，此前整个 `curated/` 都可读，能读到未发布或被隔离的候选数据；目录前缀也不再误放行同名开头的其他数据集。查询结果只取当前页，总数单独计数，返回字段不变。`query_dataset` 不给日期范围时仍会全量加载。
- 整理发布中某个数据集提交失败时，排在它前面、已经发布的数据集会照常更新覆盖台账和水位，然后再报错：此前这些数据集读取方已能看到新版本，台账却仍把那些日期记为缺失。失败的数据集及其后的数据集保持待补，重试仍会处理；全部提交成功时行为不变。
- `futures_bars` 和 `option_bars` 并行运行时，一方不会再清掉另一方已记下的被封主机；复用同一份配置的后续运行也不会再沿用上一次运行学到的停牌结论来豁免本次的日线缺口。
- 清理暂存时，台账里已删除运行的暂存记录一并清掉（运行中的不动），`meta/state/<数据集>.json` 不再随失败或部分整理的运行无限增长。缺失日期台账不受影响，最坏结果只是某天重新抓取一次。
- DuckDB 视图（MCP `run_sql` 及直接用 DuckDB 读湖）的 `daily_bars`、`index_bars` 不再返回空的 `pre_close`：同一主键有多条观测、胜出的一条没有前收盘时，视图现在和 `load()` 一样用较早观测的值补上。两条读取路径的取行规则改为同一张规则表生成，并有测试逐行对照。
- 单个数据集暂存量达到 256 MiB 的大回填，整理时按分区逐个合并，不再把整个运行的暂存一次读进内存：峰值内存约降为原来的四分之一，耗时相应增加，写出的文件与原路径完全相同。日常运行仍走原路径；分区列不在主键里的数据集和 `trading_status` 始终整份合并。
- 注册两个同名步骤现在直接报错（`DuplicateStepError`），此前后注册的静默覆盖前一个。

- 湖放在 exFAT/FAT 移动硬盘或部分网络盘上时，原始响应归档、派息缺口清单和持有人现金证据的写入不再失败：这类文件系统不支持硬链接，此前每个归档原始响应的数据集都会报 `Operation not supported` 而无法写入。现在不支持硬链接时改为“目标不存在才放入”的方式写入，已有文件照旧不覆盖。
- baostock 长时间扫描中途重新登录时若遇到连接重置等网络错误，已抓到的行会保留并照常落盘，剩余股票留待续跑：此前这类错误会让整次扫描的结果全部丢失。
- DNS 解析失败、TLS 错误和 curl_cffi 的请求错误现在归为可重试的源端临时故障：它们是 `OSError` 的子类，此前被当成存储故障，既不自动重试，也会跳过后续批次。
- 写入数据文件、派生文件或状态文件时按下 Ctrl-C，不再在目标旁留下隐藏的 `.tmp` 临时文件；原文件本来就不受影响。
- MCP 表格结果里的 NaN 和 ±Infinity 改为 JSON `null`：此前它们以裸 `NaN`/`Infinity` 输出，严格的 JSON 解析器会拒收整个结果。
- MCP 工具内部的 `TypeError` 不再报成“参数错误”：现在先按工具签名核对参数，只有对不上时才说参数有误，工具自身的故障按 `TypeError: …` 报告，免得代理去改本来正确的参数。
- 某个数据集的 `meta/state/<数据集>.json` 损坏时，`list_datasets` 和 MCP `describe_lake` 照常返回其他数据集，损坏的那个带上 `state_error` 说明原因，不把它的水位显示成“没有”。需要水位的读取仍会直接报错。
- 冷却后的恢复探测进行中按下 Ctrl-C，不再算作探测失败：此前会让该数据源再冷却 5 分钟，现在探测机会原样交还，下次运行立即探测。
- `cne backfill` 在各批次跑完之后才出错（例如写审计记录时磁盘已满）时，这次运行会立即记为失败并写明原因：此前会一直显示“运行中”，直到超过孤儿运行的宽限期。

- `valuation_metrics` 回补开头清理“日线里没有的股票”的估值行，现在会发布一个新版本：此前只改了工作目录，读取方看不到，下一次整理发布又把这些行恢复回来，步骤结果却报告已删除。现在清理后读取立即生效，旧版本仍可按版本号读取；清理被发布检查拦下时只记录原因，回补照常进行。

- 重试不再把正常交易的股票标成退市：证券列表的“连续缺席”按不同交易日计数，`cne run retry` 或同一天再跑一次只是重读同一份 TDX 列表，不再算第二次确认。此前一次不完整的列表经过重试就可能被计两次，股票被写上不会清除的 `delist_date`，从 `all_a` 和按股票池过滤的研究读取里消失。
- `sector_bars` 回补中断后不再丢板块：板块只在本次运行整理发布之后才记为已完成，此前写入暂存就记完成，中断后按提示重跑 `cne backfill sector_bars` 会跳过那些只存在于中断运行暂存里、永远不会发布的板块；`cne run retry` 重试同一运行时，新批次也会覆盖旧批次文件。升级前中断过、尚未跑完的 `sector_bars` 回补，用 `cne backfill sector_bars --force` 重跑一次。

- `corporate_actions` 新增 `action_type=exchange_reference`：不带分红送转条款，只记录交易所在除权日公布的前收盘（除权除息参考价），`reference_price` 必填。某个除权日已记录的条款与交易所前收盘不符时，复权核验和 `cne repair adj-factors` 以它为准，作为与 K 线自带前收盘同等的独立证据；股改期间的送股仍需流通股数佐证，不接受它。历史 K 线没有前收盘，这类行目前由 Tushare 日线的 `pre_close` 取证，原始响应随行归档。
- `option_bars` 和 `option_contracts` 收录沪深 ETF 期权：`cne backfill option_bars --source tushare` 用你自己的 Tushare 令牌回补上交所、深交所的全部 ETF 期权（50ETF 自 2015-02-09 起，另有 300ETF、500ETF、科创 50、创业板等），交易所记为 `SH`/`SZ`，标的为对应 ETF。合约条款直接取自交易所合约清单（Tushare `opt_basic`），期权合约表的日常重建不再解析、也不改动这些行；成交额从万元换算为元。期权希腊值对 ETF 期权和中金所股指期权一样用平价公式推远期价格。
- 新增可选数据集 `fund_flow_tushare`：Tushare `moneyflow` 自算口径的个股资金流，2010 起，小单、中单、大单、特大单的买入和卖出量与额，以及净流入。它和 `fund_flow` 的东财口径不同，单独成表、不混用。需要你自己的 Tushare 令牌，只由 `cne backfill fund_flow_tushare` 采集；量换算为股，额换算为元。
- 新增可选数据集 `limit_prices`：Tushare `stk_limit` 每只股票每个交易日的涨停价、跌停价，2007-01-04 起，可据此判断一根 K 线是否触及涨跌停。需要你自己的 Tushare 令牌，只由 `cne backfill limit_prices` 采集，默认不排日更；北交所 2024 年前的旧代码换成 920 代码，B 股不写入。实测 2026-11-04 的 5,578 只股票收盘价全部落在当日涨跌停价之内。
- `sector_fund_flow` 恢复了：配置了自己的 Tushare 令牌时，`cne backfill sector_fund_flow` 用 `moneyflow_ind_dc`（Tushare 转发的东财板块资金流，2023-09-12 起）只补湖里没有的板块，已有的东财行不改；`[sources.eastmoney] push2_paused = true` 时日更直接从 Tushare 取当天（当晚未发布完整时这一步失败，由晚间补采重试，不写半天数据）。实测 2026-09-21 两边 1,000 个行业和概念板块的主力净流入、涨跌幅、名称全部一致。Tushare 行标 `source=tushare`，另有 31 个地域板块（`board_type=region`），没有换手率（`turnover_pct` 为空）。历史深度不均：2025-02-26 以前只有旧分类的 86 个行业板块，概念和地域板块自 2025-02-26 起，2025-10 起每天约 1,000 个板块。在本机湖上补入 355,862 行，2023-09-12 以来每个交易日都有数据。配置了令牌后，`fund_flow` 和 `sector_fund_flow` 不再算作只能逐日积累的快照，日更也就不再为它们归档原始响应。
- `fund_flow` 可以回补历史了：配置了自己的 Tushare 令牌时，`cne backfill fund_flow --start ... --end ...` 用 `moneyflow_dc`（Tushare 转发的东财同口径个股资金流，2023-09-11 起）补齐。只补湖里没有的股票，已有的东财行一行不改；补入的行标 `source=tushare`，主力、超大单、大单、中单、小单五档净额齐全（东财千股千评备用接口没有中单、小单）。北交所股票在 2024 年前的交易日按旧代码（43/83/87 开头）返回，写入时换成现行的 920 代码，与湖里其他数据一致；B 股和五档净额全为 0 的未交易代码不写入。中断后再跑会跳过已有 Tushare 行的交易日，`--refetch` 则逐日重新请求，仍只补缺。源本身的缺口：`moneyflow_dc` 的北交所股票约从 2024-04 中旬才有，2023-11-22 整天为空；2025 年改过代码的股票（如 302132.SZ，原 300114.SZ）在改码前的交易日也补不上。在本机湖上，2023-09-11 以来有成交的股票日从只有约 4.4% 有资金流，补到约 99%。实测 2026-09-18 两边 5,553 只五档净额全部一致；2026-11-03 补入 378 只当天有成交、湖里却没有的股票（多为近期上市）。没有令牌时 `fund_flow` 仍只能逐日积累，`cne backfill` 照旧报能力限制，补缺与过期调度不会去回补它。
- 新增可选数据集 `name_history`：Tushare `namechange` 证券名称史，每个简称一行，带起止日、公告日、变更原因，`risk_warning` 由简称的 ST/*ST 前缀读出（含 2005–2007 年的 S、G 前缀形式，PT 不算）。全市场约 1.4 万行，core 组每天整表重读一次（约 8 秒）；需要你自己的 Tushare 令牌，没有令牌时这一步跳过、不发请求。名称区间也覆盖停牌期间，所以派生停牌行的 `risk_warning` 改为先取这里，查不到时才按停牌前后一致的第一手记录沿用：此前停牌期间被 ST 或摘帽的约 2.7 万个停牌日只能留空，现在有了答案。实测名称推出的 ST 与 baostock 在 1,690 万个有成交的股票日上只有 7 个不一致，都是生效日差 1–4 个交易日；与 Tushare `stock_st` 在 2018-06-29 完全一致。代码变更过的少数股票（如 000043.SZ）记在新代码下，仍按前后记录判断。已有配置用 `cne config upgrade` 把这一步加进 core 组，再按年运行 `cne derive trading_status --start <日期> --end <日期>` 更新停牌行。
- 停牌日不再把 ST 股票标成非 ST：由日线缺口推出的停牌行，`risk_warning` 改为看停牌前后最近的第一手记录——两边一致就沿用，不一致（停牌期间被 ST 或摘帽）或缺一边就留空，基金一律为非 ST。此前 2026-08-30 之前写入的停牌行直接写成非 ST，湖里约 48 万个股票停牌日中有约 8.2 万个实为 ST，一个也没标出来（如 2018-06-29 停牌的 10 只 *ST）。以 Tushare 名称变更史为准核对，两边一致时沿用的判断在约 45 万个停牌日上正确率 99.9%，可恢复约 72% 的 ST 停牌日；已有的湖用 `cne derive trading_status --start <日期> --end <日期>` 按年重算即可更新。
- 配置了自己的 Tushare 令牌时，审计会把最新交易日与 Tushare 对照：日线、复权因子步长、除权除息、停牌与 ST、市值与总股本、两融、资金流、指数成分。Tushare 只作同级来源，不一致最多报 warning，从不改动数据；结果写入 `meta/quality/source_diffs/tushare-peer-<date>.json`。每次约十余个请求，账号没有权限的接口先探测并缓存一周后跳过，`cne doctor` 显示缓存的权限。没有令牌时不运行、不发请求。按 2026-11-02 的数据，复权因子步长检查能当天发现那次 45 只股票的假跳变。
- 新增可选数据集 `broker_forecasts`：Tushare `report_rc` 卖方盈利预测，一份研报 × 一个预测财年一行，按研报发布日分区，自 2016 起可回补；能按任一历史日期重建当时已知的一致预期（`analyst_consensus` 只是没有历史的当日快照）。需要你自己的 Tushare 令牌，并在 `[datasets] best_effort` 中启用；没有令牌时不发任何请求。
- `[sources.tushare]` 新增可选 `api_url`（默认 `https://api.tushare.pro`），可指向协议相同的其他服务器，行仍标为 `tushare`。所有 Tushare 接口改走同一个客户端：统一分页、重试与限流；令牌无效或没有权限时只报一次不重试，按分钟限流时暂停整个来源，单接口日配额用完只停该接口。
- 日更派生复权因子时不再在最新几天制造假的因子跳变：股改送股等发生在已发布历史之前的因子修正，此前只写进当天新增的几行，历史没改，于是最新交易日凭空多出一步（如 600981.SH 在 2026-11-02 跳 ×1.35，审计报出 45 只“没有对应公司行为”）。现在日更让新行接上已发布的因子，较早的修正作为待处理警告保留，由 `cne repair adj-factors --apply` 改写整段历史。已受影响的湖用这条命令修复即可。
- 回补的数据和湖里已有的一样时，整理发布不再重新核验基金无成交证明：这份核验只看已发布的日线、证券列表和证明文件，这几样都没有新版本时就没有新东西可查。实测在完整湖上，重抓一只股票一天的日线（内容不变），整理发布从约 3.0 秒降到 1.9 秒，整条命令从约 4.6 秒降到 3.5 秒。日线或证券列表发布新版本时照常核验；检查水位是否超前于数据的那一步仍每次都跑。

## [0.22.0] — 2026-11-02 · Linux 日更不再卡死，回补和日更只写改动的数据

- **升级步骤：** `pip install -U cnequity` 后重启 `cne serve` 和已在运行的 `cne mcp`。数据集契约没有变化，不需要迁移数据；配置不用改，`[orchestrator]` 可选新增 `batch_stall_seconds`（默认 600）。为绕过 [#56](https://github.com/rootSunc/CNEquity/issues/56) 临时加的 `tdx_daily_backend = "thread"` 可以删掉，恢复 Linux 默认的进程池。 直接读取 Parquet 文件的外部程序要读分区目录下的所有文件：一个分区现在可以有多个文件（见下文）。
- 回补和日更只写改动的数据，不再重写整个分区：此前写入一个分区时，会把整个分区读出来、合并后整份重写成一个文件，写入成本取决于分区大小而不是改动多少。实测补 40 只股票一个月的日线要重写 159,192 行才写进 840 行；按年分区的行业指数每天追加约 1,200 行要重写约 29 万行；补一只股票的分钟线或逐笔要重写整天 170 万到 1,600 万行。现在一个分区可以有多个文件，各文件主键互不重叠：新增的键写成新文件，旧文件不读也不重写；修改只重写包含这些键的文件。同样的 40 只一个月补缺，现在只写 840 行（一个新文件），合并部分耗时 0.4 秒，新版本也只多出新写的文件，其余文件硬链接共享。分区越大、磁盘越慢，省下的时间越多；整理发布里与写入量无关的水位和覆盖检查仍要二三十秒。复权因子和行业指数的派生写入同样改为这种方式。
- 整理发布前不再把整个数据集复制一遍：此前每次整理发布和派生前，都会把当前版本整份复制到工作目录，在不支持克隆的文件系统（如 Linux 常用的 ext4）上是逐字节复制并对每个文件 fsync，与改动多少无关——`daily_bars` 453MB、7,201 个文件，`minute_bars` 4.1GB，`trade_ticks` 5.6GB。现在只复制和当前版本不一致的文件，正常情况下什么都不用复制。
- `cne run maintain` 每天把文件数达到 4 个的分区合并回一个文件，也可以手动运行新命令 `cne storage merge-files`（不加 `--apply` 只报告）。合并不改变行内容时不再跑全湖发布审计（实测 21 个分区从 243 秒降到 5 秒）；合并掉旧版遗留的重复键或清洗掉的行时照常审计。
- 超过 20 万行的分区整份写入时按代码分桶成多个文件（如 `part-b003-of-064.parquet`）：修改已有的键只重写所在的桶，不再重写整个分区——一天 1,400 万行的逐笔、170 万行的分钟线，以前改一只股票就要重写整天。20 万行以下的分区（如每天约 7,600 行的日线）仍是一个文件。分桶只决定文件布局，读取和查询不受影响。
- 整理发布中与写入量无关的固定开销大幅减少：判断日线覆盖到哪天、哪些股票有成交，改为按分区缓存结果，只重算文件有变化的分区，不再每次解码全部约 1,900 万行；北交所 ST 观察收据在输入数据集没有新版本时直接沿用；DuckDB 视图只在对应数据集的版本指针、配置或代码变化时重建，并且只重新定义变化的数据集；基金无成交证明的原始报文按文件指纹缓存解析结果。实测在同一个湖上，没有新数据的 40 只一个月回补从约 29 秒降到 10 秒；补缺口时，交易状态那一次整理发布从约 15 秒降到 2–4 秒，日线那一次仍需约 25–30 秒，主要花在重建依赖日线的视图、重新核验 ST 收据和更新水位上。
- 行为变化：整理发布只清洗它重写的文件。旧版遗留的非交易日行、同一文件里的重复键，此前在分区任何一次写入时都会被清掉；现在要等写入涉及这个文件（修改其中的键）或分区被合并时才清掉。一个分区内多个文件之间重复的键，在下一次写入该分区时就会合并。
- Linux 上 `cne run daily` 不再卡在 `daily_bars`：通达信日线的进程池此前用 fork 启动 worker（Python 3.13 及以下在 Linux 上的默认方式），而主进程在此之前已经用过 polars，子进程继承了 polars 线程池的状态却没有它的线程，第一次并行运算就永远等下去。worker 没有退出，进程池察觉不到，日志只剩每分钟一条 `still working`，一个批次也不会完成（[#56](https://github.com/rootSunc/CNEquity/issues/56)）。现在改用 forkserver（不支持时用 spawn）启动 worker，不需要改配置。macOS、Windows 和 Python 3.14 不受影响。
- `daily_bars` 的进程池卡住时不再一直等下去：此前 worker 挂住但没有退出，进程池察觉不到，只能手动中止。现在连续 10 分钟既没有批次完成、也没有 worker 心跳，就结束这些 worker，在当前进程内重跑未完成的批次，并在日志里写出卡住的批次号。时长由 `[orchestrator].batch_stall_seconds` 控制（默认 600，`0` 关闭）。只作用于 Linux 默认的进程池，macOS 和 Windows 用的线程池不受影响。
- 并行运行的 baostock 步骤不再把 30 秒的 socket 超时留给整个进程：此前每次 baostock 抓取都会改进程级的默认超时、结束时再还原，几个步骤同时运行时会按错误的顺序互相还原，实测 4 个并发抓取 200 轮里有 163 轮把超时留了下来，此后这次运行新开的所有 socket 都带着它。现在超时只加在 baostock 自己打开的 socket 上，其他代码不受影响。
- 每次日更和回补不再把仲裁改用 baostock 的股票重新抓一遍复权因子：判断缓存是否过期时，这些股票此前看的是从不更新的新浪缓存，所以每次都被当成过期，逐只登录 baostock 重抓。实测同一个湖上，复权因子派生从 200 秒降到 27 秒，每次少重写约 3.7 万行因子；40 只股票一个月的回补因此从约 285 秒降到约 2 分钟。日志里这类股票也不再写成“新浪不可用”，改为注明是仲裁指定。
- 等待文件锁的提示不再一律说“另一个进程持有”：同一次运行里的多个线程排队等 baostock 唯一的连接时也会出现这条提示，现在写成“另一个进程或本次运行的另一个线程持有”。
- macOS 上 `cne serve` 取消任务后，任务不再在面板里长时间显示为“运行中”：任务进程退出后没有被及时回收，macOS 又无法像 Linux 那样从 `/proc` 认出已退出的进程。现在服务启动任务后会立即回收退出的进程。
- 卡住的运行能看出卡在哪里：`daily_bars` 运行期间，每条 `still working` 后面多一行，写出在跑的批次数、最久没有报告进度的批次、它停了多久和它包含的代码。Linux 和 macOS 上，`cne` 命令和 `daily_bars` 的 worker 子进程收到 `kill -USR1 <pid>` 时会把所有线程的调用栈写到 stderr，不必先装 py-spy；第一条 `still working` 会提示这条命令。
- `macro_indicators` 新增 `usdcnh`：美元兑离岸人民币日收盘，来自新浪外汇日 K（`source=sina`，2014-11-07 起），日更和回填都会写入。它是离岸收盘，不是在岸中间价，也不和东财的收盘拼接；新浪拒绝请求时只停这一列，国债和 Shibor 照常写入。`cne backfill macro_indicators` 按区间回补时也会写入美国 10 年期国债收益率 `usbond_yield_10y`（与中国 10 年期来自同一张东财报表），此前只有日更会写。

## [0.21.0] — 2026-10-31 · 修订改为硬链接并默认只留 5 代，验收只看核心数据集

- **升级步骤：** `pip install -U cnequity` 后重启 `cne serve` 和已在运行的 `cne mcp`。`share_structure` 升到 schema 版本 2，新增可空列 `float_a_shares`（见下文）；已有行为空，按窗口 `cne backfill share_structure` 补，不为这一列做迁移。`economic_calendar` 也升到 schema 版本 2：历史从“只能积累快照”改为可以回补，并新增可空列 `indicator_code`、`withdrawn`；已有行不用改写，缺的日子用 `cne backfill economic_calendar` 补，说明见 `contracts/migrations/0.21.0/economic_calendar.md`。旧湖运行 `cne migrate` 预览、再 `cne migrate --apply`，补齐本版三步：`delist-dates`、`bar-listing-window`、`financial-comparatives`。升级后第一次 `cne backfill` 或 `cne run daily` 会删掉每个数据集第 5 代以前、没有 hold 的代目录；要留住更老的代，先 `cne storage hold`，或把 `[storage.retention].keep_generations` 设为 `0`。`extends = "builtin"` 的配置里，尽力而为档默认不再调度，要继续采集就在 `[datasets] best_effort` 列出，或写 `["all"]`；完整展开的旧配置行为不变。`financial_statement_items` 和 `share_structure` 进入默认 core 组，完整展开的旧配置运行 `cne config upgrade`。自定义了 `corporate_actions` 主备源的配置，把通达信改为主源、东财改为备源。读取收据里 `coverage.gaps` 整份列表的脚本改读 `sample` 或数据集状态。`list_datasets()` 多了 `support` 和 `enabled` 两列。
- 通达信除权除息记录里的金额和比例不再带着单精度浮点尾巴：这些数是 float32，转成双精度后会多出不超过 4e-8 的误差（0.42 变成 0.41999998688697815，3.348 变成 3.3480000495910645）。写入前按四舍五入收到 6 位小数，每 10 股的分红、送转、配股再除以 10；配股价和份额折算比例同样收到 6 位小数。下次日更和每周复扫会把因此变化的行重写一次。
- 每次发布新版本不再整份复制未变化的分区：新一代与上一代以硬链接共享这些文件，并沿用已记录的校验和，只有本次变化的分区写入新文件。此前在 Linux（ext4 等不支持写时复制的文件系统）上，`daily_bars` 每补一批就新增一份约 87MB 的完整副本（[#54](https://github.com/rootSunc/CNEquity/issues/54)）。文件系统不支持硬链接时照旧复制。快照和增量包仍把这些文件复制成独立副本，不把硬链接带出数据湖。
- `cne run clean` 在交互终端里预览之后分两次询问，默认都不删。第一次只删超出保留数的历史版本，第二次只删已经合并且不在使用中的 staging。正在使用的一代、hold、收据不能用的代、正在运行或被锁住的 staging、orphan、未合并的 run、来源快照和日志都不删。回补和日更不会删 staging，也不会删当前正在使用的一代。`--dry-run`、管道和定时任务不提问。`cne storage apply --phase purge` 仍然不能绕过网页确认。
- 磁盘放不下这次发布时，回补会说明缺多少空间，而不是只退出 1：发布前按“这次要新写的文件 + 1MB 收据余量”和磁盘剩余比较，不够就报 `DiskSpaceError`，并删掉写了一半的代。硬链接沿用的文件不计入需要的空间。写入中途空间耗尽同样报这个错，并清掉未发布的代。`cne storage inspect` 的每一代增加 `exclusive_bytes`，表示删掉这一代能腾出的字节，和其他代共享的硬链接不计（[#54](https://github.com/rootSunc/CNEquity/issues/54)）。
- 回补和日更之后只保留每个数据集最近 5 代：`cne backfill` 和 `cne run daily` 结束会删掉更早的代目录（`[storage.retention].keep_generations`，默认 5，与存储页“最近 5 代”同一口径）。当前版本、`cne storage hold` 保住的版本、收据不完整的版本不删；收据保留，但再读取已删除的代会失败，不会悄悄改读更新的代。释放的字节只计删除后没有其他代还共享的文件。设为 `0` 则不删除。`cne run clean` 仍只预览，网页确认删除不变。引用清单过期或还有未完成的删除时，这一步跳过并在 stderr 说明，已经发布的数据不受影响。升级后第一次回补或日更就会按这个数量清理，要留住更老的代请先 hold 或把该值设为 `0`（[#54](https://github.com/rootSunc/CNEquity/issues/54)）。
- 修订收据不再内联整个数据集的缺口清单：`metadata.coverage.gaps` 改为各类缺口的条数和前 20 条样例（`counts`、`sample`、`truncated`），完整清单仍以数据集状态为准（`gaps_source: "dataset_state"`）。此前欠账越多，每份收据越大，`daily_bars` 回补时单份可达 135MB（[#54](https://github.com/rootSunc/CNEquity/issues/54)）。读取收据中 `coverage.gaps.<类型>` 列表的脚本请改读 `sample` 或数据集状态；已有收据不变。
- 东财数据中心超过 100 页的报表现在能读全：翻过页数上限要在筛选条件后追加 `SECUCODE>"…"`，此前用 `AND` 连接，东财会悄悄丢掉 `AND` 之后的条件，续页又从头读，最终在 100 页处停下（十大股东 `top_holders` 2026 年中报只读到约 5% 的股票，三季报一条没有）。现在改为相邻括号连接、字符串用双引号（单引号会被拒绝）。十大股东另外加入每周的基本面组：此前只能手动回补，8 月后一直没有更新。已回补 2026-03 起的数据。
- 审计不再为修不了的事报警告：配置里已撤下的数据集（如 9-21 停用的 `sector_fund_flow`）最后一个分区停在半月，行数突变降为提示；已退市证券缺的分钟线（来源已不再提供，如 301139.SZ 退市前两天）单独计为提示 `minute_bars_missing_session_delisted`，其余缺口照常警告。
- 新退市的股票在下一次日更就收入退市目录：此前只有手动运行 `scripts/delisted_ops.py discover` 才会收录，期间研究窗口的幸存者偏差检查一直报“有代码待探测”（10-30 的 301139.SZ 元道退因此挡住了下游的研究就绪）。现在 `instruments` 写完后，用同一套可续跑的探测检查最多 20 个尚未归类的代码；探测失败的代码保留待处理，并记一条 `delisted_discovery_incomplete` 警告。离线模拟（`tdx_allow_mock`）或关闭新浪来源时不探测。
- 走 baostock 备源的股票，复权因子不再每天整段重写：baostock 的因子是后复权价除以原始价，再按最新交易日的比值缩放到 1.0；最新交易日每往后移一天，这个比值在浮点末位就会变，整段历史跟着差一个比特（10-30 的修订 124 因此重写了 4,810 个分区，7 只股票相对差约 1e-16）。现在缩放后的因子保留 12 位有效数字。下次日更会把这些股票按新精度重写一次，之后不再变动。
- 股票复权因子的股权分置改革告警不再每天成批出现：2005-04-29 至 2007-12-31 的事件此前不论新浪因子是否和除权条款一致都报警告，现在只在两者不一致时才检查。不一致时用湖里 `share_structure` 的流通 A 股股数变化作为独立证据（股改对价让流通股东每股变成多少股，股数比就是多少）：股数比和通达信条款一致就按条款修正因子，和新浪一致就保留并记为提示，都不一致才报警告。因此这一项的警告从约 3,400 条降到 25 条，约 50 个股改事件的后复权因子会在下次日更时改正（如 000036.SZ 2006-03-28 由 3.4375 改为 2.875）。
- 股本结构对照通达信（`share_structure_peer`）不再把通达信的期末股本刷新和错开几天的同一变动算成差异：通达信每个报告期末等时点会记一条“股本变化”，数值只差单精度舍入，按湖里当时已生效的股本核对后单独计为 `restated`；两边股本相同、日期相差 10 天以内的计为 `date_shifted`。这两类都不再进入东财过期时的通达信补写。10-30 的对照因此从 7 处不一致、142 次仅通达信有，降到 5 处不一致、2 次仅通达信有；同一公告日的东财重述行取较晚抓取的版本。
- `daily_bars` 的增量水位只从 2016-01-01 起找连续区间，和 `index_bars` 一致：退市回补补入的单只 1990 年代历史（如 000508.SZ 1993–1997）此前会让水位被“纠正”回 1993 年，下次日更会从那里重抓。2016 年以前的缺口照常作为审计发现报告；全市场缺日检查从 2001-01-01（深度历史起点）算起，这类单只早年历史不再把 1997–2000 年误报为 952 个缺失交易日。
- `instruments.delist_date` 统一为文档约定的“最后一个上市交易日”：baostock 补入的退市股此前直接写入其 `outDate`（摘牌日，当天已不再上市），比约定晚一个交易日，按 `delist_date >= trade_date` 筛选的股票池会在摘牌日多纳入这些股票。新写入的行改为摘牌日前一个交易日。原始摘牌日仍保存在退市证据中。新增迁移 `delist-dates` 修正已有行，随后的迁移 `bar-listing-window` 删掉退市日之后的零成交量日线（baostock 在摘牌日当天写的占位行，以及已终止上市基金后来的通达信占位行）；有成交的行不会删除，只报告。`cne migrate` 预览，确认后 `--apply`（保留旧版本）。
- 公告索引 `announcement_index` 回补不再卡在披露高峰日：巨潮单个查询最多返回 3,000 条，高峰日要按板块、行业、公告分类拆开读，但不属于任何分类的公告（如未上市公司的招股意向书）拆完会漏掉，2020-04-28 每种拆法都正好少 3 条，核对通不过，回补停在这一天，2021 年起的历史一直没读到。现在拆分差几条时，再按代码、时间正反方向翻页补上这些公告，只有合计去重后正好等于巨潮报的总数才接受，离线回放同样适用。巨潮不同服务器对同一查询给的总数不一样（有的列出已取消的公告，如 2020-04-28 创业板建筑业 126 和 128 条随机出现），此前翻页中途总数一变就判为失败；现在每页重试到和第 1 页同一个总数，一组完整包含另一组、且等于它自己报的总数时保留大的那组（实测少的一边缺已取消公告，也缺正常年报），不是包含关系仍判为失败；大的那组所在服务器很少被分到、某页始终取不到时，退回用小的那组并记警告。
- 财报对照同花顺的审计不再把会计准则重述当成数据错误：同花顺把较早报告期的数值改成后一年年报重述后的口径，却仍挂在首次披露日期下，湖里保留的是首次披露的数值。实测 1,250 处差异中 1,246 处落在这类可能被重述的报告期（如 2017 年研发费用从管理费用拆出、2022 年解释 16 号递延所得税），现在单独以提示（`financial_statement_peer_restated`）计数，只有其余差异才报警告。
- 财报的营业总收入（`revenue`）和归母净利润（`net_profit`）开始收录更正和追溯调整后的版本：这两项此前只取东财业绩报表，那里永远保留首次公告的数字，公司发更正公告（如 300152.SZ 2024 年报）或同一控制下合并追溯调整（如 688121.SH）后湖里仍是旧数。现在也从利润表取，数字变了就以利润表的重新披露日期另存一个版本，首次披露的数字不动，按时点查询不会提前看到。历史上已经发生的更正一次性补齐。
- `cne serve` 的日线详情页不再把 2001 年以前没有日线的 952 个交易日列为缺口，口径和审计的缺日检查一致。另外一次性给 1,037 个有成交但缺状态行的“证券-交易日”补了“正常交易”。
- 财报和同花顺的对照：湖里同一科目后来出现过不同数值的版本（即已记录的更正），差异计入“重述”提示，不再报警告。例如 000909.SZ 2024 年报的营业成本在 2026-09-28 做过会计差错更正，同花顺只保留首发值。
- 交易状态的历史 ST 证据检查（`trading_status_coverage_start`）：其余证券都已覆盖、只剩北交所 359 只没有免费数据源时，记为提示而不是每天的警告，并提示可用 Tushare Pro 补齐。
- 审计的“行数骤降”（`row_count_mutation`）不再误报停采的数据集：没有任何分区包含审计日时（例如 push2 被封后停采的 `sector_fund_flow`），最新分区变小是因为没再采数，现在按“落后”处理，记为提示。监管事件 `regulatory_events` 补派生了 2018–2022 年 7 月和 2024–2025 年（此前湖里完全没有 2018–2025 年）。
- 交易状态 `trading_status`：每天在复权因子派生之后，用当天成交量大于 0 的日线给没有状态行的证券补一行“正常交易”（此前要手动运行 `cne repair status-traded`）；零成交的占位日线不算证据，没成交的基金仍然没有状态行。另外一次性改写了退市日之后的 7,990 行错误状态：其中 7,233 行是 2026-07 至 09 东财给已退市代码报的“正常交易”，其余是旧退市日口径下推导或 baostock 的“停牌”，以及 301139.SZ 退市后被沿用的 3 行，现在都改为“已退市”。
- 财经日历 `economic_calendar` 和财经事件 `economic_events` 新增 `withdrawn` 列：金十给改期或重发的事件换了新编号，旧编号的行此前会一直留在湖里，看起来像一次从未公布的事件（例如日本 10 月制造业 PMI 终值，旧行排在 11-05，新行排在 11-02）。现在每天抓取窗口时，窗口内湖里有、金十这次没返回的事件会标记为 `withdrawn = true`，不删除；`central_bank_rates` 视图会排除这些行。财经日历回补也会重新抓取有缺指标编号的日子。
- `cne check` 和 `cne status` 不再提示“15/30/60 分钟线有 N 个交易日待重算”：这几张表本来就是按需派生，每天提示只是噪音。待重算的交易日仍在 `cne serve` 的数据集页面显示，需要时运行 `cne derive`。
- 公告索引 `announcement_index` 回补不再因巨潮总数少算一条而卡住：按板块、分类拆开读取后，合计比不拆分时的总数多出几条（最多 5 条，且不超过 0.1%），并且仍包含不拆分时看到的每一条，就接受结果并记一条警告。2022-08-31 深市拆分合计 5,854 条、总数 5,853 条，几小时内重试 4 次都一样。少于总数仍然报错。
- 财报日更读取东财时，如果遇到行数和声明不符（披露高峰期边读边有数据变动），先重试两次再切到通达信备源：10-30 东财业绩报表声明 5,577 行、实际读到 5,568 行，整天的三季报因此只拿到通达信数据，缺期末现金和每股指标。
- 新增 DuckDB 视图 `central_bank_rates`：按金十指标编号从财经日历取出 23 家央行（美联储、欧洲央行、英国、日本、中国人民银行等）2008 年以来的利率决议，附变动幅度 `change` 和超预期幅度 `surprise`；`policy` 标出各央行的主要政策利率。
- 财报的期末现金及现金等价物（`end_cash`）补齐：原来取自东财 DMSK 现金流量表的 `END_CCE`，这个字段几乎全为空，湖里 2023 年以来每季只有约 200 条。现在改取东财 F10 现金流量表，一般企业、银行、保险、券商四类都覆盖。F10 在 2005 年以前没有这一项。
- 财经日历 `economic_calendar` 可以回补历史：`cne backfill economic_calendar --start --end` 按月回补 2008 年以来的数据，只抓湖里缺的日子。新增 `indicator_code` 列（金十的指标编号），同一指标在不同年份、措辞变化后仍是同一序列；2026-10-30 之前写入的行这一列为空。
- 新增两张金十数据快照表，和财经日历走同一个接口、同一套请求头：`economic_events` 收录财经事件（央行议息、官员讲话、重要会议），窗口同财经日历，时间未定的事件 `event_time` 为空、`time_status` 为“待定”；`market_holidays` 收录全球交易所休市安排，每日抓取当日起的 30 条（约两个月），`note` 注明港股通南、北向是否关闭。两张表都属于 `best_effort`，只能从启用之日起积累。
- 财经日历 `economic_calendar` 恢复采集，数据源换成金十数据：东财的 `RPT_ECONOMICCALENDAR` 已下线。每日抓取前 2 天到后 14 天的事件，字段包括发布时间、国家、指标、星级、预测值、前值（有修正值时取修正值）、实际值和单位；同一事件以金十的 `data_id` 为键，公布实际值后更新同一行。新增数据源 `jin10`，可在 `[sources]` 中关闭。
- 通达信财务包的营业收入纳入财报：每日对照把它和湖里的营业总收入单向比较，只有营业收入大于营业总收入才算不一致（含金融子公司的公司本来就应该是营业总收入更大）；东财失败、由通达信补写时，只给上一期营业收入等于营业总收入的公司写入 `revenue`，其余公司留空，不用营业收入冒充。2026Q3 实测可写入的公司 2,491 家，和东财同期都有值的 1,661 家全部一致。
- 财报每天对照通达信：core 组在 compact 之后新增 `financial_statement_tdx_peer` 一步，下载当前披露季的通达信财务包（按 MD5 缓存，未变不重复下载），把近 14 天东财新披露的数值逐项比对（容差 0.1%），并列出通达信已有、披露日早于当天、湖里却没有的报告，结果写入审计。只报告，不写数据。10-27 实测 34,121 个值有 34,118 个一致，没有漏抓的报告。
- **数据集契约变更（0.21.0）：** `share_structure` 升到 schema 版本 2，新增 `float_a_shares`（流通A股，来自东财 `LISTED_A_SHARES`）。`float_shares` 对 A+H 公司把 H 股也算在内（兖矿能源 600188.SH：76.6 亿对 59.6 亿 A 股），算 A 股流通市值或换手率要用新列。已有行这一列为空，可用 `cne backfill share_structure --start … --end …` 按窗口补；不需要迁移。
- `share_structure` 有了备源：每周复扫读取的通达信除权除息记录里本来就有股本变动（变动后的总股本和流通A股），现在顺带存为对照快照，每周和湖里对照（审计 `share_structure_peer`），不另发请求；300 只抽样里两边同日的 1,435 个变动有 1,430 个总股本一致。东财超过 4 天没有更新时，补写近 90 天只有通达信有的变动：`announce_date` 取复扫当天（通达信没有公告日），`float_shares` 只在确认等于流通A股时填写，限售股留空（`share_structure_backup`）。
- `share_structure` 移入默认 `core` 调度组，每天更新（此前在可设为每周的 fundamentals 组）。用 `extends = "builtin"` 的配置自动生效。
- `trading_status` 改以交易所行情板为主源：先问沪深交易所的股票与基金行情板和北交所行情板，东财只补行情板没答到的代码（push2 暂停时跳过），都答不到的才沿用最近一次一手读数。行情板请求遇到连接错误会退避重试两次——10-27 深交所断开一次连接，2,906 只深市股票因此只能沿用前一天的状态。沿用行按原来源标注（如 `exchange_cached`、`bse_cached`），不再一律记作 `eastmoney_cached`；已存的旧标签不改。审计 `trading_status_cached_fallback` 把没有上市日期、行情板也不列出的占位代码单独计数，不再算作缺状态（10-27 报的 97 个里有 89 个是这类）。
- 每周复扫 `actions_sweep` 不再给已有送转拆分的事件重复写一行：通达信把送股和转增合记为一个 `bonus` 比例，湖里已有东财或同花顺分开记录的送股、转增时，复扫此前仍会写入通达信这一行，同一事件的股数乘数被算两次。现在和日更一样，两边总数一致时保留已拆分的记录（容差放宽到 1e-4，通达信比例只有 5 位小数）。
- 按股票补抓公司行为（`cne backfill corporate_actions`）、补漏的除权事件和基金历史补扫，也和日更一样不再写入通达信合并的送转行：此前定向补抓会把 920021.BJ 2021-11-05 的 0.51471 写回到同花顺已拆分的 0.5147058 旁边，复权因子的水平随之改变，日更时与旧历史在 10-28 接不上。
- `cne backfill` 开始前不再重新发布已经发布过的暂存数据：此前只把状态为成功的合并发布当作已完成，带警告完成的运行（湖里有 1,301 次）每次补抓都会被再发布一遍，把之后修复删掉的行写回来（如 920021.BJ 的重复送转行）。
- 东财除权数据同一天有多个分红方案时不再只保留一个：如 301039.SZ 的 2025 年报（每股 0.21）和 2026 一季报（0.14）同在 2026-07-06 除息，此前只记 0.21，现在按方案相加为 0.35。影响东财做备源、对照报告和东财回补；已存数据经核对未受影响。
- 复权因子的两项检查不再把基金现金分红当成漏掉的一步：基金后复权按设计只处理拆分、份额折算和送转，分红不让因子跳，但除权记录核对（`adj_factor_corporate_action_divergence`）和前收盘核对（`adj_factor_pre_close_divergence`）仍按分红推算应有的一步，10-28 因此报了 12 个 error 和 7 个警告。现在基金只核对份额事件，漏掉的拆分照样会报。只影响检查，已存的复权因子无需修复。
- 复权因子与除权记录的交叉检查不再误报 `adj_factor_action_implies_nonpositive_price`：同一次推导既追加当日因子、又重写部分证券的多年历史时，检查对所有证券用同一个最早日期去找上一行因子，把当日这一步和多年前的一行配对，期间的分红全部叠加到这一步上。现在每只证券按自己在本次输出里的首日回看。只影响检查，已存的复权因子无需修复。
- `corporate_actions` 日更改以 TDX 为主源：用 TDX 行情里交易所调整后的前收盘价找出当日除权的证券（全市场约 70 次请求），再取这些证券的 TDX 除权除息记录。10-27 实测找出东财列出的全部 6 只股票，外加东财不覆盖的 1 只 ETF 分红。东财的全市场查询保留为备源和同日对照（审计 `corporate_actions_peer`），两边送转总数一致时用东财区分送股与转增。新增每周调度组 `actions_sweep`，用 TDX 复扫全市场近 30 天的除权记录（单连接约 24 分钟），补上前收盘看不出的不足半个最小价位的分红。用 `[[failover.datasets]]` 自定义了 corporate_actions 的配置需把主备源对调。
- `index_constituents` 日更改用指数发布方的官方文件：上证指数、沪深 300、科创 50 取中证每日成分与月末权重文件，深证成指、创业板指取国证调样与权重；东财只在某指数官方文件取不到时补该指数，并每天另存为对照快照，审计报告两边差异。读取时同一指数、同一天只认一个来源，官方成分优先，避免两份名单合并成并集。10-26 对比：四个指数与东财完全一致；上证指数东财漏了 40 只 B 股和 2 只新股、多了 3 只已剔除的 ST 股。已存的东财历史快照不改动。
- `financial_statement_items` 移入默认 `core` 调度组，每天更新：它是核心档数据集，放在可设为每周的 fundamentals 组里时，新披露的季报要等好几天才入湖。用 `extends = "builtin"` 的配置自动生效；完整展开的旧配置可运行 `cne config upgrade` 同步。
- 财报日更不再为后续报告里原样重复的往期对比数新增版本：东财报表接口的发布日期是“最近一次发布”，同一数字会在一年后的报告里作为上年同期或期初数再出现，此前每次都记成一个新版本，让该科目的公告日在 best_effort 读取中晚了一年。数值有变化的更正照旧保留。已入湖的 11.7 万行重复不删除（严格 PIT 对回填历史只能读到这些行）。新增迁移 `financial-comparatives`：为 9,287 个只在往期对比数中出现过的科目补一行按本期原披露日重建的记录（`eastmoney_backfill`，严格 PIT 仍不读取）；`cne migrate` 预览，确认后 `--apply`。
- 场内基金当天只有不足一手（1–99 份）的成交时，TDX 记为 0 手、成交额为正，这条日线原本只能等东财或同花顺补；现在先向交易所日 K 取（按份计量，金额取整到元），东财被封或同花顺尚未更新时不再缺行。
- 截面检查不再把已发行未上市的新股算作缺交易状态：没有上市日期、湖中也从未成交的代码，只要有有效的无数据证据，就和 `daily_bars` 一样视为未上市。
- **验收只看核心档：** `cne check` 和稳定性门槛（`cne verify --runs`）只按 12 个核心档数据集判定，不论它们由哪个调度组采集；其余数据集的过期、缺口和审计 error 照常列出，不计入结论。稳定性门槛改为每个交易日汇总所有 `daily:*` 运行、按数据集取最新结果，报告的 `job_name` 改为 `core_datasets`（旧的 `daily:core` 报告仍可通过发布校验）。运行状态也按档位判定：核心档数据集失败会让它所在的调度组运行失败（如财报失败使 fundamentals 组失败），`industry_index` 等非核心数据集失败只算降级。`cne status --datasets --gate` 新增 `--core-only`。
- **升级注意：** 数据集新增支持档位（`DatasetSpec.support`：核心、扩展、尽力而为、可选），`list_datasets()` 多了 `support` 和 `enabled` 两列。尽力而为档（东财 push2 资金流、新闻快讯、人气榜、一致预期、板块成员等 14 个）**默认不再调度**：`extends = "builtin"` 的配置要继续采集，在 `[datasets] best_effort` 中列出需要的数据集，或写 `["all"]`。配置文件自己的调度组 `steps` / `steps_add` 写到的照旧启用，所以完整展开的旧配置行为不变；`cne config minimize` 会把这部分写成 `best_effort` 列表。未启用的数据集新鲜度显示为 `removed`，已有数据保留，`cne backfill` 仍可单独运行。
- 复权因子推导等流水线在被其他程序（如 EquityLab 的定时任务调用 `scripts/run_catchup.py`）直接驱动时，同样会提高打开文件数上限，不再因 launchd 的 256 上限失败。

- `financial_statement_items` 新增备源 `tdx_fin`（通达信全市场季度财务包，按索引 MD5 校验，免注册）。东财日更失败时，改从通达信写入近 14 天内的新披露，运行记为降级而不是失败。`cne backfill financial_statement_items --source tdx_fin [--start --end]` 只补湖中缺少的科目，不覆盖已有值；通达信会用更正后的数值改写旧季度包，所以较早的披露标为 `tdx_fin_backfill`，严格 PIT 不读取。不含 `revenue`（包内是营业收入，不是营业总收入）和 indicator 比率。
- 定时任务与 `cne` 命令启动时提高进程的打开文件数软上限：launchd 默认只有 256，扫描 `daily_bars` 六千多个日分区时会报 `Too many open files`，复权因子推导自 10-26 起因此失败。
- 度量表（`meta/stats`）只在有运行真正写入数据后才判为过期，并且只重算被写入的数据集：此前任何一次新运行（包括 0 行的失败回填）都会让整张表过期并全量重算，每隔十几分钟一次的快讯事件流让控制台几乎一直显示「度量表过期」。`cne serve` 概览页最多等 3 秒让这类小范围重算完成，再显示结果；度量表汇总（`cne check` 显示的行数和容量）仍按全湖统计。
- 控制台质量页的「主要检查」不再显示为「?」：同花顺板块行情、国证指数成分、申万行业、Baostock 估值与历史 ST 回补这几个步骤写入发现项时把检查名放在 `code` 字段，而其他检查和读取方都用 `check`。现在统一写成 `check`，已存在磁盘上的旧报告也能正确显示名称。
- 同花顺已停用的板块不再每天报「板块行情抓取不完整」警告：季节性主题板块（如「2026一季报预增」）停用后仍留在同花顺目录里，但行情接口返回 0 条、年度文件也已删除，重试无法恢复。现在这类板块记为已停用并写一条信息级发现项（`sector_bars_board_retired`），湖里已有的历史行情保留不动。

## [0.20.0] — 2026-10-25 · 新增行业层级、支持原始财务报表解析

- **升级步骤：** `pip install -U cnequity` 后重启 `cne serve` 和已在运行的 `cne mcp`。数据集契约只有兼容变更：`industry_members` 升到 schema 版本 2，新增 6 列层级列（见下文），新写入的东财行 `industry_code` 固定为三级行业；按固定层级统计请读 `l1_*`..`l3_*`。旧湖运行 `cne migrate` 预览、再 `cne migrate --apply`，补齐本版四步一次性迁移：`industry-levels`（在线读取东财当前板块层级）、`sw-delisted`、`offshore-final`（在线读取新浪 COMEX 黄金最终日线）和 `sw-never-listed`。基金派生状态行要标为非 ST 的，另按窗口运行 `cne repair status-traded --start … --end … --apply`。时点读取的截点改按北京时间日期判定，`as_of=T` 不再包含 T 日公告。EquityLab 等下游的消费契约无需改动。
- `load_profile` 新增 `pit_mode="published"`：只认记录了发布时间的值，不用公告日或入湖日代替，且不早于值生效日；`cutoff` 指定截至日的北京时间截点（收盘信号用 15:00），过了截点的发布从下一天起可见。另加 `canonical`（按当日生效代码匹配）、`data_root` 和 `revision_map`（固定版本读取）。
- 新增 `cnequity.query.load_profile`：一次取多只证券、多个截至日的多项时点资料（上市、交易状态与 ST、股本、股东户数、财报科目、申万/东财各级行业），每个值带它描述的日期、最早可知日、来源和时点质量（`strict` / `reconstructed` / `snapshot_only`），缺失的值给出原因（上市前、退市后、超出覆盖、尚未公布、值未知、无时点证据、无记录），过旧的值标 `stale`。每个数据集只读一次。
- 申万行业快照不再包含从未上市的证券：申万在 IPO 审核阶段就给公司定行业，且文件没有剔除日期，IPO 未完成的公司会一直留在之后每个月的快照里。这类代码在证券主表、日线、交易状态和公告里都没有任何记录，东财也不列出。只有四类记录全都没有才剔除；回填时剔除，旧湖用 `cne migrate --apply` 删除。剔除的证券记在 `meta/sw_never_listed.json`，`cne verify --industry` 以 `excluded_never_listed` 继续列出。
- 新增 `cne migrate` 一步 `offshore-final`：替换 COMEX 黄金（`GC0.CMX`）在 CME 交易时段结束前存入的日线。写入端已改为收盘后才写、并重读最近 7 天，但更早的盘中值没有被替换，部分收盘价与新浪最终值不同，个别交易日缺行。迁移在线读取新浪最终日线一次，只改有差异或缺失的行。
- 新增 `cne derive industry_crosswalk`：在申万与东财都有完整快照的同一天，按层级比较两边行业的成员，写出每对行业的成员数、重叠数、Jaccard、相互包含比例和关系（等价、被包含、部分重叠）到 `meta/industry_crosswalk.parquet`。只用同日证据、只比较两边当天都有的股票；0.20 之前的东财快照层级不全，不作证据。每次运行追加当天证据、保留更早的日期，不合并任何行业。
- 申万行业和国证指数成分按月回填只取已经结束的月份：此前当月最后一个已知交易日也被当作“月末”，周日运行会生成日期为下一个（尚未开盘的）交易日的快照。
- 新增 `cne derive industry_taxonomy`：为每个行业写一个稳定身份 `industry_id = 体系:版本:代码` 到 `meta/industry_taxonomy.parquet`，带层级、名称、上级、首末出现日期和最大成员数。申万 2021 年 7 月换代时复用了代码字符串（两版都有的 161 个三级代码下，只有 54% 的股票代码没变），单凭代码分不清是哪一版，所以版本是身份的一部分：`sw:2014:480101` 与 `sw:2021:480101` 是两个行业。东财板块代码在所有快照里名称不变，身份为 `eastmoney:board:代码`。申万文件不发布名称，名称列为空。
- 申万行业历史展开为月度快照时按 `instruments` 的退市日剔除已退市股票：申万文件只有计入日期、没有剔除日期，退市股票的最后一个行业会一直带到之后每个月，退市多年的股票仍带着申万 2014 的旧代码出现在之后的快照里。旧湖用 `cne migrate --apply` 删除这些行；东财行是来源当天的实际观察，不改。`cne verify --industry` 新增 `unexpected_members`，按原因（退市后、未知证券、非股票、上市前）列出不该出现的成员；上市前的行是申万在首个交易日前就给新股定了行业，只报告、不判为缺口。CDR 同样计入应有集合。
- 新增 `cne verify --industry`：只读检查 `industry_members` 的完整性。每个分类体系的每个快照对照当天上市的股票（沪深、北交所分开），每个层级的每个行业对照上一个快照，报出成员缺失、整个行业消失或成员减半以上；分类体系整体换代（如申万 2014→2021，2021-07-30 有 66% 股票换码）单独列出，不当作缺失；0.20 之前写入的东财快照层级不全，标为部分快照、不参与行业对比。有缺口时退出码为 1。
- **数据集契约变更：** `industry_members` 升到 schema 版本 2、`data_version=v2`，新增 `l1_code`..`l3_name` 六列，`industry_code`/`industry_name` 固定为三级行业。此前东财每只股票的三个行业板块只留一个，留哪个取决于分页顺序，同一只股票逐日在一、二、三级之间跳动，按行业统计时看起来像整组行业漏采。现在三级都保存。旧湖运行 `cne migrate --apply` 为已有行补层级列（东财行需在线读取当前板块层级）；旧东财行只能补出所存板块及其上级，其余为空。迁移说明见 `contracts/migrations/0.20.0/industry_members.md`。
- `cne repair status-traded` 补的 ETF/基金状态行写 `risk_warning=false`：ST 制度不适用于基金，此前写成未知（null），下游把整个基金池当成“ST 未知”。股票行仍为未知。已入湖的基金派生行用同一命令按窗口预览、`--apply` 改正。
- 时点（PIT）读取按北京时间日期比较 `available_at`、`source_published_at` 和观察时间，不再按 UTC 日期。此前巨潮公告标为次日 00:00（北京时间）起可用，却会出现在当天 `as_of` 的结果里；修复后 `as_of=T` 不再看到 T 日公告。严格模式下，UTC 16:00 以后（即北京时间已到次日）抓取的行，观察日按北京时间算作次日，当天的 `as_of` 不再收录。
- 资产负债表恒等式检查改为每个来源各自核对：此前按条目取最新值，会把巨潮原始年报（首次披露）的资产和数据商重述后的权益拼在一起，产生大量误报；改后只报来源自身不平的。
- 巨潮原始报表解析能识别折行的权益标签（「所有者权益（或股东权 / 益）合计」），此前大量报告期因此缺 `total_equity`，查询视图会把原始年报的资产与重述后的权益配在同一期。已入湖的数据用 `cne repair financial-originals --reparse --apply` 补齐。
- 分钟线与日线成交量核对允许整手取整误差：通达信成交量以 100 股为单位，日线截掉零股、每根分钟线各自取整，冷门 LOF 一天只成交几百股时比值会偏离 5% 以上，而成交额完全一致。差额不超过每根有成交的分钟线一手（再加一手）时不再报 `minute_bars_daily_outliers`。
- `cne run maintain` 每天先对欠账里还有键的数据集运行 `cne backfill <数据集> --outstanding`，再做审计和门禁。此前欠账只有手动修复才会重试，来源晚几天才有数据（如 Baostock 停牌记录约晚一周）的键会一直挂着；重试失败只报告，不判维护失败。
- 日线覆盖判断停牌时，上市公司自己的停牌公告也算证据：停牌公告与之后 10 个交易日内的进展或复牌公告之间的交易日（不含公告当天）视为停牌，第一手的交易记录仍可否决。push2 不可用期间沪市停牌不再要等约一周后的 Baostock 核对才从欠账里消掉。提示性公告、风险警示停牌、临时停牌和可转债转股停牌不计入；在 2015–2026 全湖上回测，3,929 个由公告推出的停牌日没有一天有成交。
- 数据集来源登记补齐：`adj_factors` 的派生因子（北交所与基金份额变动）登记为补充来源，`financial_statement_items` 的巨潮原始报表与 `index_constituents` 的交易所指数快照登记为修复来源。审计不再对它们报 `unrouted_source`，`cne sources` 列出的条款也包含这些写入方。

## [0.19.0] — 2026-10-25 · 命令行定时任务、一次性迁移与期货截面验收

- **升级步骤：** `pip install -U cnequity` 后重启 `cne serve` 和已在运行的 `cne mcp`。数据集契约没有变化。旧湖先运行 `cne migrate` 预览、再 `cne migrate --apply` 补齐一次性迁移（取代已移除的 11 个 `cne repair` 迁移命令）；调度或脚本里用到下文已移除命令和 `cne backfill` 开关的，按对应替代改写。现有完整配置照旧可用，可用 `cne config upgrade --minimize --dry-run` 预览改为继承默认值；用 `scripts/scheduler/` 的，先运行 `uninstall_scheduler.sh` 再 `cne schedule install`。不在项目目录运行时，配置可放在 `~/.config/cnequity/config.toml`，`cne config path` 显示实际使用的配置。
- **移除不再使用的命令与开关（不兼容）：**
  - 11 个一次性 `cne repair` 迁移命令（`missing-values`、`financial-announcements`、`daily-bar-coverage`、`fund-factors`、`fund-listing-dates`、`valuation-basis`、`orphan-symbols`、`stale-suspensions`、`status-outages`、`status-listing-window`、`misdated-valuation`）：0.17 及更早版本的湖用 `cne migrate` 修正；
  - `cne derive bse_code_migration` 和 `cne derive valuation_orphans`（`valuation_metrics` 回填会自动清理孤立行）；
  - `cne backfill` 的 `--eastmoney-bj-repair`、`--bj-amount-repair`、`--tdx-volume-repair`，以及已迁出的开关（`--payment-date-repair` 等改用 `cne repair <名称>`，`--shfe-annual-archive` 改用 `cne import shfe-archive`，`--refresh`/`--force` 改用 `--refetch`，`--margin-source` 改用 `--source`，`--retry-failed` 不再需要）；
  - 仓库 `scripts/migrations/`：分区改写改为随包提供的 `cne repair repartition`（默认预览，`--apply` 改写）；0.12 及更早版本写入的湖请先用 0.19 或更早版本迁移再升级。
- 期货/期权最新交易日截面可以证明完整了：交易所有当天的官方合约文件、且文件里当天在市的合约都有行情时判为 `OK`（此前即使一个不缺也只能是 UNVERIFIED，`cne check` 因此一直 ✗）。默认走新浪的大商所无法证明，作为限制写在结果旁，不判失败；缺当天官方文件时仍为 UNVERIFIED。
- `cne run maintain` 检查最近收盘交易日各日更组的运行：`[job.maintenance] gate_groups`（默认 `core`）失败立即判失败，其他组连续失败 `soft_fail_max_days`（默认 3）个交易日才判失败，与旧日更脚本的规则一致并沿用其计数。
- 配置用 `steps_remove` 或 `enabled = false` 有意移出调度、且没有别的组再跑的数据集，新鲜度显示为 `removed`（保留真实的最后日期），不再判为 STALE；`cne check`、`cne status --gate`、审计、`cne run maintain`、收尾补抓和控制台对此一致。把 step 加回调度后又会按期判断。
- 新增 `[[job.events.schedules]]`：在配置里写多条事件流计划，每条有自己的事件组、间隔、随机延迟和北京时间静默时段，打包定时任务按计划运行（`cne schedule install --events`），控制台只读展示。没写计划时仍用控制台设置的单个事件组。
- 新增 `[source_health] vantage`：在配置里写一次网络出口标签，源探针、源健康记录和 `cne run maintain` 都会带上它；`CNE_SOURCE_VANTAGE` 和 `--vantage` 仍可在单次运行时覆盖。
- `fund_flow_ths` / `sector_fund_flow_ths` 默认仍是不判新鲜度的兜底表；配置的日更调度组里排了它们（push2 不可用时用 `steps_add` 换入）时，改为要求最近收盘交易日有数据，收尾补抓会重试缺的那天，新鲜度门禁也会报出来。
- `cne backfill` 只保留通用选项（帮助里的选项从 32 个减到 11 个）。数据集专属的修复改为 `cne repair` 子命令，默认预览、`--apply` 运行：`payment-dates`、`delisted-actions`、`ex-dates`、`bar-amounts`、`bar-turnover`、`bse-tip-turnover`、`valuation-outage`；上期所年度包导入改为 `cne import shfe-archive`。新增通用的 `--refetch`（取代衍生品的 `--refresh` 和 `sector_bars` 的 `--force`）和 `--source`（取代 `--margin-source`）；`--retry-failed` 本来就是默认行为，不再需要。旧开关已移除（见下文）。
- 新增 `cne migrate`：一次找出并运行这个湖还欠的一次性数据迁移（默认预览，`--apply` 运行），结果记在 `meta/state/lake.json`。新建的湖会记下建湖版本，不欠早于它的迁移；`cne doctor` 会提示还没检查的迁移。弃用的一次性 `cne repair` 命令改由它统一运行（命令本身已移除，见下文）。
- 新增 `cne schedule install|status|remove`：在命令行为当前用户安装、查看、移除定时任务（macOS launchd、Linux crontab、Windows 任务计划程序），与 `cne serve` 操作页是同一个任务；没给出的选项保留面板里的设置。
- 新增 `cne run maintain`，定时任务在每个交易日日更后自动运行：运行审计（`[job.maintenance] full_audit_weekday` 那天做全湖审计）、新鲜度门禁、源探针与 SLO、运行证据核验、元数据备份和过期预览。此前只有仓库脚本做元数据备份，用 `cne init --schedule` 或控制台装定时任务的湖没有 manifest 备份；备份改用 SQLite 备份接口，不再依赖 `sqlite3` 命令。
- `scripts/scheduler/` 弃用，打包定时任务覆盖它的全部功能（多条事件流计划、出口标签、按日核对的兜底表）并经过验证后才移除；迁移时先运行 `uninstall_scheduler.sh`，再 `cne schedule install`。`backup_meta.sh` 已改为调用同一份备份代码。
- 凭证读取顺序改为环境变量 → 文件 → 配置里的值：新增 `[sources.tushare].token_file` 和 `[sources.ths_official].api_key_file`（定时任务读不到 shell 环境变量时用它），环境变量现在优先于配置里直接写的值。`cne doctor` 会提示写在配置里的凭证和其他用户可读的配置文件。
- 修复同花顺官方 API Key 参与配置指纹计算的问题：所有凭证字段只按「是否设置」计入指纹，轮换 Key 不再改变指纹。设置了这个 Key 的湖，指纹会在升级后变化一次。东财代理地址也不再出现在 `Config` 的 repr 里。
- 配置可以继承内置默认值：`cne config create` 和首次 `cne init` 写出的配置只有 `extends = "builtin"` 和 `[data].root`，其余设置来自当前安装版本，新版本的设置和调度 step 升级后直接生效，不再需要 `cne config upgrade`。调度组新增 `steps_add` / `steps_remove` / `enabled = false`，换掉一个 step 不会冻结整组。没有 `extends` 的完整配置照旧工作。
- 新增 `cne config show`（生效配置，标出文件里写的值，凭证打码；`--defaults` 打印全部设置）和 `cne config upgrade --minimize`（把完整配置改写成继承默认值的形式，先列出加载后会变化的设置，`--dry-run` 只预览，原文件自动备份）。
- 配置查找统一：未给 `--config` 时依次找 `CNE_CONFIG`、当前目录的 `configs/cnequity.toml`、用户级 `~/.config/cnequity/config.toml`（Windows 为 `%APPDATA%\cnequity\config.toml`）。CLI、`load()`、MCP 用同一套规则，在任何目录运行都指向同一个湖。首次 `cne init` / `cne config create` 在当前目录没有项目配置时写用户级配置；新增 `cne config path` 显示实际生效的配置、选中原因和数据目录。
- 配置里的相对路径（`data.root`、`duckdb.path`）改为按配置文件所在目录解析，不再随工作目录变化。旧配置按工作目录写的相对 `data.root` 在新位置不存在时继续沿用并警告；运行 `cne config upgrade` 会把它固定为原来的绝对路径，湖不会移动。
- 兼容 DuckDB 2.0 与 Polars 2.0：查询结果改用两边都支持的 Arrow 接口（DuckDB 2.0 移除了 `.pl()` / `.arrow()`），依赖下限改为 `duckdb>=1.5`。
- 恢复 0.18.0 误删的 `cnequity.domain.security_identifiers`（证券代码延续注册表）。它是下游直接导入的公开接口，0.18.0 删除后 EquityLab 无法导入；内容与 0.17.1 逐字节相同，见 [Python API](https://github.com/rootSunc/CNEquity/blob/v0.19.0/docs/zh/reference/python-api.md#证券代码延续)。
- 东财走本地代理时，代理没启动（如 Clash 随登出退出）导致的连接被拒不再被当作东财拒绝本机 IP：push2 和 datacenter 的熔断器不会触发，报错直接写明代理地址。
- 东财不可用的日更里，`trading_status` 现在用沪深交易所的基金行情板块给当日有成交的 ETF/LOF 补写 `normal` 行（`source=exchange`）。无成交的基金仍不写行，不会被记为停牌；此前东财不可用时约 2,000 只 ETF 没有状态行，健康检查因此持续报错。已缺失的历史日期仍可用 `cne repair status-traded` 补派生行。
- 修复增量 `adj_factors` 派生在停牌期间断档：停牌第二个交易日起，当日只有零成交占位行，派生误判为从未交易而跳过，停牌期 hfq 因子从此缺失，自愈检查也看不到。现在会沿用上一个因子，自愈检查也覆盖停牌占位行；已有缺口在下次日更时自动重取补齐。在补齐之前，`load(adjust=...)` 对这些停牌行沿用最近一个因子，hfq、qfq、total_return 三种口径结果一致（此前 qfq 和 total_return 会按 1.0 回退为原价并标记为不精确）。
- 东财不可用时，`trading_status` 从深交所行情板块读出的停牌股不再被写成 `normal`：深交所对停牌股的开高低收都填前收、成交量为 0，此前只按开高低为 0（上交所的写法）判断停牌。2026-09-23 起东财不可用期间的深市停牌行会在后续 Baostock 停牌核对中改正，也可对相应日期重跑 `trading_status`。
- 日线「两个独立来源都返回空」和「代码尚未上市」的证据不再在同一次日更里失效：此前证据绑定全市场证券表和 `trading_status` 文件，同一 run 的入湖整理一改写交易状态，证据就作废，`cne check` 因此把已核实无数据的证券（如摘牌当天的 000016.SZ、尚未上市的 001381.SZ）报成覆盖缺口，下一次日更也会把它们重新向各来源请求一遍。现在证据只随该证券自己的上市、退市日期失效；由交易状态推出的无数据证据仍随交易状态文件变化而失效。`cne check` 读取证据时也不再改写状态文件。
- 没有上市日期、也从未成交的新代码，若数据源只返回成交量为 0 的占位 K 线（通达信在上市前按发行价给出），不再被当作已上市写入日线，也不再为窗口内更早的交易日记欠账；这些占位行转入隔离区，代码按「尚未上市」处理。
- 证券从证券列表中消失后推断的 `delist_date` 改为它首次缺席前最后一根日线的日期，即最后一个上市交易日，不再是确认缺席的那次快照日期；此前会晚 1–4 个交易日（如信达证券 10-19 摘牌，最后上市日 10-16，曾记为 10-20）。已记录的日期不自动改写。查询指南中的在市条件更正为 `delist_date >= trade_date`。
- 期货「待补交易日」不再包含补不回的日期：郑商所官方档案缺 2010-06-21、2010-07-01、2010-08-13 三个交易日的文件（当天 404、前后正常），与上期所 2004-06-25、2007-06-04 一样豁免；2019 年起上期能源合约随上期所文件发布，旧路由留下的 INE 回执不再记欠账；交易所文件本身不自洽的行（如 2021-07-28 LU2108 收盘价 3450 高于最高价 3180）仍隔离不入湖，但不再让该交易日一直欠着。
- `cne audit` 对已落盘 Parquet 的行情检查改为与写入时同一套规则：新增覆盖 `minute_bars_15m/30m/60m`、`pre_close <= 0` 以及期货/期权 bar 的不变量。旧湖里此前漏检的坏行现在会报出，按提示重取对应分区即可。
- 每日交易所状态快照（仅写入快照库，不改变 `trading_status` 的权威来源）现在也记录当日有成交的沪深 ETF/LOF；无成交的基金不写行。
- 东财本地代理探测到未运行后，30 秒内不再逐个请求重复探测；代理恢复后第一次成功响应即解除。
- MCP 的 stdio 与 HTTP 传输使用同一套批量请求规则：空数组 `[]` 返回 JSON-RPC Invalid Request 错误（此前 HTTP 返回 202、stdio 不回复），批量里的非法成员只让该成员报错。
- 东财热门榜中被标成 `SZ920xxx` 的北交所股票按 BJ 代码保留，不再丢弃；榜单不足所需条数时按数据源载荷错误上报。东财 clist 翻页失败保留底层错误类别，运行结果里的失败原因不再统一显示为 execution_error。
- 整数字段转换不再经过浮点，超过 2^53 的整数保持精度，越界值不会被舍入回 Int64 范围内。
- CLI 遇到数据湖生命周期冲突（如 `cne clean` 时引用已变化）只打印原因，不再输出 traceback。
- 移除若干无调用方的内部辅助函数（如 `sweep_stock_bars`、`fetch_adj_factor_series_baostock_many`、`finish_metrics`）。下游公开导入面由测试锁定，见 [Python API](https://github.com/rootSunc/CNEquity/blob/v0.19.0/docs/zh/reference/python-api.md#证券代码延续)。

## [0.18.0] — 2026-10-19 · 精简修复命令与大原文外部存储

- **升级步骤：** `pip install -U cnequity` 后重启 `cne serve` 和已在运行的 `cne mcp`。数据集契约没有变化，不需要迁移数据或改配置。调度或脚本里依赖 `cne backfill` 退出 0 的，按下方「退出码变化」改为读取 `usable_result` / `coverage_status`；调用了已移除的 `cne storage` 试验与归档子命令的，需要删去这些调用；仍需运行已弃用迁移命令的旧湖，请在升级到 0.20.0 之前完成。
- **弃用：** 11 个一次性迁移命令 `cne repair missing-values`、`financial-announcements`、`fund-factors`、`daily-bar-coverage`、`fund-listing-dates`、`valuation-basis`、`orphan-symbols`、`stale-suspensions`、`status-outages`、`status-listing-window`、`misdated-valuation` 已弃用，将在 0.20.0 移除。它们只修 0.17 及更早版本写入的数据，当前版本采集时已不再产生这些问题，新建的湖不需要运行。旧湖如需迁移（包括 0.17.0 升级步骤里的 `status-outages` 和 `misdated-valuation`），请在升级到 0.20.0 之前用 0.18 或 0.19 运行。`cne repair --help` 中这些命令标有「已弃用」，运行时在 stderr 打印警告，stdout 的 JSON 报告不变。
- **弃用：** `cne derive bse_code_migration`、`cne derive valuation_orphans`，以及 `cne backfill` 的 `--eastmoney-bj-repair`、`--tdx-volume-repair`、`--bj-amount-repair` 同样将在 0.20.0 移除，规则同上；`--bj-amount-repair` 请改用 `--tdx-amount-repair`，孤立估值行在 `valuation_metrics` 回填时会自动清理。`--ths-repair` 和 `--bse-tip-repair` 对新建的湖仍然有用，继续保留，帮助中去掉了「历史迁移用」的说法。
- **移除：** `cne storage` 的试验与归档子命令（`experiment-create`、`archive`、`experiment-seal`、`artifact-verify`、`resolve`、`experiment-plan`、`experiment-apply`），以及 serve 存储页的「试验目录」清理。版本保留、标记与网页确认删除不受影响；旧注册表里登记的试验照常读取，其目录不会被删除，不再需要时可自行处理。
- 新增 `cne storage raw-external`：把财报 PDF 等大原文登记到独立磁盘或 iCloud Drive 等外置目录，本地保留来源、观察时间和哈希记录；只登记，不移动或删除已有文件。
- `cne init` 与日更、事件任务不再同时运行；Ctrl-C 中断写湖命令时说明已完成的部分会保留，以及如何续跑。`cne serve` 把进程已退出、仍记为运行中的 run 显示为中断。
- `cne query` 和 MCP 改为在内存中建立 DuckDB 视图，不再依赖磁盘上的视图库；配置文件 TOML 写错时报错指明行号和列号。
- `cne init --profile sample` 默认写入 `data/cnequity-sample/` 与 `configs/cnequity.sample.toml`，不再与 demo 共用目录和配置。
- 事件任务的启动时间加入随机偏移，北京时间 01–07 点改为每小时一次；新闻连续 3 次被拒后暂停到本地午夜。
- 修复新用户和小数据湖上的一批问题：`--profile demo --research` 因新浪未启用而崩溃；空数据集预览修复时报错或登记版本；缺少输入数据集时打印堆栈而不是一行说明；`--only`、`--symbols` 等选项重复给出时只保留最后一个；`backfill --symbols` 在未分标的数据集上崩溃；demo 湖误报事件数据集过期，或对 demo 湖执行 `run daily --stale-only` 时抓取全市场快照。
- **退出码变化（升级须知）：** `cne backfill`（含 `--outstanding`）一行都没补上时改为退出 1：状态不是 `success`、`usable_result` 为 false 且写入 0 行，包括数据源全部不可用，以及数据源无法提供该范围（如对只有快照的数据集做历史回填、北交所 `trading_status`）。以前这类回填退出 0，结尾还打印「✓ 日线没有变化，无需重算」；现在改为说明没有取到可用数据。JSON 结果不变。依赖回填退出 0 的脚本请改为读取 `usable_result` / `coverage_status`；日更和其他取数命令的退出码不变。`cne sources substitutes` 在所有来源都被跳过时说明没有可比较的探测结果，不再显示「所有端点可用」。
- `cne verify` 和 `cne status` 按最近一次完整查询来源的时间判断事件数据是否新鲜，补抓没有新数据时不再一直报过期；`cne run retry` 遇到已成功的 run 时说明无需重试，不再重跑整个任务；指标正确统计步骤发出的东财请求数。

## [0.17.1] — 2026-10-18 · 控制台与文档站体验修复

- **升级步骤：** `pip install -U cnequity` 后重启 `cne serve`。数据集契约没有变化，不需要迁移数据或改配置。
- `cne serve` 启动任务少点几步，概览页更紧凑；修正面板中英文文案。
- 文档站切换语言时停留在当前页面；中文站内搜索按词切分，搜索中文词能命中；首页、导航与 CLI、schema 参考重新整理，更易浏览。

## [0.17.0] — 2026-10-17 · 首次建湖更快更稳

- **升级步骤：** `pip install -U cnequity` 后重启 `cne serve` 和已在运行的 `cne mcp`。除 `institutional_holdings` 的单位声明外，数据集契约没有变化，不需要迁移数据或改配置。经历过东财中断的湖，升级后对受影响窗口运行一次 `cne repair status-outages --start <起> --end <止>`（先预览，再加 `--apply`）；补跑过估值的湖运行 `cne repair misdated-valuation`。两条命令都发布新版本，旧版本保留。
- **数据契约变化：** `institutional_holdings` schema 升至 2，`holding_ratio` 的单位声明由比例改为百分数（`8.5` 即 8.5%），与已存值及字段文档一致；已存值不缩放，需要比例的读者自行除以 100，见[迁移与回滚说明](contracts/migrations/0.17.0/institutional_holdings.md)。
- 第一次建湖不再被非关键阶段挡住：公司行为、指数日线或交易状态阶段失败时，`cne init` 照常抓日线、入湖并派生复权因子，退出码为 0，结束时列出没完成的步骤；重跑同一条 `cne init` 只补这些。证券目录、交易日历或日线失败仍停在原处并保留已下载的部分。
- 全市场 `cne init` 先抓日线、再扫公司行为：公司行为逐只拉取全部除权除息记录，与窗口长短无关，以前让日线多等很久。原样保留旧默认阶段顺序的配置自动换成新顺序，自定义顺序和已开始的 init 不受影响。
- `cne init`（quick / full）开跑前做最多 8 秒的网络预检：通达信连不上时几秒内停下并给出中文原因，交易所和东财只报告不阻断；`--no-preflight` 或 `CNE_SKIP_PREFLIGHT=1` 跳过。通达信选主机改为第一个可用主机即返回，不再等最慢的候选超时。
- 证券目录步骤（`instruments`）逐段打印进度：开始取通达信列表、北交所、基金与股票上市日期、退市名录和写入时各打一行，并带已用时间，全市场初始化里不再静默数分钟。
- 日线入湖之后的复权因子、行业指数、质量审计或停牌派生出错，不再把已发布的湖判为不可用，也不再跳过后面的阶段；摘要列出没完成的步骤，重跑 `cne init` 只补它们。
- 修复交易日历在节假日表最后一年（2027 年）内必然失败的问题：日历步骤要向后多写一年，超出内置表就报错，从 2027-01-01 起每次 `cne init` 第一阶段和日更日历都会失败；现在写到表的最后一天为止，剩余天数不足时由审计提示。
- 证券目录取通达信列表时，连接和每个市场的请求失败各重试一次，一次网络抖动不再让 `cne init` 在第一步就停下；Baostock 证券基础信息在同一步内只查询一次（以前补上市日期和补退市名录各查一次）。
- macOS 和 Windows 上 `cne init` 运行期间阻止系统空闲睡眠（合盖或手动睡眠仍生效，进程结束即解除）；设 `CNE_ALLOW_SLEEP=1` 关闭。
- 修复同一窗口里第二次向 Baostock 核对停牌时覆盖第一次暂存的停牌证据：日线已据第一次结果判为「停牌、无需补」，证据却被替换掉，这些证券既没有停牌记录也不进欠账，`cne check` 因此对整月停牌的证券判覆盖不全。现在每次核对单独暂存。
- 调度脚本在仓库没有 `.venv` 时改用 PATH 上的 `python3`（可用 `CNE_PYTHON` 指定），不再因找不到解释器而拿不到调度锁。
- Windows 上 serve 存储页删除 staging 的计划与记录统一用 `/` 分隔路径，同一计划在各平台一致。
- `cne init` 不再在终端打印 Baostock 的 `login success!` / `logout success!`；`--json` 的 stdout 只剩结果。
- 修复周末或节假日运行 `cne init` 建出的湖缺北交所证券和交易状态：此前以当天日期为准，北交所板块和交易所状态页对非交易日不返回数据，`cne check` 报「新鲜度证明不了」。不带 `--trade-date` 时现在以最近一个已收盘交易日为准，与 demo 一致。
- 全市场 `cne init` 在抓日线和扫公司行为期间于后台把复权因子预取到本地缓存，收尾派生改读缓存，没取完的部分由派生接着请求。此前收尾时才逐只请求新浪，受限速约束耗时很长；现在收尾派生大幅缩短。预取不写入数据湖，失败的证券由派生时再请求，也不计入初始化的完成条件。
- 没开基金采集时，全量公司行为扫描不再请求 ETF/LOF，全市场少约四分之一请求。以后开启基金采集，日更的公司行为步骤会自动补扫从没扫过历史的基金，每次最多 500 只，扫完前告警（`fund_history_unswept`）列出还缺历史的基金；新上市基金同样补扫一次。
- 公司行为全市场扫描改为多条 TDX 连接并行（按 `[source_concurrency].tdx_protocol`，最多 4 条），请求仍受原有 TDX 限速和并发上限约束，全市场扫描明显加快。失败分块照常留待重跑，Ctrl-C 后各连接在下一只证券前停下。
- 复权因子日常派生提速并停止整表重写：以前每天把全部日期分区重写一遍（只为更新 `fetched_at`），每个修订都另存整表一份；现在只写真正变化的分区，平常一天只新增一个分区。股票事件修正按证券一次性分组、只取用到的价格，日线日期少读一遍。派生耗时约减半，输出与原来逐行一致。
- 证券目录每天不再重新向 Baostock 查询全部上市日期：湖里已有的日期（包括人工修复的）直接沿用，只为还没有日期的证券查询，各来源都给不出日期的证券 7 天内不重复查询。日常证券目录因此明显加快。
- 修复日线每天都按深度对账跑的问题：`daily_bars` 走自己的取数路径，从未记录每周深度复核已完成，自 2026-10-08 起每次日更都逐只重抓最近一周，而不是用交易所整版行情和 TDX 批量报价只取新交易日。现在深度复核跑完即记录，平时恢复只取新交易日，每周一次深度复核；未结清的证券仍由欠账账本单独补抓。配置说明里 `deep_reconciliation_dow` 的取值也更正为 1=周一 … 7=周日，`0` 表示每次都深度对账。
- 日线的无数据证据（负缓存）不再每次逐行哈希全部交易状态历史来判断是否失效：以前每次日线运行要做三次；现在以交易状态的修订号和已提交文件的路径、大小、修改时间判断，结果只会更保守。只取新交易日的日线因此明显加快。旧的负缓存会在升级后失效一次。
- 期权 IV 与 Greeks 派生（`option_greeks`）只重算真正受影响的交易日：以前合约表或利率表任一重发都会让全部交易日失效，每次全量重算耗时很长，并在整个计算期间持有湖锁，其他任务的入湖发布只能排队等待。现在每个交易日只记录它用到的合约条款和适用利率，计算期间不持锁，只在写入时加锁；平常一天只算新交易日。升级后第一次运行会全量重算一次。
- 期货期权交易所文件的磁盘缓存（`meta/derivatives/http_cache`）自动清除超过最长有效期（30 天）的条目：这些条目不会再被复用，以前从不删除，一次回补就会留下大量缓存文件。每个进程第一次请求时扫描一次。
- 原始归档里的 PDF（如 `cne repair financial-originals` 归档的巨潮定期报告）改为不压缩保存：gzip 只能缩小约 1%，却要花大量 CPU。已经压缩保存的 PDF 保持原样，读取不受影响。
- `cne init` 结束时改为打印简短摘要：湖是否可用、还差哪些步骤、日志位置和下一步命令（`cne check`、`cne serve`、Python 读取、MCP 接入）。完整结果不再刷屏（全市场可达数万行），改存到 `{data.root}/logs/cne-init-<run_id>.json`；脚本需要时加 `--json`，serve 操作页已自动使用。
- `cne check` 只列有数据或已陈旧的数据集，还没有数据的折成一行，新湖不再显示几十行 `empty`；`cne status --datasets --hide-empty` 提供同样的视图。
- 终端里的进度日志改为简短格式：只留时分秒，警告和错误前加标记，不再带日志器名；中文环境下步骤开始与结束、心跳、批次进度、初始化阶段和重试提示显示中文。只在交互终端生效，重定向到文件或被调度器捕获的输出、以及日志目录里的日志文件仍是完整英文格式。
- CLI 改为中英双语：帮助、提示、报错和 `cne init` 结束摘要按语言显示，依次取环境变量 `CNE_LANG`（`en` 或 `zh_CN`）、系统语言，都没有时用英文。中文系统上看到的中文与以前一致；系统语言是英文、但想继续看中文的，设 `CNE_LANG=zh_CN`。JSON 输出（含 `--plan` 和 `--json` 里的说明文字）、`HEALTHY`/`STALE` 等标记词、退出码和日志文件不随语言变化，说明文字统一为英文。
- `cne serve` 控制台没有选过语言时跟随浏览器语言（简体中文显示中文，其余显示英文）；服务端的报错、提示和后台任务输出按页面所选语言返回，英文页面不再夹带中文提示。
- 定时任务沿用安装时的语言：`cne init --schedule` 和控制台设置的定时任务会记下当时的语言，由 launchd、cron 或任务计划程序拉起时照用，不再因为这些环境没有 `LANG` 而变成英文。仓库里的 `scripts/scheduler` 安装脚本会把安装时 shell 里的 `CNE_LANG` 写进 launchd 任务；已安装的定时任务重新保存一次设置即可。
- 诊断、质量、研究包、配置对照和存储运维的提示也改为中英双语：`cne doctor`、`cne sources probe`/`substitutes`、`/source-health` 页面、`cne check --pack`、`cne config diff` 和存储清理的报错在中文环境下与以前一致，英文环境不再夹带中文。写进湖里的探测报告、`cne doctor --json`、`cne sources limits` 的说明、衍生品质量发现和 MCP 返回的数据集分层名改为英文，`cne config upgrade` 写进配置文件的注释也改为英文。
- 修复 Windows 中文环境下 `cne mcp`（stdio）的中文乱码：管道固定按 UTF-8 读写，不再跟随 GBK 控制台编码；中文名称查询恢复命中，非 UTF-8 的请求行返回解析错误而不中断会话。
- `cne serve` 操作页显示当前使用的数据目录。配置文件里的 `data.root` 被改成别的目录时，每页顶部对照显示两个目录并给出可复制的重启命令；文件读不出来时指出出错的行和列。在那之前控制台继续使用启动时的数据湖，但不能启动任务、修改取数设置或定时任务，避免任务按新配置写入页面看不到的湖。
- 新增 `cne repair index-snapshots`：回放或显式采集沪深 300、科创 50、深证成指、创业板指的官方带日期成分与权重文件；`--apply` 按文件实际日期替换完整快照，百分数权重转为比例。成分与权重不跨日期互补，不把当前名单倒推到历史。
- 新增 `cne repair index-history`：回放已核验的深证成指（默认）或科创50（`--index-symbol 000688.SH`）官方调样公告目录，`--refresh-sources` 只补采未归档附件。`--apply` 在每个实际生效日写完整名单，未知历史权重为空，同日已验证的官方权重保留；附件缺失、内容摘要变化或与既有官方名单冲突时停止更新。
- 新增 `cne repair stock-listing-dates`：以有成交但上市日期未知的股票首日或可重复的 `--event-date` 定位巨潮 IPO 日历，只接受代码、日期匹配且不与更早成交矛盾的上市事件；默认回放归档，`--max-sessions` 分批。`--apply` 保留已有日期，并在同一修订中清除早于官方上市日期的残留退市日期。
- 新增 `cne repair financial-originals`：按股票、年份和报告期（`--quarter`，默认年报）回放巨潮原始定期报告，`--refresh-sources` 归档完整查询与原始 PDF，`--max-reports` / `--after` 分批接续。`--apply` 只追加能明确识别科目和人民币单位的合并报表当期数与累计数；`--reparse` 重放旧报告并保留未变行的首次观测时间，未识别的布局或科目保留缺口，不回填采集时间。
- 新增 `cne repair fund-volume`：用上交所行情服务的完整历史 K 线修复沪深场内基金零成交量、正成交额的行；默认离线回放，`--apply` 只替换上市窗口内价格及舍入金额一致的行并保留旧版本。湖中金额冲突时须有归档的东财未复权日线同时证实价格和金额才替换整行；不用成交额倒算成交量，之后重抓的零量行不会覆盖已恢复的成交量。
- 新增 `cne repair fund-no-print`：回放或显式采集沪深交易所历史基金报表；深交所以明确零成交额、上交所以明确不存在的竞价开高低提供日线覆盖证明（不否认汇总口径成交），结清对应日线欠账。证据可回放，失效时重新打开欠账；不把无成交当作停牌，不生成行情数值。
- 新增 `cne repair adj-factors`：离线预览、显式联网采证、分批历史进度、计划复查及版本化发布；统一基金份额折算、股票事件修正和原始来源覆盖恢复，证据不足时保留原值。独立证据随修订保留，重复应用不累乘。
- 复权读收据、MCP 和行浏览提供所读版本的因子来源及非阻断历史诊断，诊断出错时读取照常返回；普通 `load()` 不做诊断，不增加开销；`strict_adj` / `adj_is_exact` 仅表示覆盖，不承诺历史准确性。
- 混合 Parquet 历史按连续相同 schema 合并扫描，保持文件次序并避免大量优化器分支。
- serve 存储运维页支持勾选删除已成功 compact、无未完成批次的终态 staging。网页确认时复查运行锁、引用保留和逐文件指纹；中断可凭收据重新审核并恢复。未完成、未合并和 orphan 暂存继续保留，CLI 与定时清理仍只预览。
- 通达信和东财日线不再把有成交额、手数取整为零的尾单写成零成交量；该键继续向其他来源补查，不能据此判定停牌。
- 日线采集规划和批次缺口检查与覆盖报告统一停牌证据要求：推断、沿用和回溯套用的状态不能让缺失行情免于补查；相互矛盾的一手记录也不能证明停牌。
- 历史因子派生排除退市日后的零成交占位日期，保留退市前历史；实际成交与退市日期冲突时保留数据供核查。
- 旧 staging 合并时拦截退市日之后的正常交易状态；成交记录否定目录退市日期时保留该证券供核查。
- 已上市基金采集启用时，证券目录从交易所完整 ETF/LOF 名录补未知上市日期，并归档来源响应；新增 `cne repair fund-listing-dates` 用于旧湖。确认上市日期后，覆盖对账结清上市前的日线请求，未知或被成交历史否定的日期不能销账。
- 日线补缺和停牌核验只向 Baostock 请求其覆盖的沪深股票；基金、指数及北交所代码不再贡献该来源的空响应证据，旧负缓存自动失效。
- `cne backfill daily_bars --outstanding` 每个月度修复后也同步受影响的复权因子和停牌派生，派生失败即使日线已销账也会显示未完整完成。
- 新浪日线窗口统一用上海日期，serve token 使用常量时间比较。
- 调度脚本和操作页统一使用含主机、进程启动身份及释放 token 的锁标记。自动回收已退出或 PID 已被复用的本机所有者，只有 PID 的旧格式标记在进程退出后同样回收，无标记的锁目录超过 60 秒后回收；远程主机的锁须由维护者核验后移除。Mac 以硬件 UUID 标识主机，换网络改主机名不会让锁卡住。
- 生命周期引用扫描补充排除湖自动写入的修复与派生收据、因子仲裁缓存和统计缓存，日常更新不再使清理登记失效；人工审查引用仍须重新登记。
- 重审保留采集步骤的告警，重新计算的湖检查结果单独更新；`cne audit --run-id` 可重复指定，定时健康检查合并本轮各组及补抓运行的证据。旧格式报告的未分类证据在首次重审时保留。
- 初始化恢复先重开运行，再完成剩余阶段，重试汇总不会提前关闭父运行。
- 东财 K 线和新闻接口的 `data: null`、缺失列表不再认证为空数据或分页完成；只有结构有效的空列表可作为空响应。日线旧负缓存随响应契约升级自动失效，后续采集重新核验。
- 新增 `cne repair missing-values valuation_metrics|index_constituents`：把估值源以零表示缺失的 PE、PB、PS 和总/流通市值，以及东财、国证快照缺失的指数权重改为空值，负估值比率保留。预览同时列出各指数、来源的快照起止与数量；`--apply` 经修复门禁发布并保留旧版本，不制造缺失的历史成分或权重。
- 新增 `cne repair financial-announcements`：财报 `NOTICE_DATE` 可能是再公告日，原始披露日改从 LICO 解析；`--apply` 只为有原始公告日证据的已有科目追加 `eastmoney_backfill` 重建版本，保留实际公告版本和旧湖版本。重建值在 `best_effort` 读取时返回 `pit_is_exact=false`，`strict` 排除；缺少的历史科目仍需 `cne backfill financial_statement_items` 补采。
- 新增 `[universe].ingest_listed_funds`：按证券目录采集已上市 ETF/LOF，研究资格只用于筛选；上市区间仍受检查，未知上市日期单独报告。基金目录失败、缺失或过期（含旧的研究资格采集开关）时，当天只暂停基金日线并记为 warning（`fund_bar_scope_unavailable`），股票日线照常采集；重试已计划的基金批次不会因此被撤销。
- ETF/LOF 日常因子派生补入已记录的拆分和转增；历史漏跳可用 `cne repair fund-factors` 预览、`--apply` 发布修正版本，来源为 `derived_fund_actions`。从原始来源序列重建，保留其他台阶和现金分红口径，旧版本保留。
- 日线发布后按已提交的正成交量日线或独立停牌证据结清已补齐的北交所整日欠账。旧湖可用 `cne repair daily-bar-coverage --apply` 刷新覆盖水位；未知上市日期仍是逐证券覆盖报告中的未核实项。
- Python `load()` 省略 `pit_mode` 或传 `None` 时，默认使用 `best_effort`，在 `as_of` 之后采集的历史回填不再被采集时间过滤为空，返回的重建行标为 `pit_is_exact=false`；读取收据记录实际模式。公告及已知可用/发布时间仍受截止日约束。依赖旧默认采集时间过滤的研究调用，升级后应显式传 `pit_mode="strict"`。
- 修复东财不可用时 `trading_status` 把正常交易的证券记成停牌。兜底现在只沿用每只证券前 5 个交易日内最近的一手记录（按交易日计，长假不再让缓存过期），不再沿用兜底自己写的缓存行；没有一手记录的证券不写行，而不是记成停牌，严格模式的股票池会因此拒绝这一天。用到兜底的运行记为 `warning`，有证券没有记录时覆盖记为 `partial`，告警逐日列出交易所板块、沿用和缺失的数量。
- 东财中断时沿用的状态行（`eastmoney_cached`）一律按转述排序。此前兜底在收盘后写入的沿用行会被当成当日一手记录，压过日线缺口推断的停牌，并被日线覆盖检查当作可信停牌。
- `trading_status` 不再写证券上市日之前的行。东财会把尚未上市的代码报成正常交易，追赶多个交易日时这些行此前会写入；`instruments` 上的退市日早于上市日时也不再当作退市。`cne repair status-outages` 不再把状态沿用到上市日之前。
- 新增 `cne repair status-listing-window`：删除上市日之前的状态行，以及当前 `instruments` 已不记退市的 `derived_delisted` 行。旧版合并曾把尚无日线的新证券推断为退市，它们上市后的头几个交易日因此被记成已退市。日线在上市日之前就有成交时，上市日视为有误，行保留。升级后运行一次（先预览，再加 `--apply`）。
- 新增 `cne repair status-traded --start --end`：离线预览用正成交量日线补缺失股票/ETF 状态键，`--apply` 发布 `derived_traded` 行并保留旧版本；不覆盖已有状态，ST 保持未知。显式的 `risk_warning=null` 在状态规范化及合并后保持未知，不再转成 false。全湖检查增加按类别和月份的成交状态覆盖报告，包含首次状态记录之前的历史，单列 ST 未知及上市日期等排除原因。
- staging 清理预览列出完整运行清单、大小和保留原因；清理执行器在删除期间持有运行锁，正在重试的运行即使指定 force 也保留。未完成批次不按年龄自动淘汰。
- 合并旧 staging 的状态批次时重新检查上市窗口及退市依据，防止已修复的错误行在重试后重新入湖；被实际成交否定的上市日期仍保留供核查。
- 修复以湖的 `meta` 目录为引用根导入生命周期清单后，staging、来源快照和日志的清理（包括每晚的 `cne run clean` 预览）从下一次运行起一律报「References changed」。以该目录为根时，湖每次运行都会改写的内容（来源缓存、`state`、`checkpoints`、`quality`、`source_snapshots`、衍生品抓取记录等）不再计入引用。这样导入过的湖升级后要重新生成引用清单并运行一次 `cne storage import`；其他引用根不受影响。集成程序调用 `reference_files()` / `reference_fingerprint()` 时传 `meta_root=`。
- MCP `query_fundamentals` 与 serve 行浏览带 `as_of` 时默认 `pit_mode="best_effort"`，回填的历史行以 `pit_is_exact=false` 返回，不再因 `fetched_at` 晚于 `as_of` 被整段滤空；MCP 新增 `pit_mode` 参数，strict 结果为空时提示被排除的回填行数。`/api/read` 仍默认 strict。
- 修订发布的持久性：生成目录里的每个副本及其目录项在 `current.json` 切换前落盘，状态文件写入先 fsync 再替换，原子替换后同步所在目录；崩溃后不会留下指向未落盘文件的指针。
- `cne check` 把全湖审计快照（或 `--full` 刚跑的全湖审计）里的 error 计入退出码并列出，不再只看最近一次 run 的审计；只记录了计数的旧快照按计数计。
- staging 清理把 `degraded` 视为终态：批次都已成功且 compact 成功的 degraded run 可以清理，仍有 degraded 或失败批次的 run 继续保留。
- 最近 10 个交易日内的因子漏跳通过统一修复入口采集独立证据，能够判定的事件自动修正；无法判定及来源不可用均保留非阻断提示。历史因子矛盾不再阻断审计、发布或修复。无效数值、损坏文件和主键错误仍执行结构门禁。
- 东财公司行为缺除权日时不再用股权登记日顶替，该方案不生成事件。登记日比除权日早一个交易日，顶替会把复权台阶提前一天。
- 估值的 push2 兜底只用于最近一个已收盘的交易日。此前补跑多个历史交易日时，同一份实时快照会被盖上每一天的日期；现在其他日期报来源不可用，留待 datacenter 或 Baostock 补齐。
- 湖审计新增 `trading_status_contradicts_bars` 与 `trading_status_missing_traded`：用最近 5 个状态日对照 `daily_bars`，报出记为停牌却有成交、以及有成交却没有状态记录的证券。单日超过 5 只为 warning，超过 50 只为 error。证券首次出现在状态数据之前的交易日不计入。
- 不跑 `audit` 的运行（例如定时的 `cne run daily --group ...`）也把步骤告警写入 `meta/quality/findings/<run_id>.json`，此前这些告警只在跑了审计的运行里落盘。同一条告警只记一次。
- 新增 `cne repair status-outages`：按现行规则重建窗口内东财中断期间写入的状态行。只在主源当天答复的证券不到前几个交易日一半的交易所沿用记录；沿用的行保留原始抓取时间，Baostock 历史与日线缺口推断的停牌仍然优先。
- 新增 `cne repair misdated-valuation`：找出抓取时刻对应的交易日与行上日期不一致的 push2 估值行，`--apply` 时换成东财 datacenter 按日期发布的估值；datacenter 没有的键不再保留错误的行。

## [0.16.0] — 2026-10-08 · MCP 远程 HTTP 接入与 uvx 启动

- **升级步骤：** `pip install -U cnequity` 后重启 `cne serve` 和已在运行的 `cne mcp`。数据集契约没有变化，不需要迁移已有数据，也不需要改配置。
- `cne mcp --http` 用 Streamable HTTP 在 `127.0.0.1:8788/mcp` 上提供同样的六个只读工具，供只接远程网址的客户端（如 ChatGPT）配合 cloudflared、ngrok 等隧道使用。`--token` 设置后每个请求都必须带令牌（`Authorization: Bearer`、`/mcp/<令牌>` 路径或 `?token=`）；不设令牌时只接受本机直连，经隧道或代理的请求和其他站点的网页请求都返回 403。非回环地址必须配 `--token`。stdio 用法不变。
- MCP 工具声明 `readOnlyHint`，ChatGPT 等客户端据此把它们当作只读操作。
- 新增与 `cne` 等价的 `cnequity` 命令，`uvx cnequity mcp --config <配置>` 无需先安装即可启动 MCP 服务。仓库根目录新增 `server.json`，用于登记到官方 MCP Registry。
- 修复 MCP 的 `run_sql` 在已发布不可变版本的数据集上一律报 `Permission Error`。查询沙箱此前只放行 `curated/` 和 `derived/`，而这类数据集的视图读的是 `meta/revisions/data/`；现在放行该目录，`meta/` 下的其他文件仍不可读。
- `cne init --profile demo` / `sample` 结束时打印可直接复制的 MCP 接入命令（带配置的绝对路径），并当场生成度量表。此前用 `cne serve` 打开 demo 湖，概览显示 0 行，并把 demo 本来就不采的数据集标成「必需数据集为空」；现在面板与 `cne status` 一致，只评估 demo 湖实际持有的数据集。
- 湖第一次成功建好时，在终端提示一次欢迎 Star；日志、管道和定时任务不会显示。
- 控制台切到 English 后整页都是英文：操作页的卡片标题、说明、表单项和确认语句，取数设置、定时任务、数据备份、存储运维和首次配置页面，此前都有只显示中文的文字。服务端返回的报错和诊断说明仍是中文。
- 文档分成中英文两套独立站点：中文仍在 https://rootsunc.github.io/CNEquity/ ，英文在 `/en/`，页眉可切换语言。源文件分别在 `docs/zh/` 和 `docs/en/`，中文页原有网址不变。两套页面一一对应，英文版的 CLI 参数表、命令副作用清单、字段表和衍生品能力表与中文版一样由代码生成，CLI 帮助的英文对照放在 `scripts/dev/i18n/`。「股票池画像」补上了中文版。中文页面改动后，若英文页没有同步更新，`tests/unit/test_docs_i18n.py` 会报出落后的页面；更新英文后用 `scripts/dev/doc_translations.py --mark` 登记。
- MCP 指南新增 Claude Code、Claude Desktop、ChatGPT、Codex、Gemini CLI、Cursor、VS Code、Windsurf 等客户端的接入写法。

## [0.15.0] — 2026-10-07 · 15/30/60 分钟线与 Windows 稳定性

- **升级步骤：** `pip install -U cnequity` 后重启 `cne serve`。数据集契约只新增三个可选的派生数据集 `minute_bars_15m` / `minute_bars_30m` / `minute_bars_60m`，默认不计算，不需要迁移已有数据，也不需要改配置；需要时运行 `cne derive minute_bars_15m` 等入湖。
- 新增派生数据集 `minute_bars_15m`、`minute_bars_30m`、`minute_bars_60m`。默认不计算，日更和 `cne init` 都不生成；运行 `cne derive minute_bars_15m`（30m、60m 同理）后入湖，之后可用 `load`、`cne query` 的 SQL、HTTP 接口和 MCP 的 `query_bars` 读取，`load(..., adjust="hfq")` 照常复权。某只股票某天有 1m 用 1m，否则用 5m，`resampled_from` 列标明来源；缺组成 K 线的股票当天跳过并在结果里计数。不给窗口时只算还没算过、或 1m / 5m 内容与计算规则有变化的交易日；停牌（整天无成交）和盘中停复牌（只交易部分时段）单独计数，有成交而 K 线中间断档或输入无效时只跳过对应的股票当天并把运行记为降级，重算后已无数据的交易日会清空。`cne status --datasets` 和面板数据集页会提示「输入有 N 个交易日尚未重算」。面板操作页的「重算派生」可以选这三个数据集，选中后表单说明计算规则；数据集页顶部的「重算派生」直接打开预选好的表单。完整规则见文档「15 / 30 / 60 分钟线」。
- `resample_trade_bars` 可以从 5m 重采样出 15m / 30m / 60m，历史深度和 `minute_bars_5m` 相同（约 2 年），不再受 1m 只保留约 95 个交易日的限制。5m 里未成交分钟沿用的报价已经混入开高低价，少数区间的 OHLC 会与从 1m 重采样不同；1m 覆盖到的日期仍优先用 1m。新增 `resample_minute_history`：按股票和交易日有 1m 用 1m、否则用 5m，拼出一条 15m / 30m / 60m 序列，`resampled_from` 列标明每根的来源。文档中按自然时间分组的 15m 示例改用这个函数，原示例的 60m 不按 09:30 对齐。
- Windows 上 `cne serve` 在端口已被占用时拒绝启动。此前该平台的地址复用会让第二个监听看起来成功。
- 修复 Windows 上杀毒、索引、同步软件或另一个读取方短暂打开文件时，`cne derive` 等长任务因 `PermissionError: [WinError 5]` 中断。限流账本、数据集进度、面板任务记录和数据分区发布都会短暂重试；释放并发名额失败只记警告，不再中断取数。
- Windows 上文件被长时间占用（例如 Jupyter、DuckDB 正在读取数据）时，报错改为中文说明被占用的路径和处理办法。替换目录或回滚增量包失败时保留原数据备份，并在报错中给出备份位置。

## [0.14.1] — 2026-10-05 · 控制台任务取消修复

- **升级步骤：** 安装这个版本。0.14.0 的标签已推送，但发布检查没有通过，PyPI 上没有 0.14.0。数据集契约没有变化，不需要迁移已有数据。
- 修复面板取消任务后，已经退出、但父进程还没回收的进程仍被当成正在运行，取消看起来没有生效。

## [0.14.0] — 2026-10-05

- **升级步骤：** `pip install -U cnequity` 后重启 `cne serve`。数据集契约没有不兼容变化，不需要迁移已有数据，也不需要为这个版本改配置。用仓库里的 launchd / cron 脚本调度的用户，在新代码上重跑 `scripts/scheduler/install_scheduler.sh`，让日更和面板共用 `{data.root}/locks`。从面板安装的定时任务不用这一步。
- 跑批页的「需要处理」只计入仍要处理的 run。同一任务后来已经成功、正在重跑，或更早的失败已经被新的一次替换时，不再计数；跳过的非交易日不会把前面的失败销掉。初始化缺的步骤后来已经做成时，这次初始化也不再计入。「重试失败的日更组」只在仍有失败的日更组时出现。已经重试成功或已过时的 batch 不再算进失败原因。
- 跑批页可以手跑会留下一条 run 的命令（今天的日更、一个调度组、补落后、事件流、回填、重算派生），打开的是操作页同一张预览表单。列表按全部、运行中、需要处理和成功筛选；重试、发布 staging 和继续初始化留在对应的 run 上。
- 概览的行动项改成紧凑列表，放在覆盖热力上方，不再在热力图旁边留一列空白。操作页只在有任务时列出最近任务，不再为空列表预留侧栏。今天不是交易日时，日更不提供“现在跑今天”；若还有未跑的定时会话，按钮改为跑该交易日。
- 面板里的数据集显示中文名称，并在名称下保留 `daily_bars` 这类标识。侧栏可以在中文和 English 之间切换，当前页会按所选语言重绘；命令、接口和配置仍使用数据集标识。取数说明和报错文本仍由服务端给出。
- 跑批页按每页 100 条翻完清单里的全部 run，不再只显示最近 40 条。每一页仍列出该页失败 batch 的具体原因。
- 存储运维页默认只列出可以删除的历史，并按数据集汇总。点删除后才出现确认单：核对清单、确认不可撤销、确认外部任务已停止，然后才执行。正在使用和受保护的版本单独列出。一次超过 200 项仍分批核验再删除。
- 跑批页列出每个失败 batch 的具体原因。run 记录里的 “one or more core steps failed” 不再挡住巨潮超时、来源冷却这类错误；降级 run 没有总括错误时也显示 batch 上的原因。
- 操作页新增取数设置：可暂停 push2，开关通达信、东财、新浪日线、Baostock、北交所官网、同花顺页面和巨潮，以及分钟线、分笔、期货和日更覆盖范围。先预览差异，确认后写回当前配置并备份；不改间隔、预算和凭据，也不启动取数。日更仍是单个交易日，补一段日线走回填 `daily_bars` 的起点和终点。`CNE_PUSH2_PAUSED` 仍优先于配置。
- 存储运维页把数据湖正在读取的当前版本和历史版本分开显示。当前版本不进入清理统计，也不再被标成历史版本。当前使用、历史版本和试验目录可以折叠。勾选确认不再使用的历史版本后可以一次删除，包括观察期内和最近 5 代；当前版本、仍被引用、人工保留和缺少收据的项目不能选。删除完成后列出删除的版本、账面大小，以及磁盘可用空间的变化。
- `cne serve` 在回环地址上同时监听 `127.0.0.1` 和 `localhost`，启动信息只打印 localhost。只监听 IPv4 时，macOS 会先把 `localhost` 解析到 `::1`，浏览器直接显示无法连接。打开页面后先显示「正在打开面板」，不再停在空白页。日线覆盖只核对首尾有成交的交易日，第一次打开不再扫描全部历史日线。
- 研究包把「能回答什么」和「每天更新哪一组」分开。`cne init` 仍下载固定的全市场近 3 年主干；`--pack market|fundamentals|universe` 只记下选择，并供 `cne check --pack` 给出窗口、缺口和下一步。`cne run daily --pack` 与定时日更只跑对应调度组，不含事件流；不写 `--pack` 时日更仍是全部调度组加事件流。快照漏掉当天无法按日期补回。初始化过程中，已封存的日线批次可按代码查询未复权行情，复权因子仍在收尾发布。`--schedule` 在初始化成功后为所选研究包安装当前用户的定时日更和收尾补抓。
- Web 运维新增数据备份列表、创建、完整校验与恢复到新目录，复用可移植快照并要求明确选择数据集。恢复再次核对清单和摘要，拒绝活动湖、备份目录及非空目标；原服务继续使用原湖。定时设置支持每日自然日备份和指定事件组的独立 1–1440 分钟频率，含周末；系统每分钟检查，占用时等待，备份不自动删除旧副本。
- 操作页新增系统定时任务管理：预览后启用、暂停或修改北京时间的日更与收尾补抓，使用当前用户的 macOS launchd、Linux cron 或 Windows 任务计划程序，无需仓库脚本。定时执行沿用任务列表、日志、交易日窗口和共享锁；页面显示系统注册状态、最近检查和长时间未触发的提醒。暂停阻止后续自动取数，正在执行的任务仍可单独取消。
- `cne serve` 的操作页可以发起初始化、日更、事件流、补抓、重试、发布 staging、回填、白名单内的派生和巡检。每次先预览将要执行的命令再确认；任务在独立进程里，关掉页面或 serve 不会停掉它。回环地址默认开启，`--read-only` 关掉操作页和存储清理的写入口。非回环地址默认只能浏览和做存储清理，取数须再加 `--allow-remote-ops`。默认配置不存在时，本机打开 serve 会进入首次配置。
- 调度脚本和操作页共用 `{data.root}/locks` 下的同一把锁（仍可用 `CNE_SCHEDULER_LOCK_DIR` 覆盖）。从面板跑单个调度组不再让当天的定时全流程被当成已经跑过；只有在日更时间已到时跑完全部调度组，才会写“已跑”标记。
- 首次配置自动建立缺少的数据目录；配置已生成后，初始化预览失败或任务被占用仍可在原页面重试。已完成任务的进度和命令输出支持刷新后回看。
- 操作页任务和回填预览固定使用 UTF-8，避免 Windows 终端编码影响中文日志。Windows 取消前核对进程身份，无法确认时拒绝终止；修复快速完成的任务偶发被误报为已终止的问题。

## [0.13.0] — 2026-10-03

- **升级步骤：** `pip install -U cnequity` 后运行一次 `cne config upgrade`，把本版本新增的调度 step 和调度组补进个人配置（先备份，`--dry-run` 只预览）。仓库自带的调度脚本移到 `scripts/scheduler/`；用 launchd 调度的用户在新代码上重跑 `scripts/scheduler/install_scheduler.sh`，已安装任务引用的是旧的绝对路径。安装时保留本机已有的出口标签和运行频率。
- 新增 `cne check`：一条命令验收整个湖，依次给出新鲜度与覆盖（同 `status --datasets --gate`）、最近一次 run 审计与全湖审计快照、规模，最后给出结论；退出码 0 可用、1 有缺口或质量 error、2 证明不了。`--full` 当场重跑全湖审计。文档中的三条验收命令统一改为它。
- **回填自动带上下游派生：** `cne backfill corporate_actions` 对比回填前后已发布的公司行为，只为复权条款有增删改的证券重算复权因子，并核对因子覆盖到最新成交日线，输出受影响、更新、跳过和失败数量；没跟上的证券使命令以 `degraded` 结束并给出重跑命令。此前这类历史事件要等日更碰巧处理，常常一直不被重算。`cne backfill daily_bars`（含 `--profile delisted`）同样对比回填前后的日线，对有变化的证券用缓存因子重新对齐复权因子（不重新抓取，`compute_adj_factors` 新增 `realign_symbols`），并只在变化的月份范围内重建停牌。
- **调度行为变化：** 不带参数的 `cne run daily` 改为按配置顺序跑完全部日更调度组，再跑事件流（公告、监管事件、资讯），每天调度这一条即可；非交易日调度组跳过、事件流照常运行，事件流锁被单独的 `cne run events` 占用时记为 `skipped_locked` 不算失败。原来只跑核心骨架的行为改用 `--core-only`；`--all-groups` 保持只跑调度组，`--no-events` 可去掉事件流。随包配置的 `core` 组补入 `ths_official_snapshot`（调度组路径此前不运行它）；全湖 `audit` 改为在全部调度组之后统一跑一次，非交易日不跑。核心日更保持精简：停牌由当天的 `trading_status` 快照记录，`trading_status_derive` 移出 `core` 组和核心 waves，改在日线历史变化时运行。
- 新增 `cne config upgrade`：把当前版本新增的调度 step 和缺少的日更 / 事件流调度组补进用户配置，先备份原文件，写完后校验，其他设置不动；`--dry-run` 只列出改动。`cne config diff` 另报调度组里缺少的 step，`cne run daily` 发现配置落后时提示运行 `cne config upgrade`。
- 少一步手动命令：`cne ths-official backfill`、`resource-sectors --apply`、`repair-bars --apply` 写入 staging 后自动 compact 发布；不带 `--run-id` 的 `cne run compact` 发布所有已结束未发布的 run（不再只处理最近一次）；`cne verify --repair` 修完自动复查，仍有缺口时返回 1；`cne stats show` 在统计表过期，或 `--dataset` / `--by-source` 需要尚未生成的统计表时自动重算。
- `cne init` 在默认配置 `configs/cnequity.toml` 不存在时自动生成它，新用户安装后只需 `cne init` 一条命令；显式 `--config` 或 `CNE_CONFIG` 指向的缺失文件仍报错，不会自动生成。中断、部分覆盖或旧版未完成的 init（包括因 400 只历史 ST 上限失败的 run），重跑同一条 `cne init` 即续跑。README 以初始化为入口，不再以 demo 开篇。
- 命令结果采用独立的执行、覆盖和发布状态（版本 2），保留旧 status 与历史记录；初始化、日更、事件流、回填、重试和派生可以发布校验后的有效部分结果，缺口和重试证据仍保留。来源受限或本次 0 行也正常结束，保留已有湖并提供 fallback；程序、存储、完整性错误仍失败。
- 快照源历史回放、北交所历史 ST 和超出来源历史边界的请求改为能力限制结果；可取范围照常交付，快照源提供已配置的后续采集命令。
- 回填 fallback 重试保留分钟频率、分笔范围、衍生品范围、来源选择及一次性修复参数；来源开关按实际配置展示，初始化的退市补数指引恢复原初始化范围。研究 demo 遇到标的缺日线或精确因子时继续尝试可用标的，全部缺失时保留日线并给出补因子指引。
- 历史 ST 回填复用已发布证据时，顶层结果正确报告 `usable_result=true`；有效部分行也计为可用结果，避免零新增行被误读为没有可用数据。
- 融资融券在仅取到单个市场或部分分页时交付有效行，并标记部分覆盖；部分日期保留欠账供重试，完整补齐发布后清除对应缺口。
- 通用按日回填不会因已有部分行跳过欠账日期；补数通过校验并发布后清除对应缺口，暂存成功不会提前销账。
- 普通 `status` 成功查询返回 0；新增 `--gate` 保留显式质量验收退出码。写命令的来源受限 warning / degraded（包括 0 行）返回 0，现有调度告警需迁移到 `status --datasets --gate`；仓库调度脚本同步迁移。
- 派生版本记录输入版本和覆盖证据；输入变化时拒绝发布。日线待补 key 不再被推断为停牌，发布后只清除实际落盘的对应缺口。

- 调整 init 边界：自动恢复窗口内已知退市日线，交易状态获取当前快照并派生历史停牌；全市场历史 ST 扫描改为独立可选补数，不再因默认 400 只上限阻塞初始化。旧版未完成 init 可用原 run_id 续跑，保留已抓取数据与未完成的历史 ST checkpoint。
- 修复新股发行期零成交量报价被当作已交易记录、进而因快照缺席误推退市的问题；退市历史覆盖判定接受有可信上市日期、后续实际成交且逐交易日完整的零成交量起始段，避免重复补取已存日线。已有退市日期不会仅凭零成交量自动撤销。

- 北交所修复开关 `--ths-repair`、`--eastmoney-bj-repair`、`--bse-tip-repair` 标为历史迁移用，日更不使用；新数据改由写入时规则、自算因子和 `pre_close` 核对保证。`--bj-amount-repair` 已由 `--tdx-amount-repair` 取代，仍可使用，运行时给出提示。
- **数据契约变化（可加）：** `daily_bars`、`index_bars` 新增可空列 `pre_close`，为交易所公布的前收盘；上交所行情快照、北交所行情板和通达信实时行情从本版本起随日更写入，K 线历史和既有行为空，用 K 线回补同一交易日时保留已有值。除权日的前收盘即除权参考价，派生复权因子时按 `前一交易日收盘 ÷ pre_close` 核对台阶，不一致报 `adj_factor_pre_close_divergence`。无需迁移，见[迁移说明](contracts/migrations/0.13.0/daily_bars.md)。
- **数据变化：** 北交所交易所阶段的后复权因子改为按交易所除权规则由湖内公司行为计算（`source="derived_actions"`），新浪改作对照，二者台阶不一致时报 `adj_factor_computed_vendor_divergence`。计算值对齐新浪已有台阶；新浪漏记的分红，以及送股与派息并存时偏低的台阶，会使对应证券的后复权价改变。序列从各证券首个交易所交易日的已存水平起算，新三板时期因子不变。派生时的复权与公司行为核验不再把序列起点之前的公司行为、以及北交所新三板时期的公司行为计入首个可测台阶。
- 复权因子与公司行为的矛盾检查只从北交所证券的交易所上市起点判定，与默认读取一致。上市前新三板时期的行情不计入该检查。
- **读取行为变化：** `load("daily_bars")`、`load("adj_factors")` 与同名 DuckDB 视图默认不再返回北交所证券在交易所上市前的新三板场外行情（上市起点为 `list_date` 与 2020-07-27 中较晚者）；`universe="all_a"` 同样按此起点判定。需要这部分数据时用 `include_otc=True` 或视图 `daily_bars_including_otc` / `adj_factors_including_otc`。数据本身未删除，沪深证券不受影响。
- 修复北交所日线缺口被自我掩盖：由缺失日线推断的停牌（`derived_bar_gap`）不再用于判断该抓哪些证券、哪些键算缺失，也不再作为覆盖门禁的豁免；缺口台账中记为缺失的交易日不再被推断为停牌。新增 `cne repair stale-suspensions`，删除已被实际成交日线否定的推断停牌。
- 北交所日线在合并前执行三条写入契约：北交所阶段内无公司行为、非上市首日、非停牌后复牌、且与市场前一交易日相邻的收盘涨跌超过涨跌幅的行进入隔离区，保留已提交值并记为待重取；交易所阶段缺成交额的行报 warning；某个交易日缺少在册且无独立停牌证据的北交所证券超过 5 只且 2% 时，记入缺口台账等待重取并报 warning（由缺失行情推断的停牌不算证据）。同花顺不再为北交所补日线缺口。
- 修复长时间任务的日志文件缺少进度行：宿主程序已把根日志设为 WARNING 时，`cne` 命令写入湖内的日志只剩失败信息；现在包内的 INFO 记录照常写入该文件，宿主的根日志设置不变。
- 新增 `cne repair orphan-symbols`：删除 `daily_bars` 中从未出现的证券在 `adj_factors`、`corporate_actions` 里的残留行（如早年误入的场外基金 519xxx），经修复门禁后按数据集发布新版本，旧版本可按版本读取。
- 公司行为与交易日的核对统一按“生效交易日”进行：除权日落在停牌期或休市日时，在该证券下一个交易日核对。除质量检查和派生核验外，`adjust="total_return"` 的 Python 读取与 DuckDB `daily_bars_total_return` 也改为在复牌日再投资停牌期内的基金分配，此前这类分配会被遗漏。对手源仲裁同样按生效交易日匹配，较早的快照不再否定其采集之后的事件。
- `cne repair` 各子命令 `--apply` 时先做阻断式候选审计：新增或恶化的质量错误阻止发布，候选移入隔离区，旧版本不变；公司行为修复还比较受影响证券的因子/公司行为矛盾，并拒绝把停牌期内（当日开市但该证券未交易）的除权记录移走或删除。
- 修复财报同源对照：按报表类型区分同一科目，双方都按披露日期与观测时间取最新版本，零值也参与比较。营业收入只在对手源高于湖内时计为不一致：湖内为东财营业总收入，对手源为营业收入，后者不含金融子公司的利息与手续费收入，本就不会更大。
- 复权因子仲裁缓存按证券取最新一次完整结果，不再拼接新旧批次；取数失败批次的部分行不作为证据。
- 成交额修复在取到数据但没有可用替换行时报告 warning，并列出未替换行数，不再显示为成功。
- **数据契约变化（可加）：** `corporate_actions` 新增可空列 `reference_price` 和事件类型 `reorg_transfer`，表达破产重整资本公积金转增：`transfer_ratio` 为每股转增股数，`reference_price` 为发行人公布的除权参考价，复权核验按 `前收盘 ÷ 参考价` 核对台阶。`cne repair corporate-action-gaps --apply` 会从巨潮发行人公告补这类事件，只收公告写明的参考价能解释因子台阶的记录。旧数据无需迁移，见[迁移说明](contracts/migrations/0.13.0/corporate_actions.md)。派生时的复权与公司行为核验也改为：除权日落在停牌期时，在复牌首个交易日核对。
- 修复复权因子与公司行为的矛盾检查：除权日落在停牌期或休市日时，改在该证券下一个交易日核对。此前停牌期的除权会被同时报成“有事件无台阶”和“有台阶无事件”。
- 新增 `cne repair corporate-action-gaps`：补上新浪与 Baostock 复权因子都有台阶、湖里却没有记录的除权事件。附近 10 天内、证券正常交易且因子未动的日期上的记录，若条款能解释台阶，就移到台阶日（停牌期内的除权日视为正确，不移动）；其余按证券和年份向 Baostock 取分红，按生效交易日匹配，保留 Baostock 的除权日，只收条款能解释台阶的行，解释不了的保留缺口。默认只离线输出计划，`--apply` 取数并发布新版本，旧版本可按版本读取。
- 修复复权因子漏掉新除权：日更只在除权日当天刷新新浪因子缓存，错过当天或公司行为晚于除权日入库时，缓存不再更新。现在缓存早于该证券最近一次除权日的也会刷新（每次最多 500 只）。
- Baostock 公布的访问限制固化在客户端，配置不能调高：每个上海自然日最多 5 万次请求（登录、查询、退出各算一次），同一时间只保持一条连接（其他调用最多排队 10 分钟），黑名单冻结为本自然年累计次数 × 6 小时，冻结期内不再登录探测。`cne sources limits` 显示当日已用次数与剩余额度。撞上限制时已取到的标的照常保留，重跑同一命令从未完成处继续。
- 修复 Baostock 登录超时直接中断整次回填：超时后丢弃旧连接重新登录（最多 5 次），仍失败只跳过当前批次。
- 新增 `cne backfill daily_bars --tdx-amount-repair`：新浪补上的沪深北历史行缺成交额时，与通达信同日行核对，开高低收一致且成交量差小于一手才补成交额；通达信不再提供的退市代码保留新浪行。价格与成交量不变。
- 新增 `load("daily_bars", adjust="total_return")` 与 DuckDB 表宏 `daily_bars_total_return(start, end)`：在后复权基础上把基金现金分配按除息前收盘价再投资，股票与后复权相同；`hfq` / `qfq` 含义不变（基金后复权仍只含拆分合并）。HTTP 与 MCP 读取接口同样接受 `total_return`。
- 新增 `cne derive adj_factor_source`：用 Baostock 对复权因子与公司行为的每处矛盾给出裁决；新浪被证明有误（原始股价在除权日的跳动支持 Baostock，前一交易日在 10 天内，两家台阶相差超过 0.45%，且不在股改期间）、且 Baostock 在其余已一致事件上也有台阶的沪深股票，`--apply` 后整条因子改用 Baostock（不拼接），并在后续日更中保持该来源。取数改用 Baostock 复权因子表，每只证券一次小查询，不再拉两段完整日线；结果按批缓存 7 天，中断后重跑只补未取到的证券，预览后的 `--apply` 不再重新取数。
- 发布前审计的跨数据集检查只在输入包含候选数据集时运行；来源标签检查只读候选数据集，且出现新的来源标签即视为恶化。无关数据集不再在同一次发布里重复全量扫描。
- 复权因子仲裁把基金现金分配单列为信息级：新浪基金因子只随份额拆分/合并变化，不随现金分配变化，基金后复权价是价格收益而非总收益；警告只计真正的因子与公司行为矛盾。
- 北交所日线量额含大宗交易；大宗交易尚未采集到的交易日，量价区间不符改报为待核（信息级），不再作为行情自相矛盾的警告。无成交证券的审计文案不再断言其为净值序列。
- 资产负债表恒等式审计改为比较每个报告期最新公告版本，并把上市前（招股书）期间单列为信息级；警告只保留上市后期间，并列出全部期间便于定向重取。财报同源对照同样按公告顺序取最新版本。
- 审计新增 `share_structure_vendor_mismatch`：按东财最新总市值反推的股本与湖内股本历史相差超过 1% 时列出证券；`cne backfill share_structure --symbols ... --start 1990-01-01` 可按证券补取股本变动，之后重跑 `cne repair valuation-basis --apply` 即可按新股本重算总市值。
- 新增 `cne backfill daily_bars --turnover-repair`：成交额缺失、为 0 或量额单位错位的沪深股票行，用 Baostock 同日行整行替换，开高低收须在半分钱内一致。同花顺早年数据中有成交量的 0 成交额改存为缺失；审计新增 `daily_bars_zero_amount`、`daily_bars_turnover_unit`，不把基金大宗交易等合理偏离当作错误。估值口径修复会重新换算已标为成交均价口径的流通市值，并随股本历史更正重算总市值。
- 发布前审计只对候选数据集的变更分区做逐文件结构检查（主键不含分区列时仍全局查重），其余数据集不再重复全量扫描；单一候选不再重复审计归因。全历史深度检查仍由 `cne audit --full` 负责。
- 发布前审计改为按稳定问题键比较候选与基线：同一检查、数据集和范围下，错误减少或仅文案变化不再被当作新增错误阻止发布；数量增加或出现新范围才算恶化。报告新增 `issue_changes`，分列新增、恶化、改善、未变和已消除。
- 行情、估值、资金流、两融等逐行独立的数据集，单批出现少量无效行时保留有效行继续发布，无效行和原始输入存入 `_quarantine`，受影响日期留在缺口台账等待重取，运行标为降级。证券列表、成分、档案、日历等整体快照仍整批拒绝。
- 发布新版本时拒绝分区数据集中根目录文件与分区并存、或按错误字段分区的布局，避免同一主键长期存在两份。新增 `cne repair`：`layout` 把错放文件并入登记分区，同一主键的多份观察仅在非空值一致时互补填空，原始观察存入 `_quarantine`；`valuation-basis` 迁移估值口径。两者默认只预览，`--apply` 发布新版本并保留旧版本。
- 修复时点数据的历史版本丢失：同一公告日期的财报修订不再覆盖旧值，重复抓取不再推进首次观察时间，按 `as_of` 读取返回当时已知的值。完整审计改为检查跨分区与根目录文件的主键重复，并逐键记录违规（最多 1,000 个）。
- 修复发布与读取的版本一致性：新版本只采用本次声明的分区，其余分区取自已提交版本，失败运行留下的残留不再混入后续发布；带回执读取与普通读取都以当前指针为准。同时修复示例日更配置的收尾阶段无法排程、声明离线的发布审计仍访问新浪、湖路径含单引号时 SQL 视图为空。
- **数据契约变化：** `valuation_metrics` 新增 `pe_dynamic`、`total_mv_basis`、`float_mv_basis`、`shares_as_of`。东方财富 push2 的动态市盈率改写入 `pe_dynamic`，不再混入 `pe_ttm`；Baostock 流通市值改为收盘价口径，总市值优先按 `share_structure` 当日有效总股本计算，无记录时标注为年末股本估算。已有数据运行 `cne repair valuation-basis --apply` 迁移，见[迁移说明](contracts/migrations/0.13.0/valuation_metrics.md)。
- 新增 `cne storage` 的版本保留登记、引用核验、清理计划和至少 7 天的待删除观察期。当前版本、显式 hold 和未完成分类的目录受到保护。
- 新增试验归档、逐文件完整性核验、旧路径解析及冗余原目录的两阶段退出流程；完整快照携带保留依据和外部依赖声明，生命周期登记湖暂拒绝增量包以避免丢失保护。
- **清理行为变化：** `cne run clean` 全部改为只预览，定时运行不再删除文件。`cne serve` 新增“存储运维”页：展示历史版本及登记试验的到期、观察期和保留原因；检查清单后，只有操作者确认不可撤销及外部读写已停止，才允许执行删除。确认短期有效且不可重放，执行前复核引用、保护与文件完整性。CLI purge 禁用；保留标记、hold 与引用登记命令。staging、来源快照、日志暂仅报告。
- 修复清单区分必须保留的字节依赖与历史来源引用；删除前校验全部文件 SHA-256，失败保留逐项记录，原计划可在保护条件未变时继续。

## [0.12.0] — 2026-09-27

- 修复 Windows 发布前审计未关闭 SQLite 连接导致临时目录清理失败、正常候选被误拦截的问题。
- CLI 参数文档按 Click 实际默认值生成，避免依赖升级后布尔开关默认值显示不一致。
- 修复上交所两融数据超过单页上限后无法日更：按页读取并校验完整性；缺页或重复页仍拒绝发布。
- 股票日线补缺在 push2 暂停或连接失败时继续其他备援，并保留最终覆盖门禁，避免单个备援故障提前终止补数。
- 同花顺个股与板块资金流备援补齐逐页原始响应归档，使默认归档策略下的独立备援表能够通过发布检查。
- 修复 `run daily --all-groups` 的退出码优先级：核心失败返回 1，不再被其他组的降级码 2 覆盖。
- 晚间补抓遵循用户的 push2 配置，移除脚本默认暂停该来源的覆盖；公开默认保持启用，已配置的暂停、预算和熔断继续生效。
- 修复 `run daily --all-groups` 忽略 weekly 节奏的问题：非周更日跳过历史数据，仍采集快照及滚动期货分钟线；节假日按该周最后交易日运行。
- 新增交易所 ETF 档案与境内指数方法核验，按适用范围采集基金日线并明确修复来源边界。
- 查询返回可复放的读取收据和尝试状态；定向重试仅执行所属计划的收尾步骤。
- 修复 Windows 限流租约回收，避免向仍存活的进程发送信号。
- 修复 demo/sample 自动生成的配置被 `config validate` 误报缺少日更 waves；这两种配置仍不用于全市场日更。
- 发布包补齐北交所历史代码映射，修复通过 wheel 安装后全湖审计与相关历史代码处理缺少资源文件的问题。
- 合并退市行情补数入口到 `cne backfill daily_bars --profile delisted --start DATE`；旧 `cne delisted backfill` 停止执行并提示新写法，`cne delisted status` 保留。
- 新增逐合约期货、期权、连续合约、希腊字母和期货分钟线；通过 `[futures] enabled = true` 显式启用，不进入默认初始化。
- 衍生品与 A 股使用独立的证券身份、日期语义和覆盖检查。首次/末次行情观察不等于权威上市/到期日期；具体口径见[衍生品指南](https://github.com/rootSunc/CNEquity/blob/v0.12.0/docs/recipes/derivatives.md)。
- 研究快照增加 `--research`，封装完整数据依赖、覆盖证据与非敏感读取配置；支持恢复与双湖差异比较。
- `load(revision_map=...)` 固定数据及股票池、覆盖核验所用版本；显式版本不存在时直接失败。
- 新增 `publication_gate` 发布前候选审计；`block` 可阻止有新增错误的候选发布，与发布后的运行状态门禁分开。
- 支持通过新 revision 纠正已有主键，保留父版本、变更分区与来源变化。公司行动优先保留更强证据，Python 与 SQL 使用一致规则。
- 增加现金分红 `payment_date` / `payment_source`、付款日期补数和发行人公告修复；可复用归档响应并保留原采集时间。
- 增加 `decision-data` 的付款缺口和送转条款检查，研究留出期支持配置。
- 修复新股、退市证券和历史 ST 覆盖判定，改善初始化完成状态与欠账恢复。
- 改善宏观日频数据晚到处理；最新交易日行情使用批量报价并保留异常标的的补数路径。
- 新增 `fund_flow_ths`、`sector_fund_flow_ths`，与东财资金流分表保存，避免混淆不同口径。
- **数据契约变化：** `block_trades` 单位明确为万股 / 万元，schema 升至 2；数据本身无需缩放，见[迁移与回滚说明](contracts/migrations/0.12.0/block_trades.md)。
- 北交所日线量额包含大宗交易，相关审计与字段说明按这一口径处理。

## [0.11.0] — 2026-09-20

- 初始化在运行前说明市场范围、时间窗口和历史 ST 扫描范围；中断恢复沿用原运行窗口。
- 全市场初始化检查北交所覆盖，状态命令增加最新交易日截面与可研究窗口提示。
- `cne status --datasets` 增加退出码 2，供调度识别覆盖不完整；demo/sample 不再静默覆盖已有配置。
- 修复初始化误判孤儿、Ctrl-C 停止、重试续跑、未完成批次发布及周末会话判定。
- 北交所每日状态观测积累 ST 覆盖证据；新增基金份额折算来源与配套检查。
- 修复交易所备份落盘、退市公司行动修复和证券改名血缘保留。

## [0.10.0] — 2026-09-18

- CLI 使用中文输出，支持 `CNE_CONFIG`；`run daily --all-groups` 按配置运行全部日更组。
- `corporate_actions` 增加 `split_factor`，schema 升至 2，用于基金拆分/合并事件。
- 北交所历史日线改用 TDX；增加交易所交易状态备份及龙虎榜、大宗交易补数路径。
- 支持摄入股票池范围、按调度组检查状态、配置差异比较、来源替代建议与长任务日志。
- 改善 demo/research 输出、按标的回填、空窗口处理、查询与复权严格校验。
- 修复日更重放日期、退市覆盖欠账、公告和新闻采集、同名证券状态与批次恢复问题。

## [0.9.0] — 2026-09-13

- 非 PIT 数据集使用 `pit_quality=not_applicable`，与证据不足的 PIT 数据区分。
- 增加已发布 generation 的保留数量管理；长期复现请使用快照。
- 增加 `[quality].audit_gate`：审计发生在发布后，`block` 改变运行状态但不回滚数据。
- 支持可选双时态 PIT 列的存储与读取，完善字段文档和兼容性说明。

## [0.8.1] — 2026-09-13

- 增加可选凭证源 `ths_official` 及其核验、补数和显式修复命令，无凭证不影响核心链路。
- 增加公司行动交叉检查及北交所来源登记。
- 修复开放式基金分类、未交易证券退市推断和 Windows 配置兼容问题。

## [0.8.0] — 2026-09-06

- 新增 `cne run events`，支持非交易日的公告、新闻等事件更新。
- 新增数据集契约、严格 PIT 模式、版本化股票池、数据 revision、快照及增量湖包。
- 增加来源策略、SLO、稳定性检查和运行级数据收据；控制台展示版本与质量状态。
- `trading_status` 将交易状态与 `risk_warning` 分列；旧数据升级方法见[字段说明](docs/zh/datasets/schema.md)。
- 融资融券改用交易所来源；沪市 `short_balance` 在来源未提供时为空。
- `cne sources` 改为命令组，探测入口为 `cne sources probe`；查询应显式选择股票池与 PIT 模式。
- 修复密集公告分页、稀疏事件日、快照重述、回填失败状态与派生结果发布。

## [0.7.3] — 2026-08-23

- 查询与质量检查支持显式沪深范围 `all_a_sh_sz`；增加可选北交所历史 ST 证据。
- 增加按范围的公司行动修复、按需数据刷新与北交所最新日成交额补全。
- 重试使用原运行交易日；严格股票池查询在覆盖不足时明确失败。
- 改善来源超时、部分载荷拒收、退市覆盖、日历与复权因子检查。

## [0.7.2] — 2026-08-16

- 强化截断载荷、部分快照与占位行校验，水位随有效覆盖推进。
- 修复退市回填、PIT 查询、ST 检查点及回填恢复状态。

## [0.7.1] — 2026-08-16

- 改善跨进程限流，等待请求间隔时不占用共享文件锁。
- 公司行动回填支持按证券批次恢复，增加进度与心跳提示。

## [0.7.0] — 2026-08-15

- 项目从 `ashare-lake` 改名为 `CNEquity`，当前 CLI 使用 `cne`。

## [0.6.0] — 2026-08-10

- 修复申万 TLS、调度组运行、限售解禁和商品行情请求问题。
- 修正北向资金流口径并提供历史回填；调整板块扫描和来源配置。
- 发布可搜索的文档站与研究使用示例。

## [0.5.0] — 2026-08-03

- 许可证由 MIT 改为 Apache-2.0，增加标准引用元数据。
- 增加只读 MCP、显式 live 模式、初始化 quick 范围及数据源健康检查。
- 增加可选 watchlist 分笔数据、固定历史起点描述与长任务进度。

## [0.4.0] — 2026-08-01

- 增加可选 1m / 5m 分钟线、按证券回填与日内质量检查。
- 增加对发布机构的核验、宏观修订检查，社会融资来源改为央行。
- **单位变化：** `daily_bars.data_version=v2` 保证成交量为股；v1 按来源混用单位，升级需按[成交量迁移说明](docs/zh/datasets/schema.md)处理。
- 修复 M2 指标映射、零成交值和日内历史边界处理；移除 AkShare 运行时依赖。

## [0.3.1] — 2026-07-29

- Python 最低版本调整为 3.10；配置使用绝对数据路径。
- 默认按需数据集限于新闻与研究报告，完善缺失依赖提示。

## [0.3.0] — 2026-07-29

- `pip install cnequity` 提供完整安装；行情使用随包 TDX 协议实现。
- 增加原生 Windows x86-64 支持与环境体检入口。
- 修复跨平台路径、文件锁、DuckDB 视图及配置写入问题。

## [0.2.0] — 2026-07-27

- 提供随包配置模板与 PyPI 精简说明，初始化无需克隆仓库。
- 区分演示体验和正式数据湖初始化。

## [0.1.0] — 2026-07-19

- 首次发布多源采集、Parquet 数据湖、CLI、Python `load()` 与 DuckDB 查询。
- 支持行情、公司行动、基本面、资金流、行业、宏观及事件数据。
- 提供质量审计、日级调度、健康通知、备份与基础使用文档。
