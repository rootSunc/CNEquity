# 研究示例

四段可以直接粘贴运行的代码，从取一张价格表到搭出按披露日对齐的调仓截面。`load()` 默认读当前目录的 `configs/cnequity.toml` 或用户级配置；湖在别处时设置环境变量 `CNE_CONFIG`。

| 示例 | 需要的湖 |
|---|---|
| [复权收益率表](#returns) | 演示湖即可（`cne init --profile demo`） |
| [退市股对收益的影响](#survivorship) | 全市场湖，日线从 2024 年 6 月或更早开始 |
| [当天看得到哪些年报](#look-ahead) | 财报 |
| [调仓截面](#rebalance) | 日线和财报 |

`cne init` 不采集财报。后两个示例先运行一次：

```bash
cne backfill financial_statement_items --start 2024-01-01
```

文中的结果来自 2026-12-24 的一个全市场湖。你的湖覆盖不同，数字会略有出入。

## 复权收益率表 {#returns}

一行一个交易日、一列一只股票，是多数回测框架接受的输入。

```python
from cnequity.query import load

bars = load("daily_bars", symbols=["600519.SH", "000001.SZ", "300750.SZ"], adjust="hfq")
prices = bars.pivot(on="symbol", index="trade_date", values="adj_close").sort("trade_date")
returns = prices.to_pandas().set_index("trade_date").pct_change(fill_method=None)
print(returns.tail())
```

演示湖没有复权因子，先算一次，再让 `load()` 读演示湖：

```bash
cne derive adj_factors --config configs/cnequity.demo.toml
export CNE_CONFIG=configs/cnequity.demo.toml
```

PowerShell 里第二行写成 `$env:CNE_CONFIG = "configs/cnequity.demo.toml"`。演示湖没有公司行为数据，第一条命令会提示输入不完整，因子照常写入。

## 退市股对收益的影响 {#survivorship}

在 2024-06-28 等权买入当天有成交的全部股票，持有到 2026-06-30；再从同一篮子里去掉后来退市的，比较两个收益。把下面的语句存成 `survivorship.sql`：

```sql
WITH held AS (
  SELECT symbol,
         last(adj_close ORDER BY trade_date) / first(adj_close ORDER BY trade_date) - 1 AS ret
  FROM daily_bars_hfq(DATE '2024-06-28', DATE '2026-06-30')
  GROUP BY symbol
  HAVING min(trade_date) = DATE '2024-06-28' AND bool_and(adj_is_exact)
)
SELECT count(*) AS stocks,
       count(i.delist_date) AS delisted_later,
       round(100 * avg(ret), 1) AS all_stocks_pct,
       round(100 * avg(ret) FILTER (WHERE i.delist_date IS NULL), 1) AS survivors_pct
FROM held JOIN instruments i USING (symbol)
WHERE i.asset_type = 'stock'
```

```bash
cne query --sql "$(cat survivorship.sql)"
```

| stocks | delisted_later | all_stocks_pct | survivors_pct |
|---|---|---|---|
| 5363 | 95 | 90.5 | 92.9 |

只用今天的名单，收益从 90.5% 变成 92.9%。退市股按最后一个成交日的价格计算，之后的损失没有算进去，所以实际差距通常更大。

湖里有更早的历史时，仓库里的 [`scripts/survivorship_gap.py`](https://github.com/rootSunc/CNEquity/blob/main/scripts/survivorship_gap.py) 用同样的方法算三个五年区间：

| 区间 | 股票数 | 后来退市 | 含退市股 | 只留幸存者 | 高估 |
|---|---|---|---|---|---|
| 2016–2021 | 2619 | 235 | 5.4% | 11.5% | 6.0 个百分点 |
| 2018–2023 | 3367 | 241 | 39.3% | 46.3% | 6.9 个百分点 |
| 2020–2025 | 3859 | 224 | 32.0% | 38.0% | 6.0 个百分点 |

## 当天看得到哪些年报 {#look-ahead}

年报的报告期是 12 月 31 日，但披露一直持续到次年 4 月底。按报告期取数，等于在 4 月初就用上了还没公布的年报。

```python
import polars as pl
from cnequity.query import load


def annual_reports(as_of):
    facts = load(
        "financial_statement_items", items=["net_profit"],
        start="2024-01-01", end=as_of, as_of=as_of,
    )
    return facts.filter(pl.col("report_period") == "2024Q4")["symbol"].n_unique()


print(annual_reports("2025-04-01"), annual_reports("2025-05-31"))
```

结果是 `1152 5513`：2025-04-01 只有 1152 家披露了 2024 年年报，两个月后是 5513 家。`as_of` 只返回截止日前已披露的记录。事后回填的记录标为 `pit_is_exact=False`，两种口径的区别见[财报的时点口径](guide.md#pit)。

## 调仓截面 {#rebalance}

每个调仓日取当天有行情的证券，配上那天已披露的最新一期净利润。

```python
import polars as pl
from cnequity.query import load

frames = []
for day in ["2025-03-31", "2025-04-30", "2025-05-30"]:
    bars = load("daily_bars", start=day, end=day)
    profit = (
        load(
            "financial_statement_items", items=["net_profit"],
            start="2024-01-01", end=day, as_of=day,
        )
        .sort("report_period")
        .group_by("symbol")
        .last()
        .select("symbol", "report_period", net_profit="item_value")
    )
    frames.append(bars.select("symbol", "trade_date", "close").join(profit, on="symbol"))

panel = pl.concat(frames).sort("trade_date", "symbol")
print(panel)
```

`net_profit` 是年初至报告期末的累计值，不同 `report_period` 之间不能直接比较。要排除 ST 和停牌股，给 `daily_bars` 的 `load()` 加 `profile="cn_a_sh_sz_research_v1"`；它需要历史 ST 证据，要求见 `cne profile show cn_a_sh_sz_research_v1`。

## 下一步 {#next}

| 想做什么 | 去看 |
|---|---|
| 复权、PIT、股票池的口径 | [查询指南](guide.md) |
| 查 `load()` 的参数 | [Python API](python-api.md) |
| 查财报科目代码 | [财务报表科目](../datasets/financial-items.md) |
