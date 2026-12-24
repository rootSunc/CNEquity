# Research examples

Four snippets to paste and run, from a price table to a rebalance panel aligned to disclosure dates. `load()` reads `configs/cnequity.toml` in the current directory or the per-user config; if your lake is elsewhere, set the `CNE_CONFIG` environment variable.

| Example | Lake it needs |
|---|---|
| [Adjusted return table](#returns) | The demo lake is enough (`cne init --profile demo`) |
| [What delisted stocks do to returns](#survivorship) | Full market, daily bars from June 2024 or earlier |
| [Which annual reports were visible](#look-ahead) | Financial statements |
| [Rebalance panel](#rebalance) | Daily bars and financial statements |

`cne init` does not collect financial statements. Run this once before the last two examples:

```bash
cne backfill financial_statement_items --start 2024-01-01
```

The results shown come from a full-market lake on 2026-12-24. Coverage differs between lakes, so your numbers will differ slightly.

## Adjusted return table {#returns}

One row per trading day and one column per stock, the input most backtesting frameworks take.

```python
from cnequity.query import load

bars = load("daily_bars", symbols=["600519.SH", "000001.SZ", "300750.SZ"], adjust="hfq")
prices = bars.pivot(on="symbol", index="trade_date", values="adj_close").sort("trade_date")
returns = prices.to_pandas().set_index("trade_date").pct_change(fill_method=None)
print(returns.tail())
```

The demo lake has no adjustment factors. Compute them once, then point `load()` at the demo lake:

```bash
cne derive adj_factors --config configs/cnequity.demo.toml
export CNE_CONFIG=configs/cnequity.demo.toml
```

In PowerShell the second line is `$env:CNE_CONFIG = "configs/cnequity.demo.toml"`. The demo lake holds no corporate actions, so the first command reports incomplete inputs; the factors are still written.

## What delisted stocks do to returns {#survivorship}

Buy every stock that traded on 2024-06-28 at equal weight and hold to 2026-06-30, then drop the ones that later delisted from the same basket and compare. Save this as `survivorship.sql`:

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

Using today's stock list turns 90.5% into 92.9%. Delisted stocks are valued at their last traded price and losses after that are not counted, so the real gap is usually wider.

With deeper history in the lake, [`scripts/survivorship_gap.py`](https://github.com/rootSunc/CNEquity/blob/main/scripts/survivorship_gap.py) in the repository applies the same method to three five-year windows:

| Window | Stocks | Later delisted | With delisted | Survivors only | Overstated by |
|---|---|---|---|---|---|
| 2016–2021 | 2619 | 235 | 5.4% | 11.5% | 6.0 points |
| 2018–2023 | 3367 | 241 | 39.3% | 46.3% | 6.9 points |
| 2020–2025 | 3859 | 224 | 32.0% | 38.0% | 6.0 points |

## Which annual reports were visible {#look-ahead}

Annual reports cover the period to December 31, but companies publish them until the end of April. Fetching by report period puts unpublished annual reports into an early-April portfolio.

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

This prints `1152 5513`: on 2025-04-01 only 1152 companies had published their 2024 annual report; two months later 5513 had. `as_of` returns only records disclosed by that date. Records backfilled later are marked `pit_is_exact=False`; see [Point-in-time financial statements](guide.md#pit) for the two modes.

## Rebalance panel {#rebalance}

For each rebalance date, take the securities with a bar that day and attach the latest net profit disclosed by then.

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

`net_profit` is cumulative from the start of the year to the period end, so values from different `report_period`s are not directly comparable. To exclude ST and suspended stocks, pass `profile="cn_a_sh_sz_research_v1"` when loading `daily_bars`; it needs historical ST evidence, listed by `cne profile show cn_a_sh_sz_research_v1`.

## Next steps {#next}

| Task | Page |
|---|---|
| Adjustment, PIT and universe semantics | [Query guide](guide.md) |
| `load()` parameters | [Python API](python-api.md) |
| Financial statement item codes | [Financial statement items](../datasets/financial-items.md) |
