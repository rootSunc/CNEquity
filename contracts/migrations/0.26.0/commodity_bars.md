# commodity_bars backfill source

## Change

Schema version 2. Columns, the primary key, and stored rows are unchanged.

`backfill_source` is `sina_kline+sina_global`. The EastMoney K-line path
(`eastmoney_kline`, the push2his option) is no longer a backfill source.
EastMoney push2 was removed from the project.

## Migration

None. Rows already in the lake stay as they are. A backfill uses Sina only.

## Rollback

Install 0.25.0 to restore the previous backfill source list. Rows written by
0.26 remain readable: the columns did not change. Do not delete a revision
that a study still pins.
