# etf_shares: daily ETF total shares from both exchanges

## Change

New dataset, keyed `(symbol, trade_date)`, fetched by the `capital` group.
`total_shares` is the exchange's figure after the session's clearing, unadjusted
for splits. SZSE's final version is out the next business morning, so each
session is stored by the following daily update.

## Migration

None. The first daily update fetches the last weeks; older history is
`cne backfill etf_shares --start 2012-01-04`. A config that lists its own
`capital` steps needs `etf_shares` added.

## Rollback

Install 0.31.0. It does not know the table; published partitions stay on disk
unread.
