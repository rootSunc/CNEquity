# pledge_stats: updated from EastMoney without a token

## Change

The weekly update reads EastMoney instead of Tushare and looks back over recent
weeks for late rows. Key and columns are unchanged. EastMoney rows leave
`total_shares` empty.

## Migration

None. Stored Tushare rows stay as they are; EastMoney rows start after them.
A config that lists its own steps needs `pledge_stats` in `macro_risk`.

## Rollback

Install 0.31.0. EastMoney rows stay readable; updates need a Tushare token again.
