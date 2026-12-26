# earnings_forecasts: updated from EastMoney without a token

## Change

The daily update reads EastMoney instead of Tushare and looks back over recent
days for late rows. Key and columns are unchanged. EastMoney rows give the
change percentages to two decimals and leave `first_ann_date` empty.

## Migration

None. Stored Tushare rows stay as they are; EastMoney rows start after them.
A config that lists its own steps needs `earnings_forecasts` in `fundamentals`.

## Rollback

Install 0.31.0. EastMoney rows stay readable; updates need a Tushare token again.
