# Futures trading parameters

## Change

The optional `futures_trading_params` dataset stores one observation per
`(symbol, trade_date, phase)`. Trading margins, settlement terms, limit
order sizes and supplementary fees retain their own source and date.

## Migration

Existing lakes require no conversion. Set both `enabled` and `params` in
`[futures]` to collect snapshots during daily updates. Backfills read dated
exchange files only. Missing historical order limits remain unknown.

## Rollback

Disable `params` and remove the step from any custom schedule before returning
to 0.32.0. Existing futures bars and contract tables are unchanged.
