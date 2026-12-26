# share_repurchases: updated from EastMoney without a token

## Change

The daily update reads EastMoney instead of Tushare and looks back over recent
days for late rows. Key and columns are unchanged. EastMoney keeps only the
latest state of a plan, so a notice replaced between two updates is not stored.
Its rows leave `progress_date` and `expiry_date` empty, and their `event_id`
hashes the plan, stage and announcement date.

## Migration

None. Stored Tushare rows stay as they are; EastMoney rows start after them.
A config that lists its own steps needs `share_repurchases` in `capital`.

## Rollback

Install 0.31.0. EastMoney rows stay readable; updates need a Tushare token again.
