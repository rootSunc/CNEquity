# margin_trading history floor

## Change

Schema version 3. Columns, the primary key, and the month partitions from
schema version 2 are unchanged.

`history_floor_date` is 2010-03-31, the day margin trading opened. No source
has a session before that date, so a backfill does not request one.

## Migration

None. Rows already in the lake are unchanged.

## Rollback

Install 0.25.0. That release has no history floor for this dataset and may
request dates before 2010-03-31; those requests still return nothing. Rows
written by 0.26 remain readable. Do not delete a revision that a study still
pins.
