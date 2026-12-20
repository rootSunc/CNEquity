# quote_snapshots: intraday quotes recorded during the session (opt-in)

## Change

New dataset, off by default. With `[quote_snapshots] enabled = true`,
`cne realtime record` (started by `cne schedule` on trading days) spools each
quote that changed between polls; the daily update's `quote_snapshots` step
publishes the finished session, keyed `(symbol, trade_date, quote_time)`. A
session the recorder did not run is answered `lost`, not owed.

## Migration

None. A lake that does not enable it never writes the table.

## Rollback

Install 0.29.0. It does not know the table; published partitions stay on
disk unread, and the spool under `<data root>/spool/quote_snapshots` can be
deleted.
