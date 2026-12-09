# trading_status in one file per year

## Change

Schema version 2. Columns, the primary key and the rows are unchanged; the
partitions are one file per year (`trade_date` by year) instead of one per
month. A full lake goes from 391 files to 33, and reading one symbol's whole
history is about a third faster.

## Migration

Run `cne upgrade --apply` once. It backs up the catalog, holds the snapshot
from before the upgrade, and rewrites the table in one revision (about 1.5
minutes for 20 million rows). Until then, daily writes continue and store
only the current year by year.

## Rollback

Install 0.27.0 and restore a full copy of the data root taken before the
upgrade; restoring `backups/upgrade-*` alone is not enough. Do not let 0.27.0
write to a lake whose trading_status is already in year files. Without a
copy, 0.28 can still read the held pre-upgrade snapshot (`cne storage
inspect`).
