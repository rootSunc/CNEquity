# news_headlines from Sina, backfilled from THS

## Change

Schema version 2. Columns, the primary key and the partitions from schema
version 1 are unchanged.

The daily fetch moves from EastMoney fast news, which has refused this client
with HTTP 403 since 2026-11-13, to the Sina 7x24 feed. The dataset gains a
backfill: `cne backfill news_headlines --start … --end …` reads THS fast news,
which reaches back about 25 days. New rows carry a source prefix in `news_id`
(`sina:…`, `ths:…`), name their source in `source`, and keep `channel =
fast_news`. `flash_news_wire.wire_source` follows as `sina` or `ths`.

## Migration

None. Rows already in the lake keep their EastMoney ids and are unchanged.
The days from 2026-11-05 to 2026-11-09 are older than either source keeps and
cannot be backfilled.

## Rollback

Install 0.27.0. Its EastMoney fetch is refused, so no new rows arrive. Rows
written by 0.28 remain readable. Do not delete a revision that a study still
pins.
