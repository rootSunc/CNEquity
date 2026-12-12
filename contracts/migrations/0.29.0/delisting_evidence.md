# delisting_evidence: the strict profiles' delisting catalogue in the lake

## Change

New dataset. One row per symbol and source: `sina` rows are the delisting
catalogue (`status` delisted or never_issued, `last_traded_date`); `baostock`
rows are the vendor identity observation (`list_date`, `delist_date`). The
survivorship gate of the strict research profiles reads this table instead of
`meta/source_cache/delisted_catalog.json` and
`meta/quality/evidence/delisted_security_identity/`, so a pinned snapshot
keeps the verdict it gave.

## Migration

Run `cne upgrade --apply` once; it publishes the table from those two files
(a few thousand rows, seconds). Until then a strict profile read refuses, as
it does on a lake that has never classified its delisted codes.

## Rollback

Install 0.28.0. It ignores the table and reads the two files, which this
release keeps writing.
