# Vintage columns in financial_statement_items

## Change

Schema version 2 adds three nullable columns. The primary key is unchanged.

- `consolidation`: `consolidated` or `parent`. Only consolidated statements
  are collected.
- `vintage_kind`: what made the row a vintage: `original`, `correction`,
  `restated_comparative`, `observed_change` or `reconstructed`.
- `evidence`: 3 parsed from the original filing, 2 collected daily, 1 vendor
  backfill, 0 derived.

When a row states its `evidence`, the reader uses it both to choose between
rows for the same fact and to decide strict PIT, where 1 and 0 are rejected.
Without it, the level follows from `source` exactly as before:
`cninfo_original` is 3, a source containing `backfill`, `reconstruct` or
`snapshot` is 1, anything else 2.

Every item the dataset holds is now defined in one item dictionary. All items
already in the lake are defined there, with unchanged meaning.

A daily run now also reads EastMoney's F10 statements (source
`eastmoney_f10`, `data_version=v2`) for every row EastMoney updated in the last
30 days, and writes the items the old path never had. A fact the lake does
not hold is dated by its first disclosure: `original` (evidence 2) when that
falls inside the window, `reconstructed` (evidence 1) for an older period. A
changed figure is an `observed_change` dated the day it was seen.
`[financial_statement_items] statements` chooses who writes the 30 original
items: `"dmsk"` (default) keeps the results and DMSK reports, and F10 only
reports how it agrees with them; `"f10"` moves them to F10, and the results
report keeps only the eight indicators.

A backfill (`cne backfill financial_statement_items`) also reads the F10
statements one report period at a time and writes only the facts the lake
lacks, as `reconstructed` (evidence 1); a value that differs from the lake's
is left to the daily runs. No new row, daily or backfill, is dated before the
security's listing date.

## Migration

None required. Rows already in the lake read the three columns as null and
are chosen and filtered as before.

## Rollback

Install 0.25.0. It does not know the three columns; the original columns are
unchanged, so a revision published by 0.26 still reads there for those fields.
Do not delete a revision that a study still pins.
