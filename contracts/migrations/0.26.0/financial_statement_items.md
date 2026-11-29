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

## Migration

None required. Rows already in the lake read the three columns as null and
are chosen and filtered as before.
