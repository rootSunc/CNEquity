# futures_minute_bars removed

## Change

The dataset is no longer registered. Its step, the Sina minute reader and the
`[futures]` keys `minute_enabled`, `minute_products`, `minute_contracts` and
`minute_max_contracts` are gone. Sina keeps only about two sessions of minute
bars per contract, so the dataset could never be backfilled.

## Migration

Remove `futures_minute_bars` from any schedule group a copied config lists;
until then it is skipped with a warning. The `minute_*` keys are ignored.
Partitions a lake already holds stay on disk but are no longer read.

## Rollback

Install 0.26.0 to restore the dataset. It resumes collecting from the day it
is enabled again; the sessions in between cannot be recovered.
