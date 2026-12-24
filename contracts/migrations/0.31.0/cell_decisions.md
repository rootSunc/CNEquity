# cell_decisions: why a daily bar or a trading status was corrected or added

## Change

New dataset, keyed `(dataset, symbol, trade_date, decided_at)`. A correction
made by rule is published in one commit with an entry holding every source
reading, the rule and its version, and the whole row before and after. A missing bar is
added together with its adjustment factor. A
session settled as open without a trade no longer counts as a missing bar.

## Migration

None. The table is empty until a correction rule writes it.

## Rollback

Install 0.30.0. It does not know the table: corrected rows stay as they are,
and sessions excused by an entry count as missing bars again.
