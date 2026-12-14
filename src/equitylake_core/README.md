# EquityLake Core

The market-neutral engine under a local equity data lake: a DuckLake catalog over
immutable Parquet partition files, revisions and pinned snapshots, a coverage
ledger with a gap planner, a three-stage fetch protocol (plan, fetch, parse) with
a replayable raw archive, point-in-time reads, explicit upgrades, retention and
holds, and the application layer a market builds its commands and schedule on.

It knows no market. A market package declares its datasets, sources, calendar
and adjustments on top of it; [CNEquity](https://github.com/rootSunc/CNEquity)
is one.

```
pip install equitylake-core
```

A read-only web console for any market's lake comes with the `serve` extra
(`pip install 'equitylake-core[serve]'`): build an
`equitylake_core.app.serve.Console` from the lake and pass it to `serve`.

The public API is what each module lists in `__all__`; any other name is
internal and may change in any release. Licensed under Apache-2.0.
