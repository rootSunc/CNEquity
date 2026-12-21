# EquityLake Core

The market-neutral engine under a local equity data lake. It knows no market: a market package declares its datasets, sources, calendar and adjustments on top of it. [CNEquity](https://github.com/rootSunc/CNEquity) is one market package.

```
pip install equitylake-core
```

## What it provides

- A DuckLake catalog over immutable Parquet partition files
- Revisions and pinned snapshots
- A coverage ledger with a gap planner
- A three-stage fetch protocol (plan, fetch, parse) with a replayable raw archive
- Realtime quotes (`equitylake_core.realtime`): one column contract, source failover, short-lived caching and caps, never written to the lake
- Point-in-time reads, lazy `scan`, explicit upgrades, retention and holds
- SQL macros, read-only MCP, derivation records, replay checks and research snapshots
- The application layer a market builds its commands and schedule on

## Web console

A read-only web console for any market's lake comes with the `serve` extra:

```
pip install 'equitylake-core[serve]'
```

Build an `equitylake_core.app.serve.Console` from the lake and pass it to `serve`.

## API and license

The public API is what each module lists in `__all__`; any other name is internal and may change in any release. The source tree records which market versions were checked on each core release in `COMPATIBILITY.md`. Licensed under Apache-2.0.
