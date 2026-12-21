# EquityLake Core compatibility

A market package pins one exact `equitylake-core` version. A new core on PyPI
does not change an already published market package. The next market release
moves its pin only after that market has been checked on the new core.

## Verified pairs

| Core | CNEquity | USEquity |
|---|---|---|
| 0.3.3 | 0.30.0 | not released |
| 0.3.4 | checked on the unreleased tree; package version still 0.30.0 | checked on the unreleased 0.2.0 tree |

0.3.4 adds public names and keeps the 0.3.3 `Lake.load` arguments. On one lake
written by 0.3.3, reads by window, columns, filter, snapshot and `as_of`
matched 0.3.3. `load` and `scan` also accept `sort`, which defaults to the
dataset order.

CNEquity 0.30.0 stays on 0.3.3. Installing CNEquity and USEquity in one
environment requires both packages to pin the same core version.

## What a core change must keep

- Market packages may import only names listed in each module's `__all__`.
  `tests/core_public_api.txt` pins that list.
- Removing a public name, or changing its arguments, result or errors, is a
  breaking change.
- A public name whose result changes is also a breaking change, even when the
  name stays.
- A lake format change is applied only by an explicit upgrade. A core release
  does not rewrite an existing lake by itself.

## Release order

1. Change the core, its tests, `core_public_api.txt` and this file.
2. Build the candidate wheel and run `scripts/dev/check_core_consumers.py`
   against CNEquity. Run USEquity's `scripts/check_core_wheel.sh` on the same
   wheel.
3. Publish the core with tag `core-vX.Y.Z`. Do not move a public branch pin
   before that version is on PyPI.
4. Release each market package that adopts the new core.
