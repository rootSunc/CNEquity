"""One-off lake migrations, and the record of which ones a lake has had.

A release that fixes a writer often leaves rows the old writer stored. The fix
for those rows used to be a command per defect (`cne repair <name>`, marked
deprecated) or a script only a repository checkout had, and nothing remembered
which of them a lake had already been through: an operator had to read the
changelog of every release in between and work it out.

Now every such fix is a `Migration` in `MIGRATIONS`, and ``meta/lake.json``
records two things:

* ``created_with`` — the version that built the lake. A migration introduced in
  that version or earlier has nothing to fix there, so a new lake owes none.
* ``migrations`` — each migration this lake has applied, or checked and found
  nothing to do, with the version that did it.

`cne migrate` previews what is still owed and applies it with ``--apply``;
`cne doctor` says when something is owed. Each migration is a repair from
`cnequity.storage.repairs`: it takes the lake mutation lock, rewrites through
the repair gate and keeps the previous revision readable.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

# The lake record lives below the migrations that write to it: layout stamps
# a new lake without importing the repairs these migrations run.
from cnequity.storage.lake_record import (  # noqa: F401 — re-exported
    FORMAT,
    LAKE_FILE,
    _parse,
    _write_lake,
    affected,
    lake_path,
    package_version,
    read_lake,
    record_migration,
    require_supported_lake,
    stamp_new_lake,
)


@dataclass(frozen=True)
class Migration:
    id: str
    #: Catalog message (`N_`): what the migration fixes.
    title: str
    #: The first release whose writers no longer produce the defect.
    introduced_in: str
    run: Callable[..., dict]
    #: Catalog message (`N_`) naming the source it reads, or "" when it reads only the lake.
    reads: str = ""
    #: An optional migration is never owed: it runs only when named with ``--only``.
    optional: bool = False

    def apply(self, config, *, apply: bool) -> dict:
        return self.run(config, apply=apply)


def _repair(module: str, name: str, **kwargs: Any) -> Callable[..., dict]:
    def run(config, *, apply: bool) -> dict:
        import importlib

        return getattr(importlib.import_module(f"cnequity.storage.repairs.{module}"), name)(
            config, apply=apply, **kwargs
        )

    return run


#: In the order they are applied. The ones 0.25.x ran to bring an older lake
#: onto its catalog are gone with that upgrade (see
#: ``lake_record.BRIDGE_MIGRATIONS``): a lake that did not finish it is refused.
MIGRATIONS: tuple[Migration, ...] = ()


def owed(config) -> list[Migration]:
    """Migrations this lake has neither had nor been built too new to need."""
    require_supported_lake(config)
    record = read_lake(config)
    done = record.get("migrations") or {}
    created = record.get("created_with")
    return [
        migration
        for migration in MIGRATIONS
        if migration.id not in done
        and not migration.optional
        and (created is None or _parse(created) < _parse(migration.introduced_in))
    ]


def record(config, migration: Migration, report: dict) -> None:
    """Note in ``lake.json`` that *migration* ran here, applied or found nothing to do."""
    record_migration(config, migration.id, report)
