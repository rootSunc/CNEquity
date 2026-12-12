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

from cnequity.i18n import N_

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


def _repartition(dataset: str) -> Callable[..., dict]:
    """Rewrite *dataset* into the partitions its spec now names, one gated revision.

    Each new partition reads the rows of the old files that fall in it and is
    written whole; the old files leave with it. Rows do not change.
    """

    def run(config, *, apply: bool) -> dict:
        from contextlib import nullcontext
        from datetime import datetime, timezone

        from cnequity.storage.lake_write import planned_on
        from cnequity.storage.repairs.publish import PartitionRewrite
        from cnequity.storage.revisions import RevisionStore

        run_id = f"repartition-{dataset}-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
        store = RevisionStore(config.meta_root, config.curated_root, config.derived_root)
        report = {"dataset": dataset, "partitions": 0, "rows_changed": 0}
        with (
            planned_on(config) if apply else nullcontext(),
            PartitionRewrite(config, store, dataset, run_id=run_id, apply=apply) as rewrite,
        ):
            if rewrite.laid_out():
                return report
            for label in rewrite.labels():
                frame = rewrite.rows(label)
                if frame is None:
                    continue
                report["partitions"] += 1
                report["rows_changed"] += frame.height
                if apply:
                    rewrite.replace(label, frame)
            if apply:
                published = rewrite.publish({"reason": "repartition"})
                report["revision"] = published and published["revision"]
        return report

    return run


def _publish_delisting_evidence(config, *, apply: bool) -> dict:
    """Publish the delisting catalogue and identity observation from ``meta/`` into the lake."""
    from cnequity.storage.delisting_evidence import _evidence_frame, publish_delisting_evidence

    if not apply:
        return {"dataset": "delisting_evidence", "rows": _evidence_frame(config).height}
    return {"dataset": "delisting_evidence", **publish_delisting_evidence(config)}


#: In the order they are applied. The ones 0.25.x ran to bring an older lake
#: onto its catalog are gone with that upgrade (see
#: ``lake_record.BRIDGE_MIGRATIONS``): a lake that did not finish it is refused.
MIGRATIONS: tuple[Migration, ...] = (
    Migration(
        "trading-status-year-partitions",
        N_("Rewrite trading_status from one file per month into one file per year"),
        "0.28.0",
        _repartition("trading_status"),
    ),
    Migration(
        "delisting-evidence-in-lake",
        N_("Publish the delisting catalogue strict research profiles check into the lake"),
        "0.29.0",
        _publish_delisting_evidence,
    ),
)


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


def bind(config, migration: Migration):
    """*migration* as the core's upgrade runs it: on this lake, with its title."""
    from functools import partial

    from equitylake_core.upgrade import Migration as CoreMigration

    return CoreMigration(
        id=migration.id,
        title=migration.title,
        run=partial(migration.run, config),
        introduced_in=migration.introduced_in,
        optional=migration.optional,
    )


def format_migrations(config) -> tuple:
    """The core's format migrations for this lake (``equitylake_core.upgrade``)."""
    from cnequity.domain.core_registry import core_registry
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.upgrade import format_migrations as core_format

    return core_format(lake_root(config), core_registry())


def format_owed(config) -> list:
    """The core's format migrations this lake owes; each says so from the catalog itself."""
    from equitylake_core.upgrade import owed as owed_of

    return owed_of({}, format_migrations(config))


def all_owed(config) -> list:
    """Everything ``cne upgrade --apply`` would run, in order: the core's, then this release's."""
    return [*format_owed(config), *(bind(config, migration) for migration in owed(config))]


def record(config, migration: Migration, report: dict) -> None:
    """Note in ``lake.json`` that *migration* ran here, applied or found nothing to do."""
    record_migration(config, migration.id, report)
