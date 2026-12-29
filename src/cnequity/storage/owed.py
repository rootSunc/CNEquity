"""Read the pending derivation records shared by publication checks and workers."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

logger = logging.getLogger(__name__)

OWED_DIR = Path("derivations") / "owed"

#: What changed upstream: bars realign factors and re-derive suspensions over
#: their changed months; actions refresh factors; a session decided by
#: rule refreshes the tables computed from bars on that day (spans of one day).
KINDS = ("daily_bars", "corporate_actions", "market_breadth", "industry_index")


@dataclass
class Owed:
    path: Path
    kind: str
    symbols: list[str]
    #: ``(first changed month, last changed month, window end)`` for bars.
    spans: list[tuple[date, date, date]] = field(default_factory=list)
    created_at: str = ""
    command: str = ""
    #: Set once the derivation ran to the end; the record is then removed.
    settled: bool = False


def directory(config) -> Path:
    return Path(config.meta_root) / OWED_DIR


def _read(path: Path) -> Owed | None:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return Owed(
            path=path,
            kind=str(raw["kind"]),
            symbols=[str(s) for s in raw["symbols"]],
            spans=[
                tuple(date.fromisoformat(part) for part in span)  # type: ignore[misc]
                for span in raw.get("spans") or []
            ],
            created_at=str(raw.get("created_at") or ""),
            command=str(raw.get("command") or ""),
        )
    except (OSError, ValueError, KeyError, TypeError) as exc:
        logger.warning("unreadable owed derivation %s: %s", path, exc)
        return None


def pending(config) -> list[Owed]:
    """Every owed derivation, oldest first, including ones whose owner still works."""
    folder = directory(config)
    if not folder.is_dir():
        return []
    found = [_read(path) for path in sorted(folder.glob("*.json"))]
    return [debt for debt in found if debt is not None and debt.kind in KINDS]
