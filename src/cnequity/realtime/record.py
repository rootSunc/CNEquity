"""``quote_snapshots``: intraday quotes recorded while the session runs, published after it.

``cne realtime record`` polls the configured scope (a watchlist, or every
A-share listing) every few seconds from the open to the close and appends the
quotes that changed to a spool under the data root, one Parquet file a poll.
Nothing reaches the lake during the day. The daily update's
``quote_snapshots`` step publishes each finished session's spool through the
normal staging and compact path and then deletes it.

A missed stretch cannot be fetched again: no vendor replays its quote page.
So only the latest session is owed. A session the recorder never ran, and the
stretches of a session it missed (it was down, the machine slept, no source
answered), are answered ``lost`` with the reason, which ``cne check`` reports
and ``cne sync`` does not chase. The stretches are read off the poll log the
recorder keeps beside its Parquet files.

The packaged timer (``cne schedule``) starts the recorder on trading days when
``[quote_snapshots] enabled = true``; the recorder holds a lock, so a second
start while one runs does nothing.
"""

from __future__ import annotations

import logging
import os
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from datetime import time as clock_time
from itertools import pairwise
from pathlib import Path

import polars as pl

from cnequity.domain.schemas import QUOTE_SNAPSHOTS_SCHEMA, data_version_for
from equitylake_core.files import replace_with_retry

logger = logging.getLogger(__name__)

DATASET = "quote_snapshots"
SHANGHAI = "Asia/Shanghai"
#: Seconds between polls when the config names none.
DEFAULT_INTERVAL = {"all": 60.0, "watchlist": 10.0}
#: Beijing time from which the session's quotes stop changing: the closing
#: auction's print lands a few seconds after 15:00 (15:00:02 on 2026-12-18),
#: so the recorder polls through the first closed minute and today's spool
#: counts as finished only after it.
SESSION_END = (15, 1)
LOST_NOTE = "the quote recorder did not run this session; no source replays a quote page"
#: The recorder ran and holds nothing: every poll failed, or none had a price.
NOTHING_NOTE = (
    "the quote recorder ran but got no quotes this session; no source replays a quote page"
)
#: When a session's quotes move: the opening auction's print to the lunch
#: break, and the afternoon to the end of the closing auction's print.
MOVING = (
    (clock_time(9, 25), clock_time(11, 30)),
    (clock_time(13, 0), clock_time(*SESSION_END)),
)
#: One line a poll in the session's spool: Beijing time, then the error if it failed.
POLL_LOG = "polls.log"
#: Stretches a note names before it only counts the rest.
_NAMED = 10


def spool_root(config) -> Path:
    return Path(config.data_root) / "spool" / DATASET


def interval_of(config) -> float:
    if config.quote_snapshots_interval is not None:
        return float(config.quote_snapshots_interval)
    return DEFAULT_INTERVAL.get(config.quote_snapshots_scope, 60.0)


#: What makes a quote new: a vendor restamps an unchanged quote with the time
#: it was asked (Tencent after the close: 16:14:53 on 2026-12-18), so the
#: stamp alone would record the lunch break and the evening poll after poll.
CHANGES = (
    "last", "volume", "amount",
    *(f"{side}{level}" for side in ("bid", "ask") for level in range(1, 6)),
    *(f"{side}_vol{level}" for side in ("bid", "ask") for level in range(1, 6)),
)  # fmt: skip


def snapshot_rows(frame: pl.DataFrame, seen: dict[str, tuple]) -> pl.DataFrame:
    """*frame*'s quotes in the stored columns, less those unchanged since recorded.

    A quote stamped on another day than its session (a halted stock's last
    quote) is not the session's. *seen* is updated with what is returned.
    """
    if not frame.height:
        return _empty()
    polled = pl.col("fetched_at").dt.convert_time_zone(SHANGHAI).dt.truncate("1s")
    stamped = pl.col("quote_time").dt.convert_time_zone(SHANGHAI)
    rows = (
        frame.filter(pl.col("last").is_not_null())
        .with_columns(quote_time=pl.coalesce(stamped, polled).dt.replace_time_zone(None))
        .filter(pl.col("quote_time").dt.date() == pl.col("session_date"))
        .rename({"session_date": "trade_date"})
    )
    if not rows.height:
        return _empty()
    held = [name for name in CHANGES if name in rows.columns]
    marks = list(zip(*(rows[name].to_list() for name in held), strict=True))
    fresh = [seen.get(symbol) != mark for symbol, mark in zip(rows["symbol"], marks, strict=True)]
    for symbol, mark, new in zip(rows["symbol"], marks, fresh, strict=True):
        if new:
            seen[symbol] = mark
    return _conform(rows.filter(pl.Series(fresh, dtype=pl.Boolean)))


def _conform(rows: pl.DataFrame) -> pl.DataFrame:
    rows = rows.with_columns(
        data_version=pl.lit(data_version_for(DATASET)),
        fetched_at=pl.col("fetched_at").dt.convert_time_zone("UTC"),
    )
    return rows.select(
        [
            (
                pl.col(name).cast(dtype)
                if name in rows.columns
                else pl.lit(None, dtype=dtype).alias(name)
            )
            for name, dtype in QUOTE_SNAPSHOTS_SCHEMA.items()
        ]
    )


def _empty() -> pl.DataFrame:
    return pl.DataFrame(schema=QUOTE_SNAPSHOTS_SCHEMA)


def _write_chunk(root: Path, rows: pl.DataFrame) -> Path:
    day = rows["trade_date"][0]
    folder = root / day.isoformat()
    folder.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%H%M%S%f")
    path = folder / f"{stamp}-{os.getpid()}.parquet"
    partial = path.with_suffix(".tmp")
    rows.write_parquet(partial)
    replace_with_retry(partial, path)
    return path


def _log_poll(root: Path, day: date, at: datetime, error: str = "") -> None:
    folder = root / day.isoformat()
    folder.mkdir(parents=True, exist_ok=True)
    stamp = at.astimezone(_beijing()).replace(tzinfo=None).isoformat(timespec="seconds")
    with open(folder / POLL_LOG, "a", encoding="utf-8") as out:
        out.write(f"{stamp}\t{' '.join(error.split())[:200]}\n")


def record(
    config,
    *,
    client=None,
    rounds: int | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> dict:
    """Poll the configured scope until the session is over; returns what was written.

    *rounds* caps the polls (for ``--once`` and tests). Raises
    ``LockUnavailable`` when another recorder holds the spool.
    """
    from equitylake_core.lock import LockLevel, exclusive_lock

    if not config.quote_snapshots_enabled:
        raise ValueError("[quote_snapshots] enabled = false; nothing to record")
    root = spool_root(config)
    root.mkdir(parents=True, exist_ok=True)
    with exclusive_lock(root / "recorder.lock", blocking=False, level=LockLevel.JOB):
        return _record(config, root, client=client, rounds=rounds, sleep=sleep, clock=clock)


def _record(config, root: Path, *, client, rounds, sleep, clock) -> dict:
    from cnequity.realtime.market import session_at
    from equitylake_core.realtime import RealtimeUnavailable

    if client is None:
        from cnequity.realtime import Client

        client = Client(config)
    whole = config.quote_snapshots_scope == "all"
    symbols = list(config.quote_snapshots_symbols)
    pause = interval_of(config)
    seen: dict[str, tuple] = {}
    report = {"polls": 0, "rows": 0, "files": 0, "failures": 0, "state": None}
    while rounds is None or report["polls"] < rounds:
        report["polls"] += 1
        try:
            result = (
                client.market_with_receipt(board="all", depth=True)
                if whole
                else client.quote_with_receipt(symbols, depth=True)
            )
        except RealtimeUnavailable as exc:
            report["failures"] += 1
            logger.warning("quote recorder: no source answered: %s", exc)
            asked = clock()
            session = session_at(asked)
            if session.state not in ("non_trading_day", "pre_open"):
                _log_poll(root, session.date, asked, str(exc))
            sleep(pause)
            continue
        session = result.receipt.session
        report["state"] = session.state
        if session.state == "non_trading_day":
            break
        if session.state != "pre_open":
            _log_poll(root, session.date, result.receipt.asked_at)
            rows = snapshot_rows(result.frame, seen)
            if rows.height:
                _write_chunk(root, rows)
                report["rows"] += rows.height
                report["files"] += 1
        if session.state == "closed" and _settled(result.receipt.asked_at, session.date):
            break
        sleep(pause)
    return report


def _settled(asked_at: datetime, day: date) -> bool:
    """Whether the closing auction's print is in by *asked_at*."""
    beijing = asked_at.astimezone(_beijing())
    return beijing.date() > day or (beijing.hour, beijing.minute) >= SESSION_END


# --- publishing ---------------------------------------------------------------


def finished_days(config, trade_date: date, now: datetime | None = None) -> list[date]:
    """Spooled sessions up to *trade_date* that are over and can be published."""
    root = spool_root(config)
    if not root.exists():
        return []
    beijing = (now or datetime.now(UTC)).astimezone(_beijing())
    days = []
    for folder in root.iterdir():
        try:
            day = date.fromisoformat(folder.name)
        except ValueError:
            continue
        if day > trade_date or not folder.is_dir():
            continue
        if day == beijing.date() and (beijing.hour, beijing.minute) < SESSION_END:
            continue
        days.append(day)
    return sorted(days)


def _beijing():
    from datetime import timezone

    return timezone(timedelta(hours=8))


def spooled(config, day: date) -> pl.DataFrame:
    files = sorted((spool_root(config) / day.isoformat()).glob("*.parquet"))
    if not files:
        return _empty()
    frame = pl.concat([pl.read_parquet(path) for path in files], how="vertical_relaxed")
    return frame.unique(
        ["symbol", "trade_date", "quote_time"], keep="last", maintain_order=True
    ).sort("symbol", "quote_time")


@dataclass(frozen=True)
class Missed:
    """A stretch of a session with no answered poll, and how many polls failed in it."""

    start: datetime
    end: datetime
    failed: int

    def __str__(self) -> str:
        why = f"{self.failed} polls failed" if self.failed else "not polled"
        return f"{self.start:%H:%M}-{self.end:%H:%M} ({why})"


def missed(config, day: date) -> list[Missed] | None:
    """The stretches of *day*'s session the recorder has no quotes for; ``None``: no poll log.

    Longer than three intervals, and than a minute: one slow or failed poll
    is not a hole in a record of session totals.
    """
    path = spool_root(config) / day.isoformat() / POLL_LOG
    if not path.is_file():
        return None
    answered: list[datetime] = []
    failed: list[datetime] = []
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        stamp, _tab, error = line.partition("\t")
        try:
            at = datetime.fromisoformat(stamp)
        except ValueError:  # a line cut short when the machine went down
            continue
        (failed if error else answered).append(at)
    allowed = timedelta(seconds=max(3 * interval_of(config), 60.0))
    found = []
    for opens, closes in MOVING:
        first, last = datetime.combine(day, opens), datetime.combine(day, closes)
        marks = [first, *sorted(at for at in answered if first <= at <= last), last]
        for start, end in pairwise(marks):
            if end - start > allowed:
                found.append(Missed(start, end, sum(start <= at <= end for at in failed)))
    return found


def missed_note(stretches: list[Missed]) -> str:
    """Why part of a session is lost, for the coverage ledger."""
    named = ", ".join(str(item) for item in stretches[:_NAMED])
    if len(stretches) > _NAMED:
        named += f" and {len(stretches) - _NAMED} more"
    minutes = round(sum((item.end - item.start).total_seconds() for item in stretches) / 60)
    return (
        f"the quote recorder missed {minutes} min of this session: {named}; "
        "the rest is recorded, and no source replays a quote page"
    )


# --- the timer ----------------------------------------------------------------


def should_start(config, now: datetime | None = None) -> bool:
    """Whether the packaged timer should start a recorder now.

    On a day the exchange may open, from 09:14 to 15:00 Beijing time, when
    the capture is enabled and no recorder holds the spool's lock.
    """
    from cnequity.domain.holidays_cn import exchange_may_open

    if not getattr(config, "quote_snapshots_enabled", False):
        return False
    beijing = (now or datetime.now(UTC)).astimezone(_beijing())
    if not exchange_may_open(beijing.date()):
        return False
    if not (9, 14) <= (beijing.hour, beijing.minute) < (15, 0):
        return False
    return not _locked(spool_root(config) / "recorder.lock")


def _locked(path: Path) -> bool:
    from equitylake_core.lock import LockLevel, LockUnavailable, exclusive_lock

    if not path.exists():
        return False
    try:
        with exclusive_lock(path, blocking=False, level=LockLevel.JOB):
            return False
    except LockUnavailable:
        return True


def start_detached(config) -> int:
    """Start ``cne realtime record`` in its own session; returns its pid."""
    import subprocess
    import sys

    log = spool_root(config) / "recorder.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    command = [sys.executable, "-m", "cnequity", "realtime", "record"]
    if config.config_path is not None:
        command += ["--config", str(config.config_path)]
    with open(log, "ab") as out:
        process = subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=out,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    return process.pid
