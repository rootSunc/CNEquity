"""Drop published futures and option rows a session's latest full read no longer lists.

A session's rows are published by key: a later read replaces the rows it
carries and leaves the rest. A row the source gave once and no longer gives
stays published, and its session receipt (the latest full read) never matches
again, so the session stays owed. Sina's DCE quote read after the night session
opened left three: BZ2611 and RR2706 on 2026-11-06 and BZ2708 on 2026-12-18,
all of them the next session's night trading.

A row is dropped only when the session then matches its receipt exactly:
every listed row is published and identical. Anything else (a listed row
missing, a value that differs) is left for a fetch. The dropped rows are
archived under ``meta/repairs/removed``, and the receipts settle.
"""

from __future__ import annotations

from datetime import date

import polars as pl

from cnequity.storage.derivative_evidence import RECEIPT_DATASETS

#: Rows listed per session in a report; the count is always whole.
_SAMPLE = 20


def drop_unlisted_session_rows(
    config, dataset: str, start: date | None = None, end: date | None = None, *, apply: bool
) -> dict:
    """Report, and with *apply* drop, *dataset*'s published rows its receipts no longer list."""
    if dataset not in RECEIPT_DATASETS:
        raise ValueError(f"{dataset}: only {', '.join(RECEIPT_DATASETS)} keep session receipts")
    from cnequity.storage.lake_write import planned_on

    with planned_on(config):
        sessions = _unlisted(config, dataset, start, end)
        report = {
            "dataset": dataset,
            "apply": apply,
            "sessions": [
                {
                    "date": day.isoformat(),
                    "exchange": exchange,
                    "rows": len(symbols),
                    "symbols": sorted(symbols)[:_SAMPLE],
                }
                for (day, exchange), symbols in sessions.items()
            ],
            "rows": sum(len(symbols) for symbols in sessions.values()),
        }
        if not apply or not sessions:
            return report
        from cnequity.storage.derivative_evidence import confirm_receipts
        from cnequity.storage.repairs.publish import publish_repair
        from cnequity.storage.revisions import RevisionStore

        drop = pl.DataFrame(
            [
                {"trade_date": day, "symbol": symbol}
                for (day, _exchange), symbols in sessions.items()
                for symbol in symbols
            ],
            schema={"trade_date": pl.Date, "symbol": pl.String},
        )

        def keep(frame: pl.DataFrame) -> pl.DataFrame:
            gone = frame.join(drop, on=["trade_date", "symbol"], how="semi")
            return (
                frame
                if gone.is_empty()
                else frame.join(drop, on=["trade_date", "symbol"], how="anti")
            )

        store = RevisionStore(config.meta_root, config.curated_root, config.derived_root)
        published = publish_repair(
            config,
            store,
            dataset,
            keep=keep,
            reason="session_rows",
            metadata={"sessions": len(sessions)},
        )
    confirm_receipts(config, dataset)
    return {**report, **published}


def _unlisted(config, dataset: str, start: date | None, end: date | None) -> dict:
    """``{(day, exchange): symbols}`` whose dropping makes the session match its receipt."""
    from cnequity.storage.derivative_evidence import (
        _committed_frames,
        _pending,
        session_matches,
    )

    pending = [
        (path, receipt)
        for path, receipt in _pending(config, dataset, end or date.max)
        if receipt.get("state") == "captured"
        and receipt.get("symbols")
        and (start is None or date.fromisoformat(path.parent.name) >= start)
    ]
    frames = _committed_frames(
        config, dataset, sorted({date.fromisoformat(p.parent.name) for p, _ in pending})
    )
    found = {}
    for path, receipt in pending:
        day, exchange = date.fromisoformat(path.parent.name), path.stem
        frame = frames.get((day, exchange), pl.DataFrame())
        if frame.is_empty():
            continue
        listed = pl.col("symbol").is_in(receipt["symbols"])
        extra = set(frame.filter(~listed)["symbol"])
        if extra and session_matches(config, dataset, day, exchange, frame.filter(listed)):
            found[(day, exchange)] = extra
    return found
