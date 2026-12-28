"""Dated security-code continuity backed by issuer announcements.

Security codes are labels, not issuer identities.  Some vendors restate an
issuer's entire price history under its current code while others retain the
code that was live on each date.  Joining those feeds without a dated mapping
duplicates the issuer and can also turn a code change into a fictional sale.

The registry below contains only changes whose effective date and conversion
ratio are established by an archived primary-source announcement.  Adding an
entry therefore requires the same evidence fields; callers must not infer a
change from similar prices or names.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta

import polars as pl


@dataclass(frozen=True)
class SecurityIdentifierChange:
    predecessor: str
    successor: str
    effective_date: date
    share_ratio: float
    announcement_id: str
    announcement_url: str
    source_published_at: datetime
    document_sha256: str


IDENTIFIER_CHANGES: tuple[SecurityIdentifierChange, ...] = (
    SecurityIdentifierChange(
        predecessor="601313.SH",
        successor="601360.SH",
        effective_date=date(2018, 2, 28),
        share_ratio=1.0,
        announcement_id="1204419027",
        announcement_url="https://static.cninfo.com.cn/finalpage/2018-02-13/1204419027.PDF",
        source_published_at=datetime.fromisoformat("2018-02-12T16:00:00+00:00"),
        document_sha256="6850d636e45d61cfd4e97c6d46e2379b8af119816a42331156c78c7bb1029b6b",
    ),
    SecurityIdentifierChange(
        predecessor="000022.SZ",
        successor="001872.SZ",
        effective_date=date(2018, 12, 26),
        share_ratio=1.0,
        announcement_id="1205690369",
        announcement_url="https://static.cninfo.com.cn/finalpage/2018-12-26/1205690369.PDF",
        source_published_at=datetime.fromisoformat("2018-12-25T16:00:00+00:00"),
        document_sha256="bf406b1759dd7fda45cc46927e36316840b0b1152bb40677a7b52e11568d4350",
    ),
    SecurityIdentifierChange(
        predecessor="000043.SZ",
        successor="001914.SZ",
        effective_date=date(2019, 12, 16),
        share_ratio=1.0,
        announcement_id="1207164397",
        announcement_url="https://static.cninfo.com.cn/finalpage/2019-12-16/1207164397.PDF",
        source_published_at=datetime.fromisoformat("2019-12-15T16:00:00+00:00"),
        document_sha256="46160431c51df23c30b3be802eb140492255128fb166d103ed735a62f303ab05",
    ),
    SecurityIdentifierChange(
        predecessor="600849.SH",
        successor="601607.SH",
        effective_date=date(2010, 3, 5),
        share_ratio=1.0,
        announcement_id="57644871",
        announcement_url="https://static.cninfo.com.cn/finalpage/2010-03-03/57644871.PDF",
        source_published_at=datetime.fromisoformat("2010-03-02T22:35:00+00:00"),
        document_sha256="02c3aa51877e94c0ce25f16a3dc553fd3fc6d47c5b4124f1211a245186a084fe",
    ),
    SecurityIdentifierChange(
        predecessor="300114.SZ",
        successor="302132.SZ",
        effective_date=date(2025, 2, 17),
        share_ratio=1.0,
        announcement_id="1222544408",
        announcement_url="https://static.cninfo.com.cn/finalpage/2025-02-15/1222544408.PDF",
        source_published_at=datetime.fromisoformat("2025-02-14T16:00:00+00:00"),
        document_sha256="dd68049c48df826848f361fd9e7b23dd20b6805144a2e5bc36e54db638611488",
    ),
)


def identifier_changes() -> tuple[SecurityIdentifierChange, ...]:
    """Return the immutable, evidence-backed identifier-change registry."""

    return IDENTIFIER_CHANGES


def identifier_aliases(symbol: str) -> frozenset[str]:
    """Return every code in the same registered identifier chain."""

    aliases = {symbol}
    changed = True
    while changed:
        changed = False
        for event in IDENTIFIER_CHANGES:
            pair = {event.predecessor, event.successor}
            if aliases & pair and not pair <= aliases:
                aliases.update(pair)
                changed = True
    return frozenset(aliases)


def canonical_symbol(symbol: str, on_date: date) -> str:
    """Return the exchange code that was effective on *on_date*."""

    current = symbol
    for event in sorted(IDENTIFIER_CHANGES, key=lambda item: item.effective_date):
        if current in (event.predecessor, event.successor):
            current = event.successor if on_date >= event.effective_date else event.predecessor
    return current


def canonicalize_dated_identifiers(
    frame: pl.DataFrame,
    *,
    date_col: str,
    key_columns: list[str] | tuple[str, ...] | None = None,
) -> pl.DataFrame:
    """Put dated rows on their historically effective code and remove twins.

    When both a native historical row and a vendor-restated successor row are
    present for the same business key, the native row wins.  When only the
    restated row exists it is relabelled, preserving coverage without creating
    a second issuer.  The original source/provenance columns remain untouched.
    """

    if frame.is_empty() or "symbol" not in frame.columns or date_col not in frame.columns:
        return frame
    if frame.schema[date_col] != pl.Date:
        raise ValueError(f"{date_col} must be a Date column for identifier continuity")

    out = frame.with_columns(pl.col("symbol").alias("__identifier_original"))
    for event in sorted(IDENTIFIER_CHANGES, key=lambda item: item.effective_date):
        in_chain = pl.col("symbol").is_in([event.predecessor, event.successor])
        out = out.with_columns(
            pl.when(in_chain & (pl.col(date_col) < event.effective_date))
            .then(pl.lit(event.predecessor))
            .when(in_chain & (pl.col(date_col) >= event.effective_date))
            .then(pl.lit(event.successor))
            .otherwise(pl.col("symbol"))
            .alias("symbol")
        )

    keys = list(key_columns or ["symbol", date_col])
    missing = set(keys) - set(out.columns)
    if missing:
        raise ValueError(f"identifier continuity keys are missing: {sorted(missing)}")
    # Native historical identity sorts after a restated alias and therefore
    # survives ``unique(keep='last')``.  Stable input order resolves exact
    # duplicate rows from the same identity in the usual canonical layer.
    out = (
        out.with_columns(
            (pl.col("__identifier_original") == pl.col("symbol"))
            .cast(pl.Int8)
            .alias("__identifier_native")
        )
        .sort([*keys, "__identifier_native"])
        .unique(keys, keep="last", maintain_order=True)
        .drop("__identifier_original", "__identifier_native")
    )
    return out


def transitions_on(on_date: date) -> tuple[SecurityIdentifierChange, ...]:
    """Return identifier changes effective on one date."""

    return tuple(event for event in IDENTIFIER_CHANGES if event.effective_date == on_date)


# Only verified full-history restatements belong here. A dated transfer alone
# says nothing about whether a feed also carries the earlier bars. On
# 2026-12-28 every traded session stored under these former codes (17,661) was
# also stored under the current one, 17,644 of them at identical prices; the
# rest differ by vendor rounding.
_RESTATED_BARS = frozenset(
    {
        ("600849.SH", "601607.SH"),
        ("601313.SH", "601360.SH"),
        ("000022.SZ", "001872.SZ"),
        ("000043.SZ", "001914.SZ"),
        ("300114.SZ", "302132.SZ"),
    }
)
#: A former code's ``delist_date`` is its last session, or the day the new code
#: took over; a halt or a holiday can sit between the two (601313.SH: 14 days).
_HANDOVER = timedelta(days=31)


def restated_listings(instruments: pl.DataFrame) -> dict[str, str]:
    """Old listings fully represented by a successor listed no later."""
    if not {"symbol", "asset_type", "list_date", "delist_date"} <= set(instruments.columns):
        return {}
    represented = {}
    for event in IDENTIFIER_CHANGES:
        old, new = event.predecessor, event.successor
        if (old, new) not in _RESTATED_BARS or event.share_ratio != 1.0:
            continue
        pair = instruments.filter(pl.col("symbol").is_in([old, new]))
        if pair.height != 2 or pair["symbol"].n_unique() != 2:
            continue
        rows = {r["symbol"]: r for r in pair.iter_rows(named=True)}
        prior, current = rows[old], rows[new]
        if (
            prior["asset_type"] != "stock"
            or current["asset_type"] != "stock"
            or not prior["list_date"]
            or not current["list_date"]
            or current["list_date"] > prior["list_date"]
            or prior["list_date"] >= event.effective_date
            or not prior["delist_date"]
            or not event.effective_date - _HANDOVER <= prior["delist_date"] <= event.effective_date
            or (current["delist_date"] and current["delist_date"] <= event.effective_date)
            or current.get("prev_symbol") not in (None, "", old)
        ):
            continue
        if (
            "prev_symbol" in instruments.columns
            and instruments.filter(
                (pl.col("prev_symbol") == old) & (pl.col("symbol") != new)
            ).height
        ):
            continue
        represented[old] = new
    return represented


def daily_listing_series(instruments: pl.DataFrame) -> pl.DataFrame:
    """One demand per represented series. The successor itself remains required."""
    from cnequity.domain.bse_codes import listing_series

    instruments = listing_series(instruments)
    old = restated_listings(instruments)
    return instruments.filter(~pl.col("symbol").is_in(list(old))) if old else instruments


def former_codes() -> dict[str, str]:
    """Every former code this package can prove, and the code that replaced it."""
    from cnequity.domain.bse_codes import legacy_symbol_map

    return legacy_symbol_map() | {e.predecessor: e.successor for e in IDENTIFIER_CHANGES}


def drop_former_code_twins(frame: pl.DataFrame, *, date_col: str = "trade_date") -> pl.DataFrame:
    """One row a day for a company stored under both its former and its current code.

    Vendors serve a company's whole history under its current code, while the
    rows collected under the former one stay in the lake, so a cross-section
    of 2018 held 000043.SZ and 001914.SZ at the same prices. The current
    code's row stays, as for Beijing's renumbered companies: it carries the
    unbroken series. A former code's row with no twin that day stays too, so
    no session is lost and asking for a former code alone still answers.
    """
    codes = former_codes()
    former = frame.filter(pl.col("symbol").is_in(list(codes))).select("symbol", date_col)
    if former.is_empty():
        return frame
    current = frame.select(pl.col("symbol").alias("_current"), date_col)
    twins = former.with_columns(pl.col("symbol").replace_strict(codes).alias("_current")).join(
        current, on=["_current", date_col], how="semi"
    )
    if twins.is_empty():
        return frame
    return frame.join(twins, on=["symbol", date_col], how="anti", maintain_order="left")
