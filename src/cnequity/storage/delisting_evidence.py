"""The delisting step's working files, and their published copy in the lake.

The step keeps its catalogue (``meta/source_cache/delisted_catalog.json``)
and Baostock's identity observation as files it rewrites while it works.
Whenever either is settled it publishes both as ``delisting_evidence``, the
table every other reader, the strict profiles' survivorship gate first, reads.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl

from cnequity.config import Config

_CATALOG_FILE = "delisted_catalog.json"
_IDENTITY_CLAIM = "delisted_security_identity"
_IDENTITY_EVIDENCE_VERSION = 1


def catalog_path(config: Config) -> Path:
    from cnequity.meta_layout import SOURCE_CACHE

    return config.meta_root / SOURCE_CACHE / _CATALOG_FILE


EVIDENCE_DATASET = "delisting_evidence"


def read_catalog(config: Config) -> dict:
    """The delisting step's working catalogue; only its writer reads this.

    Every other reader takes the published copy
    (``quality.delisted_coverage.published_catalog``),
    which a pinned snapshot holds as it was.
    """
    path = catalog_path(config)
    if not path.exists():
        return {"delisted": {}, "never_issued": [], "version": 1}
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload.setdefault("delisted", {})
    payload.setdefault("never_issued", [])
    return payload


def _identity_evidence_path(config: Config) -> Path:
    return (
        config.meta_root
        / "quality"
        / "evidence"
        / _IDENTITY_CLAIM
        / f"baostock-v{_IDENTITY_EVIDENCE_VERSION}.json"
    )


def identity_payload(config: Config) -> dict | None:
    """The delisting step's complete Baostock identity observation, or ``None``."""
    try:
        payload = json.loads(_identity_evidence_path(config).read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return None
    if (
        payload.get("claim") != _IDENTITY_CLAIM
        or payload.get("evidence_version") != _IDENTITY_EVIDENCE_VERSION
        or payload.get("status") != "complete"
        or payload.get("source") != "baostock.query_stock_basic"
    ):
        return None
    return payload


def _evidence_frame(config: Config) -> pl.DataFrame:
    """The working catalogue and the identity observation as ``delisting_evidence`` rows."""
    from cnequity.domain.schemas import DELISTING_EVIDENCE_SCHEMA

    catalog = read_catalog(config)
    rows: list[dict] = [
        {
            "symbol": symbol,
            "status": "delisted",
            "source": "sina",
            "last_traded_date": date.fromisoformat(value),
        }
        for symbol, value in catalog["delisted"].items()
    ]
    rows += [
        {"symbol": symbol, "status": "never_issued", "source": "sina"}
        for symbol in catalog["never_issued"]
    ]
    identity = identity_payload(config)
    if identity is not None:
        listed = identity.get("listing_dates", {})
        rows += [
            {
                "symbol": symbol,
                "status": "delisted",
                "source": "baostock",
                "list_date": date.fromisoformat(listed[symbol]) if symbol in listed else None,
                "delist_date": date.fromisoformat(value),
            }
            for symbol, value in identity.get("delisted_symbols", {}).items()
        ]
    columns = {k: v for k, v in DELISTING_EVIDENCE_SCHEMA.items() if k != "fetched_at"}
    return (
        pl.DataFrame(rows, schema=columns)
        .with_columns(pl.lit("v1").alias("data_version"))
        .unique(subset=["symbol", "source"], keep="last", maintain_order=True)
        .sort("source", "symbol")
    )


def publish_delisting_evidence(config: Config, run_id: str | None = None) -> dict:
    """Publish the working catalogue and identity observation as ``delisting_evidence``.

    The strict profiles' survivorship gate reads the published table, so a
    pinned snapshot keeps the verdict it gave. A row that did not change
    keeps its ``fetched_at``; nothing changed, nothing is published.
    """
    from cnequity.domain.contracts import data_contract_fingerprint, dataset_contract
    from cnequity.storage.lake_write import DatasetPublish, LakeWrite

    incoming = _evidence_frame(config)
    run_id = run_id or f"delisting-evidence-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
    terms = ["status", "last_traded_date", "list_date", "delist_date"]
    contract = dataset_contract(EVIDENCE_DATASET)
    with LakeWrite(config, run_id) as write:
        checkout = write.checkout(EVIDENCE_DATASET)
        current = checkout.rows("")
        if current is None or current.is_empty():
            current = pl.DataFrame(
                schema={**incoming.schema, "fetched_at": pl.Datetime("us", "UTC")}
            )
        kept = current.select("symbol", "source", *terms, pl.col("fetched_at").alias("_was"))
        merged = (
            incoming.join(kept, on=["symbol", "source", *terms], how="left", nulls_equal=True)
            .with_columns(
                pl.col("_was")
                .fill_null(pl.lit(datetime.now(timezone.utc)).dt.cast_time_unit("us"))
                .dt.convert_time_zone("UTC")
                .alias("fetched_at")
            )
            .drop("_was")
            .select(
                current.columns if not current.is_empty() else [*incoming.columns, "fetched_at"]
            )
        )
        unchanged = merged.height == current.height and merged.sort("source", "symbol").equals(
            current.select(merged.columns).sort("source", "symbol")
        )
        if unchanged:
            return {"rows": merged.height, "published": False}
        checkout.rewrite("", merged)
        write.publish(
            {
                EVIDENCE_DATASET: DatasetPublish(
                    int(contract["schema_version"]), data_contract_fingerprint(EVIDENCE_DATASET)
                )
            },
            message=f"{EVIDENCE_DATASET} from run {run_id}",
        )
    return {"rows": merged.height, "published": True}
