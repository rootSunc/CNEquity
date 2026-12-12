"""Industry identities are system + version + code; Shenwan ↔ EastMoney evidence is same-day only."""

from datetime import date, datetime, timezone

import duckdb
import polars as pl

from cnequity.config import Config
from cnequity.domain.industry_views import SW_2021_FROM, crosswalk_sql, taxonomy_sql
from cnequity.domain.schemas import DATASET_SCHEMAS
from cnequity.query.views import ensure_duckdb_views

DAY = date(2026, 10, 30)
FETCHED = datetime(2026, 10, 31, tzinfo=timezone.utc)


def _row(symbol, day, chain, *, system, version="v2"):
    (l1, n1), (l2, n2), (l3, n3) = chain
    return {
        "symbol": symbol,
        "classification_system": system,
        "industry_code": l3,
        "industry_name": n3 or l3,
        "l1_code": l1,
        "l1_name": n1,
        "l2_code": l2,
        "l2_name": n2,
        "l3_code": l3,
        "l3_name": n3,
        "as_of_date": day,
        "source": system,
        "data_version": version,
        "fetched_at": FETCHED,
    }


def _sw(l3):
    return ((l3[:2] + "0000", None), (l3[:4] + "00", None), (l3, None))


SW_BANK = _sw("480101")
SW_BANK_B = _sw("480102")
SW_FOOD = _sw("340501")
EM_BANK = (("475", "银行"), ("1283", "银行Ⅱ"), ("1610", "银行Ⅲ"))
EM_FOOD = (("438", "食品饮料"), ("1277", "白酒Ⅱ"), ("1575", "白酒Ⅲ"))

BANKS = [f"6000{i:02d}.SH" for i in range(20)]
FOOD = [f"6005{i:02d}.SH" for i in range(10)]


def _frame(rows):
    return pl.DataFrame(rows, schema=DATASET_SCHEMAS["industry_members"])


def _members(day=DAY, *, em_version="v2"):
    rows = []
    for i, s in enumerate(BANKS):
        # Shenwan splits the banks in two at level 3; EastMoney keeps one board.
        rows.append(_row(s, day, SW_BANK if i < 10 else SW_BANK_B, system="sw"))
        rows.append(_row(s, day, EM_BANK, system="eastmoney", version=em_version))
    for s in FOOD:
        rows.append(_row(s, day, SW_FOOD, system="sw"))
        rows.append(_row(s, day, EM_FOOD, system="eastmoney", version=em_version))
    # A stock only Shenwan has classified yet is not disagreement.
    rows.append(_row("600999.SH", day, SW_FOOD, system="sw"))
    return _frame(rows)


def _run(sql, members: pl.DataFrame) -> pl.DataFrame:
    with duckdb.connect() as con:
        con.register("industry_members", members.to_arrow())
        return con.sql(sql(lambda _view: set(members.columns))).pl()


def test_a_reused_shenwan_code_is_two_identities():
    before, after = date(2021, 6, 30), SW_2021_FROM
    table = _run(
        taxonomy_sql,
        _frame([_row("600000.SH", d, SW_BANK, system="sw") for d in (before, after)]),
    )
    leaf = table.filter(pl.col("level") == 3)
    assert leaf["industry_id"].to_list() == ["sw:2014:480101", "sw:2021:480101"]
    assert leaf["last_seen"].to_list() == [before, after]
    parents = dict(zip(table["industry_id"], table["parent_id"], strict=True))
    assert parents["sw:2021:480101"] == "sw:2021:480100"


def test_eastmoney_boards_keep_their_names_parents_and_sizes():
    chain = (("157", "食品饮料"), ("257", "白酒Ⅱ"), ("575", "白酒Ⅲ"))
    table = _run(
        taxonomy_sql,
        _frame([_row(s, DAY, chain, system="eastmoney") for s in ("600519.SH", "000858.SZ")]),
    )
    by = {r["industry_id"]: r for r in table.iter_rows(named=True)}
    assert by["eastmoney:board:575"]["name"] == "白酒Ⅲ"
    assert by["eastmoney:board:575"]["parent_id"] == "eastmoney:board:257"
    assert by["eastmoney:board:157"]["parent_id"] is None
    assert by["eastmoney:board:575"]["max_members"] == 2
    # Shenwan publishes no names; none are invented.
    sw = _run(taxonomy_sql, _frame([_row("600000.SH", DAY, SW_BANK, system="sw")]))
    assert sw["name"].null_count() == sw.height


def _pairs(table, level):
    rows = table.filter(pl.col("level") == level)
    return {(r["left_id"], r["right_id"]): r for r in rows.iter_rows(named=True)}


def test_equivalent_and_contained_industries_per_level():
    table = _run(crosswalk_sql, _members())
    l1 = _pairs(table, 1)
    assert l1[("sw:2021:480000", "eastmoney:board:475")]["relation"] == "equivalent"
    assert l1[("sw:2021:480000", "eastmoney:board:475")]["right_name"] == "银行"
    # 600999.SH is Shenwan-only that day, so food still matches exactly.
    food = l1[("sw:2021:340000", "eastmoney:board:438")]
    assert (food["left_members"], food["jaccard"]) == (10, 1.0)
    l3 = _pairs(table, 3)
    half = l3[("sw:2021:480101", "eastmoney:board:1610")]
    assert half["relation"] == "left_within_right"
    assert (half["overlap"], half["left_members"], half["right_members"]) == (10, 10, 20)
    assert half["best_for_left"] and half["best_for_right"]
    # No pair is drawn between unrelated industries.
    assert ("sw:2021:480101", "eastmoney:board:1575") not in l3


def test_only_days_with_full_eastmoney_snapshots_are_evidence():
    old = _members(date(2026, 9, 30), em_version="v1")
    both = pl.concat([old, _members()])
    assert _run(crosswalk_sql, both)["evidence_date"].unique().to_list() == [DAY]
    sw_only = both.filter(pl.col("classification_system") == "sw")
    assert _run(crosswalk_sql, sw_only).is_empty()


def test_the_lake_views_read_the_published_members(tmp_path):
    from tests.catalog_seed import publish_folders

    cfg = Config(data_root=tmp_path / "lake")
    for (day,), part in (
        pl.concat([_members(date(2026, 9, 30)), _members()])
        .partition_by("as_of_date", as_dict=True)
        .items()
    ):
        root = cfg.curated_root / "industry_members" / f"as_of_date={day}"
        root.mkdir(parents=True)
        part.write_parquet(root / "part.parquet")
    publish_folders(cfg)
    with duckdb.connect(str(ensure_duckdb_views(cfg))) as con:
        dates = con.execute(
            "SELECT DISTINCT evidence_date FROM industry_crosswalk ORDER BY 1"
        ).fetchall()
        leaf = con.execute(
            "SELECT industry_id, first_seen, last_seen, snapshots FROM industry_taxonomy "
            "WHERE industry_id = 'sw:2021:480101'"
        ).fetchall()
    assert dates == [(date(2026, 9, 30),), (DAY,)]
    assert leaf == [("sw:2021:480101", date(2026, 9, 30), DAY, 2)]


def test_a_lake_without_members_has_empty_views(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")
    with duckdb.connect(str(ensure_duckdb_views(cfg))) as con:
        for view in ("industry_taxonomy", "industry_crosswalk"):
            assert con.execute(f"SELECT count(*) FROM {view}").fetchone() == (0,)
