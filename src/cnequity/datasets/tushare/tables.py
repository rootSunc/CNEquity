"""Tushare endpoints, declared: one entry per dataset, one reader for all.

An entry says which endpoint a dataset comes from, what each stored column is
read from (units included), which columns a row must have, and which of two
rows with the same key wins. Column types are the dataset's own
(``DATASET_SCHEMAS``). Requests, paging and refusals are ``sources.tushare``'s;
without a token nothing is sent.

Tushare amounts mostly arrive in 万元 and volumes in lots; both are stored in
base units (yuan, shares, bonds). Beijing stocks listed under their pre-2024
codes are stored under the current 920xxx code.

What does not fit an entry keeps its own module: ``broker_forecasts``
(identity is a hash of the raw row), ``convertible_bonds`` (two endpoints
joined), ``etf_options`` (bars joined to contracts) and ``st_history``.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import date

import polars as pl

from cnequity.domain.bse_codes import legacy_symbol_map
from cnequity.domain.futures_products import PRODUCTS
from cnequity.domain.schemas import DATASET_SCHEMAS
from cnequity.sources.tushare import SOURCE, TushareClient

__all__ = [
    "SEGMENT_TYPES",
    "SOURCE",
    "ST_NAME_PATTERN",
    "TABLES",
    "contract_symbol",
    "fetch",
    "normalize",
    "repeated_page",
]

_PROVENANCE = {"source", "data_version", "fetched_at"}
_TEN_THOUSAND = 10_000.0


@dataclass(frozen=True)
class Call:
    """One endpoint read for a table, and what only its rows carry."""

    api: str
    params: Mapping[str, str] = field(default_factory=dict)
    columns: Mapping[str, pl.Expr] = field(default_factory=dict)


@dataclass(frozen=True)
class Table:
    """One dataset read from one endpoint, or from a few with the same fields."""

    calls: tuple[Call, ...]
    columns: Mapping[str, pl.Expr]
    #: Columns a stored row must have.
    need: tuple[str, ...]
    #: One row is kept per key; empty means only exact repeats are dropped.
    key: tuple[str, ...] = ()
    #: The last row of a key wins, after sorting by ``prefer`` (a source expression).
    keep_first: bool = False
    prefer: pl.Expr | None = None
    #: A condition on the stored columns.
    where: pl.Expr | None = None
    #: The id column, for a source without a natural key: a hash of the key.
    id: str = ""
    #: The parameter one fetch is asked by; empty reads the whole endpoint.
    by: str = "trade_date"
    fields: str = ""
    page_size: int = 2000
    #: Source columns some endpoints leave out; read as null.
    optional: tuple[str, ...] = ()
    #: Adds source columns that need the asked day.
    prepare: Callable[[pl.DataFrame, date], pl.DataFrame] | None = None
    #: Refuse an answer whose later page repeats earlier ones.
    whole_pages: bool = False


# --- how a source column is read ------------------------------------------------------


def _raw(column: str) -> pl.Expr:
    return pl.col(column).cast(pl.Utf8)


def _text(column: str, *blanks: str) -> pl.Expr:
    """Source text, stripped; blank (or one of *blanks*) is null."""
    value = _raw(column).str.strip_chars()
    return pl.when(value.is_in(["", *blanks])).then(None).otherwise(value)


def _day(column: str) -> pl.Expr:
    return _raw(column).str.replace_all("-", "").str.strptime(pl.Date, "%Y%m%d", strict=False)


def _num(column: str, scale: float = 1.0) -> pl.Expr:
    value = pl.col(column).cast(pl.Float64, strict=False)
    return value if scale == 1.0 else value * scale


def _int(column: str) -> pl.Expr:
    return _num(column).round(0).cast(pl.Int64)


def _word(column: str, words: Mapping[str, str]) -> pl.Expr:
    """The lake's word for a source value; an unknown one is null, never a guess."""
    return _raw(column).replace_strict(dict(words), default=None, return_dtype=pl.Utf8)


def _nums(*columns: str, scale: float = 1.0) -> dict[str, pl.Expr]:
    return {column: _num(column, scale) for column in columns}


def _clock(column: str) -> pl.Expr:
    """``93142`` → ``09:31:42``; anything not five or six digits is null."""
    digits = _raw(column).str.strip_chars().str.replace(r"\.0$", "")
    padded = digits.str.zfill(6)
    clock = pl.concat_str(
        [padded.str.slice(0, 2), padded.str.slice(2, 2), padded.str.slice(4, 2)], separator=":"
    )
    return pl.when(digits.str.contains(r"^\d{5,6}$")).then(clock)


_SYMBOL = _text("ts_code").replace(legacy_symbol_map())
_TRADE_DATE = {"trade_date": _day("trade_date")}
_SYMBOL_DAY = {"symbol": _SYMBOL, **_TRADE_DATE}
_DAILY_KEY = ("symbol", "trade_date")


def _daily(api: str, columns: Mapping[str, pl.Expr], **more) -> Table:
    """One row per stock and session."""
    return Table((Call(api),), {**_SYMBOL_DAY, **columns}, need=_DAILY_KEY, key=_DAILY_KEY, **more)


# --- vendor words ---------------------------------------------------------------------

#: ``fina_mainbz_vip`` ``type`` → stored ``segment_type``.
SEGMENT_TYPES = {"P": "product", "D": "region", "I": "industry"}

#: ``ST``, ``*ST``, and the 2005–2007 share-reform forms ``SST``, ``S*ST``,
#: ``GST``, ``G*ST``. ``PT`` (particular transfer, before 2002) is not ST.
ST_NAME_PATTERN = r"^[GS]?\*?ST"

# i18n-ignore-start: source values
_NOT_GIVEN = "--"
_FORECAST_TYPES = {
    "预增": "increase",
    "略增": "slight_increase",
    "续盈": "continued_profit",
    "扭亏": "turnaround",
    "预减": "decrease",
    "略减": "slight_decrease",
    "首亏": "first_loss",
    "续亏": "continued_loss",
    "减亏": "loss_narrowed",
    "增亏": "loss_widened",
    "不确定": "uncertain",
    "其他": "other",
}
_REPURCHASE_STAGES = {
    "预案": "plan",
    "股东大会通过": "approved",
    "实施": "in_progress",
    "完成": "completed",
    "停止": "stopped",
}
_CALL_TYPES = {"强赎": "forced", "到赎": "maturity"}
_CALL_STAGES = {
    "已满足强赎条件": "condition_met",
    "公告提示强赎": "reminder",
    "公告实施强赎": "calling",
    "公告不强赎": "not_calling",
    "公告到期赎回": "maturity_redemption",
}
_BOARD_TYPES = {"行业": "industry", "概念": "concept", "地域": "region"}
_THS_LISTS = {
    "热股": "stock",
    "ETF": "etf",
    "可转债": "convertible_bond",
    "热基": "fund",
    "港股": "hk_stock",
    "美股": "us_stock",
    "概念板块": "concept_board",
    "行业板块": "industry_board",
}
_EASTMONEY_LISTS = {
    "A股市场": "stock",
    "ETF基金": "etf",
    "港股市场": "hk_stock",
    "美股市场": "us_stock",
}
# i18n-ignore-end


# --- futures contract codes -----------------------------------------------------------

_FUTURES_EXCHANGE = {spec.product.upper(): spec.exchange for spec in PRODUCTS}
_FUTURES_CODE = re.compile(r"^(?:[^A-Z]*?)([A-Z]+?)(ACTV)?(\d{3,4})?$")


def contract_symbol(code: str, trade_date: date) -> tuple[str, str, str, str] | None:
    """``(exchange, product, symbol, level)`` for one ``fut_holding`` code, or ``None``.

    Besides contracts the source sends product rows: exchange category totals
    under the bare code, SHFE's 2015-03..2016-12 ``<product>ACTV`` sums, and
    CZCE's ``<中文名><product>`` rankings. Three-digit CZCE codes are widened
    from the trade date.

    >>> contract_symbol("ag2606", date(2026, 1, 5))
    ('SHF', 'AG', 'AG2606.SHF', 'contract')
    >>> contract_symbol("棉花CF", date(2024, 6, 5))
    ('CZC', 'CF', 'CF.CZC', 'product')
    """
    match = _FUTURES_CODE.match(code.strip().upper())
    if match is None:
        return None
    product, _active, digits = match.groups()
    product = {"PTA": "TA"}.get(product, product)
    exchange = _FUTURES_EXCHANGE.get(product)
    if exchange is None:
        return None
    if digits is None:
        return exchange, product, f"{product}.{exchange}", "product"
    if len(digits) == 3:
        year = trade_date.year // 10 * 10 + int(digits[0])
        if year < trade_date.year:
            year += 10
        digits = f"{year % 100:02d}{digits[1:]}"
    return exchange, product, f"{product}{digits}.{exchange}", "contract"


def _with_contracts(frame: pl.DataFrame, day: date) -> pl.DataFrame:
    """The rows whose code is a known contract or product, with what the code says."""
    frame = frame.with_columns(_raw("symbol"))
    codes = frame["symbol"].drop_nulls().unique().to_list()
    known = [(code, *mapped) for code in codes if (mapped := contract_symbol(code, day))]
    names = ["symbol", "lake_exchange", "lake_product", "lake_symbol", "lake_level"]
    return frame.join(
        pl.DataFrame(known, schema=dict.fromkeys(names, pl.Utf8), orient="row"),
        on="symbol",
        how="inner",
    ).with_columns(pl.lit(day).alias("lake_day"))


# --- the tables -----------------------------------------------------------------------

_COSTS = ("cost_5pct", "cost_15pct", "cost_50pct", "cost_85pct", "cost_95pct")
_FLOW_NETS = {
    "main_net_inflow": "net_amount",
    "super_large_net_inflow": "buy_elg_amount",
    "large_net_inflow": "buy_lg_amount",
    "medium_net_inflow": "buy_md_amount",
    "small_net_inflow": "buy_sm_amount",
}
_ORDER_SIZES = {"sm": "small", "md": "medium", "lg": "large", "elg": "xlarge"}
_ORDER_FLOWS = {
    f"{side}_{size}_{measure}": (f"{side}_{code}_{short}", scale)
    for code, size in _ORDER_SIZES.items()
    for side in ("buy", "sell")
    for measure, short, scale in (("volume", "vol", 100.0), ("amount", "amount", _TEN_THOUSAND))
} | {"net_volume": ("net_mf_vol", 100.0), "net_amount": ("net_mf_amount", _TEN_THOUSAND)}

TABLES: dict[str, Table] = {
    # --- flows and prices, one row per stock and session
    #
    # EastMoney's own per-stock flow, republished: on 2026-09-18 all five nets
    # agreed on each of 5,553 shared stocks, so the rows sit in ``fund_flow``. A
    # code with every net at zero did not trade (391 on 2026-11-03, most long
    # delisted) and is not a flat day.
    "fund_flow": _daily(
        "moneyflow_dc",
        {name: _num(source, _TEN_THOUSAND) for name, source in _FLOW_NETS.items()},
        fields=",".join(["ts_code", "trade_date", *_FLOW_NETS.values()]),
        where=pl.any_horizontal(pl.col(list(_FLOW_NETS)).fill_null(0.0) != 0.0),
        page_size=3000,
    ),
    # Tushare's own computation from ticks: another measure, never mixed into fund_flow.
    "fund_flow_tushare": _daily(
        "moneyflow",
        {name: _num(source, scale) for name, (source, scale) in _ORDER_FLOWS.items()},
        fields=",".join(
            ["ts_code", "trade_date", *(source for source, _ in _ORDER_FLOWS.values())]
        ),
        page_size=3000,
    ),
    "fund_flow_ths_tushare": _daily(
        "moneyflow_ths",
        {
            "close": _num("latest"),
            "change_pct": _num("pct_change"),
            "net_amount": _num("net_amount", _TEN_THOUSAND),
            "net_amount_5d": _num("net_d5_amount", _TEN_THOUSAND),
            "large_net_amount": _num("buy_lg_amount", _TEN_THOUSAND),
            "large_net_rate": _num("buy_lg_amount_rate"),
            "medium_net_amount": _num("buy_md_amount", _TEN_THOUSAND),
            "medium_net_rate": _num("buy_md_amount_rate"),
            "small_net_amount": _num("buy_sm_amount", _TEN_THOUSAND),
            "small_net_rate": _num("buy_sm_amount_rate"),
        },
        page_size=6000,
    ),
    "limit_prices": Table(
        (Call("stk_limit"),),
        {**_SYMBOL_DAY, **_nums("up_limit", "down_limit")},
        need=(*_DAILY_KEY, "up_limit", "down_limit"),
        key=_DAILY_KEY,
        fields="trade_date,ts_code,up_limit,down_limit",
        page_size=3000,
    ),
    "chip_distribution": _daily(
        "cyq_perf",
        {
            "history_low": _num("his_low"),
            "history_high": _num("his_high"),
            **_nums(*_COSTS),
            "cost_mean": _num("weight_avg"),
            "winner_rate": _num("winner_rate"),
        },
        page_size=5000,
    ),
    "limit_events": Table(
        (Call("limit_list_d"),),
        {
            **_SYMBOL_DAY,
            "limit_type": _word("limit", {"U": "up", "D": "down", "Z": "up_broken"}),
            "close": _num("close"),
            "pct_change": _num("pct_chg"),
            "amount": _num("amount"),
            "amount_at_limit": _num("limit_amount"),
            "seal_amount": _num("fd_amount"),
            "float_market_cap": _num("float_mv"),
            "total_market_cap": _num("total_mv"),
            "turnover_rate": _num("turnover_ratio"),
            "first_limit_time": _clock("first_time"),
            "last_limit_time": _clock("last_time"),
            "open_count": _int("open_times"),
            "consecutive_limits": _int("limit_times"),
            # ``3/5``: three limit-ups in the last five sessions.
            "recent_limit_ups": _raw("up_stat").str.extract(r"^(\d+)/\d+$").cast(pl.Int64),
            "recent_window_days": _raw("up_stat").str.extract(r"^\d+/(\d+)$").cast(pl.Int64),
        },
        need=(*_DAILY_KEY, "limit_type"),
        key=_DAILY_KEY,
        page_size=5000,
    ),
    "limit_ladder": _daily("limit_step", {"consecutive_limits": _int("nums")}),
    "kpl_limit_ups": _daily(
        "kpl_list",
        {
            "status": _text("status"),
            "first_limit_time": _text("lu_time"),
            "last_limit_time": _text("last_time"),
            "reason": _text("lu_desc"),
            "theme": _text("theme"),
            **_nums("amount", "turnover_rate"),
            "free_float_cap": _num("free_float"),
            "main_net_amount": _num("net_change"),
            "limit_order_amount": _num("limit_order"),
            "max_limit_order_amount": _num("lu_limit_order"),
        },
        page_size=8000,
    ),
    # --- market lists, one session at a time
    #
    # EastMoney's board flows, republished; a board type outside the three is dropped.
    "sector_fund_flow": Table(
        (Call("moneyflow_ind_dc"),),
        {
            "sector_code": _raw("ts_code").str.strip_chars().str.split(".").list.first(),
            "sector_name": _raw("name").str.strip_chars(),
            "board_type": _word("content_type", _BOARD_TYPES),
            **_TRADE_DATE,
            "main_net_inflow": _num("net_amount"),
            "change_pct": _num("pct_change"),
            "turnover_pct": pl.lit(None),
        },
        need=("board_type", "trade_date"),
        key=("sector_code", "trade_date"),
        where=pl.col("sector_code").str.starts_with("BK"),
        fields="trade_date,content_type,ts_code,name,pct_change,net_amount",
        page_size=3000,
    ),
    "northbound_top10": Table(
        (Call("hsgt_top10"),),
        {
            **_TRADE_DATE,
            "channel": _int("market_type").replace_strict(
                {1: "sh_connect", 3: "sz_connect"}, default=None, return_dtype=pl.Utf8
            ),
            "symbol": _SYMBOL,
            "rank": _int("rank"),
            **_nums("close", "change", "amount", "net_amount"),
            "buy_amount": _num("buy"),
            "sell_amount": _num("sell"),
        },
        need=("trade_date", "channel", "symbol"),
        key=("trade_date", "channel", "symbol"),
        page_size=5000,
    ),
    "strongest_sectors": Table(
        (Call("limit_cpt_list"),),
        {
            **_TRADE_DATE,
            "sector_code": _text("ts_code").str.replace(r"\.TI$", ""),
            "sector_name": _text("name"),
            "rank": _int("rank"),
            "days_listed": _int("days"),
            "limit_stat": _text("up_stat"),
            "consecutive_limit_stocks": _int("cons_nums"),
            "limit_up_stocks": _int("up_nums"),
            "pct_change": _num("pct_chg"),
        },
        need=("trade_date", "sector_code"),
        key=("trade_date", "sector_code"),
    ),
    # A list is read several times a session; the latest reading of a name wins.
    "popularity_ranks": Table(
        (
            Call(
                "ths_hot",
                columns={"provider": pl.lit("ths"), "list": _word("data_type", _THS_LISTS)},
            ),
            Call(
                "dc_hot",
                columns={
                    "provider": pl.lit("eastmoney"),
                    "list": _word("data_type", _EASTMONEY_LISTS),
                },
            ),
        ),
        {
            **_SYMBOL_DAY,
            "name": _text("ts_name"),
            "rank": _int("rank"),
            "pct_change": _num("pct_change"),
            "price": _num("current_price"),
            "heat": _num("hot"),
            "concepts": _text("concept"),
            "reason": _text("rank_reason"),
            "rank_time": _text("rank_time"),
        },
        need=("trade_date", "provider", "list", "symbol"),
        key=("trade_date", "provider", "list", "symbol"),
        prefer=_text("rank_time"),
        optional=("rank_reason",),
    ),
    "hot_money_traders": Table(
        (Call("hm_list"),),
        {"trader": _text("name"), "description": _text("desc"), "seats": _text("orgs")},
        need=("trader",),
        key=("trader",),
        by="",
    ),
    "hot_money_trades": Table(
        (Call("hm_detail"),),
        {
            **_SYMBOL_DAY,
            "trader": _text("hm_name"),
            "seats": _text("hm_orgs").fill_null(""),
            **_nums("buy_amount", "sell_amount", "net_amount"),
        },
        need=("trade_date", "symbol", "trader"),
        key=("trade_date", "symbol", "trader", "seats"),
    ),
    # Tushare joins an exchange's three rankings into one row per member; a member
    # outside one of them has nulls there. CZCE product rankings sometimes arrive
    # twice, as ``AP`` and ``苹果AP``: the named copy wins.
    "futures_member_positions": Table(
        (Call("fut_holding"),),
        {
            "trade_date": pl.col("lake_day"),
            "exchange": pl.col("lake_exchange"),
            "product": pl.col("lake_product"),
            "symbol": pl.col("lake_symbol"),
            "level": pl.col("lake_level"),
            "member": _text("broker").str.replace_all("（", "(").str.replace_all("）", ")"),
            "volume": _int("vol"),
            "volume_change": _int("vol_chg"),
            "long_open_interest": _int("long_hld"),
            "long_change": _int("long_chg"),
            "short_open_interest": _int("short_hld"),
            "short_change": _int("short_chg"),
        },
        need=("member",),
        key=("trade_date", "symbol", "member"),
        prefer=_raw("symbol").str.contains(r"[^A-Za-z0-9 ]"),
        prepare=_with_contracts,
        page_size=5000,
    ),
    # --- company events, by announcement day
    "holder_trades": Table(
        (Call("stk_holdertrade"),),
        {
            "symbol": _SYMBOL,
            "ann_date": _day("ann_date"),
            "holder_name": _raw("holder_name"),
            "holder_type": _word(
                "holder_type", {"C": "company", "P": "individual", "G": "executive"}
            ),
            "direction": _word("in_de", {"IN": "increase", "DE": "decrease"}),
            "change_shares": _num("change_vol"),
            "change_ratio": _num("change_ratio"),
            "after_shares": _num("after_share"),
            "after_ratio": _num("after_ratio"),
            "avg_price": _num("avg_price"),
        },
        need=("symbol", "ann_date", "holder_name", "direction"),
        id="event_id",
        by="ann_date",
        page_size=3000,
    ),
    "share_repurchases": Table(
        (Call("repurchase"),),
        {
            "symbol": _SYMBOL,
            "ann_date": _day("ann_date"),
            "progress_date": _day("end_date"),
            "stage": _word("proc", _REPURCHASE_STAGES),
            "expiry_date": _day("exp_date"),
            "shares": _num("vol"),
            "amount": _num("amount"),
            "price_high": _num("high_limit"),
            "price_low": _num("low_limit"),
        },
        need=("symbol", "ann_date", "stage"),
        id="event_id",
        by="ann_date",
        page_size=3000,
    ),
    # Totals as of a week's end date; other days are empty.
    "pledge_stats": Table(
        (Call("pledge_stat"),),
        {
            "symbol": _SYMBOL,
            "end_date": _day("end_date"),
            "pledge_count": _int("pledge_count"),
            "unrestricted_pledged_shares": _num("unrest_pledge", _TEN_THOUSAND),
            "restricted_pledged_shares": _num("rest_pledge", _TEN_THOUSAND),
            "total_shares": _num("total_share", _TEN_THOUSAND),
            "pledge_ratio": _num("pledge_ratio"),
        },
        need=("symbol", "end_date"),
        key=("symbol", "end_date"),
        by="end_date",
        page_size=3000,
    ),
    # 业绩预告. Some arrive twice, with ``update_flag`` 1 and 0: the flagged copy wins.
    "earnings_forecasts": Table(
        (Call("forecast"),),
        {
            "symbol": _SYMBOL,
            "ann_date": _day("ann_date"),
            "period_end": _day("end_date"),
            "forecast_type": _word("type", _FORECAST_TYPES),
            "change_min_pct": _num("p_change_min"),
            "change_max_pct": _num("p_change_max"),
            "net_profit_min": _num("net_profit_min", _TEN_THOUSAND),
            "net_profit_max": _num("net_profit_max", _TEN_THOUSAND),
            "prior_net_profit": _num("last_parent_net", _TEN_THOUSAND),
            "first_ann_date": _day("first_ann_date"),
            "summary": _text("summary", _NOT_GIVEN),
            "change_reason": _text("change_reason", _NOT_GIVEN),
        },
        need=("symbol", "ann_date", "period_end"),
        key=("symbol", "ann_date", "period_end"),
        prefer=_raw("update_flag").eq("1").fill_null(False),
        by="ann_date",
        page_size=3000,
    ),
    # Per report period and segment type, in ``currency`` units. Beijing stocks are
    # often sent under both codes: the row filed under the current one wins.
    "business_segments": Table(
        tuple(Call("fina_mainbz_vip", {"type": code}) for code in SEGMENT_TYPES),
        {
            "symbol": _SYMBOL,
            "period_end": _day("end_date"),
            "segment_type": _word("bz_code", SEGMENT_TYPES),
            "segment": _raw("bz_item").str.strip_chars(),
            "revenue": _num("bz_sales"),
            "cost": _num("bz_cost"),
            "gross_profit": _num("bz_profit"),
            "currency": _raw("curr_type"),
        },
        need=("symbol", "period_end", "segment_type", "segment"),
        key=("symbol", "period_end", "segment_type", "segment"),
        prefer=_text("ts_code") == _SYMBOL,
        by="period",
        page_size=10000,
    ),
    # One row per visiting organisation and visit; at most 400 rows a call.
    "investor_visits": Table(
        (Call("stk_surv"),),
        {
            "symbol": _SYMBOL,
            "visit_date": _day("surv_date"),
            "visitor_org": _text("rece_org", _NOT_GIVEN),
            "org_type": _text("org_type", _NOT_GIVEN),
            "visitors": _text("fund_visitors", _NOT_GIVEN),
            "place": _text("rece_place", _NOT_GIVEN),
            "method": _text("rece_mode", _NOT_GIVEN),
            "company_hosts": _text("comp_rece", _NOT_GIVEN),
        },
        need=("symbol", "visit_date"),
        id="event_id",
        page_size=400,
        whole_pages=True,
    ),
    # 上证e互动 and 互动易. The same answer is often served on several days: the
    # earliest wins.
    "investor_qa": Table(
        tuple(
            Call(f"irm_qa_{exchange.lower()}", columns={"exchange": pl.lit(exchange)})
            for exchange in ("SH", "SZ")
        ),
        {
            **_SYMBOL_DAY,
            "published_at": _text("pub_time"),
            "question": _text("q"),
            "answer": _text("a"),
            "industry": _text("industry"),
        },
        need=_DAILY_KEY,
        key=("symbol", "published_at", "question", "answer"),
        keep_first=True,
        prefer=_day("trade_date"),
        id="qa_id",
        optional=("industry",),
        page_size=1000,
    ),
    # --- whole histories: these endpoints ignore dates, so one code is one read
    "executives": Table(
        (Call("stk_managers"),),
        {
            "symbol": _SYMBOL,
            "ann_date": _day("ann_date"),
            "name": _text("name"),
            "gender": _text("gender"),
            "role_group": _text("lev"),
            "title": _text("title"),
            "education": _text("edu"),
            "nationality": _text("national"),
            "birth_year": _text("birthday"),
            "start_date": _day("begin_date"),
            "end_date": _day("end_date"),
        },
        need=("symbol", "name"),
        id="record_id",
        by="ts_code",
        page_size=4000,
    ),
    # Many rows have no title, so the hash takes in the announcement date too.
    "executive_compensation": Table(
        (Call("stk_rewards"),),
        {
            "symbol": _SYMBOL,
            "period_end": _day("end_date"),
            "name": _text("name"),
            "title": _text("title"),
            "ann_date": _day("ann_date"),
            "pay": _num("reward"),
            "shares_held": _num("hold_vol"),
        },
        need=("symbol", "period_end", "name"),
        key=("symbol", "period_end", "name", "title", "ann_date"),
        id="record_id",
        by="ts_code",
        page_size=3000,
    ),
    "name_history": Table(
        (Call("namechange"),),
        {
            "symbol": _text("ts_code"),
            "name": _text("name"),
            "start_date": _day("start_date"),
            "end_date": _day("end_date"),
            "announce_date": _day("ann_date"),
            "change_reason": _raw("change_reason"),
            "risk_warning": _text("name").str.contains(ST_NAME_PATTERN),
        },
        need=("symbol", "name", "start_date"),
        key=("symbol", "start_date", "name"),
        by="",
        fields="ts_code,name,start_date,end_date,ann_date,change_reason",
    ),
    # --- convertible bonds
    #
    # Prices are per 100 of face value and volume is in lots of 10 bonds (on
    # 2026-11-04 amount / volume / close lay between 0.90 and 1.02 for every bond).
    "convertible_bond_bars": Table(
        (Call("cb_daily"),),
        {
            **_SYMBOL_DAY,
            **_nums("open", "high", "low", "close", "pre_close"),
            "volume": _num("vol", 10.0).round(0).cast(pl.Int64),
            "amount": _num("amount", _TEN_THOUSAND),
        },
        need=(*_DAILY_KEY, "close"),
        key=_DAILY_KEY,
    ),
    "convertible_bond_calls": Table(
        (Call("cb_call"),),
        {
            "symbol": _SYMBOL,
            "ann_date": _day("ann_date"),
            "call_type": _word("call_type", _CALL_TYPES),
            "stage": _word("is_call", _CALL_STAGES),
            "call_date": _day("call_date"),
            "call_price": _num("call_price"),
            "call_price_after_tax": _num("call_price_tax"),
            "call_volume": _num("call_vol"),
            "call_amount": _num("call_amount", _TEN_THOUSAND),
            "record_date": _day("call_reg_date"),
            "payment_date": _day("payment_date"),
        },
        need=("symbol", "ann_date", "call_type", "stage"),
        key=("symbol", "ann_date", "call_type", "stage"),
        by="ts_code",
    ),
    # What was converted in the period and in total; ratios are percents of the issue.
    "convertible_bond_conversions": Table(
        (Call("cb_share"),),
        {
            "symbol": _SYMBOL,
            "end_date": _day("end_date"),
            "publish_date": _day("publish_date"),
            "issue_size": _num("issue_size"),
            "first_conversion_price": _num("convert_price_initial"),
            "conversion_price": _num("convert_price"),
            "converted_amount": _num("convert_val"),
            "converted_shares": _num("convert_vol"),
            "converted_pct": _num("convert_ratio"),
            "total_converted_amount": _num("acc_convert_val"),
            "total_converted_shares": _num("acc_convert_vol"),
            "total_converted_pct": _num("acc_convert_ratio"),
            "remaining_size": _num("remain_size"),
            "total_shares": _num("total_shares"),
        },
        need=("symbol", "end_date"),
        key=("symbol", "end_date"),
        by="ts_code",
    ),
    "convertible_bond_coupons": Table(
        (Call("cb_rate"),),
        {
            "symbol": _SYMBOL,
            "start_date": _day("rate_start_date"),
            "end_date": _day("rate_end_date"),
            "coupon_rate": _num("coupon_rate"),
            "payments_per_year": _int("rate_freq"),
        },
        need=("symbol", "start_date"),
        key=("symbol", "start_date"),
        by="ts_code",
    ),
}


# --- reading --------------------------------------------------------------------------


def _hashes(frame: pl.DataFrame, columns: list[str]) -> pl.Series:
    lines = (
        "\x1f".join("" if v is None else str(v) for v in row)
        for row in frame.select(columns).iter_rows()
    )
    return pl.Series(
        [hashlib.sha1(line.encode()).hexdigest()[:20] for line in lines], dtype=pl.Utf8
    )


def normalize(
    dataset: str,
    names: list[str],
    items: list[list],
    *,
    asked: date | str | None = None,
    call: Call | None = None,
) -> pl.DataFrame:
    """Rows of one of *dataset*'s endpoints as its stored columns, minus provenance."""
    table = TABLES[dataset]
    schema = {c: t for c, t in DATASET_SCHEMAS[dataset].items() if c not in _PROVENANCE}
    if not items:
        return pl.DataFrame(schema=schema)
    frame = pl.DataFrame(items, schema=names, orient="row", infer_schema_length=None)
    frame = frame.with_columns(
        pl.lit(None, dtype=pl.Utf8).alias(c) for c in table.optional if c not in frame.columns
    )
    if table.prepare is not None:
        assert isinstance(asked, date)
        frame = table.prepare(frame, asked)
    columns = {**table.columns, **(call or table.calls[0]).columns}
    rows = frame.select(
        *(expression.alias(name) for name, expression in columns.items()),
        *([table.prefer.alias("_prefer")] if table.prefer is not None else []),
    ).filter(pl.all_horizontal(pl.col(name).is_not_null() for name in table.need))
    if table.where is not None:
        rows = rows.filter(table.where)
    if table.prefer is not None:
        rows = rows.sort("_prefer", maintain_order=True)
    # In the stored order, which is what an existing id was hashed in.
    key = list(table.key) or [name for name in schema if name != table.id]
    rows = rows.unique(key, keep="first" if table.keep_first else "last", maintain_order=True)
    if table.id:
        rows = rows.with_columns(_hashes(rows, key).alias(table.id))
    return rows.select(list(schema)).cast(schema)  # type: ignore[arg-type]


def repeated_page(items: list[list], page_size: int) -> int | None:
    """Index of the first page that mostly repeats earlier pages, else ``None``.

    Some relays answer an offset page with rows already sent, which drops the
    rows that belonged there; a day with such a page is incomplete.
    """
    seen: set[tuple] = set()
    for start in range(0, len(items), page_size):
        page = [tuple(row) for row in items[start : start + page_size]]
        if start and sum(row in seen for row in page) * 2 > len(page):
            return start // page_size
        seen.update(page)
    return None


def fetch(
    dataset: str,
    asked: date | str | None = None,
    *,
    config,
    client: TushareClient | None = None,
) -> pl.DataFrame:
    """*dataset*'s rows for one day, period or code, or the whole endpoint.

    Raises ``TushareNotConfigured`` before any request without a token.
    """
    if client is None:
        with TushareClient(config) as own:
            return fetch(dataset, asked, config=config, client=own)
    table = TABLES[dataset]
    value = asked.strftime("%Y%m%d") if isinstance(asked, date) else asked
    if bool(table.by) != bool(value):
        raise ValueError(f"{dataset}: asked by {table.by or 'nothing'}, got {asked!r}")
    frames = []
    for call in table.calls:
        params = {**({table.by: value} if table.by else {}), **call.params}
        names, items = client.all_rows(call.api, params, table.fields, page_size=table.page_size)
        if table.whole_pages and (bad := repeated_page(items, table.page_size)) is not None:
            raise RuntimeError(f"tushare {call.api} {asked}: page {bad} repeats earlier rows")
        frames.append(normalize(dataset, names, items, asked=asked, call=call))
    return pl.concat(frames)
