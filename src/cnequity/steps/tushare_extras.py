"""Optional Tushare-only datasets: bonds, holder events, market lists and disclosures.

No schedule group lists these steps; they run through ``cne backfill <name>``
or an explicit ``cne run step``. Without a Tushare token each one sends nothing
and reports skipped. How a dataset is read is declared in
``datasets.tushare.tables``; this module declares how each one is walked.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.datasets.tushare import tables
from cnequity.domain.datasets import BACKFILL_START, get_dataset
from cnequity.domain.quarters import quarter_ends
from cnequity.orchestrator.outcomes import SourceUnavailableError
from cnequity.orchestrator.registry import register_step
from cnequity.run_scope import backfill_of
from cnequity.sources.tushare import SOURCE, TushareClient, tushare_enabled
from cnequity.steps.common import instrument_metadata, load_symbols, walk_day_backfill
from cnequity.steps.http_common import write_fetched


@dataclass(frozen=True)
class _Daily:
    """A dataset asked one day at a time."""

    group: str
    description: str
    date_col: str = "trade_date"
    #: Drop codes outside ``instruments`` (B shares, delisted before the lake).
    listed_only: bool = False
    #: Days without rows are normal (announcements, weekly totals, Connect holidays).
    sparse: bool = False
    #: Visit non-trading days too, for what is announced on them.
    calendar_days: bool = False
    depends_on: tuple[str, ...] = ()


def _listed(group: str, description: str, **more) -> _Daily:
    return _Daily(group, description, listed_only=True, depends_on=("instruments",), **more)


def _announced(group: str, description: str, date_col: str = "ann_date") -> _Daily:
    return _listed(group, description, date_col=date_col, sparse=True, calendar_days=True)


_DAILY = {
    "limit_prices": _listed("core", "Exchange limit-up / limit-down prices per stock (Tushare)"),
    "fund_flow_tushare": _listed("capital", "Tushare's own order-size money flow per stock"),
    "convertible_bond_bars": _Daily("research", "Daily convertible bond bars (Tushare)"),
    "holder_trades": _announced(
        "fundamentals", "Announced major-holder and executive trades (Tushare)"
    ),
    "share_repurchases": _announced(
        "fundamentals", "Share buyback progress announcements (Tushare)"
    ),
    "pledge_stats": _listed(
        "macro_risk",
        "Weekly share-pledge totals per stock (Tushare)",
        date_col="end_date",
        sparse=True,
    ),
    "chip_distribution": _listed(
        "capital", "Holding-cost distribution estimate per stock (Tushare)"
    ),
    "northbound_top10": _Daily(
        "capital", "Ten most traded Connect stocks per channel (Tushare)", sparse=True
    ),
    "limit_events": _Daily(
        "capital", "Stocks at the price limit each session, with seal times (Tushare)", sparse=True
    ),
    "futures_member_positions": _Daily(
        "research", "Daily futures member volume and open-interest rankings (Tushare)"
    ),
    "earnings_forecasts": _announced(
        "fundamentals",
        "Company earnings forecasts (业绩预告) by announcement date (Tushare)",
    ),
    "investor_visits": _announced(
        "fundamentals",
        "Institutional investor visits to listed companies (Tushare)",
        date_col="visit_date",
    ),
    "hot_money_trades": _Daily(
        "capital", "Hot-money traders' dragon-tiger trades per session (Tushare)", sparse=True
    ),
    "popularity_ranks": _Daily(
        "research", "THS and EastMoney popularity lists (Tushare)", sparse=True
    ),
    "limit_ladder": _Daily(
        "capital", "Consecutive limit-up runs per session (Tushare)", sparse=True
    ),
    "strongest_sectors": _Daily(
        "research", "THS concept boards ranked by limit-ups (Tushare)", sparse=True
    ),
    "kpl_limit_ups": _Daily(
        "capital", "开盘啦 limit-up list with seal times and reasons (Tushare)", sparse=True
    ),
    "fund_flow_ths_tushare": _Daily(
        "capital", "THS net flow per stock by order size (Tushare)", sparse=True
    ),
    "investor_qa": _Daily(
        "research",
        "Investor questions and company answers on SSE/SZSE platforms (Tushare)",
        sparse=True,
        calendar_days=True,
        depends_on=("instruments",),
    ),
}

#: Read whole on every run: (group, description).
_WHOLE = {
    "name_history": (
        "core",
        "Security name history, the ST labels on halted sessions included (Tushare)",
    ),
    "convertible_bonds": ("research", "Convertible and exchangeable bond terms (Tushare)"),
    "hot_money_traders": ("capital", "Hot-money trader roster with the seats they use (Tushare)"),
}

#: Each bond's whole history, one bond per request.
_BY_BOND = {
    "convertible_bond_calls": "Convertible bond redemption announcements (Tushare)",
    "convertible_bond_conversions": "Convertible bond conversion reports (Tushare)",
    "convertible_bond_coupons": "Convertible bond coupon rates per interest year (Tushare)",
}

#: Each stock's whole history, one stock per request.
_BY_STOCK = {
    "executives": "Announced board members, supervisors and executives (Tushare)",
    "executive_compensation": "Executive pay and shareholdings per report period (Tushare)",
}

#: Codes per staged file of a one-request-per-code read.
_FLUSH_CODES = 200


def _register(
    dataset: str,
    run: Callable[[Config, date, str], dict],
    group: str,
    description: str,
    depends_on: Iterable[str] = (),
) -> None:
    def step(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
        if not tushare_enabled(config):
            return {"rows_written": 0, "status": "skipped", "reason": "tushare not configured"}
        return run(config, trade_date, run_id)

    step.__name__ = step.__qualname__ = f"step_{dataset}"
    step.__doc__ = f"{description}. Skipped without a token."
    register_step(dataset, group=group, depends_on=list(depends_on), description=description)(step)


def _daily_run(dataset: str, spec: _Daily) -> Callable[[Config, date, str], dict]:
    """A backfill walks the window; a plain run fetches the trade date alone."""

    def run(config: Config, trade_date: date, run_id: str) -> dict:
        universe = sorted(set(load_symbols(config))) if spec.listed_only else None

        def fetch_day(day: date) -> pl.DataFrame:
            frame = tables.fetch(dataset, day, config=config)
            return frame if universe is None else frame.filter(pl.col("symbol").is_in(universe))

        if backfill_of(config).active:
            return walk_day_backfill(
                config,
                trade_date,
                run_id,
                dataset,
                fetch_day,
                source=SOURCE,
                date_col=spec.date_col,
                floor=None,
                calendar_days=spec.calendar_days,
                allow_empty_days=spec.sparse,
            )
        df = fetch_day(trade_date)
        if df.is_empty():
            if spec.sparse:
                return {"rows_written": 0, "status": "success", "reason": "no rows for the day"}
            raise SourceUnavailableError(f"{dataset}: tushare has no rows for {trade_date}")
        return write_fetched(config, run_id, dataset, df, source=SOURCE)

    return run


def _whole_run(dataset: str) -> Callable[[Config, date, str], dict]:
    def run(config: Config, trade_date: date, run_id: str) -> dict:
        if dataset == "convertible_bonds":
            from cnequity.datasets.tushare.convertible_bonds import fetch_bonds

            df = fetch_bonds(config)
        else:
            df = tables.fetch(dataset, config=config)
        if df.is_empty():
            raise SourceUnavailableError(f"{dataset}: tushare returned no rows")
        return write_fetched(config, run_id, dataset, df, source=SOURCE)

    return run


def _bond_codes(config: Config, client: TushareClient) -> list[str]:
    from cnequity.datasets.tushare.convertible_bonds import fetch_bonds

    return sorted(fetch_bonds(config, client=client)["symbol"].to_list())


def _stock_codes(config: Config, client: TushareClient) -> list[str]:
    asked = backfill_of(config).symbol_list()
    if asked:
        return asked
    meta = instrument_metadata(config)
    return sorted(meta.filter(pl.col("asset_type") == "stock")["symbol"].unique().to_list())


def _by_code_run(
    dataset: str, codes_of: Callable[[Config, TushareClient], list[str]]
) -> Callable[[Config, date, str], dict]:
    """Fetch each code's whole history and stage it in chunks; for date-blind APIs."""

    def run(config: Config, trade_date: date, run_id: str) -> dict:
        written = 0
        with TushareClient(config) as client:
            codes = codes_of(config, client)
            for start in range(0, len(codes), _FLUSH_CODES):
                frames = [
                    frame
                    for code in codes[start : start + _FLUSH_CODES]
                    if (frame := tables.fetch(dataset, code, config=config, client=client)).height
                ]
                if frames:
                    result = write_fetched(
                        config,
                        run_id,
                        dataset,
                        pl.concat(frames),
                        source=SOURCE,
                        # Its own file: a shared name keeps only the last chunk.
                        batch_id=f"codes-{start:06d}",
                    )
                    written += int(result.get("rows_written", 0))
        return {"rows_written": written, "status": "success", "codes": len(codes)}

    return run


def _business_segments(config: Config, trade_date: date, run_id: str) -> dict:
    """``fina_mainbz_vip`` per report period.

    A plain run re-reads the two latest period ends, which reports are still
    arriving for; a backfill walks every period end in its window.
    """
    window = backfill_of(config)
    if window.active:
        earliest, latest = get_dataset("business_segments").history_bounds(trade_date, config)
        start = window.start or earliest or BACKFILL_START
        end = window.end or trade_date
        periods = quarter_ends(max(start, earliest or start), min(end, latest or end))
    else:
        periods = quarter_ends(date(trade_date.year - 1, 1, 1), trade_date)[-2:]
    universe = sorted(set(load_symbols(config)))
    written = 0
    with TushareClient(config) as client:
        for period in periods:
            df = tables.fetch("business_segments", period, config=config, client=client)
            df = df.filter(pl.col("symbol").is_in(universe))
            if df.height:
                result = write_fetched(
                    config,
                    run_id,
                    "business_segments",
                    df,
                    source=SOURCE,
                    batch_id=f"period-{period}",
                )
                written += int(result.get("rows_written", 0))
    return {"rows_written": written, "status": "success", "periods": len(periods)}


for _name, _spec in _DAILY.items():
    _register(_name, _daily_run(_name, _spec), _spec.group, _spec.description, _spec.depends_on)
for _name, (_group, _description) in _WHOLE.items():
    _register(_name, _whole_run(_name), _group, _description)
for _name, _description in _BY_BOND.items():
    _register(_name, _by_code_run(_name, _bond_codes), "research", _description)
for _name, _description in _BY_STOCK.items():
    _register(
        _name, _by_code_run(_name, _stock_codes), "fundamentals", _description, ["instruments"]
    )
_register(
    "business_segments",
    _business_segments,
    "fundamentals",
    "Revenue, cost and gross profit by product, region and industry (Tushare)",
    ["instruments"],
)
