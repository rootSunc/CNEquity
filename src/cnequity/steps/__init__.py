# Importing this package registers all built-in steps.
from cnequity.orchestrator.registry import register_calendar
from cnequity.query.calendar import ExchangeCalendar
from cnequity.steps import (  # noqa: F401
    bars,
    capital,
    commodity,
    company_events,
    derivatives,
    economic_calendar,
    economic_events,
    etf_profiles,
    etf_shares,
    events,
    finalize,
    fsi_peer,
    fund_flow_ths,
    fundamentals,
    hot_rank,
    intraday,
    limit_prices,
    macro_risk,
    market_holidays,
    minute_resamples,
    news_headlines,
    quote_snapshots,
    reference,
    research,
    sector_bars,
    sector_fund_flow,
    sector_fund_flow_ths,
    structure,
    ticks,
    tushare_extras,
)

register_calendar(ExchangeCalendar)
