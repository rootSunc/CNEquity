"""How this market adjusts prices: the ``equitylake_core.market.Adjustment`` it gives the reader.

Only hfq factors are stored (``derived/adj_factors``); ``query.reader``
anchors them for qfq and multiplies the prices.
"""

from __future__ import annotations

from datetime import date, timedelta

import polars as pl

from cnequity.domain.action_sessions import effective_session
from equitylake_core.market import AdjustmentUnavailable, Read

# Only hfq is persisted; qfq is derived at query time.
STORED_ADJUST_TYPE = "hfq"


def _with_distribution_multiplier(
    joined: pl.DataFrame, start: date | None, end: date | None, read: Read
) -> pl.DataFrame:
    """Fold fund cash distributions into ``factor`` for a total-return series.

    A stock's hfq factor already reinvests dividends. The vendor's fund factor
    moves on unit splits only, so for a fund each recorded cash distribution
    is reinvested at the close before its ex-date: the factor is multiplied by
    ``prev_close / (prev_close - cash)`` from that date on. The multiplier is 1
    on each fund's first bar in scope, so its level there equals the hfq level,
    the way ``qfq`` anchors on the last bar. hfq and qfq are unchanged.
    """
    funds = read("instruments")
    if "asset_type" not in funds.columns:
        return joined
    fund_symbols = set(
        funds.filter(pl.col("asset_type").is_in(["etf", "lof"])).get_column("symbol").to_list()
    ) & set(joined.get_column("symbol").unique().to_list())
    if not fund_symbols:
        return joined
    actions = read("corporate_actions", end=end, symbols=sorted(fund_symbols), missing_ok=True)
    if actions.is_empty():
        return joined
    payouts = (
        actions.filter((pl.col("action_type") == "cash_dividend") & (pl.col("cash_dividend") > 0))
        .group_by("symbol", "ex_date")
        .agg(pl.col("cash_dividend").max().alias("_cash"))
    )
    if payouts.is_empty():
        return joined
    ordered = joined.with_row_index("_row").sort("symbol", "trade_date")
    payouts = (
        effective_session(payouts, ordered.select("symbol", "trade_date"))
        .filter(pl.col("effective_session").is_not_null())
        .group_by("symbol", "effective_session")
        .agg(pl.col("_cash").sum())
    )
    with_steps = (
        ordered.with_columns(pl.col("close").shift(1).over("symbol").alias("_prev_close"))
        .join(
            payouts,
            left_on=["symbol", "trade_date"],
            right_on=["symbol", "effective_session"],
            how="left",
        )
        .with_columns(
            pl.when(
                pl.col("_cash").is_not_null()
                & (pl.col("_prev_close") > pl.col("_cash"))
                & pl.col("symbol").is_in(list(fund_symbols))
            )
            .then(pl.col("_prev_close") / (pl.col("_prev_close") - pl.col("_cash")))
            .otherwise(1.0)
            .alias("_step")
        )
        .with_columns(pl.col("_step").cum_prod().over("symbol").alias("_multiplier"))
        .with_columns((pl.col("factor") * pl.col("_multiplier")).alias("factor"))
    )
    return with_steps.sort("_row").drop("_row", "_prev_close", "_cash", "_step", "_multiplier")


# A restructuring suspension can run for months. The last published hfq factor
# still applies to the zero-volume placeholder bars the vendor keeps writing;
# looking back this far covers that without scanning the whole factor history
# on every adjusted load.
_SUSPENDED_FACTOR_LOOKBACK_DAYS = 400
_NARROW_FACTOR_READ_SYMBOLS = 500

_FACTOR_SCHEMA = {"symbol": pl.Utf8, "trade_date": pl.Date, "factor": pl.Float64}


def _positive_hfq_factors(factors: pl.DataFrame) -> pl.DataFrame:
    """Keep one finite positive stored hfq factor per symbol and session."""

    if factors.is_empty():
        return pl.DataFrame(schema=_FACTOR_SCHEMA)
    frame = factors
    if "adjust_type" in frame.columns:
        frame = frame.filter(pl.col("adjust_type") == STORED_ADJUST_TYPE)
    if not {"symbol", "trade_date", "factor"} <= set(frame.columns):
        return pl.DataFrame(schema=_FACTOR_SCHEMA)
    return (
        frame.select(["symbol", "trade_date", pl.col("factor").cast(pl.Float64)])
        .filter(
            pl.col("factor").is_not_null() & pl.col("factor").is_finite() & (pl.col("factor") > 0)
        )
        .unique(subset=["symbol", "trade_date"], keep="last")
    )


def _forward_filled_factors(gaps: pl.DataFrame, known: pl.DataFrame) -> pl.DataFrame:
    """The last known factor at or before each gap key; unmatched gaps are dropped.

    Forward-fill within each symbol never reads a later session, so a factor
    that changes when trading resumes stays on the resume session.
    """

    if gaps.is_empty() or known.is_empty():
        return pl.DataFrame(schema=_FACTOR_SCHEMA)
    on_dtype = gaps.schema["trade_date"]
    history = (
        pl.concat(
            [
                known.select(
                    "symbol", pl.col("trade_date").cast(on_dtype), pl.col("factor"), _gap=False
                ),
                gaps.with_columns(pl.lit(None, dtype=pl.Float64).alias("factor"), _gap=True),
            ],
            how="diagonal_relaxed",
        )
        .sort(["symbol", "trade_date"])
        .with_columns(pl.col("factor").forward_fill().over("symbol"))
    )
    return history.filter(pl.col("_gap") & pl.col("factor").is_not_null()).drop("_gap")


def _with_carried_suspension_factors(
    bars: pl.DataFrame, factors: pl.DataFrame, start: date | None, read: Read
) -> pl.DataFrame:
    """Stored hfq factors plus the carried factor for unfactored suspended bars.

    The derive carries the last factor onto every suspended session. A lake
    derived before that was fixed can still lack rows for zero-volume
    placeholders, and the next derive only refetches a bounded batch. Until
    then those bars take the last published factor here, before qfq, hfq and
    total_return diverge, so every mode prices the same row the same way. A
    row that actually traded and still has no factor stays missing.
    """

    known = _positive_hfq_factors(factors)
    if (
        "volume" not in bars.columns
        or "bar_time" in bars.columns
        or not {"symbol", "trade_date"} <= set(bars.columns)
    ):
        return known
    gaps = (
        bars.filter(pl.col("volume").is_not_null() & (pl.col("volume") == 0))
        .select("symbol", "trade_date")
        .unique()
    )
    if gaps.is_empty():
        return known
    gaps = gaps.join(
        known.select("symbol", pl.col("trade_date").cast(gaps.schema["trade_date"])),
        on=["symbol", "trade_date"],
        how="anti",
    )
    if gaps.is_empty():
        return known
    carried = _forward_filled_factors(gaps, known)
    unmatched = gaps.join(carried, on=["symbol", "trade_date"], how="anti")
    if not unmatched.is_empty() and isinstance(start, date):
        earlier = read(
            "adj_factors",
            start=start - timedelta(days=_SUSPENDED_FACTOR_LOOKBACK_DAYS),
            end=start - timedelta(days=1),
            symbols=sorted(unmatched["symbol"].unique().to_list()),
            missing_ok=True,
        )
        prior = _positive_hfq_factors(earlier)
        if not prior.is_empty():
            carried = pl.concat(
                [carried, _forward_filled_factors(unmatched, pl.concat([prior, known]))],
                how="diagonal_relaxed",
            )
    if carried.is_empty():
        return known
    return pl.concat(
        [known, carried.with_columns(pl.col("trade_date").cast(known.schema["trade_date"]))],
        how="diagonal_relaxed",
    )


def _chosen(symbols: str, column: str = "symbol") -> str:
    """The SQL test that *column* is one of a macro's *symbols* (all when it is NULL).

    A semi join, not ``list_contains``: DuckDB pushes its keys down into the
    scan, which halved an 8-symbol read of two weeks of trade ticks.
    """
    return f"({symbols} IS NULL OR {column} IN (SELECT unnest({symbols})))"


_NO_PLACEHOLDERS = """
                SELECT NULL::VARCHAR AS symbol, NULL::DATE AS trade_date WHERE FALSE"""


def _hfq_ctes(
    bars: str,
    since: str | None = None,
    until: str | None = None,
    symbols: str | None = None,
    *,
    carry: bool = True,
) -> str:
    """SQL CTEs ``hfq`` (stored positive hfq factors) and ``carried``.

    The SQL twin of :func:`_with_carried_suspension_factors`: a zero-volume
    bar of *bars* with no stored factor takes the latest positive factor on or
    before its date. With *since* (a macro's start date), that factor may be at
    most ``_SUSPENDED_FACTOR_LOOKBACK_DAYS`` older than the window, as
    ``load`` reads it; without it the whole history is in reach. Callers join
    ``carried`` beside ``hfq`` and take whichever is set: it holds a handful of
    rows, where a union with ``hfq`` doubled the cost of a full scan.

    With *until* as well (a macro whose factors are only joined to its window's
    bars, not used as an anchor), ``hfq`` itself holds only the factors from
    the lookback floor to *until*: no other factor can be joined or carried,
    and the table is scanned once per reference.

    With *symbols* (a macro's optional list parameter), only those symbols'
    factors are read: the windows and the ASOF join then sort a few rows, not
    the whole market's.

    Without *carry* (intraday bars, as ``load`` treats them: a zero-volume
    minute is not a suspended session) ``carried`` is empty.
    """
    floor = (
        ""
        if since is None
        else f"AND ({since} IS NULL OR trade_date >= CAST({since} AS DATE) - "
        f"INTERVAL {_SUSPENDED_FACTOR_LOOKBACK_DAYS} DAY)"
    )
    window = (
        ""
        if until is None
        else f"{floor} AND ({until} IS NULL OR trade_date <= CAST({until} AS DATE))"
    )
    chosen = "" if symbols is None else f"AND {_chosen(symbols)}"
    return f"""hfq AS (
                SELECT symbol, trade_date, factor
                FROM adj_factors
                WHERE adjust_type = '{STORED_ADJUST_TYPE}' AND factor > 0 AND isfinite(factor)
                {window} {chosen}
            ),
            placeholders AS ({
        _NO_PLACEHOLDERS
        if not carry
        else f'''
                -- A lake whose bars have no volume column has no placeholders.
                SELECT DISTINCT b.symbol, b.trade_date
                FROM (
                    SELECT symbol, trade_date, volume
                    FROM (
                        SELECT * FROM {bars}
                        UNION ALL BY NAME
                        SELECT NULL::BIGINT AS volume WHERE FALSE
                    )
                ) b
                ANTI JOIN hfq s ON s.symbol = b.symbol AND s.trade_date = b.trade_date
                WHERE b.volume = 0'''
    }
            ),
            reachable AS (
                -- Only the placeholders' symbols: an ASOF join sorts its right
                -- side, and all factors took 1.5 s on a whole lake.
                SELECT * FROM hfq
                WHERE symbol IN (SELECT symbol FROM placeholders) {floor}
            ),
            carried AS (
                SELECT p.symbol, p.trade_date, r.factor
                FROM placeholders p
                ASOF JOIN reachable r ON p.symbol = r.symbol AND p.trade_date >= r.trade_date
            )"""


def _attach_split_factors(
    factors: pl.DataFrame,
    end: date | None,
    factor_symbols: list[str] | None,
    read: Read,
) -> pl.DataFrame:
    """Attach cumulative split-only price/share multipliers from ``corporate_actions``.

    Cash dividends and rights allotments are excluded so ``split_only`` adjusts
    purely for share-count splits (bonus shares, transfer shares, unit splits)
    and supplies ``share_factor`` for ``adj_volume``.
    """
    if factors.is_empty():
        return factors
    try:
        actions = read("corporate_actions", end=end, symbols=factor_symbols, missing_ok=True)
    except Exception:
        # Optional for hfq/qfq on legacy or minimal fixtures where corporate_actions
        # is not pinned or predates the current schema.
        return factors
    if actions.is_empty():
        return factors.with_columns(
            pl.lit(1.0).alias("split_factor"),
            pl.lit(1.0).alias("share_factor"),
        )
    bonus = (
        pl.col("bonus_ratio").cast(pl.Float64, strict=False).fill_null(0.0)
        if "bonus_ratio" in actions.columns
        else pl.lit(0.0)
    )
    transfer = (
        pl.col("transfer_ratio").cast(pl.Float64, strict=False).fill_null(0.0)
        if "transfer_ratio" in actions.columns
        else pl.lit(0.0)
    )
    unit_split = (
        pl.col("split_factor").cast(pl.Float64, strict=False)
        if "split_factor" in actions.columns
        else pl.lit(None, dtype=pl.Float64)
    )
    step = (1.0 + bonus.clip(lower_bound=0.0) + transfer.clip(lower_bound=0.0)) * (
        pl.when(unit_split.is_not_null() & (unit_split > 0)).then(unit_split).otherwise(1.0)
    )
    steps = (
        actions.with_columns(step.alias("_step"))
        .filter(pl.col("ex_date").is_not_null() & (pl.col("_step") != 1.0))
        .group_by("symbol", "ex_date")
        .agg(pl.col("_step").product().alias("_step"))
        .sort("symbol", "ex_date")
        .with_columns(pl.col("_step").cum_prod().over("symbol").alias("_cum_split"))
        .select("symbol", "ex_date", "_cum_split")
    )
    if steps.is_empty():
        return factors.with_columns(
            pl.lit(1.0).alias("split_factor"),
            pl.lit(1.0).alias("share_factor"),
        )
    ordered = factors.with_row_index("_f_row").sort("symbol", "trade_date")
    joined = ordered.join_asof(
        steps,
        left_on="trade_date",
        right_on="ex_date",
        by="symbol",
        strategy="backward",
        check_sortedness=False,
    )
    return (
        joined.with_columns(
            pl.col("_cum_split").fill_null(1.0).alias("split_factor"),
            pl.col("_cum_split").fill_null(1.0).alias("share_factor"),
        )
        .sort("_f_row")
        .drop("_f_row", "ex_date", "_cum_split", strict=False)
    )


class ExchangeAdjustment:
    """Stored hfq factors, carried across suspensions; fund payouts for total return."""

    def inputs(self, mode: str) -> tuple[str, ...]:
        if mode == "total_return":
            # Fund distributions and which securities are funds are read as well.
            return ("adj_factors", "corporate_actions", "instruments")
        if mode == "split_only":
            return ("adj_factors", "corporate_actions")
        return ("adj_factors",)

    def factors(
        self, bars: pl.DataFrame, start: date | None, end: date | None, read: Read
    ) -> pl.DataFrame:
        # Every later step joins factors back onto these bars, so a narrow read
        # only needs their symbols; a whole-market window of factors otherwise
        # dominates a single-symbol adjusted load.
        bar_symbols = bars.get_column("symbol").unique() if "symbol" in bars.columns else None
        factor_symbols = (
            sorted(bar_symbols.to_list())
            if bar_symbols is not None and bar_symbols.len() <= _NARROW_FACTOR_READ_SYMBOLS
            else None
        )
        factors = read("adj_factors", start=start, end=end, symbols=factor_symbols)
        if not factors.is_empty():
            factors = factors.filter(pl.col("adjust_type") == STORED_ADJUST_TYPE)
            if factors.is_empty():
                raise AdjustmentUnavailable(
                    f"adj_factors has no {STORED_ADJUST_TYPE!r} rows; re-run derive"
                )
        # The window can sit entirely inside a suspension whose last factor
        # was published earlier, so carry before declaring the table empty.
        carried = _with_carried_suspension_factors(bars, factors, start, read)
        return _attach_split_factors(carried, end, factor_symbols, read)

    def reinvested(
        self, joined: pl.DataFrame, start: date | None, end: date | None, read: Read
    ) -> pl.DataFrame:
        return _with_distribution_multiplier(joined, start, end, read)

    def views(self, dataset: str) -> tuple[str, ...]:
        if dataset == "daily_bars":
            return (_DAILY_BARS_ADJ, _DAILY_BARS_HFQ, _DAILY_BARS_QFQ, _DAILY_BARS_TOTAL_RETURN)
        from cnequity.domain.core_registry import core_spec
        from cnequity.domain.schemas import DATASET_SCHEMAS

        # Minute bars carry no factor across a zero-volume bar; trade ticks,
        # like daily bars, do (``_with_carried_suspension_factors``).
        carry = "bar_time" not in DATASET_SCHEMAS.get(dataset, {})
        return _session_macros(dataset, core_spec(dataset).prices, carry=carry)


# Adjusted bars: only hfq factors are stored.
#   hfq price = raw * factor
#   qfq price = raw * factor / anchor   (anchor = latest factor on a bar date)
# The static view is anchored to each symbol's latest bar in the lake.  A
# bounded qfq query must use the table macro below, whose anchor is scoped
# to its explicit [start_date, end_date] window.
# adj_* keeps its historical qfq meaning; adj_is_exact mirrors the Python API.
_DAILY_BARS_ADJ = f"""
        CREATE OR REPLACE VIEW daily_bars_adj AS
        WITH {_hfq_ctes("daily_bars")},
        bar_anchors AS (
            SELECT symbol, MAX(trade_date) AS anchor_date
            FROM daily_bars
            GROUP BY symbol
        ),
        anchors AS (
            SELECT h.symbol, h.factor AS hfq_anchor
            FROM hfq h
            JOIN bar_anchors b
              ON h.symbol = b.symbol AND h.trade_date <= b.anchor_date
            QUALIFY ROW_NUMBER() OVER (PARTITION BY h.symbol ORDER BY h.trade_date DESC) = 1
        )
        SELECT
            b.*,
            COALESCE(h.factor, c.factor) IS NOT NULL AS adj_is_exact,
            b.open  * COALESCE(h.factor, c.factor, 1.0) AS hfq_open,
            b.high  * COALESCE(h.factor, c.factor, 1.0) AS hfq_high,
            b.low   * COALESCE(h.factor, c.factor, 1.0) AS hfq_low,
            b.close * COALESCE(h.factor, c.factor, 1.0) AS hfq_close,
            b.open  * COALESCE(COALESCE(h.factor, c.factor) / a.hfq_anchor, 1.0) AS qfq_open,
            b.high  * COALESCE(COALESCE(h.factor, c.factor) / a.hfq_anchor, 1.0) AS qfq_high,
            b.low   * COALESCE(COALESCE(h.factor, c.factor) / a.hfq_anchor, 1.0) AS qfq_low,
            b.close * COALESCE(COALESCE(h.factor, c.factor) / a.hfq_anchor, 1.0) AS qfq_close,
            b.close * COALESCE(COALESCE(h.factor, c.factor) / a.hfq_anchor, 1.0) AS adj_close
        FROM daily_bars b
        LEFT JOIN hfq h
          ON b.symbol = h.symbol AND b.trade_date = h.trade_date
        LEFT JOIN carried c
          ON b.symbol = c.symbol AND b.trade_date = c.trade_date
        LEFT JOIN anchors a
          ON b.symbol = a.symbol
        """

# SQL twin of load(..., adjust='hfq', start=..., end=...). The hfq columns of
# daily_bars_adj are the same numbers, but the view carries suspension factors
# over the whole lake before any outer WHERE applies (about 2 s); this reads
# the window, and reaches back for a carried factor as far as load() does.
_DAILY_BARS_HFQ = f"""
        CREATE OR REPLACE MACRO daily_bars_hfq(start_date, end_date, symbols := NULL) AS TABLE (
            WITH bars AS (
                SELECT *
                FROM daily_bars
                WHERE (start_date IS NULL OR trade_date >= CAST(start_date AS DATE))
                  AND (end_date IS NULL OR trade_date <= CAST(end_date AS DATE))
                  AND {_chosen("symbols")}
            ),
            {_hfq_ctes("bars", "start_date", "end_date", "symbols")}
            SELECT
                b.*,
                COALESCE(h.factor, c.factor) IS NOT NULL AS adj_is_exact,
                b.open  * COALESCE(h.factor, c.factor, 1.0) AS hfq_open,
                b.high  * COALESCE(h.factor, c.factor, 1.0) AS hfq_high,
                b.low   * COALESCE(h.factor, c.factor, 1.0) AS hfq_low,
                b.close * COALESCE(h.factor, c.factor, 1.0) AS hfq_close,
                b.close * COALESCE(h.factor, c.factor, 1.0) AS adj_close
            FROM bars b
            LEFT JOIN hfq h
              ON b.symbol = h.symbol AND b.trade_date = h.trade_date
            LEFT JOIN carried c
              ON b.symbol = c.symbol AND b.trade_date = c.trade_date
        )
        """

# DuckDB views cannot see the outer query's WHERE clause, so a static
# qfq column cannot be correct for a historical sub-window.  This macro
# is the SQL equivalent of load(..., adjust='qfq', start=..., end=...).
_DAILY_BARS_QFQ = f"""
        CREATE OR REPLACE MACRO daily_bars_qfq(start_date, end_date, symbols := NULL) AS TABLE (
            WITH bars AS (
                SELECT *
                FROM daily_bars
                WHERE (start_date IS NULL OR trade_date >= CAST(start_date AS DATE))
                  AND (end_date IS NULL OR trade_date <= CAST(end_date AS DATE))
                  AND {_chosen("symbols")}
            ),
            {_hfq_ctes("bars", "start_date", "end_date", "symbols")},
            bar_anchors AS (
                SELECT symbol, MAX(trade_date) AS anchor_date
                FROM bars
                GROUP BY symbol
            ),
            anchors AS (
                -- Only the window's factors (from the lookback floor on): a
                -- bar is adjusted only by a stored or carried factor, and both
                -- lie in that range, so a symbol whose anchor would be older
                -- has no adjusted bar to divide. Reading every factor ever
                -- stored for the anchors cost 2e8 intermediate rows a month.
                SELECT h.symbol, h.factor AS hfq_anchor
                FROM hfq h
                JOIN bar_anchors b
                  ON h.symbol = b.symbol AND h.trade_date <= b.anchor_date
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY h.symbol ORDER BY h.trade_date DESC
                ) = 1
            )
            SELECT
                b.*,
                COALESCE(h.factor, c.factor) IS NOT NULL AS adj_is_exact,
                b.open  * COALESCE(h.factor, c.factor, 1.0) AS hfq_open,
                b.high  * COALESCE(h.factor, c.factor, 1.0) AS hfq_high,
                b.low   * COALESCE(h.factor, c.factor, 1.0) AS hfq_low,
                b.close * COALESCE(h.factor, c.factor, 1.0) AS hfq_close,
                b.open  * COALESCE(COALESCE(h.factor, c.factor) / a.hfq_anchor, 1.0) AS qfq_open,
                b.high  * COALESCE(COALESCE(h.factor, c.factor) / a.hfq_anchor, 1.0) AS qfq_high,
                b.low   * COALESCE(COALESCE(h.factor, c.factor) / a.hfq_anchor, 1.0) AS qfq_low,
                b.close * COALESCE(COALESCE(h.factor, c.factor) / a.hfq_anchor, 1.0) AS qfq_close,
                b.close * COALESCE(COALESCE(h.factor, c.factor) / a.hfq_anchor, 1.0) AS adj_close
            FROM bars b
            LEFT JOIN hfq h
              ON b.symbol = h.symbol AND b.trade_date = h.trade_date
            LEFT JOIN carried c
              ON b.symbol = c.symbol AND b.trade_date = c.trade_date
            LEFT JOIN anchors a
              ON b.symbol = a.symbol
        )
        """

# SQL twin of load(..., adjust='total_return', start=..., end=...): hfq
# with fund cash distributions reinvested at the close before each
# ex-date. Stocks read as hfq. Window-scoped like daily_bars_qfq, because
# each fund's level is anchored on its first bar in scope.
_DAILY_BARS_TOTAL_RETURN = f"""
        CREATE OR REPLACE MACRO daily_bars_total_return(start_date, end_date, symbols := NULL) AS TABLE (
            WITH bars AS (
                SELECT *
                FROM daily_bars
                WHERE (start_date IS NULL OR trade_date >= CAST(start_date AS DATE))
                  AND (end_date IS NULL OR trade_date <= CAST(end_date AS DATE))
                  AND {_chosen("symbols")}
            ),
            {_hfq_ctes("bars", "start_date", "end_date", "symbols")},
            funds AS (
                SELECT DISTINCT symbol FROM instruments WHERE asset_type = 'etf'
            ),
            payouts AS (
                SELECT symbol, ex_date, MAX(cash_dividend) AS cash
                FROM corporate_actions
                WHERE action_type = 'cash_dividend'
                  AND cash_dividend > 0
                  AND symbol IN (SELECT symbol FROM funds)
                  AND {_chosen("symbols")}
                  AND (start_date IS NULL OR ex_date >= CAST(start_date AS DATE))
                  AND (end_date IS NULL OR ex_date <= CAST(end_date AS DATE))
                GROUP BY symbol, ex_date
            ),
            first_payout_sessions AS (
                SELECT p.symbol, p.ex_date, p.cash,
                       MIN(b.trade_date) AS effective_session
                FROM payouts p
                JOIN bars b ON b.symbol = p.symbol AND b.trade_date >= p.ex_date
                GROUP BY p.symbol, p.ex_date, p.cash
            ),
            effective_payouts AS (
                SELECT symbol, effective_session, SUM(cash) AS cash
                FROM first_payout_sessions
                GROUP BY symbol, effective_session
            ),
            stepped AS (
                SELECT
                    b.*,
                    COALESCE(h.factor, c.factor) AS _hfq,
                    LAG(b.close) OVER (PARTITION BY b.symbol ORDER BY b.trade_date) AS _prev,
                    p.cash AS _cash
                FROM bars b
                LEFT JOIN hfq h
                  ON b.symbol = h.symbol AND b.trade_date = h.trade_date
                LEFT JOIN carried c
                  ON b.symbol = c.symbol AND b.trade_date = c.trade_date
                LEFT JOIN effective_payouts p
                  ON b.symbol = p.symbol AND b.trade_date = p.effective_session
            ),
            multiplied AS (
                SELECT
                    *,
                    EXP(SUM(LN(
                        CASE WHEN _cash IS NOT NULL AND _prev > _cash
                             THEN _prev / (_prev - _cash) ELSE 1.0 END
                    )) OVER (
                        PARTITION BY symbol ORDER BY trade_date
                        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                    )) AS _mult
                FROM stepped
            )
            SELECT
                * EXCLUDE (_hfq, _prev, _cash, _mult),
                _hfq IS NOT NULL AS adj_is_exact,
                open  * COALESCE(_hfq, 1.0) * _mult AS tr_open,
                high  * COALESCE(_hfq, 1.0) * _mult AS tr_high,
                low   * COALESCE(_hfq, 1.0) * _mult AS tr_low,
                close * COALESCE(_hfq, 1.0) * _mult AS tr_close,
                close * COALESCE(_hfq, 1.0) * _mult AS adj_close
            FROM multiplied
        )
        """


def _session_macros(dataset: str, prices, *, carry: bool) -> tuple[str, str]:
    """``<dataset>_hfq`` and ``<dataset>_qfq``, the SQL twins of ``load(dataset, adjust=...)``.

    Every row of a session takes that session's factor, joined on
    ``(symbol, trade_date)`` as ``load`` joins it. Each adjusted price comes
    as ``hfq_<price>`` (and ``qfq_<price>``) and as ``adj_<price>`` in the
    macro's own mode, the column ``load`` returns.
    """
    factor = "COALESCE(h.factor, c.factor)"

    def columns(*modes: str) -> str:
        scaled = {
            "hfq": lambda p: f"b.{p} * COALESCE({factor}, 1.0)",
            "qfq": lambda p: f"b.{p} * COALESCE({factor} / a.hfq_anchor, 1.0)",
        }
        out = [f"{factor} IS NOT NULL AS adj_is_exact"]
        for mode in modes:
            out += [f"{scaled[mode](p)} AS {mode}_{p}" for p in prices]
        out += [f"{scaled[modes[-1]](p)} AS adj_{p}" for p in prices]
        return ",\n                ".join(out)

    def macro(mode: str, ctes: str, anchors: str, joins: str, modes: tuple[str, ...]) -> str:
        return f"""
        CREATE OR REPLACE MACRO {dataset}_{mode}(start_date, end_date, symbols := NULL) AS TABLE (
            WITH bars AS (
                SELECT *
                FROM {dataset}
                WHERE (start_date IS NULL OR trade_date >= CAST(start_date AS DATE))
                  AND (end_date IS NULL OR trade_date <= CAST(end_date AS DATE))
                  AND {_chosen("symbols")}
            ),
            {ctes}{anchors}
            SELECT
                b.*,
                {columns(*modes)}
            FROM bars b
            LEFT JOIN hfq h
              ON b.symbol = h.symbol AND b.trade_date = h.trade_date
            LEFT JOIN carried c
              ON b.symbol = c.symbol AND b.trade_date = c.trade_date{joins}
        )
        """

    ctes = _hfq_ctes("bars", "start_date", "end_date", "symbols", carry=carry)
    anchors = """,
            bar_anchors AS (
                SELECT symbol, MAX(trade_date) AS anchor_date
                FROM bars
                GROUP BY symbol
            ),
            anchors AS (
                -- As daily_bars_qfq: the window's factors hold every anchor
                -- an adjusted row can divide by.
                SELECT h.symbol, h.factor AS hfq_anchor
                FROM hfq h
                JOIN bar_anchors b
                  ON h.symbol = b.symbol AND h.trade_date <= b.anchor_date
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY h.symbol ORDER BY h.trade_date DESC
                ) = 1
            )"""
    joins = """
            LEFT JOIN anchors a
              ON b.symbol = a.symbol"""
    return (
        macro("hfq", ctes, "", "", ("hfq",)),
        macro("qfq", ctes, anchors, joins, ("hfq", "qfq")),
    )
