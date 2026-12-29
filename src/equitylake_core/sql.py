"""SQL macros generated from a market's dataset declarations.

``load`` is the one definition of an adjusted or point-in-time read. These
macros are its SQL form.

* ``{dataset}_as_of(as_of)`` for every dataset that declares ``available``,
  including a :class:`~equitylake_core.spec.Lookup`. A dataset that declares
  ``fact`` keeps one row per fact, the version known latest by that moment.
* ``{bars}_{mode}(start_date, end_date, symbols)`` from an
  :class:`AdjustmentSql`: the cumulative factor of each security, anchored for
  ``qfq`` and with dividends folded in for ``total_return``.
* ``members(universe, start_date, end_date)`` and ``{universe}_members`` from a
  :class:`UniverseSql`: the tickers a declared pool holds, as ``entity``,
  ``first`` and ``last``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from zoneinfo import ZoneInfo

from equitylake_core.adjust import MODES
from equitylake_core.catalog import quote_identifier
from equitylake_core.spec import DatasetSpec, Lookup, Registry

__all__ = [
    "AdjustmentSql",
    "CapUniverse",
    "LiquidUniverse",
    "TypeUniverse",
    "UniverseSql",
    "adjustment_macros",
    "as_of_macros",
    "members_macros",
]

_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass(frozen=True)
class AdjustmentSql:
    """The tables and columns an adjusted-bar macro reads.

    A market fills this in; the core writes the SQL. ``symbols`` name
    securities the way ``load`` does: the one that holds a ticker now or held
    it last, read through every ticker it had.
    """

    bars: str = "daily_bars"
    time: str = "trade_date"
    prices: tuple[str, ...] = ()
    factors: str = "adj_factors"
    ex_date: str = "ex_date"
    price_factor: str = "price_factor"
    share_factor: str = "share_factor"
    dividend_factor: str = "dividend_factor"
    identity: str = "security_attributes"
    symbol: str = "symbol"
    security: str = "security_id"
    start: str = "start_date"
    end: str = "end_date"
    #: Extra predicate on the identity rows, using the alias ``s``.
    identity_where: str | None = None
    volume: str = "volume"
    modes: tuple[str, ...] = MODES


def adjustment_macros(declared: AdjustmentSql) -> tuple[str, ...]:
    """One table macro per adjustment mode, named ``{bars}_{mode}``."""
    unknown = [mode for mode in declared.modes if mode not in MODES]
    if unknown:
        raise ValueError(f"unsupported adjust type {', '.join(unknown)}")
    if not declared.prices:
        raise ValueError(f"{declared.bars} declares no prices to adjust")
    return tuple(_adjustment_macro(declared, mode) for mode in declared.modes)


@dataclass(frozen=True)
class TypeUniverse:
    """A pool of every identity interval whose security has one of *types*."""

    name: str
    types: tuple[str, ...]


@dataclass(frozen=True)
class LiquidUniverse:
    """The *count* symbols with the largest dollar volume over the previous *trailing* sessions.

    When *types* is non-empty, restricts the pool to securities whose
    ``asset_type`` is in *types* (e.g. ``("CS",)`` to exclude ETFs).
    """

    name: str
    trailing: int
    count: int
    types: tuple[str, ...] = ()


@dataclass(frozen=True)
class CapUniverse:
    """The *count* names of *types* with the largest previous close times shares filed before the day."""

    name: str
    count: int
    age_days: int
    types: tuple[str, ...] = ("CS",)


@dataclass(frozen=True)
class UniverseSql:
    """The tables and pools a ``members`` macro reads.

    A market fills this in; the core writes the SQL. Membership on a day uses
    only what was known before that session.
    """

    pools: tuple[TypeUniverse | LiquidUniverse | CapUniverse, ...]
    securities: str = "securities"
    security: str = "security_id"
    asset_type: str = "asset_type"
    identity: str = "security_attributes"
    symbol: str = "symbol"
    start: str = "start_date"
    end: str = "end_date"
    #: Extra predicate on the identity rows, using the alias ``h``.
    identity_where: str | None = None
    bars: str = "daily_bars"
    time: str = "trade_date"
    close: str = "close"
    volume: str = "volume"
    calendar: str = "trading_calendar"
    shares: str = "shares_outstanding"
    filed: str = "filed"
    as_of_date: str = "as_of_date"
    share_count: str = "shares"


def members_macros(declared: UniverseSql) -> tuple[str, ...]:
    """``{universe}_members`` for each pool, and ``members(universe, start_date, end_date)``."""
    if not declared.pools:
        raise ValueError("no universe declared")
    names = []
    statements = []
    for pool in declared.pools:
        if not _NAME.match(pool.name):
            raise ValueError(f"universe name {pool.name!r} is not an identifier")
        names.append(pool.name)
        body = _clipped_members(declared, _pool_spans(declared, pool))
        statements.append(
            "CREATE OR REPLACE TEMP MACRO "
            f"{pool.name}_members(start_date := NULL, end_date := NULL) AS TABLE ({body})"
        )
    branches = " UNION ALL ".join(
        f"SELECT entity, first, last FROM {name}_members(start_date, end_date) "
        f"WHERE universe = '{name}'"
        for name in names
    )
    statements.append(
        "CREATE OR REPLACE TEMP MACRO members(universe, start_date := NULL, end_date := NULL) "
        f"AS TABLE ({branches})"
    )
    return tuple(statements)


def as_of_macros(registry: Registry) -> tuple[str, ...]:
    """``CREATE TEMP MACRO`` statements for every dataset that can be read as of a moment."""
    zone = _zone_name(registry)
    statements = []
    for name in registry.names():
        spec = registry[name]
        if spec.available is None:
            continue
        statements.append(_as_of_macro(registry, spec, zone))
    return tuple(statements)


def _zone_name(registry: Registry) -> str:
    zone = registry.zone
    if isinstance(zone, ZoneInfo):
        return zone.key
    key = getattr(zone, "key", None)
    return str(key or zone)


def _as_of_macro(registry: Registry, spec: DatasetSpec, zone: str) -> str:
    dataset = quote_identifier(spec.name)
    available, source = _available(registry, spec)
    known = _known_sql(available, source, "as_of", zone)
    columns = ", ".join(f"d.{quote_identifier(column)}" for column in spec.columns)
    if isinstance(spec.available, Lookup):
        other = quote_identifier(spec.available.dataset)
        on = " AND ".join(
            f"d.{quote_identifier(column)} = a.{quote_identifier(column)}"
            for column in spec.available.on
        )
        body = (
            f"SELECT {columns}, a.{quote_identifier(spec.available.column)} AS _available "
            f"FROM {dataset} d JOIN {other} a ON {on} "
            f"WHERE a.{quote_identifier(spec.available.column)} IS NOT NULL AND {known}"
        )
    else:
        column = spec.available
        if not isinstance(column, str):
            raise ValueError(f"{spec.name}: as-of needs a column or a lookup")
        body = (
            f"SELECT {columns}, d.{quote_identifier(column)} AS _available "
            f"FROM {dataset} d "
            f"WHERE d.{quote_identifier(column)} IS NOT NULL AND {known}"
        )
    if spec.fact:
        fact = ", ".join(f"k.{quote_identifier(column)}" for column in spec.fact)
        order = ", ".join(
            ["k._available DESC NULLS LAST"]
            + [f"k.{quote_identifier(column)} DESC" for column in spec.version]
        )
        chosen = ", ".join(f"k.{quote_identifier(column)}" for column in spec.columns)
        body = (
            f"SELECT {chosen} FROM ({body}) k "
            f"QUALIFY row_number() OVER (PARTITION BY {fact} ORDER BY {order}) = 1"
        )
    else:
        body = f"SELECT {columns} FROM ({body}) d"
    return f"CREATE OR REPLACE TEMP MACRO {spec.name}_as_of(as_of) AS TABLE ({body})"


def _available(registry: Registry, spec: DatasetSpec) -> tuple[str, str]:
    available = spec.available
    if isinstance(available, Lookup):
        other = registry[available.dataset]
        return f"a.{quote_identifier(available.column)}", other.columns[available.column]
    assert isinstance(available, str)
    return f"d.{quote_identifier(available)}", spec.columns[available]


def _adjustment_macro(declared: AdjustmentSql, mode: str) -> str:
    factor = {
        "hfq": "f.factor",
        "split_only": "f.factor",
        "total_return": "f.factor * f.dividend",
        "qfq": "f.factor / q.factor",
    }[mode]
    shares = "f.shares / q.shares" if mode == "qfq" else "f.shares"
    anchor = (
        f""",
            anchors AS (
                SELECT _entity, arg_max(factor, {declared.time}) AS factor,
                       arg_max(shares, {declared.time}) AS shares
                FROM factored GROUP BY _entity
            )"""
        if mode == "qfq"
        else ""
    )
    joined = "JOIN anchors q USING (_entity)" if mode == "qfq" else ""
    adjusted = ",\n                ".join(
        f"f.{price} * ({factor}) AS adj_{price}" for price in declared.prices
    )
    where = f" WHERE {declared.identity_where}" if declared.identity_where else ""
    intervals = (
        f"SELECT s.{declared.symbol}, s.{declared.start} AS _from, "
        f"s.{declared.end} AS _until, s.{declared.security} "
        f"FROM {declared.identity} s{where}"
    )
    owner = _owner_sql(declared)
    return f"""
        CREATE OR REPLACE TEMP MACRO {declared.bars}_{mode}(start_date, end_date, symbols := NULL) AS TABLE (
            WITH intervals AS ({intervals}),
            named AS (
                SELECT coalesce((
                    SELECT a.{declared.security} FROM intervals a WHERE a.{declared.symbol} = w.symbol
                    ORDER BY coalesce(a._until, DATE '9999-12-31') DESC, a._from DESC NULLS LAST
                    LIMIT 1
                ), 'ticker:' || w.symbol) AS _entity
                FROM (SELECT unnest(symbols) AS symbol) w
            ),
            tickers AS (
                SELECT {declared.symbol} FROM intervals
                WHERE {declared.security} IN (SELECT _entity FROM named)
                UNION SELECT unnest(symbols)
            ),
            bars AS (
                SELECT * FROM {declared.bars}
                WHERE (start_date IS NULL OR {declared.time} >= CAST(start_date AS DATE))
                  AND (end_date IS NULL OR {declared.time} <= CAST(end_date AS DATE))
                  AND (symbols IS NULL OR {declared.symbol} IN (SELECT {declared.symbol} FROM tickers))
            ),
            owned AS (
                SELECT * FROM ({owner("bars", declared.time)})
                WHERE symbols IS NULL OR _entity IN (SELECT _entity FROM named)
            ),
            events AS (
                SELECT _entity, {declared.ex_date}, product({declared.price_factor}) AS price,
                       product({declared.share_factor}) AS shares,
                       product({declared.dividend_factor}) AS dividend
                FROM ({owner(declared.factors, declared.ex_date)})
                GROUP BY _entity, {declared.ex_date}
            ),
            steps AS (
                SELECT _entity, {declared.ex_date},
                    product(1.0 / price) OVER running AS factor,
                    product(1.0 / shares) OVER running AS shares,
                    product(1.0 / dividend) OVER running AS dividend
                FROM events
                WINDOW running AS (
                    PARTITION BY _entity ORDER BY {declared.ex_date} ROWS UNBOUNDED PRECEDING
                )
            ),
            factored AS (
                SELECT b.*, coalesce(s.factor, 1.0) AS factor, coalesce(s.shares, 1.0) AS shares,
                       coalesce(s.dividend, 1.0) AS dividend
                FROM owned b ASOF LEFT JOIN steps s
                  ON b._entity = s._entity AND b.{declared.time} >= s.{declared.ex_date}
            ){anchor}
            SELECT f.* EXCLUDE (_security, _entity, factor, shares, dividend),
                f._security AS {declared.security},
                {adjusted},
                f.{declared.volume} / ({shares}) AS adj_{declared.volume},
                true AS adj_is_exact
            FROM factored f {joined}
        )
        """


def _owner_sql(declared: AdjustmentSql):
    def owner(rows: str, time: str) -> str:
        return (
            f"SELECT r.*, a.{declared.security} AS _security, "
            f"coalesce(a.{declared.security}, 'ticker:' || r.{declared.symbol}) AS _entity "
            f"FROM {rows} r "
            f"LEFT JOIN intervals a ON a.{declared.symbol} = r.{declared.symbol} "
            f"AND (a._from IS NULL OR r.{time} >= a._from) "
            f"AND (a._until IS NULL OR r.{time} <= a._until) "
            f"QUALIFY row_number() OVER (PARTITION BY r.{declared.symbol}, r.{time} "
            f"ORDER BY a._from NULLS FIRST, a.{declared.security}) = 1"
        )

    return owner


def _pool_spans(declared: UniverseSql, pool: TypeUniverse | LiquidUniverse | CapUniverse) -> str:
    if isinstance(pool, TypeUniverse):
        return _type_spans(declared, pool.types)
    if isinstance(pool, LiquidUniverse):
        if pool.trailing < 1 or pool.count < 1:
            raise ValueError(f"{pool.name} needs a trailing window and a count of at least 1")
        picked = (
            f"SELECT trade_date, {declared.symbol} FROM ("
            f"SELECT trade_date, {declared.symbol}, "
            f"row_number() OVER (PARTITION BY trade_date ORDER BY dollar DESC, {declared.symbol}) "
            f"AS rank FROM ({_liquid_dollars(declared, pool.trailing, pool.types)}) ranked"
            f") picked WHERE rank <= {int(pool.count)}"
        )
        return _runs(declared, picked)
    if pool.count < 1 or pool.age_days < 1:
        raise ValueError(f"{pool.name} needs a count and a share-count age of at least 1")
    picked = (
        f"SELECT trade_date, {declared.symbol} FROM ("
        f"SELECT trade_date, {declared.symbol}, "
        f"row_number() OVER (PARTITION BY trade_date ORDER BY cap DESC, {declared.symbol}) "
        f"AS rank FROM ({_cap_valued(declared, pool)}) valued"
        f") picked WHERE rank <= {int(pool.count)}"
    )
    return _runs(declared, picked)


def _type_spans(declared: UniverseSql, types: tuple[str, ...]) -> str:
    listed = ", ".join("'" + item.replace("'", "''") + "'" for item in types)
    where = f" AND ({declared.identity_where})" if declared.identity_where else ""
    return (
        f"SELECT h.{declared.symbol} AS {declared.symbol}, "
        f"h.{declared.start} AS _open, h.{declared.end} AS _close "
        f"FROM {declared.identity} h "
        f"JOIN {declared.securities} s ON s.{declared.security} = h.{declared.security} "
        f"WHERE s.{declared.asset_type} IN ({listed}){where}"
    )


def _held(declared: UniverseSql, types: tuple[str, ...]) -> str:
    listed = ", ".join("'" + item.replace("'", "''") + "'" for item in types)
    where = f" AND ({declared.identity_where})" if declared.identity_where else ""
    return (
        f"SELECT h.{declared.symbol}, h.{declared.security}, h.{declared.start}, h.{declared.end} "
        f"FROM {declared.identity} h "
        f"JOIN {declared.securities} s ON s.{declared.security} = h.{declared.security} "
        f"WHERE s.{declared.asset_type} IN ({listed}){where}"
    )


def _sessions(declared: UniverseSql) -> str:
    return (
        f"SELECT {declared.time}, row_number() OVER (ORDER BY {declared.time}) AS idx "
        f"FROM {declared.calendar} "
        f"WHERE end_date IS NULL OR {declared.time} <= CAST(end_date AS DATE)"
    )


def _liquid_dollars(declared: UniverseSql, trailing: int, types: tuple[str, ...] = ()) -> str:
    time, symbol = declared.time, declared.symbol
    if types:
        held = _held(declared, types)
        covers = (
            f"(h.{declared.start} IS NULL OR b.{time} >= h.{declared.start}) AND "
            f"(h.{declared.end} IS NULL OR b.{time} <= h.{declared.end})"
        )
        dollars = (
            f"held AS ({held}), "
            f"dollars AS ("
            f"SELECT b.{time}, b.{symbol}, b.{declared.close} * b.{declared.volume} AS dollar "
            f"FROM {declared.bars} b JOIN sessions s ON s.{time} = b.{time} "
            f"JOIN held h ON h.{symbol} = b.{symbol} AND {covers} "
            f"WHERE b.{time} IS NOT NULL AND b.{symbol} IS NOT NULL "
            f"AND b.{declared.close} IS NOT NULL AND b.{declared.volume} IS NOT NULL"
            f")"
        )
    else:
        dollars = (
            f"dollars AS ("
            f"SELECT b.{time}, b.{symbol}, b.{declared.close} * b.{declared.volume} AS dollar "
            f"FROM {declared.bars} b JOIN sessions s ON s.{time} = b.{time} "
            f"WHERE b.{time} IS NOT NULL AND b.{symbol} IS NOT NULL "
            f"AND b.{declared.close} IS NOT NULL AND b.{declared.volume} IS NOT NULL"
            f")"
        )
    return (
        f"WITH sessions AS ({_sessions(declared)}), "
        f"{dollars} "
        f"SELECT cur.{time} AS trade_date, d.{symbol}, sum(d.dollar) AS dollar "
        f"FROM sessions cur "
        f"JOIN sessions prev ON prev.idx >= cur.idx - {int(trailing)} AND prev.idx < cur.idx "
        f"JOIN dollars d ON d.{time} = prev.{time} "
        f"GROUP BY cur.{time}, d.{symbol}"
    )


def _cap_valued(declared: UniverseSql, pool: CapUniverse) -> str:
    time, symbol, security = declared.time, declared.symbol, declared.security
    held = _held(declared, pool.types)
    covers_prev = (
        f"(h.{declared.start} IS NULL OR p.prev >= h.{declared.start}) AND "
        f"(h.{declared.end} IS NULL OR p.prev <= h.{declared.end})"
    )
    covers_day = (
        f"(n.{declared.start} IS NULL OR c.{time} >= n.{declared.start}) AND "
        f"(n.{declared.end} IS NULL OR c.{time} <= n.{declared.end})"
    )
    return (
        f"WITH sessions AS ({_sessions(declared)}), "
        f"pairs AS ("
        f"SELECT {time}, lag({time}) OVER (ORDER BY {time}) AS prev FROM sessions"
        f"), held AS ({held}), "
        f"closes AS ("
        f"SELECT p.{time}, h.{security}, b.{declared.close} "
        f"FROM pairs p "
        f"JOIN {declared.bars} b ON b.{time} = p.prev "
        f"JOIN held h ON h.{symbol} = b.{symbol} AND {covers_prev} "
        f"WHERE p.prev IS NOT NULL AND b.{declared.close} IS NOT NULL"
        f"), counts AS ("
        f"SELECT {security}, {declared.filed}, {declared.share_count} FROM ("
        f"SELECT {security}, {declared.filed}, {declared.share_count}, "
        f"row_number() OVER (PARTITION BY {security}, {declared.filed} "
        f"ORDER BY {declared.as_of_date} DESC NULLS LAST) AS n "
        f"FROM {declared.shares} "
        f"WHERE {security} IS NOT NULL AND {declared.filed} IS NOT NULL "
        f"AND {declared.share_count} IS NOT NULL"
        f") ranked WHERE n = 1"
        f"), valued AS ("
        f"SELECT c.{time}, c.{security}, c.{declared.close} * k.{declared.share_count} AS cap "
        f"FROM closes c ASOF JOIN counts k "
        f"ON c.{security} = k.{security} AND c.{time} > k.{declared.filed} "
        f"WHERE c.{time} - k.{declared.filed} <= {int(pool.age_days)}"
        f") "
        f"SELECT c.{time} AS trade_date, n.{symbol}, c.cap "
        f"FROM valued c JOIN held n ON n.{security} = c.{security} AND {covers_day}"
    )


def _runs(declared: UniverseSql, picked: str) -> str:
    symbol = declared.symbol
    return (
        f"WITH sessions AS ({_sessions(declared)}), "
        f"picked AS ("
        f"SELECT p.{symbol}, p.trade_date, s.idx FROM ({picked}) p "
        f"JOIN sessions s ON s.{declared.time} = p.trade_date"
        f"), marked AS ("
        f"SELECT {symbol}, trade_date, "
        f"CASE WHEN lag({symbol}) OVER ordered IS DISTINCT FROM {symbol} "
        f"OR lag(idx) OVER ordered IS DISTINCT FROM idx - 1 THEN 1 ELSE 0 END AS opened "
        f"FROM picked WINDOW ordered AS (ORDER BY {symbol}, trade_date)"
        f"), grouped AS ("
        f"SELECT {symbol}, trade_date, "
        f"sum(opened) OVER (ORDER BY {symbol}, trade_date) AS run FROM marked"
        f") "
        f"SELECT {symbol}, min(trade_date) AS _open, max(trade_date) AS _close "
        f"FROM grouped GROUP BY {symbol}, run"
    )


def _clipped_members(declared: UniverseSql, spans: str) -> str:
    return (
        f"SELECT {declared.symbol} AS entity, "
        f"coalesce(_open, CAST(start_date AS DATE)) AS first, "
        f"_close AS last FROM ({spans}) spans "
        f"WHERE (start_date IS NULL OR _close IS NULL OR _close >= CAST(start_date AS DATE)) "
        f"AND (end_date IS NULL OR _open IS NULL OR _open <= CAST(end_date AS DATE))"
    )


def _known_sql(column: str, kind: str, as_of: str, zone: str) -> str:
    """SQL twin of :func:`equitylake_core.read.known_by`."""
    quoted_zone = zone.replace("'", "''")
    if kind == "DATE":
        return (
            f"CASE WHEN typeof({as_of}) IN ('DATE', 'VARCHAR') "
            f"THEN {column} <= CAST({as_of} AS DATE) "
            f"ELSE {column} < CAST(timezone('{quoted_zone}', CAST({as_of} AS TIMESTAMPTZ)) AS DATE) "
            f"END"
        )
    return (
        f"CASE WHEN typeof({as_of}) IN ('DATE', 'VARCHAR') "
        f"THEN {column} < CAST("
        f"(CAST({as_of} AS DATE) + INTERVAL 1 DAY) AS TIMESTAMP) AT TIME ZONE '{quoted_zone}' "
        f"ELSE {column} <= CAST({as_of} AS TIMESTAMPTZ) END"
    )
