"""Decide one security's session from what several sources said about it.

A source's reading is an :class:`Observation`. How the sources differ (a
volume rounded to lots, a block trade counted or not) is declared once, per
endpoint, in :data:`PROFILES`. The rules then ask whether a single answer
explains every reading:

* :func:`resolve_print`: how many shares traded, and for how much;
* :func:`resolve_session`: whether it traded, was open without a trade, or
  was halted;
* :func:`resolve_pre_close`: the previous close, where no corporate action
  makes it differ from the last close;
* :func:`carried_factor`: the adjustment factor of a session the lake missed.

A rule never votes and never ranks sources. Readings no single answer can
explain are ``disputed``, with the reason, and nothing is to be written for
them. One party is not a vendor: an issuer states its own halt first-hand, and a
vendor's "open" beside a zero volume does not outweigh it. A session a source does not mention is not a reading: only an explicit
halt flag or an explicit zero says there was no trade.

Pure functions: nothing here reads or writes a lake.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Generic, Literal, TypeVar

__all__ = [
    "Block",
    "Decision",
    "Observation",
    "PROFILES",
    "Print",
    "Profile",
    "resolve_print",
    "resolve_session",
    "RULE_VERSIONS",
    "Session",
    "carried_factor",
    "resolve_pre_close",
]

Prices = tuple[Decimal, Decimal, Decimal, Decimal]
_YUAN = Decimal(1)
#: Raised when a rule can answer the same readings differently.
#: ``missing_print`` adds a bar the lake lacked, with its factor.
RULE_VERSIONS = {"print": 1, "session": 1, "missing_print": 1}
T = TypeVar("T")


@dataclass(frozen=True)
class Profile:
    """What an endpoint's volume means."""

    #: Who the reading comes from. Two endpoints of one origin are one witness.
    origin: str
    #: The lake's ``source`` label for its rows.
    label: str
    #: Shares the volume is rounded to, either way.
    unit: int = 1
    #: Whether a Beijing volume counts the day's block trades. Shanghai and
    #: Shenzhen daily volumes never do. ``unknown``: it has been seen both ways.
    beijing_blocks: Literal["counted", "unknown"] = "counted"
    #: Its volume covers the auction and is comparable with the others'.
    volume: bool = True


#: Keyed by endpoint, not by the lake's ``source``: that label covers several.
PROFILES: dict[str, Profile] = {
    "exchange_dayk": Profile("exchange", "exchange"),
    "bse_board": Profile("exchange", "bse"),
    # SZSE's historical quote report: whole lots, and trades outside the
    # auction are in it. Evidence of prices only.
    "szse_report": Profile("exchange", "exchange", unit=100, volume=False),
    "baostock": Profile("baostock", "baostock"),
    "ths": Profile("ths", "ths"),
    "ths_official": Profile("ths", "ths_official"),
    "sina": Profile("sina", "sina", beijing_blocks="unknown"),
    "tencent": Profile("tencent", "tencent", unit=100),
    "tdx": Profile("tdx", "tdx_protocol", unit=100),
    # The issuer's own announcement (domain.halt_notice). Speaks of halts only.
    "issuer": Profile("issuer", "cninfo", volume=False),
}


@dataclass(frozen=True)
class Observation:
    """What one endpoint said about one security on one session.

    ``None`` is always "it did not say". ``trading`` and ``risk_warning`` are
    the source's own flags, never inferred from the numbers.
    """

    endpoint: str
    symbol: str
    trade_date: date
    prices: Prices | None = None  # open, high, low, close
    volume: Decimal | None = None
    amount: Decimal | None = None
    trading: bool | None = None
    risk_warning: bool | None = None
    #: The archived answer it was parsed from, and when that was fetched.
    ref: str | None = None
    fetched_at: datetime | None = None
    #: The previous close as the source states it, adjusted on an ex-date.
    pre_close: Decimal | None = None

    @property
    def profile(self) -> Profile:
        return PROFILES[self.endpoint]


@dataclass(frozen=True)
class Block:
    """The session's block trades: total shares and yuan."""

    shares: Decimal
    amount: Decimal


@dataclass(frozen=True)
class Print:
    prices: Prices
    volume: int
    amount: Decimal | None
    #: The endpoint whose volume and amount these are.
    volume_from: str
    amount_from: str | None


@dataclass(frozen=True)
class Session:
    state: Literal["traded", "no_print", "halted"]
    risk_warning: bool | None


@dataclass(frozen=True)
class Decision(Generic[T]):
    """``value`` when the readings settle it, otherwise why they do not."""

    value: T | None
    reason: str = ""
    endpoints: tuple[str, ...] = ()

    @property
    def disputed(self) -> bool:
        return self.value is None


def _one_cell(readings: Iterable[Observation]) -> list[Observation]:
    found = list(readings)
    if len({(o.symbol, o.trade_date) for o in found}) > 1:
        raise ValueError("observations of different sessions")
    for o in found:
        numbers = (*(o.prices or ()), o.volume, o.amount, o.pre_close)
        if any(n is not None and not (n.is_finite() and n >= 0) for n in numbers):
            raise ValueError(f"{o.endpoint}: invalid number")
    return sorted(found, key=lambda o: (list(PROFILES).index(o.endpoint), str(o)))


def _origins(readings: Iterable[Observation]) -> int:
    return len({o.profile.origin for o in readings})


def _amount(
    amounts: Sequence[tuple[str, Decimal]], prices: Prices, shares: Decimal
) -> tuple[str, Decimal]:
    """The most exact of turnovers already known to agree to the yuan."""
    _open, high, low, _close = prices
    if high == low:
        # One price all day: the turnover is known, and a vendor that cut it
        # to whole yuan is a yuan short of the exchange, which rounded it.
        exact = (low * shares).quantize(_YUAN, rounding=ROUND_HALF_UP)
        return min(amounts, key=lambda a: abs(a[1] - exact))

    def decimals(value: Decimal) -> int:
        return max(0, -int(value.normalize().as_tuple().exponent))

    return max(amounts, key=lambda a: decimals(a[1]))


def resolve_print(readings: Iterable[Observation], block: Block | None = None) -> Decision[Print]:
    """The one volume that explains every source's reading of a traded session."""
    seen = [o for o in _one_cell(readings) if o.prices and o.volume]
    names = tuple(o.endpoint for o in seen)

    def disputed(reason: str) -> Decision[Print]:
        return Decision(None, reason, names)

    if _origins(seen) < 2:
        return disputed("fewer than two sources")
    prices = seen[0].prices
    assert prices is not None
    if any(o.prices != prices for o in seen):
        return disputed("prices differ")
    open_, high, low, close = prices
    if not 0 < low <= min(open_, close) <= max(open_, close) <= high:
        return disputed("impossible prices")

    beijing = seen[0].symbol.endswith(".BJ")
    if block is not None and not beijing:
        return disputed("block trades are not part of this market's volume")
    blocks = block or Block(Decimal(0), Decimal(0))

    sized = [o for o in seen if o.profile.volume]
    exact = [
        o
        for o in sized
        if o.profile.unit == 1 and not (beijing and o.profile.beijing_blocks == "unknown")
    ]
    if not exact:
        return disputed("no exact volume")
    if _origins(sized) < 2:
        return disputed("one source of volume")
    total = exact[0].volume
    assert total is not None
    if any(o.volume != total for o in exact):
        return disputed("exact volumes differ")
    if total != total.to_integral_value():
        return disputed("fractional shares")
    for o in sized:
        may_be = {total}
        if beijing and o.profile.beijing_blocks == "unknown":
            may_be.add(total - blocks.shares)
        assert o.volume is not None
        if all(abs(o.volume - v) >= o.profile.unit for v in may_be):
            return disputed(f"{o.endpoint} volume unexplained")

    amounts = [
        (o.endpoint, o.amount)
        for o in sized
        if o.amount and not (beijing and o.profile.beijing_blocks == "unknown")
    ]
    if not amounts:
        return disputed("no turnover to check the volume against")
    # Some sources round turnover to the yuan and TDX sends a 32-bit float.
    values = [a for _, a in amounts]
    slack = max(_YUAN, max(values) / 10**7)
    if max(values) - min(values) > slack:
        return disputed("turnovers differ")
    endpoint, amount = _amount(amounts, prices, total)
    for o in sized:
        if o.amount and all(abs(o.amount - a) > slack for a in (amount, amount - blocks.amount)):
            return disputed(f"{o.endpoint} turnover unexplained")
    auction = total - blocks.shares
    # A block may be priced outside the day's range, so only the rest is held to it.
    if auction <= 0 or not (
        low * auction - _YUAN <= amount - blocks.amount <= high * auction + _YUAN
    ):
        return disputed("turnover outside the day's prices")
    return Decision(Print(prices, int(total), amount, exact[0].endpoint, endpoint), "", names)


def resolve_session(readings: Iterable[Observation]) -> Decision[Session]:
    """Whether the security traded, was open without a trade, or was halted."""
    seen = _one_cell(readings)
    traded, quiet, halted = [], [], []
    for o in seen:
        printed = bool(o.volume or o.amount)
        if o.trading is False:
            if printed:
                return Decision(None, f"{o.endpoint} reports a halt and a trade", (o.endpoint,))
            halted.append(o)
        elif printed:
            traded.append(o)
        elif o.volume is not None and o.amount is not None:
            quiet.append(o)
    names = tuple(o.endpoint for o in (*traded, *quiet, *halted))
    flags = {o.risk_warning for o in seen if o.risk_warning is not None}
    if len(flags) > 1:
        return Decision(None, "risk warnings differ", names)
    risk = next(iter(flags), None)

    def settled(state: Literal["traded", "no_print", "halted"]) -> Decision[Session]:
        return Decision(Session(state, risk), "", names)

    if traded:
        if quiet or halted:
            return Decision(None, "a trade against no trade", names)
        return settled("traded")
    # A halted security has zero volume too: a zero does not contradict the flag,
    # unless the same source says the security was open.
    if halted:
        if any(o.trading for o in quiet) and not any(o.endpoint == "issuer" for o in halted):
            return Decision(None, "halted against open", names)
        return settled("halted")
    if not quiet:
        return Decision(None, "no source speaks of the session", names)
    if _origins(quiet) < 2:
        return Decision(None, "one source of a zero", names)
    return settled("no_print")


def resolve_pre_close(
    readings: Iterable[Observation], last_close: Decimal | None, *, acted: bool
) -> Decision[Decimal]:
    """The previous close every source states, confirmed by the last close.

    *acted*: a corporate action took effect since the last close, so the two
    need not agree and nothing here can confirm the stated one.
    """
    stated = [o for o in _one_cell(readings) if o.pre_close]
    names = tuple(o.endpoint for o in stated)
    values = {o.pre_close for o in stated}
    if not values:
        return Decision(None, "no source states it", names)
    if len(values) > 1:
        return Decision(None, "sources differ", names)
    if last_close is None:
        return Decision(None, "no earlier close", names)
    if acted:
        return Decision(None, "a corporate action in between", names)
    if values != {last_close}:
        return Decision(None, "not the last close", names)
    return Decision(last_close, "", names)


def carried_factor(before: float | None, after: float | None, *, acted: bool) -> Decision[float]:
    """The factor of a session between two known ones: theirs, if nothing happened.

    *before* is ``None`` when the lake holds nothing earlier; the series then
    starts here, at one. *acted*: a corporate action took effect after the
    earlier session (or the listing) and up to the later one.

    Held out against every factor of a full lake (21 million sessions, and
    gaps of up to 250 of them), this was never wrong.
    """
    if after is None:
        return Decision(None, "no factor after the gap")
    if acted:
        return Decision(None, "a corporate action in the gap")
    if before is None:
        before = 1.0
    if abs(after - before) > 1e-9 * abs(before):
        return Decision(None, "the factor changes across the gap")
    return Decision(before)
