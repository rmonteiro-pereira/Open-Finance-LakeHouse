"""Interest rate curves on 252 business days: rates at a term, forward rates and implied inflation.

Rates are in percent a year, compounded over 252 business days, and terms are whole business days. A curve is a
sequence of vertices from the shortest term to the longest. Between two vertices the forward rate is constant
(flat-forward). Nothing is extrapolated: a term before the first vertex or after the last has no rate.

The functions do not count days. Take the term of a vertex from ``business_days_between`` with ``known_on`` set to
the trade date: a rate gives back its published price only with the holidays the market knew on that day.
"""

from __future__ import annotations

import math
from bisect import bisect_left
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal

BUSINESS_DAYS_A_YEAR = 252

# Shortest time to expiry of a contract in a curve, in calendar days.
MINIMUM_CALENDAR_DAYS = {"DI1": 30, "DAP": 365}

# Contracts traded in the day from which a contract is shown on its own.
MINIMUM_CONTRACTS_TRADED = {"DI1": 10_000, "DAP": 1_000}

# January, April, July and October.
QUARTERLY_MONTH_LETTERS = "FJNV"

# Rates computed from others carry binary noise far below this step, and it must not decide which way a half goes.
_BASIS_POINT_NOISE = Decimal("0.000001")


@dataclass(frozen=True)
class Vertex:
    """A quoted rate, in percent a year, at a term in business days."""

    business_days: int
    rate: float


@dataclass(frozen=True)
class FuturesQuote:
    """One DI1 or DAP contract on one trade date, with B3's settlement rate in percent a year."""

    symbol: str
    expiry: date
    rate: float
    contracts_traded: int


def forward_rate(near: Vertex, far: Vertex) -> float:
    """The rate, in percent a year, for the period between the terms of two vertices."""
    if far.business_days <= near.business_days:
        raise ValueError(
            f"no period from {near.business_days} to {far.business_days} business days"
        )
    growth = _log_growth(far) - _log_growth(near)
    return _annual_rate(growth, far.business_days - near.business_days)


def forward_rates(curve: Sequence[Vertex]) -> list[float]:
    """The rate of each step of the curve: from today to the first vertex, then from each vertex to the next."""
    if not curve:
        return []
    steps = zip(curve, curve[1:], strict=False)
    return [curve[0].rate, *(forward_rate(near, far) for near, far in steps)]


def rate_at(curve: Sequence[Vertex], business_days: int) -> float | None:
    """The rate at a term, or None when the curve does not reach it. A vertex keeps its quoted rate exactly."""
    position = bisect_left(curve, business_days, key=lambda vertex: vertex.business_days)
    if position == len(curve):
        return None
    far = curve[position]
    if far.business_days == business_days:
        return far.rate
    if position == 0:
        return None
    near = curve[position - 1]
    step = Vertex(business_days - near.business_days, forward_rate(near, far))
    return _annual_rate(_log_growth(near) + _log_growth(step), business_days)


def implied_inflation(nominal_rate: float, real_rate: float) -> float:
    """The inflation, in percent a year, that makes a nominal and a real rate pay the same."""
    return ((1 + nominal_rate / 100) / (1 + real_rate / 100) - 1) * 100


def implied_inflation_at(
    nominal_curve: Sequence[Vertex], real_curve: Sequence[Vertex], business_days: int
) -> float | None:
    """The implied inflation at a term, or None when either curve does not reach it."""
    nominal_rate = rate_at(nominal_curve, business_days)
    real_rate = rate_at(real_curve, business_days)
    if nominal_rate is None or real_rate is None:
        return None
    return implied_inflation(nominal_rate, real_rate)


def curve_quotes(
    quotes: Sequence[FuturesQuote], product: str, trade_date: date
) -> list[FuturesQuote]:
    """The contracts of ``product`` that form its curve, by expiry: all with the minimum term, traded or not.

    B3 publishes a settlement rate for contracts without trades too, and the curve interpolates through them.
    """
    shortest = MINIMUM_CALENDAR_DAYS[product]
    long_enough = (
        quote
        for quote in quotes
        if quote.symbol.startswith(product) and (quote.expiry - trade_date).days >= shortest
    )
    return sorted(long_enough, key=lambda quote: quote.expiry)


def liquid_quotes(
    quotes: Sequence[FuturesQuote], product: str, trade_date: date
) -> list[FuturesQuote]:
    """The contracts of the curve that traded enough to be shown one by one; for DI1, only the quarterly ones."""
    return [
        quote
        for quote in curve_quotes(quotes, product, trade_date)
        if quote.contracts_traded >= MINIMUM_CONTRACTS_TRADED[product]
        and (product != "DI1" or _month_letter(quote) in QUARTERLY_MONTH_LETTERS)
    ]


def january_di_quotes(quotes: Sequence[FuturesQuote], trade_date: date) -> list[FuturesQuote]:
    """The liquid DI1 contracts of January, between which the forward rates of the curve are read."""
    return [
        quote for quote in liquid_quotes(quotes, "DI1", trade_date) if _month_letter(quote) == "F"
    ]


def basis_point_change(rate: float | Decimal, earlier_rate: float | Decimal) -> Decimal:
    """The change between two rates in basis points, on the decimal digits of the source.

    Subtracting binary floats can leave a half point slightly short, and it then rounds the wrong way.
    """
    change = (Decimal(str(rate)) - Decimal(str(earlier_rate))) * 100
    return change.quantize(_BASIS_POINT_NOISE)


def whole_basis_points(change: Decimal) -> int:
    """A change in whole basis points. A half goes away from zero, so a rise and a fall round alike."""
    return int(change.quantize(Decimal(1), rounding=ROUND_HALF_UP))


def _month_letter(quote: FuturesQuote) -> str:
    return quote.symbol[3]


def _log_growth(vertex: Vertex) -> float:
    return vertex.business_days / BUSINESS_DAYS_A_YEAR * math.log1p(vertex.rate / 100)


def _annual_rate(log_growth: float, business_days: int) -> float:
    return math.expm1(log_growth * BUSINESS_DAYS_A_YEAR / business_days) * 100
