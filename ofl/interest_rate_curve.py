"""Interest rate curves on 252 business days: rates at a term, forward rates and implied inflation.

Rates are in percent a year, compounded over 252 business days, and terms are whole business days. A curve is a
sequence of vertices from the shortest term to the longest. Between two vertices the forward rate is constant
(flat-forward). Nothing is extrapolated: a term before the first vertex or after the last has no rate.

The term of a vertex counts the holidays the market knew on the trade date, because a rate gives back its published
price only with them.
"""

from __future__ import annotations

import math
from bisect import bisect_left
from collections.abc import Iterator, Sequence, Set
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from typing import Literal, NamedTuple

import polars as pl

from ofl.business_calendar import add_business_days, business_days_between
from ofl.futures_contract import RateFuture, contract_month

BUSINESS_DAYS_A_YEAR = 252

FIXED_TERMS_IN_YEARS = (1, 2, 3, 4, 5, 7, 10)

JANUARY = 1

# Rates computed from others carry binary noise far below this step, and it must not decide which way a half goes.
_BASIS_POINT_NOISE = Decimal("0.000001")


@dataclass(frozen=True)
class CurveRule:
    """Which contracts of a product form its curve, and which of those are shown one by one."""

    minimum_calendar_days: int
    minimum_contracts_traded: int
    shown_months: frozenset[int]


CURVE_RULES: dict[RateFuture, CurveRule] = {
    "DI1": CurveRule(
        minimum_calendar_days=30,
        minimum_contracts_traded=10_000,
        shown_months=frozenset({1, 4, 7, 10}),
    ),
    "DAP": CurveRule(
        minimum_calendar_days=365,
        minimum_contracts_traded=1_000,
        shown_months=frozenset(range(1, 13)),
    ),
}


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


CurveName = Literal["nominal", "real"]


class TermDay(NamedTuple):
    """The rates at one fixed term on one trade date, each None when no two vertices enclose the term."""

    trade_date: date
    term_years: int
    term_date: date
    nominal_rate: float | None
    real_rate: float | None
    implied_inflation: float | None


TERM_DAY_SCHEMA = {
    "trade_date": pl.Date,
    "term_years": pl.Int32,
    "term_date": pl.Date,
    "nominal_rate": pl.Float64,
    "real_rate": pl.Float64,
    "implied_inflation": pl.Float64,
}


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


def fixed_terms(
    trade_date: date, nominal_curve: Sequence[Vertex], real_curve: Sequence[Vertex]
) -> Iterator[TermDay]:
    """The rates of both curves at every fixed term, on terms that end on the calendar known on the trade date."""
    for years in FIXED_TERMS_IN_YEARS:
        days = years * BUSINESS_DAYS_A_YEAR
        yield TermDay(
            trade_date=trade_date,
            term_years=years,
            term_date=add_business_days(trade_date, days, known_on=trade_date),
            nominal_rate=rate_at(nominal_curve, days),
            real_rate=rate_at(real_curve, days),
            implied_inflation=implied_inflation_at(nominal_curve, real_curve, days),
        )


def curve_quotes(
    quotes: Sequence[FuturesQuote], product: RateFuture, trade_date: date
) -> list[FuturesQuote]:
    """The contracts of ``product`` that form its curve, by expiry: all with the minimum term, traded or not.

    B3 publishes a settlement rate for contracts without trades too, and the curve interpolates through them.
    """
    shortest = CURVE_RULES[product].minimum_calendar_days
    long_enough = (
        quote
        for quote in quotes
        if contract_month(quote.symbol, product) is not None
        and (quote.expiry - trade_date).days >= shortest
    )
    return sorted(long_enough, key=lambda quote: quote.expiry)


def curve_vertices(
    quotes: Sequence[FuturesQuote], product: RateFuture, trade_date: date
) -> list[Vertex]:
    """The curve of ``product`` on a trade date, from its shortest term to its longest."""
    return [
        Vertex(business_days_between(trade_date, quote.expiry, known_on=trade_date), quote.rate)
        for quote in curve_quotes(quotes, product, trade_date)
    ]


def liquid_quotes(
    quotes: Sequence[FuturesQuote], product: RateFuture, trade_date: date
) -> list[FuturesQuote]:
    """The contracts of the curve that traded enough to be shown one by one; for DI1, only the quarterly ones."""
    rule = CURVE_RULES[product]
    return [
        quote
        for quote in curve_quotes(quotes, product, trade_date)
        if quote.contracts_traded >= rule.minimum_contracts_traded
        and _expires_in(quote, product, rule.shown_months)
    ]


def january_di_quotes(quotes: Sequence[FuturesQuote], trade_date: date) -> list[FuturesQuote]:
    """The liquid DI1 contracts of January, between which the forward rates of the curve are read."""
    return [
        quote
        for quote in liquid_quotes(quotes, "DI1", trade_date)
        if _expires_in(quote, "DI1", {JANUARY})
    ]


def basis_point_change(rate: float, earlier_rate: float) -> Decimal:
    """The change between two rates in basis points, on the decimal digits of the source.

    It is rounded to a millionth of a basis point, which clears the binary noise of rates computed from others.

    Subtracting binary floats can leave a half point slightly short, and it then rounds the wrong way.
    """
    change = (Decimal(str(rate)) - Decimal(str(earlier_rate))) * 100
    return change.quantize(_BASIS_POINT_NOISE)


def whole_basis_points(change: Decimal) -> int:
    """A change in whole basis points. A half goes away from zero, so a rise and a fall round alike."""
    return int(change.quantize(Decimal(1), rounding=ROUND_HALF_UP))


def _expires_in(quote: FuturesQuote, product: RateFuture, months: Set[int]) -> bool:
    year_and_month = contract_month(quote.symbol, product)
    return year_and_month is not None and year_and_month[1] in months


def _log_growth(vertex: Vertex) -> float:
    return vertex.business_days / BUSINESS_DAYS_A_YEAR * math.log1p(vertex.rate / 100)


def _annual_rate(log_growth: float, business_days: int) -> float:
    return math.expm1(log_growth * BUSINESS_DAYS_A_YEAR / business_days) * 100
