"""The Selic the market expected after each Copom meeting, estimated from DI futures.

The Selic after each meeting is a smoothed estimate, not a quote. It assumes that:

- the overnight rate moves only on the first day a decision is in force, and keeps its current gap to the target;
- a DI1 rate is the average overnight rate until its expiry, with no correction for the risk premium;
- between two paths that explain the contracts equally well, the one with smaller jumps is right.

Only DI1 contracts with the minimum trading of ``CURVE_RULES`` count, and only up to the January after the last
announced calendar: a later one also depends on meetings nobody had dates for. A meeting appears by its date only
from the day its calendar was announced. Rates are in percent a year, over 252 business days.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from datetime import date
from operator import attrgetter
from typing import Literal, NamedTuple

from ofl.business_calendar import business_days_between
from ofl.copom_calendar import MeetingAhead, YearCalendar, meetings_ahead
from ofl.futures_contract import contract_month
from ofl.interest_rate_curve import (
    CURVE_RULES,
    FuturesQuote,
)

# Scales of the fit, in log rates: half a basis point on a contract weighs as much as a jump of 0.25 at a meeting.
CONTRACT_ERROR = 0.00005
USUAL_JUMP = 0.0025
# The rate in force today is known, so the fit may hardly move it.
KNOWN_RATE_ERROR = 1e-7

BASIS_POINTS_A_UNIT = 10_000

# In basis points. A path that misses a contract by more than this no longer explains the market of the day.
MAXIMUM_FIT_ERROR = 3.0

MissingRate = Literal[
    "calendar_not_published",
    "no_usable_contract",
    "past_last_contract",
    "poor_fit",
    "target_not_published",
]


class SelicLevel(NamedTuple):
    """The target in force on a trade date and the effective overnight rate, annualised, under that target."""

    target: float
    effective: float


class MeetingRate(NamedTuple):
    """The Selic target estimated after one meeting, or why there is none. An unannounced meeting has no date."""

    meeting: str
    meeting_date: date | None
    rate: float | None
    missing: MissingRate | None


class ContractFit(NamedTuple):
    """How far the estimated path is from the rate of one contract, in basis points, always positive."""

    symbol: str
    error: float


class SelicPath(NamedTuple):
    """The estimate of one trade date: every meeting still to take effect and every contract used."""

    trade_date: date
    rates: tuple[MeetingRate, ...]
    fits: tuple[ContractFit, ...]


def estimate_selic_path(
    trade_date: date,
    quotes: Iterable[FuturesQuote],
    calendars: Sequence[YearCalendar],
    selic: SelicLevel | None,
) -> SelicPath:
    """The Selic after each meeting ahead, from the DI1 contracts of ``trade_date``.

    When one contract is missed by more than ``MAXIMUM_FIT_ERROR``, the day keeps its fits and has no rate.
    ``selic`` is None while the target of the decision in force is not published, and the day then has no rate.
    """
    ahead = meetings_ahead(trade_date, calendars)
    starts = [each.meeting.effective_date for each in ahead if each.announced]
    if selic is None:
        return _path_without_rates(trade_date, ahead, "target_not_published")
    contracts = _usable_contracts(trade_date, quotes, calendars)
    if not contracts:
        return _path_without_rates(trade_date, ahead, "no_usable_contract")

    shares = [_period_shares(trade_date, starts, contract.expiry) for contract in contracts]
    log_rates = _smoothest_log_rates(shares, contracts, selic.effective)
    fits = tuple(
        ContractFit(contract.symbol, _fit_error(contract, share, log_rates))
        for contract, share in zip(contracts, shares, strict=True)
    )
    gap = selic.target - selic.effective
    # Announced calendars come first, so the rates line up with the first meetings and the rest have none.
    estimated = [math.expm1(log_rate) * 100 + gap for log_rate in log_rates[1:]]
    last_expiry = contracts[-1].expiry
    is_poor_fit = max(fit.error for fit in fits) > MAXIMUM_FIT_ERROR
    rates = []
    for position, each in enumerate(ahead):
        if not each.announced or each.meeting.effective_date >= last_expiry:
            rates.append(_meeting_rate(each, None, "past_last_contract"))
        elif is_poor_fit:
            rates.append(_meeting_rate(each, None, "poor_fit"))
        else:
            rates.append(_meeting_rate(each, estimated[position], None))
    return SelicPath(trade_date, tuple(rates), fits)


def _path_without_rates(
    trade_date: date, ahead: Sequence[MeetingAhead], missing: MissingRate
) -> SelicPath:
    return SelicPath(trade_date, tuple(_meeting_rate(each, None, missing) for each in ahead), ())


def _usable_contracts(
    trade_date: date, quotes: Iterable[FuturesQuote], calendars: Sequence[YearCalendar]
) -> list[FuturesQuote]:
    """The traded DI1 contracts that depend only on announced meetings, by expiry.

    The minimum term of ``CURVE_RULES`` is not applied: it decides which contracts are drawn as a curve. Here a
    contract about to expire covers only today's rate and the next decisions, and its error weighs as any other.
    """
    announced_years = [calendar.year for calendar in calendars if calendar.is_public_on(trade_date)]
    last_expiry = date(max(announced_years) + 1, 1, 31)
    usable = [
        quote
        for quote in quotes
        if contract_month(quote.symbol, "DI1") is not None
        and quote.contracts_traded >= CURVE_RULES["DI1"].minimum_contracts_traded
        and trade_date < quote.expiry <= last_expiry
    ]
    return sorted(usable, key=attrgetter("expiry"))


def _period_shares(trade_date: date, starts: Sequence[date], expiry: date) -> list[float]:
    """The part of the contract's business days under today's rate and under each decision."""
    edges = [min(day, expiry) for day in (trade_date, *starts, expiry)]
    days = [
        business_days_between(start, end, known_on=trade_date)
        for start, end in zip(edges, edges[1:], strict=False)
    ]
    return [count / sum(days) for count in days]


def _smoothest_log_rates(
    shares: Sequence[Sequence[float]], contracts: Sequence[FuturesQuote], effective_rate: float
) -> list[float]:
    """Weighted least squares over the contracts, the jumps between meetings and the rate known today."""
    size = len(shares[0])
    equations = [
        (share, math.log1p(contract.rate / 100), CONTRACT_ERROR)
        for share, contract in zip(shares, contracts, strict=True)
    ]
    for position in range(1, size):
        jump = [0.0] * size
        jump[position - 1] = -1.0
        jump[position] = 1.0
        equations.append((jump, 0.0, USUAL_JUMP))
    today = [1.0] + [0.0] * (size - 1)
    equations.append((today, math.log1p(effective_rate / 100), KNOWN_RATE_ERROR))

    matrix = [
        [sum(row[i] * row[j] / scale**2 for row, _, scale in equations) for j in range(size)]
        for i in range(size)
    ]
    values = [
        sum(row[i] * value / scale**2 for row, value, scale in equations) for i in range(size)
    ]
    return _solve(matrix, values)


def _solve(matrix: list[list[float]], values: list[float]) -> list[float]:
    """Gaussian elimination. The known rate and the jumps make the matrix positive definite, so no pivoting.

    It is written out because numpy is not a declared dependency of the project.
    """
    size = len(values)
    rows = [[*row, value] for row, value in zip(matrix, values, strict=True)]
    for column in range(size):
        for below in range(column + 1, size):
            factor = rows[below][column] / rows[column][column]
            pairs = zip(rows[below], rows[column], strict=True)
            rows[below] = [value - factor * pivot for value, pivot in pairs]
    solution = [0.0] * size
    for position in reversed(range(size)):
        solved = sum(rows[position][j] * solution[j] for j in range(position + 1, size))
        solution[position] = (rows[position][size] - solved) / rows[position][position]
    return solution


def _fit_error(
    contract: FuturesQuote, shares: Sequence[float], log_rates: Sequence[float]
) -> float:
    average = sum(share * log_rate for share, log_rate in zip(shares, log_rates, strict=True))
    return abs(math.expm1(average) - contract.rate / 100) * BASIS_POINTS_A_UNIT


def _meeting_rate(
    ahead: MeetingAhead, rate: float | None, missing: MissingRate | None
) -> MeetingRate:
    if not ahead.announced:
        return MeetingRate(ahead.name, None, None, "calendar_not_published")
    return MeetingRate(ahead.name, ahead.meeting.date, rate, missing)
