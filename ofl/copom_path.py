"""What the market expected of each Copom meeting: the Selic in DI futures and the chances in Copom options.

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
import re
from collections.abc import Iterable, Sequence
from datetime import date
from decimal import Decimal
from operator import attrgetter
from typing import Literal, NamedTuple

from ofl.business_calendar import business_days_between
from ofl.copom_calendar import CopomMeeting, YearCalendar
from ofl.futures_contract import MONTH_LETTERS, contract_month
from ofl.interest_rate_curve import (
    CURVE_RULES,
    FuturesQuote,
    basis_point_change,
    whole_basis_points,
)

# Scales of the fit, in log rates: half a basis point on a contract weighs as much as a jump of 0.25 at a meeting.
CONTRACT_ERROR = 0.00005
USUAL_JUMP = 0.0025
# The rate in force today is known, so the fit may hardly move it.
KNOWN_RATE_ERROR = 1e-7

BASIS_POINTS_A_UNIT = 10_000

_OPTION_CODE = re.compile(rf"CPM([{MONTH_LETTERS}])([0-9]{{2}})C([0-9]{{6}})")
_CENTURY = 2000
# The last three digits of a code are tenths of a basis point around 100.000, which means no change.
_NO_CHANGE_STRIKE = 100_000
_STRIKE_UNITS_A_BASIS_POINT = 10

MissingReason = Literal[
    "calendar_not_published",
    "no_usable_contract",
    "past_last_contract",
    "no_options",
    "no_price_for_decision",
    "no_trade_date_before",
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
    missing: MissingReason | None


class ContractFit(NamedTuple):
    """How far the estimated path is from the rate of one contract, in basis points, always positive."""

    symbol: str
    error: float


class SelicPath(NamedTuple):
    """The estimate of one trade date: every meeting still to take effect and every contract used."""

    trade_date: date
    rates: tuple[MeetingRate, ...]
    fits: tuple[ContractFit, ...]


class OptionQuote(NamedTuple):
    """One Copom option on one trade date. The reference price, in percent, is None when B3 gave none."""

    symbol: str
    reference_price: float | None
    contracts_traded: int


class DecisionChances(NamedTuple):
    """The chances of one meeting on one trade date, in percent, as published: they may not add up to 100.

    ``prices`` holds the change of the target in basis points and its price, from the deepest cut up.
    """

    trade_date: date
    meeting: str
    meeting_date: date | None
    prices: tuple[tuple[int, float], ...]
    cut: float | None
    keep: float | None
    hike: float | None
    total: float | None
    contracts_traded: int
    missing: MissingReason | None


class SurveyForecast(NamedTuple):
    """The Focus median for one meeting, with the day the central bank published it."""

    survey_date: date
    published_date: date
    meeting: str
    median: float


class Decision(NamedTuple):
    """The target set at one meeting and the one before it."""

    meeting: str
    meeting_date: date
    target: float
    previous_target: float


class DecisionEve(NamedTuple):
    """What was known before the day of one decision. ``change`` is in basis points."""

    decision: Decision
    change: int
    forecast: SurveyForecast | None
    trade_date: date | None
    di_rate: float | None
    di_missing: MissingReason | None
    chance: float | None
    chance_missing: MissingReason | None


class _MeetingAhead(NamedTuple):
    name: str
    meeting: CopomMeeting
    announced: bool


def estimate_selic_path(
    trade_date: date,
    quotes: Iterable[FuturesQuote],
    calendars: Sequence[YearCalendar],
    selic: SelicLevel,
) -> SelicPath:
    """The Selic after each meeting ahead, from the DI1 contracts of ``trade_date``."""
    ahead = _meetings_ahead(trade_date, calendars)
    starts = [each.meeting.effective_date for each in ahead if each.announced]
    contracts = _usable_contracts(trade_date, quotes, calendars)
    if not contracts:
        no_rates = tuple(_meeting_rate(each, None, "no_usable_contract") for each in ahead)
        return SelicPath(trade_date, no_rates, ())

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
    rates = []
    for position, each in enumerate(ahead):
        if each.announced and each.meeting.effective_date < last_expiry:
            rates.append(_meeting_rate(each, estimated[position], None))
        else:
            rates.append(_meeting_rate(each, None, "past_last_contract"))
    return SelicPath(trade_date, tuple(rates), fits)


def decision_chances(
    trade_date: date, quotes: Iterable[OptionQuote], calendars: Sequence[YearCalendar]
) -> list[DecisionChances]:
    """The chance of each decision at every meeting ahead, from the option prices of ``trade_date``."""
    by_month: dict[tuple[int, int], list[tuple[int, OptionQuote]]] = {}
    for quote in quotes:
        code = _OPTION_CODE.fullmatch(quote.symbol)
        if code is None:
            continue
        month = (_CENTURY + int(code[2]), MONTH_LETTERS.index(code[1]) + 1)
        change = round((int(code[3]) - _NO_CHANGE_STRIKE) / _STRIKE_UNITS_A_BASIS_POINT)
        by_month.setdefault(month, []).append((change, quote))
    return [
        _meeting_chances(
            trade_date,
            each,
            by_month.get((each.meeting.date.year, each.meeting.date.month), []),
        )
        for each in _meetings_ahead(trade_date, calendars)
    ]


def decision_eves(
    decisions: Iterable[Decision],
    forecasts: Sequence[SurveyForecast],
    paths: Sequence[SelicPath],
    chances: Sequence[DecisionChances],
) -> list[DecisionEve]:
    """What Focus, the DI estimate and the options said before each decision.

    DI and options are of the last trade date before the meeting day, even when it has no value: an older
    one would pass for the eve. The survey is the last one already published, not the last one collected.
    """
    return [_decision_eve(decision, forecasts, paths, chances) for decision in decisions]


def _meetings_ahead(trade_date: date, calendars: Sequence[YearCalendar]) -> list[_MeetingAhead]:
    """Meetings whose decision is not in force yet, the one of ``trade_date`` included, in order."""
    return [
        _MeetingAhead(name, meeting, calendar.is_public_on(trade_date))
        for calendar in sorted(calendars, key=attrgetter("year"))
        for name, meeting in calendar.named_meetings()
        if meeting.effective_date > trade_date
    ]


def _usable_contracts(
    trade_date: date, quotes: Iterable[FuturesQuote], calendars: Sequence[YearCalendar]
) -> list[FuturesQuote]:
    """The traded DI1 contracts that depend only on announced meetings, by expiry."""
    announced_years = [calendar.year for calendar in calendars if calendar.is_public_on(trade_date)]
    last_expiry = date(max(announced_years, default=trade_date.year) + 1, 1, 31)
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
    """Gaussian elimination. The known rate and the jumps make the matrix positive definite, so no pivoting."""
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
    ahead: _MeetingAhead, rate: float | None, missing: MissingReason | None
) -> MeetingRate:
    if not ahead.announced:
        return MeetingRate(ahead.name, None, None, "calendar_not_published")
    return MeetingRate(ahead.name, ahead.meeting.date, rate, missing)


def _meeting_chances(
    trade_date: date, ahead: _MeetingAhead, options: Sequence[tuple[int, OptionQuote]]
) -> DecisionChances:
    meeting_date = ahead.meeting.date if ahead.announced else None
    prices = sorted(
        (change, quote.reference_price)
        for change, quote in options
        if quote.reference_price is not None
    )
    if not ahead.announced or not prices:
        missing: MissingReason = "no_options" if ahead.announced else "calendar_not_published"
        return DecisionChances(
            trade_date, ahead.name, meeting_date, (), None, None, None, None, 0, missing
        )
    return DecisionChances(
        trade_date=trade_date,
        meeting=ahead.name,
        meeting_date=meeting_date,
        prices=tuple(prices),
        cut=_decimal_sum(price for change, price in prices if change < 0),
        keep=_decimal_sum(price for change, price in prices if change == 0),
        hike=_decimal_sum(price for change, price in prices if change > 0),
        total=_decimal_sum(price for _, price in prices),
        contracts_traded=sum(quote.contracts_traded for _, quote in options),
        missing=None,
    )


def _decimal_sum(prices: Iterable[float]) -> float:
    """The sum on the decimal digits B3 published, without binary noise."""
    return float(sum((Decimal(str(price)) for price in prices), Decimal(0)))


def _decision_eve(
    decision: Decision,
    forecasts: Sequence[SurveyForecast],
    paths: Sequence[SelicPath],
    chances: Sequence[DecisionChances],
) -> DecisionEve:
    change = whole_basis_points(basis_point_change(decision.target, decision.previous_target))
    published = [
        forecast
        for forecast in forecasts
        if forecast.meeting == decision.meeting and forecast.published_date < decision.meeting_date
    ]
    forecast = max(published, key=attrgetter("survey_date"), default=None)
    earlier_paths = [path for path in paths if path.trade_date < decision.meeting_date]
    path = max(earlier_paths, key=attrgetter("trade_date"), default=None)
    if path is None:
        missing: MissingReason = "no_trade_date_before"
        return DecisionEve(decision, change, forecast, None, None, missing, None, missing)

    di = next(rate for rate in path.rates if rate.meeting == decision.meeting)
    options = next(
        (
            day
            for day in chances
            if day.trade_date == path.trade_date and day.meeting == decision.meeting
        ),
        None,
    )
    chance, chance_missing = _chance_of(change, options)
    return DecisionEve(
        decision, change, forecast, path.trade_date, di.rate, di.missing, chance, chance_missing
    )


def _chance_of(
    change: int, options: DecisionChances | None
) -> tuple[float | None, MissingReason | None]:
    if options is None:
        return None, "no_options"
    if options.missing is not None:
        return None, options.missing
    price = dict(options.prices).get(change)
    return price, "no_price_for_decision" if price is None else None
