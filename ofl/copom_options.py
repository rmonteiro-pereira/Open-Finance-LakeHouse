"""The chance of each Copom decision, read from the reference prices of B3's Copom options.

An option pays when the target changes by exactly its strike, so its price in percent is read as the chance of that
change. The prices are kept as B3 published them: they include a risk premium and may not add up to 100.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from datetime import date
from decimal import Decimal
from typing import Literal, NamedTuple

from ofl.copom_calendar import MeetingAhead, YearCalendar, meetings_ahead
from ofl.futures_contract import MONTH_LETTERS

_OPTION_CODE = re.compile(rf"CPM([{MONTH_LETTERS}])([0-9]{{2}})C([0-9]{{6}})")
_CENTURY = 2000
# The last three digits of a code are tenths of a basis point around 100.000, which means no change.
_NO_CHANGE_STRIKE = 100_000
_STRIKE_UNITS_A_BASIS_POINT = 10

MissingChance = Literal["calendar_not_published", "no_options", "no_option_price"]


class OptionQuote(NamedTuple):
    """One Copom option on one trade date. The reference price, in percent, is None when B3 gave none."""

    symbol: str
    reference_price: float | None
    contracts_traded: int


class DecisionChances(NamedTuple):
    """The chances of one meeting on one trade date, in percent, as published: they may not add up to 100.

    ``prices`` holds the change of the target in basis points and its price, from the deepest cut up.
    ``cut``, ``keep`` and ``hike`` add up their prices, and are None when no option on that side has one.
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
    missing: MissingChance | None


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
        for each in meetings_ahead(trade_date, calendars)
    ]


def _meeting_chances(
    trade_date: date, ahead: MeetingAhead, options: Sequence[tuple[int, OptionQuote]]
) -> DecisionChances:
    meeting_date = ahead.meeting.date if ahead.announced else None
    prices = sorted(
        (change, quote.reference_price)
        for change, quote in options
        if quote.reference_price is not None
    )
    contracts_traded = sum(quote.contracts_traded for _, quote in options)
    missing: MissingChance | None = None
    if not ahead.announced:
        missing = "calendar_not_published"
        prices = []
        contracts_traded = 0
    elif not options:
        missing = "no_options"
    elif not prices:
        missing = "no_option_price"
    return DecisionChances(
        trade_date=trade_date,
        meeting=ahead.name,
        meeting_date=meeting_date,
        prices=tuple(prices),
        cut=_decimal_sum(price for change, price in prices if change < 0),
        keep=_decimal_sum(price for change, price in prices if change == 0),
        hike=_decimal_sum(price for change, price in prices if change > 0),
        total=_decimal_sum(price for _, price in prices),
        contracts_traded=contracts_traded,
        missing=missing,
    )


def _decimal_sum(prices: Iterable[float]) -> float | None:
    """The sum on the decimal digits B3 published, without binary noise. None when there is no price to add."""
    digits = [Decimal(str(price)) for price in prices]
    return float(sum(digits)) if digits else None
