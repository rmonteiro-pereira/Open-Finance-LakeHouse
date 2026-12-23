"""Brazilian business days, as the financial market counts them.

Bank holidays are the days on which banks close across the country: fixed dates plus the days counted from Easter.
Carnival Monday and Tuesday and Corpus Christi are not national holidays by law, but banks close on them.
City and state holidays are left out because they do not move a market date.

Counts include the first day and exclude the last, as B3 and the Tesouro price their contracts and bonds.

A holiday created by law changes the count of every contract that crosses it, but only from the day after the
law is published. ``known_on`` asks for the calendar the market used on that date. Counting days requires it:
an old rate gives back its old price only with the trade date as ``known_on``. The questions about a single day
use the calendar of today without it.
"""

from __future__ import annotations

from datetime import date, timedelta
from functools import cache

_SATURDAY = 5

FIXED_HOLIDAYS: tuple[tuple[int, int], ...] = (
    (1, 1),  # New Year
    (4, 21),  # Tiradentes
    (5, 1),  # Labour Day
    (9, 7),  # Independence
    (10, 12),  # Our Lady of Aparecida
    (11, 2),  # All Souls
    (11, 15),  # Republic
    (12, 25),  # Christmas
)

# Days counted from Easter Sunday: Carnival Monday, Carnival Tuesday, Good Friday and Corpus Christi.
EASTER_OFFSETS: tuple[int, ...] = (-48, -47, -2, 60)

# Consciência Negra was only a state or city holiday before this year.
CONSCIENCIA_NEGRA_FIRST_YEAR = 2024

# Law 14.759 came out in the Diário Oficial on this day. Prices took the new holiday in on the next business day.
CONSCIENCIA_NEGRA_LAW_PUBLISHED = date(2023, 12, 22)


def easter_sunday(year: int) -> date:
    """Easter Sunday in the Gregorian calendar, by the anonymous (Meeus/Jones/Butcher) algorithm."""
    golden_position = year % 19
    century, year_of_century = divmod(year, 100)
    century_leap_days, century_remainder = divmod(century, 4)
    lunar_correction = (8 * century + 13) // 25
    epact = (19 * golden_position + century - century_leap_days - lunar_correction + 15) % 30
    leap_days, leap_remainder = divmod(year_of_century, 4)
    days_to_sunday = (32 + 2 * century_remainder + 2 * leap_days - epact - leap_remainder) % 7
    late_moon_correction = (golden_position + 11 * epact + 22 * days_to_sunday) // 451
    month, day_before = divmod(epact + days_to_sunday - 7 * late_moon_correction + 114, 31)
    return date(year, month, day_before + 1)


@cache
def bank_holidays(year: int) -> frozenset[date]:
    """The days of ``year`` on which banks close across the country, weekends included when a holiday falls on one."""
    easter = easter_sunday(year)
    holidays = {date(year, month, day) for month, day in FIXED_HOLIDAYS}
    holidays.update(easter + timedelta(days=offset) for offset in EASTER_OFFSETS)
    if year >= CONSCIENCIA_NEGRA_FIRST_YEAR:
        holidays.add(date(year, 11, 20))
    return frozenset(holidays)


def bank_holidays_as_known(year: int, known_on: date | None) -> frozenset[date]:
    """The bank holidays of ``year`` that the market counted on ``known_on``; today's list when it is None."""
    holidays = bank_holidays(year)
    if known_on is None or known_on > CONSCIENCIA_NEGRA_LAW_PUBLISHED:
        return holidays
    return holidays - {date(year, 11, 20)}


def is_business_day(day: date, *, known_on: date | None = None) -> bool:
    return day.weekday() < _SATURDAY and day not in bank_holidays_as_known(day.year, known_on)


def business_days_between(start: date, end: date, *, known_on: date) -> int:
    """Business days from ``start``, included, to ``end``, excluded."""
    if end < start:
        raise ValueError(f"the period ends on {end}, before its start on {start}")
    full_weeks, days_left = divmod((end - start).days, 7)
    last_days = (start + timedelta(days=offset) for offset in range(days_left))
    weekdays = full_weeks * _SATURDAY + sum(day.weekday() < _SATURDAY for day in last_days)
    years = range(start.year, end.year + 1)
    holidays = (day for year in years for day in bank_holidays_as_known(year, known_on))
    return weekdays - sum(start <= day < end and day.weekday() < _SATURDAY for day in holidays)


def business_day_on_or_after(day: date, *, known_on: date | None = None) -> date:
    """``day`` itself when it is a business day, otherwise the next one."""
    while not is_business_day(day, known_on=known_on):
        day += timedelta(days=1)
    return day


def add_business_days(start: date, count: int, *, known_on: date) -> date:
    """The business day ``count`` business days after ``start``.

    A ``start`` on which banks are closed counts from the next business day. The date of a fixed term of N years
    is ``add_business_days(trade_date, N * 252, known_on=trade_date)``.
    """
    if count < 0:
        raise ValueError(f"cannot add {count} business days")
    day = start
    missing = count
    while missing:
        # A period never has more business days than days, so this step cannot go past the target.
        day += timedelta(days=missing)
        missing = count - business_days_between(start, day, known_on=known_on)
    return business_day_on_or_after(day, known_on=known_on)


def first_business_day(year: int, month: int) -> date:
    return business_day_on_or_after(date(year, month, 1))
