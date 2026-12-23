"""Brazilian business days, as the financial market counts them.

Bank holidays are the days on which banks close across the country: fixed dates plus the days counted from Easter.
Carnival Monday and Tuesday and Corpus Christi are not national holidays by law, but banks close on them.
City and state holidays are left out because they do not move a market date.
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


def is_business_day(day: date) -> bool:
    return day.weekday() < _SATURDAY and day not in bank_holidays(day.year)


def business_day_on_or_after(day: date) -> date:
    """``day`` itself when it is a business day, otherwise the next one."""
    while not is_business_day(day):
        day += timedelta(days=1)
    return day


def first_business_day(year: int, month: int) -> date:
    return business_day_on_or_after(date(year, month, 1))
