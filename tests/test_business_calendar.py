"""Brazilian bank holidays and the business days around them."""

from datetime import date

import pytest

from ofl.business_calendar import (
    bank_holidays,
    business_day_on_or_after,
    easter_sunday,
    first_business_day,
    is_business_day,
)


def test_easter_and_the_holidays_counted_from_it():
    assert [easter_sunday(year) for year in (2008, 2024, 2025, 2038)] == [
        date(2008, 3, 23),
        date(2024, 3, 31),
        date(2025, 4, 20),
        date(2038, 4, 25),
    ]
    # Carnival Monday and Tuesday, Good Friday and Corpus Christi of 2025.
    assert {
        date(2025, 3, 3),
        date(2025, 3, 4),
        date(2025, 4, 18),
        date(2025, 6, 19),
    } <= bank_holidays(2025)


def test_consciencia_negra_is_a_bank_holiday_only_from_2024():
    assert date(2023, 11, 20) not in bank_holidays(2023)
    assert date(2024, 11, 20) in bank_holidays(2024)


@pytest.mark.parametrize(
    ("day", "expected"),
    [
        (date(2025, 3, 6), True),  # a plain Thursday
        (date(2025, 3, 8), False),  # Saturday
        (date(2025, 3, 9), False),  # Sunday
        (date(2025, 3, 4), False),  # Carnival Tuesday
        (date(2025, 3, 5), True),  # Ash Wednesday, a short day but a business day
        (date(2023, 11, 20), True),  # Consciência Negra before it was national
        (date(2024, 11, 20), False),  # and since
    ],
)
def test_a_business_day_is_a_weekday_that_is_not_a_bank_holiday(day, expected):
    assert is_business_day(day) is expected


@pytest.mark.parametrize(
    ("year", "month", "expected"),
    [
        (2027, 4, date(2027, 4, 1)),  # the 1st itself
        (2027, 8, date(2027, 8, 2)),  # the 1st is a Sunday
        (2026, 11, date(2026, 11, 3)),  # a Sunday, then All Souls
        (2025, 3, date(2025, 3, 5)),  # a weekend, then Carnival
    ],
)
def test_the_first_business_day_skips_weekends_and_holidays(year, month, expected):
    assert first_business_day(year, month) == expected


def test_a_business_day_counts_from_itself_and_a_holiday_from_the_next_one():
    assert business_day_on_or_after(date(2026, 12, 21)) == date(2026, 12, 21)
    # Carnival Monday and Tuesday.
    assert business_day_on_or_after(date(2026, 2, 16)) == date(2026, 2, 18)
