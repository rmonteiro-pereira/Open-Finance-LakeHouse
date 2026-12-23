"""Brazilian bank holidays and the business days around them."""

from datetime import date

import pytest

from ofl.business_calendar import (
    add_business_days,
    bank_holidays,
    business_day_on_or_after,
    business_days_between,
    easter_sunday,
    first_business_day,
    is_business_day,
)
from ofl.futures_contract import dap_expiry, di_expiry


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


@pytest.mark.parametrize(
    ("start", "end", "expected"),
    [
        (date(2025, 3, 10), date(2025, 3, 10), 0),  # no period
        (date(2025, 3, 10), date(2025, 3, 11), 1),  # the first day counts and the last does not
        (date(2025, 3, 10), date(2025, 3, 17), 5),  # a plain week
        (date(2025, 3, 8), date(2025, 3, 11), 1),  # from a Saturday
        (date(2025, 4, 21), date(2025, 4, 25), 3),  # from Tiradentes, a Monday, to a Friday
        (date(2025, 4, 28), date(2025, 5, 1), 3),  # from a Monday to Labour Day, a Thursday
        (date(2025, 4, 28), date(2025, 5, 2), 3),  # Labour Day itself adds nothing
        (date(2025, 4, 14), date(2025, 4, 22), 4),  # Good Friday, a weekend and Tiradentes
        (
            date(2026, 12, 24),
            date(2027, 1, 4),
            5,
        ),  # Christmas and New Year, on both sides of the year
        (date(2025, 9, 1), date(2025, 9, 15), 10),  # Independence on a Sunday takes nothing away
    ],
)
def test_business_days_include_the_start_and_exclude_the_end(start, end, expected):
    assert business_days_between(start, end, known_on=start) == expected


def test_a_period_that_ends_before_it_starts_is_refused():
    with pytest.raises(ValueError, match="before its start"):
        business_days_between(date(2025, 3, 11), date(2025, 3, 10), known_on=date(2025, 3, 11))


# The number of business days B3 used to price each contract on 22 December 2026. They are the solution of
# price = 100,000 / (1 + rate) ** (days / 252) for the settlement price and rate B3 published on that day.
@pytest.mark.parametrize(
    ("expiry", "business_days"),
    [
        (di_expiry("DI1F41"), 3513),
        (dap_expiry("DAPK55"), 7111),
        (dap_expiry("DAPQ60"), 8428),
    ],
)
def test_the_calendar_counts_the_days_b3_prices_its_longest_contracts_with(expiry, business_days):
    trade_date = date(2026, 12, 22)
    assert business_days_between(trade_date, expiry, known_on=trade_date) == business_days


# The number of business days in the price of the Tesouro Prefixado 2029 on the last quoted day before the market took
# in the Consciência Negra law and on the first one after it. They are the solution of
# price = 1,000 / (1 + rate) ** (days / 252) for the sale price and rate the Tesouro published on each day:
# https://www.tesourotransparente.gov.br/ckan/dataset/taxas-dos-titulos-ofertados-pelo-tesouro-direto
@pytest.mark.parametrize(
    ("trade_date", "business_days"),
    [
        (date(2023, 12, 22), 1262),
        (date(2023, 12, 26), 1257),  # one day passed and four holidays of 20 November came in
    ],
)
def test_the_calendar_counts_the_days_in_tesouro_prices_around_the_law(trade_date, business_days):
    assert business_days_between(trade_date, date(2029, 1, 1), known_on=trade_date) == business_days


@pytest.mark.parametrize(
    ("known_on", "expected"),
    [
        (
            date(2023, 12, 22),
            4,
        ),  # the law came out on this day, after which the market changed its count
        (date(2023, 12, 23), 3),
    ],
)
def test_consciencia_negra_counts_only_once_the_market_knew_of_it(known_on, expected):
    monday = date(2024, 11, 18)
    friday = date(2024, 11, 22)
    assert business_days_between(monday, friday, known_on=known_on) == expected


def test_dates_follow_the_calendar_known_on_a_date():
    before_the_law = date(2023, 12, 22)
    after_the_law = date(2023, 12, 23)
    holiday = date(2024, 11, 20)
    assert is_business_day(holiday, known_on=before_the_law)
    assert business_day_on_or_after(holiday, known_on=before_the_law) == holiday
    assert business_day_on_or_after(holiday) == date(2024, 11, 21)
    assert add_business_days(date(2024, 11, 19), 2, known_on=before_the_law) == date(2024, 11, 21)
    assert add_business_days(date(2024, 11, 19), 2, known_on=after_the_law) == date(2024, 11, 22)


@pytest.mark.parametrize(
    ("start", "count", "expected"),
    [
        (date(2025, 3, 10), 0, date(2025, 3, 10)),
        (date(2025, 3, 10), 5, date(2025, 3, 17)),
        (date(2025, 4, 17), 1, date(2025, 4, 22)),  # Good Friday, a weekend and Tiradentes
        (date(2025, 4, 18), 0, date(2025, 4, 22)),  # Good Friday counts from the next business day
        (date(2025, 4, 18), 1, date(2025, 4, 23)),
    ],
)
def test_adding_business_days_lands_on_a_business_day(start, count, expected):
    assert add_business_days(start, count, known_on=start) == expected


def test_a_fixed_term_of_ten_years_has_252_business_days_a_year():
    start = date(2025, 3, 10)
    end = add_business_days(start, 10 * 252, known_on=start)
    assert is_business_day(end)
    assert business_days_between(start, end, known_on=start) == 10 * 252


def test_a_negative_number_of_business_days_is_refused():
    with pytest.raises(ValueError, match="-1 business days"):
        add_business_days(date(2025, 3, 10), -1, known_on=date(2025, 3, 10))


def test_a_business_day_counts_from_itself_and_a_holiday_from_the_next_one():
    assert business_day_on_or_after(date(2026, 12, 21)) == date(2026, 12, 21)
    # Carnival Monday and Tuesday.
    assert business_day_on_or_after(date(2026, 2, 16)) == date(2026, 2, 18)
