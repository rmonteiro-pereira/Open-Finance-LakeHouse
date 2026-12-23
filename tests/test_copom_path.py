"""The Selic path and the chances of each decision, on invented calendars, contracts, options and rates."""

import math
from datetime import date

import pytest

from ofl.business_calendar import business_days_between
from ofl.copom_calendar import YearCalendar
from ofl.copom_path import (
    Decision,
    OptionQuote,
    SelicLevel,
    SurveyForecast,
    decision_chances,
    decision_eves,
    estimate_selic_path,
)
from ofl.futures_contract import MONTH_LETTERS, di_expiry
from ofl.interest_rate_curve import FuturesQuote

ANNOUNCED = date(2030, 6, 25)
CALENDARS = [
    YearCalendar(
        year=2030,
        meetings=[
            {"date": "2030-06-19", "effective": "2030-06-21"},  # Corpus Christi is on the 20th
            {"date": "2030-08-07"},
            {"date": "2030-09-18"},
            {"date": "2030-12-11"},
        ],
    ),
    YearCalendar(
        year=2031,
        published=ANNOUNCED,
        meetings=[{"date": "2031-01-29"}, {"date": "2031-03-19"}],
    ),
]
TRADE_DATE = date(2030, 7, 1)
SELIC = SelicLevel(target=12.0, effective=11.9)


def contract(symbol, rate=11.9, traded=10_000):
    return FuturesQuote(symbol, di_expiry(symbol), rate, traded)


def priced_from(steps, symbol):
    """A contract whose rate is the exact average of invented overnight rates, each from its first day on."""
    expiry = di_expiry(symbol)
    growth = 0.0
    ends = [day for day, _ in steps[1:]] + [date.max]
    for (start, rate), end in zip(steps, ends, strict=True):
        if start < expiry:
            days = business_days_between(start, min(end, expiry), known_on=TRADE_DATE)
            growth += days * math.log1p(rate / 100)
    total = business_days_between(TRADE_DATE, expiry, known_on=TRADE_DATE)
    return contract(symbol, math.expm1(growth / total) * 100)


def rates_of(path):
    return {row.meeting: row.rate for row in path.rates if row.rate is not None}


def missing_of(rows):
    return {row.meeting: row.missing for row in rows if row.missing is not None}


def test_the_estimate_recovers_an_invented_path_of_rates():
    steps = [
        (TRADE_DATE, 11.9),
        (date(2030, 8, 8), 11.65),
        (date(2030, 9, 19), 11.4),
        (date(2030, 12, 12), 11.4),
        (date(2031, 1, 30), 10.9),
        (date(2031, 3, 20), 10.65),
    ]
    symbols = [f"DI1{letter}30" for letter in MONTH_LETTERS[7:]]
    symbols += [f"DI1{letter}31" for letter in MONTH_LETTERS]
    path = estimate_selic_path(
        TRADE_DATE, [priced_from(steps, s) for s in symbols], CALENDARS, SELIC
    )
    targets = [rate + 0.1 for _, rate in steps[1:]]
    assert [row.rate for row in path.rates] == pytest.approx(targets, abs=0.01)
    # Smoothing leaves a small error even when every contract comes from the same path.
    errors = [fit.error for fit in path.fits]
    assert errors == pytest.approx([0.0] * len(symbols), abs=0.2)
    assert min(errors) >= 0


def test_the_fit_weighs_contract_errors_against_jumps():
    path = estimate_selic_path(TRADE_DATE, [contract("DI1U30", 11.0)], CALENDARS[:1], SELIC)
    # With one contract and one meeting before it, the least squares solution fits on one line.
    share = 17 / 45
    known = math.log(1.119)
    distance = math.log(1.11) - known
    jump = distance * share / (share**2 + (0.00005 / 0.0025) ** 2)
    assert rates_of(path) == {
        "R2/2030": pytest.approx(math.expm1(known + jump) * 100 + 0.1, abs=1e-5)
    }
    error = abs(math.exp(known + share * jump) - 1.11) * 10_000
    assert [(fit.symbol, fit.error) for fit in path.fits] == [
        ("DI1U30", pytest.approx(error, abs=1e-5))
    ]


def test_only_traded_di_contracts_up_to_the_last_known_january_count():
    used = [contract("DI1F31", 11.7), contract("DI1V30", 11.8), contract("DI1F32", 11.5)]
    ignored = [
        contract("DI1X30", 5.0, traded=9_999),
        contract("DI1N30", 5.0),  # expires on the trade date
        contract("DI1G32", 5.0),  # may depend on the meetings of 2032
        FuturesQuote("DAPQ30", date(2030, 8, 15), 5.0, 50_000),
    ]
    path = estimate_selic_path(TRADE_DATE, ignored + used, CALENDARS, SELIC)
    assert path == estimate_selic_path(TRADE_DATE, used, CALENDARS, SELIC)
    assert [fit.symbol for fit in path.fits] == ["DI1V30", "DI1F31", "DI1F32"]


def test_a_meeting_has_no_date_or_rate_before_its_calendar_is_announced():
    quotes = [contract("DI1F31", 11.7), contract("DI1N31", 9.0)]
    options = [OptionQuote("CPMF31C100000", 90.0, 5)]
    day_before = date(2030, 6, 24)
    path = estimate_selic_path(day_before, quotes, CALENDARS, SELIC)
    chances = decision_chances(day_before, options, CALENDARS)
    unknown = {"R1/2031": "calendar_not_published", "R2/2031": "calendar_not_published"}
    assert missing_of(path.rates) == unknown
    assert [row.meeting_date for row in path.rates[-2:]] == [None, None]
    assert missing_of(chances[-2:]) == unknown
    assert [(row.meeting_date, row.prices, row.contracts_traded) for row in chances[-2:]] == [
        (None, (), 0)
    ] * 2
    # The July contract depends on meetings nobody had dates for.
    assert [fit.symbol for fit in path.fits] == ["DI1F31"]

    announced = estimate_selic_path(ANNOUNCED, quotes, CALENDARS, SELIC)
    assert missing_of(announced.rates) == {}
    assert announced.rates[-1].meeting_date == date(2031, 3, 19)
    january = decision_chances(ANNOUNCED, options, CALENDARS)[-2]
    assert january.prices == ((0, 90.0),)


def test_a_meeting_past_the_last_contract_has_no_rate():
    january = FuturesQuote("DI1F31", date(2031, 1, 30), 11.7, 10_000)
    path = estimate_selic_path(TRADE_DATE, [january], CALENDARS, SELIC)
    # The decision of 29 January is in force only from the day the contract expires.
    assert missing_of(path.rates) == {
        "R1/2031": "past_last_contract",
        "R2/2031": "past_last_contract",
    }


def test_a_day_without_usable_contracts_says_so():
    path = estimate_selic_path(TRADE_DATE, [contract("DI1F31", traded=0)], CALENDARS, SELIC)
    assert path.fits == ()
    assert {row.missing for row in path.rates} == {"no_usable_contract"}
    assert {row.rate for row in path.rates} == {None}


@pytest.mark.parametrize(
    ("trade_date", "next_meeting"),
    [
        (date(2030, 6, 18), "R1/2030"),
        (date(2030, 6, 19), "R1/2030"),  # the decision comes out at night
        (date(2030, 6, 20), "R1/2030"),  # announced, not in force before the holiday ends
        (date(2030, 6, 21), "R2/2030"),
    ],
)
def test_a_meeting_is_ahead_until_its_decision_is_in_force(trade_date, next_meeting):
    path = estimate_selic_path(trade_date, [contract("DI1F31", 11.7)], CALENDARS, SELIC)
    assert path.rates[0].meeting == next_meeting
    assert path.rates[0].rate is not None
    assert decision_chances(trade_date, [], CALENDARS)[0].meeting == next_meeting


def test_chances_are_grouped_as_published_even_when_they_do_not_add_up_to_100():
    options = [
        OptionQuote("CPMQ30C100250", 0.1, 3),
        OptionQuote("CPMQ30C100500", 0.2, 0),
        OptionQuote("CPMQ30C100000", 70.5, 40),
        OptionQuote("CPMQ30C099750", 20.0, 7),
        OptionQuote("CPMQ30C099500", 0.0, 0),
        OptionQuote("CPMQ30C099250", None, 1),
        OptionQuote("CPMU30C100000", 55.0, 9),
        OptionQuote("DI1Q30", 11.9, 100),
    ]
    august, september, december, *_ = decision_chances(TRADE_DATE, options, CALENDARS)
    # A price of zero is a published chance; a missing one is not.
    assert august.prices == ((-50, 0.0), (-25, 20.0), (0, 70.5), (25, 0.1), (50, 0.2))
    assert (august.cut, august.keep, august.hike, august.total) == (20.0, 70.5, 0.3, 90.8)
    assert (august.contracts_traded, august.missing) == (51, None)
    assert (september.cut, september.keep, september.hike) == (0.0, 55.0, 0.0)
    assert (december.meeting, december.keep, december.total, december.missing) == (
        "R4/2030",
        None,
        None,
        "no_options",
    )


DECISION = Decision("R2/2030", date(2030, 8, 7), target=11.75, previous_target=12.0)


def eve_of(decision, option_code="CPMQ30C099750", last_rate=11.7):
    forecasts = [
        SurveyForecast(date(2030, 7, 26), date(2030, 7, 29), "R3/2030", 11.5),
        SurveyForecast(date(2030, 7, 26), date(2030, 7, 29), "R2/2030", 11.75),
        SurveyForecast(date(2030, 7, 19), date(2030, 7, 22), "R2/2030", 11.9),
        SurveyForecast(
            date(2030, 8, 2), date(2030, 8, 7), "R2/2030", 11.0
        ),  # out on the meeting day
    ]
    quotes = {
        date(2030, 8, 5): [contract("DI1F31", 11.0)],
        date(2030, 8, 6): [contract("DI1F31", last_rate)] if last_rate else [],
        date(2030, 8, 7): [contract("DI1F31", 10.0)],
    }
    paths = [estimate_selic_path(day, rows, CALENDARS, SELIC) for day, rows in quotes.items()]
    chances = [
        row
        for price, day in enumerate(quotes, start=80)
        for row in decision_chances(day, [OptionQuote(option_code, price, 1)], CALENDARS)
    ]
    return decision_eves([decision], forecasts, paths, chances)[0], paths


def test_the_eve_is_the_last_date_before_the_meeting_day():
    eve, paths = eve_of(DECISION)
    assert (eve.decision, eve.change, eve.trade_date) == (DECISION, -25, date(2030, 8, 6))
    assert (eve.forecast.survey_date, eve.forecast.median) == (date(2030, 7, 26), 11.75)
    assert (eve.di_rate, eve.di_missing) == (rates_of(paths[1])["R2/2030"], None)
    assert (eve.chance, eve.chance_missing) == (81, None)


def test_an_eve_without_values_is_not_filled_from_an_older_day():
    eve, _ = eve_of(DECISION, option_code="CPMQ30C100000", last_rate=None)
    assert (eve.trade_date, eve.di_rate, eve.di_missing) == (
        date(2030, 8, 6),
        None,
        "no_usable_contract",
    )
    assert (eve.chance, eve.chance_missing) == (None, "no_price_for_decision")
    without_options, _ = eve_of(DECISION, option_code="CPMU30C100000")
    assert (without_options.chance, without_options.chance_missing) == (None, "no_options")


def test_a_decision_older_than_the_data_has_no_eve():
    eve = decision_eves([DECISION], [], [], [])[0]
    assert (eve.forecast, eve.trade_date) == (None, None)
    assert (eve.di_missing, eve.chance_missing) == ("no_trade_date_before", "no_trade_date_before")
