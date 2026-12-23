"""The Selic path, on invented calendars, contracts and rates."""

import math
from datetime import date

import pytest

from ofl import copom_path
from ofl.business_calendar import business_days_between
from ofl.copom_calendar import YearCalendar
from ofl.copom_path import SelicLevel, estimate_selic_path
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


def test_a_fit_beyond_the_limit_keeps_its_errors_and_has_no_rate(monkeypatch):
    quotes = [contract("DI1V30", 11.8), contract("DI1F31", 11.7), contract("DI1F32", 11.5)]
    good = estimate_selic_path(TRADE_DATE, quotes, CALENDARS, SELIC)
    worst = max(fit.error for fit in good.fits)

    monkeypatch.setattr(copom_path, "MAXIMUM_FIT_ERROR", worst)
    assert estimate_selic_path(TRADE_DATE, quotes, CALENDARS, SELIC) == good
    monkeypatch.setattr(copom_path, "MAXIMUM_FIT_ERROR", worst - 1e-6)
    poor = estimate_selic_path(TRADE_DATE, quotes, CALENDARS, SELIC)
    assert poor.fits == good.fits
    assert {(row.rate, row.missing) for row in poor.rates} == {(None, "poor_fit")}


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
    day_before = date(2030, 6, 24)
    path = estimate_selic_path(day_before, quotes, CALENDARS, SELIC)
    unknown = {"R1/2031": "calendar_not_published", "R2/2031": "calendar_not_published"}
    assert missing_of(path.rates) == unknown
    assert [row.meeting_date for row in path.rates[-2:]] == [None, None]
    # The July contract depends on meetings nobody had dates for.
    assert [fit.symbol for fit in path.fits] == ["DI1F31"]

    announced = estimate_selic_path(ANNOUNCED, quotes, CALENDARS, SELIC)
    assert missing_of(announced.rates) == {}
    assert announced.rates[-1].meeting_date == date(2031, 3, 19)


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
