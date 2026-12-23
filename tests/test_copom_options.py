"""The chances of each decision, on invented calendars and options."""

from datetime import date

from ofl.copom_calendar import YearCalendar
from ofl.copom_options import OptionQuote, decision_chances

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
    # Only one side of September is listed.
    assert (september.cut, september.keep, september.hike) == (None, 55.0, None)
    assert (december.meeting, december.keep, december.total, december.missing) == (
        "R4/2030",
        None,
        None,
        "no_options",
    )


def test_a_published_price_of_zero_is_a_chance_of_zero():
    options = [OptionQuote("CPMQ30C099750", 0.0, 0), OptionQuote("CPMQ30C100000", 98.0, 2)]
    august = decision_chances(TRADE_DATE, options, CALENDARS)[0]
    assert (august.cut, august.keep, august.hike, august.total) == (0.0, 98.0, None, 98.0)


def test_options_without_any_price_say_so_and_keep_their_trading():
    options = [OptionQuote("CPMQ30C099750", None, 4), OptionQuote("CPMQ30C100000", None, 6)]
    august = decision_chances(TRADE_DATE, options, CALENDARS)[0]
    assert (august.prices, august.keep, august.total) == ((), None, None)
    assert (august.contracts_traded, august.missing) == (10, "no_option_price")


def test_a_meeting_has_no_date_or_chance_before_its_calendar_is_announced():
    options = [OptionQuote("CPMF31C100000", 90.0, 5)]
    january = decision_chances(date(2030, 6, 24), options, CALENDARS)[-2]
    assert (january.meeting, january.meeting_date) == ("R1/2031", None)
    assert (january.prices, january.keep, january.contracts_traded) == ((), None, 0)
    assert january.missing == "calendar_not_published"

    announced = decision_chances(ANNOUNCED, options, CALENDARS)[-2]
    assert (announced.meeting_date, announced.keep) == (date(2031, 1, 29), 90.0)
