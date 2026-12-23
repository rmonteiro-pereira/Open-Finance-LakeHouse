"""The Copom meeting calendar and the decisions derived from it and from the Selic target series."""

from datetime import date, timedelta
from pathlib import Path

import duckdb
import polars as pl
import pytest

from ofl.copom_calendar import (
    FIRST_TRADE_DATE,
    YearCalendar,
    copom_meeting_table,
    load_copom_calendars,
    meetings_ahead,
)
from ofl.platform import metrics
from ofl.transform.gold.computed_tables import register_copom_meetings
from ofl.transform.gold.runner import execute_models

# The central bank's own list of decisions from 2020 on.
REFERENCE = pl.read_csv(
    Path(__file__).parent / "fixtures" / "copom" / "decisions.csv", try_parse_dates=True
)
# The bank announced the 2027 calendar on 23 June 2026; five months leave time to add the next one.
MINIMUM_DAYS_AHEAD = 153
MEETINGS_A_YEAR = 8
MART = "mart_copom_decisions"
CHECK = "assert_copom_decisions_are_complete"


def _days_ahead(today: date) -> int:
    return (load_copom_calendars()[-1].meetings[-1].date - today).days


def _daily_target(last_day: date) -> pl.DataFrame:
    """The Selic target of every day, stepping on the first day each reference decision is in force."""
    level_before_2020 = pl.DataFrame({"date": [date(2020, 1, 1)], "value": [4.5]})
    steps = REFERENCE.select(date="effective_date", value="selic_target")
    days = pl.DataFrame({"date": pl.date_range(date(2020, 1, 1), last_day, eager=True)})
    levels = pl.concat([level_before_2020, steps]).set_sorted("date")
    return days.set_sorted("date").join_asof(levels, on="date")


def _connection(
    target: pl.DataFrame, unlisted_meeting: date | None = None
) -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    fact = target.with_columns(pl.lit("selic_meta").alias("series_id"))
    connection.register("fact_observation", fact.to_arrow())
    register_copom_meetings(connection)
    if unlisted_meeting:
        listed = copom_meeting_table().filter(pl.col("meeting_date") != unlisted_meeting)
        connection.register("dim_copom_meeting", listed.to_arrow())
    return connection


def _decisions(target: pl.DataFrame) -> pl.DataFrame:
    connection = _connection(target)
    assert execute_models(connection, write=False, models=[MART])
    return connection.execute(f"SELECT * FROM {MART} ORDER BY meeting_date").pl()


@pytest.fixture
def failed_checks(monkeypatch):
    """The gold check failures that were sent as metrics."""
    sent = []
    monkeypatch.setattr(
        metrics,
        "record_gold_check_failure",
        lambda mart, *, check, violations: sent.append((mart, check)),
    )
    return sent


def test_the_calendar_reaches_at_least_five_months_ahead():
    remedy = "add the next year to sources/copom_meetings.yml from the central bank's notice"
    assert _days_ahead(date.today()) >= MINIMUM_DAYS_AHEAD, remedy


def test_the_five_month_rule_fails_as_the_last_calendar_runs_out():
    last_meeting = load_copom_calendars()[-1].meetings[-1].date
    assert _days_ahead(last_meeting - timedelta(days=MINIMUM_DAYS_AHEAD)) >= MINIMUM_DAYS_AHEAD
    assert _days_ahead(last_meeting - timedelta(days=MINIMUM_DAYS_AHEAD - 1)) < MINIMUM_DAYS_AHEAD


def test_meetings_and_effective_dates_equal_the_central_banks():
    past = copom_meeting_table().filter(pl.col("meeting_date") <= REFERENCE["meeting_date"].max())
    expected = REFERENCE.select("meeting_date", "effective_date")
    assert past.select("meeting_date", "effective_date").equals(expected)


def test_the_2027_meetings_carry_the_day_they_were_announced():
    table = copom_meeting_table()
    upcoming = table.filter(pl.col("meeting").str.ends_with("/2027"))
    assert upcoming["meeting"].to_list() == [f"R{number}/2027" for number in range(1, 9)]
    assert upcoming["meeting_date"].to_list() == [
        date(2027, 1, 27),
        date(2027, 3, 17),
        date(2027, 4, 28),
        date(2027, 6, 16),
        date(2027, 8, 4),
        date(2027, 9, 22),
        date(2027, 10, 27),
        date(2027, 12, 8),
    ]
    assert upcoming["calendar_published"].unique().to_list() == [date(2026, 6, 23)]


def test_every_listed_year_is_complete_and_was_announced_before_it_began():
    for calendar in load_copom_calendars():
        assert len(calendar.meetings) == MEETINGS_A_YEAR, calendar.year
        assert calendar.published is None or calendar.published < calendar.meetings[0].date


@pytest.mark.parametrize(
    "meetings",
    [
        [{"date": "2027-03-17"}, {"date": "2027-01-27"}],  # out of order
        [{"date": "2026-12-09"}],  # another year
        [{"date": "2027-01-27", "effective": "2027-01-27"}],  # in force on the meeting day
        [{"date": "2027-01-27", "efective": "2027-01-29"}],  # misspelt field
    ],
)
def test_a_wrong_calendar_is_refused(meetings):
    with pytest.raises(ValueError):
        YearCalendar(year=2027, meetings=meetings)


def test_decisions_equal_the_central_banks_and_upcoming_meetings_have_none():
    decisions = _decisions(_daily_target(date(2026, 12, 23)))
    assert decisions.select(REFERENCE.columns).equals(REFERENCE)


def test_a_meeting_has_no_decision_until_the_new_rate_is_in_force():
    on_the_meeting_day = _decisions(_daily_target(date(2026, 12, 9)))
    assert on_the_meeting_day["meeting_date"].max() == date(2026, 11, 4)


def test_a_level_is_in_force_since_the_decision_that_changed_it():
    decisions = _decisions(_daily_target(date(2026, 12, 23)))
    in_force_since = dict(decisions.select("meeting_date", "in_force_since").iter_rows())
    # The November and December meetings kept the 13.75% decided in September.
    assert in_force_since[date(2026, 9, 16)] == date(2026, 9, 17)
    assert in_force_since[date(2026, 12, 9)] == date(2026, 9, 17)
    # The day after this meeting was a holiday.
    assert in_force_since[date(2022, 6, 15)] == date(2022, 6, 17)


def test_a_level_older_than_the_list_has_no_start():
    unchanged = _daily_target(date(2020, 4, 1)).with_columns(value=pl.lit(4.5))
    assert _decisions(unchanged)["in_force_since"].to_list() == [None, None]


@pytest.mark.parametrize("missing_day", [date(2026, 9, 16), date(2026, 9, 17)])
def test_a_hole_in_the_target_series_withholds_the_mart(missing_day, failed_checks):
    target = _daily_target(date(2026, 12, 23)).filter(pl.col("date") != missing_day)
    assert execute_models(_connection(target), write=False, models=[MART]) == {}
    assert failed_checks == [(MART, CHECK)]


def test_a_rate_change_at_an_unlisted_meeting_withholds_the_mart(failed_checks):
    connection = _connection(_daily_target(date(2026, 12, 23)), unlisted_meeting=date(2026, 9, 16))
    assert execute_models(connection, write=False, models=[MART]) == {}
    assert failed_checks == [(MART, CHECK)]


def test_a_calendar_is_public_from_its_announcement_or_from_the_start_of_its_year():
    calendars = {calendar.year: calendar for calendar in load_copom_calendars()}
    assert not calendars[2027].is_public_on(date(2026, 6, 22))
    assert calendars[2027].is_public_on(date(2026, 6, 23))
    assert calendars[2026].is_public_on(date(2026, 1, 1))


def test_a_later_year_without_a_recorded_announcement_is_not_guessed():
    calendar = YearCalendar(year=2027, meetings=[{"date": "2027-01-27"}])
    with pytest.raises(ValueError, match="no announcement date for the 2027 Copom calendar"):
        calendar.is_public_on(date(2026, 12, 31))


def test_every_calendar_the_pages_need_has_its_announcement_date():
    later = [each for each in load_copom_calendars() if each.year > FIRST_TRADE_DATE.year]
    assert later
    assert [each.year for each in later if each.published is None] == []


@pytest.mark.parametrize(
    ("day", "next_meeting"),
    [
        (date(2025, 6, 17), "R4/2025"),
        (date(2025, 6, 18), "R4/2025"),  # the decision comes out at night
        (date(2025, 6, 19), "R4/2025"),  # announced, not in force before the holiday ends
        (date(2025, 6, 20), "R5/2025"),
    ],
)
def test_a_meeting_is_ahead_until_its_decision_is_in_force(day, next_meeting):
    ahead = meetings_ahead(day, load_copom_calendars())
    assert ahead[0].name == next_meeting
    assert ahead[0].announced
    assert not ahead[-1].announced


def test_a_day_without_the_calendar_of_its_own_year_is_refused():
    calendars = [each for each in load_copom_calendars() if each.year != FIRST_TRADE_DATE.year]
    with pytest.raises(ValueError, match="no Copom calendar for 2025, asked on 2025-12-19"):
        meetings_ahead(FIRST_TRADE_DATE, calendars)
