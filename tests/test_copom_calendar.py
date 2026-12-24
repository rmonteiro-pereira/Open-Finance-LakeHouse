"""The Copom meeting calendar and the decisions derived from it and from the Selic target series."""

from datetime import date, timedelta
from pathlib import Path

import duckdb
import polars as pl
import pytest

from ofl.copom_calendar import (
    YearCalendar,
    copom_meeting_table,
    expected_back_by,
    load_copom_calendars,
)
from ofl.platform import metrics
from ofl.registry import load_registry
from ofl.transform.gold.runner import execute_models, register_copom_meetings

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


def _back_by(last_date: date | None, key="focus_selic_fim_ano", calendars=None) -> date | None:
    return expected_back_by(load_registry().series[key], last_date, calendars)


# The last days on which the central bank published the survey for the end of each year, read from its open data.
@pytest.mark.parametrize(
    ("last_survey", "back_by"),
    [
        (date(2021, 12, 8), date(2022, 1, 20)),
        (date(2022, 12, 7), date(2023, 1, 20)),
        (date(2023, 12, 13), date(2024, 1, 20)),
        (date(2024, 12, 11), date(2025, 1, 20)),
        (date(2025, 12, 10), date(2026, 1, 20)),
        (date(2026, 12, 9), date(2027, 1, 20)),
    ],
)
def test_the_selic_year_end_survey_pauses_from_the_last_meeting_to_20_january(last_survey, back_by):
    assert _back_by(last_survey) == back_by


@pytest.mark.parametrize("last_survey", [None, date(2026, 12, 8), date(2026, 11, 4)])
def test_a_survey_that_stopped_before_the_last_meeting_is_not_on_a_pause(last_survey):
    assert _back_by(last_survey) is None


@pytest.mark.parametrize("last_survey", [date(2026, 12, 11), date(2026, 12, 31)])
def test_a_survey_that_goes_on_after_the_listed_meeting_is_not_on_a_pause(last_survey):
    """The meeting was rescheduled and nobody corrected the calendar: a collection that stops now is a fault."""
    assert _back_by(last_survey) is None


@pytest.mark.parametrize("first_survey", [date(2025, 1, 2), date(2027, 1, 4)])
def test_the_pause_ends_with_the_first_survey_of_january(first_survey):
    assert _back_by(first_survey) is None


def test_a_rescheduled_last_meeting_moves_the_start_of_the_pause():
    rescheduled = [
        YearCalendar(year=2026, meetings=[{"date": "2026-11-04"}, {"date": "2026-12-16"}])
    ]
    assert _back_by(date(2026, 12, 9), calendars=rescheduled) is None
    assert _back_by(date(2026, 12, 16), calendars=rescheduled) == date(2027, 1, 20)


def test_a_year_without_a_calendar_has_no_pause():
    only_2025 = [YearCalendar(year=2025, meetings=[{"date": "2025-12-10"}])]
    assert _back_by(date(2026, 12, 9), calendars=only_2025) is None
    assert _back_by(date(2026, 12, 9), calendars=[]) is None


@pytest.mark.parametrize("key", ["focus_cambio_fim_ano", "focus_ipca_12m", "selic_meta"])
def test_the_other_series_never_pause(key):
    assert _back_by(date(2026, 12, 9), key=key) is None
    assert _back_by(date(2026, 12, 31), key=key) is None
