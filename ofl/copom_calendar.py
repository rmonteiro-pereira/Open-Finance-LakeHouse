"""When the Copom meets, from which day each decision is in force, and which survey pauses after the last meeting.

The dates are kept by hand in ``sources/copom_meetings.yml`` because the central bank's open data has no meeting
calendar. The rate decided at each meeting is not here: ``mart_copom_decisions`` reads it from the Selic target series.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import polars as pl
import yaml
from pydantic import BaseModel, ConfigDict, model_validator

from ofl.registry import Series, sources_dir

# The survey starts again on the first business day of January and is published on the Monday after it, by about
# the 11th. The 20th leaves a week of slack; after it, the silence is a fault.
LATEST_RETURN_MONTH = 1
LATEST_RETURN_DAY = 20


class CopomMeeting(BaseModel):
    """One meeting, by the day of the decision."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    date: date
    # Given only when the next day is a holiday; a decision is otherwise in force from the day after the meeting.
    effective: date | None = None

    @property
    def effective_date(self) -> date:
        """First day the decided rate is in force, never the meeting day itself: the decision comes out at night."""
        return self.effective or self.date + timedelta(days=1)


class YearCalendar(BaseModel):
    """The meetings of one year and, when recorded, the day the central bank announced them."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    year: int
    published: date | None = None
    notice: str | None = None
    meetings: tuple[CopomMeeting, ...]

    @model_validator(mode="after")
    def _check_dates(self) -> YearCalendar:
        days = [meeting.date for meeting in self.meetings]
        if days != sorted(set(days)):
            raise ValueError(f"the {self.year} Copom meetings are repeated or out of order")
        for meeting in self.meetings:
            if meeting.date.year != self.year:
                raise ValueError(f"the Copom meeting of {meeting.date} is listed under {self.year}")
            if meeting.effective_date <= meeting.date:
                raise ValueError(f"the decision of {meeting.date} cannot be in force on that day")
        return self


def load_copom_calendars(path: Path | None = None) -> list[YearCalendar]:
    """Read the calendars, oldest year first."""
    source = path or sources_dir() / "copom_meetings.yml"
    data = yaml.safe_load(source.read_text(encoding="utf-8"))
    calendars = [YearCalendar(**calendar) for calendar in data["calendars"]]
    years = [calendar.year for calendar in calendars]
    if years != sorted(set(years)):
        raise ValueError(f"the years of {source.name} are repeated or out of order")
    return calendars


def expected_back_by(
    series: Series, last_date: date | None, calendars: list[YearCalendar] | None = None
) -> date | None:
    """Last day a series on its yearly survey pause may stay silent, or None when it is not on one.

    The central bank stops asking for the Selic at the end of the year on the day of the year's last meeting.
    So the last survey has to be on that day. An earlier one means that the collection stopped. A later one means that
    the survey goes on: the meeting was rescheduled and the calendar does not know it. A year without a calendar has
    no pause.
    """
    if series.survey_pause != "after_last_copom_meeting" or last_date is None:
        return None
    known_calendars = load_copom_calendars() if calendars is None else calendars
    meeting_days = [
        meeting.date
        for calendar in known_calendars
        if calendar.year == last_date.year
        for meeting in calendar.meetings
    ]
    if not meeting_days or last_date != max(meeting_days):
        return None
    return date(last_date.year + 1, LATEST_RETURN_MONTH, LATEST_RETURN_DAY)


def copom_meeting_table(calendars: list[YearCalendar] | None = None) -> pl.DataFrame:
    """One row per meeting, for the SQL marts.

    ``meeting`` is the name the Focus survey uses: ``R1/2027`` is the first meeting of 2027.
    ``calendar_published`` is null when the announcement date of that year is not recorded.
    """
    rows = [
        (
            f"R{number}/{calendar.year}",
            meeting.date,
            meeting.effective_date,
            calendar.published,
        )
        for calendar in calendars or load_copom_calendars()
        for number, meeting in enumerate(calendar.meetings, start=1)
    ]
    schema = {
        "meeting": pl.String,
        "meeting_date": pl.Date,
        "effective_date": pl.Date,
        "calendar_published": pl.Date,
    }
    return pl.DataFrame(rows, schema=schema, orient="row")
