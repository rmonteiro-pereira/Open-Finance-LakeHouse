"""When the Copom meets, and from which day each decision is in force.

The dates are kept by hand in ``sources/copom_meetings.yml`` because the central bank's open data has no meeting
calendar. The rate decided at each meeting is not here: ``mart_copom_decisions`` reads it from the Selic target series.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date, timedelta
from operator import attrgetter
from pathlib import Path
from typing import NamedTuple

import polars as pl
import yaml
from pydantic import BaseModel, ConfigDict, model_validator

from ofl.registry import sources_dir

# The interest rate pages start on this day, the first one with collected B3 prices. Every calendar of a later
# year needs its announcement date, because the pages show a meeting only from the day its date was public.
FIRST_TRADE_DATE = date(2025, 12, 19)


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

    def named_meetings(self) -> list[tuple[str, CopomMeeting]]:
        """Each meeting with the name the Focus survey uses: ``R1/2027`` is the first meeting of 2027."""
        return [
            (f"R{number}/{self.year}", meeting)
            for number, meeting in enumerate(self.meetings, start=1)
        ]

    def is_public_on(self, day: date) -> bool:
        """Whether the dates were already announced on ``day``. A calendar comes out before its year begins.

        Raises ValueError for a later year without a recorded announcement, because a guess could show dates
        nobody knew.
        """
        if self.year <= day.year:
            return True
        if self.published is None:
            raise ValueError(
                f"no announcement date for the {self.year} Copom calendar, asked on {day}"
            )
        return self.published <= day


class MeetingAhead(NamedTuple):
    """A meeting whose decision is not in force yet, and whether its date was public on the day asked."""

    name: str
    meeting: CopomMeeting
    announced: bool


def meetings_ahead(day: date, calendars: Sequence[YearCalendar]) -> list[MeetingAhead]:
    """Meetings whose decision is not in force on ``day``, one held that day included, in order.

    Raises ValueError when no calendar covers the year of ``day``: its meetings would be missing unnoticed.
    """
    if day.year not in {calendar.year for calendar in calendars}:
        raise ValueError(f"no Copom calendar for {day.year}, asked on {day}")
    return [
        MeetingAhead(name, meeting, calendar.is_public_on(day))
        for calendar in sorted(calendars, key=attrgetter("year"))
        for name, meeting in calendar.named_meetings()
        if meeting.effective_date > day
    ]


def load_copom_calendars(path: Path | None = None) -> list[YearCalendar]:
    """Read the calendars, oldest year first."""
    source = path or sources_dir() / "copom_meetings.yml"
    data = yaml.safe_load(source.read_text(encoding="utf-8"))
    calendars = [YearCalendar(**calendar) for calendar in data["calendars"]]
    years = [calendar.year for calendar in calendars]
    if years != sorted(set(years)):
        raise ValueError(f"the years of {source.name} are repeated or out of order")
    return calendars


def copom_meeting_table(calendars: list[YearCalendar] | None = None) -> pl.DataFrame:
    """One row per meeting, for the SQL marts.

    ``meeting`` is the name the Focus survey uses (see ``YearCalendar.named_meetings``).
    ``calendar_published`` is null when the announcement date of that year is not recorded.
    """
    rows = [
        (
            name,
            meeting.date,
            meeting.effective_date,
            calendar.published,
        )
        for calendar in calendars or load_copom_calendars()
        for name, meeting in calendar.named_meetings()
    ]
    schema = {
        "meeting": pl.String,
        "meeting_date": pl.Date,
        "effective_date": pl.Date,
        "calendar_published": pl.Date,
    }
    return pl.DataFrame(rows, schema=schema, orient="row")
