"""The days B3 trades, and the known days on which one of its files came without some contracts.

B3 trades on every bank business day except 24 and 31 December, when banks open but the exchange does not.
What no rule can tell is kept by hand in ``sources/b3_known_absences.yml``, each entry with its reason.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field

from ofl.business_calendar import is_business_day
from ofl.registry import sources_dir

# Month and day of the two bank business days on which B3 does not open.
YEAR_END_CLOSURES = frozenset({(12, 24), (12, 31)})


def is_trading_day(day: date) -> bool:
    return is_business_day(day) and (day.month, day.day) not in YEAR_END_CLOSURES


def trading_days(first: date, last: date) -> list[date]:
    """Every trading day from ``first`` to ``last``, both included."""
    calendar_days = (first + timedelta(days=offset) for offset in range((last - first).days + 1))
    return [day for day in calendar_days if is_trading_day(day)]


def previous_trading_day(day: date) -> date:
    """The last trading day before ``day``."""
    day -= timedelta(days=1)
    while not is_trading_day(day):
        day -= timedelta(days=1)
    return day


def last_day_with_a_file_due(today: date) -> date:
    """The newest trading day whose file should be out on ``today``.

    B3 does not say at what time a file comes out, so a day is due only once another session has ended after it.
    """
    return previous_trading_day(previous_trading_day(today))


class KnownAbsence(BaseModel):
    """Days on which B3's own file lacked some contracts, or did not exist, so there is nothing to collect."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    file: str
    # A contract group is the start of its symbols, such as DAP. Without one, the whole file is absent.
    contract_group: str | None = None
    reason: str = Field(min_length=1)
    days: tuple[date, ...] = Field(min_length=1)


def load_known_absences(path: Path | None = None) -> list[KnownAbsence]:
    source = path or sources_dir() / "b3_known_absences.yml"
    data = yaml.safe_load(source.read_text(encoding="utf-8"))
    absences = [KnownAbsence(**absence) for absence in data["absences"]]
    for absence in absences:
        closed_days = [day for day in absence.days if not is_trading_day(day)]
        if closed_days:
            raise ValueError(
                f"{source.name}: B3 does not trade on {closed_days[0]}, so nothing is absent that day"
            )
    return absences
