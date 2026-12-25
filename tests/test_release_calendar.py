"""The freshness limits against the days on which the sources really published."""

from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import pytest
import yaml

from ofl.registry import load_registry

CALENDAR = yaml.safe_load((Path(__file__).parent / "fixtures/release_calendar.yml").read_text())


@dataclass(frozen=True)
class Wait:
    """The newest number a source had, and the day the next one replaced it."""

    newest: date
    next_release: date

    @property
    def days(self) -> int:
        return (self.next_release - self.newest).days


def _previous(period: date, frequency: str) -> date:
    if frequency == "annual":
        return period.replace(year=period.year - 1)
    return (period - timedelta(days=1)).replace(day=1)


def _waits(key: str) -> list[Wait]:
    calendar = next(entry for entry in CALENDAR.values() if key in entry["series"])
    frequency = load_registry().series[key].frequency
    copy_delay = timedelta(days=calendar.get("days_after", 0))
    return [
        Wait(_previous(date.fromisoformat(f"{month}-01"), frequency), released + copy_delay)
        for month, released in calendar["released"].items()
    ]


# The last column is how many days, at most, a release that did not arrive would have taken to show as late.
@pytest.mark.parametrize(
    ("key", "longest_wait", "slowest_warning"),
    [
        ("credito_total", 91, 21),
        ("inadimplencia_pf", 91, 21),
        ("inadimplencia_pj", 91, 21),
        ("divida_pib", 91, 18),
        ("dlsp_pib", 91, 18),
        ("resultado_primario", 91, 18),
        ("ipea_nfsp_primario", 98, 11),
        ("ibge", 94, 21),
        ("ipca", 72, 8),
        ("inpc", 72, 8),
        ("ibc_br", 110, 15),
        ("ipea_pib", 75, 16),
        ("ipea_divida_liquida", 856, 13),
    ],
)
def test_a_series_is_late_only_when_a_release_was_missed(key, longest_wait, slowest_warning):
    limit = load_registry().series[key].freshness_limit_days
    waits = [wait.days for wait in _waits(key)]
    assert max(waits) == longest_wait
    assert longest_wait <= limit, "late while the source had nothing newer"
    assert max(limit + 1 - days for days in waits) == slowest_warning
