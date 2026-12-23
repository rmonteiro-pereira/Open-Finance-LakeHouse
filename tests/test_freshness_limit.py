"""The freshness limit that travels with the newest data date of a series."""

from datetime import UTC, date, datetime, timedelta

import pytest
from pydantic import ValidationError

from ofl.platform import metrics
from ofl.registry import Series, load_registry

DAY = 86_400


def _series(**changes) -> Series:
    fields = {
        "key": "example",
        "domain": "macro",
        "handler": "bacen_sgs",
        "name": "Example",
        "frequency": "daily",
    }
    return Series(**(fields | changes))


@pytest.fixture
def pushed(monkeypatch):
    bodies = {}
    monkeypatch.setattr(metrics, "_push", bodies.setdefault)
    return bodies


def test_every_active_series_has_a_limit():
    without_limit = [
        series.key for series in load_registry().active() if series.freshness_limit_seconds is None
    ]
    assert without_limit == []


@pytest.mark.parametrize(
    ("changes", "seconds"),
    [
        ({}, 7 * DAY),
        ({"frequency": "monthly"}, 115 * DAY),
        ({"freshness_sla": "10d"}, 10 * DAY),
        ({"freshness_sla": "72h"}, 3 * DAY),
        ({"frequency": "unknown"}, None),
    ],
)
def test_the_series_budget_comes_before_the_one_of_its_frequency(changes, seconds):
    assert _series(**changes).freshness_limit_seconds == seconds


@pytest.mark.parametrize("budget", ["5", "0d", "5 days", "-1d", ""])
def test_a_budget_that_is_not_hours_or_days_is_refused(budget):
    with pytest.raises(ValidationError, match="freshness_sla"):
        _series(freshness_sla=budget)


def test_a_daily_series_is_not_late_over_a_christmas_weekend():
    newest_data = datetime(2026, 12, 23, tzinfo=UTC)
    next_collection = datetime(2026, 12, 29, 6, tzinfo=UTC)
    assert (next_collection - newest_data).total_seconds() < _series().freshness_limit_seconds


def test_a_daily_series_that_stopped_is_late_after_a_week():
    stopped = date(2026, 10, 18)
    assert timedelta(seconds=_series().freshness_limit_seconds) < date(2026, 10, 26) - stopped


def test_the_limit_is_pushed_with_the_date(pushed):
    metrics.record_ingest_success(_series(), last_obs_epoch=1_000.0)
    labels = '{cadence="daily",domain="macro",source="bacen_sgs"}'
    assert f"ofl_series_last_success_timestamp_seconds{labels} 1000.0\n" in pushed["example"]
    assert f"ofl_series_freshness_limit_seconds{labels} {7 * DAY}\n" in pushed["example"]


def test_a_series_without_a_data_date_pushes_no_limit(pushed):
    metrics.record_ingest_success(_series(), last_obs_epoch=None)
    assert "freshness_limit" not in pushed["example"]
