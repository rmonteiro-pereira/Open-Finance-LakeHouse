"""The freshness limit that travels with the newest data date of a series."""

from datetime import UTC, date, datetime, timedelta

import polars as pl
import pytest
from pydantic import ValidationError

from ofl.ingestion import landing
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
        ({"frequency": "monthly"}, 75 * DAY),
        ({"freshness_sla": "10d"}, 10 * DAY),
        ({"freshness_sla": "72h"}, 3 * DAY),
        ({"frequency": "unknown"}, None),
    ],
)
def test_the_series_budget_comes_before_the_one_of_its_frequency(changes, seconds):
    assert _series(**changes).freshness_limit_seconds == seconds


@pytest.mark.parametrize("budget", ["5", "0d", "5 days", "-1d", "", "12h", "36h"])
def test_a_budget_that_is_not_whole_days_is_refused(budget):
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


def _alert_fires(body: str, now: datetime) -> bool:
    """The alert rule: the age of the newest data date is over the limit pushed with it."""
    values = {line.split("{")[0]: float(line.split()[-1]) for line in body.splitlines()}
    age = now.timestamp() - values["ofl_series_last_success_timestamp_seconds"]
    return age > values["ofl_series_freshness_limit_seconds"]


def _land(monkeypatch, tmp_path, key: str, last_date: date) -> None:
    monkeypatch.setattr(landing, "bronze_uri", lambda *_args: str(tmp_path / key))
    monkeypatch.setattr(landing, "delta_storage_options", dict)
    frame = pl.DataFrame({"date": [date(2026, 12, 4), last_date], "value": [13.75, 13.75]})
    landing.land_bronze(load_registry().series[key], frame)


def test_the_selic_year_end_survey_is_not_late_until_the_end_of_20_january(
    monkeypatch, tmp_path, pushed
):
    _land(monkeypatch, tmp_path, "focus_selic_fim_ano", date(2026, 12, 9))
    body = pushed["focus_selic_fim_ano"]
    assert not _alert_fires(body, datetime(2026, 12, 24, 9, tzinfo=UTC))
    assert not _alert_fires(body, datetime(2027, 1, 20, 23, 59, 59, tzinfo=UTC))
    assert _alert_fires(body, datetime(2027, 1, 21, 0, 0, 1, tzinfo=UTC))


@pytest.mark.parametrize(
    ("key", "last_date"),
    [
        ("focus_selic_fim_ano", date(2026, 12, 8)),  # stopped before the last meeting
        ("focus_cambio_fim_ano", date(2026, 12, 9)),
        ("focus_ipca_12m", date(2026, 12, 9)),
    ],
)
def test_a_survey_that_is_not_on_a_pause_is_late_after_ten_days(
    monkeypatch, tmp_path, pushed, key, last_date
):
    _land(monkeypatch, tmp_path, key, last_date)
    assert _alert_fires(pushed[key], datetime(2026, 12, 20, tzinfo=UTC))


def test_a_pause_never_shortens_the_limit_of_a_series(pushed):
    newest_data = datetime(2026, 12, 9, tzinfo=UTC).timestamp()
    metrics.record_ingest_success(
        _series(freshness_sla="90d"),
        last_obs_epoch=newest_data,
        expected_back_by=date(2027, 1, 20),
    )
    assert not _alert_fires(pushed["example"], datetime(2027, 3, 8, tzinfo=UTC))
