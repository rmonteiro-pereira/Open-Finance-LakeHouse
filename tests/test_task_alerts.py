"""The failure gauge of the DAG tasks. The callbacks need no Airflow, only the context it passes them."""

import importlib
from pathlib import Path
from types import SimpleNamespace

import pytest

from ofl.platform import metrics

DAGS_DIR = Path(__file__).resolve().parents[1] / "orchestration" / "airflow" / "dags"


@pytest.fixture
def alerts(monkeypatch):
    monkeypatch.syspath_prepend(str(DAGS_DIR))
    return importlib.import_module("_alerts")


@pytest.fixture
def pushed(monkeypatch):
    """The last body pushed to each group, as the gateway would keep it."""
    bodies = {}
    monkeypatch.setattr(metrics, "_push", lambda group, body: bodies.update({group: body}))
    return bodies


def _context(task_id, exception=None):
    return {"task_instance": SimpleNamespace(task_id=task_id), "exception": exception}


@pytest.mark.parametrize(
    ("task_id", "group"),
    [("ingest_all", "all"), ("conform_silver", "conform_silver"), ("gold", "gold")],
)
def test_a_task_that_is_not_a_series_clears_its_alert_on_the_next_success(
    alerts, pushed, task_id, group
):
    alerts.ofl_failure_alert(_context(task_id, RuntimeError("pod failed")))
    assert pushed[group].startswith("ofl_ingest_failed{")
    assert pushed[group].endswith("} 1\n")

    alerts.ofl_clear_failure_alert(_context(task_id))
    assert pushed[group].startswith("ofl_ingest_failed{")
    assert pushed[group].endswith("} 0\n")


def test_the_task_of_a_series_leaves_its_alert_to_the_landed_data(alerts, pushed):
    alerts.ofl_failure_alert(_context("ingest_selic", RuntimeError("pod failed")))
    failed = dict(pushed)
    assert 'domain="rates"' in failed["selic"]

    alerts.ofl_clear_failure_alert(_context("ingest_selic"))
    assert pushed == failed
