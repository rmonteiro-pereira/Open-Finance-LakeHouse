"""Per-series operational metrics, pushed to a Prometheus Pushgateway.

Ingest pods are short-lived KubernetesPodOperator pods — Prometheus can't scrape
them before they exit — so they *push* their state to a Pushgateway, which
Prometheus scrapes. Alertmanager then turns the metrics into individual,
per-series e-mail alerts (failure / data-quality / freshness).

Everything here is env-gated on ``OFL_PUSHGATEWAY_URL``: with no gateway configured
(local dev, tests) every call is a no-op. A push that fails is only logged, so ingestion
never depends on the metrics backend. The list of expected series is the exception:
:func:`push_expected_series` raises, because its push is all that its task does.

Only the stdlib is used, so this module is safe to import from the lightweight Airflow
worker context (failure callbacks) as well as from inside the ingest image.

Metric model — uniform label set ``{series, source, domain, cadence}`` so the
series key is the universal join across Prometheus, OpenMetadata (bronze/{series}
table) and the OpenLineage job name:

    ofl_series_last_success_timestamp_seconds   latest landed *data* date (not wall-clock).
    ofl_series_freshness_limit_seconds          how old that date may be (from the registry, or to the end
                                                of a planned pause of the source).
    ofl_missing_trading_days                    trading days a B3 series lacks (0 = none).
    ofl_missing_trading_days_first_timestamp_seconds, ..._last_timestamp_seconds   which ones.
    ofl_stored_days_not_sent                    complete stored days that the last answer lacked, or brought
                                                without their main value (0 = none), once per fund, bond or meeting.
    ofl_stored_days_not_sent_first_timestamp_seconds, ..._last_timestamp_seconds   which ones.
    ofl_dq_passed / ofl_dq_failed               1/0 — last contract verdict for the series.
    ofl_ingest_failed                           1/0 — last run failed, after retries when it was a task of its own.
    ofl_ingest_finished_timestamp_seconds       when the last run that did not fail ended, with data or without.

One metric lives in a group of its own, ``job=ofl_registry``, and has only the label ``series``:

    ofl_series_expected                         1 for every active series of the registry.

The Research worker is not a series. It has the group ``job=ofl_research``, without labels:

    ofl_research_disk_full                      1 while the disk has no space for new documents, 0 otherwise.
    ofl_research_inputs_aside                   stored news and letters that the library refused and no longer tries.

The grouping key is just ``series`` (one Pushgateway group per series). Pushes use
POST so same-named metrics are replaced while the others in the group survive — a
later success POST resets the failure/dq gauges to 0 without clobbering the
freshness timestamp. The list of expected series uses PUT, which replaces the whole
group, so a series that is no longer active leaves it.

The date and its limit travel together, so one alert rule serves every series. The gateway
keeps a group until someone deletes it: delete the group of a series that is retired or
paused, or it goes stale and alerts for ever. A series that never succeeded has no date:
``ofl_ingest_failed`` tells of one that fails, and ``ofl_series_expected`` of one that never runs.
"""

from __future__ import annotations

import os
import time
import urllib.request
from datetime import date, datetime, timedelta, timezone
from typing import TYPE_CHECKING

from ofl.platform.logging import get_logger

if TYPE_CHECKING:
    from ofl.registry import Series

log = get_logger(__name__)

_JOB = "ofl_ingest"
_REGISTRY_JOB = "ofl_registry"
_RESEARCH_JOB = "ofl_research"
_ENV = "OFL_PUSHGATEWAY_URL"
_GOLD_LABELS = {"source": "gold", "domain": "gold", "cadence": "on_build"}


def _labels(series: Series) -> dict[str, str]:
    return {
        "source": series.handler,
        "domain": series.domain,
        "cadence": series.frequency,
    }


def _line(name: str, value: float, labels: dict[str, str]) -> str:
    rendered = ",".join(f'{k}="{v}"' for k, v in sorted(labels.items()))
    return f"{name}{{{rendered}}} {value}\n"


def _send(base: str, group: str, body: str, *, method: str) -> None:
    """Send a Prometheus text body to one group of the gateway. Raises when the gateway does not take it."""
    request = urllib.request.Request(
        f"{base.rstrip('/')}/metrics/{group}",
        data=body.encode("utf-8"),
        method=method,
        headers={"Content-Type": "text/plain; version=0.0.4"},
    )
    urllib.request.urlopen(request, timeout=5).close()  # noqa: S310 - in-cluster gateway


def _push(series_key: str, body: str) -> None:
    """POST a Prometheus text body to the gateway under group ``series=<key>``."""
    base = os.getenv(_ENV)
    if not base:
        return
    try:
        _send(base, f"job/{_JOB}/series/{series_key}", body, method="POST")
    except Exception as exc:  # noqa: BLE001 - metrics are best-effort
        log.warning("pushgateway_push_failed", series=series_key, error=str(exc))


def _push_research(name: str, value: int) -> None:
    """POST one gauge of the Research worker. The gateway keeps it until another value is sent."""
    base = os.getenv(_ENV)
    if not base:
        return
    try:
        _send(base, f"job/{_RESEARCH_JOB}", _line(name, value, {}), method="POST")
    except Exception as exc:  # noqa: BLE001 - metrics are best-effort
        log.warning("pushgateway_push_failed", job=_RESEARCH_JOB, error=str(exc))


def record_research_inputs_aside(count: int) -> None:
    """Say how many stored files the library syncs stopped trying, because their content was refused."""
    _push_research("ofl_research_inputs_aside", count)


def record_research_disk(*, full: bool) -> None:
    """Say whether the Research worker has no disk space for new documents.

    It is not a series, and it has an alert of its own, which ends only when a zero is sent.
    """
    _push_research("ofl_research_disk_full", int(full))


def push_expected_series(expected: list[Series]) -> None:
    """Replace the gateway's list of the series that must be collected. Raises when the push fails.

    The alert for a series that never runs starts from this list, because a series that pushes nothing
    cannot tell of itself.
    """
    if not expected:
        # An empty list would replace the good one, and the alert would go quiet for every series.
        raise ValueError("no active series in the registry: the list of expected series was not pushed")
    base = os.getenv(_ENV)
    if not base:
        log.warning("expected_series_not_pushed", reason=f"{_ENV} is not set")
        return
    body = "".join(_line("ofl_series_expected", 1, {"series": series.key}) for series in expected)
    _send(base, f"job/{_REGISTRY_JOB}", body, method="PUT")
    log.info("expected_series_pushed", series=len(expected))


def record_ingest_finished(series: Series) -> None:
    """Tell that a run of ``series`` ended without failing, whether or not it brought data.

    Some runs bring nothing and push nothing else. Without this they would look like runs that never happened.
    """
    _push(series.key, _line("ofl_ingest_finished_timestamp_seconds", time.time(), _labels(series)))


def _freshness_limit(series: Series, last_obs_epoch: float, expected_back_by: date | None) -> int | None:
    """How old the newest data date may be, stretched to the end of the day the series must be back."""
    limit = series.freshness_limit_seconds
    if limit is None or expected_back_by is None:
        return limit
    first_late_day = expected_back_by + timedelta(days=1)
    return max(limit, int(start_of_day_epoch(first_late_day) - last_obs_epoch))


def record_ingest_success(
    series: Series, *, last_obs_epoch: float | None, expected_back_by: date | None = None, run_failed: bool = False
) -> None:
    """Mark the landed data healthy: refresh freshness, clear failure/dq gauges.

    A run that landed some days but ends as a failure passes ``run_failed``, and the failure gauge is left as it
    is. Clearing it and raising it again would look like a new alert on every such run.

    ``expected_back_by`` is the last day of a planned pause of the source: until it ends, the series is not late.
    """
    labels = _labels(series)
    body = _line("ofl_dq_passed", 1, labels)
    body += _line("ofl_dq_failed", 0, labels)
    if not run_failed:
        body += _line("ofl_ingest_failed", 0, labels)
    if last_obs_epoch is not None:
        body += _line("ofl_series_last_success_timestamp_seconds", last_obs_epoch, labels)
        limit = _freshness_limit(series, last_obs_epoch, expected_back_by)
        if limit is not None:
            body += _line("ofl_series_freshness_limit_seconds", limit, labels)
    _push(series.key, body)


def record_dq_failure(series: Series, *, check: str, breaches: int = 0) -> None:
    """Flag a data-quality contract violation (task will fail; bronze withheld)."""
    labels = {**_labels(series), "check": check}
    body = _line("ofl_dq_failed", 1, labels)
    body += _line("ofl_dq_passed", 0, _labels(series))
    if breaches:
        body += _line("ofl_dq_rows_failed", breaches, labels)
    _push(series.key, body)


def record_missing_days(series: Series, missing: list[date]) -> None:
    """Set how many trading days ``series`` lacks, and the first and the last of them.

    Pushed after every run, so the count goes back to zero by itself once the days arrive. The dates are values
    and not labels: as labels, a gap that grows by one day would look like a new alert every day.
    """
    _push(series.key, _days_lines("ofl_missing_trading_days", missing, _labels(series)))


def record_stored_days_not_sent(series: Series, days: list[date]) -> None:
    """Set how many complete stored days the answer lacked or brought incomplete, and the first and the last of them.

    Pushed after every run that replaces days, which is a success all the same, so the count goes back to zero by
    itself once the source sends them complete. The dates are values, as in :func:`record_missing_days`.
    """
    _push(series.key, _days_lines("ofl_stored_days_not_sent", days, _labels(series)))


def _days_lines(name: str, days: list[date], labels: dict[str, str]) -> str:
    """The count of ``days`` as the gauge ``name``, with the first and the last of them beside it."""
    first = start_of_day_epoch(min(days)) if days else 0
    last = start_of_day_epoch(max(days)) if days else 0
    body = _line(name, len(days), labels)
    body += _line(f"{name}_first_timestamp_seconds", first, labels)
    body += _line(f"{name}_last_timestamp_seconds", last, labels)
    return body


def start_of_day_epoch(day: date) -> float:
    """Start of ``day`` in UTC, as epoch seconds."""
    return datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp()


def record_gold_check_failure(mart: str, *, check: str, violations: int) -> None:
    """Flag a gold post-build check violation (the mart is withheld).

    The gold task fails too, unless the mart is in ``SELF_WITHHELD_MARTS``: then this
    metric is the only alert.

    :func:`record_gold_checks_passed` clears it on the next build that passes.

    Marts aren't registry series, so the labels are fixed rather than derived;
    the Pushgateway group key is the mart name — one group per gold table, just
    as ingestion keeps one per bronze series (the names don't collide: marts are
    ``mart_*``). Reuses the ``ofl_dq_*`` metric family so the same Alertmanager
    routes fire for a gold breach as for a bronze one.
    """
    labels = {**_GOLD_LABELS, "check": check}
    body = _line("ofl_dq_failed", 1, labels)
    body += _line("ofl_dq_passed", 0, _GOLD_LABELS)
    body += _line("ofl_dq_rows_failed", violations, labels)
    _push(mart, body)


def record_gold_checks_passed(mart: str) -> None:
    """Mark the mart healthy, clearing the gauges of an earlier violation.

    A push replaces every value of the same metric name in the mart's group, so the
    failed gauge goes to zero whichever check had raised it.
    """
    body = _line("ofl_dq_passed", 1, _GOLD_LABELS)
    body += _line("ofl_dq_failed", 0, _GOLD_LABELS)
    body += _line("ofl_dq_rows_failed", 0, _GOLD_LABELS)
    _push(mart, body)


def record_ingest_failure(series: Series, *, reason: str) -> None:
    """Flag an ingest run failure.

    A one-series task is flagged by the Airflow ``on_failure_callback``, after its last retry. A command that
    collects several series flags each failed one itself, because the callback sees only the command. It leaves
    out a contract breach, which :func:`record_dq_failure` has already flagged.

    The command and the callback never flag the same failure of a series: ``reason`` is a label, so a second push
    with another reason would look like a new alert. :func:`record_ingest_success` clears the gauge whatever its
    reason was, the next time the series lands.
    """
    labels = {**_labels(series), "reason": reason}
    _push(series.key, _line("ofl_ingest_failed", 1, labels))


def record_ingest_failure_raw(series_key: str, *, reason: str) -> None:
    """Failure path when the series can't be resolved against the registry."""
    labels = {"source": "unknown", "domain": "unknown", "cadence": "unknown", "reason": reason}
    _push(series_key, _line("ofl_ingest_failed", 1, labels))


def record_task_success(task_key: str) -> None:
    """Clear the gauge of a task that is not a series, such as silver, gold or the full rebuild.

    A push replaces every value of the same metric name in the group, so the gauge goes to zero whatever
    reason :func:`record_ingest_failure_raw` had given it.
    """
    labels = {"source": "unknown", "domain": "unknown", "cadence": "unknown"}
    _push(task_key, _line("ofl_ingest_failed", 0, labels))
