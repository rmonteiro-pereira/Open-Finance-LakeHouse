"""Airflow failure callback -> per-series ingest-failure metric.

Wired as ``on_failure_callback`` on every ingest task. It runs in the Airflow
worker/scheduler context (NOT inside the pod), so it still fires when the pod
itself dies (OOM/137, image-pull) before it could push anything. Fires only on
FINAL failure (after retries), so a transient API 429 that self-heals is silent.

It is the only source of the metric for a one-series task. ``ofl ingest`` over several series, as in
``ofl_backfill``, also flags each series that failed, because this callback sees
only the command.

The task_id is ``ingest_<series>``, so the series is recovered directly — no
map-index bookkeeping (static per-series tasks, not dynamic mapping).

Silver, gold and the full rebuild are not series, so no landed data clears their gauge. The success
callback does it on their next success.
"""

from __future__ import annotations

from ofl.platform.logging import get_logger

log = get_logger("ofl.airflow.alerts")

_PREFIX = "ingest_"


def _metric_key(context) -> str:
    """The series of an ``ingest_<series>`` task, or the task itself for silver, gold and the full rebuild."""
    ti = context.get("task_instance") or context.get("ti")
    task_id = getattr(ti, "task_id", "") or ""
    return task_id.removeprefix(_PREFIX)


def ofl_failure_alert(context) -> None:
    exc = context.get("exception")
    reason = type(exc).__name__ if exc else "failed"
    key = _metric_key(context)
    try:
        from ofl.platform.metrics import record_ingest_failure, record_ingest_failure_raw
        from ofl.registry import load_registry

        series = load_registry().series.get(key)
        if series is not None:
            record_ingest_failure(series, reason=reason)
        else:
            record_ingest_failure_raw(key, reason=reason)
    except Exception as exc:  # noqa: BLE001 - a callback must never raise
        log.warning("failure_callback_error", key=key, error=str(exc))


def ofl_clear_failure_alert(context) -> None:
    """Clear the alert of a task that is not a series. A series clears its own when its data lands."""
    key = _metric_key(context)
    try:
        from ofl.platform.metrics import record_task_success
        from ofl.registry import load_registry

        if key not in load_registry().series:
            record_task_success(key)
    except Exception as exc:  # noqa: BLE001 - a callback must never raise
        log.warning("success_callback_error", key=key, error=str(exc))
