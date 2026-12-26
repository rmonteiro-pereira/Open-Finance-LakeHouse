"""Unit tests for the BACEN SGS window walk (``ofl.ingestion.bacen``).

The walk is pure control flow around ``_get_window``, so every test stubs that
one seam and drives ``fetch_sgs`` offline — same convention as the other
extractor tests.
"""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest
import requests
from structlog.testing import capture_logs

from ofl.ingestion import bacen
from ofl.ingestion.bacen import fetch_sgs
from ofl.registry import load_registry


def _payload(rows: list[tuple[str, str]]) -> list[dict]:
    return [{"data": d, "valor": v} for d, v in rows]


class _WindowStub:
    """Record every requested window and answer from a canned script."""

    def __init__(self, script):
        self.script = list(script)
        self.calls: list[tuple[date, date]] = []

    def __call__(self, series_id: int, start: date, end: date):
        self.calls.append((start, end))
        if not self.script:
            return "empty", None
        return self.script.pop(0)


def test_walk_survives_leap_day_end(monkeypatch):
    """A walk anchored on Feb 29 must not crash when the window start lands in a
    non-leap year.

    ``fetch_sgs`` defaults ``end`` to ``date.today()``: on 2024-02-29 the first
    window start was ``end.replace(year=2015)`` — a ``ValueError``, which took
    down every ``bacen_sgs`` series scheduled that day. The walk must clamp to
    Feb 28 instead of raising.
    """
    stub = _WindowStub([("ok", _payload([("29/02/2024", "13.65")]))])
    monkeypatch.setattr(bacen, "_get_window", stub)

    # floor year 2019 is not a leap year, so the first window start is
    # "2019-02-29" — the exact shape that used to raise ValueError.
    out = fetch_sgs(1, end=date(2024, 2, 29), since=date(2019, 1, 1))

    assert out.height == 1
    assert out.row(0, named=True) == {"date": date(2024, 2, 29), "value": 13.65}
    # The clamped window must still be sane: start <= end, floored at `since`.
    for start, end in stub.calls:
        assert start <= end
        assert start >= date(2019, 1, 1)


def test_walk_dedups_overlapping_windows(monkeypatch):
    """SGS windows overlap at the seams; the same (date, value) row landing in
    two windows must survive as exactly one output row."""
    stub = _WindowStub(
        [
            ("ok", _payload([("02/01/2020", "2.0"), ("03/01/2020", "3.0")])),
            ("ok", _payload([("01/01/2015", "1.0"), ("02/01/2020", "2.0")])),
        ]
    )
    monkeypatch.setattr(bacen, "_get_window", stub)

    out = fetch_sgs(1, end=date(2024, 6, 30), since=date(2010, 1, 1))

    assert out["date"].to_list() == [date(2015, 1, 1), date(2020, 1, 2), date(2020, 1, 3)]
    assert out["date"].n_unique() == out.height


def test_walk_stops_after_inception(monkeypatch):
    """Once data has been seen, the first empty window means the walk has passed
    the series' first observation — it must stop, not scan back to 1900."""
    stub = _WindowStub(
        [
            ("ok", _payload([("01/06/2019", "1.0")])),
            ("empty", None),
            # Anything after this would be a bug; the stub would keep answering
            # "empty" and the call count below would grow.
        ]
    )
    monkeypatch.setattr(bacen, "_get_window", stub)

    out = fetch_sgs(1, end=date(2024, 6, 30))

    assert out.height == 1
    assert len(stub.calls) == 2


def test_walk_reads_the_first_year_in_one_window(monkeypatch):
    """The walk used to ask for the floor's year one day at a time and stop at the first weekend."""
    windows = []

    def business_days_only(_series_id, start, end):
        windows.append((start, end))
        days = pl.date_range(start, end, eager=True)
        rows = [(day.strftime("%d/%m/%Y"), "1.0") for day in days if day.isoweekday() <= 5]
        return ("ok", _payload(rows)) if rows else ("empty", None)

    monkeypatch.setattr(bacen, "_get_window", business_days_only)
    out = fetch_sgs(1, end=date(2026, 12, 23), since=date(1994, 7, 1))

    assert out["date"].min() == date(1994, 7, 1)
    assert windows[-1][0] == date(1994, 7, 1)
    assert len(windows) == 4


def test_walk_returns_empty_frame_when_no_data(monkeypatch):
    monkeypatch.setattr(bacen, "_get_window", _WindowStub([]))
    out = fetch_sgs(1, end=date(2024, 6, 30), since=date(2023, 1, 1))
    assert out.height == 0
    assert out.schema == pl.Schema({"date": pl.Date, "value": pl.Float64})


def test_a_window_that_keeps_failing_fails_the_fetch(monkeypatch):
    calls = []

    def _always_error(series_id, start, end):
        calls.append((start, end))
        return "error", None

    monkeypatch.setattr(bacen, "_get_window", _always_error)
    monkeypatch.setattr(bacen.time, "sleep", lambda _s: None)
    with pytest.raises(RuntimeError, match="SGS series 1705"):
        bacen.fetch_sgs(1705, end=date(2026, 10, 9))
    assert len(calls) == 3  # one window, tried three times; no walk through older decades


def test_complete_snapshot_walk_reaches_the_configured_floor(monkeypatch):
    stub = _WindowStub(
        [
            ("ok", _payload([("30/06/2024", "30.0")])),
            ("ok", _payload([("01/01/2010", "10.0")])),
        ]
    )
    monkeypatch.setattr(bacen, "_get_window", stub)
    out = fetch_sgs(13621, end=date(2024, 6, 30), since=date(2010, 1, 1), require_complete=True)
    assert stub.calls == [
        (date(2015, 6, 30), date(2024, 6, 30)),
        (date(2010, 1, 1), date(2015, 6, 29)),
    ]
    assert out.rows() == [(date(2010, 1, 1), 10.0), (date(2024, 6, 30), 30.0)]


def test_other_sgs_ingest_keeps_the_existing_window_policy(monkeypatch):
    calls = []
    frame = pl.DataFrame({"date": [date(2024, 6, 30)], "value": [10.0]})

    def fetch(identity, *, since, require_complete):
        calls.append(require_complete)
        return frame

    monkeypatch.setattr(bacen, "fetch_sgs", fetch)
    monkeypatch.setattr(bacen, "land_bronze", lambda _series, df: df)
    assert bacen.ingest_bacen_sgs(load_registry().series["selic"]).equals(frame)
    assert calls == [False]


@pytest.mark.parametrize("status_code", [200, 403, 503])
def test_a_bad_answer_is_logged_with_what_the_api_sent(monkeypatch, status_code):
    """One night the API sent something that was not JSON, and the log could not say what it was."""
    response = requests.Response()
    response.status_code = status_code
    response.headers["Content-Type"] = "text/html; charset=utf-8"
    response._content = b"<html>Try again later" + b" " * 1000
    monkeypatch.setattr(bacen.http, "get", lambda *_args, **_options: response)

    with capture_logs() as logs:
        answer = bacen._get_window(1178, date(2017, 12, 26), date(2026, 12, 26))

    assert answer == ("error", None)
    (entry,) = logs
    assert entry["event"] == "sgs_window_error"
    assert entry["status_code"] == status_code
    assert entry["content_type"] == "text/html; charset=utf-8"
    assert entry["body_start"].startswith("<html>Try again later")
    assert len(entry["body_start"]) == bacen._LOGGED_BODY_CHARS
