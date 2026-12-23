"""How a day without data ends, and how a missing trading day is noticed.

B3's portal is a fake transport and every contract row is invented.
"""

import io
import json
import time
from datetime import date
from urllib.parse import parse_qs, urlsplit

import polars as pl
import pytest
import requests
from deltalake import DeltaTable
from structlog.testing import capture_logs

from ofl.ingestion import b3_arquivos, landing, run_ingestion
from ofl.ingestion.b3_arquivos import B3NoAnswerError, B3RefusedError
from ofl.platform.http import RequestLimitExceeded
from ofl.registry import HostRequestLimit, RequestLimits, load_registry

HEADER = (
    "RptDt;TckrSymb;ISIN;SgmtNm;MinPric;MaxPric;TradAvrgPric;LastPric;OscnPctg;"
    "AdjstdQt;AdjstdQtTax;RefPric;TradQty;FinInstrmQty;NtlFinVol\n"
)
CONTRACTS = ("DI1F27", "DAPK27", "CPMF27C100000")
QUOTES = "b3_deriv_quotes"
# A Thursday. The daily run asks for the 15th, the 16th and the 17th, and the 15th is the last day due.
TODAY = date(2026, 12, 17)
TUESDAY, WEDNESDAY, THURSDAY = (date(2026, 12, day) for day in (15, 16, 17))


def quote_file(day, contracts=CONTRACTS):
    rows = [f"{day};{symbol};X;FINANCIAL;1;1;1;1;0;1;1;1;1;1;1\n" for symbol in contracts]
    return (HEADER + "".join(rows)).encode("latin-1")


class Portal:
    """B3's portal: ``files`` holds the answer for a day, ``token_status`` and ``file_status`` its errors."""

    def __init__(self):
        self.files = {}
        self.token_status = {}
        self.file_status = {}
        self.asked = []

    def send(self, request, **_options):
        query = parse_qs(urlsplit(request.url).query)
        if "token" in query:
            day = date.fromisoformat(query["token"][0])
            status = self.file_status.get(day, 200)
            return self._answer(request, status, self.files.get(day, b""))
        day = date.fromisoformat(query["date"][0])
        self.asked.append(day)
        known = day in self.files or day in self.file_status
        status = self.token_status.get(day, 200 if known else 400)
        return self._answer(request, status, json.dumps({"token": day.isoformat()}).encode())

    @staticmethod
    def _answer(request, status, body):
        response = requests.Response()
        response.status_code = status
        response.raw = io.BytesIO(body)
        response.url = request.url
        response.request = request
        return response


class _Today(date):
    @classmethod
    def today(cls):
        return cls(TODAY.year, TODAY.month, TODAY.day)


@pytest.fixture
def portal(monkeypatch):
    fake = Portal()
    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", fake.send)
    monkeypatch.setattr(time, "sleep", lambda _seconds: None)
    monkeypatch.setattr(b3_arquivos, "date", _Today)
    return fake


@pytest.fixture
def bronze(monkeypatch, tmp_path):
    """Keep the Delta tables local; gives a reader of the days stored for a series."""
    monkeypatch.delenv("OFL_B3_WINDOW", raising=False)
    monkeypatch.delenv("OFL_PUSHGATEWAY_URL", raising=False)
    monkeypatch.setattr(landing, "bronze_uri", lambda _fact, key: str(tmp_path / key))
    monkeypatch.setattr(landing, "delta_storage_options", dict)

    def stored_days(key=QUOTES):
        uri = str(tmp_path / key)
        if not DeltaTable.is_deltatable(uri):
            return []
        stored = pl.from_arrow(DeltaTable(uri).to_pyarrow_table(columns=["date"]))
        return stored["date"].unique().sort().to_list()

    return stored_days


def collect(key=QUOTES, **changes):
    series = load_registry().series[key]
    run_ingestion(series.model_copy(update={"extra": series.extra | changes}))


def days_without_data(logs):
    return {
        entry["date"]: (entry["reason"], entry["log_level"])
        for entry in logs
        if entry["event"] == "b3_day_without_data"
    }


def test_each_reason_is_logged_and_the_other_days_are_stored(portal, bronze):
    portal.files = {
        date(2026, 12, 10): b"",
        date(2026, 12, 11): b"not;the;layout\n1;2;3\n",
        TUESDAY: quote_file(TUESDAY),
        WEDNESDAY: HEADER.encode(),
    }
    portal.file_status = {date(2026, 12, 14): 500}
    with capture_logs() as logs:
        collect(lookback_days=6)

    assert bronze() == [TUESDAY]
    assert days_without_data(logs) == {
        "2026-12-10": ("empty_answer", "warning"),
        "2026-12-11": ("unreadable_file", "warning"),
        "2026-12-14": ("no_answer", "warning"),
        "2026-12-16": ("empty_answer", "warning"),
        # Today's file is not out yet, which is normal.
        "2026-12-17": ("no_file", "info"),
    }


def test_a_trading_day_without_a_file_is_a_warning_and_a_holiday_is_not(portal, bronze, monkeypatch):
    monkeypatch.setenv("OFL_B3_WINDOW", "2026-11-19..2026-11-20")
    with capture_logs() as logs:
        collect()
    assert days_without_data(logs) == {
        "2026-11-19": ("no_file", "warning"),
        "2026-11-20": ("no_file", "info"),
    }


@pytest.mark.parametrize("step", ["token_status", "file_status"])
@pytest.mark.parametrize("status", [401, 403, 429])
def test_a_refusal_stops_the_run_and_fails_it_after_storing_what_arrived(portal, bronze, step, status):
    portal.files = {day: quote_file(day) for day in (TUESDAY, WEDNESDAY, THURSDAY)}
    setattr(portal, step, {WEDNESDAY: status})
    with pytest.raises(B3RefusedError, match=f"2026-12-16 with HTTP {status}"):
        collect()

    assert bronze() == [TUESDAY]
    assert THURSDAY not in portal.asked
    # Only an expired token is worth another try.
    tries = 3 if (step, status) == ("file_status", 401) else 1
    assert portal.asked.count(WEDNESDAY) == tries


def test_the_request_limit_also_leaves_the_days_that_arrived_stored(portal, bronze, monkeypatch):
    portal.files = {day: quote_file(day) for day in (TUESDAY, WEDNESDAY, THURSDAY)}
    limits = RequestLimits(hosts={"arquivos.b3.com.br": HostRequestLimit(per_run=3)})
    registry = load_registry().model_copy(update={"request_limits": limits})
    monkeypatch.setattr("ofl.ingestion.load_registry", lambda: registry)
    with pytest.raises(RequestLimitExceeded):
        collect()
    assert bronze() == [TUESDAY]


def test_a_portal_that_never_answers_is_a_failure(portal, bronze):
    portal.token_status = dict.fromkeys((TUESDAY, WEDNESDAY, THURSDAY), 503)
    with pytest.raises(B3NoAnswerError, match="3 day"):
        collect()
    assert bronze() == []


def test_a_refused_snapshot_run_keeps_the_stored_instruments(portal, bronze, monkeypatch):
    instruments = pl.DataFrame({"date": [WEDNESDAY], "symbol": ["DI1F27"]})
    parser = {"InstrumentsConsolidated": lambda _raw: instruments.with_columns(date=TUESDAY)}
    landing.land_bronze(load_registry().series["b3_instruments"], instruments)
    monkeypatch.setattr(b3_arquivos, "_PARSERS", b3_arquivos._PARSERS | parser)
    portal.files = {TUESDAY: b"older snapshot"}
    portal.token_status = {WEDNESDAY: 403}
    with pytest.raises(B3RefusedError):
        collect("b3_instruments")
    assert bronze("b3_instruments") == [WEDNESDAY]
