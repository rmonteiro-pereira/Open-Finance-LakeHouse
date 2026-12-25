"""How a day without data ends, and how a missing trading day is noticed.

B3's portal is a fake transport and every contract row is invented.
"""

import io
import json
import time
from datetime import UTC, date, datetime
from urllib.parse import parse_qs, urlsplit

import polars as pl
import pytest
import requests
from deltalake import DeltaTable
from structlog.testing import capture_logs

from ofl.b3_trading_days import KnownAbsence, trading_days
from ofl.ingestion import b3_arquivos, landing, run_ingestion
from ofl.ingestion.b3_arquivos import B3NoAnswerError, B3RefusedError
from ofl.ingestion.b3_missing_days import (
    EVERY_CONTRACT,
    MissingDay,
    find_missing_days,
    missing_windows,
    report_missing_days,
)
from ofl.platform import metrics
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


@pytest.fixture
def pushed(monkeypatch):
    """What the gateway holds for a group: the last value and labels of each metric name, as a POST replaces them."""
    groups = {}

    def push(group, body):
        for line in body.splitlines():
            series, value = line.rsplit(" ", 1)
            groups.setdefault(group, {})[series.split("{")[0]] = (series, float(value))

    monkeypatch.setattr(metrics, "_push", push)
    return groups


def missing_gauge(pushed, key=QUOTES):
    return pushed[key]["ofl_missing_trading_days"]


def missing_days_entry(logs):
    return next((entry for entry in logs if entry["event"] == "b3_missing_days"), None)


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


def test_a_trading_day_without_a_file_is_a_warning_and_a_holiday_is_not(
    portal, bronze, monkeypatch
):
    monkeypatch.setenv("OFL_B3_WINDOW", "2026-11-19..2026-11-20")
    with capture_logs() as logs:
        collect()
    assert days_without_data(logs) == {
        "2026-11-19": ("no_file", "warning"),
        "2026-11-20": ("no_file", "info"),
    }


@pytest.mark.parametrize("step", ["token_status", "file_status"])
@pytest.mark.parametrize("status", [401, 403, 429])
def test_a_refusal_stops_the_run_and_fails_it_after_storing_what_arrived(
    portal, bronze, step, status
):
    portal.files = {day: quote_file(day) for day in (TUESDAY, WEDNESDAY, THURSDAY)}
    setattr(portal, step, {WEDNESDAY: status})
    with pytest.raises(B3RefusedError, match=f"2026-12-16 with HTTP {status}"):
        collect()

    assert bronze() == [TUESDAY]
    assert THURSDAY not in portal.asked
    # Only an expired token is worth another try.
    tries = 3 if (step, status) == ("file_status", 401) else 1
    assert portal.asked.count(WEDNESDAY) == tries


@pytest.mark.parametrize("step", ["land_bronze", "report_missing_days"])
def test_a_second_error_never_hides_the_refusal(portal, bronze, monkeypatch, step):
    def fail(*_args, **_options):
        raise OSError("the store is away")

    monkeypatch.setattr(b3_arquivos, step, fail)
    portal.files = {TUESDAY: quote_file(TUESDAY)}
    portal.token_status = {WEDNESDAY: 403}
    with capture_logs() as logs, pytest.raises(B3RefusedError):
        collect()
    assert "b3_store_or_check_failed" in {entry["event"] for entry in logs}

    # Without a refusal, the error is the failure.
    portal.token_status = {}
    with pytest.raises(OSError, match="the store is away"):
        collect()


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


FRIDAY, MONDAY = date(2026, 12, 11), date(2026, 12, 14)
GROUPS = ["DI1", "DAP", "CPM"]


def stored(*days, contracts=CONTRACTS):
    rows = [(day, symbol) for day in days for symbol in contracts]
    return pl.DataFrame(rows, schema={"date": pl.Date, "symbol": pl.String}, orient="row")


def absence(day, group=None):
    return KnownAbsence(file="F", contract_group=group, reason="invented", days=(day,))


def test_a_day_and_a_contract_group_are_missing_until_they_are_stored():
    without_dap = stored(MONDAY, contracts=("DI1F27", "CPMF27C100000"))
    found = find_missing_days(
        pl.concat([stored(TUESDAY), without_dap]), trading_days(FRIDAY, TUESDAY), GROUPS, []
    )
    assert found == [MissingDay(FRIDAY, (EVERY_CONTRACT,)), MissingDay(MONDAY, ("DAP",))]


def test_a_known_absence_covers_only_its_own_day_and_contracts():
    only_di = stored(MONDAY, TUESDAY, contracts=("DI1F27",))
    known = [absence(FRIDAY), absence(MONDAY, "DAP")]
    found = find_missing_days(only_di, trading_days(FRIDAY, TUESDAY), GROUPS, known)
    assert found == [MissingDay(MONDAY, ("CPM",)), MissingDay(TUESDAY, ("DAP", "CPM"))]


def test_days_in_a_row_make_one_window_over_weekends_and_holidays():
    whole = (EVERY_CONTRACT,)
    before_christmas, after_christmas = date(2026, 12, 23), date(2026, 12, 28)
    missing = [
        MissingDay(FRIDAY, whole),
        MissingDay(MONDAY, whole),
        MissingDay(TUESDAY, ("DAP",)),
        MissingDay(before_christmas, whole),
        MissingDay(after_christmas, whole),
    ]
    assert [str(window) for window in missing_windows(missing)] == [
        "2026-12-11..2026-12-14 (every contract)",
        "2026-12-15..2026-12-15 (DAP)",
        "2026-12-23..2026-12-28 (every contract)",
    ]


def test_a_missing_day_raises_one_steady_alert_that_clears_when_the_day_arrives(
    portal, bronze, pushed, monkeypatch
):
    portal.files = {day: quote_file(day) for day in (FRIDAY, TUESDAY, WEDNESDAY)}
    with capture_logs() as logs:
        collect(lookback_days=5, history_from=str(FRIDAY))

    first_notice = missing_gauge(pushed)
    assert first_notice[1] == 1
    monday_epoch = 1_797_206_400
    assert pushed[QUOTES]["ofl_missing_trading_days_first_timestamp_seconds"][1] == monday_epoch
    assert pushed[QUOTES]["ofl_missing_trading_days_last_timestamp_seconds"][1] == monday_epoch
    entry = missing_days_entry(logs)
    assert entry["log_level"] == "error"
    assert entry["load_with"] == [f"OFL_B3_WINDOW={MONDAY}..{MONDAY} ofl ingest --series {QUOTES}"]
    # The run itself is a success: the days that arrived are stored and the series is not marked as failed.
    assert bronze() == [FRIDAY, TUESDAY, WEDNESDAY]
    assert pushed[QUOTES]["ofl_ingest_failed"][1] == 0

    # The next daily run finds the same gap: same labels and value, so it is the same alert.
    collect(history_from=str(FRIDAY))
    assert missing_gauge(pushed) == first_notice

    # A person loads the window, and the alert clears.
    portal.files[MONDAY] = quote_file(MONDAY)
    monkeypatch.setenv("OFL_B3_WINDOW", f"{MONDAY}..{MONDAY}")
    with capture_logs() as logs:
        collect(history_from=str(FRIDAY))
    assert missing_gauge(pushed) == (first_notice[0], 0)
    assert missing_days_entry(logs) is None


def test_a_growing_gap_keeps_the_labels_of_its_alert(pushed):
    series = load_registry().series[QUOTES]
    metrics.record_missing_days(series, [MONDAY])
    labels, _count = missing_gauge(pushed)
    metrics.record_missing_days(series, [MONDAY, TUESDAY])
    assert missing_gauge(pushed) == (labels, 2)


def test_a_file_without_a_contract_group_is_noticed(portal, bronze, pushed):
    portal.files = {TUESDAY: quote_file(TUESDAY, contracts=("DI1F27", "DAPK27"))}
    with capture_logs() as logs:
        collect(history_from=str(TUESDAY))
    # The 15th is a known absence of DAP at B3, but nothing explains the missing Copom options.
    assert missing_days_entry(logs)["windows"] == ["2026-12-15..2026-12-15 (CPM)"]


def test_what_b3s_own_file_lacked_raises_no_alert(portal, bronze, pushed):
    portal.files = {TUESDAY: quote_file(TUESDAY, contracts=("DI1F27", "CPMF27C100000"))}
    collect(history_from=str(TUESDAY))
    assert missing_gauge(pushed)[1] == 0


def test_a_run_that_brings_nothing_still_checks_the_days(portal, bronze, pushed):
    collect(history_from=str(MONDAY))
    assert missing_gauge(pushed)[1] == 2  # noqa: PLR2004 - Monday and Tuesday


def test_a_refused_run_still_checks_the_days(portal, bronze, pushed):
    portal.token_status = {TUESDAY: 403}
    with pytest.raises(B3RefusedError):
        collect(history_from=str(TUESDAY))
    assert missing_gauge(pushed)[1] == 1


@pytest.mark.parametrize("window", [None, f"{TUESDAY}..{THURSDAY}"], ids=["daily", "back-fill"])
def test_a_refused_run_that_stored_a_day_never_clears_the_failure(
    portal, bronze, pushed, monkeypatch, window
):
    if window:
        monkeypatch.setenv("OFL_B3_WINDOW", window)
    metrics.record_ingest_failure(load_registry().series[QUOTES], reason="AirflowException")
    raised = pushed[QUOTES]["ofl_ingest_failed"]
    portal.files = {TUESDAY: quote_file(TUESDAY)}
    portal.token_status = {WEDNESDAY: 403}
    cleared = []
    push = metrics._push

    def watching_push(group, body):
        push(group, body)
        cleared.append(pushed[group]["ofl_ingest_failed"] != raised)

    monkeypatch.setattr(metrics, "_push", watching_push)
    with pytest.raises(B3RefusedError):
        collect()
    assert cleared
    assert not any(cleared)
    # The stored day still counts for how fresh the series is.
    tuesday_epoch = 1_797_292_800
    assert pushed[QUOTES]["ofl_series_last_success_timestamp_seconds"][1] == tuesday_epoch

    # The next run that B3 serves clears it.
    monkeypatch.delenv("OFL_B3_WINDOW", raising=False)
    portal.token_status = {}
    collect()
    assert pushed[QUOTES]["ofl_ingest_failed"][1] == 0


def test_loading_old_days_does_not_make_the_series_look_stale(portal, bronze, pushed, monkeypatch):
    def newest_date():
        epoch = pushed[QUOTES]["ofl_series_last_success_timestamp_seconds"][1]
        return datetime.fromtimestamp(epoch, UTC).date()

    portal.files = {day: quote_file(day) for day in (FRIDAY, WEDNESDAY)}
    collect()
    assert newest_date() == WEDNESDAY

    monkeypatch.setenv("OFL_B3_WINDOW", f"{FRIDAY}..{FRIDAY}")
    collect()
    assert bronze() == [FRIDAY, WEDNESDAY]
    assert newest_date() == WEDNESDAY


def test_the_registry_checks_both_histories_and_asks_only_the_quotes_for_contract_groups():
    b3_series = load_registry().by_handler("b3_arquivos")
    groups = {s.key: s.extra.get("contract_groups") for s in b3_series if "history_from" in s.extra}
    assert groups == {QUOTES: GROUPS, "b3_oi": None}


def test_open_interest_is_checked_from_its_first_loaded_day_without_the_two_days_b3_lacks(bronze, pushed):
    open_interest = load_registry().series["b3_oi"]
    # By Monday 3 August the file of Thursday 30 July is due, and nothing is stored in this test.
    report_missing_days(open_interest, date(2026, 8, 3))
    sessions = trading_days(date(2025, 12, 19), date(2026, 7, 30))
    assert {date(2026, 6, 11), date(2026, 7, 30)} <= set(sessions)
    assert missing_gauge(pushed, "b3_oi")[1] == len(sessions) - 2

    first_missing = pushed["b3_oi"]["ofl_missing_trading_days_first_timestamp_seconds"][1]
    assert datetime.fromtimestamp(first_missing, UTC).date() == date(2025, 12, 19)
    last_missing = pushed["b3_oi"]["ofl_missing_trading_days_last_timestamp_seconds"][1]
    assert datetime.fromtimestamp(last_missing, UTC).date() == date(2026, 7, 29)


def test_a_series_without_a_first_day_in_the_registry_is_not_checked(portal, bronze, pushed):
    with capture_logs() as logs:
        collect("b3_instruments")
    assert "ofl_missing_trading_days" not in pushed.get("b3_instruments", {})
    assert missing_days_entry(logs) is None
