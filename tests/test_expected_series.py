"""The alert for a series that never runs: the list of expected series, and the mark of a finished run."""

import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
from types import SimpleNamespace
from urllib.error import HTTPError

import pytest

from ofl import cli, ingestion
from ofl.registry import Registry, Series

ACCEPTED = 200
REFUSED = 500


def _series(key: str, **changes) -> Series:
    fields = {
        "key": key,
        "domain": "rates",
        "handler": "bacen_sgs",
        "name": key,
        "frequency": "daily",
    }
    return Series(**(fields | changes))


@pytest.fixture
def gateway(monkeypatch):
    """A local Pushgateway: keeps each request as (method, path, body) and answers with ``status``."""
    state = SimpleNamespace(requests=[], status=ACCEPTED)

    class Gateway(BaseHTTPRequestHandler):
        def _answer(self):
            body = self.rfile.read(int(self.headers["Content-Length"])).decode()
            state.requests.append((self.command, self.path, body))
            self.send_response(state.status)
            self.end_headers()

        do_POST = _answer
        do_PUT = _answer

        def log_message(self, *_args):
            """Keep the test output clean."""

    server = HTTPServer(("127.0.0.1", 0), Gateway)
    Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("OFL_PUSHGATEWAY_URL", f"http://127.0.0.1:{server.server_port}/")
    yield state
    server.shutdown()
    server.server_close()


@pytest.fixture(autouse=True)
def no_lineage(monkeypatch):
    monkeypatch.delenv("OPENLINEAGE_URL", raising=False)


@pytest.fixture
def registered(monkeypatch):
    """Sets the series that the command finds in the registry."""

    def register(*series: Series) -> None:
        registry = Registry(version=1, series={entry.key: entry for entry in series})
        monkeypatch.setattr(cli, "load_registry", lambda: registry)

    return register


def test_the_active_series_replace_the_list_in_one_request(gateway, registered):
    registered(
        _series("selic"),
        _series("stopped", status="paused"),
        _series("future", status="planned"),
        _series("cdi"),
    )
    assert cli.main(["expected-series"]) == 0
    body = 'ofl_series_expected{series="selic"} 1\nofl_series_expected{series="cdi"} 1\n'
    assert gateway.requests == [("PUT", "/metrics/job/ofl_registry", body)]


def test_an_empty_list_is_an_error_and_leaves_the_old_one(gateway, registered):
    registered(_series("stopped", status="paused"))
    with pytest.raises(ValueError, match="no active series"):
        cli.main(["expected-series"])
    assert gateway.requests == []


def test_a_refused_push_fails_the_command(gateway, registered):
    registered(_series("selic"))
    gateway.status = REFUSED
    with pytest.raises(HTTPError):
        cli.main(["expected-series"])


def test_without_a_gateway_the_command_only_logs(monkeypatch, registered, capsys):
    monkeypatch.delenv("OFL_PUSHGATEWAY_URL", raising=False)
    registered(_series("selic"))
    assert cli.main(["expected-series"]) == 0
    captured = capsys.readouterr()
    assert "expected_series_not_pushed" in captured.out + captured.err


@pytest.mark.parametrize("skipped", [False, True])
def test_a_run_that_ends_pushes_its_time_with_data_or_without(gateway, monkeypatch, skipped):
    result = {"series": "selic", "skipped": skipped}
    monkeypatch.setitem(ingestion._HANDLERS, "bacen_sgs", lambda _series: result)
    before = time.time()
    assert ingestion.run_ingestion(_series("selic")) == result
    _assert_finished_since(before, gateway.requests, source="bacen_sgs")


def test_a_series_without_a_handler_pushes_its_time_too(gateway):
    before = time.time()
    assert ingestion.run_ingestion(_series("selic", handler="nobody"))["skipped"]
    _assert_finished_since(before, gateway.requests, source="nobody")


def _assert_finished_since(before: float, requests: list[tuple], *, source: str) -> None:
    ((method, path, body),) = requests
    assert (method, path) == ("POST", "/metrics/job/ofl_ingest/series/selic")
    metric, value = body.removesuffix("\n").split(" ")
    labels = f'{{cadence="daily",domain="rates",source="{source}"}}'
    assert metric == f"ofl_ingest_finished_timestamp_seconds{labels}"
    assert before <= float(value) <= time.time()


def test_a_run_that_raises_pushes_no_finished_time(gateway, monkeypatch):
    def fail(_series):
        raise RuntimeError("source is down")

    monkeypatch.setitem(ingestion._HANDLERS, "bacen_sgs", fail)
    with pytest.raises(RuntimeError, match="source is down"):
        ingestion.run_ingestion(_series("selic"))
    assert gateway.requests == []


def test_a_gateway_that_refuses_does_not_fail_a_collection(gateway, monkeypatch):
    monkeypatch.setitem(ingestion._HANDLERS, "bacen_sgs", lambda _series: {"series": "selic"})
    gateway.status = REFUSED
    assert ingestion.run_ingestion(_series("selic")) == {"series": "selic"}
    assert len(gateway.requests) == 1
