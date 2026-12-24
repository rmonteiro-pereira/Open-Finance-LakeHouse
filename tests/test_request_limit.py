"""The request limit per run and host. Every answer comes from a fake transport; nothing reaches the network."""

import io
import json
import time
import zipfile
from collections import Counter
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
import requests

from ofl import cli, ingestion
from ofl.documents import letters, news, sources, store
from ofl.documents.http import PoliteClient
from ofl.documents.sources import Collector, Manager
from ofl.ingestion import b3_arquivos, bacen
from ofl.platform import http, metrics
from ofl.platform.http import RequestLimitExceeded, SourceRefusedError, collection_run
from ofl.quality.contracts import ContractBreach
from ofl.registry import HostRequestLimit, RequestLimits, load_registry

FIXTURES = Path(__file__).parent / "fixtures"
FOCUS_ROW = json.loads((FIXTURES / "copom/focus_selic_sample.json").read_text(encoding="utf-8"))[0]
FOCUS_PAGES = 4
TRIES_BEFORE_SUCCESS = 3
# yfinance opens its own connections, so its two handlers are outside the shared client.
OUTSIDE_THE_CLIENT = {"yahoo", "b3"}
HTTP_ERROR = 500
HTTP_NOT_FOUND = 404
REGISTRY = load_registry("sources/registry.yml")
COUNTED_SERIES = [s for s in REGISTRY.active() if s.handler not in OUTSIDE_THE_CLIENT]


def _answer(request, status=200, body=b"", headers=None):
    response = requests.Response()
    response.status_code = status
    response.raw = io.BytesIO(body)
    response.headers.update(headers or {})
    response.url = request.url
    response.request = request
    return response


class _Transport:
    """Stands in for the network: records each request that leaves and answers with ``reply``."""

    def __init__(self):
        self.sent = []
        self.reply = _answer

    def send(self, request, **_options):
        self.sent.append(request.url)
        return self.reply(request)

    def per_host(self):
        return Counter(urlsplit(url).hostname for url in self.sent)


@pytest.fixture(autouse=True)
def default_logging(monkeypatch):
    """Keep the commands from setting up logging, which would stay on and hide the log from later tests."""
    monkeypatch.setattr(cli, "configure_logging", lambda: None)


@pytest.fixture
def transport(monkeypatch):
    fake = _Transport()
    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", fake.send)
    monkeypatch.setattr(time, "sleep", lambda _seconds: None)
    return fake


@pytest.fixture
def no_landing(monkeypatch):
    """Drop the collected frames: these tests are about requests, not storage."""
    for handler in ingestion._HANDLERS.values():
        monkeypatch.setitem(
            handler.__globals__,
            "land_bronze",
            lambda series, _frame, **_options: {"series": series.key},
        )
    # Without landed frames there is no stored history to compare with the trading days.
    monkeypatch.setattr(b3_arquivos, "report_missing_days", lambda _series, _today: None)


def _zipped(content):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("data.txt", content)
    return buffer.getvalue()


def _package(request):
    dataset = parse_qs(urlsplit(request.url).query)["id"][0]
    names = [s.extra["resource_name"] for s in COUNTED_SERIES if s.handler == "tesouro_flows"] + [
        "prices"
    ]
    resources = [
        {
            "format": "CSV",
            "name": name,
            "url": f"https://www.tesourotransparente.gov.br/{dataset}/{name}",
        }
        for name in names
    ]
    return json.dumps({"result": {"resources": resources}}).encode()


def _tesouro_file(request):
    dataset = urlsplit(request.url).path.split("/")[1]
    flow = next(
        (
            s.extra["flow"]
            for s in COUNTED_SERIES
            if s.handler == "tesouro_flows" and s.extra["dataset_id"] == dataset
        ),
        None,
    )
    if flow is None:
        return b"Tipo Titulo;Data Vencimento;Data Base\nTesouro Selic;01/03/2029;02/01/2026\n"
    sample = "recompras_sample.csv" if flow == "buyback" else "vendas_sample.csv"
    return (FIXTURES / "fixed_income" / sample).read_bytes()


def _focus_page(request):
    skipped = int(parse_qs(urlsplit(request.url).query)["$skip"][0])
    is_last = skipped // 10_000 == FOCUS_PAGES - 1
    return json.dumps({"value": [FOCUS_ROW] * (1 if is_last else 10_000)}).encode()


class _SourceSites:
    """The sources on a bad but survivable day: SGS and the B3 portal answer only on the last try.

    With ``tries_needed=1`` it is a normal day, and every request is answered at once.
    """

    def __init__(self, tries_needed=TRIES_BEFORE_SUCCESS):
        self.tries = Counter()
        self.tries_needed = tries_needed

    def __call__(self, request):
        host = urlsplit(request.url).hostname
        if host == "api.bcb.gov.br":
            return self._on_the_last_try(
                request, request.url, b'[{"data": "02/01/2026", "valor": "1.0"}]'
            )
        if host == "arquivos.b3.com.br":
            return self._b3_portal(request)
        return _answer(request, body=self._body(host, request))

    def _on_the_last_try(self, request, key, body):
        self.tries[key] += 1
        if self.tries[key] % self.tries_needed:
            return _answer(request, HTTP_ERROR)
        return _answer(request, body=body)

    def _b3_portal(self, request):
        if "requestname" in request.url:
            return _answer(request, body=b'{"token": "one-shot"}')
        return self._on_the_last_try(request, "b3 file", b"not a file the parser reads")

    @staticmethod
    def _body(host, request):
        if host == "www.tesourotransparente.gov.br":
            return _package(request) if "package_show" in request.url else _tesouro_file(request)
        bodies = {
            "olinda.bcb.gov.br": _focus_page,
            "www4.bcb.gov.br": lambda _: _zipped(
                (FIXTURES / "fixed_income/demab_negt_sample.csv").read_bytes()
            ),
            "bvmf.bmfbovespa.com.br": lambda _: _zipped(b""),
            "servicodados.ibge.gov.br": lambda _: b"[]",
            "www.ipeadata.gov.br": lambda _: b'{"value": []}',
        }
        return bodies[host](request)


@pytest.mark.parametrize("series", COUNTED_SERIES, ids=lambda series: series.key)
def test_a_daily_run_of_each_source_stays_under_its_limit(series, transport, no_landing):
    transport.reply = _SourceSites()
    ingestion.run_ingestion(series)
    assert transport.sent


def test_the_limit_refuses_the_next_request_and_names_the_host(transport):
    with collection_run(RequestLimits(default=2)):
        http.get("https://site.example/1")
        http.post("https://site.example/2")
        with pytest.raises(
            RequestLimitExceeded, match="site.example.*2 already sent.*limit is 2"
        ) as refusal:
            http.get("https://site.example/3")
    assert (refusal.value.host, refusal.value.limit, refusal.value.count) == ("site.example", 2, 2)
    assert transport.sent == ["https://site.example/1", "https://site.example/2"]


@pytest.mark.parametrize(
    "collect",
    [
        lambda: bacen.fetch_sgs(11),
        lambda: b3_arquivos._download("DerivativesOpenPosition", b3_arquivos.date(2026, 12, 22)),
    ],
    ids=["sgs", "b3_portal"],
)
def test_retries_count_and_do_not_swallow_the_refusal(transport, collect):
    def fail(request):
        body = b'{"token": "one-shot"}' if "requestname" in request.url else b""
        return _answer(request, 200 if body else HTTP_ERROR, body)

    transport.reply = fail
    with collection_run(RequestLimits(default=2)), pytest.raises(RequestLimitExceeded):
        collect()
    assert len(transport.sent) == 2  # noqa: PLR2004 - the limit above


def test_hosts_are_counted_apart_and_a_redirect_counts_on_the_host_it_reaches(transport):
    def redirect_from_a(request):
        if "//a.example" in request.url:
            return _answer(request, 302, headers={"location": "https://b.example/file"})
        return _answer(request)

    transport.reply = redirect_from_a
    with collection_run(RequestLimits(default=1)):
        http.get("https://a.example/file")
        with pytest.raises(RequestLimitExceeded, match="b.example"):
            http.get("https://b.example/other")
    assert transport.per_host() == {"a.example": 1, "b.example": 1}


def test_a_new_run_starts_at_zero_even_after_a_refused_one(transport):
    for _run in range(2):
        with pytest.raises(RequestLimitExceeded), collection_run(RequestLimits(default=1)):
            http.get("https://site.example/1")
            http.get("https://site.example/2")
    assert transport.per_host() == {"site.example": 2}


def test_a_request_outside_a_run_is_refused(transport):
    with pytest.raises(RuntimeError, match="collection_run"):
        http.get("https://site.example/1")
    assert not transport.sent


@pytest.mark.parametrize(
    ("key", "long_daily_window", "backfill"),
    [
        ("b3_oi", {"lookback_days": 30}, {"start": "2026-10-01", "end": "2026-11-11"}),
        ("bacen_demab_trades", {"months_back": 30}, {"from_month": "2024-01"}),
        ("b3_cotahist", {"years_back": 15}, {"years_back": None, "years": list(range(2010, 2026))}),
    ],
)
def test_a_long_window_needs_the_backfill_option(
    transport, no_landing, key, long_daily_window, backfill
):
    transport.reply = _SourceSites()
    series = REGISTRY.series[key]
    with pytest.raises(RequestLimitExceeded):
        ingestion.run_ingestion(
            series.model_copy(update={"extra": series.extra | long_daily_window})
        )
    refused_at = len(transport.sent)

    transport.sent.clear()
    ingestion.run_ingestion(series.model_copy(update={"extra": series.extra | backfill}))
    assert len(transport.sent) > refused_at


def test_a_backfill_still_has_a_limit(transport):
    limits = RequestLimits(hosts={"site.example": HostRequestLimit(per_run=1, per_backfill_run=3)})
    with collection_run(limits):
        http.allow_backfill()
        for page in range(3):
            http.get(f"https://site.example/{page}")
        with pytest.raises(RequestLimitExceeded):
            http.get("https://site.example/3")


def test_the_runs_of_a_command_share_one_total(transport):
    with http.ingest_command(RequestLimits(default=3), targets=[]):
        with collection_run(RequestLimits(default=3)):
            http.get("https://site.example/1")
            http.get("https://site.example/2")
        with collection_run(RequestLimits(default=3)):
            http.get("https://site.example/3")
            with pytest.raises(RequestLimitExceeded, match="3 already sent in this command"):
                http.get("https://site.example/4")


def test_a_backfill_run_adds_only_its_own_limit_to_the_total(transport):
    limits = RequestLimits(hosts={"site.example": HostRequestLimit(per_run=1, per_backfill_run=3)})
    with http.ingest_command(limits, targets=[]):
        with collection_run(limits):
            http.allow_backfill()
            for page in range(3):
                http.get(f"https://site.example/{page}")
        with collection_run(limits):
            http.get("https://site.example/other")
        with collection_run(limits), pytest.raises(RequestLimitExceeded, match="this command"):
            http.get("https://site.example/one-more")


@pytest.mark.parametrize(
    ("outer", "inner"),
    [
        (collection_run, collection_run),
        (collection_run, lambda limits: http.ingest_command(limits, targets=[])),
        (
            lambda limits: http.ingest_command(limits, targets=[]),
            lambda limits: http.ingest_command(limits, targets=[]),
        ),
    ],
    ids=["run in run", "command in run", "command in command"],
)
def test_no_other_nesting_can_restart_a_count(outer, inner):
    limits = RequestLimits()
    with outer(limits), pytest.raises(RuntimeError, match="restart its count"), inner(limits):
        pass


@pytest.fixture
def ingest_all_counted(monkeypatch, no_landing):
    """Run ``ofl ingest`` over every active series, without the two handlers that use yfinance."""
    for handler in OUTSIDE_THE_CLIENT:
        monkeypatch.setitem(ingestion._HANDLERS, handler, lambda series: {"series": series.key})
    return lambda: cli.main(["ingest"])


def test_a_normal_command_sends_the_requests_its_total_is_derived_from(
    transport, ingest_all_counted
):
    transport.reply = _SourceSites(tries_needed=1)
    assert ingest_all_counted() == 0

    sent = transport.per_host()
    for host, limit in REGISTRY.request_limits.hosts.items():
        series_on_host = [s for s in COUNTED_SERIES if s.handler in limit.handlers]
        assert sent[host] == len(series_on_host) * limit.normal_requests


@pytest.mark.parametrize(
    ("host", "total"),
    [("api.bcb.gov.br", 180), ("olinda.bcb.gov.br", 24), ("arquivos.b3.com.br", 26)],
)
def test_the_totals_are_the_ones_the_registry_comment_states(host, total):
    assert REGISTRY.request_limits.command_limit_for(host, REGISTRY.active()) == total


def test_one_series_on_its_last_tries_does_not_get_the_others_refused(transport, no_landing):
    portal_series = REGISTRY.by_handler("b3_arquivos")
    with http.ingest_command(REGISTRY.request_limits, portal_series):
        for series, tries_needed in zip(portal_series, [3, 1, 1], strict=True):
            transport.reply = _SourceSites(tries_needed)
            ingestion.run_ingestion(series)
    # Three days at two requests a try: three tries for the first series, one for each of the others.
    assert transport.per_host() == {"arquivos.b3.com.br": 18 + 6 + 6}


def test_the_total_stops_a_site_that_fails_on_every_series_and_the_others_still_run(
    transport, ingest_all_counted
):
    transport.reply = _SourceSites()
    with pytest.raises(RequestLimitExceeded, match="this command"):
        ingest_all_counted()

    sent = transport.per_host()
    sgs_series = len(REGISTRY.by_handler("bacen_sgs"))
    # Four windows for each series, and half as many again.
    assert sent["api.bcb.gov.br"] == sgs_series * 4 * 1.5
    assert {"servicodados.ibge.gov.br", "www.ipeadata.gov.br", "olinda.bcb.gov.br"} <= set(sent)


@pytest.mark.parametrize(
    ("chosen", "error", "recorded_by_the_command"),
    [
        (
            ["--domain", "rates"],
            RequestLimitExceeded("api.bcb.gov.br", 15, 15),
            [("selic", "RequestLimitExceeded")],
        ),
        (["--domain", "rates"], RuntimeError("no answer"), [("selic", "RuntimeError")]),
        # A contract breach was recorded as a data quality failure before it was raised.
        (["--domain", "rates"], ContractBreach("above the maximum"), []),
        # The Airflow callback of a one-series task records the failure; recording it here too would alert twice.
        (["--series", "selic"], RequestLimitExceeded("api.bcb.gov.br", 15, 15), []),
        (["--series", "selic"], RuntimeError("no answer"), []),
    ],
    ids=["refused", "error", "contract breach", "refused alone", "error alone"],
)
def test_a_failed_series_fails_the_command_after_the_others_and_is_recorded_once(
    monkeypatch, chosen, error, recorded_by_the_command
):
    collected = []
    recorded = []

    def run(series):
        if series.key == "selic":
            raise error
        collected.append(series.key)
        return {"series": series.key}

    monkeypatch.setattr(ingestion, "run_ingestion", run)
    monkeypatch.setattr(
        metrics,
        "record_ingest_failure",
        lambda series, reason: recorded.append((series.key, reason)),
    )
    with pytest.raises(type(error)) as raised:
        cli.main(["ingest", *chosen])
    assert raised.value is error
    assert ("cdi" in collected) == ("--domain" in chosen)
    assert recorded == recorded_by_the_command


def test_a_source_that_refuses_one_series_is_not_asked_for_the_others(monkeypatch):
    asked = []
    recorded = []

    def run(series):
        asked.append(series)
        if series.handler == "b3_arquivos":
            raise SourceRefusedError("HTTP 403")
        return {"series": series.key}

    monkeypatch.setattr(ingestion, "run_ingestion", run)
    monkeypatch.setattr(
        metrics, "record_ingest_failure", lambda series, reason: recorded.append(series.key)
    )
    with pytest.raises(SourceRefusedError, match="HTTP 403"):
        cli.main(["ingest"])
    b3_series = [series.key for series in REGISTRY.active() if series.handler == "b3_arquivos"]
    assert [s.key for s in asked if s.handler == "b3_arquivos"] == b3_series[:1]
    assert {s.handler for s in asked} == {s.handler for s in REGISTRY.active()}
    # The series that were not asked for are as absent as the refused one.
    assert recorded == b3_series


def test_the_command_raises_the_first_of_several_errors(monkeypatch):
    errors = {"selic": RuntimeError("first"), "cdi": ValueError("second")}

    def run(series):
        if series.key in errors:
            raise errors[series.key]
        return {"series": series.key}

    monkeypatch.setattr(ingestion, "run_ingestion", run)
    monkeypatch.setattr(metrics, "record_ingest_failure", lambda _series, reason: None)
    with pytest.raises(RuntimeError, match="first"):
        cli.main(["ingest", "--domain", "rates"])


def _news_command(monkeypatch, limits):
    monkeypatch.setattr(store, "default_backend", lambda: None)
    monkeypatch.setattr(
        cli, "load_registry", lambda: REGISTRY.model_copy(update={"request_limits": limits})
    )
    return cli.main(["news", "collect", "--interval", "0"])


def test_a_news_run_asks_every_feed_and_a_refused_host_does_not_stop_the_others(
    monkeypatch, transport
):
    transport.reply = lambda request: _answer(request, HTTP_NOT_FOUND)
    feeds = {source.url for source in news.load_sources() if source.enabled}
    _news_command(monkeypatch, REGISTRY.request_limits)
    assert feeds <= set(transport.sent)

    transport.sent.clear()
    monkeypatch.setattr(news, "collect_source", _collect_unless_refused)
    assert _news_command(monkeypatch, RequestLimits(default=2)) == 1
    assert set(transport.per_host()) == {urlsplit(url).hostname for url in feeds}
    assert max(transport.per_host().values()) == 2  # noqa: PLR2004 - the limit above


def _collect_unless_refused(source, *, client, **_options):
    client.get(source.url)
    return {"new": 1}


LETTERS_PAGE = "https://site.example/cartas/"
LETTERS_MANAGER = Manager(
    id="m", name="M", collectors=[Collector(kind="page_links", urls=[LETTERS_PAGE])]
)


def _letters_site(letter_urls):
    """A manager's site without robots.txt, listing ``letter_urls``; http links redirect to https."""
    links = "".join(f'<a href="{url}">Carta {number}</a>' for number, url in enumerate(letter_urls))

    def reply(request):
        if request.url.endswith("robots.txt"):
            return _answer(request, HTTP_NOT_FOUND)
        if request.url == LETTERS_PAGE:
            return _answer(request, body=links.encode())
        if request.url.startswith("http://"):
            secure = request.url.replace("http://", "https://")
            return _answer(request, 302, headers={"location": secure})
        return _answer(request, body=b"%PDF " + request.url.encode())

    return reply


def test_a_refused_letters_run_records_every_letter_it_fetched(tmp_path, transport):
    letter_urls = [f"{LETTERS_PAGE}{number}.pdf" for number in range(5)]
    transport.reply = _letters_site(letter_urls)
    backend = store.LocalBackend(tmp_path)

    def collect(limits):
        client = PoliteClient(min_interval=0, limits=limits)
        return letters.collect_manager(LETTERS_MANAGER, backend=backend, client=client)

    # robots.txt and the listing page take two of the four requests, so two letters are fetched.
    with pytest.raises(RequestLimitExceeded):
        collect(RequestLimits(default=4))
    assert set(store.load_manifest(backend, "m")) == set(letter_urls[:2])

    assert collect(RequestLimits(default=10)) == {"already_seen": 2, "stored": 3}


class _ManifestWriteFails(store.LocalBackend):
    def write(self, key, data, content_type):
        if key == store.manifest_key("m"):
            raise OSError("the archive is read-only")
        super().write(key, data, content_type)


@pytest.mark.parametrize(
    ("limit", "error"),
    [(4, RequestLimitExceeded), (10, OSError)],
    ids=["refused and not saved", "only not saved"],
)
def test_a_failed_manifest_save_never_hides_the_refusal(tmp_path, transport, limit, error):
    transport.reply = _letters_site([f"{LETTERS_PAGE}{number}.pdf" for number in range(5)])
    client = PoliteClient(min_interval=0, limits=RequestLimits(default=limit))
    with pytest.raises(error):
        letters.collect_manager(
            LETTERS_MANAGER, backend=_ManifestWriteFails(tmp_path), client=client
        )


def test_a_letters_backlog_ends_as_deferred_and_not_as_a_refusal(monkeypatch, tmp_path, transport):
    letter_urls = [f"http://site.example/cartas/{number}.pdf" for number in range(30)]
    transport.reply = _letters_site(letter_urls)
    backend = store.LocalBackend(tmp_path)
    monkeypatch.setattr(store, "default_backend", lambda: backend)
    monkeypatch.setattr(sources, "load_managers", lambda: [LETTERS_MANAGER])

    assert cli.main(["letters", "collect", "--interval", "0"]) == 0
    # The default is 20 downloads, whatever the number of letters waiting.
    assert set(store.load_manifest(backend, "m")) == set(letter_urls[:20])


def test_a_letters_run_gets_the_downloads_it_asked_for_and_fails_when_refused(
    monkeypatch, transport
):
    managers = ["dynamo", "squadra"]
    asked = Counter()

    def collect(manager, *, client, **_options):
        while asked[manager.id] < 100:  # noqa: PLR2004 - far over any limit here
            client.get(f"{manager.collectors[0].base}/{asked[manager.id]}.pdf")
            asked[manager.id] += 1

    monkeypatch.setattr(store, "default_backend", lambda: None)
    monkeypatch.setattr(letters, "collect_manager", collect)
    chosen = [argument for manager in managers for argument in ("--manager", manager)]
    assert cli.main(["letters", "collect", "--interval", "0", "--limit", "5", *chosen]) == 1
    allowed = REGISTRY.request_limits.letters_listing + 2 * 5
    assert list(transport.per_host().values()) == [allowed, allowed]
