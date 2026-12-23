"""The request limit per run and host. Every answer comes from a fake transport; nothing reaches the network."""

import io
import time
from collections import Counter
from urllib.parse import urlsplit

import pytest
import requests

from ofl.platform import http
from ofl.platform.http import RequestLimitExceeded, collection_run
from ofl.registry import HostRequestLimit, RequestLimits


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


@pytest.fixture
def transport(monkeypatch):
    fake = _Transport()
    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", fake.send)
    monkeypatch.setattr(time, "sleep", lambda _seconds: None)
    return fake


def test_the_limit_refuses_the_next_request_and_names_the_host(transport):
    with collection_run(RequestLimits(default=2)):
        http.get("https://site.example/1")
        http.post("https://site.example/2")
        with pytest.raises(RequestLimitExceeded, match="site.example.*2 already sent.*limit is 2") as refusal:
            http.get("https://site.example/3")
    assert (refusal.value.host, refusal.value.limit, refusal.value.count) == ("site.example", 2, 2)
    assert transport.sent == ["https://site.example/1", "https://site.example/2"]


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


def test_a_backfill_still_has_a_limit(transport):
    limits = RequestLimits(hosts={"site.example": HostRequestLimit(daily=1, backfill=3)})
    with collection_run(limits):
        http.allow_backfill()
        for page in range(3):
            http.get(f"https://site.example/{page}")
        with pytest.raises(RequestLimitExceeded):
            http.get("https://site.example/3")
