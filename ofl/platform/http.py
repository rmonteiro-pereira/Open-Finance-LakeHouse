"""HTTP requests to third-party sites, counted per host and refused over the host's limit.

A collection run is one source collected once. ``run_ingestion`` opens it, and the collectors
call :func:`get` and :func:`post` inside it. The documents lane keeps one ``PoliteClient`` per
command instead, which counts through the same session class.

The count is taken where a request leaves the session, so retries, pages and redirects all count.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from urllib.parse import urlsplit

import requests

from ofl.registry import RequestLimits


class RequestLimitExceeded(RuntimeError):
    """A run asked a host for more requests than its limit allows.

    It is not a ``requests`` exception on purpose: collectors retry or skip those, and this one
    must stop the source.
    """

    def __init__(self, host: str, limit: int, count: int):
        self.host = host
        self.limit = limit
        self.count = count
        super().__init__(f"{host}: request refused, {count} already sent in this run and the limit is {limit}")


class RequestCounter:
    """Counts the requests of one run, per host."""

    def __init__(self, limits: RequestLimits):
        self.backfill = False
        self._limits = limits
        self._sent: Counter[str] = Counter()

    def admit(self, host: str) -> None:
        """Count one more request to ``host``, or refuse it."""
        limit = self._limits.limit_for(host, backfill=self.backfill)
        if self._sent[host] >= limit:
            raise RequestLimitExceeded(host, limit, self._sent[host])
        self._sent[host] += 1


class CountedSession(requests.Session):
    """A ``requests`` session that asks the counter before each request, redirects included."""

    def __init__(self, counter: RequestCounter):
        super().__init__()
        self._counter = counter

    def send(self, request: requests.PreparedRequest, **kwargs) -> requests.Response:
        self._counter.admit(urlsplit(request.url).hostname or "")
        return super().send(request, **kwargs)


_current_run: ContextVar[RequestCounter | None] = ContextVar("collection_run", default=None)


@contextmanager
def collection_run(limits: RequestLimits) -> Iterator[RequestCounter]:
    """Open a run whose counts start at zero and are dropped when it ends."""
    counter = RequestCounter(limits)
    token = _current_run.set(counter)
    try:
        yield counter
    finally:
        _current_run.reset(token)


def _counter_of_this_run() -> RequestCounter:
    counter = _current_run.get()
    if counter is None:
        raise RuntimeError("a collector request needs an open collection_run, so that it is counted")
    return counter


def allow_backfill() -> None:
    """Use the back-fill limits for the rest of this run. Call it only when the operator asked for a back-fill."""
    _counter_of_this_run().backfill = True


def get(url: str, **kwargs) -> requests.Response:
    """``requests.get``, counted in the current run."""
    with CountedSession(_counter_of_this_run()) as session:
        return session.get(url, **kwargs)


def post(url: str, **kwargs) -> requests.Response:
    """``requests.post``, counted in the current run."""
    with CountedSession(_counter_of_this_run()) as session:
        return session.post(url, **kwargs)
