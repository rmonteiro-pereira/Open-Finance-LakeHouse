"""HTTP requests to third-party sites, counted per host and refused over the host's limit.

A collection run is one source collected once. ``run_ingestion`` opens it, and the collectors
call :func:`get` and :func:`post` inside it. ``ofl ingest`` wraps its runs in one
:func:`ingest_command`, which keeps a second count over all of them. The documents lane keeps one
``PoliteClient`` per command instead, which counts through the same session class.

The count is taken where a request leaves the session, so retries, pages and redirects all count.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from urllib.parse import urlsplit

import requests

from ofl.registry import RequestLimits, Series


class RequestLimitExceeded(RuntimeError):
    """A run, or the whole command around it, asked a host for more requests than its limit allows.

    It is not a ``requests`` exception on purpose: collectors retry or skip those, and this one
    must stop the source.
    """

    def __init__(self, host: str, limit: int, count: int, scope: str = "run"):
        self.host = host
        self.limit = limit
        self.count = count
        self.scope = scope
        super().__init__(f"{host}: request refused, {count} already sent in this {scope} and the limit is {limit}")


#: The HTTP answers by which a source refuses us, rather than failing or having nothing.
REFUSAL_STATUSES = frozenset({401, 403, 429})


class SourceRefusedError(RuntimeError):
    """A source refused to serve us. Nothing may ask it again by itself, neither another series nor a retry."""


class CommandCounter:
    """Counts the requests of all the runs of one ``ofl ingest`` command, per host."""

    def __init__(self, limits: RequestLimits, targets: list[Series]):
        self._limits = limits
        self._targets = targets
        self._backfill_allowance: Counter[str] = Counter()
        self._sent: Counter[str] = Counter()

    def admit(self, host: str) -> None:
        """Count one more request to ``host``, or refuse it."""
        limit = self._limits.command_limit_for(host, self._targets) + self._backfill_allowance[host]
        if self._sent[host] >= limit:
            raise RequestLimitExceeded(host, limit, self._sent[host], scope="command")
        self._sent[host] += 1

    def allow_backfill_run(self, host: str) -> None:
        """Make room for one run that asked for a back-fill and has reached ``host``."""
        self._backfill_allowance[host] += self._limits.limit_for(host, backfill=True)


class RequestCounter:
    """Counts the requests of one run, per host, and passes each one on to the command's count."""

    def __init__(self, limits: RequestLimits, command: CommandCounter | None = None):
        self.backfill = False
        self._limits = limits
        self._command = command
        self._sent: Counter[str] = Counter()

    def admit(self, host: str) -> None:
        """Count one more request to ``host``, or refuse it."""
        limit = self._limits.limit_for(host, backfill=self.backfill)
        if self._sent[host] >= limit:
            raise RequestLimitExceeded(host, limit, self._sent[host])
        if self._command is not None:
            if self.backfill and self._sent[host] == 0:
                self._command.allow_backfill_run(host)
            self._command.admit(host)
        self._sent[host] += 1


class CountedSession(requests.Session):
    """A ``requests`` session that asks the counter before each request, redirects included."""

    def __init__(self, counter: RequestCounter):
        super().__init__()
        self._counter = counter

    def send(self, request: requests.PreparedRequest, **kwargs) -> requests.Response:
        self._counter.admit(urlsplit(request.url).hostname or "")
        return super().send(request, **kwargs)


_current_command: ContextVar[CommandCounter | None] = ContextVar("ingest_command", default=None)
_current_run: ContextVar[RequestCounter | None] = ContextVar("collection_run", default=None)


def _refuse_inside_a_run() -> None:
    if _current_run.get() is not None:
        raise RuntimeError("a collection run is already open; opening another inside it would restart its count")


@contextmanager
def ingest_command(limits: RequestLimits, targets: list[Series]) -> Iterator[None]:
    """Keep one count per host over every run opened inside, for a command that collects ``targets``."""
    _refuse_inside_a_run()
    if _current_command.get() is not None:
        raise RuntimeError("an ingest command is already open; opening another inside it would restart its count")
    token = _current_command.set(CommandCounter(limits, targets))
    try:
        yield
    finally:
        _current_command.reset(token)


@contextmanager
def collection_run(limits: RequestLimits) -> Iterator[None]:
    """Open a run whose own count starts at zero; inside an ingest command its requests count there too."""
    _refuse_inside_a_run()
    token = _current_run.set(RequestCounter(limits, _current_command.get()))
    try:
        yield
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
