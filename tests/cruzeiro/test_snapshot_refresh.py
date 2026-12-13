"""Refresh lifecycle and maintenance use the existing serving database contract."""

from datetime import UTC, datetime, timedelta
from threading import Event
from uuid import uuid4

import psycopg
import pytest

from ofl.cruzeiro import keys, rates, snapshot_refresh
from ofl.cruzeiro.config import DatabaseSettings
from ofl.cruzeiro.snapshot_contract import SnapshotError
from ofl.cruzeiro.snapshot_refresh import SnapshotRefresh


class RefreshProbe:
    """Observe worker refresh attempts and shutdown without external networking."""

    def __init__(self):
        self.refreshed = Event()
        self.retried = Event()
        self.cancelled = Event()
        self.calls = 0

    def refresh(self):
        """Signal each retry and exercise the recoverable error branch."""
        self.calls += 1
        self.refreshed.set()
        if self.calls > 1:
            self.retried.set()
        raise SnapshotError("invalid candidate")

    def acquire(self):
        """Hold data from an earlier refresh."""
        return "loaded"

    def cancel_refresh(self):
        """Record application shutdown."""
        self.cancelled.set()


def test_daemon_refreshes_prunes_retries_and_stops(monkeypatch):
    probe = RefreshProbe()
    worker = SnapshotRefresh(probe, DatabaseSettings())
    pruned = Event()

    def prune():
        pruned.set()
        raise psycopg.OperationalError("unavailable")

    monkeypatch.setattr(snapshot_refresh, "REFRESH_SECONDS", 0.01)
    monkeypatch.setattr(snapshot_refresh, "PRUNE_SECONDS", 0.01)
    monkeypatch.setattr(worker, "_prune", prune)
    worker.start()
    try:
        assert probe.refreshed.wait(2)
        assert probe.retried.wait(2)
        assert pruned.wait(2)
        assert worker._thread.daemon
        with pytest.raises(RuntimeError):
            worker.start()
    finally:
        worker.stop()
    assert probe.cancelled.is_set()
    assert not worker._thread.is_alive()


def test_failed_first_load_is_retried_before_the_next_regular_refresh(monkeypatch):
    class EmptyProbe(RefreshProbe):
        def acquire(self):
            raise LookupError("no snapshot")

    probe = EmptyProbe()
    worker = SnapshotRefresh(probe, DatabaseSettings())
    monkeypatch.setattr(snapshot_refresh, "FIRST_LOAD_RETRY_SECONDS", 0.01)
    worker.start()
    try:
        assert probe.retried.wait(2)
    finally:
        worker.stop()


def test_failed_refresh_with_data_loaded_waits_for_the_next_regular_refresh(monkeypatch):
    probe = RefreshProbe()
    worker = SnapshotRefresh(probe, DatabaseSettings())
    monkeypatch.setattr(snapshot_refresh, "FIRST_LOAD_RETRY_SECONDS", 0.01)
    worker.start()
    try:
        assert probe.refreshed.wait(2)
        assert not probe.retried.wait(0.2)
    finally:
        worker.stop()


def test_prune_uses_serving_transaction_and_preserves_live_windows(store, owner):
    issued = None
    with store.connect() as connection:
        issued = keys.create(
            connection,
            owner,
            keys.KeyRequest(name="reader", scopes=("series:read",)),
            store.settings,
            request_id=uuid4(),
        )
    now = datetime.now(UTC)
    with store.connect() as connection:
        rates.count_and_check(connection, issued.key.id, "minute", now=now - timedelta(hours=2))
        rates.count_and_check(connection, issued.key.id, "day", now=now)
    worker = SnapshotRefresh(RefreshProbe(), DatabaseSettings(database_url=store.serving_url))
    worker._prune()
    with store.connect() as connection:
        remaining = connection.execute("SELECT kind FROM rate_windows").fetchall()
    assert remaining == [("day",)]


def test_shutdown_cancels_an_active_http_refresh(server):
    from time import monotonic  # noqa: PLC0415

    reader, _, overrides = server
    old = reader.refresh()
    entered = Event()
    finished = Event()

    def trickle(handler):
        handler.send_response(200)
        handler.end_headers()
        entered.set()
        try:
            while not finished.wait(0.01):
                handler.wfile.write(b" ")
                handler.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass

    overrides["/latest.json"] = trickle
    worker = SnapshotRefresh(reader, DatabaseSettings())
    worker.start()
    try:
        assert entered.wait(2)
        started = monotonic()
        worker.stop()
        maximum_shutdown_seconds = 1.5
        assert monotonic() - started < maximum_shutdown_seconds
        assert not worker._thread.is_alive()
        assert reader.acquire() is old
    finally:
        finished.set()
        worker.stop()


def test_unforeseen_refresh_error_is_reported_as_a_failed_refresh(server, monkeypatch):
    reader, _, _ = server
    old = reader.refresh()

    def fail():
        raise RuntimeError("unforeseen")

    monkeypatch.setattr(reader, "_build", fail)
    with pytest.raises(SnapshotError):
        reader.refresh()
    assert reader.last_error
    assert reader.acquire() is old


def test_refusal_cleanup_uses_own_transaction_and_worker_survives_failure(
    store, administrator, applicant, monkeypatch
):
    from ofl.cruzeiro.accounts import person  # noqa: PLC0415
    from tests.cruzeiro.test_owner_operations import refuse_old  # noqa: PLC0415

    account, identity = applicant
    refuse_old(store, administrator, account, identity)
    probe = RefreshProbe()
    worker = SnapshotRefresh(probe, DatabaseSettings(database_url=store.serving_url))
    worker._cleanup_refused()
    with store.connect() as connection:
        assert person(connection, account.id).status == "deleted"
    cleaned = Event()
    pruned = Event()

    def cleanup():
        cleaned.set()
        raise psycopg.OperationalError("unavailable")

    monkeypatch.setattr(snapshot_refresh, "REFRESH_SECONDS", 0.01)
    monkeypatch.setattr(snapshot_refresh, "PRUNE_SECONDS", 0.01)
    monkeypatch.setattr(worker, "_cleanup_refused", cleanup)
    monkeypatch.setattr(worker, "_prune", pruned.set)
    worker.start()
    try:
        assert cleaned.wait(2)
        assert pruned.wait(2)
        assert probe.retried.wait(2)
        assert worker._thread.is_alive()
    finally:
        worker.stop()


def test_non_database_cleanup_exceptions_never_end_worker(monkeypatch, capsys):
    probe = RefreshProbe()
    worker = SnapshotRefresh(probe, DatabaseSettings())
    cleaned = Event()
    pruned = Event()

    def prune():
        pruned.set()
        raise RuntimeError("private-token@example.test")

    def cleanup():
        cleaned.set()
        raise ValueError("private-reason@example.test")

    monkeypatch.setattr(snapshot_refresh, "REFRESH_SECONDS", 0.01)
    monkeypatch.setattr(snapshot_refresh, "PRUNE_SECONDS", 0.01)
    monkeypatch.setattr(worker, "_prune", prune)
    monkeypatch.setattr(worker, "_cleanup_refused", cleanup)
    worker.start()
    try:
        assert pruned.wait(2)
        assert cleaned.wait(2)
        assert probe.retried.wait(2)
        assert worker._thread.is_alive()
    finally:
        worker.stop()
    printed = "".join(capsys.readouterr())
    assert "RuntimeError" in printed and "ValueError" in printed
    assert "private-token" not in printed and "private-reason" not in printed
