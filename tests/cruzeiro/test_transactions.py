# ruff: noqa: PLR2004
"""Transaction ownership and observable lock waits across independent connections."""

import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from importlib.resources import files
from queue import Queue
from uuid import uuid4

import psycopg
import pytest
from psycopg.rows import dict_row

from ofl.cruzeiro.audit import AuditEvent, write_event
from ofl.cruzeiro.db import migrate
from ofl.cruzeiro.keys import KeyLimitReached, KeyRequest, create, list_keys, revoke, rotate, verify
from ofl.cruzeiro.rates import count_and_check


def wait_for_lock(connection, pid, future):
    """Observe PostgreSQL blocking rather than relying on thread timing."""
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if connection.execute("SELECT pg_blocking_pids(%s)", (pid,)).fetchone()[0]:
            return
        if future.done():
            future.result()
            pytest.fail("the second connection did not wait for the database lock")
        time.sleep(0.01)
    pytest.fail("the second connection did not reach the database lock")


def test_tenth_key_waits_for_uncommitted_creation(store, owner):
    request = KeyRequest(name="race", scopes=("catalog:read",))
    with store.connect() as connection:
        for _ in range(9):
            create(connection, owner, request, store.settings, request_id=uuid4())
    pids = Queue()

    def competing_create():
        with store.connect() as connection:
            pids.put(connection.info.backend_pid)
            return create(connection, owner, request, store.settings, request_id=uuid4())

    with ThreadPoolExecutor(max_workers=1) as executor:
        with store.connect() as connection:
            create(connection, owner, request, store.settings, request_id=uuid4())
            future = executor.submit(competing_create)
            try:
                wait_for_lock(connection, pids.get(timeout=5), future)
            finally:
                connection.commit()
        with pytest.raises(KeyLimitReached):
            future.result(timeout=5)
    with store.connect() as connection:
        assert len(list_keys(connection, owner)) == 10


def test_migration_waits_for_advisory_lock(empty_store):
    def apply():
        return migrate(empty_store.migration_url, serving_role=empty_store.serving_role)

    with ThreadPoolExecutor(max_workers=1) as executor:
        with empty_store.connect(migration=True) as connection:
            connection.execute("SELECT pg_advisory_xact_lock(736872916421)")
            future = executor.submit(apply)
            try:
                deadline = time.monotonic() + 5
                blocked = False
                while time.monotonic() < deadline:
                    blocked = connection.execute(
                        "SELECT EXISTS(SELECT FROM pg_locks WHERE locktype = 'advisory' "
                        "AND NOT granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))"
                    ).fetchone()[0]
                    if blocked or future.done():
                        break
                    time.sleep(0.01)
                assert blocked, "migration did not take the transaction advisory lock"
                assert (
                    connection.execute("SELECT to_regclass('cruzeiro_migrations')").fetchone()[0]
                    is None
                )
            finally:
                connection.commit()
        assert len(future.result(timeout=5)) == len(
            list(files("ofl.cruzeiro").joinpath("migrations").iterdir())
        )


def test_caller_rollback_undoes_key_and_audit(store, owner):
    with pytest.raises(RuntimeError, match="caller rollback"), store.connect() as connection:
        create(
            connection,
            owner,
            KeyRequest(name="rollback", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        )
        raise RuntimeError("caller rollback")
    with store.connect() as connection:
        assert list_keys(connection, owner) == []
        assert connection.execute("SELECT count(*) FROM audit_log").fetchone()[0] == 0


def test_caught_audit_failure_preserves_outer_transaction(store, owner):
    with store.connect() as connection:
        retained = create(
            connection,
            owner,
            KeyRequest(name="retained", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        )
    with store.connect(migration=True) as connection:
        connection.execute(
            "ALTER TABLE audit_log ADD CONSTRAINT reject_events CHECK (false) NOT VALID"
        )
    with store.connect() as connection:
        with pytest.raises(psycopg.errors.CheckViolation):
            create(
                connection,
                owner,
                KeyRequest(name="rollback", scopes=("catalog:read",)),
                store.settings,
                request_id=uuid4(),
            )
        assert [key.id for key in list_keys(connection, owner)] == [retained.key.id]
        connection.execute(
            "UPDATE api_keys SET requests_per_minute = 7 WHERE id = %s", (retained.key.id,)
        )
    with store.connect() as connection:
        assert list_keys(connection, owner)[0].requests_per_minute == 7


def test_rotation_failure_at_limit_keeps_original_usable(store, owner):
    request = KeyRequest(name="rotate", scopes=("catalog:read",))
    with store.connect() as connection:
        issued = [
            create(connection, owner, request, store.settings, request_id=uuid4())
            for _ in range(10)
        ]
        with pytest.raises(KeyLimitReached):
            rotate(connection, owner, issued[0].key.id, store.settings, request_id=uuid4())
        assert len(list_keys(connection, owner)) == 10
        replacement = rotate(
            connection,
            owner,
            issued[0].key.id,
            store.settings,
            request_id=uuid4(),
            overlap=timedelta(0),
        )
        assert replacement.key.previous_key_id == issued[0].key.id


def test_autocommit_cannot_split_change_from_audit(store, owner):
    with psycopg.connect(store.serving_url, autocommit=True) as connection:
        with pytest.raises(ValueError, match="caller-owned"):
            create(
                connection,
                owner,
                KeyRequest(name="auto", scopes=("catalog:read",)),
                store.settings,
                request_id=uuid4(),
            )
        with pytest.raises(ValueError, match="caller-owned"):
            write_event(
                connection,
                AuditEvent(
                    actor_id=owner, action="key.create", target_id=uuid4(), request_id=uuid4()
                ),
            )


def test_public_functions_accept_dictionary_row_connections(store, owner):

    with psycopg.connect(store.serving_url, row_factory=dict_row) as connection:
        issued = create(
            connection,
            owner,
            KeyRequest(name="dict rows", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        )
        assert verify(connection, issued.credential.get_secret_value(), store.settings)
        assert list_keys(connection, owner)[0].id == issued.key.id
        assert (
            count_and_check(connection, issued.key.id, "minute", now=datetime.now(UTC)).count == 1
        )
        assert revoke(connection, owner, issued.key.id, request_id=uuid4())


@pytest.mark.parametrize("change", ["revoke", "suspend", "demote"])
def test_committed_changes_visible_to_next_request(store, owner, change):

    with store.connect() as connection:
        issued = create(
            connection,
            owner,
            KeyRequest(name="next request", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        )
    with store.connect() as verifier:
        assert verify(verifier, issued.credential.get_secret_value(), store.settings)
    with store.connect(migration=True) as writer:
        if change == "revoke":
            assert revoke(writer, owner, issued.key.id, request_id=uuid4())
        elif change == "demote":
            writer.execute("UPDATE users SET status = 'pending' WHERE id = %s", (owner,))
        else:
            writer.execute("UPDATE users SET status = 'suspended' WHERE id = %s", (owner,))
    with store.connect() as verifier:
        assert verify(verifier, issued.credential.get_secret_value(), store.settings) is None
