# ruff: noqa: PLR2004
"""Database permissions, schema invariants and independent-connection races."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from importlib.resources import files
from threading import Barrier
from uuid import uuid4

import psycopg
import pytest
from pydantic import ValidationError

from ofl.cruzeiro.audit import AuditEvent, write_event
from ofl.cruzeiro.db import migrate
from ofl.cruzeiro.keys import KeyRequest, create
from ofl.cruzeiro.rates import count_and_check, prune_windows


def test_concurrent_migrations(empty_store):
    barrier = Barrier(2)

    def apply():
        barrier.wait(timeout=10)
        return migrate(empty_store.migration_url, serving_role=empty_store.serving_role)

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(lambda _: apply(), range(2)))
    inventory = files("ofl.cruzeiro").joinpath("migrations").iterdir()
    expected = sorted(
        (path.name for path in inventory if path.name.endswith(".sql")),
        key=lambda name: int(name.split("_")[0]),
    )
    assert sorted(results, key=len) == [[], expected]
    with empty_store.connect(migration=True) as connection:
        applied = connection.execute(
            "SELECT name FROM cruzeiro_migrations ORDER BY applied_at, name"
        ).fetchall()
        assert [row[0] for row in applied] == expected


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE audit_log SET result = 'failure'",
        "DELETE FROM audit_log",
        "TRUNCATE audit_log",
        "CREATE TABLE forbidden(id integer)",
        "CREATE TEMP TABLE forbidden(id integer)",
        "CREATE SCHEMA forbidden",
    ],
)
def test_serving_role_privileges(store, owner, statement):
    with store.connect() as connection:
        write_event(
            connection,
            AuditEvent(actor_id=owner, action="key.create", target_id=uuid4(), request_id=uuid4()),
        )
        assert connection.execute("SELECT count(*) FROM audit_log").fetchone()[0] == 1
    with pytest.raises(psycopg.errors.InsufficientPrivilege), store.connect() as connection:
        connection.execute(statement)


@pytest.mark.parametrize(
    "role,expiry", [("owner", "clock_timestamp() + interval '7 days'"), ("member", "NULL")]
)
def test_invite_role_and_required_expiry_at_database(store, owner, role, expiry):
    with pytest.raises(psycopg.IntegrityError), store.connect(migration=True) as connection:
        connection.execute(
            "INSERT INTO invites(id, token_hash, role, created_by, expires_at) "
            f"VALUES (%s, %s, %s, %s, {expiry})",
            (uuid4(), bytes(32), role, owner),
        )


def test_invite_use_is_permanent(store, owner):
    identifier = uuid4()
    with store.connect(migration=True) as connection:
        connection.execute(
            "INSERT INTO invites(id, token_hash, role, created_by, expires_at) "
            "VALUES (%s, %s, 'member', %s, clock_timestamp() + interval '6 days')",
            (identifier, bytes(32), owner),
        )
        connection.execute(
            "UPDATE invites SET used_at = clock_timestamp(), used_by = %s WHERE id = %s",
            (owner, identifier),
        )
    with pytest.raises(psycopg.errors.CheckViolation), store.connect(migration=True) as connection:
        connection.execute(
            "UPDATE invites SET used_at = NULL, used_by = NULL WHERE id = %s", (identifier,)
        )


def test_pending_request_unique(store, owner):
    with store.connect(migration=True) as connection:
        connection.execute(
            "INSERT INTO access_requests(id, user_id, reason) VALUES (%s, %s, 'Data')",
            (uuid4(), owner),
        )
    with pytest.raises(psycopg.errors.UniqueViolation), store.connect(migration=True) as connection:
        connection.execute(
            "INSERT INTO access_requests(id, user_id, reason) VALUES (%s, %s, 'Data')",
            (uuid4(), owner),
        )


def test_revocation_cannot_be_undone(store, owner):
    with store.connect() as connection:
        issued = create(
            connection,
            owner,
            KeyRequest(name="test", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        )
        connection.execute(
            "UPDATE api_keys SET revoked_at = clock_timestamp() WHERE id = %s", (issued.key.id,)
        )
    with pytest.raises(psycopg.errors.CheckViolation), store.connect() as connection:
        connection.execute("UPDATE api_keys SET revoked_at = NULL WHERE id = %s", (issued.key.id,))


def test_concurrent_rate_count_loses_no_requests(store, owner):
    with store.connect() as connection:
        issued = create(
            connection,
            owner,
            KeyRequest(name="test", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        )
    now = datetime.now(UTC)
    barrier = Barrier(2)

    def count():
        barrier.wait(timeout=10)
        decisions = []
        for _ in range(40):
            with store.connect() as connection:
                decisions.append(count_and_check(connection, issued.key.id, "minute", now=now))
        return decisions

    with ThreadPoolExecutor(max_workers=2) as executor:
        batches = list(executor.map(lambda _: count(), range(2)))
    decisions = [decision for batch in batches for decision in batch]
    assert sorted(decision.count for decision in decisions) == list(range(1, 81))
    assert sum(decision.allowed for decision in decisions) == 60
    with store.connect() as connection:
        assert prune_windows(connection, before=now - timedelta(days=1)) == 0
        assert prune_windows(connection, before=now + timedelta(days=1)) == 1


def test_user_identity_role_and_state_constraints(store, owner):
    for statement in (
        "UPDATE users SET role = 'administrator'",
        "UPDATE users SET status = 'unknown'",
        "INSERT INTO users SELECT * FROM users",
    ):
        with pytest.raises(psycopg.IntegrityError), store.connect(migration=True) as connection:
            connection.execute(statement)


def test_key_expiry_and_identifier_constraints(store, owner):
    with store.connect(migration=True) as connection:
        create(
            connection,
            owner,
            KeyRequest(name="test", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        )
    for statement in (
        "UPDATE api_keys SET expires_at = NULL",
        "INSERT INTO api_keys SELECT * FROM api_keys",
        "UPDATE api_keys SET scopes = ARRAY['admin']",
    ):
        with pytest.raises(psycopg.IntegrityError), store.connect(migration=True) as connection:
            connection.execute(statement)


def test_audit_fields_and_rejection_of_secret_target(store, owner):
    event = AuditEvent(
        actor_id=owner,
        action="key.revoke",
        target_id="Abc123abc123",
        request_id=uuid4(),
        result="denied",
    )
    with store.connect() as connection:
        write_event(connection, event)
        row = connection.execute(
            "SELECT actor_id, action, target_id, request_id, result, occurred_at FROM audit_log"
        ).fetchone()
        assert row[:5] == (owner, "key.revoke", "Abc123abc123", event.request_id, "denied")
        assert row[5].tzinfo is not None
    with pytest.raises(ValidationError):
        AuditEvent(
            actor_id=owner,
            action="key.create",
            target_id="cz_dev_Abc123abc123_private-token",
            request_id=uuid4(),
        )


@pytest.mark.parametrize("kind,limit", [("day", 10000), ("files_hour", 30)])
def test_rate_windows_use_key_specific_limits_and_roll_over(store, owner, kind, limit):
    with store.connect() as connection:
        issued = create(
            connection,
            owner,
            KeyRequest(name="test", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        )
        now = datetime(2026, 1, 1, tzinfo=UTC)
        counted = count_and_check(connection, issued.key.id, kind, now=now)
        assert counted.limit == limit
        assert counted.count == 1
        next_window = count_and_check(connection, issued.key.id, kind, now=counted.resets_at)
        assert next_window.count == 1
        assert next_window.resets_at > counted.resets_at


def test_keycloak_subject_unique_independent_of_primary_key(store, owner):
    with pytest.raises(psycopg.errors.UniqueViolation), store.connect(migration=True) as connection:
        connection.execute(
            "INSERT INTO users(id, keycloak_subject, email, name, role, status) "
            "SELECT %s, keycloak_subject, 'duplicate@example.test', 'Duplicate', 'member', 'active' "
            "FROM users WHERE id = %s",
            (uuid4(), owner),
        )
