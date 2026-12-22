"""Database backstops and upgrade preservation of live account/key data."""

import hashlib
from importlib.resources import files
from uuid import uuid4

import psycopg
import pytest
from test_admission import race

from ofl.cruzeiro.accounts import change_user, delete_account, sign_in
from ofl.cruzeiro.admission import AccessRequest, decide_request, request_access
from ofl.cruzeiro.db import migrate
from ofl.cruzeiro.identity import Identity
from ofl.cruzeiro.keys import KeyRequest, create, verify


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE users SET role = 'member' WHERE role = 'owner'",
        "UPDATE users SET status = 'suspended' WHERE role = 'owner'",
        "DELETE FROM users WHERE role = 'owner'",
    ],
)
def test_database_last_owner_backstop(store, administrator, statement):
    with pytest.raises(psycopg.errors.CheckViolation), store.connect(migration=True) as connection:
        connection.execute(statement)


def test_database_last_owner_race_without_service_locks(store, administrator, admitted_applicant):
    account, _ = admitted_applicant
    with store.connect() as connection:
        change_user(
            connection, administrator, account.id, role="owner", status="active", request_id=uuid4()
        )
    identifiers = [administrator, account.id]
    results = race(
        store,
        lambda connection, index: (
            connection.execute(
                "UPDATE users SET status = 'suspended' WHERE id = %s", (identifiers[index],)
            ).rowcount
        ),
    )
    assert results.count(psycopg.errors.CheckViolation) == 1


def test_database_decision_cannot_be_reversed(store, administrator, applicant):
    account, identity = applicant
    with store.connect() as connection:
        identifier = request_access(
            connection, account.id, identity, AccessRequest(reason="Data"), request_id=uuid4()
        )
        decide_request(connection, administrator, identifier, approve=True, request_id=uuid4())
    with pytest.raises(psycopg.errors.CheckViolation), store.connect() as connection:
        connection.execute(
            "UPDATE access_requests SET status = 'refused' WHERE id = %s", (identifier,)
        )


def test_database_deleted_is_final_and_requires_erasure(store, applicant):
    account, _ = applicant
    with pytest.raises(psycopg.errors.CheckViolation), store.connect() as connection:
        connection.execute(
            "UPDATE users SET status = 'deleted', refusal_subject_hash = NULL WHERE id = %s",
            (account.id,),
        )
    with store.connect() as connection:
        delete_account(connection, account.id, request_id=uuid4())
    with pytest.raises(psycopg.errors.CheckViolation), store.connect() as connection:
        connection.execute("UPDATE users SET status = 'active' WHERE id = %s", (account.id,))


def test_upgrade_from_existing_two_migrations(empty_store, audit_before_detail):
    store = empty_store
    with store.connect(migration=True) as connection:
        connection.execute(
            "CREATE TABLE cruzeiro_migrations (ordinal bigint GENERATED ALWAYS AS IDENTITY UNIQUE, name text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT clock_timestamp())"
        )
        for name in ["001_accounts.sql", "002_keys.sql"]:
            source = files("ofl.cruzeiro").joinpath("migrations", name).read_text()
            connection.execute(source)
            connection.execute(
                "INSERT INTO cruzeiro_migrations(name, sha256) VALUES (%s, %s)",
                (name, hashlib.sha256(source.encode()).hexdigest()),
            )
        identifier = uuid4()
        connection.execute(
            "INSERT INTO users(id, keycloak_subject, email, name, role, status) VALUES (%s, 'existing-owner', 'owner@example.test', 'Owner', 'owner', 'active')",
            (identifier,),
        )
        issued = create(
            connection,
            identifier,
            KeyRequest(name="Existing", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        )
    with store.connect(migration=True) as connection:
        written_before = connection.execute("SELECT count(*) FROM audit_log").fetchone()[0]
    assert written_before > 0
    assert migrate(store.migration_url, serving_role=store.serving_role) == [
        "003_admission.sql",
        "004_members.sql",
        "005_saved_items.sql",
        "006_audit_detail.sql",
        "007_key_daily_usage.sql",
    ]
    assert migrate(store.migration_url, serving_role=store.serving_role) == []
    with store.connect(migration=True) as connection:
        rows = connection.execute("SELECT detail FROM audit_log").fetchall()
        assert len(rows) >= written_before
        assert all(detail is None for (detail,) in rows)
    with store.connect() as connection:
        assert (
            verify(connection, issued.credential.get_secret_value(), store.settings).owner_id
            == identifier
        )
        account = sign_in(
            connection,
            Identity(owner=True, subject="configured-owner"),
            store.settings,
            request_id=uuid4(),
        )
        assert account.role == "owner" and account.status == "active"


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT * FROM admission_state",
        "DELETE FROM users",
        "UPDATE users SET created_at = clock_timestamp()",
        "UPDATE access_requests SET created_at = clock_timestamp()",
        "UPDATE invites SET token_hash = decode(repeat('00', 32), 'hex')",
        "DELETE FROM invites",
    ],
)
def test_admission_serving_columns_are_limited(store, statement):
    with pytest.raises(psycopg.errors.InsufficientPrivilege), store.connect() as connection:
        connection.execute(statement)


def test_existing_role_holder_becomes_owner(store):
    identifier = uuid4()
    with store.connect(migration=True) as connection:
        connection.execute(
            "INSERT INTO users(id, keycloak_subject, email, name, role, status) VALUES (%s, 'configured-owner', '', '', 'member', 'pending')",
            (identifier,),
        )
    with store.connect() as connection:
        account = sign_in(
            connection,
            Identity(owner=True, subject="configured-owner"),
            store.settings,
            request_id=uuid4(),
        )
        assert account.id == identifier and account.role == "owner" and account.status == "active"


def test_upgrade_preserves_long_reasons_and_erases_legacy_deleted(empty_store):
    store = empty_store
    deleted = uuid4()
    pending = uuid4()
    with store.connect(migration=True) as connection:
        connection.execute(
            "CREATE TABLE cruzeiro_migrations (ordinal bigint GENERATED ALWAYS AS IDENTITY UNIQUE, name text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT clock_timestamp())"
        )
        for name in ["001_accounts.sql", "002_keys.sql"]:
            source = files("ofl.cruzeiro").joinpath("migrations", name).read_text()
            connection.execute(source)
            connection.execute(
                "INSERT INTO cruzeiro_migrations(name, sha256) VALUES (%s, %s)",
                (name, hashlib.sha256(source.encode()).hexdigest()),
            )
        connection.execute(
            "INSERT INTO users(id, keycloak_subject, email, name, role, status) VALUES (%s, 'legacy-deleted', 'old@example.test', 'Old', 'member', 'deleted'), (%s, 'configured-owner', '', '', 'member', 'pending')",
            (deleted, pending),
        )
        connection.execute(
            "INSERT INTO access_requests(id, user_id, reason) VALUES (%s, %s, 'Private reason'), (%s, %s, %s)",
            (uuid4(), deleted, uuid4(), pending, "x" * 1001),
        )
    migrate(store.migration_url, serving_role=store.serving_role)
    with store.connect() as connection:
        assert connection.execute(
            "SELECT email, name FROM users WHERE id = %s", (deleted,)
        ).fetchone() == ("", "")
        assert (
            connection.execute(
                "SELECT reason FROM access_requests WHERE user_id = %s", (deleted,)
            ).fetchone()[0]
            == ""
        )
        assert (
            connection.execute(
                "SELECT reason FROM access_requests WHERE user_id = %s", (pending,)
            ).fetchone()[0]
            == "x" * 1001
        )
        assert (
            sign_in(
                connection,
                Identity(owner=True, subject="configured-owner"),
                store.settings,
                request_id=uuid4(),
            ).role
            == "owner"
        )


def test_database_reason_bounds_allow_historical_decisions(store, administrator, applicant):
    account, _ = applicant
    identifier = uuid4()
    with store.connect(migration=True) as connection:
        connection.execute("ALTER TABLE access_requests DISABLE TRIGGER request_decision_once")
        connection.execute(
            "INSERT INTO access_requests(id, user_id, reason) VALUES (%s, %s, %s)",
            (identifier, account.id, "x" * 1001),
        )
        connection.execute("ALTER TABLE access_requests ENABLE TRIGGER request_decision_once")
    with store.connect() as connection:
        decide_request(connection, administrator, identifier, approve=True, request_id=uuid4())
        assert connection.execute(
            "SELECT status, length(reason) FROM access_requests WHERE id = %s", (identifier,)
        ).fetchone() == ("approved", 1001)
    for reason in ("", "x" * 1001):
        with pytest.raises(psycopg.errors.CheckViolation), store.connect() as connection:
            connection.execute(
                "INSERT INTO access_requests(id, user_id, reason) VALUES (%s, %s, %s)",
                (uuid4(), account.id, reason),
            )
