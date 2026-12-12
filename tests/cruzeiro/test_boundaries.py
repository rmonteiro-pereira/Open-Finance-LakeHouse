# ruff: noqa: PLR2004
"""Public lifecycle and database boundaries for serving and migration identities."""

import os
from datetime import timedelta
from importlib.resources import files
from uuid import uuid4

import psycopg
import pytest
from psycopg import IsolationLevel, sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from ofl.cruzeiro import db
from ofl.cruzeiro.keys import KeyRequest, create, revoke, rotate, verify


def issue(store, owner, days=90):
    """Issue a committed key through the serving entry point."""
    with store.connect() as connection:
        return create(
            connection,
            owner,
            KeyRequest(name="boundary", scopes=("catalog:read",), validity_days=days),
            store.settings,
            request_id=uuid4(),
        )


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE api_keys SET user_id = user_id",
        "UPDATE api_keys SET secret_hash = secret_hash",
        "UPDATE api_keys SET scopes = scopes",
        "UPDATE api_keys SET validity_days = validity_days",
        "UPDATE api_keys SET name = name",
        "UPDATE api_keys SET environment = environment",
        "UPDATE api_keys SET created_at = created_at",
        "UPDATE api_keys SET previous_key_id = previous_key_id",
        "DELETE FROM api_keys",
        "INSERT INTO users SELECT * FROM users",
        "UPDATE users SET status = 'suspended'",
        "DELETE FROM users",
        "SELECT * FROM access_requests",
        "INSERT INTO access_requests SELECT * FROM access_requests",
        "UPDATE access_requests SET status = status",
        "SELECT * FROM invites",
        "INSERT INTO invites SELECT * FROM invites",
        "UPDATE invites SET revoked_at = clock_timestamp()",
    ],
)
def test_serving_columns_are_restricted(store, owner, statement):
    issue(store, owner)
    with pytest.raises(psycopg.errors.InsufficientPrivilege), store.connect() as connection:
        connection.execute(statement)


@pytest.mark.parametrize("expiry", ["created_at + interval '366 days'", "'infinity'::timestamptz"])
def test_database_rejects_unbounded_issuance(store, owner, expiry):
    issued = issue(store, owner)
    with pytest.raises(psycopg.errors.CheckViolation), store.connect() as connection:
        connection.execute(
            "INSERT INTO api_keys(id, user_id, name, environment, secret_hash, scopes, created_at, expires_at) "
            f"SELECT 'NewKey123456', user_id, name, environment, secret_hash, scopes, created_at, {expiry} FROM api_keys WHERE id = %s",
            (issued.key.id,),
        )


def test_database_refuses_expiry_extension(store, owner):
    issued = issue(store, owner)
    with pytest.raises(psycopg.errors.CheckViolation), store.connect() as connection:
        connection.execute(
            "UPDATE api_keys SET expires_at = expires_at + interval '1 day' WHERE id = %s",
            (issued.key.id,),
        )


@pytest.mark.parametrize("operation", ["create", "rotate", "revoke"])
def test_lifecycle_refuses_repeatable_read_before_changes(store, owner, operation):
    issued = issue(store, owner)
    with store.connect() as connection:
        connection.isolation_level = IsolationLevel.REPEATABLE_READ
        before = connection.execute("SELECT count(*) FROM audit_log").fetchone()[0]
        with pytest.raises(ValueError, match="READ COMMITTED"):
            if operation == "create":
                create(
                    connection,
                    owner,
                    KeyRequest(name="unsafe", scopes=("catalog:read",)),
                    store.settings,
                    request_id=uuid4(),
                )
            elif operation == "rotate":
                rotate(connection, owner, issued.key.id, store.settings, request_id=uuid4())
            else:
                revoke(connection, owner, issued.key.id, request_id=uuid4())
        assert connection.execute("SELECT count(*) FROM audit_log").fetchone()[0] == before
        assert connection.execute("SELECT expires_at, revoked_at FROM api_keys").fetchone() == (
            issued.key.expires_at,
            None,
        )


def test_owner_revokes_suspended_users_key_with_real_actor(store, owner):
    issued = issue(store, owner)
    actor = uuid4()
    with store.connect(migration=True) as connection:
        connection.execute(
            "INSERT INTO users(id, keycloak_subject, email, name, role, status) VALUES (%s, %s, '', '', 'owner', 'active')",
            (actor, str(actor)),
        )
        connection.execute("UPDATE users SET status = 'suspended' WHERE id = %s", (owner,))
    with store.connect() as connection:
        assert revoke(connection, actor, issued.key.id, request_id=uuid4())
        assert (
            connection.execute(
                "SELECT actor_id FROM audit_log WHERE action = 'key.revoke'"
            ).fetchone()[0]
            == actor
        )
        assert verify(connection, issued.credential.get_secret_value(), store.settings) is None


def test_member_cannot_revoke_others_or_missing_key(store, owner):
    issued = issue(store, owner)
    actor = uuid4()
    with store.connect(migration=True) as connection:
        connection.execute(
            "INSERT INTO users(id, keycloak_subject, email, name, role, status) VALUES (%s, %s, '', '', 'member', 'active')",
            (actor, str(actor)),
        )
    with store.connect() as connection:
        assert revoke(connection, actor, issued.key.id, request_id=uuid4()) is False
        assert revoke(connection, actor, "Missing12345", request_id=uuid4()) is False
        assert (
            connection.execute(
                "SELECT count(*) FROM audit_log WHERE action = 'key.revoke'"
            ).fetchone()[0]
            == 0
        )
        assert verify(connection, issued.credential.get_secret_value(), store.settings)


@pytest.mark.parametrize("days", [90, 180, 365])
def test_rotation_keeps_chosen_validity_in_overlap(store, owner, days):
    original = issue(store, owner, days)
    with store.connect() as connection:
        for _ in range(2):
            replacement = rotate(
                connection, owner, original.key.id, store.settings, request_id=uuid4()
            )
            assert abs(
                replacement.key.expires_at - replacement.key.created_at - timedelta(days=days)
            ) < timedelta(seconds=1)
            assert (
                connection.execute(
                    "SELECT validity_days FROM api_keys WHERE id = %s", (replacement.key.id,)
                ).fetchone()[0]
                == days
            )


@pytest.mark.parametrize(
    "assignment",
    [
        "role = 'reader'",
        "email = 'changed@example.test'",
        "created_by = gen_random_uuid()",
        "created_at = created_at - interval '1 hour'",
        "expires_at = expires_at + interval '1 hour'",
        "token_hash = decode(repeat('01', 32), 'hex')",
        "id = gen_random_uuid()",
        "revoked_at = NULL",
        "used_at = NULL, used_by = NULL",
        "used_at = used_at + interval '1 second'",
        "used_by = gen_random_uuid()",
    ],
)
def test_invite_identity_and_transitions_are_permanent(store, owner, assignment):
    identifier = uuid4()
    with store.connect(migration=True) as connection:
        connection.execute(
            "INSERT INTO invites(id, token_hash, role, created_by, expires_at) VALUES (%s, %s, 'member', %s, clock_timestamp() + interval '6 days')",
            (identifier, bytes(32), owner),
        )
        connection.execute(
            "UPDATE invites SET used_at = clock_timestamp(), used_by = %s WHERE id = %s",
            (owner, identifier),
        )
        connection.execute(
            "UPDATE invites SET revoked_at = clock_timestamp() WHERE id = %s", (identifier,)
        )
    with pytest.raises(psycopg.errors.CheckViolation), store.connect(migration=True) as connection:
        connection.execute(f"UPDATE invites SET {assignment} WHERE id = %s", (identifier,))


@pytest.mark.parametrize("state", ["revoked", "expired", "revoke_with_use"])
def test_unavailable_invite_cannot_be_used(store, owner, state):
    identifier = uuid4()
    with store.connect(migration=True) as connection:
        created = (
            "clock_timestamp() - interval '2 days'" if state == "expired" else "clock_timestamp()"
        )
        expiry = (
            "clock_timestamp() - interval '1 day'"
            if state == "expired"
            else "clock_timestamp() + interval '6 days'"
        )
        connection.execute(
            f"INSERT INTO invites(id, token_hash, role, created_by, created_at, expires_at) VALUES (%s, %s, 'member', %s, {created}, {expiry})",
            (identifier, bytes(32), owner),
        )
        if state == "revoked":
            connection.execute(
                "UPDATE invites SET revoked_at = clock_timestamp() WHERE id = %s", (identifier,)
            )
    extra = ", revoked_at = clock_timestamp()" if state == "revoke_with_use" else ""
    with pytest.raises(psycopg.errors.CheckViolation), store.connect(migration=True) as connection:
        connection.execute(
            f"UPDATE invites SET used_at = clock_timestamp(), used_by = %s{extra} WHERE id = %s",
            (owner, identifier),
        )


@pytest.mark.parametrize(
    "target",
    ["cz_dev_Abc123abc123_private-token", "https://example.test/invite/private", "", "a" * 36],
)
def test_database_rejects_secret_audit_target(store, owner, target):
    with pytest.raises(psycopg.errors.CheckViolation), store.connect() as connection:
        connection.execute(
            "INSERT INTO audit_log(id, actor_id, action, target_id, request_id, result) VALUES (%s, %s, 'key.create', %s, %s, 'success')",
            (uuid4(), owner, target, uuid4()),
        )


def test_migrate_refuses_untracked_nonempty_schema(empty_store):
    with empty_store.connect(migration=True) as connection:
        connection.execute("CREATE TABLE unrelated(id integer)")
    with pytest.raises(ValueError, match="nonempty schema"):
        db.migrate(empty_store.migration_url, serving_role=empty_store.serving_role)
    with empty_store.connect(migration=True) as connection:
        assert connection.execute("SELECT to_regclass('cruzeiro_migrations')").fetchone()[0] is None


def test_migrate_preserves_unrelated_privileges(store):
    with store.connect(migration=True) as connection:
        connection.execute("CREATE TABLE unrelated(id integer)")
        connection.execute("CREATE FUNCTION unrelated() RETURNS integer LANGUAGE sql AS 'SELECT 1'")
        connection.execute(
            sql.SQL("GRANT SELECT ON unrelated TO {}").format(sql.Identifier(store.serving_role))
        )
    assert db.migrate(store.migration_url, serving_role=store.serving_role) == []
    with store.connect() as connection:
        assert connection.execute("SELECT * FROM unrelated").fetchall() == []
        assert connection.execute("SELECT unrelated()").fetchone()[0] == 1


@pytest.mark.parametrize(
    "change", ["missing", "changed", "lower_number", "out_of_order", "duplicate_number"]
)
def test_migrate_refuses_divergent_inventory(store, monkeypatch, tmp_path, change):
    folder = tmp_path / "migrations"
    folder.mkdir()
    originals = sorted(
        files("ofl.cruzeiro").joinpath("migrations").iterdir(),
        key=lambda path: int(path.name.split("_")[0]),
    )
    for original in originals:
        (folder / original.name).write_text(original.read_text())
    if change == "missing":
        (folder / originals[-1].name).unlink()
    elif change == "changed":
        (folder / originals[0].name).write_text("SELECT 1;")
    elif change == "lower_number":
        (folder / "000_earlier.sql").write_text("SELECT 1;")
    elif change == "duplicate_number":
        (folder / (originals[0].name.split("_")[0] + "_duplicate.sql")).write_text("SELECT 1;")
    else:
        with store.connect(migration=True) as connection:
            connection.execute(
                "WITH removed AS (DELETE FROM cruzeiro_migrations WHERE name = %s RETURNING name, sha256) "
                "INSERT INTO cruzeiro_migrations(name, sha256) SELECT name, sha256 FROM removed",
                (originals[0].name,),
            )
    monkeypatch.setattr(db, "files", lambda _: tmp_path)
    with pytest.raises(ValueError, match="prefix|unique"):
        db.migrate(store.migration_url, serving_role=store.serving_role)


def test_fixture_roles_have_independent_passwords(empty_store):
    admin = conninfo_to_dict(os.environ["OFL_CRUZEIRO_TEST_DATABASE_URL"]).get("password")
    migration = conninfo_to_dict(empty_store.migration_url)["password"]
    serving = conninfo_to_dict(empty_store.serving_url)["password"]
    assert migration != serving
    assert migration != admin
    assert serving != admin


def test_migrate_applies_suffix_in_numeric_order(store, monkeypatch, tmp_path):
    folder = tmp_path / "migrations"
    folder.mkdir()
    originals = list(files("ofl.cruzeiro").joinpath("migrations").iterdir())
    for original in originals:
        (folder / original.name).write_text(original.read_text())
    next_number = max(int(path.name.split("_")[0]) for path in originals) + 1
    earlier = f"{next_number}_earlier.sql"
    later = f"{next_number + 10}_later.sql"
    (folder / earlier).write_text("CREATE TABLE suffix_order (id integer);")
    (folder / later).write_text("INSERT INTO suffix_order VALUES (1);")
    monkeypatch.setattr(db, "files", lambda _: tmp_path)
    assert db.migrate(store.migration_url, serving_role=store.serving_role) == [earlier, later]
    assert db.migrate(store.migration_url, serving_role=store.serving_role) == []


@pytest.mark.parametrize(
    "role,status", [("member", "suspended"), ("owner", "suspended"), ("reader", "active")]
)
def test_revoke_requires_active_member_or_owner(store, owner, role, status):
    issued = issue(store, owner)
    with store.connect(migration=True) as connection:
        connection.execute(
            "UPDATE users SET role = %s, status = %s WHERE id = %s", (role, status, owner)
        )
    with store.connect() as connection:
        with pytest.raises(ValueError, match="active member"):
            revoke(connection, owner, issued.key.id, request_id=uuid4())
        assert (
            connection.execute(
                "SELECT revoked_at FROM api_keys WHERE id = %s", (issued.key.id,)
            ).fetchone()[0]
            is None
        )


def test_verify_refuses_stale_repeatable_read_snapshot(store, owner):
    issued = issue(store, owner)
    with store.connect() as verifier:
        verifier.isolation_level = IsolationLevel.REPEATABLE_READ
        assert (
            verifier.execute("SELECT role FROM users WHERE id = %s", (owner,)).fetchone()[0]
            == "member"
        )
        with store.connect(migration=True) as writer:
            writer.execute("UPDATE users SET role = 'reader' WHERE id = %s", (owner,))
        with pytest.raises(ValueError, match="READ COMMITTED"):
            verify(verifier, issued.credential.get_secret_value(), store.settings)
        assert (
            verifier.execute(
                "SELECT last_used_at FROM api_keys WHERE id = %s", (issued.key.id,)
            ).fetchone()[0]
            is None
        )


def test_future_dated_key_does_not_verify(store, owner):
    issued = issue(store, owner)
    with store.connect() as connection:
        connection.execute(
            "INSERT INTO api_keys(id, user_id, name, environment, secret_hash, scopes, created_at, expires_at) "
            "SELECT 'Future123456', user_id, name, environment, secret_hash, scopes, "
            "clock_timestamp() + interval '1 year', clock_timestamp() + interval '1 year 90 days' "
            "FROM api_keys WHERE id = %s",
            (issued.key.id,),
        )
        credential = issued.credential.get_secret_value().replace(issued.key.id, "Future123456")
        assert verify(connection, credential, store.settings) is None
        assert verify(connection, issued.credential.get_secret_value(), store.settings)


def test_migrate_refuses_namesake_in_later_schema(store):
    with store.connect(migration=True) as connection:
        connection.execute("CREATE SCHEMA later")
        connection.execute("CREATE TABLE later.users(id integer)")
        connection.execute(
            sql.SQL("GRANT INSERT ON later.users TO {}").format(sql.Identifier(store.serving_role))
        )
        connection.execute("DROP TABLE users CASCADE")
        before = connection.execute(
            "SELECT relacl FROM pg_class WHERE oid = 'later.users'::regclass"
        ).fetchone()
    url = make_conninfo(store.migration_url, options="-csearch_path=public,later")
    with pytest.raises(psycopg.errors.UndefinedTable):
        db.migrate(url, serving_role=store.serving_role)
    with store.connect(migration=True) as connection:
        assert (
            connection.execute(
                "SELECT relacl FROM pg_class WHERE oid = 'later.users'::regclass"
            ).fetchone()
            == before
        )


def test_migrate_refuses_null_current_schema(empty_store):
    url = make_conninfo(empty_store.migration_url, options="-csearch_path=nonexistent")
    with pytest.raises(ValueError, match="current schema"):
        db.migrate(url, serving_role=empty_store.serving_role)


def test_migrate_accepts_history_with_reversed_timestamps(store):
    with store.connect(migration=True) as connection:
        connection.execute(
            "UPDATE cruzeiro_migrations SET applied_at = '2030-01-01'::timestamptz - ordinal * interval '1 day'"
        )
    assert db.migrate(store.migration_url, serving_role=store.serving_role) == []
