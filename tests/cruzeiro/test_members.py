# ruff: noqa: PLR2004
"""Member admission and historical migration preservation on PostgreSQL."""

import hmac
from uuid import uuid4

import psycopg
import pytest
from test_account_journey import _invite, _key, _request

from ofl.cruzeiro import db
from ofl.cruzeiro.keys import KeyRequest, create


def test_admission_activates_members_and_rejects_role(account_service):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    pending = client.get("/account-api/me", headers=headers("approved")).json()
    assert (pending["role"], pending["status"]) == ("member", "pending")
    identifier = _request(client, headers, "approved")
    approval = f"/account-api/admin/access-requests/{identifier}/approve"
    for path, body in [
        (approval, {"role": "member"}),
        ("/account-api/admin/invites", {"role": "member"}),
        ("/account-api/invites/accept", {"credential": "unused", "role": "member"}),
    ]:
        assert client.post(path, headers=headers(), json=body).status_code == 400
    assert client.post(approval, headers=headers()).status_code == 204
    invitation = _invite(client, headers)
    assert "role" not in invitation["invite"]
    assert (
        client.post(
            "/account-api/invites/accept",
            headers=headers("invited"),
            json={"credential": invitation["credential"]},
        ).status_code
        == 204
    )
    for subject in ["approved", "invited"]:
        account = client.get("/account-api/me", headers=headers(subject)).json()
        assert (account["role"], account["status"]) == ("member", "active")
        _key(client, headers, subject)
    assert (
        client.patch(
            f"/account-api/admin/users/{pending['id']}",
            headers=headers(),
            json={"role": "reader", "status": "active"},
        ).status_code
        == 400
    )


def _historical_database(store):
    with store.connect(migration=True) as connection:
        connection.execute(
            "CREATE TABLE cruzeiro_migrations (ordinal bigint GENERATED ALWAYS AS IDENTITY UNIQUE, "
            "name text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT clock_timestamp())"
        )
        for name, checksum, source in db._migration_inventory()[:3]:
            connection.execute(source)
            connection.execute(
                "INSERT INTO cruzeiro_migrations(name, sha256) VALUES (%s, %s)", (name, checksum)
            )
        for status in ["pending", "active", "refused", "suspended", "deleted"]:
            connection.execute(
                "INSERT INTO users(id, keycloak_subject, email, name, role, status) VALUES (%s, %s, '', '', 'reader', %s)",
                (uuid4(), status, status),
            )
        owner = uuid4()
        connection.execute(
            "INSERT INTO users(id, keycloak_subject, email, name, role, status) "
            "VALUES (%s, 'configured-owner', '', '', 'owner', 'active'), (%s, 'member', '', '', 'member', 'active')",
            (owner, uuid4()),
        )
        create(
            connection,
            owner,
            KeyRequest(name="Historical", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        )
        connection.execute(
            "INSERT INTO access_requests(id, user_id, reason) "
            "SELECT gen_random_uuid(), id, 'Historical reason' FROM users WHERE status = 'pending'"
        )
        connection.execute(
            "INSERT INTO access_requests(id, user_id, reason, status, decided_by, decided_at) "
            "SELECT gen_random_uuid(), id, 'Refused reason', 'refused', %s, clock_timestamp() "
            "FROM users WHERE status = 'refused'",
            (owner,),
        )
        connection.execute(
            "INSERT INTO refusal_waits(subject_hash, can_request_at) "
            "VALUES (decode(repeat('01', 32), 'hex'), clock_timestamp() + interval '1 day')"
        )
        for credential, used in [("legacy-live", False), ("legacy-used", True)]:
            digest = hmac.digest(
                store.settings.key_pepper.get_secret_value().encode(),
                b"cruzeiro:invite:v1\x00" + credential.encode(),
                "sha256",
            )
            connection.execute(
                "INSERT INTO invites(id, token_hash, role, created_by, expires_at, used_at, used_by) "
                "VALUES (%s, %s, 'reader', %s, clock_timestamp() + interval '1 day', "
                "CASE WHEN %s THEN clock_timestamp() END, %s)",
                (uuid4(), digest, owner, used, owner if used else None),
            )


def _stored_columns(connection):
    tables = [
        "users",
        "invites",
        "api_keys",
        "access_requests",
        "audit_log",
        "admission_state",
        "refusal_waits",
    ]
    return {
        table: connection.execute(
            f"SELECT to_jsonb(record) - 'role' FROM {table} record ORDER BY to_jsonb(record)::text"
            if table in {"users", "invites"}
            # The detail column is new in a later migration; history compares equal without it.
            else "SELECT to_jsonb(record) - 'detail' FROM audit_log record ORDER BY to_jsonb(record)::text"
            if table == "audit_log"
            else f"SELECT to_jsonb(record) FROM {table} record ORDER BY to_jsonb(record)::text"
        ).fetchall()
        for table in tables
    }


@pytest.fixture
def upgraded_members(empty_store, audit_before_detail):
    """Upgrade a populated historical database before serving HTTP requests."""
    _historical_database(empty_store)
    with empty_store.connect(migration=True) as connection:
        before = _stored_columns(connection)
    assert db.migrate(empty_store.migration_url, serving_role=empty_store.serving_role) == [
        "004_members.sql",
        "005_saved_items.sql",
        "006_audit_detail.sql",
        "007_key_daily_usage.sql",
    ]
    assert db.migrate(empty_store.migration_url, serving_role=empty_store.serving_role) == []
    with empty_store.connect(migration=True) as connection:
        assert _stored_columns(connection) == before
        assert (
            connection.execute("SELECT count(*) FROM users WHERE role = 'reader'").fetchone()[0]
            == 0
        )
        assert (
            connection.execute(
                "SELECT role FROM users WHERE keycloak_subject = 'member'"
            ).fetchone()[0]
            == "member"
        )
        assert (
            connection.execute(
                "SELECT role FROM users WHERE keycloak_subject = 'configured-owner'"
            ).fetchone()[0]
            == "owner"
        )
    return empty_store


@pytest.fixture
def store(upgraded_members):
    """Use the upgraded database for the existing serving-role HTTP fixture."""
    return upgraded_members


def test_historical_invite_and_deleted_guard(account_service, store):
    client, _, headers = account_service
    assert (
        client.post(
            "/account-api/invites/accept",
            headers=headers("legacy-recipient"),
            json={"credential": "legacy-live"},
        ).status_code
        == 204
    )
    account = client.get("/account-api/me", headers=headers("legacy-recipient")).json()
    assert (account["role"], account["status"]) == ("member", "active")
    _key(client, headers, "legacy-recipient")
    for statement in [
        "UPDATE users SET name = name WHERE status = 'deleted'",
        "UPDATE users SET role = 'reader' WHERE keycloak_subject = 'member'",
    ]:
        with pytest.raises(psycopg.errors.CheckViolation), store.connect() as connection:
            connection.execute(statement)
    with store.connect() as connection:
        columns = connection.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'invites'"
        ).fetchall()
        assert "role" not in {row[0] for row in columns}


@pytest.mark.parametrize("status", ["pending", "refused", "suspended"])
def test_member_status_blocks_key_lifecycle_and_use(account_service, store, status):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    invitation = _invite(client, headers)
    assert (
        client.post(
            "/account-api/invites/accept",
            headers=headers("holder"),
            json={"credential": invitation["credential"]},
        ).status_code
        == 204
    )
    credential = _key(client, headers, "holder").json()["credential"]
    with store.connect(migration=True) as connection:
        connection.execute(
            "UPDATE users SET status = %s WHERE keycloak_subject = 'holder'", (status,)
        )
    assert client.get("/account-api/keys", headers=headers("holder")).status_code == 403
    assert (
        client.post(
            "/account-api/keys",
            headers=headers("holder"),
            json={"name": "Blocked", "scopes": ["catalog:read"]},
        ).status_code
        == 403
    )
    assert (
        client.get("/api/v1/catalog", headers={"Authorization": "Bearer " + credential}).status_code
        == 401
    )
