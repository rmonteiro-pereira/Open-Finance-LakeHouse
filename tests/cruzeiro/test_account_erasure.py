# ruff: noqa: PLR2004
"""Account erasure, surviving refusal waits and request retention on PostgreSQL."""

import hmac
from datetime import datetime
from uuid import UUID, uuid4

import psycopg
import pytest

from ofl.cruzeiro.admission import cleanup_refused
from tests.cruzeiro.test_account_journey import _invite, _request
from tests.cruzeiro.test_owner_operations import refuse_old


def _accept(client, headers, subject, invitation):
    response = client.post(
        "/account-api/invites/accept",
        headers=headers(subject),
        json={"credential": invitation["credential"]},
    )
    assert response.status_code == 204, response.text


def _key(client, headers, subject):
    response = client.post(
        "/account-api/keys",
        headers=headers(subject),
        json={"name": subject + "@example.test", "scopes": ["catalog:read"]},
    )
    assert response.status_code == 201, response.text
    return response.json()["key"]["id"]


def test_deletion_erases_keys_and_bound_invites(account_service, store):
    client, _, headers = account_service
    used = _invite(client, headers, email="erased@example.test")
    _accept(client, headers, "erased", used)
    unused = _invite(client, headers, email="ERASED@example.test")
    unrelated = _invite(client, headers, email="other@example.test")
    revoked_key = _key(client, headers, "erased")
    assert (
        client.delete(f"/account-api/keys/{revoked_key}", headers=headers("erased")).status_code
        == 204
    )
    active_key = _key(client, headers, "erased")
    assert client.delete("/account-api/me", headers=headers("erased")).status_code == 204
    keys = client.get("/account-api/admin/keys", headers=headers()).json()["items"]
    assert {item["name"] for item in keys if item["id"] in {active_key, revoked_key}} == {
        "Deleted account"
    }
    assert all(item["revoked_at"] for item in keys if item["id"] in {active_key, revoked_key})
    invites = client.get("/account-api/admin/invites", headers=headers()).json()["items"]
    by_id = {item["id"]: item for item in invites}
    assert by_id[used["invite"]["id"]]["email"] is None
    assert by_id[unused["invite"]["id"]]["email"] is None
    assert by_id[unused["invite"]["id"]]["revoked_at"]
    assert by_id[unrelated["invite"]["id"]]["email"] == "other@example.test"
    assert (
        client.post(
            "/account-api/invites/accept",
            headers=headers("erased"),
            json={"credential": unused["credential"]},
        ).status_code
        == 404
    )
    with store.connect() as connection:
        assert connection.execute("SELECT count(*) FROM refusal_waits").fetchone()[0] == 0


def test_invite_address_matches_exactly_what_erasure_matches(account_service):
    """An address that only looks alike must not accept an invite that deletion would leave behind."""
    client, _, headers = account_service
    lookalike = _invite(client, headers, email="strasse@example.test")
    response = client.post(
        "/account-api/invites/accept",
        headers=headers("stra\u00dfe"),
        json={"credential": lookalike["credential"]},
    )
    assert response.status_code == 404
    _accept(client, headers, "strasse", lookalike)


def test_erasure_is_atomic_on_audit_failure(account_service, store):
    client, _, headers = account_service
    used = _invite(client, headers, email="retained@example.test")
    _accept(client, headers, "retained", used)
    key = _key(client, headers, "retained")
    unused = _invite(client, headers, email="retained@example.test")
    with store.connect(migration=True) as connection:
        connection.execute(
            "ALTER TABLE audit_log ADD CONSTRAINT reject_delete CHECK (action <> 'account.delete') NOT VALID"
        )
    assert client.delete("/account-api/me", headers=headers("retained")).status_code == 503
    with store.connect() as connection:
        assert connection.execute(
            "SELECT name, revoked_at FROM api_keys WHERE id = %s", (key,)
        ).fetchone() == ("retained@example.test", None)
        rows = connection.execute(
            "SELECT email, revoked_at FROM invites WHERE id = ANY(%s)",
            ([UUID(used["invite"]["id"]), UUID(unused["invite"]["id"])],),
        ).fetchall()
        assert rows == [("retained@example.test", None)] * 2


def test_database_only_allows_neutral_erasure(account_service, store):
    client, _, headers = account_service
    invitation = _invite(client, headers, email="protected@example.test")
    _accept(client, headers, "protected", invitation)
    key = _key(client, headers, "protected")
    unused = _invite(client, headers, email="protected@example.test")
    statements = [
        ("UPDATE api_keys SET name = 'Deleted account' WHERE id = %s", key),
        ("UPDATE api_keys SET name = 'Renamed' WHERE id = %s", key),
        ("UPDATE invites SET email = NULL WHERE id = %s", invitation["invite"]["id"]),
        (
            "UPDATE invites SET email = 'replacement@example.test' WHERE id = %s",
            invitation["invite"]["id"],
        ),
        (
            "UPDATE invites SET email = NULL, revoked_at = clock_timestamp() WHERE id = %s",
            unused["invite"]["id"],
        ),
    ]
    with store.connect() as connection:
        for statement, identifier in statements:
            with pytest.raises(psycopg.errors.CheckViolation), connection.transaction():
                connection.execute(statement, (identifier,))
    assert client.delete("/account-api/me", headers=headers("protected")).status_code == 204
    with store.connect() as connection:
        for statement, identifier in [
            ("UPDATE api_keys SET name = 'Restored' WHERE id = %s", key),
            (
                "UPDATE invites SET email = 'restored@example.test' WHERE id = %s",
                invitation["invite"]["id"],
            ),
            ("UPDATE invites SET revoked_at = NULL WHERE id = %s", unused["invite"]["id"]),
            (
                "UPDATE invites SET used_at = clock_timestamp(), used_by = created_by WHERE id = %s",
                unused["invite"]["id"],
            ),
        ]:
            with pytest.raises(psycopg.errors.CheckViolation), connection.transaction():
                connection.execute(statement, (identifier,))


def test_refusal_wait_survives_repeated_deletion(account_service, store):
    client, _, headers = account_service
    identifier = _request(client, headers, "waiting")
    assert (
        client.post(
            f"/account-api/admin/access-requests/{identifier}/refuse", headers=headers(), json={}
        ).status_code
        == 204
    )
    before = client.get("/account-api/me", headers=headers("waiting")).json()
    assert client.delete("/account-api/me", headers=headers("waiting")).status_code == 204
    after = client.get("/account-api/me", headers=headers("waiting")).json()
    assert after["id"] != before["id"]
    assert after["access_request"]["can_request_at"] == before["access_request"]["can_request_at"]
    assert (
        client.post(
            "/account-api/access-requests", headers=headers("waiting"), json={"reason": "Again"}
        ).status_code
        == 409
    )
    assert client.delete("/account-api/me", headers=headers("waiting")).status_code == 204
    assert (
        client.post(
            "/account-api/access-requests", headers=headers("waiting"), json={"reason": "Again"}
        ).status_code
        == 409
    )
    digest = hmac.digest(
        store.settings.key_pepper.get_secret_value().encode(),
        b"cruzeiro:refusal:v1\x00waiting",
        "sha256",
    )
    with store.connect() as connection:
        assert connection.execute(
            "SELECT subject_hash, can_request_at FROM refusal_waits"
        ).fetchone() == (digest, datetime.fromisoformat(before["access_request"]["can_request_at"]))
        assert connection.execute(
            "SELECT refusal_subject_hash FROM users WHERE status = 'deleted'"
        ).fetchall() == [(None,), (None,)]
    _accept(client, headers, "waiting", _invite(client, headers, role="reader"))
    admitted = client.get("/account-api/me", headers=headers("waiting")).json()
    assert admitted["status"] == "active"
    assert "access_request" not in admitted


def test_expired_wait_is_ignored_and_cleaned(account_service, store):
    client, _, headers = account_service
    identifier = _request(client, headers, "expired")
    assert (
        client.post(
            f"/account-api/admin/access-requests/{identifier}/refuse", headers=headers(), json={}
        ).status_code
        == 204
    )
    assert client.delete("/account-api/me", headers=headers("expired")).status_code == 204
    with store.connect(migration=True) as connection:
        connection.execute(
            "UPDATE refusal_waits SET can_request_at = clock_timestamp() - interval '1 second'"
        )
    _request(client, headers, "expired")
    with store.connect() as connection:
        assert cleanup_refused(connection, request_id=uuid4()) == 0
        assert connection.execute("SELECT count(*) FROM refusal_waits").fetchone()[0] == 0


def test_pending_queue_excludes_deleted_people(account_service):
    client, _, headers = account_service
    deleted = _request(client, headers, "deleted")
    retained = _request(client, headers, "pending")
    assert client.delete("/account-api/me", headers=headers("deleted")).status_code == 204
    pending = client.get("/account-api/admin/access-requests", headers=headers()).json()["items"]
    assert [item["id"] for item in pending] == [retained]
    for decision in ["approve", "refuse"]:
        assert (
            client.post(
                f"/account-api/admin/access-requests/{deleted}/{decision}",
                headers=headers(),
                json={},
            ).status_code
            == 403
        )


def test_cleanup_audits_each_request_and_rolls_back(store, administrator, applicant):
    account, identity = applicant
    first = refuse_old(store, administrator, account, identity)
    second = refuse_old(store, administrator, account, identity)
    with store.connect(migration=True) as connection:
        connection.execute("UPDATE users SET status = 'active' WHERE id = %s", (account.id,))
        connection.execute(
            "ALTER TABLE audit_log ADD CONSTRAINT reject_cleanup CHECK (action <> 'request.cleanup') NOT VALID"
        )
    with store.connect() as connection:
        with pytest.raises(psycopg.errors.CheckViolation):
            cleanup_refused(connection, request_id=uuid4())
        assert connection.execute("SELECT count(*) FROM access_requests").fetchone()[0] == 2
    with store.connect(migration=True) as connection:
        connection.execute("ALTER TABLE audit_log DROP CONSTRAINT reject_cleanup")
    request_id = uuid4()
    with store.connect() as connection:
        assert cleanup_refused(connection, request_id=request_id) == 2
        events = connection.execute(
            "SELECT actor_id, target_id, request_id FROM audit_log WHERE action = 'request.cleanup'"
        ).fetchall()
        assert set(events) == {
            (account.id, str(first), request_id),
            (account.id, str(second), request_id),
        }
        assert (
            connection.execute("SELECT status FROM users WHERE id = %s", (account.id,)).fetchone()[
                0
            ]
            == "active"
        )


def test_cleanup_erases_unused_email_invites(store, administrator, applicant, account_service):
    account, identity = applicant
    refuse_old(store, administrator, account, identity)
    client, _, headers = account_service
    invitation = _invite(client, headers, email=identity.email)
    with store.connect() as connection:
        assert cleanup_refused(connection, request_id=uuid4()) == 1
        assert connection.execute(
            "SELECT email, revoked_at IS NOT NULL FROM invites WHERE id = %s",
            (invitation["invite"]["id"],),
        ).fetchone() == (None, True)


def test_expired_refusal_leaves_no_subject_wait(account_service, store, administrator, applicant):
    account, identity = applicant
    refuse_old(store, administrator, account, identity)
    client, _, headers = account_service
    assert client.delete("/account-api/me", headers=headers(identity.subject)).status_code == 204
    with store.connect() as connection:
        assert connection.execute("SELECT count(*) FROM refusal_waits").fetchone()[0] == 0
        assert connection.execute(
            "SELECT refusal_subject_hash FROM users WHERE id = %s", (account.id,)
        ).fetchone() == (None,)


def test_failed_deletion_does_not_keep_subject_wait(account_service, store):
    client, _, headers = account_service
    identifier = _request(client, headers, "rollback-wait")
    assert (
        client.post(
            f"/account-api/admin/access-requests/{identifier}/refuse", headers=headers(), json={}
        ).status_code
        == 204
    )
    with store.connect(migration=True) as connection:
        connection.execute(
            "ALTER TABLE audit_log ADD CONSTRAINT reject_delete CHECK (action <> 'account.delete') NOT VALID"
        )
    assert client.delete("/account-api/me", headers=headers("rollback-wait")).status_code == 503
    with store.connect() as connection:
        assert connection.execute("SELECT count(*) FROM refusal_waits").fetchone()[0] == 0
    assert (
        client.get("/account-api/me", headers=headers("rollback-wait")).json()["status"]
        == "refused"
    )
