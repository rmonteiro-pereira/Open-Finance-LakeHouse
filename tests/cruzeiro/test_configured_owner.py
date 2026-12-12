# ruff: noqa: PLR2004
"""Verified realm ownership through HTTP on isolated PostgreSQL databases."""

from concurrent.futures import ThreadPoolExecutor
from uuid import UUID

import pytest

from ofl.cruzeiro.accounts import delete_account

OWNER_ROLE = {"roles": ["cruzeiro-owner"]}
ADMIN_LISTS = ("users", "access-requests", "invites", "keys", "audit")


@pytest.mark.parametrize("store", ["empty", "upgraded"], indirect=True)
def test_two_configured_owners_on_first_request(account_service, store):
    """Admit both configured owners regardless of database history."""
    client, _, headers = account_service

    def login(subject):
        return client.get("/account-api/me", headers=headers(subject, realm_access=OWNER_ROLE))

    with ThreadPoolExecutor(max_workers=2) as executor:
        responses = list(executor.map(login, ("owner-one", "owner-two")))
    for subject, response in zip(("owner-one", "owner-two"), responses, strict=True):
        assert response.status_code == 200
        assert (response.json()["role"], response.json()["status"]) == ("owner", "active")
        for listing in ADMIN_LISTS:
            assert (
                client.get(
                    "/account-api/admin/" + listing,
                    headers=headers(subject, realm_access=OWNER_ROLE),
                ).status_code
                == 200
            )
    with store.connect() as connection:
        assert (
            connection.execute(
                "SELECT count(*) FROM audit_log WHERE action = 'account.owner_granted' AND actor_id::text = target_id"
            ).fetchone()[0]
            == 2
        )


@pytest.mark.parametrize(
    ("role", "status"),
    [
        ("reader", "pending"),
        ("reader", "refused"),
        ("reader", "suspended"),
        ("reader", "active"),
        ("member", "active"),
        ("owner", "suspended"),
    ],
)
def test_owner_role_promotes_existing_account(account_service, store, role, status):
    """Each earlier admission state yields to the verified owner role once."""
    client, _, headers = account_service
    ordinary = headers("promoted")
    original = client.get("/account-api/me", headers=ordinary).json()
    with store.connect(migration=True) as connection:
        connection.execute(
            "UPDATE users SET role = %s, status = %s WHERE id = %s",
            (role, status, original["id"]),
        )
    credential = headers("promoted", realm_access=OWNER_ROLE)
    for _ in range(2):
        response = client.get("/account-api/me", headers=credential)
        assert response.status_code == 200
        assert (response.json()["role"], response.json()["status"]) == ("owner", "active")
        assert response.json()["id"] == original["id"]
    with store.connect() as connection:
        assert (
            connection.execute(
                "SELECT count(*) FROM audit_log WHERE action = 'account.owner_granted' AND actor_id = %s AND target_id = %s",
                (original["id"], original["id"]),
            ).fetchone()[0]
            == 1
        )


@pytest.mark.parametrize(
    ("claims", "expected"),
    [
        ({}, 200),
        ({"realm_access": {}}, 200),
        ({"realm_access": {"roles": ["owner", "cruzeiro-owner-extra", "Cruzeiro-owner"]}}, 200),
        ({"resource_access": {"cruzeiro": OWNER_ROLE}, "groups": ["cruzeiro-owner"]}, 200),
        ({"realm_access": []}, 401),
        ({"realm_access": {"roles": "cruzeiro-owner"}}, 401),
        ({"realm_access": {"roles": ["cruzeiro-owner", 1]}}, 401),
        ({"realm_access": {"roles": None}}, 401),
    ],
)
def test_only_exact_verified_realm_role_grants_owner(account_service, store, claims, expected):
    """Malformed claims fail closed and unrelated claims and headers grant nothing."""
    client, _, headers = account_service
    credential = headers("ordinary", **claims) | {"X-Realm-Roles": "cruzeiro-owner"}
    response = client.get("/account-api/me", headers=credential)
    assert response.status_code == expected
    if expected == 200:
        assert (response.json()["role"], response.json()["status"]) == ("reader", "pending")
        assert client.get("/account-api/admin/users", headers=credential).status_code == 403
    with store.connect() as connection:
        assert (
            connection.execute("SELECT count(*) FROM users WHERE role = 'owner'").fetchone()[0] == 0
        )


def test_role_loss_demotion_and_deleted_replacement(account_service, store):
    """Role loss preserves ownership; demotion lasts until a role-bearing request."""
    client, _, headers = account_service
    first = client.get("/account-api/me", headers=headers()).json()
    second_headers = headers("second", realm_access=OWNER_ROLE)
    second = client.get("/account-api/me", headers=second_headers).json()
    no_role = headers("configured-owner", realm_access={"roles": []})
    assert client.get("/account-api/me", headers=no_role).json()["role"] == "owner"
    path = "/account-api/admin/users/" + first["id"]
    assert (
        client.patch(
            path, headers=second_headers, json={"role": "reader", "status": "active"}
        ).status_code
        == 200
    )
    assert client.get("/account-api/me", headers=no_role).json()["role"] == "reader"
    assert client.get("/account-api/me", headers=headers()).json()["role"] == "owner"
    assert (
        client.patch(
            path, headers=second_headers, json={"role": "reader", "status": "active"}
        ).status_code
        == 200
    )
    assert (
        client.patch(
            "/account-api/admin/users/" + second["id"],
            headers=second_headers,
            json={"role": "reader", "status": "active"},
        ).status_code
        == 409
    )
    with store.connect() as connection:
        delete_account(connection, UUID(first["id"]), request_id=UUID(first["id"]))
    replacement = client.get("/account-api/me", headers=headers()).json()
    assert replacement["id"] != first["id"]
    assert (replacement["role"], replacement["status"]) == ("owner", "active")
    with store.connect() as connection:
        assert (
            connection.execute("SELECT status FROM users WHERE id = %s", (first["id"],)).fetchone()[
                0
            ]
            == "deleted"
        )


def test_owner_replay_has_no_lock_write_or_audit(account_service, store):
    """Concurrent sign-ins grant once and unchanged owner requests avoid admission locks."""
    client, _, headers = account_service
    credential = headers()
    with ThreadPoolExecutor(max_workers=2) as executor:
        responses = list(
            executor.map(lambda _: client.get("/account-api/me", headers=credential), range(2))
        )
    identifiers = {response.json()["id"] for response in responses}
    assert len(identifiers) == 1
    identifier = identifiers.pop()
    with store.connect() as connection:
        before = connection.execute(
            "SELECT xmin::text FROM users WHERE id = %s", (identifier,)
        ).fetchone()
        events = connection.execute(
            "SELECT action, actor_id::text, target_id FROM audit_log"
        ).fetchall()
        assert events == [("account.owner_granted", identifier, identifier)]
        with store.connect() as locked, ThreadPoolExecutor(max_workers=1) as executor:
            locked.execute("SELECT pg_advisory_xact_lock(736872916422)")
            future = executor.submit(client.get, "/account-api/me", headers=credential)
            try:
                assert future.result(timeout=3).status_code == 200
            finally:
                locked.rollback()
        assert (
            connection.execute(
                "SELECT xmin::text FROM users WHERE id = %s", (identifier,)
            ).fetchone()
            == before
        )
        assert (
            connection.execute("SELECT action, actor_id::text, target_id FROM audit_log").fetchall()
            == events
        )
