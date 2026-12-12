# ruff: noqa: PLR2004
"""Signed HTTP pages, stable ordering and unchanged account reads."""

import base64

from tests.cruzeiro.test_account_journey import _invite, _key, _request


def _all_pages(client, headers, path, subject="configured-owner"):
    items = []
    cursor = None
    while True:
        parameters = {"limit": 1}
        if cursor:
            parameters["cursor"] = cursor
        response = client.get(path, headers=headers(subject), params=parameters)
        assert response.status_code == 200, response.text
        result = response.json()
        items.extend(result["items"])
        cursor = result["next_cursor"]
        if cursor is None:
            return items


def test_all_lists_are_bounded_signed_ordered_and_private(account_service, store):
    client, _, headers = account_service
    owner = client.get("/account-api/me", headers=headers()).json()
    _request(client, headers, "first")
    _request(client, headers, "second")
    _invite(client, headers)
    _invite(client, headers)
    _key(client, headers, "configured-owner")
    _key(client, headers, "configured-owner")
    for path in [
        "/account-api/keys",
        "/account-api/admin/access-requests",
        "/account-api/admin/invites",
        "/account-api/admin/users",
        "/account-api/admin/keys",
        "/account-api/admin/audit",
    ]:
        full = client.get(path, headers=headers()).json()
        paged = _all_pages(client, headers, path)
        assert paged == full["items"]
        assert len(paged) >= 2
        assert all("keycloak_subject" not in item for item in paged)
        timestamp = "occurred_at" if path.endswith("audit") else "created_at"
        if not path.endswith("users"):
            order = [(item[timestamp], item["id"]) for item in paged]
            assert order == sorted(order, reverse=path.endswith("audit"))
        cursor = client.get(path, headers=headers(), params={"limit": 1}).json()["next_cursor"]
        raw = bytearray(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
        raw[0] ^= 1
        forged_signature = base64.urlsafe_b64encode(raw).decode().rstrip("=")
        for parameters in [
            {"limit": 1, "cursor": forged_signature},
            {"limit": 2, "cursor": cursor},
            {"limit": 1, "cursor": "!" + cursor},
            {"limit": 1, "cursor": cursor[:-5] + "aaaaa"},
        ]:
            invalid = client.get(path, headers=headers(), params=parameters)
            assert invalid.status_code == 400 and invalid.json()["code"] == "invalid_cursor"
        other_path = (
            "/account-api/admin/users" if path.endswith("audit") else "/account-api/admin/audit"
        )
        invalid = client.get(other_path, headers=headers(), params={"limit": 1, "cursor": cursor})
        assert invalid.status_code == 400
        assert client.get(path, headers=headers(), params={"limit": 10000}).status_code == 200
    invite = _invite(client, headers)
    assert (
        client.post(
            "/account-api/invites/accept",
            headers=headers("other"),
            json={"credential": invite["credential"]},
        ).status_code
        == 204
    )
    own_cursor = client.get("/account-api/keys", headers=headers(), params={"limit": 1}).json()[
        "next_cursor"
    ]
    response = client.get(
        "/account-api/keys", headers=headers("other"), params={"limit": 1, "cursor": own_cursor}
    )
    assert response.status_code == 400 and response.json()["code"] == "invalid_cursor"
    with store.connect() as connection:
        count = connection.execute("SELECT count(*) FROM audit_log").fetchone()
        version = connection.execute(
            "SELECT xmin::text FROM users WHERE id = %s", (owner["id"],)
        ).fetchone()
    for path in [
        "me",
        "keys",
        "admin/users",
        "admin/keys",
        "admin/audit",
        "admin/invites",
        "admin/access-requests",
    ]:
        response = client.get("/account-api/" + path, headers=headers())
        assert response.status_code == 200
        assert response.headers["cache-control"] == "no-store"
        assert not any(header.startswith("access-control-") for header in response.headers)
    with store.connect() as connection:
        assert connection.execute("SELECT count(*) FROM audit_log").fetchone() == count
        assert (
            connection.execute(
                "SELECT xmin::text FROM users WHERE id = %s", (owner["id"],)
            ).fetchone()
            == version
        )


def test_rotation_default_and_maximum_overlap(account_service, store):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    for body, hours in [(None, 24), ({}, 24), ({"overlap_hours": 168}, 168)]:
        issued = _key(client, headers, "configured-owner").json()
        identifier = issued["key"]["id"]
        response = client.post(
            f"/account-api/keys/{identifier}/rotate", headers=headers(), json=body
        )
        assert response.status_code == 201, response.text
        with store.connect() as connection:
            remaining = connection.execute(
                "SELECT EXTRACT(EPOCH FROM expires_at - clock_timestamp()) / 3600 FROM api_keys WHERE id = %s",
                (identifier,),
            ).fetchone()[0]
            assert hours - 0.01 < remaining <= hours
