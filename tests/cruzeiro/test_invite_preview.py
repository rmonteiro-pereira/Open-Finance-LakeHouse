# ruff: noqa: PLR2004
"""The public invitation preview the holder of an invitation link may read before signing in."""

import re


def _invite(client, headers, **fields):
    response = client.post("/account-api/admin/invites", headers=headers(), json=fields)
    assert response.status_code == 201, response.text
    return response.json()


PREVIEW = "/api/v1/invites/preview"


def _preview(client, credential):
    """Ask as a visitor: no Authorization header, the secret only in the body."""
    return client.post(PREVIEW, json={"credential": credential})


def _same_bytes(response):
    """The response bytes with the per-request identifier masked, the only part that may differ."""
    return response.status_code, re.sub(
        rb'"request_id":"[^"]*"', b'"request_id":"-"', response.content
    )


def _suspended_creator_invite(client, headers):
    """An invitation issued by a second owner who was suspended afterwards."""
    first = _invite(client, headers)
    accepted = client.post(
        "/account-api/invites/accept",
        headers=headers("second-owner"),
        json={"credential": first["credential"]},
    )
    assert accepted.status_code == 204, accepted.text
    second_owner = client.get("/account-api/me", headers=headers("second-owner")).json()["id"]
    promoted = client.patch(
        f"/account-api/admin/users/{second_owner}",
        headers=headers(),
        json={"role": "owner", "status": "active"},
    )
    assert promoted.status_code == 200, promoted.text
    issued = client.post("/account-api/admin/invites", headers=headers("second-owner"), json={})
    assert issued.status_code == 201, issued.text
    suspended = client.patch(
        f"/account-api/admin/users/{second_owner}",
        headers=headers(),
        json={"role": "owner", "status": "suspended"},
    )
    assert suspended.status_code == 200, suspended.text
    return issued.json()


def test_a_valid_invitation_previews_its_inviter_role_and_expiry_without_being_used(
    account_service,
):
    client, _, headers = account_service
    owner = client.get("/account-api/me", headers=headers()).json()
    issued = _invite(client, headers)
    preview = _preview(client, issued["credential"])
    assert preview.status_code == 200, preview.text
    body = preview.json()
    assert set(body) == {"inviter_name", "role", "expires_at"}
    assert body["inviter_name"] == owner["name"]
    assert body["role"] == "member"
    assert body["expires_at"].startswith(issued["invite"]["expires_at"][:16])
    again = _preview(client, issued["credential"])
    assert again.status_code == 200
    accepted = client.post(
        "/account-api/invites/accept",
        headers=headers("invitee"),
        json={"credential": issued["credential"]},
    )
    assert accepted.status_code == 204, accepted.text


def test_a_used_invitation_previews_as_unavailable(account_service):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    issued = _invite(client, headers)
    accepted = client.post(
        "/account-api/invites/accept",
        headers=headers("first"),
        json={"credential": issued["credential"]},
    )
    assert accepted.status_code == 204, accepted.text
    refused = _preview(client, issued["credential"])
    assert refused.status_code == 404
    assert refused.json()["code"] == "not_found"


def test_every_unavailable_or_malformed_credential_gets_the_identical_answer(
    account_service, store
):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    revoked = _invite(client, headers)
    removal = client.delete(
        f"/account-api/admin/invites/{revoked['invite']['id']}", headers=headers()
    )
    assert removal.status_code == 204, removal.text
    expired = _invite(client, headers)
    with store.connect(migration=True) as connection:
        # An issued invitation is immutable for the serving role; the migration role ages it the way time would.
        connection.execute("ALTER TABLE invites DISABLE TRIGGER invite_single_use")
        connection.execute(
            "UPDATE invites SET created_at = now() - interval '8 days', "
            "expires_at = now() - interval '2 days' WHERE id = %s",
            (expired["invite"]["id"],),
        )
        connection.execute("ALTER TABLE invites ENABLE TRIGGER invite_single_use")
    used = _invite(client, headers)
    accepted = client.post(
        "/account-api/invites/accept",
        headers=headers("first"),
        json={"credential": used["credential"]},
    )
    assert accepted.status_code == 204, accepted.text
    orphaned = _suspended_creator_invite(client, headers)
    well_formed_unknown = "A" * 43
    unusable = [
        revoked["credential"],
        expired["credential"],
        used["credential"],
        orphaned["credential"],
        well_formed_unknown,
    ]
    malformed = [
        {"credential": ""},
        {"credential": "short"},
        {"credential": "A" * 44},
        {"credential": "A" * 42 + "!"},
        {"credential": "A" * 42 + " "},
        {"credential": 12345},
        {"credential": None},
        {},
        {"other": "A" * 43},
        {"credential": "A" * 43, "extra": True},
        ["A" * 43],
        "A" * 43,
    ]
    answers = [_preview(client, credential) for credential in unusable]
    answers += [client.post(PREVIEW, json=body) for body in malformed]
    answers.append(
        client.post(PREVIEW, content=b"not json", headers={"Content-Type": "application/json"})
    )
    answers.append(client.post(PREVIEW, content=b"", headers={"Content-Type": "application/json"}))
    answers.append(
        client.post(
            PREVIEW,
            content=b'{"credential": "' + b"A" * 43 + b'"}',
            headers={"Content-Type": "text/plain"},
        )
    )
    answers.append(client.post(PREVIEW))
    assert {_same_bytes(answer) for answer in answers} == {_same_bytes(answers[0])}
    status, content = _same_bytes(answers[0])
    assert status == 404
    assert b'"code":"not_found"' in content


def test_a_bound_invitation_previews_for_a_visitor_and_accept_still_checks_the_address(
    account_service,
):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    bound = _invite(client, headers, email="someone-else@example.test")
    assert _preview(client, bound["credential"]).status_code == 200
    accepted = client.post(
        "/account-api/invites/accept",
        headers=headers("invitee"),
        json={"credential": bound["credential"]},
    )
    assert accepted.status_code == 404


def test_the_preview_needs_no_sign_in_and_never_puts_the_secret_in_the_address(account_service):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    issued = _invite(client, headers)
    assert "Authorization" not in client.headers
    assert _preview(client, issued["credential"]).status_code == 200
    assert (
        client.post(
            "/account-api/invites/preview",
            headers=headers("x"),
            json={"credential": issued["credential"]},
        ).status_code
        == 404
    )
    in_the_address = client.get(f"{PREVIEW}?credential={issued['credential']}")
    assert in_the_address.status_code in {404, 405}
    assert _preview(client, issued["credential"]).headers["Cache-Control"] == "no-store"


def test_a_preview_leaves_the_invitation_unused_and_writes_no_audit_row(account_service, store):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    issued = _invite(client, headers)
    with store.connect(migration=True) as connection:
        audit_rows_before = connection.execute(
            "SELECT count(*) FROM audit_log WHERE action LIKE 'invite.%'"
        ).fetchone()[0]
    assert _preview(client, issued["credential"]).status_code == 200
    with store.connect(migration=True) as connection:
        used_at = connection.execute(
            "SELECT used_at FROM invites WHERE id = %s", (issued["invite"]["id"],)
        ).fetchone()[0]
        audit_rows_after = connection.execute(
            "SELECT count(*) FROM audit_log WHERE action LIKE 'invite.%'"
        ).fetchone()[0]
    assert used_at is None
    assert audit_rows_after == audit_rows_before
