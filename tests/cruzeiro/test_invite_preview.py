# ruff: noqa: PLR2004
"""The invitation preview an invitee may read before accepting."""


def _invite(client, headers, **fields):
    response = client.post("/account-api/admin/invites", headers=headers(), json=fields)
    assert response.status_code == 201, response.text
    return response.json()


def _preview(client, headers, subject, credential):
    return client.post(
        "/account-api/invites/preview", headers=headers(subject), json={"credential": credential}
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
    preview = _preview(client, headers, "invitee", issued["credential"])
    assert preview.status_code == 200, preview.text
    body = preview.json()
    assert set(body) == {"inviter_name", "role", "expires_at"}
    assert body["inviter_name"] == owner["name"]
    assert body["role"] == "member"
    assert body["expires_at"].startswith(issued["invite"]["expires_at"][:16])
    again = _preview(client, headers, "invitee", issued["credential"])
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
    refused = _preview(client, headers, "second", issued["credential"])
    assert refused.status_code == 404
    assert refused.json()["code"] == "not_found"


def test_revoked_expired_unknown_and_other_address_invitations_answer_the_same_404(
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
    bound = _invite(client, headers, email="someone-else@example.test")
    orphaned = _suspended_creator_invite(client, headers)
    attempts = [
        revoked["credential"],
        expired["credential"],
        "a-secret-that-was-never-issued",
        bound["credential"],
        orphaned["credential"],
    ]
    answers = [_preview(client, headers, "invitee", credential) for credential in attempts]
    assert {answer.status_code for answer in answers} == {404}
    assert len({answer.json()["detail"] for answer in answers}) == 1
    assert all(answer.json()["code"] == "not_found" for answer in answers)


def test_preview_needs_a_signed_in_person_and_never_puts_the_secret_in_the_address(
    account_service,
):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    issued = _invite(client, headers)
    anonymous = client.post(
        "/account-api/invites/preview", json={"credential": issued["credential"]}
    )
    assert anonymous.status_code == 401
    in_the_address = client.get(
        f"/account-api/invites/preview?credential={issued['credential']}", headers=headers("x")
    )
    assert in_the_address.status_code in {404, 405}


def test_a_preview_leaves_the_invitation_unused_and_writes_no_audit_row(account_service, store):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    issued = _invite(client, headers)
    with store.connect(migration=True) as connection:
        audit_rows_before = connection.execute(
            "SELECT count(*) FROM audit_log WHERE action LIKE 'invite.%'"
        ).fetchone()[0]
    assert _preview(client, headers, "invitee", issued["credential"]).status_code == 200
    with store.connect(migration=True) as connection:
        used_at = connection.execute(
            "SELECT used_at FROM invites WHERE id = %s", (issued["invite"]["id"],)
        ).fetchone()[0]
        audit_rows_after = connection.execute(
            "SELECT count(*) FROM audit_log WHERE action LIKE 'invite.%'"
        ).fetchone()[0]
    assert used_at is None
    assert audit_rows_after == audit_rows_before
