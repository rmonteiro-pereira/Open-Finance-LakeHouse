# ruff: noqa: PLR2004
"""HTTP account admission, one-time credentials and isolated ownership on PostgreSQL."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from threading import Barrier
from uuid import uuid4


def _request(client, headers, subject, reason="Data analysis"):
    response = client.post(
        "/account-api/access-requests", headers=headers(subject), json={"reason": reason}
    )
    assert response.status_code == 201, response.text
    return response.json()["id"]


def _invite(client, headers, **fields):
    response = client.post("/account-api/admin/invites", headers=headers(), json=fields)
    assert response.status_code == 201, response.text
    return response.json()


def _key(client, headers, subject):
    response = client.post(
        "/account-api/keys",
        headers=headers(subject),
        json={"name": "Analysis", "scopes": ["catalog:read"], "validity_days": 90},
    )
    assert response.status_code == 201, response.text
    return response


def test_two_people_and_owner_journey(account_service, store, capsys):
    client, app, headers = account_service
    owner = client.get("/account-api/me", headers=headers()).json()
    first = client.get("/account-api/me", headers=headers("first")).json()
    assert set(first) == {"id", "name", "email", "role", "status"}
    assert first["status"] == "pending" and owner["role"] == "owner"
    request_id = _request(client, headers, "first")
    waiting = client.get("/account-api/me", headers=headers("first")).json()["access_request"]
    assert waiting.pop("requested_at")
    assert waiting == {"state": "pending", "can_request_at": None}
    pending = client.get("/account-api/admin/access-requests", headers=headers()).json()["items"]
    assert [item["id"] for item in pending] == [request_id]
    decision = client.post(
        f"/account-api/admin/access-requests/{request_id}/approve",
        headers=headers(),
        json={},
    )
    assert decision.status_code == 204, decision.text
    issued = _key(client, headers, "first")
    key = issued.json()
    invitation = _invite(client, headers, email="second@example.test")
    accepted = client.post(
        "/account-api/invites/accept",
        headers=headers("second"),
        json={"credential": invitation["credential"]},
    )
    assert accepted.status_code == 204, accepted.text
    assert (
        client.post(
            "/account-api/invites/accept",
            headers=headers("second"),
            json={"credential": invitation["credential"]},
        ).status_code
        == 404
    )
    assert client.get("/account-api/keys", headers=headers("second")).json()["items"] == []
    for path in [
        f"/account-api/keys/{key['key']['id']}/rotate",
        f"/account-api/keys/{key['key']['id']}",
    ]:
        response = (
            client.post(path, headers=headers("second"), json={})
            if path.endswith("rotate")
            else client.delete(path, headers=headers("second"))
        )
        assert response.status_code == 404
    rotated = client.post(
        f"/account-api/keys/{key['key']['id']}/rotate",
        headers=headers("first"),
        json={"overlap_hours": 0},
    )
    assert rotated.status_code == 201, rotated.text
    assert rotated.json()["credential"] != key["credential"]
    limits = {"requests_per_minute": 70, "requests_per_day": 11000, "files_per_hour": 40}
    new_id = rotated.json()["key"]["id"]
    assert (
        client.patch(
            f"/account-api/admin/keys/{new_id}", headers=headers(), json=limits
        ).status_code
        == 200
    )
    held = client.get("/account-api/admin/keys", headers=headers()).json()["items"]
    assert next(item for item in held if item["id"] == new_id)["requests_per_minute"] == 70
    metadata = client.get("/account-api/keys", headers=headers("first"))
    assert all(
        "credential" not in item and "secret_hash" not in item for item in metadata.json()["items"]
    )
    assert (
        invitation["credential"]
        not in client.get("/account-api/admin/invites", headers=headers()).text
    )
    assert client.delete(f"/account-api/admin/keys/{new_id}", headers=headers()).status_code == 204
    second_key = _key(client, headers, "second").json()
    assert (
        client.delete(
            f"/account-api/keys/{second_key['key']['id']}", headers=headers("second")
        ).status_code
        == 204
    )
    unused_invite = _invite(client, headers)
    assert (
        client.delete(
            f"/account-api/admin/invites/{unused_invite['invite']['id']}", headers=headers()
        ).status_code
        == 204
    )
    assert client.delete("/account-api/me", headers=headers("first")).status_code == 204
    with store.connect() as connection:
        audit_ids = connection.execute(
            "SELECT request_id FROM audit_log WHERE action = 'key.create' AND target_id = %s",
            (key["key"]["id"],),
        ).fetchall()
        assert [str(row[0]) for row in audit_ids] == [issued.headers["x-request-id"]]
        row = connection.execute(
            "SELECT name, email, status FROM users WHERE id = %s", (first["id"],)
        ).fetchone()
        assert row == ("", "", "deleted")
    audit = client.get("/account-api/admin/audit", headers=headers())
    printed = "".join(capsys.readouterr())
    for secret in [key["credential"], invitation["credential"], rotated.json()["credential"]]:
        assert secret not in audit.text and secret not in printed
    assert "first@example.test" not in printed and "Data analysis" not in printed
    assert app.state.pool.get_stats()["pool_available"] > 0


def test_refusal_cooldown_and_invite_reentry(account_service):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    invitation = _invite(client, headers)
    for path, body in [
        ("/account-api/access-requests", {"reason": "Data"}),
        ("/account-api/invites/accept", {"credential": invitation["credential"]}),
    ]:
        denied = client.post(path, headers=headers("unverified", email_verified=False), json=body)
        assert denied.status_code == 403 and denied.json()["code"] == "not_admitted"
    identifier = _request(client, headers, "refused")
    assert (
        client.post(
            f"/account-api/admin/access-requests/{identifier}/refuse", headers=headers(), json={}
        ).status_code
        == 204
    )
    result = client.get("/account-api/me", headers=headers("refused")).json()
    assert result["status"] == "refused"
    assert result["access_request"]["state"] == "refused"
    assert result["access_request"]["can_request_at"]
    assert (
        client.post(
            "/account-api/access-requests", headers=headers("refused"), json={"reason": "Again"}
        ).status_code
        == 409
    )
    invitation = _invite(client, headers)
    assert (
        client.post(
            "/account-api/invites/accept",
            headers=headers("refused"),
            json={"credential": invitation["credential"]},
        ).status_code
        == 204
    )
    assert client.get("/account-api/me", headers=headers("refused")).json()["status"] == "active"


def test_simultaneous_http_approvals_settle_once(account_service, store):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    identifier = _request(client, headers, "racer")
    barrier = Barrier(2)

    def approve():
        barrier.wait(timeout=5)
        return client.post(
            f"/account-api/admin/access-requests/{identifier}/approve", headers=headers(), json={}
        )

    with ThreadPoolExecutor(max_workers=2) as workers:
        results = [workers.submit(approve) for _ in range(2)]
        responses = [result.result(timeout=10) for result in results]
    assert sorted(response.status_code for response in responses) == [204, 409]
    winner = next(response for response in responses if response.status_code == 204)
    with store.connect() as connection:
        rows = connection.execute(
            "SELECT request_id FROM audit_log WHERE target_id = %s AND action = 'request.approved'",
            (identifier,),
        ).fetchall()
        assert [str(row[0]) for row in rows] == [winner.headers["x-request-id"]]


def test_pending_conflicts_and_missing_objects(account_service):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    _request(client, headers, "pending")
    assert (
        client.post(
            "/account-api/access-requests", headers=headers("pending"), json={"reason": "Again"}
        ).status_code
        == 409
    )
    for method, path, body in [
        ("post", f"/account-api/admin/access-requests/{uuid4()}/approve", {}),
        ("patch", f"/account-api/admin/users/{uuid4()}", {"role": "member", "status": "active"}),
        ("delete", f"/account-api/admin/invites/{uuid4()}", None),
        ("delete", "/account-api/admin/keys/missing", None),
        (
            "patch",
            "/account-api/admin/keys/missing",
            {"requests_per_minute": 1, "requests_per_day": 1, "files_per_hour": 1},
        ),
    ]:
        response = client.request(method, path, headers=headers(), json=body)
        assert response.status_code == 404, response.text


def test_me_carries_the_request_date_of_a_waiting_applicant(account_service):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    assert (
        "access_request" not in client.get("/account-api/me", headers=headers("applicant")).json()
    )
    request = client.post(
        "/account-api/access-requests", headers=headers("applicant"), json={"reason": "Data"}
    )
    assert request.status_code == 201, request.text
    waiting = client.get("/account-api/me", headers=headers("applicant")).json()["access_request"]
    assert waiting["state"] == "pending"
    assert waiting["can_request_at"] is None
    assert datetime.fromisoformat(waiting["requested_at"])


def test_me_keeps_the_request_date_after_a_refusal(account_service):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    request = client.post(
        "/account-api/access-requests", headers=headers("applicant"), json={"reason": "Data"}
    )
    refusal = client.post(
        f"/account-api/admin/access-requests/{request.json()['id']}/refuse",
        headers=headers(),
        json={},
    )
    assert refusal.status_code == 204, refusal.text
    refused = client.get("/account-api/me", headers=headers("applicant")).json()["access_request"]
    assert refused["state"] == "refused"
    assert refused["can_request_at"]
    assert datetime.fromisoformat(refused["requested_at"])
