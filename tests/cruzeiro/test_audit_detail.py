# ruff: noqa: PLR2004
"""The audit reply says who an approval was for and what an account change changed."""


def _audit(client, headers):
    response = client.get("/account-api/admin/audit", headers=headers())
    assert response.status_code == 200, response.text
    return response.json()["items"]


def _actions(items, action):
    return [item for item in items if item["action"] == action]


def _admitted(client, headers, subject):
    person = client.get("/account-api/me", headers=headers(subject)).json()
    request = client.post(
        "/account-api/access-requests", headers=headers(subject), json={"reason": "Data analysis"}
    )
    assert request.status_code == 201, request.text
    decision = client.post(
        f"/account-api/admin/access-requests/{request.json()['id']}/approve",
        headers=headers(),
        json={},
    )
    assert decision.status_code == 204, decision.text
    return person["id"]


def test_approval_records_the_applicant_and_the_role_granted(account_service):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    applicant = _admitted(client, headers, "applicant")
    (event,) = _actions(_audit(client, headers), "request.approved")
    assert event["detail"] == {"applicant_id": applicant, "role": "member"}


def test_refusal_records_the_applicant_without_a_role(account_service):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    applicant = client.get("/account-api/me", headers=headers("refused")).json()["id"]
    request = client.post(
        "/account-api/access-requests", headers=headers("refused"), json={"reason": "Data"}
    )
    refusal = client.post(
        f"/account-api/admin/access-requests/{request.json()['id']}/refuse",
        headers=headers(),
        json={},
    )
    assert refusal.status_code == 204, refusal.text
    (event,) = _actions(_audit(client, headers), "request.refused")
    assert event["detail"] == {"applicant_id": applicant}


def test_account_changes_record_role_and_status_before_and_after(account_service):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    person = _admitted(client, headers, "member")

    def change(role, status):
        response = client.patch(
            f"/account-api/admin/users/{person}",
            headers=headers(),
            json={"role": role, "status": status},
        )
        assert response.status_code == 200, response.text

    change("member", "suspended")
    change("member", "active")
    change("owner", "active")
    events = _actions(_audit(client, headers), "account.change")
    # Newest first.
    assert [event["detail"] for event in events] == [
        {"role_from": "member", "role_to": "owner", "status_from": "active", "status_to": "active"},
        {
            "role_from": "member",
            "role_to": "member",
            "status_from": "suspended",
            "status_to": "active",
        },
        {
            "role_from": "member",
            "role_to": "member",
            "status_from": "active",
            "status_to": "suspended",
        },
    ]


def test_other_events_and_older_rows_have_no_detail(account_service, store):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    _admitted(client, headers, "member")
    request_created = _actions(_audit(client, headers), "request.create")
    assert request_created and request_created[0]["detail"] is None
    # Rows written before the detail existed have none; the serving role cannot edit history, the migration role can.
    with store.connect(migration=True) as connection:
        connection.execute("UPDATE audit_log SET detail = NULL")
    approved = _actions(_audit(client, headers), "request.approved")
    assert approved[0]["detail"] is None


def test_detail_holds_no_names_or_addresses(account_service):
    client, _, headers = account_service
    client.get("/account-api/me", headers=headers())
    _admitted(client, headers, "member")
    text = str([item["detail"] for item in _audit(client, headers)])
    assert "@" not in text
