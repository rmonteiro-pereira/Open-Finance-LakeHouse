# ruff: noqa: PLR2004
"""HTTP refusals for credentials, browser mutations and account privileges."""

import tomllib
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import jwt
import psycopg
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from packaging.requirements import Requirement
from pydantic import ValidationError

from ofl.cruzeiro.config import APISettings
from tests.cruzeiro.realm import token
from tests.cruzeiro.test_account_journey import _invite, _key


def _problem(response, status, code):
    assert response.status_code == status, response.text
    assert response.json()["code"] == code
    assert response.headers["content-type"] == "application/problem+json"
    assert response.json()["request_id"] == response.headers["x-request-id"]
    assert response.headers["cache-control"] == "no-store"
    assert not any(name.startswith("access-control-") for name in response.headers)


def test_identity_failures_before_pool_and_signin(  # noqa: PLR0917
    account_service, realm, signing_key, store, monkeypatch, capsys
):
    client, app, headers = account_service
    verifier, state = realm
    valid = token(signing_key, verifier)
    other_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    claims = jwt.decode(valid, options={"verify_signature": False})
    credentials = [
        "cz_dev_abcdefgh1234_" + "a" * 43,
        token(other_key, verifier),
        token(signing_key, verifier, exp=1),
        token(signing_key, verifier, aud="other"),
        token(signing_key, verifier, typ="ID"),
        token(signing_key, verifier, iss="https://other.test/realm"),
        jwt.encode(claims, "", algorithm="none", headers={"kid": "current"}),
    ]

    @contextmanager
    def forbidden_pool():
        pytest.fail("invalid credentials must be rejected before pool checkout")
        yield

    original = app.state.pool.connection
    monkeypatch.setattr(app.state.pool, "connection", forbidden_pool)
    for credential in credentials:
        _problem(
            client.get("/account-api/me", headers={"Authorization": "Bearer " + credential}),
            401,
            "unauthorized",
        )
        assert credential not in "".join(capsys.readouterr())
    for authorization in [
        [],
        [("authorization", "Bearer " + valid), ("authorization", "Bearer " + valid)],
        [("authorization", valid)],
        [("authorization", "Basic " + valid)],
    ]:
        _problem(client.get("/account-api/me", headers=authorization), 401, "unauthorized")
    monkeypatch.setattr(app.state.pool, "connection", original)
    with store.connect() as connection:
        assert connection.execute("SELECT count(*) FROM users").fetchone()[0] == 0
    app.state.identity_verifier._keys.clear()
    app.state.identity_verifier._last_fetch = float("-inf")
    state["status"] = 503
    _problem(client.get("/account-api/me", headers=headers()), 503, "identity_keys_unavailable")
    assert "person@example.test" not in "".join(capsys.readouterr())
    assert (
        client.get("/api/v1/status", headers={"Authorization": "Bearer " + valid}).status_code
        == 401
    )


@pytest.mark.parametrize(
    "method,path,body",
    [
        ("POST", "/account-api/access-requests", {"reason": "Data"}),
        (
            "PATCH",
            "/account-api/admin/users/" + str(uuid4()),
            {"role": "reader", "status": "active"},
        ),
        ("DELETE", "/account-api/me", None),
    ],
)
def test_mutations_require_exact_single_origin(account_service, method, path, body):
    client, _, headers = account_service
    client.headers.pop("origin")
    for origin in [None, "https://foreign.test", "https://cruzeiro.example.test/", "null"]:
        supplied = headers()
        if origin is not None:
            supplied["Origin"] = origin
        _problem(client.request(method, path, headers=supplied, json=body), 403, "origin_refused")
    duplicate = list(headers().items()) + [("origin", "https://cruzeiro.example.test")] * 2
    _problem(client.request(method, path, headers=duplicate, json=body), 403, "origin_refused")


def test_json_size_unknown_fields_and_framework_errors(account_service):
    client, _, headers = account_service
    path = "/account-api/access-requests"
    for content_type in [None, "text/plain", "application/x-www-form-urlencoded"]:
        supplied = headers()
        if content_type:
            supplied["Content-Type"] = content_type
        _problem(
            client.post(path, headers=supplied, content=b'{"reason":"Data"}'), 415, "json_required"
        )
    _problem(
        client.post(path, headers=headers(), json={"reason": "a" * 16384}), 413, "body_too_large"
    )
    _problem(
        client.post(
            path,
            headers=headers(),
            content=b"{",
        ),
        415,
        "json_required",
    )
    _problem(
        client.post(path, headers=headers() | {"Content-Type": "application/json"}, content=b"{"),
        400,
        "invalid_request",
    )
    for method, url, body in [
        ("post", path, {"reason": "Data", "unknown": True}),
        ("post", "/account-api/keys", {"name": "Key", "scopes": ["catalog:read"], "extra": True}),
        ("post", "/account-api/keys/missing/rotate", {"overlap_hours": 169}),
        ("post", "/account-api/keys/missing/rotate", {"overlap_hours": -1}),
        ("post", "/account-api/keys/missing/rotate", {"overlap_hours": "24"}),
        ("post", "/account-api/keys/missing/rotate", {"extra": True}),
        ("post", "/account-api/admin/invites", {"role": "member", "extra": True}),
        ("post", "/account-api/invites/accept", {"credential": "secret", "extra": True}),
        ("post", f"/account-api/admin/access-requests/{uuid4()}/approve", {"role": "owner"}),
        ("post", f"/account-api/admin/access-requests/{uuid4()}/refuse", {"reason": "secret"}),
        (
            "patch",
            f"/account-api/admin/users/{uuid4()}",
            {"role": "reader", "status": "active", "extra": True},
        ),
        (
            "patch",
            "/account-api/admin/keys/missing",
            {"requests_per_minute": 1, "requests_per_day": 1, "files_per_hour": 1, "extra": True},
        ),
        ("delete", "/account-api/me", {"extra": True}),
    ]:
        _problem(client.request(method, url, headers=headers(), json=body), 400, "invalid_request")
    _problem(client.get("/account-api/keys?limit=10001", headers=headers()), 400, "invalid_request")
    _problem(client.get("/account-api/missing", headers=headers()), 404, "not_found")
    _problem(client.put("/account-api/me", headers=headers()), 405, "method_not_allowed")
    assert (
        client.options("/account-api/me", headers={"Origin": "https://foreign.test"}).status_code
        == 405
    )
    schema = client.get("/api/openapi.json").json()
    assert all(path.startswith("/api/v1/") for path in schema["paths"])


@pytest.mark.parametrize(
    "status,role",
    [("pending", "reader"), ("refused", "reader"), ("suspended", "member"), ("active", "reader")],
)
def test_status_privileges_and_self_service(account_service, store, status, role):
    client, _, headers = account_service
    owner = client.get("/account-api/me", headers=headers()).json()
    account = client.get("/account-api/me", headers=headers("subject")).json()
    with store.connect(migration=True) as connection:
        connection.execute(
            "UPDATE users SET status = %s, role = %s WHERE id = %s", (status, role, account["id"])
        )
    assert client.get("/account-api/me", headers=headers("subject")).json()["status"] == status
    for method, path, body in [
        ("get", "/account-api/keys", None),
        ("post", "/account-api/keys", {"name": "Key", "scopes": ["catalog:read"]}),
        ("post", "/account-api/keys/anything/rotate", {}),
        ("delete", "/account-api/keys/anything", None),
    ]:
        _problem(
            client.request(method, path, headers=headers("subject"), json=body), 403, "not_admitted"
        )
    for path in ["access-requests", "invites", "users", "keys", "audit"]:
        _problem(
            client.get("/account-api/admin/" + path, headers=headers("subject")),
            403,
            "owner_required",
        )
    for method, path, body in [
        ("post", f"/account-api/admin/access-requests/{uuid4()}/approve", {}),
        ("post", f"/account-api/admin/access-requests/{uuid4()}/refuse", {}),
        ("post", "/account-api/admin/invites", {"role": "member"}),
        ("delete", f"/account-api/admin/invites/{uuid4()}", None),
        (
            "patch",
            f"/account-api/admin/users/{owner['id']}",
            {"role": "reader", "status": "active"},
        ),
        (
            "patch",
            "/account-api/admin/keys/missing",
            {"requests_per_minute": 1, "requests_per_day": 1, "files_per_hour": 1},
        ),
        ("delete", "/account-api/admin/keys/missing", None),
    ]:
        _problem(
            client.request(method, path, headers=headers("subject"), json=body),
            403,
            "owner_required",
        )
    expected = 403 if status in {"active", "suspended"} else 201
    assert (
        client.post(
            "/account-api/access-requests", headers=headers("subject"), json={"reason": "Data"}
        ).status_code
        == expected
    )
    invitation = _invite(client, headers)
    expected = 403 if status == "suspended" else 204
    assert (
        client.post(
            "/account-api/invites/accept",
            headers=headers("subject"),
            json={"credential": invitation["credential"]},
        ).status_code
        == expected
    )
    assert client.delete("/account-api/me", headers=headers("subject")).status_code == 204


def test_member_owner_suspension_limits_and_last_owner(account_service):
    client, _, headers = account_service
    owner = client.get("/account-api/me", headers=headers()).json()
    _problem(client.delete("/account-api/me", headers=headers()), 409, "last_owner")
    _problem(
        client.patch(
            f"/account-api/admin/users/{owner['id']}",
            headers=headers(),
            json={"role": "member", "status": "active"},
        ),
        409,
        "last_owner",
    )
    invitation = _invite(client, headers)
    assert (
        client.post(
            "/account-api/invites/accept",
            headers=headers("member"),
            json={"credential": invitation["credential"]},
        ).status_code
        == 204
    )
    member = client.get("/account-api/me", headers=headers("member")).json()
    for _ in range(10):
        issued = _key(client, headers, "member")
    _problem(
        client.post(
            "/account-api/keys",
            headers=headers("member"),
            json={"name": "Eleven", "scopes": ["catalog:read"]},
        ),
        409,
        "conflict",
    )
    assert (
        client.get(
            "/account-api/me", headers={"Authorization": "Bearer " + issued.json()["credential"]}
        ).status_code
        == 401
    )
    for subject, role in [("member", "member"), ("configured-owner", "owner")]:
        identifier = member["id"] if role == "member" else owner["id"]
        if role == "owner":
            assert (
                client.patch(
                    f"/account-api/admin/users/{member['id']}",
                    headers=headers(),
                    json={"role": "owner", "status": "active"},
                ).status_code
                == 200
            )
        actor = "configured-owner" if role == "member" else "member"
        assert (
            client.patch(
                f"/account-api/admin/users/{identifier}",
                headers=headers(actor),
                json={"role": role, "status": "suspended"},
            ).status_code
            == 200
        )
        _problem(
            client.get("/account-api/keys", headers=headers(subject, realm_access={"roles": []})),
            403,
            "not_admitted",
        )
        _problem(
            client.get(
                "/account-api/admin/users", headers=headers(subject, realm_access={"roles": []})
            ),
            403,
            "owner_required",
        )
        if role == "member":
            assert (
                client.patch(
                    f"/account-api/admin/users/{member['id']}",
                    headers=headers(),
                    json={"role": "member", "status": "active"},
                ).status_code
                == 200
            )


def test_database_errors_and_audit_failure_are_sanitized(
    account_service, store, monkeypatch, capsys
):
    client, app, headers = account_service
    owner = client.get("/account-api/me", headers=headers()).json()

    @contextmanager
    def unavailable_pool():
        raise psycopg.OperationalError("credential secret@example.test private reason")
        yield

    with monkeypatch.context() as patch:
        patch.setattr(app.state.pool, "connection", unavailable_pool)
        _problem(client.get("/account-api/me", headers=headers()), 503, "database_unavailable")
    with store.connect(migration=True) as connection:
        connection.execute("REVOKE INSERT ON audit_log FROM " + store.serving_role)
    _problem(
        client.post("/account-api/admin/invites", headers=headers(), json={"role": "member"}),
        503,
        "database_unavailable",
    )
    with store.connect() as connection:
        assert connection.execute("SELECT count(*) FROM invites").fetchone()[0] == 0
        assert (
            connection.execute(
                "SELECT count(*) FROM users WHERE id = %s", (owner["id"],)
            ).fetchone()[0]
            == 1
        )
    printed = "".join(capsys.readouterr())
    assert "cruzeiro_database_unavailable" in printed
    assert "OperationalError" in printed
    for phrase in ["credential secret@example.test", "private reason"]:
        assert phrase not in printed


@pytest.mark.parametrize(
    "changes",
    [
        {"public_origin": "http://remote.example"},
        {"public_origin": "https://example.test/path"},
        {"public_origin": "https://example.test/"},
        {"issuer": None},
        {"jwks_url": None},
    ],
)
def test_account_settings_require_complete_safe_configuration(changes):
    values = {
        "key_pepper": "p" * 32,
        "snapshot_url": "http://localhost/",
        "issuer": "https://realm.test/cruzeiro",
        "jwks_url": "https://realm.test/certs",
        "public_origin": "https://example.test",
    }
    with pytest.raises(ValidationError):
        APISettings(**(values | changes))


def test_unknown_key_outage_keeps_young_known_token_working(account_service, realm, signing_key):
    client, app, headers = account_service
    verifier, state = realm
    assert client.get("/account-api/me", headers=headers()).status_code == 200
    current = app.state.identity_verifier
    current._last_fetch -= 61
    claims = jwt.decode(token(signing_key, verifier), options={"verify_signature": False})
    unknown = jwt.encode(claims, signing_key, algorithm="RS256", headers={"kid": "unknown"})
    state["status"] = 503
    _problem(
        client.get("/account-api/me", headers={"Authorization": "Bearer " + unknown}),
        503,
        "identity_keys_unavailable",
    )
    assert client.get("/account-api/me", headers=headers()).status_code == 200
    current._keys_fetched_at -= 3601
    _problem(client.get("/account-api/me", headers=headers()), 503, "identity_keys_unavailable")


def test_token_network_read_precedes_database_transaction(account_service, monkeypatch):
    from ofl.cruzeiro import identity  # noqa: PLC0415

    client, app, headers = account_service
    checked_out = []
    original_connection = app.state.pool.connection
    original_fetch = identity._fetch_keys

    @contextmanager
    def tracked_connection():
        checked_out.append(True)
        try:
            with original_connection() as connection:
                yield connection
        finally:
            checked_out.pop()

    def fetch(url):
        assert not checked_out
        return original_fetch(url)

    monkeypatch.setattr(app.state.pool, "connection", tracked_connection)
    monkeypatch.setattr(identity, "_fetch_keys", fetch)
    assert client.get("/account-api/me", headers=headers()).status_code == 200


def test_owner_own_key_routes_do_not_revoke_another_holder(account_service):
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
    issued = _key(client, headers, "holder").json()
    identifier = issued["key"]["id"]
    _problem(client.delete(f"/account-api/keys/{identifier}", headers=headers()), 404, "not_found")
    _problem(
        client.post(f"/account-api/keys/{identifier}/rotate", headers=headers(), json={}),
        404,
        "not_found",
    )
    listed = client.get("/account-api/keys", headers=headers("holder")).json()["items"]
    assert listed[0]["revoked_at"] is None


def test_failed_commit_is_never_answered_as_success(account_service, store):
    configuration = tomllib.loads(
        (Path(__file__).resolve().parents[2] / "pyproject.toml").read_text()
    )
    dependencies = configuration["project"]["optional-dependencies"]["cruzeiro"]
    fastapi = next(Requirement(value) for value in dependencies if value.startswith("fastapi"))
    assert "0.115.12" in fastapi.specifier
    assert "0.118.0" not in fastapi.specifier
    client, _, headers = account_service
    assert client.get("/account-api/me", headers=headers()).status_code == 200
    with store.connect(migration=True) as connection:
        connection.execute(
            "CREATE FUNCTION refuse_commit() RETURNS trigger LANGUAGE plpgsql AS "
            "$$ BEGIN RAISE EXCEPTION 'refused at commit'; END; $$"
        )
        connection.execute(
            "CREATE CONSTRAINT TRIGGER refuse_commit AFTER INSERT ON invites "
            "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_commit()"
        )
    response = client.post("/account-api/admin/invites", headers=headers(), json={"role": "member"})
    _problem(response, 503, "database_unavailable")
    assert "credential" not in response.text
    with store.connect() as connection:
        assert connection.execute("SELECT count(*) FROM invites").fetchone()[0] == 0
