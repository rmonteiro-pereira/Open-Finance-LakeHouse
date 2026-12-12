# ruff: noqa: PLR2004
"""Real signed tokens and bounded local realm HTTP responses."""

import json
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from pydantic import ValidationError

from ofl.cruzeiro.config import IdentitySettings
from ofl.cruzeiro.identity import IdentityKeysUnavailable, IdentityVerifier, InvalidIdentity


@pytest.fixture(scope="module")
def signing_key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture
def realm(signing_key):
    public = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(signing_key.public_key()))
    public.update(kid="current", use="sig", alg="RS256")
    state = {"keys": [public], "calls": 0, "status": 200, "body": None, "length": None}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            state["calls"] += 1
            body = (
                state["body"]
                if state["body"] is not None
                else json.dumps({"keys": state["keys"]}).encode()
            )
            self.send_response(state["status"])
            self.send_header(
                "Content-Length", str(state["length"] if state["length"] is not None else len(body))
            )
            self.send_header("Location", "/redirect-target")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    issuer = f"http://127.0.0.1:{server.server_port}/realms/cruzeiro"
    verifier = IdentityVerifier(issuer, issuer + "/protocol/openid-connect/certs")
    try:
        yield verifier, state
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def token(signing_key, verifier, **overrides):
    """Sign representative valid claims with explicit per-case replacements."""
    now = int(datetime.now(UTC).timestamp())
    claims = {
        "iss": verifier.issuer,
        "aud": "cruzeiro",
        "typ": "Bearer",
        "azp": "cruzeiro",
        "exp": now + 300,
        "iat": now,
        "sub": "person",
        "email": "person@example.test",
        "email_verified": True,
        "name": "Person",
        "private": "not returned",
    }
    claims.update(overrides)
    return jwt.encode(
        {key: value for key, value in claims.items() if value is not None},
        signing_key,
        algorithm="RS256",
        headers={"kid": "current"},
    )


def test_verified_identity_only_and_leeway(realm, signing_key):
    verifier, state = realm
    identity = verifier.verify(token(signing_key, verifier))
    assert identity.model_dump() == {
        "subject": "person",
        "email": "person@example.test",
        "email_verified": True,
        "name": "Person",
    }
    now = int(datetime.now(UTC).timestamp())
    verifier.verify(token(signing_key, verifier, exp=now - 20, iat=now + 20))
    assert state["calls"] == 1


@pytest.mark.parametrize(
    "overrides",
    [
        {"exp": 1},
        {"iss": "https://wrong.example/realm"},
        {"aud": "other"},
        {"sub": None},
        {"sub": ""},
        {"iat": None},
        {"exp": None},
        {"iat": 9999999999},
        {"email_verified": "true"},
        {"iss": None},
        {"aud": None},
    ],
)
def test_invalid_claims_refused(realm, signing_key, overrides):
    verifier, _ = realm
    with pytest.raises(InvalidIdentity):
        verifier.verify(token(signing_key, verifier, **overrides))


@pytest.mark.parametrize("algorithm", ["none", "HS256", "forged"])
def test_algorithm_confusion_and_forgery_refused(realm, signing_key, algorithm, caplog):
    verifier, _ = realm
    valid = token(signing_key, verifier)
    claims = jwt.decode(valid, options={"verify_signature": False})
    if algorithm == "forged":
        other = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        credential = token(other, verifier)
    else:
        credential = jwt.encode(
            claims,
            "" if algorithm == "none" else "attacker-secret",
            algorithm=algorithm,
            headers={"kid": "current"},
        )
    with pytest.raises(InvalidIdentity):
        verifier.verify(credential)
    assert credential not in caplog.text


def test_only_signature_keys_accepted(realm, signing_key):
    verifier, state = realm
    state["keys"][0]["use"] = "enc"
    with pytest.raises(InvalidIdentity):
        verifier.verify(token(signing_key, verifier))


def test_unknown_key_refresh_throttled_and_rotation(realm, signing_key, monkeypatch):
    verifier, state = realm
    clock = [100.0]
    monkeypatch.setattr("ofl.cruzeiro.identity.monotonic", lambda: clock[0])
    # Keep the HTTP body's deadline on the real clock.
    monkeypatch.setattr("ofl.cruzeiro.identity._fetch_keys", lambda _url: {"keys": state["keys"]})
    verifier.verify(token(signing_key, verifier))
    new_key = dict(state["keys"][0], kid="rotated")
    state["keys"] = [new_key]
    claims = jwt.decode(token(signing_key, verifier), options={"verify_signature": False})
    rotated = jwt.encode(claims, signing_key, algorithm="RS256", headers={"kid": "rotated"})
    with pytest.raises(InvalidIdentity):
        verifier.verify(rotated)
    clock[0] += 60
    assert verifier.verify(rotated).subject == "person"
    state["keys"] = []
    assert verifier.verify(rotated).subject == "person"


@pytest.mark.parametrize(
    "kind",
    ["redirect", "unreachable", "oversized", "streamed", "malformed", "schema", "incomplete"],
)
def test_key_fetch_failure_is_distinct_and_throttled(realm, signing_key, kind):
    verifier, state = realm
    if kind == "redirect":
        state["status"] = 302
    elif kind == "unreachable":
        state["status"] = 503
    elif kind == "oversized":
        state["length"] = 1024 * 1024 + 1
    elif kind == "streamed":
        state["body"] = json.dumps({"keys": state["keys"], "padding": " " * (1024 * 1024)}).encode()
    elif kind == "malformed":
        state["body"] = b"broken"
    elif kind == "schema":
        state["body"] = b'{"keys": null}'
    else:
        state["length"] = 1000
        state["body"] = b"{}"
    credential = token(signing_key, verifier)
    for _ in range(2):
        with pytest.raises(IdentityKeysUnavailable):
            verifier.verify(credential)
    assert state["calls"] == 1


@pytest.mark.parametrize(
    "endpoint",
    [
        "http://remote.example/realm",
        "https://user:password@example.test/realm",
        "file:///keys",
        "https://example.test/realm#fragment",
    ],
)
def test_identity_settings_refuse_unsafe_endpoints(endpoint):
    with pytest.raises(ValidationError):
        IdentitySettings(issuer=endpoint, jwks_url="https://example.test/keys")


def test_access_token_kind_and_client_before_signin(store, realm, signing_key):
    from uuid import uuid4  # noqa: PLC0415

    from ofl.cruzeiro.accounts import sign_in  # noqa: PLC0415

    verifier, _ = realm
    for overrides in ({"typ": "ID"}, {"typ": None}, {"azp": "other"}, {"azp": None}):
        with store.connect() as connection:
            with pytest.raises(InvalidIdentity):
                sign_in(
                    connection,
                    verifier.verify(token(signing_key, verifier, **overrides)),
                    store.settings,
                    request_id=uuid4(),
                )
            assert connection.execute("SELECT count(*) FROM users").fetchone()[0] == 0
    with store.connect() as connection:
        assert (
            sign_in(
                connection,
                verifier.verify(token(signing_key, verifier)),
                store.settings,
                request_id=uuid4(),
            ).keycloak_subject
            == "person"
        )


def test_stale_keys_refresh_and_fail_closed_before_signin(store, realm, signing_key, monkeypatch):
    from uuid import uuid4  # noqa: PLC0415

    from ofl.cruzeiro.accounts import sign_in  # noqa: PLC0415

    verifier, state = realm
    clock = [100.0]
    calls = []

    def fetch(_url):
        calls.append(clock[0])
        if state["status"] != 200:
            raise IdentityKeysUnavailable("realm keys unavailable")
        return {"keys": state["keys"]}

    monkeypatch.setattr("ofl.cruzeiro.identity.monotonic", lambda: clock[0])
    monkeypatch.setattr("ofl.cruzeiro.identity._fetch_keys", fetch)
    credential = token(signing_key, verifier)
    verifier.verify(credential)
    clock[0] += 3601
    state["status"] = 503
    for _ in range(2):
        with store.connect() as connection:
            with pytest.raises(IdentityKeysUnavailable):
                sign_in(connection, verifier.verify(credential), store.settings, request_id=uuid4())
            assert connection.execute("SELECT count(*) FROM users").fetchone()[0] == 0
    assert len(calls) == 2
    clock[0] += 60
    state["status"] = 200
    with store.connect() as connection:
        sign_in(connection, verifier.verify(credential), store.settings, request_id=uuid4())
    assert len(calls) == 3


def test_realm_deadline_message_and_public_transport(store, realm, signing_key, monkeypatch):
    from threading import Event  # noqa: PLC0415
    from time import monotonic  # noqa: PLC0415

    from ofl.cruzeiro.snapshot_http import DeadlineSocket  # noqa: PLC0415

    verifier, _ = realm

    def expired_socket(transport, _deadline, _cancelled):
        return DeadlineSocket(transport, monotonic() - 1, Event())

    monkeypatch.setattr("ofl.cruzeiro.identity.DeadlineSocket", expired_socket)
    with pytest.raises(IdentityKeysUnavailable) as caught:
        verifier.verify(token(signing_key, verifier))
    assert "snapshot" not in str(caught.value.__cause__)
    assert "deadline" in str(caught.value.__cause__)
    with store.connect() as connection:
        assert connection.execute("SELECT count(*) FROM users").fetchone()[0] == 0
