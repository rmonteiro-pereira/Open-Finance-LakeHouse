# ruff: noqa: PLR2004
"""Real signed tokens and bounded local realm HTTP responses."""

import base64
import hashlib
import hmac
import json
from datetime import UTC, datetime

import jwt
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from pydantic import ValidationError

from ofl.cruzeiro.config import IdentitySettings
from ofl.cruzeiro.identity import IdentityKeysUnavailable, InvalidIdentity
from tests.cruzeiro.realm import token


def _segment(value: bytes) -> str:
    """Encode one part of a hand-built token."""
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode()


def test_verified_identity_only_and_leeway(realm, signing_key):
    verifier, state = realm
    identity = verifier.verify(token(signing_key, verifier))
    assert identity.model_dump() == {
        "subject": "person",
        "owner": False,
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
            "" if algorithm == "none" else "attacker-secret-long-enough-for-hs256",
            algorithm=algorithm,
            headers={"kid": "current"},
        )
    with pytest.raises(InvalidIdentity):
        verifier.verify(credential)
    assert credential not in caplog.text


def test_public_key_reused_as_shared_secret_refused(realm, signing_key):
    verifier, _ = realm
    claims = jwt.decode(token(signing_key, verifier), options={"verify_signature": False})
    public_der = signing_key.public_key().public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    header = {"alg": "HS256", "typ": "JWT", "kid": "current"}
    # Signed by hand because the token library refuses to sign with a public key.
    signing_input = ".".join(_segment(json.dumps(part).encode()) for part in (header, claims))
    signature = hmac.new(public_der, signing_input.encode(), hashlib.sha256).digest()
    with pytest.raises(InvalidIdentity):
        verifier.verify(f"{signing_input}.{_segment(signature)}")


def test_other_rsa_algorithm_from_the_realm_key_refused(realm, signing_key):
    verifier, _ = realm
    claims = jwt.decode(token(signing_key, verifier), options={"verify_signature": False})
    credential = jwt.encode(claims, signing_key, algorithm="RS512", headers={"kid": "current"})
    with pytest.raises(InvalidIdentity):
        verifier.verify(credential)


def test_unknown_critical_header_refused(realm, signing_key):
    verifier, _ = realm
    claims = jwt.decode(token(signing_key, verifier), options={"verify_signature": False})
    credential = jwt.encode(
        claims,
        signing_key,
        algorithm="RS256",
        headers={"kid": "current", "crit": ["unknown-policy"], "unknown-policy": "required"},
    )
    with pytest.raises(InvalidIdentity):
        verifier.verify(credential)


def test_deeply_nested_header_refused(realm):
    verifier, state = realm
    # Small enough to fit in the request header the server accepts.
    header = b'{"alg":"RS256","kid":' + b"[" * 20_000 + b"]" * 20_000 + b"}"
    with pytest.raises(InvalidIdentity):
        verifier.verify(f"{_segment(header)}.{_segment(b'{}')}.{_segment(b'signature')}")
    assert state["calls"] == 0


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


def test_unknown_key_fetch_failure_preserves_young_known_keys(realm, signing_key, monkeypatch):
    verifier, state = realm
    clock = [100.0]
    monkeypatch.setattr("ofl.cruzeiro.identity.monotonic", lambda: clock[0])

    def fetch(_url):
        if state["status"] != 200:
            raise IdentityKeysUnavailable("private failure detail")
        return {"keys": state["keys"]}

    monkeypatch.setattr("ofl.cruzeiro.identity._fetch_keys", fetch)
    credential = token(signing_key, verifier)
    assert verifier.verify(credential).subject == "person"
    claims = jwt.decode(credential, options={"verify_signature": False})
    unknown = jwt.encode(claims, signing_key, algorithm="RS256", headers={"kid": "unknown"})
    clock[0] += 61
    state["status"] = 503
    with pytest.raises(IdentityKeysUnavailable):
        verifier.verify(unknown)
    assert verifier.verify(credential).subject == "person"
    clock[0] = 3701.0
    with pytest.raises(IdentityKeysUnavailable):
        verifier.verify(credential)
