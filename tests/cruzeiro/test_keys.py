# ruff: noqa: PLR2004
"""Public lifecycle functions must preserve authentication and secret boundaries."""

import base64
import hashlib
import hmac
import secrets
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier
from uuid import uuid4

import psycopg
import pytest
from pydantic import SecretStr, ValidationError

from ofl.cruzeiro.config import CruzeiroSettings
from ofl.cruzeiro.keys import (
    KeyLimitReached,
    KeyRequest,
    KeyUnavailable,
    create,
    generate,
    hash_secret,
    list_keys,
    parse,
    revoke,
    rotate,
    verify,
)


def issue(store, owner, **kwargs):
    """Create a key through the public transaction entry point."""
    with store.connect() as connection:
        return create(
            connection,
            owner,
            KeyRequest(name="testing", scopes=("series:read",), **kwargs),
            store.settings,
            request_id=uuid4(),
        )


def test_settings_fail_closed(monkeypatch):
    monkeypatch.delenv("OFL_CRUZEIRO_KEY_PEPPER", raising=False)
    with pytest.raises(ValidationError):
        CruzeiroSettings(first_owner_subject="owner")
    short = "sensitive-short"
    with pytest.raises(ValidationError) as caught:
        CruzeiroSettings(key_pepper=short, first_owner_subject="owner")
    assert short not in str(caught.value)
    assert short not in repr(caught.value)
    with pytest.raises(ValidationError):
        CruzeiroSettings(key_pepper="x" * 32, first_owner_subject="owner", environment="prod")


def test_secret_never_stored_or_logged(store, owner, caplog):
    issued = issue(store, owner)
    credential = issued.credential.get_secret_value()
    parsed = parse(credential)
    assert len(parsed.id) == 12
    assert len(hash_secret(parsed.secret, store.settings.key_pepper)) == 32
    assert hash_secret(parsed.secret, store.settings.key_pepper) != hash_secret(
        parsed.secret, SecretStr("other-pepper" * 4)
    )
    with store.connect(migration=True) as connection:
        verified = verify(connection, credential, store.settings)
        assert verified.owner_id == owner
        assert verified.key.id == issued.key.id
        listed = list_keys(connection, owner)
        assert listed[0].id == issued.key.id
        assert listed[0].last_used_at is not None
        for table in (
            "users",
            "access_requests",
            "invites",
            "api_keys",
            "rate_windows",
            "audit_log",
        ):
            rows = connection.execute(f"SELECT row_to_json(row)::text FROM {table} row").fetchall()
            assert credential not in str(rows)
            assert parsed.secret.get_secret_value() not in str(rows)
            assert base64.urlsafe_b64decode(
                parsed.secret.get_secret_value() + "="
            ).hex() not in str(rows)
        assert connection.execute("SELECT secret_hash FROM api_keys").fetchone()[0] == hash_secret(
            parsed.secret, store.settings.key_pepper
        )
    for representation in (
        repr(issued),
        str(issued),
        repr(parsed),
        repr(listed),
        repr(verified),
        caplog.text,
    ):
        assert credential not in representation
        assert parsed.secret.get_secret_value() not in representation


def test_invalid_keys_indistinguishable_and_revocation_immediate(store, owner):
    issued = issue(store, owner)
    credential = issued.credential.get_secret_value()
    with store.connect() as connection:
        assert verify(connection, credential, store.settings)
        assert verify(connection, credential.replace("cz_dev", "cz_live"), store.settings) is None
        other = generate("dev").get_secret_value()
        assert verify(connection, credential[:20] + other[20:], store.settings) is None
        assert revoke(connection, owner, issued.key.id, request_id=uuid4())
        assert verify(connection, credential, store.settings) is None
        assert not revoke(connection, owner, issued.key.id, request_id=uuid4())
    with store.connect() as connection:
        for invalid in (
            "",
            "bad",
            generate("dev").get_secret_value(),
            generate("live").get_secret_value(),
            credential[:-1],
            credential.replace("cz_dev", "cz_live"),
        ):
            assert verify(connection, invalid, store.settings) is None
        other = generate("dev").get_secret_value()
        wrong_secret = credential[:20] + other[20:]
        assert verify(connection, wrong_secret, store.settings) is None


def test_suspension_and_expiry_immediate(store, owner):
    issued = issue(store, owner)
    credential = issued.credential.get_secret_value()
    with store.connect(migration=True) as connection:
        assert verify(connection, credential, store.settings)
        connection.execute("UPDATE users SET status = 'suspended' WHERE id = %s", (owner,))
        assert verify(connection, credential, store.settings) is None
        connection.execute("UPDATE users SET status = 'active' WHERE id = %s", (owner,))
        connection.execute(
            "UPDATE api_keys SET created_at = clock_timestamp() - interval '2 days', "
            "expires_at = clock_timestamp() - interval '1 day' WHERE id = %s",
            (issued.key.id,),
        )
        assert verify(connection, credential, store.settings) is None


@pytest.mark.parametrize("days", [0, None, 7])
def test_rotation(store, owner, days):
    original = issue(store, owner, validity_days=180)
    options = {} if days is None else {"overlap": timedelta(days=days)}
    with store.connect() as connection:
        replacement = rotate(
            connection, owner, original.key.id, store.settings, request_id=uuid4(), **options
        )
        assert replacement.key.scopes == original.key.scopes
        assert replacement.key.previous_key_id == original.key.id
        assert verify(connection, replacement.credential.get_secret_value(), store.settings)
        old = verify(connection, original.credential.get_secret_value(), store.settings)
        if days == 0:
            assert old is None
            original_metadata = next(
                key for key in list_keys(connection, owner) if key.id == original.key.id
            )
            assert original_metadata.revoked_at is not None
        else:
            assert old
            expected = timedelta(days=1 if days is None else days)
            assert abs((old.key.expires_at - datetime.now(UTC)) - expected) < timedelta(seconds=5)


def test_creation_limit_with_two_connections(store, owner):
    for _ in range(9):
        issue(store, owner)
    barrier = Barrier(2)

    def attempt():
        barrier.wait(timeout=10)
        try:
            issue(store, owner)
            return "created"
        except KeyLimitReached:
            return "limited"

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(lambda _: attempt(), range(2)))
    assert sorted(results) == ["created", "limited"]
    with store.connect() as connection:
        assert len(list_keys(connection, owner)) == 10


def test_audit_failure_rolls_back_change(store, owner):
    with store.connect(migration=True) as connection:
        connection.execute("ALTER TABLE audit_log ADD CONSTRAINT reject_events CHECK (false)")
    with pytest.raises(psycopg.errors.CheckViolation):
        issue(store, owner)
    with store.connect() as connection:
        assert list_keys(connection, owner) == []


def test_lifecycle_rejects_unavailable_owners_and_keys(store, owner):
    issued = issue(store, owner)
    with store.connect(migration=True) as connection:
        with pytest.raises(KeyUnavailable):
            rotate(connection, owner, "missing00000", store.settings, request_id=uuid4())
        with pytest.raises(ValueError):
            rotate(
                connection,
                owner,
                issued.key.id,
                store.settings,
                request_id=uuid4(),
                overlap=timedelta(days=8),
            )
        connection.execute("UPDATE users SET role = 'reader' WHERE id = %s", (owner,))
        with pytest.raises(KeyUnavailable):
            create(
                connection,
                owner,
                KeyRequest(name="x", scopes=("catalog:read",)),
                store.settings,
                request_id=uuid4(),
            )


@pytest.mark.parametrize("days", [90, 180, 365])
def test_finite_key_lifetime(store, owner, days):
    issued = issue(store, owner, validity_days=days)
    assert abs((issued.key.expires_at - issued.key.created_at) - timedelta(days=days)) < timedelta(
        seconds=1
    )


def test_owner_isolation(store, owner):
    first = issue(store, owner)
    other = uuid4()
    with store.connect(migration=True) as connection:
        connection.execute(
            "INSERT INTO users(id, keycloak_subject, email, name, role, status) "
            "VALUES (%s, %s, 'other@example.test', 'Other', 'member', 'active')",
            (other, str(other)),
        )
        assert list_keys(connection, other) == []
        assert not revoke(connection, other, first.key.id, request_id=uuid4())
        with pytest.raises(KeyUnavailable):
            rotate(connection, other, first.key.id, store.settings, request_id=uuid4())
        assert verify(connection, first.credential.get_secret_value(), store.settings)


def test_hash_uses_raw_secret_and_constant_time_comparison(store, owner, monkeypatch):
    issued = issue(store, owner)
    parsed = parse(issued.credential.get_secret_value())
    expected = hmac.digest(
        store.settings.key_pepper.get_secret_value().encode(),
        base64.urlsafe_b64decode(parsed.secret.get_secret_value() + "="),
        hashlib.sha256,
    )
    assert hash_secret(parsed.secret, store.settings.key_pepper) == expected
    calls = []
    compare = hmac.compare_digest

    def record_comparison(left, right):
        calls.append((left, right))
        return compare(left, right)

    monkeypatch.setattr(hmac, "compare_digest", record_comparison)
    with store.connect() as connection:
        assert verify(connection, issued.credential.get_secret_value(), store.settings)
    assert calls == [(expected, expected)]


def test_rotation_preserves_custom_limits_and_never_extends_old_lifetime(store, owner):
    issued = issue(store, owner)
    with store.connect() as connection:
        connection.execute(
            "UPDATE api_keys SET requests_per_minute = 7, requests_per_day = 77, files_per_hour = 3, "
            "expires_at = clock_timestamp() + interval '1 hour' WHERE id = %s",
            (issued.key.id,),
        )
        previous_expiry = list_keys(connection, owner)[0].expires_at
        replacement = rotate(
            connection,
            owner,
            issued.key.id,
            store.settings,
            request_id=uuid4(),
            overlap=timedelta(days=7),
        )
        assert replacement.key.requests_per_minute == 7
        assert replacement.key.requests_per_day == 77
        assert replacement.key.files_per_hour == 3
        original = next(key for key in list_keys(connection, owner) if key.id == issued.key.id)
        assert original.expires_at == previous_expiry


@pytest.mark.parametrize("options", [{"validity_days": 0}, {"scopes": ("admin",)}, {"scopes": ()}])
def test_key_requests_reject_unbounded_lifetime_and_admin_scope(options):
    arguments = {"name": "test", "scopes": ("catalog:read",)} | options
    with pytest.raises(ValidationError):
        KeyRequest(**arguments)


def test_generation_requests_32_random_bytes_and_parses_canonical_form(monkeypatch):
    sizes = []
    random_secret = secrets.token_urlsafe

    def capture_size(size):
        sizes.append(size)
        return random_secret(size)

    monkeypatch.setattr(secrets, "token_urlsafe", capture_size)
    first = generate("live")
    second = generate("live")
    assert sizes == [32, 32]
    assert first != second
    parsed = parse(first.get_secret_value())
    assert parsed.environment == "live"
    assert len(parsed.id) == 12
    assert len(base64.urlsafe_b64decode(parsed.secret.get_secret_value() + "=")) == 32
    assert parse(first.get_secret_value() + "x") is None
    assert parse("cz_live_" + parsed.id + "_" + "!" * 43) is None
