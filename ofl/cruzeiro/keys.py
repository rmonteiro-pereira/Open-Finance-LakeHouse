"""High-entropy API keys and transactional lifecycle operations."""

import base64
import hashlib
import hmac
import re
import secrets
from datetime import datetime, timedelta
from typing import Literal
from uuid import UUID

from psycopg import Connection
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row, tuple_row
from pydantic import BaseModel, ConfigDict, Field, SecretStr

from .audit import AuditEvent, write_event
from .config import MINIMUM_PEPPER_BYTES, CruzeiroSettings
from .pagination import KeyCursor, OwnerPage, owner_rows

Scope = Literal["catalog:read", "series:read", "files:read"]
KEY_PATTERN = re.compile(r"cz_(dev|live)_([a-zA-Z0-9]{12})_([A-Za-z0-9_-]{43})")
MAX_ACTIVE_KEYS = 10


class KeyUnavailable(ValueError):
    """The requested key or owner cannot be used for this operation."""


class KeyLimitReached(ValueError):
    """The owner already has the maximum number of active keys."""


class KeyRequest(BaseModel):
    """Validate a requested key's name, scopes and finite lifetime."""

    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)
    name: str = Field(min_length=1, max_length=200)
    scopes: tuple[Scope, ...] = Field(min_length=1)
    validity_days: Literal[90, 180, 365] = 365


class ParsedKey(BaseModel):
    """Hold parsed key material with a masked secret representation."""

    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)
    environment: Literal["dev", "live"]
    id: str
    secret: SecretStr = Field(repr=False)


class KeyInfo(BaseModel):
    """Expose key metadata without its derived authentication material."""

    model_config = ConfigDict(frozen=True)
    id: str
    user_id: UUID
    name: str
    environment: Literal["dev", "live"]
    scopes: tuple[Scope, ...]
    created_at: datetime
    expires_at: datetime
    revoked_at: datetime | None
    previous_key_id: str | None
    last_used_at: datetime | None
    requests_per_minute: int
    requests_per_day: int
    files_per_hour: int


class IssuedKey(BaseModel):
    """Return a one-time credential alongside safe metadata."""

    model_config = ConfigDict(frozen=True)
    key: KeyInfo
    credential: SecretStr = Field(repr=False)


class VerifiedKey(BaseModel):
    """Bind verified metadata to the current active owner's identity."""

    model_config = ConfigDict(frozen=True)
    key: KeyInfo
    owner_id: UUID
    owner_subject: str
    owner_role: Literal["reader", "member", "owner"]


def generate(environment: Literal["dev", "live"]) -> SecretStr:
    """Generate a public 12-character identifier and a random 32-byte secret."""
    if environment not in ("dev", "live"):
        raise ValueError("unsupported key environment")
    identifier = "".join(
        secrets.choice("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")
        for _ in range(12)
    )
    return SecretStr(f"cz_{environment}_{identifier}_{secrets.token_urlsafe(32)}")


def parse(credential: str) -> ParsedKey | None:
    """Return canonical key parts, or nothing for any malformed input."""
    match = KEY_PATTERN.fullmatch(credential)
    if match is None:
        return None
    environment, identifier, secret = match.groups()
    decoded = base64.urlsafe_b64decode(secret + "=")
    if base64.urlsafe_b64encode(decoded).decode().rstrip("=") != secret:
        return None
    return ParsedKey(environment=environment, id=identifier, secret=SecretStr(secret))


def hash_secret(secret: SecretStr, pepper: SecretStr) -> bytes:
    """Derive an HMAC-SHA-256 digest using the server's external pepper."""
    pepper_bytes = pepper.get_secret_value().encode()
    if len(pepper_bytes) < MINIMUM_PEPPER_BYTES:
        raise ValueError("key pepper must contain at least 32 bytes")
    return hmac.digest(
        pepper_bytes, base64.urlsafe_b64decode(secret.get_secret_value() + "="), hashlib.sha256
    )


def _metadata(row: dict) -> KeyInfo:
    return KeyInfo(**{field: row[field] for field in KeyInfo.model_fields})


def verify(
    connection: Connection, credential: str, settings: CruzeiroSettings
) -> VerifiedKey | None:
    """Read current database state on every call and hide all invalid-key causes."""
    require_read_committed(connection)
    parsed = parse(credential)
    if parsed is None or parsed.environment != settings.environment:
        return None
    with connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            "SELECT k.*, u.keycloak_subject, u.role FROM api_keys k "
            "JOIN users u ON u.id = k.user_id WHERE k.id = %s AND k.environment = %s "
            "AND k.created_at <= clock_timestamp() AND k.revoked_at IS NULL AND k.expires_at > clock_timestamp() AND u.status = 'active' AND u.role IN ('member', 'owner')",
            (parsed.id, settings.environment),
        )
        row = cursor.fetchone()
    expected = bytes(row["secret_hash"]) if row else bytes(32)
    matches = hmac.compare_digest(expected, hash_secret(parsed.secret, settings.key_pepper))
    if row is None or not matches:
        return None
    connection.execute(
        "UPDATE api_keys SET last_used_at = clock_timestamp() WHERE id = %s", (parsed.id,)
    )
    return VerifiedKey(
        key=_metadata(row),
        owner_id=row["user_id"],
        owner_subject=row["keycloak_subject"],
        owner_role=row["role"],
    )


def list_keys(connection: Connection, user_id: UUID) -> list[KeyInfo]:
    """List an owner's metadata without exposing stored HMAC values."""
    columns = ", ".join(KeyInfo.model_fields)
    with connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            f"SELECT {columns} FROM api_keys WHERE user_id = %s ORDER BY created_at, id", (user_id,)
        )
        return [_metadata(row) for row in cursor.fetchall()]


def require_read_committed(connection: Connection) -> None:
    """Reject isolation levels that can hide committed lifecycle changes."""
    with connection.cursor(row_factory=tuple_row) as cursor:
        cursor.execute("SHOW transaction_isolation")
        if cursor.fetchone()[0] != "read committed":
            raise ValueError("key operations require READ COMMITTED isolation")


def _lock_owner(connection: Connection, user_id: UUID) -> str:
    if connection.autocommit and connection.info.transaction_status == TransactionStatus.IDLE:
        raise ValueError("key changes require a caller-owned transaction")
    require_read_committed(connection)
    with connection.cursor(row_factory=tuple_row) as cursor:
        # Admission and key changes share an order even when composed in one transaction.
        cursor.execute("SELECT pg_advisory_xact_lock(736872916422)")
        cursor.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (str(user_id),))
        cursor.execute("SELECT role, status FROM users WHERE id = %s", (user_id,))
        row = cursor.fetchone()
    if row is None or row[0] not in ("member", "owner") or row[1] != "active":
        raise KeyUnavailable("active member required")
    return row[0]


def _insert(
    connection: Connection,
    user_id: UUID,
    request: KeyRequest,
    settings: CruzeiroSettings,
    previous: str | None = None,
) -> IssuedKey:
    with connection.cursor(row_factory=tuple_row) as cursor:
        cursor.execute(
            "SELECT count(*) FROM api_keys WHERE user_id = %s "
            "AND revoked_at IS NULL AND expires_at > clock_timestamp()",
            (user_id,),
        )
        count = cursor.fetchone()[0]
    if count >= MAX_ACTIVE_KEYS:
        raise KeyLimitReached("at most ten active keys per owner")
    credential = generate(settings.environment)
    parsed = parse(credential.get_secret_value())
    with connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            "INSERT INTO api_keys(id, user_id, name, environment, secret_hash, scopes, created_at, expires_at, previous_key_id, validity_days) "
            "VALUES (%s, %s, %s, %s, %s, %s, statement_timestamp(), statement_timestamp() + %s, %s, %s) RETURNING *",
            (
                parsed.id,
                user_id,
                request.name,
                settings.environment,
                hash_secret(parsed.secret, settings.key_pepper),
                list(dict.fromkeys(request.scopes)),
                timedelta(days=request.validity_days),
                previous,
                request.validity_days,
            ),
        )
        return IssuedKey(key=_metadata(cursor.fetchone()), credential=credential)


def create(
    connection: Connection,
    user_id: UUID,
    request: KeyRequest,
    settings: CruzeiroSettings,
    *,
    request_id: UUID,
) -> IssuedKey:
    """Create and audit a key within the caller's transaction, serialized per owner."""
    _lock_owner(connection, user_id)
    with connection.transaction():
        issued = _insert(connection, user_id, request, settings)
        write_event(
            connection,
            AuditEvent(
                actor_id=user_id,
                action="key.create",
                target_id=issued.key.id,
                request_id=request_id,
            ),
        )
        return issued


def _inherit_limits(connection: Connection, issued: IssuedKey, previous: dict) -> IssuedKey:
    with connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            "UPDATE api_keys SET requests_per_minute = %s, requests_per_day = %s, files_per_hour = %s WHERE id = %s RETURNING *",
            (
                previous["requests_per_minute"],
                previous["requests_per_day"],
                previous["files_per_hour"],
                issued.key.id,
            ),
        )
        return IssuedKey(key=_metadata(cursor.fetchone()), credential=issued.credential)


def rotate(
    connection: Connection,
    user_id: UUID,
    key_id: str,
    settings: CruzeiroSettings,
    *,
    request_id: UUID,
    overlap: timedelta = timedelta(days=1),
) -> IssuedKey:
    """Replace a key with identical scopes and at most seven days of overlap."""
    if not timedelta(0) <= overlap <= timedelta(days=7):
        raise ValueError("rotation overlap must be between zero and seven days")
    _lock_owner(connection, user_id)
    with connection.transaction():
        with connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                "SELECT * FROM api_keys WHERE id = %s AND user_id = %s AND environment = %s "
                "AND revoked_at IS NULL AND expires_at > clock_timestamp() FOR UPDATE",
                (key_id, user_id, settings.environment),
            )
            previous = cursor.fetchone()
        if previous is None:
            raise KeyUnavailable("key unavailable")
        if overlap == timedelta(0):
            connection.execute(
                "UPDATE api_keys SET revoked_at = clock_timestamp() WHERE id = %s", (key_id,)
            )
        request = KeyRequest(
            name=previous["name"],
            scopes=previous["scopes"],
            validity_days=previous["validity_days"],
        )
        issued = _insert(connection, user_id, request, settings, previous=key_id)
        connection.execute(
            "UPDATE api_keys SET expires_at = LEAST(expires_at, clock_timestamp() + %s) "
            "WHERE id = %s AND revoked_at IS NULL",
            (overlap, key_id),
        )
        issued = _inherit_limits(connection, issued, previous)
        write_event(
            connection,
            AuditEvent(
                actor_id=user_id, action="key.rotate", target_id=key_id, request_id=request_id
            ),
        )
        return issued


def revoke(connection: Connection, actor_id: UUID, key_id: str, *, request_id: UUID) -> bool:
    """Revoke an actor's own key or any key for an active owner, recording the actor."""
    actor_role = _lock_owner(connection, actor_id)
    with connection.transaction():
        with connection.cursor(row_factory=tuple_row) as cursor:
            cursor.execute(
                "UPDATE api_keys SET revoked_at = clock_timestamp() WHERE id = %s AND (user_id = %s OR %s = 'owner') "
                "AND revoked_at IS NULL RETURNING id",
                (key_id, actor_id, actor_role),
            )
            row = cursor.fetchone()
        if row is None:
            return False
        write_event(
            connection,
            AuditEvent(
                actor_id=actor_id, action="key.revoke", target_id=key_id, request_id=request_id
            ),
        )
        return True


class KeyLimits(BaseModel):
    """Validate the owner-controlled request and file quotas."""

    model_config = ConfigDict(frozen=True, strict=True)
    requests_per_minute: int = Field(ge=1, le=600)
    requests_per_day: int = Field(ge=1, le=100000)
    files_per_hour: int = Field(ge=1, le=300)


class HeldKey(KeyInfo):
    """Expose safe key metadata together with its holder's name and email."""

    holder_name: str
    holder_email: str


def list_owner_keys(
    connection: Connection, actor_id: UUID, *, cursor: KeyCursor | None = None, limit: int = 200
) -> OwnerPage[HeldKey]:
    """List every key and its holder without selecting a digest."""
    from .accounts import account_transaction, require_owner  # noqa: PLC0415

    columns = ", ".join("k." + field for field in KeyInfo.model_fields)
    with account_transaction(connection, actor_id):
        require_owner(connection, actor_id)
        query = (
            "SELECT * FROM (SELECT "
            + columns
            + ", u.name AS holder_name, u.email AS holder_email FROM api_keys k JOIN users u ON u.id = k.user_id) held WHERE true"
        )
        rows, continuation = owner_rows(connection, query, cursor, limit)
        return OwnerPage[HeldKey](items=[HeldKey(**row) for row in rows], next_cursor=continuation)


def change_limits(
    connection: Connection, actor_id: UUID, identifier: str, limits: KeyLimits, *, request_id: UUID
) -> KeyInfo:
    """Change an unexpired, unrevoked key's quotas and audit the owner atomically."""
    from .accounts import account_transaction, require_owner  # noqa: PLC0415

    with account_transaction(connection, actor_id):
        require_owner(connection, actor_id)
        columns = ", ".join(KeyInfo.model_fields)
        with connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                "UPDATE api_keys SET requests_per_minute = %s, requests_per_day = %s, files_per_hour = %s "
                "WHERE id = %s AND revoked_at IS NULL AND expires_at > clock_timestamp() RETURNING "
                + columns,
                (
                    limits.requests_per_minute,
                    limits.requests_per_day,
                    limits.files_per_hour,
                    identifier,
                ),
            )
            row = cursor.fetchone()
        if row is None:
            raise KeyUnavailable("key unavailable")
        write_event(
            connection,
            AuditEvent(
                actor_id=actor_id, action="key.limits", target_id=identifier, request_id=request_id
            ),
        )
        return KeyInfo(**row)
