"""Authenticated opaque cursors tied to one immutable query and snapshot."""

import base64
import hashlib
import hmac
from datetime import datetime
from typing import Generic, Literal, TypeVar
from uuid import UUID

from psycopg.rows import dict_row
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from .problems import Problem

Item = TypeVar("Item")
MAX_OWNER_PAGE = 10000
MAX_CURSOR_LENGTH = 4096


class Cursor(BaseModel):
    """Validate signed continuation state without trusting client offsets."""

    model_config = ConfigDict(strict=True, extra="forbid")
    snapshot: str
    series: str
    date_from: str | None
    date_to: str | None
    format: Literal["json", "csv"]
    limit: int = Field(ge=1, le=10000)
    offset: int = Field(ge=1)


def encode_cursor(cursor: Cursor, secret: bytes) -> str:
    """Sign canonical continuation state with a domain-separated server secret."""
    payload = cursor.model_dump_json().encode()
    signature = hmac.digest(secret, b"cruzeiro-cursor-v1:" + payload, hashlib.sha256)
    return base64.urlsafe_b64encode(signature + payload).decode().rstrip("=")


def decode_cursor(token: str, expected: Cursor, secret: bytes) -> int:
    """Reject tampering and query changes before distinguishing old snapshots."""
    try:
        if len(token) > MAX_CURSOR_LENGTH:
            raise ValueError("oversized cursor")
        raw = base64.b64decode(token + "=" * (-len(token) % 4), altchars=b"-_", validate=True)
        signature = hmac.digest(secret, b"cruzeiro-cursor-v1:" + raw[32:], hashlib.sha256)
        if not hmac.compare_digest(signature, raw[:32]):
            raise ValueError("invalid signature")
        cursor = Cursor.model_validate_json(raw[32:])
        query = {"snapshot", "offset"}
        if cursor.model_dump(exclude=query) != expected.model_dump(exclude=query):
            raise ValueError("query changed")
    except (ValueError, ValidationError) as exc:
        raise Problem(400, "invalid_cursor", "Invalid continuation cursor") from exc
    if cursor.snapshot != expected.snapshot:
        raise Problem(409, "snapshot_changed", "Snapshot changed; restart pagination")
    return cursor.offset


class OwnerCursor(BaseModel):
    """Carry a timestamp and UUID continuation value for owner reads."""

    model_config = ConfigDict(frozen=True, strict=True)
    created_at: datetime
    id: UUID


class KeyCursor(BaseModel):
    """Carry a timestamp and public key identifier for owner reads."""

    model_config = ConfigDict(frozen=True, strict=True)
    created_at: datetime
    id: str


class SeriesCursor(BaseModel):
    """Carry a series key under its own field, so a key shaped like a UUID stays text."""

    model_config = ConfigDict(frozen=True, strict=True)
    created_at: datetime
    series: str


class OwnerPage(BaseModel, Generic[Item]):
    """Return bounded metadata with a typed continuation value."""

    items: list[Item]
    next_cursor: OwnerCursor | KeyCursor | SeriesCursor | None


def owner_rows(
    connection,
    query: str,
    cursor: OwnerCursor | KeyCursor | None,
    limit: int,
    *,
    descending: bool = False,
    parameters: tuple = (),
):
    """Read one extra row to distinguish the final page without an offset."""
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= MAX_OWNER_PAGE:
        raise ValueError("owner page size must be between 1 and 10000")
    comparison = "<" if descending else ">"
    order = "created_at DESC, id DESC" if descending else "created_at, id"
    if cursor is not None:
        query += f" AND (created_at, id) {comparison} (%s, %s)"
        parameters = (*parameters, cursor.created_at, cursor.id)
    with connection.cursor(row_factory=dict_row) as database_cursor:
        database_cursor.execute(query + f" ORDER BY {order} LIMIT %s", (*parameters, limit + 1))
        rows = database_cursor.fetchall()
    continuation = None
    if len(rows) > limit:
        last = rows[limit - 1]
        cursor_type = KeyCursor if isinstance(last["id"], str) else OwnerCursor
        continuation = cursor_type(created_at=last["created_at"], id=last["id"])
    return rows[:limit], continuation


class AccountCursor(BaseModel):
    """Bind an account continuation to its reader, route and page size."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    actor: UUID
    route: str
    limit: int = Field(ge=1, le=10000)
    position: OwnerCursor | KeyCursor | SeriesCursor


def encode_account_cursor(cursor: AccountCursor, secret: bytes) -> str:
    """Sign account keyset state separately from public snapshot continuations."""
    payload = cursor.model_dump_json().encode()
    signature = hmac.digest(secret, b"cruzeiro-account-cursor-v1:" + payload, hashlib.sha256)
    return base64.urlsafe_b64encode(signature + payload).decode().rstrip("=")


def decode_account_cursor(token: str, actor: UUID, route: str, limit: int, secret: bytes):
    """Reject forged continuations and reuse by another reader or query."""
    try:
        if len(token) > MAX_CURSOR_LENGTH:
            raise ValueError("oversized cursor")
        raw = base64.b64decode(token + "=" * (-len(token) % 4), altchars=b"-_", validate=True)
        signature = hmac.digest(secret, b"cruzeiro-account-cursor-v1:" + raw[32:], hashlib.sha256)
        if not hmac.compare_digest(signature, raw[:32]):
            raise ValueError("invalid signature")
        cursor = AccountCursor.model_validate_json(raw[32:])
        if (cursor.actor, cursor.route, cursor.limit) != (actor, route, limit):
            raise ValueError("query changed")
        return cursor.position
    except (ValueError, ValidationError) as exc:
        raise Problem(400, "invalid_cursor", "Invalid continuation cursor") from exc
