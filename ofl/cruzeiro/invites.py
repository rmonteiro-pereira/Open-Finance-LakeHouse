"""One-time domain-separated invitations with transactional consumption."""

import hmac
import secrets
from datetime import datetime
from typing import Literal
from uuid import UUID, uuid4

from psycopg import Connection
from psycopg.errors import CheckViolation
from psycopg.rows import dict_row
from pydantic import BaseModel, ConfigDict, Field, SecretStr

from .accounts import account_transaction, person, record, require_identity, require_owner
from .config import CruzeiroSettings
from .identity import Identity
from .pagination import OwnerCursor, OwnerPage, owner_rows


class InviteUnavailable(ValueError):
    """An invitation is unknown, used, revoked or expired."""


class InviteRequest(BaseModel):
    """Validate an optional email binding for member admission."""

    model_config = ConfigDict(frozen=True, hide_input_in_errors=True, extra="forbid")
    email: str | None = Field(default=None, min_length=1, max_length=320)


class InviteInfo(BaseModel):
    """Expose invitation metadata without its authentication digest."""

    id: UUID
    email: str | None
    created_by: UUID
    created_at: datetime
    expires_at: datetime
    used_at: datetime | None
    used_by: UUID | None
    revoked_at: datetime | None


class IssuedInvite(BaseModel):
    """Return the invitation secret once alongside safe metadata."""

    invite: InviteInfo
    credential: SecretStr = Field(repr=False)


def _digest(credential: str, settings: CruzeiroSettings) -> bytes:
    return hmac.digest(
        settings.key_pepper.get_secret_value().encode(),
        b"cruzeiro:invite:v1\x00" + credential.encode(),
        "sha256",
    )


def create_invite(
    connection: Connection,
    actor_id: UUID,
    request: InviteRequest,
    settings: CruzeiroSettings,
    *,
    request_id: UUID,
) -> IssuedInvite:
    """Issue a seven-day invitation and expose its random secret only in this result."""
    with account_transaction(connection, actor_id):
        require_owner(connection, actor_id)
        credential = secrets.token_urlsafe(32)
        identifier = uuid4()
        with connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                "INSERT INTO invites(id, token_hash, email, created_by, created_at, expires_at) "
                "VALUES (%s, %s, %s, %s, statement_timestamp(), statement_timestamp() + interval '7 days') RETURNING *",
                (identifier, _digest(credential, settings), request.email, actor_id),
            )
            info = InviteInfo(**cursor.fetchone())
        record(connection, actor_id, "invite.create", identifier, request_id)
        return IssuedInvite(invite=info, credential=SecretStr(credential))


class InvitePreview(BaseModel):
    """What an invitee may know before accepting: who invited them, the role and the expiry."""

    inviter_name: str
    role: Literal["member"] = "member"
    expires_at: datetime


def _available_invite(
    connection: Connection, credential: str, settings: CruzeiroSettings, address: str | None
) -> dict:
    """Find an unused, unrevoked, unexpired invitation, or raise the one public failure.

    An invitation bound to an e-mail address is also unavailable to anyone else. A preview has no address yet, so it passes None and skips that check.
    """
    with connection.cursor(row_factory=dict_row) as cursor:
        # The database compares the addresses, exactly as it does when an account's invites are erased.
        cursor.execute(
            "SELECT *, email IS NULL OR %(address)s::text IS NULL OR lower(email) = lower(%(address)s) AS addressed FROM invites "
            "WHERE token_hash = %(digest)s AND used_at IS NULL AND revoked_at IS NULL AND expires_at > clock_timestamp()",
            {"address": address, "digest": _digest(credential, settings)},
        )
        row = cursor.fetchone()
    if row is None:
        raise InviteUnavailable("invite unavailable")
    creator = person(connection, row["created_by"])
    if creator.role != "owner" or creator.status != "active":
        raise InviteUnavailable("invite unavailable")
    if not row["addressed"]:
        raise InviteUnavailable("invite unavailable")
    row["creator_name"] = creator.name
    return row


def preview_invite(
    connection: Connection, credential: str, settings: CruzeiroSettings
) -> InvitePreview:
    """Tell the holder of a usable invitation who invited them and until when. Read-only: nothing is consumed, changed or audited."""
    row = _available_invite(connection, credential, settings, None)
    return InvitePreview(inviter_name=row["creator_name"], expires_at=row["expires_at"])


def accept_invite(
    connection: Connection,
    user_id: UUID,
    identity: Identity,
    credential: str,
    settings: CruzeiroSettings,
    *,
    request_id: UUID,
) -> None:
    """Consume an available invitation once, preserving any higher existing role."""
    with account_transaction(connection, user_id):
        account = person(connection, user_id)
        require_identity(account, identity)
        row = _available_invite(connection, credential, settings, identity.email)
        try:
            connection.execute(
                "UPDATE invites SET used_at = clock_timestamp(), used_by = %s WHERE id = %s",
                (user_id, row["id"]),
            )
        except CheckViolation as exc:
            if exc.diag.message_primary != "invite unavailable":
                raise
            raise InviteUnavailable("invite unavailable") from exc
        connection.execute("UPDATE users SET status = 'active' WHERE id = %s", (user_id,))
        connection.execute(
            "UPDATE access_requests SET status = 'approved', decided_by = %s, decided_at = clock_timestamp() WHERE user_id = %s AND status = 'pending'",
            (row["created_by"], user_id),
        )
        record(connection, user_id, "invite.accept", row["id"], request_id)


def list_invites(
    connection: Connection,
    actor_id: UUID,
    *,
    cursor: OwnerCursor | None = None,
    limit: int | None = None,
) -> list[InviteInfo] | OwnerPage[InviteInfo]:
    """List safe invitation metadata for a currently active owner."""
    with account_transaction(connection, actor_id):
        require_owner(connection, actor_id)
        if limit is not None:
            rows, continuation = owner_rows(
                connection,
                "SELECT " + ", ".join(InviteInfo.model_fields) + " FROM invites WHERE true",
                cursor,
                limit,
            )
            return OwnerPage[InviteInfo](
                items=[InviteInfo(**row) for row in rows], next_cursor=continuation
            )
        with connection.cursor(row_factory=dict_row) as database_cursor:
            database_cursor.execute(
                "SELECT "
                + ", ".join(InviteInfo.model_fields)
                + " FROM invites ORDER BY created_at, id"
            )
            return [InviteInfo(**row) for row in database_cursor.fetchall()]


def revoke_invite(
    connection: Connection, actor_id: UUID, identifier: UUID, *, request_id: UUID
) -> None:
    """Permanently revoke an invitation as a currently active owner."""
    with account_transaction(connection, actor_id):
        require_owner(connection, actor_id)
        row = connection.execute(
            "UPDATE invites SET revoked_at = clock_timestamp() WHERE id = %s AND revoked_at IS NULL RETURNING id",
            (identifier,),
        ).fetchone()
        if row is None:
            raise InviteUnavailable("invite unavailable")
        record(connection, actor_id, "invite.revoke", identifier, request_id)
